defmodule Alambique.Store.Breaker do
  @moduledoc false
  # Circuit breaker of one store (design §3). It wraps the guarded store of a
  # location, so every request of the instance that goes to it shares one state
  # in an `:atomics` array, read without a message. A location has two states
  # of the same settings: the default one guards segments, snapshots, leases
  # and listings, and the feed one (`scope/2`) guards the objects of the change
  # feed, so a store that fails only for the feed does not refuse a commit.
  # A state is:
  #
  #   1. `open_until`: monotonic ms until which requests fail fast; 0 is closed.
  #   2. consecutive failures while closed.
  #   3. `probe_until`: when the probe in flight is given up; 0 is none.
  #   4. wall-clock ms of the last change between closed and open, for `status/1`.
  #   5. monotonic ms of the last crash written to the log; 0 is none.
  #   6. packed `{reason, operation}` of the first counted failure in the
  #      current streak; 0 is none.
  #   7. packed `{reason, operation}` of the counted failure that opened (or
  #      reopened) the breaker; 0 is none.
  #
  # The failures and diagnostic slots stay populated while it is open, until it
  # closes, so `status/1` shows what started the streak and what opened it.
  #
  # Closed, `failures` failures in a row open it. Open, a request answers
  # `{:error, :store_unavailable}` without touching the store. When `open_until`
  # has passed the breaker is half-open: one request (the probe) is let through,
  # claimed with a compare-and-swap, so there is never a second; a success
  # closes it and a failure opens it again for another cool-down. A probe that
  # never reports (its process was killed) is given up after `probe_timeout_ms`
  # and the next request becomes the probe.
  #
  # A failure is what the store did: a timeout of a request that left, a
  # transport error, a crash of the store module or an HTTP 5xx. `:not_found`,
  # `:precondition_failed` (normal for leases and fences), `:too_large` (an
  # object over its cap) and HTTP 4xx are
  # answers of a store that works. A request that never left, because it waited
  # for a connection of the pool when it gave up, was killed before connecting
  # or sending, or was killed after the store already delivered a non-5xx
  # response (`:local`, `Store.Phase`), is the node's overload and not a failure
  # of the store: it neither counts nor resets the run, and a probe that ends so
  # lets the next request be the probe. A crash of the store module or HTTP
  # client that is the node's own pool wait or pool unavailability is local too
  # (`Store.Crash`). Every failure, counted or not, is reported in
  # `[:store, :failure]`, a crash with its `kind` and a bounded `detail`, and
  # written to the log at most once every `log_interval_ms`.

  @behaviour Alambique.Store

  alias Alambique.Store.{Crash, Phase}
  alias Alambique.Telemetry

  require Logger

  @jitter 0.2

  @type failure_reason ::
          {:http, non_neg_integer}
          | :timeout_recv
          | :timeout_connect
          | :transport
          | :crashed

  @type failure_class :: :http | :timeout | :transport | :crash

  @type operation :: :put | :get | :head | :get_range | :list | :delete | nil

  @type failure_info :: %{
          reason: failure_reason,
          class: failure_class,
          operation: operation
        }

  @type status :: %{
          required(:state) => :closed | :open | :half_open,
          required(:since_ms) => integer,
          required(:failures) => non_neg_integer,
          optional(:first_failure) => failure_info,
          optional(:opened_by) => failure_info
        }

  @type t :: %{
          ref: :atomics.atomics_ref(),
          failures: pos_integer,
          cooldown_ms: pos_integer,
          probe_timeout_ms: pos_integer,
          detail_limit: pos_integer,
          log_interval_ms: pos_integer,
          jitter: float,
          now: (-> integer),
          meta: map
        }

  @doc """
  A closed breaker from `config.breaker`; `meta` goes in its telemetry events.
  `:now` (a monotonic clock in ms) and `:jitter` are for tests.
  """
  @spec new(map, map, keyword) :: t
  def new(settings, meta, opts \\ []) do
    %{
      ref: new_ref(),
      failures: settings.failures,
      cooldown_ms: settings.cooldown_ms,
      probe_timeout_ms: settings.probe_timeout_ms,
      detail_limit: settings.detail_limit,
      log_interval_ms: settings.log_interval_ms,
      jitter: Keyword.get(opts, :jitter, @jitter),
      now: Keyword.get(opts, :now, &__MODULE__.monotonic_ms/0),
      meta: meta
    }
  end

  defp new_ref do
    Phase.attach()
    ref = :atomics.new(7, signed: true)
    :atomics.put(ref, 4, wall_ms())
    ref
  end

  defp wall_ms, do: System.system_time(:millisecond)

  @doc """
  The guarded store of `location`, behind the breaker that every context of the
  instance shares for it (kept in `config.breakers`, created on first use). An
  instance without the table, such as a context built in a test, has none.
  The feed state of the location travels with it, for `scope/2`.
  """
  @spec guard(map, Alambique.Location.t()) :: {module, term}
  def guard(config, %{id: id, store: store}) do
    guarded = {Alambique.Store.Guard, store}

    case :ets.whereis(config.breakers) do
      :undefined ->
        guarded

      _ ->
        {default, feed} = shared(config, id)
        {__MODULE__, %{store: guarded, breaker: default, feed: feed}}
    end
  end

  defp shared(config, id) do
    case :ets.lookup(config.breakers, id) do
      [{_, default, feed}] ->
        {default, feed}

      [] ->
        meta = %{instance: config.name, location: id}
        default = new(config.breaker, Map.put(meta, :class, :default))
        feed = new(config.breaker, Map.put(meta, :class, :feed))
        :ets.insert_new(config.breakers, {id, default, feed})
        [{_, default, feed}] = :ets.lookup(config.breakers, id)
        {default, feed}
    end
  end

  @doc """
  `store` with the feed state of its breaker in place of the default one: the
  requests of the feed publisher count and wait on it alone. A store without
  a feed state (no breaker, or one built by hand) is returned as it is.
  """
  @spec scope({module, term}, :feed) :: {module, term}
  def scope({__MODULE__, %{feed: feed} = guarded}, :feed),
    do: {__MODULE__, %{guarded | breaker: feed}}

  def scope({Alambique.Store.Metered, %{store: store} = metered}, :feed),
    do: {Alambique.Store.Metered, %{metered | store: scope(store, :feed)}}

  def scope(store, :feed), do: store

  @doc false
  @spec monotonic_ms() :: integer
  def monotonic_ms, do: System.monotonic_time(:millisecond)

  @doc "`store` without its breaker: a request of it neither waits for the breaker nor counts."
  @spec bypass({module, term}) :: {module, term}
  def bypass({__MODULE__, %{store: store}}), do: store

  def bypass({Alambique.Store.Metered, %{store: store} = metered}),
    do: {Alambique.Store.Metered, %{metered | store: bypass(store)}}

  def bypass(store), do: store

  @doc """
  The state of `breaker` from its atomics, without a message or a store
  request: `:closed`, `:open` (in its cool-down) or `:half_open` (the cool-down
  has passed and the next request is the probe, or it is in flight). `since_ms`
  is wall-clock Unix ms; a half-open breaker has been so since its cool-down
  ended. `failures` is the run that opened it, or the run so far while closed.
  When failures are recorded, `first_failure` names the bounded failure that
  started the current streak; while open or half-open, `opened_by` names the
  failure that opened (or reopened) it. Both are omitted when cleared.
  """
  @spec status(t) :: status
  def status(%{ref: ref} = breaker) do
    open_until = :atomics.get(ref, 1)
    failures = :atomics.get(ref, 2)
    since = :atomics.get(ref, 4)
    elapsed = breaker.now.() - open_until

    open_until
    |> base_status(failures, since, elapsed)
    |> attach_failures(ref, open_until, failures)
  end

  defp base_status(0, failures, since, _elapsed),
    do: %{state: :closed, since_ms: since, failures: failures}

  defp base_status(_open_until, failures, since, elapsed) when elapsed < 0,
    do: %{state: :open, since_ms: since, failures: failures}

  defp base_status(_open_until, failures, _since, elapsed),
    do: %{state: :half_open, since_ms: wall_ms() - elapsed, failures: failures}

  defp attach_failures(base, _ref, 0, 0), do: base

  defp attach_failures(base, ref, 0, _failures),
    do: maybe_put(base, :first_failure, decode_failure(:atomics.get(ref, 6)))

  defp attach_failures(base, ref, _open_until, _failures) do
    base
    |> maybe_put(:first_failure, decode_failure(:atomics.get(ref, 6)))
    |> maybe_put(:opened_by, decode_failure(:atomics.get(ref, 7)))
  end

  @doc """
  `status/1` of every location of the instance: those with a breaker, and the
  locations of the placement that have none yet, which are closed. The state of
  the feed is under `:feed`.
  """
  @spec statuses(map) :: %{String.t() => map}
  def statuses(config) do
    known =
      case :ets.whereis(config.breakers) do
        :undefined -> []
        _ -> :ets.tab2list(config.breakers)
      end

    unused =
      case Alambique.Placement.locations(config) do
        {:ok, locations} -> Enum.map(locations, & &1.id)
        _ -> []
      end

    closed = status(new(config.breaker, %{}))

    Map.new(unused, &{&1, Map.put(closed, :feed, closed)})
    |> Map.merge(
      Map.new(known, fn {id, default, feed} ->
        {id, Map.put(status(default), :feed, status(feed))}
      end)
    )
  end

  @doc "Whether `breaker` is open or half-open."
  @spec open?(t) :: boolean
  def open?(%{ref: ref}), do: :atomics.get(ref, 1) != 0

  @doc """
  Records a request killed at its deadline, which never reported; `where` is
  the `{operation, phase}` its process was in (`Store.Phase.of/1`). It counts
  unless the request had not started network I/O (`:queued`, `:checked_out`) or
  had already received a non-5xx answer (`:received`). Only a closed breaker
  counts it: a probe that hangs is given up by its own timeout.
  """
  @spec timed_out(term, {atom, Phase.phase()} | nil) :: :ok
  def timed_out({__MODULE__, %{breaker: breaker}}, where) do
    {operation, phase} = where || {nil, :queued}

    if local_deadline_phase?(phase) do
      report(breaker, operation, :local, false, nil)
    else
      reason = timeout_reason(phase)
      report(breaker, operation, reason, true, nil)
      failed(breaker, :closed, encode_failure(reason, operation))
    end

    :ok
  end

  def timed_out({Alambique.Store.Metered, %{store: store}}, where), do: timed_out(store, where)
  def timed_out(_store, _where), do: :ok

  @doc "`:store_unavailable` for a reason that is, or ends in, the breaker's answer."
  @spec classify(term) :: term
  def classify(:store_unavailable), do: :store_unavailable

  def classify(reason) when is_tuple(reason) and tuple_size(reason) > 1,
    do:
      if(classify(elem(reason, tuple_size(reason) - 1)) == :store_unavailable,
        do: :store_unavailable,
        else: reason
      )

  def classify(reason), do: reason

  @impl true
  def location(%{store: store}), do: Alambique.Store.location(store)

  @impl true
  def put(s, key, body, condition, meta),
    do: through(s, :put, fn m, c -> m.put(c, key, body, condition, meta) end)

  @impl true
  def get(s, key), do: through(s, :get, fn m, c -> m.get(c, key) end)

  @impl true
  def get(s, key, max_bytes),
    do: through(s, :get, fn m, c -> Alambique.Store.call_get({m, c}, key, max_bytes) end)

  @impl true
  def head(s, key), do: through(s, :head, fn m, c -> m.head(c, key) end)

  @impl true
  def get_range(s, key, offset, length),
    do: through(s, :get_range, fn m, c -> m.get_range(c, key, offset, length) end)

  @impl true
  def get_range(s, key, offset, length, etag) do
    through(s, :get_range, fn m, c ->
      Alambique.Store.call_get_range({m, c}, key, offset, length, etag)
    end)
  end

  @impl true
  def list(s, prefix, start_after, limit),
    do: through(s, :list, fn m, c -> m.list(c, prefix, start_after, limit) end)

  @impl true
  def delete(s, key), do: through(s, :delete, fn m, c -> m.delete(c, key) end)

  defp through(%{store: {m, c}, breaker: breaker}, operation, fun) do
    case admit(breaker) do
      :reject ->
        {:error, :store_unavailable}

      ticket ->
        Phase.begin(operation)

        {result, phase} =
          try do
            {fun.(m, c), elem(Phase.current(), 1)}
          after
            Phase.finish()
          end

        record(breaker, ticket, result, operation, phase)
        result
    end
  end

  # `:closed` goes through; `{:probe, open_until}` is the one request of a
  # half-open breaker; the others are rejected.
  defp admit(%{ref: ref} = breaker) do
    case :atomics.get(ref, 1) do
      0 ->
        :closed

      open_until ->
        now = breaker.now.()

        with true <- now >= open_until,
             probe_until = :atomics.get(ref, 3),
             true <- probe_until == 0 or now >= probe_until,
             :ok <-
               :atomics.compare_exchange(
                 ref,
                 3,
                 probe_until,
                 nonzero(now + breaker.probe_timeout_ms)
               ) do
          {:probe, open_until}
        else
          _ -> :reject
        end
    end
  end

  defp record(breaker, ticket, result, operation, phase) do
    case outcome(result, phase) do
      :ok ->
        succeeded(breaker, ticket)

      {:failure, reason} ->
        report(breaker, operation, reason, true, crash(result))
        failed(breaker, ticket, encode_failure(reason, operation))

      :local ->
        report(breaker, operation, :local, false, crash(result))
        abandoned(breaker, ticket)
    end
  end

  # What a result says about the store, given how far the request got.
  defp outcome({:error, reason}, phase), do: error_outcome(reason, phase)
  defp outcome(_ok, _phase), do: :ok

  defp error_outcome(reason, _phase) when reason in [:not_found, :precondition_failed], do: :ok
  defp error_outcome({:too_large, _size, _max}, _phase), do: :ok

  defp error_outcome({:http, status, _}, _phase) when is_integer(status),
    do: if(status >= 500, do: {:failure, {:http, status}}, else: :ok)

  defp error_outcome(_reason, phase) when phase in [:queued, :checked_out], do: :local

  defp error_outcome({tag, kind, reason}, _phase)
       when tag in [:store_crashed, :request_crashed],
       do: crash_outcome(tag, kind, reason)

  defp error_outcome(reason, phase), do: transport_outcome(unwrap_reason(reason), phase)

  defp crash_outcome(tag, kind, reason) do
    cond do
      Crash.local?(kind, reason) -> :local
      tag == :store_crashed -> {:failure, :crashed}
      true -> {:failure, :transport}
    end
  end

  defp unwrap_reason(%{__struct__: _, reason: reason}), do: reason
  defp unwrap_reason(reason), do: reason

  defp transport_outcome(reason, _phase) when reason in [:pool_timeout, :pool_not_available],
    do: :local

  defp transport_outcome(:timeout, phase), do: {:failure, timeout_reason(phase)}
  defp transport_outcome(_reason, _phase), do: {:failure, :transport}

  defp local_deadline_phase?(phase), do: phase in [:queued, :checked_out, :received]

  # A timeout while opening a connection is the store not accepting it; a store
  # that does not say how far it got is taken to have been sent the request.
  defp timeout_reason(:connecting), do: :timeout_connect
  defp timeout_reason(_phase), do: :timeout_recv

  # The crash of the store call, if the result is one.
  defp crash({:error, {tag, kind, reason}}) when tag in [:store_crashed, :request_crashed],
    do: {kind, reason}

  defp crash(_result), do: nil

  defp report(breaker, operation, reason, counted, crash) do
    {kind, detail} =
      case crash do
        {kind, reason} -> {kind, Crash.summary(kind, reason, breaker.detail_limit)}
        nil -> {nil, nil}
      end

    metadata = %{
      operation: operation,
      reason: reason,
      counted: counted,
      kind: kind,
      detail: detail
    }

    Telemetry.emit([:store, :failure], Map.merge(breaker.meta, metadata))
    if kind, do: log_crash(breaker, metadata)
  end

  # At most one line every `log_interval_ms`, claimed with a compare-and-swap.
  defp log_crash(%{ref: ref} = breaker, metadata) do
    now = breaker.now.()
    last = :atomics.get(ref, 5)

    if (last == 0 or now - last >= breaker.log_interval_ms) and
         :atomics.compare_exchange(ref, 5, last, nonzero(now)) == :ok do
      Logger.warning(fn ->
        "Alambique store #{inspect(breaker.meta[:location])} #{metadata.operation} crashed " <>
          "(#{metadata.reason}, counted: #{metadata.counted}): #{metadata.kind} #{metadata.detail}"
      end)
    end

    :ok
  end

  # A local failure says nothing about the store: the run stays as it is, and a
  # probe that ends so is given up, so that the next request is the probe.
  defp abandoned(%{ref: ref}, {:probe, open_until}) do
    if :atomics.get(ref, 1) == open_until, do: :atomics.put(ref, 3, 0)
    :ok
  end

  defp abandoned(_breaker, :closed), do: :ok

  # Anything but a closed breaker ignores the requests that started before it
  # opened.
  defp succeeded(%{ref: ref}, :closed) do
    if :atomics.get(ref, 2) != 0 and :atomics.get(ref, 1) == 0 do
      :atomics.put(ref, 6, 0)
      :atomics.put(ref, 7, 0)
      :atomics.put(ref, 2, 0)
    end

    :ok
  end

  defp succeeded(%{ref: ref} = breaker, {:probe, open_until}) do
    if :atomics.compare_exchange(ref, 1, open_until, 0) == :ok do
      :atomics.put(ref, 2, 0)
      :atomics.put(ref, 3, 0)
      :atomics.put(ref, 4, wall_ms())
      :atomics.put(ref, 6, 0)
      :atomics.put(ref, 7, 0)
      Telemetry.emit([:store, :breaker, :close], breaker.meta)
    end

    :ok
  end

  defp failed(%{ref: ref} = breaker, :closed, failure) do
    if :atomics.get(ref, 1) == 0 do
      count = :atomics.add_get(ref, 2, 1)
      record_streak_start(ref, count, failure)
      if count >= breaker.failures, do: open(breaker, 0, :failures, failure)
    end

    :ok
  end

  defp failed(breaker, {:probe, open_until}, failure),
    do: open(breaker, open_until, :probe_failed, failure)

  defp open(%{ref: ref} = breaker, from, reason, failure) do
    if :atomics.compare_exchange(ref, 1, from, nonzero(breaker.now.() + cooldown(breaker))) == :ok do
      :atomics.put(ref, 3, 0)
      :atomics.put(ref, 4, wall_ms())
      record_first_failure(ref, failure)
      :atomics.put(ref, 7, failure)

      first = decode_failure(:atomics.get(ref, 6)) || decode_failure(failure)

      meta =
        breaker.meta
        |> Map.put(:reason, reason)
        |> Map.put(:first_failure, first)
        |> Map.put(:opened_by, decode_failure(failure))

      Telemetry.emit([:store, :breaker, :open], %{cooldown_ms: breaker.cooldown_ms}, meta)
    end

    :ok
  end

  defp record_streak_start(ref, 1, failure) do
    if :atomics.get(ref, 1) == 0,
      do: :atomics.put(ref, 6, failure),
      else: record_first_failure(ref, failure)
  end

  defp record_streak_start(ref, _count, failure), do: record_first_failure(ref, failure)

  defp record_first_failure(ref, failure) do
    _ = :atomics.compare_exchange(ref, 6, 0, failure)
    :ok
  end

  # Packs a counted failure into one 64-bit atomic slot (LSB -> MSB):
  # bits 0..2 reason tag (1..5; 0 = none), bits 3..6 operation (0..6),
  # bits 7..22 HTTP status (0 for non-HTTP).
  defp encode_failure(reason, operation) do
    {tag, status} = encode_reason(reason)
    op = encode_operation(operation)
    Bitwise.bor(tag, Bitwise.bor(Bitwise.bsl(op, 3), Bitwise.bsl(status, 7)))
  end

  defp encode_reason(:timeout_recv), do: {1, 0}
  defp encode_reason(:timeout_connect), do: {2, 0}
  defp encode_reason(:transport), do: {3, 0}
  defp encode_reason(:crashed), do: {4, 0}
  defp encode_reason({:http, status}), do: {5, min(max(status, 0), 0xFFFF)}

  defp encode_operation(:put), do: 1
  defp encode_operation(:get), do: 2
  defp encode_operation(:head), do: 3
  defp encode_operation(:get_range), do: 4
  defp encode_operation(:list), do: 5
  defp encode_operation(:delete), do: 6
  defp encode_operation(_), do: 0

  defp decode_failure(0), do: nil

  defp decode_failure(code) do
    tag = Bitwise.band(code, 0x7)
    op = decode_operation(Bitwise.band(Bitwise.bsr(code, 3), 0xF))
    status = Bitwise.band(Bitwise.bsr(code, 7), 0xFFFF)
    {reason, class} = decode_reason(tag, status)
    %{reason: reason, class: class, operation: op}
  end

  defp decode_reason(1, _status), do: {:timeout_recv, :timeout}
  defp decode_reason(2, _status), do: {:timeout_connect, :timeout}
  defp decode_reason(3, _status), do: {:transport, :transport}
  defp decode_reason(4, _status), do: {:crashed, :crash}
  defp decode_reason(5, status), do: {{:http, status}, :http}

  defp decode_operation(1), do: :put
  defp decode_operation(2), do: :get
  defp decode_operation(3), do: :head
  defp decode_operation(4), do: :get_range
  defp decode_operation(5), do: :list
  defp decode_operation(6), do: :delete
  defp decode_operation(_), do: nil

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, value), do: Map.put(map, key, value)

  # Jitter keeps the nodes of a cluster from probing the store together.
  defp cooldown(%{cooldown_ms: ms, jitter: jitter}), do: ms + round(ms * jitter * :rand.uniform())

  # 0 means none, and a monotonic time may be 0.
  defp nonzero(0), do: 1
  defp nonzero(ms), do: ms
end
