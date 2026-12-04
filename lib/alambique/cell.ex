defmodule Alambique.Cell do
  @moduledoc false
  # One awake cell (design §7): a process that owns the lease and the SQLite
  # connection of one cell and serves every call for it.
  #
  # Group commit (design §6) comes from the mailbox. A write commits locally
  # and waits for a `:flush` message that is queued behind everything already
  # in the mailbox; the flush encodes all those commits as one batch and hands
  # it to an upload process. With a pipeline deeper than one, later batches are
  # encoded while earlier ones upload; callers are answered only in TXID order,
  # when a batch and every batch before it have landed (`Cell.Pipe`).

  # What the supervisor waits for a cell to stop; the release compaction of a
  # stop fits in it.
  @shutdown_ms 30_000

  use GenServer, restart: :temporary, shutdown: @shutdown_ms

  require Alambique.Cell.Layout

  alias Alambique.{
    Admission,
    Config,
    DiskFull,
    Fault,
    Freeze,
    Inflight,
    Lease,
    Membership,
    Telemetry
  }

  alias Alambique.Cell.{
    Call,
    Checkpoint,
    Cleanup,
    Facts,
    Hydration,
    Idle,
    Layout,
    Local,
    Options,
    Pipe,
    Pipeline,
    Refresh,
    Shutdown,
    State,
    Wake
  }

  alias Alambique.Feed.Publisher
  alias Alambique.Store.{Breaker, Metered}

  # Lifecycle

  # Options: `:takeover`, `%{reason: term, epoch: pos_integer | nil}`, and
  # `:lease_seen`, the lease the router read (see `State`).
  @spec start_link({Config.t(), String.t()} | {Config.t(), String.t(), keyword}) ::
          GenServer.on_start()
  def start_link({config, id}), do: start_link({config, id, []})

  def start_link({config, id, opts}) do
    # The registry value is the cell's published load (see `load/2`).
    load = Facts.new()

    GenServer.start_link(__MODULE__, {config, id, opts, load},
      name: {:via, Registry, {config.registry, id, load}}
    )
  end

  @spec whereis(Config.t(), String.t()) :: pid | nil
  def whereis(config, id) do
    with {pid, _load} <- find(config, id), do: pid
  end

  @doc false
  # The process of `id` and its load counter, from one registry lookup.
  @spec find(Config.t(), String.t()) :: {pid, :atomics.atomics_ref()} | nil
  def find(config, id) do
    # The registry drops a dead process a moment after its exit.
    case Registry.lookup(config.registry, id) do
      [{pid, load}] -> if Process.alive?(pid), do: {pid, load}
      [] -> nil
    end
  end

  @doc """
  The calls waiting on the cell process of `id` on this node, without a call
  into it: the calls sent and not yet answered or parked plus the callers
  it accepted and has not answered (`State.load`). Other messages of the
  mailbox do not count. Also whether the wake is still running (`waking?/1`).
  `:none` when it has no process.
  """
  @spec load(Config.t(), String.t()) :: {:ok, non_neg_integer, boolean} | :none
  def load(config, id) do
    with [{pid, load}] <- Registry.lookup(config.registry, id),
         {:ok, pending} <- pending(pid, load) do
      {:ok, pending, waking?(load)}
    else
      _ -> :none
    end
  end

  @doc false
  # The slots are described in `Facts`.
  @spec pending(pid, :atomics.atomics_ref()) :: {:ok, non_neg_integer} | :none
  def pending(pid, load) do
    if Process.alive?(pid),
      do: {:ok, pending_calls(load)},
      else: :none
  end

  @doc false
  @spec pending_calls(:atomics.atomics_ref()) :: non_neg_integer
  def pending_calls(load),
    do: :atomics.get(load, Layout.slot(:callers)) + :atomics.get(load, Layout.slot(:admitted))

  @doc false
  # The process of `id` unless it already stopped serving and only has to
  # exit: it is alive for the time it closes its database and releases the
  # lease, and is no longer the owner then.
  @spec serving(Config.t(), String.t()) :: pid | nil
  def serving(config, id) do
    with {pid, load} <- find(config, id),
         do: if(:atomics.get(load, Layout.slot(:stopped)) == 0, do: pid)
  end

  @doc false
  # The monotonic ms of the last call, `nil` until the wake ends.
  @spec last_used(:atomics.atomics_ref()) :: integer | nil
  def last_used(load) do
    case :atomics.get(load, Layout.slot(:last_used)) do
      0 -> nil
      last -> last
    end
  end

  @doc false
  # The wake has not ended: `last_used` is set when the cell starts serving.
  @spec waking?(:atomics.atomics_ref()) :: boolean
  def waking?(load), do: :atomics.get(load, Layout.slot(:last_used)) == 0

  @doc false
  @spec wal_bytes(:atomics.atomics_ref()) :: non_neg_integer
  def wal_bytes(load), do: :atomics.get(load, Layout.slot(:wal_bytes))

  @doc false
  # Counts a call before it is sent, so it counts while it waits in the
  # mailbox, while it runs and after its caller gave up; `handle_call/3`
  # takes it back. The increment is atomic, so no more than `max` calls are
  # ever admitted: the one that finds the count past `max` gives its place
  # back and is refused. The callers the cell accepted (slot 1) only grow
  # from calls already admitted, so the sum never under-counts.
  # A hibernation is not counted: callers outside the router send it too.
  @spec admit(:atomics.atomics_ref(), pos_integer) :: :ok | :busy
  def admit(load, max) do
    admitted = Layout.slot(:admitted)

    if :atomics.add_get(load, admitted, 1) + :atomics.get(load, Layout.slot(:callers)) <= max do
      :ok
    else
      :atomics.sub(load, admitted, 1)
      :busy
    end
  end

  @doc false
  # Runs on the node of a previous owner: its cell for `id`, if still serving
  # an older epoch than `epoch`, checks its lease now.
  @spec superseded(atom, String.t(), pos_integer) :: :ok
  def superseded(name, id, epoch) do
    with pid when is_pid(pid) <- whereis(Config.fetch!(name), id),
         do: send(pid, {:superseded, epoch})

    :ok
  rescue
    ArgumentError -> :ok
  end

  @doc false
  # A third of the TTL, spread by `lease_renew_jitter` so that cells woken
  # together do not renew together.
  @spec renew_interval(Config.t()) :: pos_integer
  def renew_interval(config) do
    base = div(config.ttl_ms, 3)
    spread = trunc(base * config.renew_jitter)
    base + :rand.uniform(2 * spread + 1) - spread - 1
  end

  @impl true
  def init({config, id, opts, load}) do
    Process.flag(:trap_exit, true)

    state = %State{
      config: config,
      id: id,
      path: Local.db_path(config, id),
      inflight: Inflight.open(config, id, :cell),
      pipe: Pipe.new(config),
      load: load,
      origin: %{
        takeover: opts[:takeover],
        lease_seen: opts[:lease_seen],
        holder: opts[:holder],
        trips: nil
      }
    }

    Facts.put(load, :wake_started_at, System.system_time(:millisecond))
    Facts.put(load, :wake_started_at_mono, System.monotonic_time(:millisecond))

    # Last: nothing after it can fail, so a slot is never held by a cell that
    # never started.
    Admission.waking(config, self())
    {:ok, state, {:continue, :wake}}
  end

  # Every callback runs with the marker busy (design §10): they are the only
  # places where the cell process runs native code.
  @impl true
  def handle_continue(:wake, state), do: wake(state)

  @impl true
  def handle_call(request, from, state), do: Call.handle(request, from, state)

  @impl true
  # The refresh of the options does its own marking: only the pragma runs
  # native code, and the marker must not stay busy while the cell waits.
  def handle_info({:options_resolved, gen, result}, %State{refresh: %{gen: gen}} = state),
    do: state |> Refresh.resolved(result) |> tracked(true)

  def handle_info({:DOWN, mon, :process, _pid, reason}, %State{refresh: %{mon: mon}} = state),
    do: state |> Refresh.worker_down(reason) |> tracked(true)

  def handle_info(message, state) do
    state.inflight |> Inflight.busy(fn -> info(message, state) end) |> tracked(measures?(message))
  end

  @impl true
  def terminate(reason, state), do: Shutdown.terminate(reason, state, @shutdown_ms)

  # Wake

  # The cell holds a wake slot before any work: its caller's, or its own if
  # that caller died (design §7). Without one it does not wake, and the
  # callers already routed to it get the same `:overloaded` as any wake.
  #
  # The options of the cell are resolved outside the busy marker: the wait
  # for the callback runs no native code, and a VM crash during it must not
  # mark the cell as crashed (design §10).
  defp wake(state) do
    Fault.point(:cell_before_take_over, %{cell: state.id})

    case Admission.take_over(state.config, state.origin.holder) do
      :ok ->
        started = System.monotonic_time()

        {options, info} =
          case Options.resolve(state.config, state.id) do
            {:ok, opts, info} -> {{:ok, opts}, info}
            {:error, message, info} -> {{:error, message}, info}
          end

        Inflight.busy(state.inflight, fn -> run_wake(state, options, info, started) end)

      {:error, reason} ->
        {:stop, {:shutdown, {:wake_failed, reason}}, %{state | mode: :stopped}}
    end
  end

  defp run_wake(state, options, info, started) do
    {:reductions, reductions} = Process.info(self(), :reductions)

    # The options are resolved once: the wake re-enters its fence on
    # `:txid_taken` and must not call the callback again.
    result =
      case options do
        {:ok, opts} -> Wake.run(%{state | cell_opts: opts})
        {:error, message} -> {:error, {:cell_options, message}, state}
      end

    case result do
      {:ok, state} -> wake_done(state, info, started, reductions)
      {:error, reason, state} -> wake_failed(state, reason, info, started, reductions)
    end
  end

  defp wake_done(state, info, started, reductions) do
    Admission.end_wake(state.config, self())
    Admission.recovered(state.config, state.id)
    {state, requests, store_time} = Wake.unmeter(state)

    Telemetry.span_stop(
      [:cell, :wake],
      started,
      wake_measurements(requests, store_time, reductions, info),
      %{
        cell: state.id,
        location: state.location.id,
        result: :ok,
        options: info.source,
        clamped: info.clamped,
        repaired: info.repaired,
        epoch: state.lease.epoch,
        txid: state.repl.txid,
        source: state.source,
        requests: requests
      }
    )

    notify_previous(state)
    {:noreply, serve(state)}
  end

  defp wake_failed(state, reason, info, started, reductions) do
    reason = reason |> DiskFull.classify() |> Breaker.classify()
    Admission.end_wake(state.config, self())
    {state, requests, store_time} = Wake.unmeter(state)

    Telemetry.span_stop(
      [:cell, :wake],
      started,
      wake_measurements(requests, store_time, reductions, info),
      %{
        cell: state.id,
        result: :error,
        options: info.source,
        reason: reason,
        requests: requests
      }
    )

    # The wake failed: the release answer changes nothing, it logs its failure.
    _ = Shutdown.abandon(state)
    {:stop, {:shutdown, {:wake_failed, reason}}, %{state | mode: :stopped}}
  end

  # The requests of the wake, the time they took summed, the reductions the
  # cell process ran since the wake began and the time of the options callback.
  defp wake_measurements(requests, store_time, reductions, info) do
    {:reductions, now} = Process.info(self(), :reductions)

    requests
    |> Metered.measurements()
    |> Map.merge(%{
      store_time: store_time,
      reductions: now - reductions,
      options_time: info.time
    })
  end

  # Tells the node of the previous owner, if it is a member, that its cell
  # was taken over, so the old cell checks its lease at once instead of at
  # its next renewal. Only a shortcut: fencing does not depend on it.
  defp notify_previous(
         %State{origin: %{takeover: %{previous: %{owner: owner, incarnation: inc}}}} = state
       ) do
    case Membership.node_of(state.config, owner, inc) do
      {:ok, target} when target != node() ->
        :erpc.cast(target, __MODULE__, :superseded, [
          state.config.name,
          state.id,
          state.lease.epoch
        ])

      _ ->
        :ok
    end
  end

  defp notify_previous(_state), do: :ok

  defp serve(state) do
    Process.send_after(self(), :renew, first_renewal_in(state))
    idle_timer = :erlang.start_timer(State.cell_opt(state, :idle_timeout_ms), self(), :idle)

    state = %{
      state
      | mode: :serving,
        last_active: System.monotonic_time(:millisecond),
        idle: %{state.idle | timer: idle_timer}
    }

    Checkpoint.wal_size(state)
    Facts.publish(state, true)
    Facts.put(state.load, :awake_since, System.system_time(:millisecond))
    Facts.put(state.load, :awake_since_mono, state.last_active)
    # Last: a reader that finds it set finds every fact above.
    :atomics.put(state.load, Layout.slot(:last_used), state.last_active)
    state |> Idle.arm_cache() |> Idle.arm_close()
  end

  # The first renewal counts from the put of the lease, not from the end of
  # the wake: a slow wake would otherwise leave room for only one renewal
  # before the lease runs out.
  defp first_renewal_in(%State{config: config, lease: lease} = state) do
    age = config.ttl_ms - (lease.expires_at_ms - State.now_ms(state))
    max(renew_interval(config) - age, 0)
  end

  # Timers and messages

  defp info(:flush, %State{mode: :serving} = state) do
    %{state | flush_queued: false} |> Pipeline.flush() |> step_or_stop()
  end

  defp info({:landed, ref, result}, %State{mode: :serving} = state) do
    with {:ok, state} <- Pipeline.landed(state, ref, result),
         {:ok, state} <- Checkpoint.if_due(state) do
      {:noreply, state}
    else
      {:stop, reason, state} -> Shutdown.stop_serving(state, reason)
    end
  end

  defp info({:retry_upload, ref}, %State{mode: :serving} = state) do
    state |> Pipeline.retry_upload(ref) |> step_or_stop()
  end

  defp info({:feed_published, pid, txid, time, count}, %State{mode: :serving} = state),
    do: {:noreply, state |> Publisher.published(pid, txid, time, count) |> Cleanup.arm()}

  defp info({:feed_read, pid, upto}, %State{mode: :serving} = state),
    do: {:noreply, Publisher.read_done(state, pid, upto)}

  defp info({:feed_part, ref}, %State{mode: :serving} = state),
    do: {:noreply, Publisher.continue(state, ref)}

  defp info({:timeout, ref, :feed_cleanup}, %State{mode: :serving, feed: %{cleanup: ref}} = state) do
    state |> Cleanup.on_timeout() |> step_or_stop()
  end

  defp info({:EXIT, pid, _reason}, %State{mode: :serving, feed: %{pid: pid}} = state),
    do: {:noreply, Publisher.sender_down(state, pid)}

  # A frozen cell (design §10) hibernates at its next renewal.
  defp info(:renew, %State{mode: :serving} = state) do
    if frozen?(state), do: hibernate_now(state, :frozen), else: info(:renew_lease, state)
  end

  defp info(:renew_lease, %State{mode: :serving} = state) do
    case Lease.renew(state.lease_ctx, state.lease) do
      {:ok, lease} ->
        Process.send_after(self(), :renew, renew_interval(state.config))
        {:noreply, %{state | lease: lease}}

      {:error, :lost} ->
        Shutdown.stop_serving(state, :lease_lost)

      {:error, _reason} ->
        if State.lease_valid?(state) do
          Process.send_after(self(), :renew, renew_interval(state.config))
          {:noreply, state}
        else
          Shutdown.stop_serving(state, :lease_expired)
        end
    end
  end

  # The cell was taken over: look at the lease now. `:renew` keeps its own timer.
  defp info({:superseded, epoch}, %State{mode: :serving, lease: %{epoch: current}} = state)
       when current < epoch do
    case Lease.renew(state.lease_ctx, state.lease) do
      {:ok, lease} -> {:noreply, %{state | lease: lease}}
      {:error, :lost} -> Shutdown.stop_serving(state, :lease_lost)
      {:error, _reason} -> {:noreply, state}
    end
  end

  # The idle timers carry their refs, so a message that was already queued when
  # the timer was replaced is ignored.
  defp info({:timeout, ref, :idle}, %State{mode: :serving, idle: %{timer: ref}} = state) do
    case Idle.on_idle(state) do
      {:ok, state} -> {:noreply, state}
      {:hibernate, state} -> hibernate_now(state, :idle)
    end
  end

  defp info({:timeout, ref, :idle_cache}, %State{mode: :serving, idle: %{cache: ref}} = state) do
    state |> Idle.on_idle_cache() |> step_or_stop()
  end

  defp info({:timeout, ref, :idle_close}, %State{mode: :serving, idle: %{close: ref}} = state) do
    state |> Idle.on_idle_close() |> step_or_stop()
  end

  # The lazy phase of the file (design §16) ended.
  defp info({:hydrated, pid}, %State{hydrator: pid} = state) do
    case Hydration.done(state) do
      {:ok, state} -> Call.release_parked(state)
      {:error, reason} -> Shutdown.stop_serving(state, {:hydration_failed, reason})
    end
  end

  defp info({:hydration_failed, pid, reason}, %State{hydrator: pid} = state),
    do: Shutdown.stop_serving(state, {:hydration_failed, reason})

  defp info({:EXIT, pid, reason}, %State{hydrator: pid} = state) when reason != :normal,
    do: Shutdown.stop_serving(state, {:hydration_failed, reason})

  defp info({:EXIT, pid, reason}, %State{mode: :serving} = state) when reason != :normal do
    state |> Pipeline.upload_exit(pid, reason) |> step_or_stop()
  end

  defp info(_message, state), do: {:noreply, state}

  defp step_or_stop({:ok, state}), do: {:noreply, state}
  defp step_or_stop({:stop, reason, state}), do: Shutdown.stop_serving(state, reason)

  defp hibernate_now(state, why) do
    case Shutdown.hibernate(state, why, :infinity) do
      {:ok, state, _released} -> {:stop, :normal, %{state | mode: :stopped}}
      {:stop, reason, state} -> Shutdown.stop_serving(state, reason)
    end
  end

  # One attempt: the cell cannot serve while it waits, and a retry that ran to
  # the end of the lease would leave no time for the renewal. A failed check
  # counts as not frozen; the next renewal looks again.
  defp frozen?(state), do: Freeze.check(state.repl_ctx, state.id) == {:ok, true}

  # Publishes the facts of the state after a message (`Facts`), and with
  # `measure?` the memory of the connections: most messages do not change it.
  # The state is the last element of every answer.
  defp tracked(answer, measure?) do
    case elem(answer, tuple_size(answer) - 1) do
      %State{mode: :serving} = state -> Facts.publish(state, measure?)
      _ -> :ok
    end

    answer
  end

  # The messages after which the memory is measured: the idle cache shrink,
  # the idle close and the end of the hydration.
  defp measures?({:timeout, _ref, :idle_cache}), do: true
  defp measures?({:timeout, _ref, :idle_close}), do: true
  defp measures?({:hydrated, _pid}), do: true
  defp measures?(_message), do: false
end
