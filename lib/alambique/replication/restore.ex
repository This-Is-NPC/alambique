defmodule Alambique.Replication.Restore do
  @moduledoc false
  # Rebuilds a database file from snapshots and segments (design §6).

  alias Alambique.Fault
  alias Alambique.Replication.{Budget, Chain, Codec, Format, Keys, Native, Objects, Retry}
  alias Alambique.Telemetry

  @flag Bitwise.bsl(1, 63)

  # A lazy restore (option `:lazy`) leaves the database file sparse and gives
  # `:lazy` (the page map, see `Alambique.Replication.Hydrator`), `:files`
  # (the keys the map refers to, by index), `:pins` (what each of them was
  # when it was read: ETag, epoch and size) and `:hash_bytes` (what the page
  # hashes of the files with a sidecar take) in the result.
  @type result :: %{
          required(:cell) => String.t(),
          required(:path) => Path.t(),
          required(:txid) => non_neg_integer,
          required(:checksum) => integer,
          required(:epoch) => non_neg_integer,
          required(:data) => non_neg_integer,
          required(:page_size) => pos_integer | nil,
          required(:commit) => non_neg_integer,
          required(:timestamp) => integer | nil,
          required(:segments) => non_neg_integer,
          optional(:lazy) => reference,
          optional(:files) => [String.t()],
          optional(:pins) => [{String.t() | nil, non_neg_integer, non_neg_integer}],
          optional(:hash_bytes) => non_neg_integer
        }

  @spec run(
          Codec.ctx(),
          String.t(),
          Path.t(),
          Alambique.Replication.target(),
          keyword
        ) ::
          {:ok, result} | {:error, term}
  def run(ctx, cell, dest, target, opts) do
    started = System.monotonic_time()
    deadline = Retry.deadline_in(Keyword.get(opts, :timeout_ms, ctx.timeout_ms))
    limits = limits(target)

    result =
      with {:ok, listing, sidecars} <- Objects.list_cell_sidecars(ctx, cell, deadline) do
        env = new_env(ctx, cell, dest, opts, {deadline, limits}, {listing, sidecars})
        restore_env(env)
      end

    Telemetry.span_stop(
      [:replication, :restore],
      started,
      telemetry_meta(cell, target, result)
    )

    result
  end

  defp new_env(ctx, cell, dest, opts, {deadline, limits}, {{segments, snapshots}, sidecars}) do
    %{
      ctx: ctx,
      cell: cell,
      deadline: deadline,
      limits: limits,
      segments: segments,
      by_min: Enum.group_by(segments, & &1.min),
      snapshots: snapshots,
      # Files whose page-hash sidecar is listed (design §16).
      sidecars: sidecars,
      dest: dest,
      tmp: "#{dest}.restore-#{System.unique_integer([:positive])}",
      edge_bytes: ctx.edge_bytes,
      window: min(ctx.edge_bytes, ctx.max_inflight_bytes),
      concurrency: ctx.fetch_concurrency,
      budget: Budget.new(ctx.max_inflight_bytes),
      # Weight of the file the walk is working on, held until its next read.
      current: :atomics.new(1, []),
      # Encrypted envelopes authenticate the whole object via AEAD before
      # serving any page to SQLite, so lazy ranged restores fall back to
      # whole-object restores when encryption is enabled.
      lazy: if(Codec.enabled?(ctx), do: nil, else: opts[:lazy]),
      prefetched: :ets.new(:restore_prefetched, [:set, :public]),
      heads: :ets.new(:restore_heads, [:set, :public]),
      # Page-hash sidecars read ahead (`start_sidecars/2`): by object key,
      # and the keys that were asked for.
      sidecar_bodies: :ets.new(:restore_sidecars, [:set, :public]),
      sidecar_keys: MapSet.new(),
      sidecar_tag: nil,
      # The read ahead process and the messages it and the walk exchange:
      # `{tag, :changed}` to the walk, `:room` and `:stop` to the read ahead.
      owner: self(),
      tag: make_ref(),
      reader: nil
    }
  end

  defp restore_env(env) do
    case attempt_all(env, starts(env), nil) do
      # Too little to be worth a lazy restore: read everything, from the
      # same listing and the heads already read.
      :small -> attempt_all(%{reset(env) | lazy: nil}, starts(env), nil)
      result -> result
    end
  after
    :ets.delete(env.prefetched)
    :ets.delete(env.heads)
    :ets.delete(env.sidecar_bodies)
  end

  defp telemetry_meta(cell, target, {:ok, r}),
    do: %{
      cell: cell,
      target: target,
      result: :ok,
      txid: r.txid,
      epoch: r.epoch,
      segments: r.segments
    }

  defp telemetry_meta(cell, target, {:error, reason}),
    do: %{cell: cell, target: target, result: :error, reason: reason}

  defp limits(:latest), do: %{txid: :infinity, ts: :infinity, exact: nil}
  defp limits({:txid, n}) when is_integer(n) and n >= 0, do: %{txid: n, ts: :infinity, exact: n}
  defp limits({:timestamp, ms}) when is_integer(ms), do: %{txid: :infinity, ts: ms, exact: nil}

  defp within_txid?(txid, %{txid: :infinity}), do: txid > 0
  defp within_txid?(txid, %{txid: n}), do: txid <= n

  # Snapshots newest first, then "from scratch" (a chain whose first segment
  # starts at TXID 1).
  defp starts(env) do
    snapshots =
      env.snapshots
      |> Enum.filter(&within_txid?(&1.txid, env.limits))
      |> Enum.sort_by(& &1.txid, :desc)

    Enum.map(snapshots, &{:snapshot, &1}) ++ [:scratch]
  end

  defp attempt_all(_env, [], first_error), do: first_error || {:error, :no_chain}

  defp attempt_all(env, [start | rest], first_error) do
    case attempt(env, start) do
      :small ->
        :small

      {:ok, state} ->
        finish(env, state)

      {:error, reason} = error ->
        if fatal_error?(reason), do: error, else: attempt_all(env, rest, first_error || error)
    end
  after
    _ = File.rm(env.tmp)
  end

  # Never fall back to another chain around an epoch regression, an unsupported
  # storage format version, or an encryption/authentication failure.
  defp fatal_error?({:epoch_regression, _, _, _}), do: true

  defp fatal_error?({tag, _})
       when tag in [:decryption_failed, :key_error, :unencrypted_object],
       do: true

  defp fatal_error?({_, _, reason}), do: fatal_inner?(reason)
  defp fatal_error?(_reason), do: false

  defp fatal_inner?({tag, _})
       when tag in [
              :unsupported_format,
              :invalid_format,
              :decryption_failed,
              :key_error,
              :unencrypted_object
            ],
       do: true

  defp fatal_inner?(_reason), do: false

  defp attempt(env, start) do
    _ = File.rm(env.tmp)
    {env, fetcher} = start_sidecars(env, start)

    try do
      with {:ok, reader} <- prefetch(env, start) do
        env = %{env | reader: reader}

        try do
          with {:ok, state} <- begin_chain(env, start),
               {:ok, state} <- walk(env, state) do
            check_target(env, state)
          end
        after
          stop_reader(env)
        end
      end
    after
      stop_sidecars(env, fetcher)
    end
  end

  defp empty_state do
    %{
      txid: 0,
      checksum: @flag,
      epoch: 0,
      data: 0,
      page_size: nil,
      commit: 0,
      timestamp: nil,
      segments: 0,
      # Lazy restore: the page map, the keys it refers to (newest first), what
      # each was when it was read and the size of those files.
      lazy: nil,
      files: [],
      pins: [],
      bytes: 0,
      # Bytes of the page hashes the map holds (they count against the budget
      # of the hydration).
      hash_bytes: 0
    }
  end

  # A chain from scratch starts with the file at TXID 1. When files exist but
  # none starts there, retention deleted the early history (design §9): an
  # empty database would be wrong, not old.
  defp begin_chain(env, :scratch) do
    truncated? =
      (env.segments != [] or env.snapshots != []) and not Enum.any?(env.segments, &(&1.min == 1))

    if truncated?, do: {:error, :history_truncated}, else: {:ok, empty_state()}
  end

  defp begin_chain(env, {:snapshot, snap}) do
    with {:ok, state, file, meta, ts} <- load_snapshot(env, snap),
         true <- ts_ok?(env, ts) or {:error, {:snapshot_after_target, snap.key}},
         {:ok, state, header, post} <-
           named(apply_file(env, state, file, snap.key, 0, 0), :snapshot, snap.key) do
      {:ok, advance(state, header, post, meta)}
    end
  end

  defp load_snapshot(env, snap) do
    with {:ok, state, file, meta} <- load(env, empty_state(), snap.key),
         :ok <- check_format(meta, :snapshot, snap.key),
         {:ok, state, file, {1, max, ts, _, _, _}, _} when max == snap.txid <-
           inspect_file(env, state, file, :snapshot, snap.key) do
      {:ok, state, file, meta, ts}
    else
      {:ok, _state, _file, _header, _post} -> {:error, {:bad_snapshot, snap.key}}
      {:error, _} = error -> error
    end
  end

  defp walk(env, state) do
    candidates = candidates(env, state.txid)

    case try_candidates(env, state, candidates, [], nil) do
      :end when candidates == [] ->
        if tail?(env, state), do: {:ok, state}, else: {:error, {:gap, state.txid + 1}}

      :end ->
        {:ok, state}

      {:ok, state} ->
        Fault.point(:repl_mid_restore, %{cell: env.cell, txid: state.txid})
        walk(env, state)

      {:error, _} = error ->
        error
    end
  end

  # The files that start right after `txid` and end inside the target, the one
  # that reaches furthest first. Looked up by start, so that planning a chain
  # takes time linear in its length.
  defp candidates(env, txid) do
    env.by_min
    |> Map.get(txid + 1, [])
    |> Enum.filter(&within_txid?(&1.max, env.limits))
    |> Enum.sort_by(&{-&1.max, &1.level})
  end

  # The files left past the chain inside the target are a tail (design §6,
  # R3), or nothing. Otherwise files are missing, for example after an
  # interrupted retention run, and stopping here would return an older state
  # as if it were the target.
  defp tail?(env, state) do
    segments =
      Enum.filter(env.segments, fn seg ->
        seg.min > state.txid and within_txid?(seg.min, env.limits) and
          (seg.min > state.txid + 1 or within_txid?(seg.max, env.limits))
      end)

    snapshots =
      Enum.filter(env.snapshots, &(&1.txid > state.txid and within_txid?(&1.txid, env.limits)))

    Chain.tail?(segments, snapshots, state.txid)
  end

  # Every candidate was stamped after the target. That proves where the target
  # lies only if one of them is a single TXID; merged files alone would hide
  # a finer file that is missing (design §9, retention).
  defp coarse?([]), do: false
  defp coarse?(late), do: not Enum.any?(late, &(&1.min == &1.max))

  # Applies the first candidate that fits. A candidate from an older epoch
  # than the chain so far is never applied (R2). If nothing else fits, the
  # chain ends there when what is left is a tail (R3), else it is an error
  # rather than a silently shorter chain.
  defp try_candidates(_env, _state, [], _skipped, error) when error != nil, do: error

  defp try_candidates(env, state, [], skipped, nil) do
    late = for {:late, seg} <- skipped, do: seg

    case Enum.find(skipped, &match?({:epoch, _, _}, &1)) do
      {:epoch, key, epoch} ->
        if tail?(env, state),
          do: :end,
          else: {:error, {:epoch_regression, key, epoch, state.epoch}}

      nil ->
        if coarse?(late), do: {:error, {:history_coarse, state.txid + 1}}, else: :end
    end
  end

  defp try_candidates(env, state, [seg | rest], skipped, error) do
    case check_candidate(env, state, seg, skipped) do
      {:ok, state1, file, meta} ->
        env
        |> apply_candidate(state, {state1, file, meta}, seg)
        |> after_apply(env, state, {rest, skipped, error})

      {:skip, skipped} ->
        try_candidates(env, state, rest, skipped, error)

      {:range, false} ->
        try_candidates(env, state, rest, skipped, error || {:error, {:bad_segment, seg.key}})

      {:ts, false} ->
        try_candidates(env, state, rest, [{:late, seg} | skipped], error)

      {:error, _} = e ->
        e
    end
  end

  defp after_apply({:mismatch, mismatch}, env, state, {rest, skipped, error}),
    do: try_candidates(env, state, rest, skipped, error || mismatch)

  defp after_apply(result, _env, _state, _rest), do: result

  defp check_candidate(env, state, seg, skipped) do
    with {:ok, state1, file, meta} <- load(env, state, seg.key),
         :ok <- check_format(meta, :segment, seg.key),
         epoch = Objects.epoch_of(meta),
         {:epoch, true} <- {:epoch, epoch >= state.epoch} |> or_skip(skipped, seg, epoch),
         {:ok, state1, file, {min, max, ts, _, _, _}, _} <-
           inspect_file(env, state1, file, :segment, seg.key),
         {:range, true} <- {:range, min == seg.min and max == seg.max},
         {:ts, true} <- {:ts, ts_ok?(env, ts)} do
      {:ok, state1, file, meta}
    end
  end

  defp apply_candidate(env, state, {state1, file, meta}, seg) do
    case apply_file(env, state1, file, seg.key, state.checksum, state.page_size || 0) do
      {:ok, state1, header, post} ->
        {:ok, advance(state1, header, post, meta)}

      {:error, {:pre_apply_mismatch, _, _}} = mismatch ->
        {:mismatch, wrap(mismatch, :segment, seg.key)}

      other ->
        wrap(other, :segment, seg.key)
    end
  end

  defp or_skip({:epoch, true} = ok, _skipped, _seg, _epoch), do: ok

  defp or_skip({:epoch, false}, skipped, seg, epoch),
    do: {:skip, [{:epoch, seg.key, epoch} | skipped]}

  defp check_target(%{limits: %{exact: n}}, %{txid: txid}) when n != nil and txid != n,
    do: {:error, {:target_not_reached, txid}}

  defp check_target(_env, state), do: {:ok, state}

  defp advance(state, {_min, max, ts, commit, _pre, page_size}, post, meta) do
    %{
      state
      | txid: max,
        checksum: post,
        epoch: max(state.epoch, Objects.epoch_of(meta)),
        data: Objects.data_of(meta, max),
        page_size: page_size,
        commit: commit,
        timestamp: ts,
        segments: state.segments + 1
    }
  end

  # A lazy restore ends with the plan: the file is sized and served through
  # the VFS from now on. A chain that is small enough to download at once is
  # restored in full instead.
  defp finish(%{lazy: lazy} = env, %{lazy: handle} = state) when lazy != nil and handle != nil do
    if state.bytes < lazy.min_bytes do
      _ = File.rm(env.dest)
      :small
    else
      case Native.lazy_ready(handle) do
        :ok ->
          {:ok,
           state
           |> Map.update!(:files, &Enum.reverse/1)
           |> Map.update!(:pins, &Enum.reverse/1)
           |> Map.drop([:bytes])
           |> Map.merge(%{cell: env.cell, path: env.dest})}

        {:error, reason} ->
          {:error, {:lazy, reason}}
      end
    end
  end

  defp finish(env, state) do
    state = Map.drop(state, [:lazy, :files, :pins, :bytes, :hash_bytes])

    # A write the disk refuses (`:enospc`) fails the restore: the caller sees
    # `:disk_full` (design §6.2).
    with :ok <- Fault.check(:restore_install, %{cell: env.cell, path: env.tmp}),
         :ok <- if(state.txid == 0, do: File.write(env.tmp, ""), else: :ok),
         :ok <- sync_file(env.tmp),
         _ = File.rm(env.dest <> "-wal"),
         _ = File.rm(env.dest <> "-shm"),
         :ok <- File.rename(env.tmp, env.dest) do
      {:ok, Map.merge(state, %{cell: env.cell, path: env.dest})}
    end
  end

  defp sync_file(path) do
    with {:ok, io} <- :file.open(path, [:read, :write, :raw, :binary]),
         :ok <- :file.sync(io) do
      _ = :file.close(io)
    end
  end

  # Reading a file of the chain. Whole files go into the database file one
  # after the other; a lazy restore reads the edges of each (header, page
  # index, trailer) and lets the page map point at the frames in the store.

  defp load(%{lazy: nil} = env, state, key) do
    with {:ok, body, meta} <- fetch(env, key), do: {:ok, state, {:body, body}, meta}
  end

  defp load(env, state, key) do
    with {:ok, {head, tail, total}, meta} <- edges(env, key) do
      pin = {Map.get(meta, "etag"), Objects.epoch_of(meta)}
      {:ok, state, {:edges, head, tail, total, pin}, meta}
    end
  end

  defp check_format(meta, kind, key) do
    case Format.validate_meta(meta) do
      :ok -> :ok
      {:error, reason} -> {:error, {kind, key, reason}}
    end
  end

  defp inspect_file(_env, state, {:body, body} = file, kind, key) do
    with :ok <- wrap_ok(Format.validate_ltx_header(body), kind, key),
         {:ok, header, post} <- wrap(Native.ltx_info(body, false), kind, key),
         do: {:ok, state, file, header, post}
  end

  defp inspect_file(env, state, {:edges, head, tail, total, pin}, kind, key) do
    with :ok <- wrap_ok(Format.validate_ltx_header(head), kind, key),
         {:ok, state} <- ensure_lazy_named(env, state, head, kind, key) do
      stage(env, state, {head, tail, total, pin}, kind, key)
    end
  end

  defp ensure_lazy_named(env, state, head, kind, key) do
    case ensure_lazy(env, state, head) do
      {:ok, state} -> {:ok, state}
      {:error, reason} -> {:error, {kind, key, reason}}
    end
  end

  defp wrap_ok(:ok, _kind, _key), do: :ok
  defp wrap_ok({:error, reason}, kind, key), do: {:error, {kind, key, reason}}

  defp stage(env, state, {head, tail, total, pin} = edges, kind, key) do
    idx = length(state.files)

    case Native.lazy_stage(state.lazy, idx, head, tail, total) do
      {:ok, header, post} ->
        hashed = stage_sidecar(env, state, idx, key, total)
        {:ok, state, {:staged, header, post, total, pin, hashed}, header, post}

      {:need_tail, n} ->
        more_tail(env, state, edges, n, {kind, key})

      {:error, reason} ->
        {:error, {kind, key, reason}}
    end
  end

  # A page index larger than the edge is read whole, past the memory budget if
  # it must be, but not past `max_object_bytes`: the file says how large its
  # index is, and it may lie.
  defp more_tail(env, state, {head, _tail, total, pin}, n, {kind, key}) do
    if n > env.ctx.max_object_bytes do
      {:error, {kind, key, too_large(key, n, env.ctx.max_object_bytes)}}
    else
      grow(env, n)

      with {:ok, tail, _total, _meta} <- range(env, key, max(total - n, 0), n),
           do: inspect_file(env, state, {:edges, head, tail, total, pin}, kind, key)
    end
  end

  # The page hashes of a file above `verify_bytes` whose sidecar was listed:
  # its pages are then checked as they arrive and the file is not read whole
  # at the end. A sidecar that cannot be read, or does not describe the file,
  # is not an error: the file is checked whole as without one. Returns the
  # bytes the hashes take.
  defp stage_sidecar(env, state, idx, key, total) do
    room = hash_room(env, state)

    with true <- total > Map.get(env.lazy, :verify_bytes, 0) and MapSet.member?(env.sidecars, key),
         true <- room > 0 or sidecar_event(env, key, :budget),
         {:ok, body} <- read_sidecar(env, key, room),
         %{level: level, min: min, max: max} <- Keys.file_info(key) do
      stage_validated_sidecar(env, state, idx, key, body, {level, min, max})
    else
      _ -> 0
    end
  end

  defp stage_validated_sidecar(env, state, idx, key, body, {level, min, max}) do
    case Format.validate_sidecar(body) do
      :ok ->
        grow(env, byte_size(body))

        case Native.lazy_stage_hashes(state.lazy, idx, body, level, min, max) do
          :ok ->
            byte_size(body)

          {:error, reason} ->
            sidecar_event(env, key, :rejected, reason)
            0
        end

      {:error, reason} ->
        sidecar_event(env, key, :rejected, reason)
        0
    end
  end

  # What the hashes of all files may take: a share of the budget of the
  # hydration that keeps its runs fitting, and never more than an object.
  defp hash_limit(env), do: min(env.ctx.max_object_bytes, div(env.ctx.max_inflight_bytes, 4))

  defp hash_room(env, state), do: hash_limit(env) - state.hash_bytes

  defp read_sidecar(env, key, room) do
    case await_sidecar(env, key) do
      {:ok, body} when byte_size(body) <= room -> {:ok, body}
      {:ok, _body} -> sidecar_event(env, key, :budget)
      :absent -> sidecar_event(env, key, :absent)
      :budget -> sidecar_event(env, key, :budget)
      {:read_failed, reason} -> sidecar_event(env, key, :read_failed, reason)
    end
  end

  # The sidecars of the files the restore will most likely need are read
  # together, from the start, beside the edges: the walk finds them there
  # instead of paying one round trip for each file before its first page. A
  # file that was not guessed has its sidecar read when the walk needs it.
  defp start_sidecars(%{lazy: nil} = env, _start), do: {env, nil}

  defp start_sidecars(env, start) do
    case for(key <- guess(env, start), MapSet.member?(env.sidecars, key), do: key) do
      [] ->
        {env, nil}

      keys ->
        # One tag for each attempt: what a failed one left is never taken for
        # the next one's.
        tag = make_ref()
        {%{env | sidecar_keys: MapSet.new(keys), sidecar_tag: tag}, spawn_fetcher(env, keys, tag)}
    end
  end

  defp spawn_fetcher(env, keys, tag) do
    %{ctx: ctx, deadline: deadline, sidecar_bodies: bodies, owner: owner} = env
    %{concurrency: concurrency, budget: budget} = env
    limit = hash_limit(env)

    spawn_link(fn ->
      keys
      |> Task.async_stream(&{&1, reserved_sidecar(budget, bodies, ctx, &1, limit, deadline)},
        max_concurrency: concurrency,
        timeout: :infinity
      )
      |> Enum.reduce(0, fn {:ok, {key, result}}, total ->
        {result, total} = within(result, total, limit)
        :ets.insert(bodies, {key, result})
        send(owner, {tag, :sidecar})
        total
      end)
    end)
  end

  # All the sidecars together stay within the limit: later ones are `:budget`.
  defp within({:ok, body}, total, limit) do
    if total + byte_size(body) <= limit,
      do: {{:ok, body}, total + byte_size(body)},
      else: {:budget, total}
  end

  defp within(result, total, _limit), do: {result, total}

  # A sidecar is reserved in the budget of the restore at the most it may be
  # before it is read, so that the ones under way hold no more than it allows
  # (a request waits for room); what is not used is given back at once, and
  # the size of what was read stays held until the walk takes it.
  # What each holds is a `{:held, key}` row of the table, so that stopping the
  # attempt gives back whatever a killed fetcher held.
  defp reserved_sidecar(budget, bodies, ctx, key, limit, deadline) do
    weight = Budget.weigh(budget, limit)

    case Budget.acquire(budget, weight, deadline) do
      :ok ->
        :ets.insert(bodies, {{:held, key}, weight})
        result = fetch_sidecar(ctx, key, limit, deadline)

        held =
          case result do
            {:ok, body} -> min(byte_size(body), weight)
            _ -> 0
          end

        :ets.insert(bodies, {{:held, key}, held})
        Budget.release(budget, weight - held)
        result

      {:error, reason} ->
        {:read_failed, reason}
    end
  end

  defp fetch_sidecar(ctx, key, limit, deadline) do
    case Objects.fetch_optional(%{ctx | max_object_bytes: limit}, Keys.sidecar(key), deadline) do
      {:ok, body, _meta} -> {:ok, body}
      :none -> :absent
      {:error, {:too_large, _, _}} -> :budget
      {:error, reason} -> {:read_failed, reason}
    end
  catch
    kind, reason -> {:read_failed, {kind, reason}}
  end

  defp await_sidecar(env, key) do
    if MapSet.member?(env.sidecar_keys, key),
      do: wait_sidecar(env, key),
      else: fetch_sidecar(env.ctx, key, hash_limit(env), env.deadline)
  end

  defp wait_sidecar(env, key) do
    case :ets.take(env.sidecar_bodies, key) do
      [{_, result}] ->
        # The walk counts it from here on (`grow/2`).
        release_held(env, key)
        result

      [] ->
        tag = env.sidecar_tag

        receive do
          {^tag, :sidecar} -> wait_sidecar(env, key)
        after
          max(env.deadline - System.monotonic_time(:millisecond), 0) ->
            {:read_failed, :timeout}
        end
    end
  end

  defp release_held(env, key) do
    case :ets.take(env.sidecar_bodies, {:held, key}) do
      [{_, weight}] -> Budget.release(env.budget, weight)
      [] -> :ok
    end
  end

  # Ends the fetcher, waits until it is gone (so that nothing more arrives),
  # gives back what its sidecars still hold and drops its messages.
  defp stop_sidecars(env, fetcher) do
    if fetcher do
      ref = Process.monitor(fetcher)
      Process.unlink(fetcher)
      Process.exit(fetcher, :kill)

      receive do
        {:DOWN, ^ref, :process, ^fetcher, _} -> :ok
      end

      for {{:held, key}, _} <- :ets.tab2list(env.sidecar_bodies), do: release_held(env, key)

      :ets.delete_all_objects(env.sidecar_bodies)
      flush({env.sidecar_tag, :sidecar})
    end

    :ok
  end

  # Always false: the caller falls back to reading the file whole.
  defp sidecar_event(env, key, result, reason \\ nil) do
    Telemetry.emit([:replication, :sidecar], %{
      cell: env.cell,
      key: key,
      result: result,
      reason: reason
    })

    false
  end

  defp apply_file(env, state, {:body, body}, _key, current, page_size) do
    case Native.apply_ltx(env.tmp, body, current, page_size) do
      {:ok, header, post} -> {:ok, state, header, post}
      other -> other
    end
  end

  defp apply_file(
         _env,
         state,
         {:staged, header, post, total, pin, hashed},
         key,
         current,
         page_size
       ) do
    {min, _max, _ts, _commit, pre, ps} = header

    cond do
      min != 1 and pre != current ->
        {:error, {:pre_apply_mismatch, pre, current}}

      page_size != 0 and ps != page_size ->
        {:error, {:invalid, "page size differs"}}

      true ->
        case Native.lazy_apply(state.lazy, length(state.files)) do
          :ok ->
            {etag, epoch} = pin

            state = %{
              state
              | files: [key | state.files],
                pins: [{etag, epoch, total} | state.pins],
                bytes: state.bytes + total,
                hash_bytes: state.hash_bytes + hashed
            }

            {:ok, state, header, post}

          {:error, reason} ->
            {:error, reason}
        end
    end
  end

  # The page map starts at the first file, whose header names the page size.
  # It creates (and empties) the database file.
  defp ensure_lazy(_env, %{lazy: handle} = state, _head) when handle != nil, do: {:ok, state}

  defp ensure_lazy(env, state, <<_::binary-size(8), page_size::32, _::binary>>) do
    with {:ok, handle} <- Native.lazy_new(env.dest, page_size, env.lazy.wait_ms) do
      _ = File.rm(env.dest <> "-wal")
      _ = File.rm(env.dest <> "-shm")
      {:ok, %{state | lazy: handle}}
    end
  end

  defp ensure_lazy(_env, _state, _head), do: {:error, {:invalid, "short file"}}

  # Edges of a file: its first and last `edge_bytes` bytes, which hold the
  # header and the trailer with the page index, and its size. Fetched ahead of
  # the walk when the chain can be guessed from the listing.
  defp edges(env, key) do
    retire(env)

    case :ets.take(env.prefetched, key) do
      [{_, result, weight}] ->
        :atomics.add(env.current, 1, weight)
        result

      [] ->
        hold(env, 2 * env.edge_bytes)
        fetch_edges(env, key)
    end
  end

  defp fetch_edges(env, key) do
    with {:ok, head, total, meta} <- range(env, key, 0, env.edge_bytes),
         {:ok, tail} <- tail(env, key, head, total) do
      {:ok, {head, tail, total}, meta}
    end
  end

  defp tail(env, _key, head, total) when total <= env.edge_bytes, do: {:ok, head}

  defp tail(env, key, _head, total) do
    with {:ok, tail, _total, _meta} <- range(env, key, total - env.edge_bytes, env.edge_bytes),
         do: {:ok, tail}
  end

  defp range(env, key, offset, length) do
    Objects.fetch_range(env.ctx, key, offset, length, env.deadline)
  end

  # Reads ahead, in parallel, the files a restore will most likely need: from
  # the start, the file that reaches furthest from the next TXID. A wrong
  # guess costs requests, not correctness: the walk reads what is missing.
  defp prefetch(env, start) do
    keys = guess(env, start)
    env = lean(env)

    if env.lazy do
      with :ok <- prefetch_edges(env, keys), do: {:ok, nil}
    else
      {:ok, prefetch_bodies(env, keys)}
    end
  end

  # The read ahead hands `env` to a task for every request. Without the
  # listing, which only the walk reads, that is a few words to copy instead of
  # the whole chain: it made a restore quadratic in the length of the chain.
  defp lean(env), do: %{env | segments: [], by_min: %{}, snapshots: []}

  defp guess(env, start) do
    first =
      case start do
        {:snapshot, snap} -> [snap.key]
        :scratch -> []
      end

    txid =
      case start do
        {:snapshot, snap} -> snap.txid
        :scratch -> 0
      end

    chain =
      Stream.unfold(txid, fn txid ->
        case candidates(env, txid) do
          [] -> nil
          [seg | _] -> {seg.key, seg.max}
        end
      end)

    first ++ Enum.to_list(chain)
  end

  # The first range of every file says its size. Files that add up to less than
  # `min_bytes` are not worth a lazy restore, so the trailers are not read.
  # What is read ahead stays under the budget; the walk reads the rest.
  defp prefetch_edges(env, keys) do
    heads = parallel(env, keys, &prefetch_head(env, &1))
    found = for {key, {:ok, total}} <- heads, do: {key, total}

    if keys != [] and length(found) == length(keys) and
         Enum.sum(for {_, total} <- found, do: total) < env.lazy.min_bytes do
      keep_heads(env, found)
      :small
    else
      parallel_each(env, found, fn {key, total} -> prefetch_tail(env, key, total) end)
      :ok
    end
  end

  # A full restore starts from the heads this one read: the first range of a
  # file is the whole file when it is small. They stay until the probes take
  # them, at most `min_bytes` of them.
  defp keep_heads(env, found) do
    for {key, _total} <- found do
      [{_, head, total, meta, weight}] = :ets.take(env.prefetched, {:head, key})
      :ets.insert(env.heads, {key, head, total, meta})
      Budget.release(env.budget, weight)
    end

    :ok
  end

  defp prefetch_head(env, key) do
    with {:ok, head, total, meta} <- range(env, key, 0, env.edge_bytes),
         weight = byte_size(head),
         :ok <- Budget.try_acquire(env.budget, weight) do
      :ets.insert(env.prefetched, {{:head, key}, head, total, meta, weight})
      {:ok, total}
    else
      _ -> :skip
    end
  end

  defp prefetch_tail(env, key, total) do
    [{_, head, ^total, meta, weight}] = :ets.take(env.prefetched, {:head, key})
    tail_weight = if total <= env.edge_bytes, do: 0, else: env.edge_bytes

    with :ok <- Budget.try_acquire(env.budget, tail_weight),
         {:ok, tail} <- tail(env, key, head, total) do
      # A short tail returns what it did not use.
      weight = weight + min(tail_weight, byte_size(tail))
      Budget.release(env.budget, tail_weight - min(tail_weight, byte_size(tail)))
      :ets.insert(env.prefetched, {key, {:ok, {head, tail, total}, meta}, weight})
    else
      :full -> Budget.release(env.budget, weight)
      {:error, _} -> Budget.release(env.budget, weight + tail_weight)
    end
  end

  # Whole files, in the order of the walk, kept in memory under the budget.
  # The first range of each says its size, and is the whole file when the file
  # is small. A task reads them `concurrency` at a time while the walk runs:
  # whenever the walk gives weight back, the task takes it for the next files
  # (`read_ahead/3`). All the files are claimed first, so that the walk waits
  # for them instead of reading them again. What an earlier attempt kept is
  # dropped.
  defp prefetch_bodies(env, keys) do
    evict(env)
    claim(env, keys)

    spawn_link(fn ->
      try do
        read_ahead(env, keys, [])
      after
        unclaim(env)
      end
    end)
  end

  defp claim(env, keys), do: :ets.insert(env.prefetched, Enum.map(keys, &{&1, :claimed, 0}))

  # `buffer` holds the probes made and not yet admitted, in order, at most
  # `concurrency` of them. A file is admitted only when it fits the budget and
  # every file before it is kept or being read, so what is kept never blocks
  # the file the walk needs next: the walk drops what is stale before it waits
  # (`await_claim/2`), and a file that does not fit alone ends the read ahead.
  defp read_ahead(env, keys, buffer) do
    flush(:room)
    {new, later} = Enum.split(keys, env.concurrency - length(buffer))
    probes = buffer ++ parallel(env, new, &probe_body(env, &1))
    {admitted, left} = admit(env, probes, [])

    read_admitted(env, admitted)

    cond do
      stopped?() or blocked?(env, left) -> :ok
      left == [] and later == [] -> :ok
      # Nothing fit and nothing new was probed: wait for the walk to free
      # room, until the deadline of the restore.
      admitted == [] and new == [] -> wait_room(env, later, left)
      true -> read_ahead(env, later, left)
    end
  end

  defp read_admitted(env, admitted) do
    Enum.each(admitted, fn {key, _head, _total, _meta} ->
      :ets.update_element(env.prefetched, key, {2, :reading})
    end)

    parallel_each(env, admitted, &prefetch_body(env, &1))
  end

  defp wait_room(env, later, left) do
    receive do
      :room -> read_ahead(env, later, left)
      :stop -> :ok
    after
      max(env.deadline - System.monotonic_time(:millisecond), 0) -> :ok
    end
  end

  # A missing file is not worth waiting for: the walk will say so. A head a
  # lazy attempt read is the probe.
  defp probe_body(env, key) do
    case :ets.take(env.heads, key) do
      [{_, head, total, meta}] ->
        {:ok, head, total, meta}

      [] ->
        Objects.fetch_range(
          Map.put(env.ctx, :missing_final, true),
          key,
          0,
          env.window,
          env.deadline
        )
    end
  end

  # The probes that fit the budget, in order, with their weight taken.
  defp admit(_env, [], admitted), do: {Enum.reverse(admitted), []}

  defp admit(env, [{key, {:ok, head, total, meta}} | rest] = probes, admitted) do
    if prefetchable?(env, total) and Budget.try_acquire(env.budget, total) == :ok do
      admit(env, rest, [{key, head, total, meta} | admitted])
    else
      {Enum.reverse(admitted), probes}
    end
  end

  defp admit(_env, probes, admitted), do: {Enum.reverse(admitted), probes}

  # A file larger than the budget is read alone by the walk; one larger than
  # the cap is refused there.
  defp prefetchable?(env, total),
    do: total <= env.ctx.max_inflight_bytes and total <= env.ctx.max_object_bytes

  # What waits at the head can never be admitted: it failed, or it is larger
  # than the budget and is read alone by the walk.
  defp blocked?(_env, []), do: false

  defp blocked?(env, [{_key, {:ok, _head, total, _meta}} | _]),
    do: not prefetchable?(env, total)

  defp blocked?(_env, _left), do: true

  defp prefetch_body(env, {key, head, total, meta}) when total <= env.window,
    do: keep(env, key, {:ok, head, meta}, total)

  defp prefetch_body(env, {key, _head, total, _meta}) do
    case Objects.fetch_optional(env.ctx, key, env.deadline) do
      {:ok, body, meta} -> keep(env, key, {:ok, body, meta}, total)
      _ -> forget(env, key, total)
    end
  end

  # Only a claimed file is kept: after the claims were dropped nobody waits
  # for the weight.
  defp keep(env, key, result, weight) do
    unless :ets.update_element(env.prefetched, key, [{2, result}, {3, weight}]),
      do: Budget.release(env.budget, weight)

    changed(env)
  end

  defp forget(env, key, weight) do
    :ets.delete(env.prefetched, key)
    Budget.release(env.budget, weight)
    changed(env)
  end

  defp unclaim(env) do
    :ets.match_delete(env.prefetched, {:_, :claimed, :_})
    changed(env)
  end

  defp changed(env), do: send(env.owner, {env.tag, :changed})

  # The walk gave weight back.
  defp room(%{reader: nil}), do: :ok
  defp room(env), do: send(env.reader, :room)

  defp stopped?, do: receive(do: (:stop -> true), after: (0 -> false))

  defp flush(message), do: receive(do: (^message -> flush(message)), after: (0 -> :ok))

  # Waits until the read ahead is gone, so that the walk and the read ahead
  # never exceed `concurrency` requests together.
  defp end_read_ahead(%{reader: nil}), do: :ok

  defp end_read_ahead(env) do
    ref = Process.monitor(env.reader)
    send(env.reader, :stop)

    receive do
      {:DOWN, ^ref, :process, _, _} -> :ok
    end
  end

  defp stop_reader(env) do
    end_read_ahead(env)
    flush({env.tag, :changed})
  end

  defp parallel_each(env, items, fun) do
    items
    |> Task.async_stream(fun, max_concurrency: env.concurrency, timeout: :infinity)
    |> Stream.run()
  end

  defp parallel(env, items, fun) do
    items
    |> Task.async_stream(&{&1, fun.(&1)}, max_concurrency: env.concurrency, timeout: :infinity)
    |> Enum.map(fn {:ok, result} -> result end)
  end

  defp ts_ok?(%{limits: %{ts: :infinity}}, _ts), do: true
  defp ts_ok?(%{limits: %{ts: limit}}, ts), do: ts <= limit

  defp named({:error, reason}, kind, key), do: {:error, {kind, key, reason}}
  defp named(ok, _kind, _key), do: ok

  defp wrap({:ok, header, post}, _kind, _key), do: {:ok, header, post}
  defp wrap({:error, reason}, kind, key), do: {:error, {kind, key, reason}}

  defp fetch(env, key) do
    retire(env)
    flush({env.tag, :changed})

    case await_claim(env, key) do
      {:ok, {:ok, body, meta}, weight} ->
        :atomics.add(env.current, 1, weight)
        {:ok, body, meta}

      :miss ->
        # Not where the read ahead is going: it ends, the walk reads alone.
        end_read_ahead(env)
        fetch_bounded(env, key)
    end
  end

  # A file the read ahead is reading is waited for, after dropping the files
  # it kept that the walk skipped, so that the budget has room for it.
  defp await_claim(env, key) do
    case :ets.lookup(env.prefetched, key) do
      [{_, state, _}] when state in [:claimed, :reading] ->
        # Not admitted yet: what is kept is stale and holds the room it needs.
        if state == :claimed, do: evict(env)

        receive do
          {tag, :changed} when tag == env.tag -> await_claim(env, key)
        after
          max(env.deadline - System.monotonic_time(:millisecond), 0) -> :miss
        end

      [{_, result, weight}] ->
        :ets.delete(env.prefetched, key)
        {:ok, result, weight}

      [] ->
        :miss
    end
  end

  # A file the prefetch did not take. Encrypted objects are always fetched and
  # authenticated whole; plaintext objects probe the first range first so small
  # files take one request and large ones size their budget before reading.
  defp fetch_bounded(env, key) do
    if Codec.enabled?(env.ctx) do
      Objects.fetch(env.ctx, key, env.deadline)
    else
      fetch_bounded_ranged(env, key)
    end
  end

  defp fetch_bounded_ranged(env, key) do
    hold(env, env.window)

    case range(env, key, 0, env.window) do
      {:ok, body, total, meta} when total <= env.window and byte_size(body) == total ->
        shrink(env, env.window - total)
        {:ok, body, meta}

      {:ok, _head, total, _meta} when total > env.ctx.max_object_bytes ->
        shrink(env, env.window)
        {:error, too_large(key, total, env.ctx.max_object_bytes)}

      {:ok, _head, total, _meta} ->
        shrink(env, env.window)
        hold(env, total)
        Objects.fetch(env.ctx, key, env.deadline)

      {:error, _} = error ->
        error
    end
  end

  # The weight of what the walk holds for the file it works on goes back to the
  # budget when it reads the next one. To fit a read, what was read ahead and
  # has not been used is dropped: the walk reads it again if it needs it.
  defp retire(env) do
    release(env, :atomics.exchange(env.current, 1, 0))
  end

  defp release(env, weight) do
    Budget.release(env.budget, weight)
    if weight > 0, do: room(env)
    :ok
  end

  # Fails closed: a file over the cap is never read.
  defp too_large(key, size, max) do
    Alambique.Store.too_large(key, size, max)
    {:too_large, size, max}
  end

  defp hold(env, bytes) do
    weight = Budget.weigh(env.budget, bytes)

    with :full <- Budget.try_acquire(env.budget, weight) do
      evict(env)
      with :full <- Budget.try_acquire(env.budget, weight), do: Budget.force(env.budget, weight)
    end

    :atomics.add(env.current, 1, weight)
  end

  defp grow(env, bytes) do
    weight = Budget.weigh(env.budget, bytes)
    evict(env)
    Budget.force(env.budget, weight)
    :atomics.add(env.current, 1, weight)
  end

  defp shrink(env, bytes) do
    release(env, bytes)
    :atomics.sub(env.current, 1, bytes)
  end

  defp evict(env) do
    for entry <- :ets.tab2list(env.prefetched), elem(entry, 1) not in [:claimed, :reading] do
      :ets.delete(env.prefetched, elem(entry, 0))
      release(env, elem(entry, tuple_size(entry) - 1))
    end

    :ok
  end

  defp reset(env) do
    retire(env)
    evict(env)
    env
  end
end
