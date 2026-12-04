defmodule Alambique.Cell.LocalCache do
  @moduledoc false
  # The local files of hibernated cells are a cache of the store (design §7.1).
  # A round adds up the size of every `<cell>.cell` directory and, while the
  # total exceeds `max_bytes`, removes the directory of the cell whose files
  # were used longest ago.
  #
  # A directory is removed only by a process that holds the id of its cell in
  # the registry of the instance, the name every cell process takes. A cell
  # that has a process (or is waking: it registers before it touches its
  # files) makes the claim fail, and a cell that wakes while the claim lasts
  # finds the registry name taken. A call that reaches the claim sees the
  # process exit with `:normal`, which the router answers by looking again
  # (design §8). So a wake and an eviction never touch the same directory.
  # A directory without a marker is not reusable either, so it goes the same way.

  require Alambique.Cell.Layout

  alias Alambique.Cell.{Facts, Layout, Local}
  alias Alambique.Compaction.Plan
  alias Alambique.{DiskFull, Replication, Telemetry}
  alias Alambique.Replication.{Chain, Format, Native, Objects, Retry}

  @type prewarm_result :: %{
          mode: :hit | :delta | :restore | :empty | :awake,
          txid: non_neg_integer,
          segments: non_neg_integer
        }

  @type catch_up_result :: %{
          mode: :hit | :delta | :skip | :awake,
          txid: non_neg_integer,
          segments: non_neg_integer
        }

  @defaults [max_bytes: 21_474_836_480, interval_ms: 60_000]

  @doc "Defaults of the `:local_cache` option."
  @spec defaults() :: keyword
  def defaults, do: @defaults

  @spec children(map) :: [Supervisor.child_spec()]
  def children(%{local_cache: nil}), do: []

  def children(config) do
    [
      %{
        id: __MODULE__,
        start:
          {Alambique.Periodic, :start_link,
           ["local cache", config.local_cache.interval_ms, fn -> sweep(config) end]}
      }
    ]
  end

  @doc """
  One round: removes the oldest directories of cells without a process until
  the total is under the limit. Returns what it did.
  """
  @spec sweep(map) :: map
  def sweep(config) do
    started = System.monotonic_time()
    dirs = scan(config)
    total = dirs |> Enum.map(& &1.bytes) |> Enum.sum()
    excess = total - config.local_cache.max_bytes

    result =
      dirs
      |> Enum.sort_by(& &1.used)
      |> Enum.reduce_while(%{evicted: 0, busy: 0, freed: 0}, fn dir, acc ->
        if excess - acc.freed <= 0, do: {:halt, acc}, else: {:cont, evict(config, dir, acc)}
      end)
      |> Map.merge(%{cells: length(dirs), bytes: total})

    Telemetry.span_stop([:local_cache, :sweep], started, result, %{instance: config.name})
    result
  end

  defp scan(config) do
    case File.ls(config.data_dir) do
      {:ok, names} ->
        for name <- names, String.ends_with?(name, ".cell"), info = info(config, name), do: info

      {:error, _} ->
        []
    end
  end

  # Size and last use of a directory; the marker is written when the cell hibernates.
  defp info(config, name) do
    dir = Path.join(config.data_dir, name)

    case File.ls(dir) do
      {:ok, files} -> summarize(name, dir, stats(dir, files))
      _ -> nil
    end
  end

  defp stats(dir, files) do
    for file <- files,
        {:ok, stat} <- [File.stat(Path.join(dir, file), time: :posix)],
        do: stat
  end

  defp summarize(name, dir, stats) do
    %{
      cell: String.replace_suffix(name, ".cell", ""),
      dir: dir,
      bytes: stats |> Enum.map(& &1.size) |> Enum.sum(),
      used: last_used(dir, stats)
    }
  end

  defp last_used(dir, stats) do
    case File.stat(Path.join(dir, "cell.db.meta"), time: :posix) do
      {:ok, stat} -> stat.mtime
      {:error, _} -> stats |> Enum.map(& &1.mtime) |> Enum.max(fn -> 0 end)
    end
  end

  defp evict(config, dir, acc) do
    task =
      Task.async(fn ->
        case Registry.register(config.registry, dir.cell, Facts.new()) do
          {:ok, _} ->
            _ = File.rm_rf(dir.dir)
            :evicted

          {:error, {:already_registered, _}} ->
            :busy
        end
      end)

    case Task.await(task, :infinity) do
      :evicted -> %{acc | evicted: acc.evicted + 1, freed: acc.freed + dir.bytes}
      :busy -> %{acc | busy: acc.busy + 1}
    end
  end

  @doc """
  Populates the local cache of `cell` up to the latest published state in the
  store without acquiring a lease or starting a cell process. Reuses an
  existing cached file via incremental delta replay when possible, falling back
  to a full restore otherwise.
  """
  @spec prewarm(map, Replication.ctx(), String.t(), keyword) ::
          {:ok, prewarm_result} | {:error, term}
  def prewarm(config, repl_ctx, cell, opts \\ []) do
    if awake?(config, cell) do
      {:ok, %{mode: :awake, txid: 0, segments: 0}}
    else
      timeout_ms = Keyword.get(opts, :timeout_ms, repl_ctx.timeout_ms)

      run_bounded(config, timeout_ms, fn stage_dir, stage_path ->
        env = prewarm_env(config, repl_ctx, cell, timeout_ms, stage_dir, stage_path)
        do_prewarm(env)
      end)
    end
  end

  @doc """
  Advances an existing local cache entry for `cell` by replaying only the delta
  segments published since its marker. Returns `{:ok, %{mode: :skip, ...}}`
  when no reusable cache entry exists or a full restore is needed instead.
  """
  @spec catch_up(map, Replication.ctx(), String.t(), keyword) ::
          {:ok, catch_up_result} | {:error, term}
  def catch_up(config, repl_ctx, cell, opts \\ []) do
    if awake?(config, cell) do
      {:ok, %{mode: :awake, txid: 0, segments: 0}}
    else
      catch_up_cached(config, repl_ctx, cell, opts)
    end
  end

  defp catch_up_cached(config, repl_ctx, cell, opts) do
    case readable_marker(Local.db_path(config, cell)) do
      nil ->
        skip_result()

      marker ->
        timeout_ms = Keyword.get(opts, :timeout_ms, repl_ctx.timeout_ms)

        run_bounded(config, timeout_ms, fn stage_dir, stage_path ->
          env = prewarm_env(config, repl_ctx, cell, timeout_ms, stage_dir, stage_path)
          do_catch_up(env, marker)
        end)
    end
  end

  defp prewarm_env(config, repl_ctx, cell, timeout_ms, stage_dir, stage_path) do
    %{
      config: config,
      ctx: repl_ctx,
      cell: cell,
      db_path: Local.db_path(config, cell),
      stage_dir: stage_dir,
      stage_path: stage_path,
      deadline: Retry.deadline_in(timeout_ms)
    }
  end

  defp awake?(config, cell) do
    case Registry.lookup(config.registry, cell) do
      [{pid, _}] -> Process.alive?(pid)
      [] -> false
    end
  end

  defp readable_marker(db_path) do
    if File.exists?(db_path), do: Local.read(db_path)
  end

  defp run_bounded(config, timeout_ms, fun) do
    stage_dir =
      Path.join([config.data_dir, "work", "prewarm-#{System.unique_integer([:positive])}"])

    stage_path = Path.join(stage_dir, "cell.db")
    task = Task.async(fn -> fun.(stage_dir, stage_path) end)

    try do
      case Task.yield(task, timeout_ms) || Task.shutdown(task, :brutal_kill) do
        {:ok, result} -> result
        {:exit, reason} -> {:error, {:pre_warm_exit, reason}}
        nil -> {:error, :timeout}
      end
    after
      _ = File.rm_rf(stage_dir)
    end
  end

  defp do_prewarm(env) do
    case readable_marker(env.db_path) do
      nil ->
        full_restore(env)

      marker ->
        case incremental_prewarm(env, marker) do
          :fallback -> full_restore(env)
          other -> other
        end
    end
  end

  defp incremental_prewarm(env, marker) do
    with {:ok, {segments, snapshots}} <- Objects.list_cell(env.ctx, env.cell, env.deadline) do
      newest = List.last(snapshots)

      cond do
        segments == [] and snapshots == [] ->
          {:ok, %{mode: :empty, txid: 0, segments: 0}}

        newest != nil and newest.txid > marker.txid ->
          :fallback

        true ->
          step_prewarm(env, marker, segments, newest)
      end
    end
  end

  defp step_prewarm(env, marker, segments, newest) do
    index = Plan.index(segments)

    case Plan.chain(index, marker.txid) do
      [] -> verify_head(env, marker)
      delta -> apply_delta(env, marker, {segments, index, newest, delta})
    end
  end

  defp verify_head(env, marker) do
    case remaining_ms(env.deadline) do
      left when left <= 0 ->
        {:error, :timeout}

      left ->
        case Replication.head(env.ctx, env.cell, timeout_ms: left) do
          {:ok, %{txid: txid, checksum: sum}}
          when txid == marker.txid and sum == marker.checksum ->
            {:ok, %{mode: :hit, txid: txid, segments: 0}}

          {:ok, nil} ->
            {:ok, %{mode: :empty, txid: 0, segments: 0}}

          {:ok, _other} ->
            :fallback

          {:error, reason} ->
            {:error, reason}
        end
    end
  end

  defp do_catch_up(env, marker) do
    with {:ok, {segments, snapshots}} <- Objects.list_cell(env.ctx, env.cell, env.deadline) do
      newest = List.last(snapshots)

      cond do
        segments == [] and snapshots == [] ->
          skip_result()

        newest != nil and newest.txid > marker.txid ->
          skip_result()

        true ->
          step_catch_up(env, marker, segments, newest)
      end
    end
  end

  defp step_catch_up(env, marker, segments, newest) do
    index = Plan.index(segments)

    case Plan.chain(index, marker.txid) do
      [] ->
        {:ok, %{mode: :hit, txid: marker.txid, segments: 0}}

      delta ->
        case apply_delta(env, marker, {segments, index, newest, delta}) do
          :fallback -> skip_result()
          other -> other
        end
    end
  end

  defp skip_result, do: {:ok, %{mode: :skip, txid: 0, segments: 0}}

  defp apply_delta(env, marker, {segments, index, newest, delta}) do
    last_txid = Plan.head(delta, marker.txid)
    after_segs = Enum.filter(segments, &(&1.min > last_txid))

    with true <- Chain.tail?(after_segs, [], last_txid) or :fallback,
         {:ok, pred_key} <- predecessor_key(index, newest, marker.txid),
         {:ok, floor_epoch} <- read_epoch(env, pred_key),
         {:ok, fetched} <- fetch_delta(env, delta),
         :ok <- copy_base(env.db_path, env.stage_dir, env.stage_path) do
      apply_fetched(env, marker, floor_epoch, fetched)
    end
  end

  defp predecessor_key(index, newest, txid) do
    case Plan.ending_at(index, txid) do
      [seg | _] -> {:ok, seg.key}
      [] when newest != nil and newest.txid == txid -> {:ok, newest.key}
      [] -> :fallback
    end
  end

  defp read_epoch(env, key) do
    case Objects.head(env.ctx, key, env.deadline) do
      {:ok, meta} -> {:ok, Objects.epoch_of(meta)}
      {:error, :not_found} -> :fallback
      {:error, reason} -> {:error, reason}
    end
  end

  defp fetch_delta(env, delta) do
    delta
    |> Task.async_stream(&fetch_segment(env, &1),
      max_concurrency: env.ctx.fetch_concurrency,
      ordered: true,
      timeout: :infinity
    )
    |> Enum.reduce_while({:ok, []}, &collect_fetched/2)
    |> case do
      {:ok, items} -> {:ok, Enum.reverse(items)}
      other -> other
    end
  end

  defp fetch_segment(env, seg) do
    case Objects.fetch(env.ctx, seg.key, env.deadline) do
      {:ok, body, meta} -> validate_segment(seg, body, meta)
      {:error, :not_found} -> :fallback
      {:error, reason} -> {:error, reason}
    end
  end

  defp validate_segment(seg, body, meta) do
    with :ok <- Format.validate_meta(meta),
         :ok <- Format.validate_ltx_header(body) do
      {:ok, {seg, body, meta}}
    else
      {:error, reason} -> {:error, {:segment, seg.key, reason}}
    end
  end

  defp collect_fetched({:ok, {:ok, item}}, {:ok, acc}), do: {:cont, {:ok, [item | acc]}}
  defp collect_fetched({:ok, :fallback}, _acc), do: {:halt, :fallback}
  defp collect_fetched({:ok, {:error, _} = error}, _acc), do: {:halt, error}
  defp collect_fetched({:exit, reason}, _acc), do: {:halt, {:error, {:task_exit, reason}}}

  defp copy_base(db_path, stage_dir, stage_path) do
    with :ok <- Local.private_dir(stage_dir),
         :ok <- File.write(stage_path, "") do
      clone_or_copy(db_path, stage_path)
    else
      {:error, reason} -> {:error, DiskFull.classify(reason)}
    end
  end

  defp clone_or_copy(db_path, stage_path) do
    case Native.reflink(db_path, stage_path) do
      {:ok, true} ->
        :ok

      _ ->
        case File.cp(db_path, stage_path) do
          :ok -> :ok
          {:error, :enoent} -> :fallback
          {:error, reason} -> {:error, DiskFull.classify(reason)}
        end
    end
  end

  defp apply_fetched(env, marker, floor_epoch, fetched) do
    init = %{
      txid: marker.txid,
      checksum: marker.checksum,
      page_size: marker.page_size,
      epoch: floor_epoch,
      applied: 0
    }

    case apply_segments(env.stage_path, fetched, init) do
      {:ok, %{applied: 0}} ->
        {:ok, %{mode: :hit, txid: marker.txid, segments: 0}}

      {:ok, acc} ->
        with :ok <- sync_file(env.stage_path),
             do: finish_install(env, acc, :delta, acc.applied)

      other ->
        other
    end
  end

  defp apply_segments(_path, [], acc), do: {:ok, acc}

  defp apply_segments(path, [{seg, body, meta} | rest], acc) do
    epoch = Objects.epoch_of(meta)

    if epoch < acc.epoch do
      rem_segs = [seg | Enum.map(rest, &elem(&1, 0))]
      if Chain.tail?(rem_segs, [], acc.txid), do: {:ok, acc}, else: :fallback
    else
      apply_one_segment(path, seg, body, epoch, rest, acc)
    end
  end

  defp apply_one_segment(path, seg, body, epoch, rest, acc) do
    case Native.apply_ltx(path, body, acc.checksum, acc.page_size) do
      {:ok, {min, max, _ts, _commit, _pre, ps}, post} when min == seg.min and max == seg.max ->
        next = %{
          acc
          | txid: max,
            checksum: post,
            page_size: ps,
            epoch: epoch,
            applied: acc.applied + 1
        }

        apply_segments(path, rest, next)

      {:ok, _header, _post} ->
        :fallback

      {:error, reason} ->
        classify_apply_error(reason)
    end
  end

  defp classify_apply_error({:pre_apply_mismatch, _, _}), do: :fallback
  defp classify_apply_error({:invalid, _}), do: :fallback
  defp classify_apply_error(reason), do: {:error, DiskFull.classify(reason)}

  defp full_restore(env) do
    case remaining_ms(env.deadline) do
      left when left <= 0 ->
        {:error, :timeout}

      left ->
        do_full_restore(env, left)
    end
  end

  defp do_full_restore(env, timeout_ms) do
    with :ok <- Local.private_dir(env.stage_dir),
         {:ok, result} <-
           Replication.restore(env.ctx, env.cell, env.stage_path, :latest, timeout_ms: timeout_ms) do
      install_restored(env, result)
    else
      {:error, reason} -> {:error, DiskFull.classify(reason)}
    end
  end

  defp install_restored(env, %{txid: txid, page_size: page_size} = result)
       when txid > 0 and is_integer(page_size) do
    finish_install(env, result, :restore, result.segments)
  end

  defp install_restored(_env, _result), do: {:ok, %{mode: :empty, txid: 0, segments: 0}}

  defp finish_install(env, meta, mode, segments) do
    case install_staged(env.config, env.cell, env.db_path, env.stage_path, meta, 2) do
      :installed -> {:ok, %{mode: mode, txid: meta.txid, segments: segments}}
      :busy -> {:ok, %{mode: :awake, txid: 0, segments: 0}}
      {:error, reason} -> {:error, DiskFull.classify(reason)}
    end
  end

  defp install_staged(config, cell, db_path, stage_path, meta, attempts) do
    case try_install(config, cell, db_path, stage_path, meta) do
      :busy when attempts > 1 ->
        if awake?(config, cell) do
          :busy
        else
          Process.sleep(5)
          install_staged(config, cell, db_path, stage_path, meta, attempts - 1)
        end

      other ->
        other
    end
  end

  defp try_install(config, cell, db_path, stage_path, meta) do
    task =
      Task.async(fn ->
        load = Facts.new()
        :atomics.put(load, Layout.slot(:stopped), 1)

        case Registry.register(config.registry, cell, load) do
          {:ok, _} -> swap_in(db_path, stage_path, meta)
          {:error, {:already_registered, _}} -> :busy
        end
      end)

    Task.await(task, :infinity)
  end

  defp swap_in(db_path, stage_path, meta) do
    with :ok <- Local.prepare(db_path),
         :ok = Local.forget(db_path),
         _ = File.rm(db_path <> "-wal"),
         _ = File.rm(db_path <> "-shm"),
         :ok <- File.rename(stage_path, db_path),
         :ok <- Local.mark(db_path, meta.txid, meta.checksum, meta.page_size) do
      :installed
    end
  end

  defp sync_file(path) do
    case :file.open(path, [:read, :write, :raw, :binary]) do
      {:ok, io} -> sync_io(io)
      {:error, reason} -> {:error, DiskFull.classify(reason)}
    end
  end

  defp sync_io(io) do
    case :file.sync(io) do
      :ok -> :ok
      {:error, reason} -> {:error, DiskFull.classify(reason)}
    end
  after
    _ = :file.close(io)
  end

  defp remaining_ms(deadline), do: deadline - System.monotonic_time(:millisecond)
end
