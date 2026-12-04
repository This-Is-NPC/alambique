defmodule Alambique.Clone do
  @moduledoc false
  # Non-destructive logical cloning of a cell from its replicated chain in the
  # store into a fresh, independent target cell:
  #
  #   1. Validate source/target ids and options, resolve source and destination
  #      locations, and resolve the cluster write format.
  #   2. Verify the destination has neither a lease nor replicated files.
  #   3. Restore the source cell at the requested point into a disposable work
  #      directory under `<data_dir>/work`, without touching the source owner.
  #   4. Read `PRAGMA user_version`, clear source change-feed rows so the clone
  #      starts with a clean feed, checkpoint, and capture a fresh TXID 1
  #      snapshot.
  #   5. Claim the target lease exclusively with `If-None-Match: *` (epoch 1),
  #      upload the snapshot with `If-None-Match: *` (and optional sidecar),
  #      record the schema index entry, and release the target lease so any node
  #      can wake and serve the clone immediately.

  alias Alambique.Cell.Db
  alias Alambique.Cell.Local
  alias Alambique.Conditional
  alias Alambique.Config
  alias Alambique.Feed.Capture
  alias Alambique.Inflight
  alias Alambique.Lease
  alias Alambique.Location
  alias Alambique.Membership
  alias Alambique.Placement
  alias Alambique.Replication
  alias Alambique.Replication.Format
  alias Alambique.Replication.Keys
  alias Alambique.Replication.Native
  alias Alambique.Replication.Objects
  alias Alambique.Replication.Retry
  alias Alambique.Replication.Sidecar
  alias Alambique.Schema
  alias Alambique.Sqlite
  alias Alambique.Store

  @owner "clone"
  @opts [:at, :timeout, :to]

  @type result :: %{
          source: String.t(),
          target: String.t(),
          txid: non_neg_integer,
          location: String.t()
        }

  @spec run(Config.t(), String.t(), String.t(), keyword) :: {:ok, result} | {:error, term}
  def run(config, source_id, target_id, opts) do
    with {:ok, job} <- build_job(config, source_id, target_id, opts) do
      execute(job)
    end
  end

  defp build_job(config, source_id, target_id, opts) do
    with {:ok, parsed} <- validate_args(config, source_id, target_id, opts),
         {:ok, format} <- Membership.write_format(config),
         {:ok, source_loc} <- Placement.locate(config, source_id, fresh: true),
         {:ok, dest_loc} <- resolve_destination(config, target_id, opts[:to]) do
      {:ok,
       %{
         config: config,
         source_id: source_id,
         target_id: target_id,
         restore_target: parsed.restore_target,
         deadline: Retry.deadline_in(parsed.timeout),
         format: format,
         source_loc: source_loc,
         dest_loc: dest_loc,
         src_repl: Config.repl_ctx(config, source_loc),
         dst_repl: Config.repl_ctx(config, dest_loc),
         dst_lease: Config.lease_ctx(config, dest_loc)
       }}
    end
  end

  defp validate_args(config, source_id, target_id, opts) do
    with :ok <- Placement.validate_id(config, source_id),
         :ok <- Placement.validate_id(config, target_id),
         :ok <- check_distinct(source_id, target_id),
         :ok <- validate_opts(opts),
         {:ok, restore_target} <- parse_at(Keyword.get(opts, :at, :latest)),
         {:ok, timeout} <- parse_timeout(Keyword.get(opts, :timeout, config.relocate.timeout_ms)) do
      {:ok, %{restore_target: restore_target, timeout: timeout}}
    end
  end

  defp check_distinct(id, id), do: {:error, :same_cell}
  defp check_distinct(_source_id, _target_id), do: :ok

  defp validate_opts(opts) do
    case Keyword.keys(opts) -- @opts do
      [] -> :ok
      [key | _] -> {:error, {:unknown_option, key}}
    end
  end

  defp parse_at(:latest), do: {:ok, :latest}
  defp parse_at({:txid, n}) when is_integer(n) and n > 0, do: {:ok, {:txid, n}}
  defp parse_at({:at, ms}) when is_integer(ms), do: {:ok, {:timestamp, ms}}
  defp parse_at(_other), do: {:error, {:invalid_option, :at}}

  defp parse_timeout(ms) when is_integer(ms) and ms > 0, do: {:ok, ms}
  defp parse_timeout(_other), do: {:error, {:invalid_option, :timeout}}

  defp resolve_destination(config, target_id, nil),
    do: Placement.locate(config, target_id, fresh: true)

  defp resolve_destination(config, _target_id, id) when is_binary(id),
    do: Placement.location(config, id)

  defp resolve_destination(_config, _target_id, %Location{} = location) do
    if Location.valid?(location), do: {:ok, location}, else: {:error, :bad_location}
  end

  defp resolve_destination(_config, _target_id, _other), do: {:error, :bad_location}

  defp execute(job) do
    with :ok <- check_target_absent(job) do
      dir = work_dir(job.config)
      job = Map.put(job, :path, Path.join(dir, "cell.db"))

      try do
        Inflight.run(job.config, job.source_id, :clone, fn -> clone_into_target(job) end)
      after
        _ = File.rm_rf(dir)
      end
    end
  end

  defp work_dir(config) do
    dir = Path.join([config.data_dir, "work", "clone-#{System.unique_integer([:positive])}"])
    Local.private_dir!(dir)
    dir
  end

  defp check_target_absent(%{dst_lease: lease_ctx, dst_repl: repl, target_id: cell} = job) do
    with :ok <- check_no_lease(lease_ctx, cell) do
      check_no_files(repl, cell, job.deadline)
    end
  end

  defp check_no_lease(lease_ctx, cell) do
    case Lease.read(lease_ctx, cell) do
      :none -> :ok
      {:ok, _lease} -> {:error, :already_exists}
      {:error, _} = error -> error
    end
  end

  defp check_no_files(repl, cell, deadline) do
    case Objects.list_cell(repl, cell, deadline) do
      {:ok, {[], []}} -> :ok
      {:ok, _files} -> {:error, :already_exists}
      {:error, _} = error -> error
    end
  end

  defp clone_into_target(job) do
    with {:ok, restored} <- restore_source(job),
         {:ok, version} <- prepare_db(job.config, job.path),
         {:ok, snapshot} <- capture_snapshot(job, restored),
         :ok <- publish_target(job, snapshot, version) do
      {:ok,
       %{
         source: job.source_id,
         target: job.target_id,
         txid: restored.txid,
         location: job.dest_loc.id
       }}
    end
  end

  defp restore_source(job) do
    case Replication.restore(
           job.src_repl,
           job.source_id,
           job.path,
           job.restore_target,
           timeout_ms: remaining(job.deadline)
         ) do
      {:ok, %{txid: 0}} -> {:error, :not_found}
      {:ok, result} -> {:ok, result}
      {:error, {:target_not_reached, 0}} -> {:error, :not_found}
      {:error, _} = error -> error
    end
  end

  defp remaining(deadline), do: max(deadline - System.monotonic_time(:millisecond), 1)

  defp prepare_db(config, path) do
    with {:ok, conn} <- Db.open(path, timeout_ms: Db.script_timeout_ms(config)) do
      try do
        inspect_and_prepare(conn)
      after
        _ = Db.close(conn)
      end
    end
  end

  defp inspect_and_prepare(conn) do
    with {:ok, version} <- Db.user_version(conn),
         :ok <- reset_feed(conn) do
      {:ok, version}
    end
  end

  defp reset_feed(conn) do
    if Capture.tables?(conn), do: clear_feed(conn), else: :ok
  end

  defp clear_feed(conn) do
    sql = """
    DELETE FROM _alambique_feed;
    UPDATE _alambique_feed_pending SET txid = -2;
    UPDATE _alambique_feed_state SET published_txid = 0, last_time = 0
    """

    with :ok <- Db.writable_script(conn, sql),
         :ok <- Sqlite.checkpoint(conn) do
      :ok
    end
  end

  defp capture_snapshot(job, restored) do
    ts = now_ms(job.config)
    page_size = restored.page_size || 4096

    case Native.capture_full(job.path, job.path <> "-wal", page_size, 1, ts, nil) do
      {:ok, segment, _pos, _sums, _checksum, _commit} ->
        check_snapshot_size(job, segment, ts)

      {:error, reason} ->
        {:error, {:capture, reason}}
    end
  end

  defp check_snapshot_size(job, segment, ts) do
    max = job.dst_repl.max_object_bytes
    size = byte_size(segment)
    key = Keys.snapshot(job.dst_repl.prefix, job.target_id, 1)

    if size > max do
      Store.too_large(key, size, max)
      {:error, {:too_large, size, max}}
    else
      {:ok, %{key: key, segment: segment, info: %{epoch: 1, data: 1, ts: ts, created: ts}}}
    end
  end

  defp now_ms(%{clock: {clock, clock_config}}), do: clock.now_ms(clock_config)

  defp publish_target(job, snapshot, version) do
    with {:ok, lease} <- claim_lease(job.dst_lease, job.target_id) do
      install_snapshot(job, lease, snapshot, version)
    end
  end

  defp install_snapshot(job, lease, snapshot, version) do
    case upload_snapshot(job, snapshot) do
      :ok ->
        finish_target(job, lease, version)

      {:error, _} = error ->
        _ = Conditional.delete(job.dst_lease, lease_key(job.dst_lease, job.target_id))
        error
    end
  end

  defp finish_target(job, lease, version) do
    case Schema.put(job.config, job.dest_loc, job.target_id, version, job.deadline, job.dst_repl) do
      :ok ->
        Lease.release(job.dst_lease, lease)

      {:error, _} = error ->
        _ = Lease.release(job.dst_lease, lease)
        error
    end
  end

  defp upload_snapshot(job, snapshot) do
    meta = job.dst_repl |> Objects.meta(snapshot.info) |> Format.put_meta(job.format)

    case Objects.put(
           job.dst_repl,
           snapshot.key,
           snapshot.segment,
           :if_none_match,
           meta,
           job.deadline
         ) do
      :ok ->
        write_sidecar(job, snapshot)
        :ok

      :exists ->
        {:error, :already_exists}

      {:error, _} = error ->
        error
    end
  end

  defp write_sidecar(job, snapshot) do
    sidecar_ctx = Map.put(job.dst_repl, :format, job.format)

    _ =
      Sidecar.write(
        sidecar_ctx,
        {snapshot.key, Keys.snapshot_level()},
        snapshot.segment,
        snapshot.info,
        job.deadline,
        :ours
      )

    :ok
  end

  defp claim_lease(ctx, cell) do
    token = Conditional.token()

    lease = %Lease{
      cell: cell,
      epoch: 1,
      owner: @owner,
      incarnation: ctx.incarnation,
      token: token,
      seq: 1,
      expires_at_ms: Conditional.now(ctx) + ctx.ttl_ms,
      released: false
    }

    case Conditional.put(ctx, lease_key(ctx, cell), encode_lease(lease), :if_none_match) do
      {:ok, etag} -> {:ok, %{lease | etag: etag}}
      {:error, :precondition_failed} -> {:error, :already_exists}
      {:error, reason} -> reconcile_claim(ctx, cell, token, reason)
    end
  end

  defp reconcile_claim(ctx, cell, token, reason) do
    case Lease.read(ctx, cell) do
      {:ok, %{token: ^token} = lease} -> {:ok, lease}
      {:ok, _other} -> {:error, :already_exists}
      _ -> {:error, reason}
    end
  end

  defp lease_key(ctx, cell), do: "#{Keys.cell_prefix(ctx.prefix, cell)}/lease"

  defp encode_lease(lease) do
    Jason.encode!(%{
      cell: lease.cell,
      epoch: lease.epoch,
      owner: lease.owner,
      incarnation: lease.incarnation,
      token: lease.token,
      seq: lease.seq,
      expires_at_ms: lease.expires_at_ms,
      released: lease.released
    })
  end
end
