defmodule Alambique.Replication.Replicator do
  @moduledoc """
  Replicates one cell's database to the store as LTX segments (design §6).

  The state is a plain struct; every function returns the next state and
  nothing runs in the background. The cell process owns the SQLite connection
  and calls these functions after commits:

      {:ok, state} = Replicator.sync(state, ctx)

  Rules the caller must follow:

    * Only one process writes the database, and it does not write between
      `sync/3` and `checkpoint/2`.
    * Open the database with `Alambique.Sqlite` in WAL mode. Its connections
      never checkpoint on their own, when they close (also when garbage
      collected) or after a commit, so frames reach the database file only
      through `checkpoint/2`. Any other `Alambique.Sqlite.checkpoint/1` moves
      frames that were never captured into the file, and a snapshot then
      refuses with `:snapshot_checksum_mismatch`.

  `sync/3` is `encode/4` (capture and state advance, in the owner) followed by
  `upload/3` (the put, in any process).

  After an error the owner stops serving; do not reuse the state. Without a
  lazy restore, `sync/3` can be called again with the same state: if the
  failed attempt landed in the store without being acknowledged, the next
  attempt notices the identical object and continues. With a lazy restore it
  cannot, because `encode/4` already marked the batch's page checksums as
  replaced in the native handle.
  """

  alias Alambique.Fault
  alias Alambique.Replication.{Codec, Format, Keys, Lazy, Native, Objects, Retry, Sidecar}
  alias Alambique.Telemetry

  @flag Bitwise.bsl(1, 63)
  @unpositioned {0, 0, 0, 0, 0}

  @enforce_keys [:cell, :db_path, :page_size, :epoch]
  defstruct [
    :cell,
    :db_path,
    :page_size,
    :epoch,
    txid: 0,
    last_epoch: 0,
    data: 0,
    wal_pos: @unpositioned,
    sums: nil,
    checksum: @flag,
    commit: 0,
    lazy: nil
  ]

  @type t :: %__MODULE__{
          cell: String.t(),
          db_path: Path.t(),
          page_size: pos_integer,
          epoch: pos_integer,
          txid: non_neg_integer,
          last_epoch: non_neg_integer,
          data: non_neg_integer,
          wal_pos: Native.wal_pos(),
          sums: Native.sums() | nil,
          checksum: integer,
          commit: non_neg_integer,
          lazy: Lazy.t() | nil
        }

  @doc """
  State for a cell with nothing in the store. The first `sync/3` or `fence/3`
  uploads the whole database as TXID 1.
  """
  @spec new(String.t(), Path.t(), pos_integer, pos_integer) :: t
  def new(cell, db_path, page_size, epoch) when epoch >= 1 do
    %__MODULE__{cell: cell, db_path: db_path, page_size: page_size, epoch: epoch}
  end

  @doc """
  State that continues from a `Alambique.Replication.restore/5` result.

  Options: `:page_size`, used when the store held nothing (default 4096), and
  `:lazy`, the `Alambique.Replication.Lazy` of a lazy restore result. The file
  of such a result is not complete: the state then knows only the page
  checksums it has seen (`sync/3` fetches those it needs) until `hydrated/1`.

  Raises if `epoch` is lower than the epoch of the restored chain.
  """
  @spec from_restore(Alambique.Replication.Restore.result(), pos_integer, keyword) :: t
  def from_restore(result, epoch, opts \\ []) do
    if epoch < result.epoch do
      raise ArgumentError, "epoch #{epoch} is older than restored epoch #{result.epoch}"
    end

    page_size = result.page_size || Keyword.get(opts, :page_size, 4096)
    state = new(result.cell, result.path, page_size, epoch)

    cond do
      result.txid == 0 ->
        state

      lazy = Keyword.get(opts, :lazy) ->
        %{
          state
          | txid: result.txid,
            last_epoch: result.epoch,
            data: result.data,
            sums: Native.sums_zeroed(result.commit),
            checksum: result.checksum,
            commit: result.commit,
            lazy: lazy
        }

      true ->
        {:ok, sums, checksum, commit} = Native.file_state(result.path, page_size)
        {:ok, sums} = Native.sums_new(sums)

        if checksum != result.checksum do
          raise ArgumentError, "restored file does not match checksum #{result.checksum}"
        end

        %{
          state
          | txid: result.txid,
            last_epoch: result.epoch,
            data: result.data,
            sums: sums,
            checksum: checksum,
            commit: commit
        }
    end
  end

  @doc "TXID the next segment will take."
  @spec next_txid(t) :: pos_integer
  def next_txid(%__MODULE__{txid: txid}) when is_integer(txid), do: txid + 1

  @typedoc """
  What `encode/4` hands to `upload/3`: one segment and everything the put
  needs. It does not depend on the replicator state.
  """
  @type upload :: %{
          cell: String.t(),
          txid: pos_integer,
          key: String.t(),
          segment: binary,
          info: %{epoch: pos_integer, data: non_neg_integer, ts: integer},
          floor_epoch: non_neg_integer,
          kind: :batch | :fence,
          started: integer,
          owner_pid: pid,
          format: Format.negotiated()
        }

  @doc """
  Replicates the transactions committed since the last call as one segment:
  `encode/4` followed by `upload/3`.

  Returns `{:ok, state}`; the state is unchanged when there was nothing new.
  `{:error, :fenced}` means another owner holds the TXID: stop serving the
  cell. Any other `{:error, reason}` means the upload did not succeed before
  the deadline; the segment may or may not have landed.

  Options: `:deadline`, an absolute `System.monotonic_time(:millisecond)`
  (default: now plus the context's `:timeout_ms`), `:sidecar` (see
  `write_sidecar/3`): `:inline` (default) writes the page-hash sidecar before
  returning, `:async` in a process of its own after the object landed, so
  that the caller is not kept waiting for it, and `:format`, a negotiated write
  format from `Alambique.Membership.write_format/1` or `Alambique.Replication.Format.negotiate/1`.
  """
  @spec sync(t, Codec.ctx(), keyword) :: {:ok, t} | {:error, term}
  def sync(%__MODULE__{} = s, ctx, opts \\ []) do
    case encode(s, ctx, :batch, opts) do
      :none ->
        {:ok, s}

      {:ok, next, up} ->
        case upload(up, ctx, opts) do
          :ok -> sidecar(up, ctx, opts, {:ok, next})
          :taken -> {:error, :fenced}
          {:error, _} = error -> error
        end

      {:error, _} = error ->
        error
    end
  end

  @doc """
  Captures the transactions committed since the last call as the next
  segment and advances the state as if it had landed. Nothing is sent: pass
  the upload to `upload/3`, in any process.

  Use the returned state only when the upload succeeds: after a failure the
  segment may or may not have landed, so the owner stops. (`sync/3` returns
  no state on error, and the old one is reusable only without a lazy
  restore.) `:none` means there was nothing
  new (`:batch` only). `kind` `:fence` claims the TXID with an empty segment.

  Options: `:deadline`, for the page fetches of a lazy restore; `:conn`, the
  connection that owns the files: the WAL is read up to the end its wal-index
  records (`Alambique.Sqlite.capture_incremental/5`), so that a commit SQLite rolled back
  after its frame reached the file is not taken for a transaction.
  """
  @spec encode(t, Codec.ctx(), :batch, keyword) ::
          {:ok, t, upload} | :none | {:error, term}
  @spec encode(t, Codec.ctx(), :fence, keyword) ::
          {:ok, t, upload} | {:error, term}
  def encode(%__MODULE__{} = s, ctx, kind, opts) do
    with {:ok, format} <- Format.resolve_write(opts[:format]) do
      do_encode(s, ctx, kind, opts, format)
    end
  end

  defp do_encode(s, ctx, kind, opts, format) do
    started = System.monotonic_time()
    txid = s.txid + 1
    if kind == :batch, do: Fault.point(:repl_before_capture, %{cell: s.cell, txid: txid})
    ts = now(ctx)

    with {:ok, s, touched} <- prepare_sums(s, ctx, kind, opts) do
      s
      |> capture(kind, ts, opts[:conn])
      |> encoded(s, ctx, kind, touched, {txid, ts, started, format})
    end
  end

  defp encoded(:none, _s, _ctx, _kind, _touched, _stamp), do: :none

  defp encoded({:error, reason}, _s, _ctx, _kind, _touched, _stamp),
    do: {:error, {:capture, reason}}

  defp encoded({:ok, segment, pos, sums, checksum, commit}, s, ctx, kind, touched, stamp) do
    {txid, ts, started, format} = stamp
    # A fence changes no data: it keeps the data TXID (design §6).
    data = if kind == :fence, do: s.data, else: txid
    Fault.point(:repl_after_encode, %{cell: s.cell, txid: txid})
    if s.lazy, do: Native.lazy_mark_sums(s.lazy.handle, touched)

    up = %{
      cell: s.cell,
      txid: txid,
      key: Keys.segment(ctx.prefix, s.cell, 0, txid, txid),
      segment: segment,
      info: %{epoch: s.epoch, data: data, ts: ts},
      floor_epoch: s.last_epoch,
      kind: kind,
      started: started,
      owner_pid: self(),
      format: format
    }

    {:ok,
     %{
       s
       | txid: txid,
         last_epoch: s.epoch,
         data: data,
         wal_pos: pos,
         sums: sums,
         checksum: checksum,
         commit: commit
     }, up}
  end

  @doc """
  Puts the segment of `encode/4` in the store, retrying until the deadline.
  The `:repl_after_put` fault point runs in the calling process; its context
  carries the `owner_pid` that encoded the segment.

  `:ok` means it landed. `:taken` means another owner holds the TXID (the
  put rule of design §6). Any `{:error, reason}` leaves the outcome unknown.
  It reads no replicator state, so it can run in any process.

  Options: `:deadline` (default: now plus the context's `:timeout_ms`);
  `:landed`, a function called with the upload once it landed.
  """
  @spec upload(upload, Codec.ctx(), keyword) :: :ok | :taken | {:error, term}
  def upload(up, ctx, opts) do
    with {:ok, format} <- Format.resolve_write(Keyword.get(opts, :format, up.format)) do
      do_upload(up, ctx, opts, format)
    end
  end

  defp do_upload(up, ctx, opts, format) do
    deadline = Keyword.get_lazy(opts, :deadline, fn -> Retry.deadline_in(ctx.timeout_ms) end)

    result =
      with {:ok, body, enc_meta} <- Codec.encode(ctx, up.cell, up.key, up.segment) do
        meta = ctx |> segment_meta(up.info, format) |> Map.merge(enc_meta)
        put(ctx, {up.cell, up.key}, {body, up.segment}, meta, deadline, {:floor, up.floor_epoch})
      end

    telemetry_meta = %{cell: up.cell, txid: up.txid, epoch: up.info.epoch, kind: up.kind}
    bytes = %{bytes: byte_size(up.segment)}

    case result do
      :ok ->
        Fault.point(:repl_after_put, %{cell: up.cell, txid: up.txid, owner_pid: up.owner_pid})
        if landed = opts[:landed], do: landed.(up)

        Telemetry.span_stop(
          [:replication, :sync],
          up.started,
          bytes,
          Map.put(telemetry_meta, :result, :ok)
        )

        :ok

      :taken ->
        Telemetry.span_stop(
          [:replication, :sync],
          up.started,
          bytes,
          Map.put(telemetry_meta, :result, :fenced)
        )

        Telemetry.emit([:replication, :fenced], telemetry_meta)
        :taken

      {:error, reason} ->
        Telemetry.span_stop(
          [:replication, :sync],
          up.started,
          bytes,
          Map.merge(telemetry_meta, %{result: :error, reason: reason})
        )

        {:error, reason}
    end
  end

  @doc """
  Writes the page-hash sidecar of the segment `upload/3` put, when the
  context asks for sidecars (design §16). Call it after the upload returned and
  the commit was acknowledged: a sidecar that is missing, because this was not
  called or failed or the process died, only makes a restore read the object
  whole. A failure is reported by telemetry, never raised. Option `:deadline`.
  """
  @spec write_sidecar(upload, Codec.ctx(), keyword) ::
          :ok | :skipped | {:error, term}
  def write_sidecar(up, ctx, opts \\ []) do
    if Codec.enabled?(ctx) do
      :skipped
    else
      deadline = Keyword.get_lazy(opts, :deadline, fn -> Retry.deadline_in(ctx.timeout_ms) end)
      format = Keyword.get(opts, :format, up.format)
      sidecar_ctx = Map.put(ctx, :format, format)
      Sidecar.write(sidecar_ctx, {up.key, 0}, up.segment, up.info, deadline, :ours)
    end
  end

  # The sidecar of an uploaded segment, as the caller of `sync/3` or `fence/3`
  # asked; `result` is what they return.
  defp sidecar(up, ctx, opts, result) do
    # A failed sidecar is reported by `Sidecar.write/6` and never fails the caller.
    _ =
      case Keyword.get(opts, :sidecar, :inline) do
        :async -> spawn(fn -> write_sidecar(up, ctx, Keyword.take(opts, [:format])) end)
        :inline -> write_sidecar(up, ctx, Keyword.take(opts, [:deadline, :format]))
      end

    result
  end

  # While a lazy restore is hydrating, the CRC of a page that a batch replaces
  # (or drops, when the file shrinks) may be unknown: fetch those pages.
  defp prepare_sums(%__MODULE__{lazy: nil} = s, _ctx, _kind, _opts), do: {:ok, s, []}
  defp prepare_sums(s, _ctx, :fence, _opts), do: {:ok, s, []}

  defp prepare_sums(%__MODULE__{lazy: lazy} = s, ctx, :batch, opts) do
    deadline = Keyword.get_lazy(opts, :deadline, fn -> Retry.deadline_in(ctx.timeout_ms) end)

    case Native.wal_changed(wal_path(s), s.page_size, s.wal_pos) do
      {:ok, nil, _pages} ->
        {:ok, s, []}

      {:ok, commit, pages} ->
        dropped = if commit < s.commit, do: Enum.to_list((commit + 1)..s.commit//1), else: []
        touched = pages ++ dropped
        with {:ok, s} <- known_sums(s, lazy, touched, deadline), do: {:ok, s, touched}

      {:error, reason} ->
        {:error, {:capture, {:wal, reason}}}
    end
  end

  defp known_sums(s, lazy, pages, deadline) do
    case Native.lazy_prepare_sums(lazy.handle, s.sums, pages) do
      {:ok, sums} ->
        {:ok, %{s | sums: sums}}

      {:missing, missing, sums} ->
        case Lazy.fetch_pages(lazy, missing, deadline) do
          :ok -> known_sums(%{s | sums: sums}, lazy, missing, deadline)
          {:error, reason} -> {:error, {:hydrate, reason}}
        end
    end
  end

  @doc """
  Ends the lazy phase once every page is local and the checksum of the pages
  as restored was verified: fills the page checksums that were never needed
  and checks that they add up to the state's checksum.
  """
  @spec hydrated(t) :: {:ok, t} | {:error, :checksum_mismatch}
  def hydrated(%__MODULE__{lazy: nil} = s), do: {:ok, s}

  def hydrated(%__MODULE__{lazy: lazy} = s) do
    {:ok, sums, checksum} = Native.lazy_finish_sums(lazy.handle, s.sums)
    :ok = Native.lazy_release(lazy.handle)

    if checksum == s.checksum,
      do: {:ok, %{s | sums: sums, lazy: nil}},
      else: {:error, :checksum_mismatch}
  end

  @doc """
  Claims the next TXID with an empty segment (design §6, "Fence on wake").

  Call it after restoring, before serving. `{:error, :txid_taken}` means a
  stale owner wrote that TXID first: restore again and retry.
  """
  @spec fence(t, Codec.ctx(), keyword) :: {:ok, t} | {:error, term}
  def fence(%__MODULE__{} = s, ctx, opts \\ []) do
    with {:ok, next, up} <- encode(s, ctx, :fence, opts) do
      case upload(up, ctx, opts) do
        :ok -> sidecar(up, ctx, opts, {:ok, next})
        :taken -> {:error, :txid_taken}
        {:error, _} = error -> error
      end
    end
  end

  # TXID 1 is always the whole database, because LTX files that start at
  # TXID 1 are snapshots.
  defp capture(%{txid: 0} = s, _kind, ts, nil),
    do: Native.capture_full(s.db_path, wal_path(s), s.page_size, 1, ts, nil)

  # The file of an open connection is read through the connection.
  defp capture(%{txid: 0} = s, _kind, ts, conn),
    do: Alambique.Sqlite.capture_full(conn, wal_path(s), s.page_size, 1, ts, nil)

  defp capture(s, :batch, ts, nil) do
    Native.capture_incremental(s.db_path, wal_path(s), s.sums, capture_opts(s, ts))
  end

  # With the connection the WAL is read up to the end its wal-index records.
  defp capture(s, :batch, ts, conn) do
    Alambique.Sqlite.capture_incremental(
      conn,
      s.db_path,
      wal_path(s),
      s.sums,
      capture_opts(s, ts)
    )
  end

  defp capture(s, :fence, ts, _conn) do
    Native.capture_empty(s.db_path, wal_path(s), s.sums, capture_opts(s, ts))
  end

  defp capture_opts(s, ts) do
    %{page_size: s.page_size, pos: s.wal_pos, pre: s.checksum, txid: s.txid + 1, timestamp: ts}
  end

  @doc """
  Uploads the whole database as a level 9 file (`0009/0000000000000001-<txid>.ltx`) for the current TXID.

  The snapshot is built from the database file plus the WAL frames already
  replicated, and its checksum must equal the state's. It needs the whole file:
  while a lazy restore is hydrating the result is `{:error, :hydrating}`. Compaction policy
  decides when to call this (design §9). An existing snapshot for the TXID is
  kept.
  """
  @spec snapshot(t, Codec.ctx(), keyword) :: {:ok, String.t()} | {:error, term}
  def snapshot(s, ctx, opts \\ [])
  def snapshot(%__MODULE__{txid: 0}, _ctx, _opts), do: {:error, :nothing_replicated}
  def snapshot(%__MODULE__{lazy: lazy}, _ctx, _opts) when lazy != nil, do: {:error, :hydrating}

  def snapshot(%__MODULE__{} = s, ctx, opts) do
    with {:ok, format} <- Format.resolve_write(opts[:format]) do
      do_snapshot(s, ctx, opts, format)
    end
  end

  defp do_snapshot(s, ctx, opts, format) do
    key = Keys.snapshot(ctx.prefix, s.cell, s.txid)
    deadline = Keyword.get_lazy(opts, :deadline, fn -> Retry.deadline_in(ctx.timeout_ms) end)
    ts = now(ctx)

    case Native.capture_full(s.db_path, wal_path(s), s.page_size, s.txid, ts, s.wal_pos) do
      {:ok, segment, _pos, _sums, checksum, _commit} when checksum == s.checksum ->
        info = %{epoch: s.last_epoch, data: s.data, ts: ts, created: ts}
        put_snapshot(ctx, {s.cell, key}, segment, info, {deadline, format})

      {:ok, _, _, _, _, _} ->
        {:error, :snapshot_checksum_mismatch}

      {:error, reason} ->
        {:error, {:capture, reason}}
    end
  end

  defp put_snapshot(ctx, {cell, key}, segment, info, {deadline, format}) do
    with {:ok, body, enc_meta} <- Codec.encode(ctx, cell, key, segment) do
      meta = ctx |> segment_meta(info, format) |> Map.merge(enc_meta)

      case put(ctx, {cell, key}, {body, segment}, meta, deadline, :exists_ok) do
        {:error, _} = error ->
          error

        written ->
          maybe_write_snapshot_sidecar(ctx, key, segment, info, {written, deadline, format})
          {:ok, key}
      end
    end
  end

  defp maybe_write_snapshot_sidecar(ctx, key, segment, info, {written, deadline, format}) do
    _ =
      unless Codec.enabled?(ctx) do
        # An existing snapshot may be another writer's.
        owner = if written == :ok, do: :ours, else: :verify
        sidecar_ctx = Map.put(ctx, :format, format)
        Sidecar.write(sidecar_ctx, {key, Keys.snapshot_level()}, segment, info, deadline, owner)
      end

    :ok
  end

  @doc """
  Replaces the state of the chain with the database file at `db_path`
  (design §20): uploads one level-0 segment, TXID `head.txid + 1`, that lists
  every page and starts from the checksum of `head`, with `epoch`.

  The put is a compare-and-swap on the chain: it succeeds only if nobody
  wrote `head.txid + 1`, and a restore applies the segment only to the state
  whose checksum is `head.checksum`. `{:error, :txid_taken}` means the chain
  moved; any other `{:error, reason}` leaves the outcome unknown. The file may
  have committed frames in its `-wal`; they are part of the new state.
  Options: `:pages` (required), the page count the file must have: a file
  that is empty, truncated or not the reconciled one is refused with
  `{:error, {:capture, {:page_count, found, expected}}}` before anything is
  sent; `:page_size` and `:epoch` (required), those of the file and of the
  owner; `:deadline`.
  """
  @spec replace(Codec.ctx(), String.t(), Path.t(), map, keyword) ::
          {:ok, pos_integer} | {:error, term}
  def replace(ctx, cell, db_path, head, opts) do
    with {:ok, format} <- Format.resolve_write(opts[:format]) do
      do_replace(ctx, cell, db_path, head, opts, format)
    end
  end

  defp do_replace(ctx, cell, db_path, head, opts, format) do
    started = System.monotonic_time()
    txid = head.txid + 1
    ts = now(ctx)
    page_size = Keyword.fetch!(opts, :page_size)
    pages = Keyword.fetch!(opts, :pages)

    case Native.capture_replace(db_path, db_path <> "-wal", page_size, head.checksum, txid, ts) do
      {:ok, _segment, _pos, _sums, _checksum, commit} when commit != pages or pages < 1 ->
        {:error, {:capture, {:page_count, commit, pages}}}

      {:ok, segment, _pos, _sums, _checksum, _commit} ->
        info = %{epoch: Keyword.fetch!(opts, :epoch), data: txid, ts: ts}
        deadline = Keyword.get_lazy(opts, :deadline, fn -> Retry.deadline_in(ctx.timeout_ms) end)
        put_replacement(ctx, cell, head, segment, info, {started, deadline, format})

      {:error, reason} ->
        {:error, {:capture, reason}}
    end
  end

  defp put_replacement(ctx, cell, head, segment, info, {started, deadline, format}) do
    txid = head.txid + 1
    key = Keys.segment(ctx.prefix, cell, 0, txid, txid)

    result =
      with {:ok, body, enc_meta} <- Codec.encode(ctx, cell, key, segment) do
        meta = ctx |> segment_meta(info, format) |> Map.merge(enc_meta)

        put_replacement_body(
          ctx,
          {cell, key},
          {body, segment},
          meta,
          {info, head.epoch, txid, deadline, format}
        )
      end

    meta = %{cell: cell, txid: txid, epoch: info.epoch, kind: :replace}

    Telemetry.span_stop(
      [:replication, :sync],
      started,
      %{bytes: byte_size(segment)},
      replaced(meta, result)
    )

    result
  end

  defp put_replacement_body(ctx, {cell, key}, {body, segment}, meta, opts) do
    {info, floor_epoch, txid, deadline, format} = opts

    case put(ctx, {cell, key}, {body, segment}, meta, deadline, {:floor, floor_epoch}) do
      :ok ->
        _ =
          unless Codec.enabled?(ctx) do
            sidecar_ctx = Map.put(ctx, :format, format)
            Sidecar.write(sidecar_ctx, {key, 0}, segment, info, deadline, :ours)
          end

        {:ok, txid}

      :taken ->
        {:error, :txid_taken}

      {:error, _} = error ->
        error
    end
  end

  defp replaced(meta, {:ok, _}), do: Map.put(meta, :result, :ok)
  defp replaced(meta, {:error, :txid_taken}), do: Map.put(meta, :result, :fenced)
  defp replaced(meta, {:error, reason}), do: Map.merge(meta, %{result: :error, reason: reason})

  @doc """
  Checkpoints the database with `Alambique.Sqlite.checkpoint/1` through the
  open connection `conn`, then restarts WAL tracking.

  Refuses with `{:error, :unreplicated_frames}` when committed frames have
  not been replicated yet, and with `{:error, :checkpoint_busy}` when SQLite
  could not finish (the state stays valid in both cases).
  """
  @spec checkpoint(t, Alambique.Sqlite.conn()) :: {:ok, t} | {:error, term}
  def checkpoint(%__MODULE__{} = s, conn) do
    Fault.point(:repl_before_checkpoint, %{cell: s.cell, txid: s.txid})

    with {:ok, false} <- pending(s, conn),
         :ok <- truncate(conn) do
      {:ok, %{s | wal_pos: @unpositioned}}
    else
      {:ok, true} -> {:error, :unreplicated_frames}
      {:error, _} = error -> error
    end
  end

  @doc """
  Whether the WAL holds committed frames that no batch has carried yet. An
  unreadable WAL counts as holding them.
  """
  @spec unreplicated?(t, Alambique.Sqlite.conn() | nil) :: boolean
  def unreplicated?(%__MODULE__{} = s, conn \\ nil), do: pending(s, conn) != {:ok, false}

  # Frames past the end the wal-index of `conn` records are no transaction.
  defp pending(s, conn) do
    result =
      if conn,
        do: Alambique.Sqlite.wal_pending(conn, wal_path(s), s.page_size, s.wal_pos),
        else: Native.wal_pending(wal_path(s), s.page_size, s.wal_pos)

    case result do
      {:ok, bool} -> {:ok, bool}
      {:error, reason} -> {:error, {:wal, reason}}
    end
  end

  defp truncate(conn) do
    case Alambique.Sqlite.checkpoint(conn) do
      :ok -> :ok
      {:error, :busy} -> {:error, :checkpoint_busy}
      {:error, reason} -> {:error, {:checkpoint, reason}}
    end
  end

  # An upload that is rejected because the key exists (design §6, R3):
  #
  #   * the object is ours (same bytes and epoch, an earlier attempt landed):
  #     done;
  #   * `{:floor, epoch}` and the object's epoch is lower, so it is a zombie
  #     that a fenced-out owner left past the chain: overwrite it, only if it
  #     is still the object just read;
  #   * anything else belongs to a newer or equal epoch: `:taken`.
  #
  # `:exists_ok` (snapshots) takes any existing object as done.
  defp segment_meta(ctx, info, format),
    do: ctx |> Objects.meta(info) |> Format.put_meta(format)

  defp put(ctx, {_cell, key}, {body, _plaintext}, _meta, _deadline, _mode)
       when byte_size(body) > ctx.max_object_bytes do
    Alambique.Store.too_large(key, byte_size(body), ctx.max_object_bytes)
    {:error, {:too_large, byte_size(body), ctx.max_object_bytes}}
  end

  defp put(ctx, {_cell, key} = target, {body, _plaintext} = payload, meta, deadline, mode) do
    {store, config} = ctx.store

    Retry.run(ctx, deadline, fn ->
      case store.put(config, key, body, :if_none_match, meta) do
        {:ok, _etag} ->
          :ok

        {:error, :precondition_failed} when mode == :exists_ok ->
          :taken

        {:error, :precondition_failed} ->
          collide(ctx, target, payload, meta, mode)

        {:error, reason} ->
          {:retry, reason}
      end
    end)
  end

  defp collide(ctx, {cell, key}, {body, plaintext}, meta, {:floor, floor}) do
    epoch = meta["epoch"]

    case Alambique.Store.get_capped(ctx.store, key, ctx.max_object_bytes) do
      {:ok, ^body, _etag, %{"epoch" => ^epoch}} ->
        :ok

      {:ok, stored, etag, found} ->
        resolve_collision(ctx, {cell, key}, {body, plaintext}, meta, {stored, etag, found, floor})

      {:error, {:too_large, _, _}} = error ->
        error

      {:error, reason} ->
        {:retry, reason}
    end
  end

  defp resolve_collision(ctx, {cell, key}, {body, plaintext}, meta, {stored, etag, found, floor}) do
    cond do
      found["epoch"] == meta["epoch"] and
          same_plaintext?(ctx, cell, key, stored, found, plaintext) ->
        :ok

      Objects.epoch_of(found) < floor ->
        overwrite(ctx, key, body, meta, etag)

      true ->
        :taken
    end
  end

  defp same_plaintext?(ctx, cell, key, stored, found, plaintext) do
    Codec.enabled?(ctx) and Codec.decode(ctx, cell, key, stored, found) == {:ok, plaintext}
  end

  defp overwrite(%{store: {store, config}}, key, body, meta, etag) do
    case store.put(config, key, body, {:if_match, etag}, meta) do
      {:ok, _etag} -> :ok
      {:error, reason} -> {:retry, reason}
    end
  end

  defp now(%{clock: {mod, config}}), do: mod.now_ms(config)
  defp wal_path(%__MODULE__{db_path: path}), do: path <> "-wal"
end
