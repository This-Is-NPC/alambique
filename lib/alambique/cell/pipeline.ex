defmodule Alambique.Cell.Pipeline do
  @moduledoc false
  # Group commit and upload pipeline of one cell (design §6, §15): encodes
  # pending commits into batches, uploads and retries them while the lease is
  # valid, acknowledges landed batches in TXID order, drains the pipeline and
  # detects or replicates orphan WAL frames.

  require Logger
  require Alambique.Cell.Layout

  alias Alambique.Cell.{Commit, Layout, Pipe, State}
  alias Alambique.Compaction.{Compactor, Hold}
  alias Alambique.{Fault, Lease, Sqlite, Telemetry}
  alias Alambique.Feed.Publisher
  alias Alambique.Replication.{Replicator, Sidecar}

  @doc "Whether no commit is pending and no batch is in flight."
  @spec idle?(State.t()) :: boolean
  def idle?(state), do: state.pending == [] and state.pipe.queue == []

  @doc "Whether the cell has pending commits, batches in flight, or admitted calls."
  @spec busy?(State.t()) :: boolean
  def busy?(state), do: not idle?(state) or :atomics.get(state.load, Layout.slot(:admitted)) != 0

  @doc """
  Makes a read wait for the open batch when it has items, else for the newest
  batch with a user write; its release implies that every earlier write is
  acknowledged. `:none` when no user write is pending or unacknowledged: the
  batches without one, the feed cleanups, are not waited for.
  """
  @spec wait(State.t(), tuple) :: {:ok, State.t()} | :none
  def wait(%State{pending: []} = state, item) do
    with {:ok, pipe} <- Pipe.attach_to_write(state.pipe, [item]) do
      :atomics.add(state.load, Layout.slot(:callers), 1)
      {:ok, %{state | pipe: pipe}}
    end
  end

  def wait(state, item) do
    :atomics.add(state.load, Layout.slot(:callers), 1)
    {:ok, %{state | pending: [item | state.pending]}}
  end

  @doc "Queues a `:flush` message behind every call already in the mailbox."
  @spec queue_flush(State.t()) :: State.t()
  def queue_flush(%State{flush_queued: true} = state), do: state

  def queue_flush(state) do
    send(self(), :flush)
    %{state | flush_queued: true}
  end

  @doc """
  Encodes the pending commits as the next batch. A full pipeline defers the
  flush to the next acknowledgement: the commits meanwhile grow the batch.
  """
  @spec flush(State.t()) :: {:ok, State.t()} | {:stop, term, State.t()}
  def flush(%State{pending: [], feed: %{unsent: false}} = state), do: {:ok, state}

  def flush(state) do
    if Pipe.full?(state.pipe),
      do: {:ok, put_in(state.pipe.flush_wanted, true)},
      else: send_batch(state)
  end

  @doc "Like `flush/1`, but waits for a free pipeline slot."
  @spec flush_now(State.t()) :: {:ok, State.t()} | {:stop, term, State.t()}
  def flush_now(%State{pending: [], feed: %{unsent: false}} = state), do: {:ok, state}

  def flush_now(state) do
    if Pipe.full?(state.pipe) do
      with {:ok, state} <- await(state), do: flush_now(state)
    else
      send_batch(state)
    end
  end

  # The items of a batch stay newest first, as `pending` keeps them.
  defp send_batch(%State{pending: items} = state) do
    writes = Enum.count(items, &match?({:write, _, _}, &1))

    case if(writes > 0, do: Publisher.try_stamp(state), else: {:ok, state}) do
      {:ok, state} -> upload_batch(state, items, writes)
      {:error, reason} -> {:stop, {:stamp_failed, reason}, state}
    end
  end

  defp upload_batch(state, items, writes) do
    started = System.monotonic_time()
    deadline = State.deadline(state)

    case Replicator.encode(state.repl, state.repl_ctx, :batch,
           deadline: deadline,
           conn: state.conn
         ) do
      :none ->
        release(%{state | pending: [], feed: %{state.feed | unsent: false}}, items)

      {:ok, repl, up} ->
        ref = make_ref()
        pid = start_upload(state, up, ref)

        batch = %{
          txid: up.txid,
          ref: ref,
          pid: pid,
          landed: false,
          attempts: 0,
          last: nil,
          items: items,
          writes: writes,
          started: started,
          inflight: length(state.pipe.queue) + 1,
          epoch: up.info.epoch,
          data: up.info.data,
          upload: up
        }

        pipe = %{Pipe.push(state.pipe, batch) | flush_wanted: false}
        {:ok, %{state | repl: repl, pending: [], pipe: pipe, feed: %{state.feed | unsent: false}}}

      {:error, reason} ->
        {:stop, {:sync_failed, reason}, state}
    end
  end

  # The upload process of a batch. It reports to the cell and ends; a crash
  # before the report reaches the cell as an exit signal.
  defp start_upload(state, up, ref) do
    parent = self()
    ctx = state.repl_ctx
    deadline = State.deadline(state)

    spawn_link(fn ->
      result = Replicator.upload(up, ctx, deadline: deadline)
      Process.unlink(parent)
      send(parent, {:landed, ref, result})
    end)
  end

  # Items of a flush that changed nothing wait for the newest batch with a
  # user write, if any.
  defp release(state, items) do
    case Pipe.attach_to_write(state.pipe, items) do
      {:ok, pipe} ->
        {:ok, %{state | pipe: pipe}}

      :none ->
        verdict = check_reads(items, state)
        answer(state, items, verdict)
        if verdict == :lost, do: {:stop, :lease_lost, state}, else: {:ok, state}
    end
  end

  @doc """
  Handles the result of an upload process. A landed batch is acknowledged once
  every batch before it has landed. A fencing conflict or a crashed upload
  stops the cell (nothing is re-encoded, the outcome of the batches behind it
  is unknown); a store failure keeps the batch for a new upload.
  """
  @spec landed(State.t(), reference, term) :: {:ok, State.t()} | {:stop, term, State.t()}
  def landed(state, ref, result) do
    case Pipe.find(state.pipe, ref) do
      nil ->
        {:ok, state}

      batch when result == :ok ->
        Fault.point(:cell_after_land, %{cell: state.id, txid: batch.txid})
        state = write_sidecar(state, batch.upload)
        pop(%{state | pipe: Pipe.land(state.pipe, ref)}, false)

      batch ->
        failed(state, batch, result)
    end
  end

  # The page-hash sidecar of a landed segment (design §16), in a process of its
  # own so that no commit waits for it. A cell has one sidecar write under way
  # at a time, so a slow store cannot pile them up: a segment that lands
  # meanwhile has none, which a restore answers by reading it whole.
  defp write_sidecar(state, up) do
    ctx = state.repl_ctx

    cond do
      not Sidecar.wanted?(ctx, byte_size(up.segment)) ->
        state

      is_pid(state.sidecar) and Process.alive?(state.sidecar) ->
        Telemetry.emit([:replication, :sidecar], %{key: up.key, result: :busy, reason: nil})
        state

      true ->
        %{state | sidecar: spawn_link(fn -> Replicator.write_sidecar(up, ctx) end)}
    end
  end

  # A store failure is no verdict on the lease: the same key and bytes are put
  # again after a backoff (an earlier attempt that landed is found and
  # accepted, so the batch is never written twice), while the lease is valid.
  # The batch keeps its place, so the acknowledgements stay in order.
  defp failed(state, batch, {:error, reason} = result) do
    if State.lease_valid?(state) do
      %{retry_backoff_ms: base, retry_backoff_max_ms: max} = state.config.upload
      delay = min(base * Integer.pow(2, min(batch.attempts, 20)), max)
      Process.send_after(self(), {:retry_upload, batch.ref}, delay)

      Telemetry.emit(
        [:cell, :upload_retry],
        %{delay_ms: delay},
        Map.merge(commit_meta(state, batch), %{attempt: batch.attempts + 1, reason: reason})
      )

      pipe =
        Pipe.update(
          state.pipe,
          batch.ref,
          &%{&1 | pid: nil, attempts: &1.attempts + 1, last: reason}
        )

      {:ok, %{state | pipe: pipe}}
    else
      upload_failed(state, batch, result)
    end
  end

  defp failed(state, batch, result), do: upload_failed(state, batch, result)

  @doc """
  Retries an upload whose backoff ended. A lease that ran out meanwhile stops
  the cell with the last failure.
  """
  @spec retry_upload(State.t(), reference) :: {:ok, State.t()} | {:stop, term, State.t()}
  def retry_upload(state, ref) do
    case Pipe.find(state.pipe, ref) do
      nil ->
        {:ok, state}

      batch ->
        if State.lease_valid?(state) do
          pid = start_upload(state, batch.upload, ref)
          {:ok, %{state | pipe: Pipe.update(state.pipe, ref, &%{&1 | pid: pid})}}
        else
          upload_failed(state, batch, {:error, batch.last})
        end
    end
  end

  @doc "Handles an abnormal exit from an in-flight upload process."
  @spec upload_exit(State.t(), pid, term) :: {:ok, State.t()} | {:stop, term, State.t()}
  def upload_exit(state, pid, reason) do
    case Enum.find(state.pipe.queue, &(&1.pid == pid and not &1.landed)) do
      nil -> {:ok, state}
      batch -> upload_failed(state, batch, {:upload_exit, reason})
    end
  end

  defp upload_failed(state, batch, result) do
    {stop, result, reason} =
      case result do
        :taken -> {:fenced, :fenced, :fenced}
        {:error, reason} -> {{:sync_failed, reason}, :error, reason}
        reason -> {{:sync_failed, reason}, :error, reason}
      end

    meta = Map.merge(commit_meta(state, batch), %{result: result, reason: reason})
    Commit.emit(batch.started, commit_measures(batch), meta)
    {:stop, stop, refuse_taken(state, batch, result)}
  end

  # A put that found another writer's object proves the batch is not in the
  # chain (design §6): its callers get a definite refusal. Any other failure
  # leaves the outcome open, which `Shutdown.stop_serving/3` answers.
  defp refuse_taken(state, batch, :fenced) do
    Enum.each(batch.items, fn {_kind, from, _} -> GenServer.reply(from, {:error, :fenced}) end)
    %{state | pipe: Pipe.drop(state.pipe, batch.ref)}
  end

  defp refuse_taken(state, _batch, _result), do: state

  # Acknowledges the landed batches at the head of the queue, in order.
  defp pop(%State{pipe: %{queue: [%{landed: true} = batch | rest]}} = state, _popped) do
    Fault.point(:cell_before_ack, %{cell: state.id, txid: batch.txid})
    acked = %{txid: batch.txid, epoch: batch.epoch, data: batch.data}
    state = %{state | pipe: %{state.pipe | queue: rest, acked: acked}}
    Hold.put_upload(state.config, state.repl_ctx, batch.upload)
    Fault.point(:hold_after_ack, %{cell: state.id, txid: batch.txid})
    Compactor.notify(state.config, state.id, batch.txid)
    now = System.monotonic_time()

    Commit.emit(
      batch.started,
      Map.put(commit_measures(batch), :queued_ms, ms(now - batch.started)),
      Map.put(commit_meta(state, batch), :result, :ok)
    )

    verdict = check_reads(batch.items, state)
    answer(state, batch.items, verdict)
    Commit.after_ack(state, batch.txid)
    Fault.point(:cell_after_ack, %{cell: state.id, txid: batch.txid})

    if verdict == :lost, do: {:stop, :lease_lost, state}, else: pop(state, true)
  end

  defp pop(state, popped?) do
    state = if popped?, do: Publisher.after_ack(state), else: state
    if state.pipe.flush_wanted, do: flush(state), else: {:ok, state}
  end

  defp commit_meta(state, batch),
    do: %{cell: state.id, location: state.location.id, epoch: batch.epoch, txid: batch.txid}

  defp commit_measures(batch), do: %{transactions: batch.writes, inflight: batch.inflight}

  defp ms(native), do: System.convert_time_unit(native, :native, :millisecond)

  # Waits for one upload process, bounded by the upload deadlines.
  defp await(state) do
    case await(state, 2 * state.config.op_timeout_ms + state.config.upload.retry_backoff_max_ms) do
      {:timeout, state} -> upload_failed(state, hd(state.pipe.queue), :timeout)
      answer -> answer
    end
  end

  defp await(state, timeout_ms) do
    pids = Pipe.pids(state.pipe)

    receive do
      {:landed, ref, result} ->
        landed(state, ref, result)

      {:retry_upload, ref} ->
        retry_upload(state, ref)

      {:EXIT, pid, reason} when reason != :normal and is_map_key(pids, pid) ->
        upload_failed(
          state,
          Enum.find(state.pipe.queue, &(&1.pid == pid)),
          {:upload_exit, reason}
        )
    after
      timeout_ms -> {:timeout, state}
    end
  end

  @doc "Encodes what is pending and waits until every batch is acknowledged."
  @spec drain(State.t()) :: {:ok, State.t()} | {:stop, term, State.t()}
  def drain(state) do
    with {:ok, state} <- flush_now(state),
         {:ok, state} <- settle(state),
         do: backstop(state)
  end

  @doc """
  Like `drain/1`, but gives up at the deadline and leaves the queue as it is:
  the uploads go on and their callers are answered as usual.
  """
  @spec drain_within(State.t(), pos_integer) ::
          {:ok, State.t()} | {:busy, State.t()} | {:stop, term, State.t()}
  def drain_within(state, deadline_ms) do
    limit = System.monotonic_time(:millisecond) + deadline_ms
    with {:ok, state} <- flush_now(state), do: settle_within(state, limit)
  end

  # The orphan batch of `:replicate` is awaited within the deadline too.
  defp settle_within(state, limit, replicated? \\ false)

  defp settle_within(%State{pipe: %{queue: []}} = state, limit, replicated?) do
    case orphan(state) do
      false ->
        {:ok, state}

      found when found == :lost or replicated? or state.config.sql.orphan_frames == :stop ->
        {:stop, :orphan_frames, state}

      :frames ->
        log_orphans(state)
        with {:ok, state} <- orphan_batch(state), do: settle_within(state, limit, true)
    end
  end

  defp settle_within(state, limit, replicated?) do
    case await(state, max(limit - System.monotonic_time(:millisecond), 0)) do
      {:ok, state} -> settle_within(state, limit, replicated?)
      {:timeout, state} -> {:busy, state}
      {:stop, _, _} = stop -> stop
    end
  end

  @doc "Waits until every in-flight batch in the pipeline is acknowledged."
  @spec settle(State.t()) :: {:ok, State.t()} | {:stop, term, State.t()}
  def settle(%State{pipe: %{queue: []}} = state), do: {:ok, state}

  def settle(state) do
    with {:ok, state} <- await(state), do: settle(state)
  end

  # Committed frames that no write carries (design §15): no write waits for a
  # batch, yet the WAL holds frames no batch has encoded. The write path keeps
  # this from happening; the check is for what it cannot foresee. It compares
  # the wal-index header with what the cell's own writes left, and looks at
  # the WAL file, so it runs where a cut or a sleep is reported and before every
  # feed cleanup, whether batches are in flight or not: the frames of a batch
  # in flight are encoded already. A write that failed is judged by the
  # position of the WAL at its start instead (`Sqlite.wal_advanced?/1`).
  # `:frames` are in the WAL and a batch can carry them; `:lost` says the WAL
  # restarted or the header cannot be read, so no batch can: the cell stops
  # whatever `sql: [orphan_frames:]` says.
  defp orphan(%State{conn: conn, pending: [], feed: %{unsent: false}} = state) when conn != nil do
    case Sqlite.foreign_write(conn) do
      :none -> if Replicator.unreplicated?(state.repl, conn), do: :frames, else: false
      :advanced -> :frames
      _restarted_or_error -> :lost
    end
  end

  defp orphan(_state), do: false

  defp orphan?(state), do: orphan(state) != false

  @doc """
  Applies `sql: [orphan_frames:]` to any committed frames no write carries.
  `:stop` stops the cell, discarding the local file so the next wake restores
  from the store; `:replicate` sends them as a batch of their own with the feed
  rows stamped. A cleanup passes `wait?: false` so the orphan batch queues
  behind those in flight.
  """
  @spec backstop(State.t(), boolean) :: {:ok, State.t()} | {:stop, term, State.t()}
  def backstop(state, wait? \\ true) do
    case orphan(state) do
      false ->
        {:ok, state}

      found ->
        log_orphans(state)

        case {found, state.config.sql.orphan_frames} do
          {:lost, _} -> {:stop, :orphan_frames, state}
          {:frames, :stop} -> {:stop, :orphan_frames, state}
          {:frames, :replicate} when wait? -> replicate_orphans(state)
          {:frames, :replicate} -> orphan_batch(state)
        end
    end
  end

  @doc "Logs that the cell found committed WAL frames no write carries."
  @spec log_orphans(State.t()) :: :ok
  def log_orphans(state),
    do: Logger.error("Alambique cell #{state.id} had committed frames no write carries")

  @doc "Verifies that no unreplicated orphan frames remain."
  @spec replicated(State.t()) :: {:ok, State.t()} | {:stop, :orphan_frames, State.t()}
  def replicated(state),
    do: if(orphan?(state), do: {:stop, :orphan_frames, state}, else: {:ok, state})

  @doc "Sends orphan WAL frames as a batch, awaits it, and verifies none remain."
  @spec replicate_orphans(State.t()) :: {:ok, State.t()} | {:stop, term, State.t()}
  def replicate_orphans(state) do
    with {:ok, state} <- orphan_batch(state),
         {:ok, state} <- settle(state) do
      replicated(state)
    end
  end

  @doc """
  Sends orphan frames as a batch of their own, with feed rows stamped. The
  header the check saw is accounted for first: the stamp is a commit of the
  cell's own, and the batch encodes the WAL after the check.
  """
  @spec orphan_batch(State.t()) :: {:ok, State.t()} | {:stop, term, State.t()}
  def orphan_batch(state) do
    with :ok <- Sqlite.accept_foreign_write(state.conn),
         {:ok, state} <- Publisher.try_stamp(state) do
      flush_now(%{state | feed: %{state.feed | unsent: true}})
    else
      {:error, reason} -> {:stop, {:stamp_failed, reason}, state}
    end
  end

  # One read of the lease serves every checked read of the batch.
  defp check_reads(pending, state) do
    if Enum.any?(pending, &match?({:checked_read, _, _}, &1)), do: check_lease(state), else: :ok
  end

  # A checked read whose lease is lost gets no answer: it exits with the cell.
  defp answer(state, pending, verdict) do
    :atomics.sub(state.load, Layout.slot(:callers), length(pending))

    # Items are kept newest first; callers are answered in arrival order.
    pending
    |> Enum.reverse()
    |> Enum.each(fn
      {:checked_read, from, reply} -> answer_checked(verdict, from, reply)
      {_kind, from, reply} -> GenServer.reply(from, reply)
    end)
  end

  defp answer_checked(:ok, from, reply), do: GenServer.reply(from, reply)
  defp answer_checked(:lost, _from, _reply), do: :ok

  defp answer_checked({:unreadable, reason}, from, _reply),
    do: GenServer.reply(from, {:error, {:lease_unreadable, reason}})

  @doc "Verifies that the stored lease still belongs to this cell."
  @spec check_lease(State.t()) :: :ok | :lost | {:unreadable, term}
  def check_lease(state) do
    case Lease.verify(state.lease_ctx, state.lease) do
      :ok -> :ok
      {:error, :lost} -> :lost
      {:error, reason} -> {:unreadable, reason}
    end
  end
end
