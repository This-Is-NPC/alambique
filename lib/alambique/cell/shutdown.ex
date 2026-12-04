defmodule Alambique.Cell.Shutdown do
  @moduledoc false
  # Hibernation, release tail compaction, abnormal stop handling and GenServer
  # termination for one cell process (design §7, §9).

  require Logger
  require Alambique.Cell.Layout

  alias Alambique.{Admission, Inflight, Lease, Sqlite, Telemetry}
  alias Alambique.Cell.{Db, Hydration, Idle, Layout, Local, Pipe, Pipeline, State}
  alias Alambique.Compaction.{Compactor, Hold, Slots}
  alias Alambique.Feed.Publisher
  alias Alambique.Replication.{Replicator, Retry}

  @doc """
  Hibernation (design §7): uploads what is pending, checkpoints, compacts a
  long level-0 tail when configured, and releases the lease. The third element
  is `:ok`, or the error of a release that failed (the cell is asleep and its
  lease expires as after a crash).
  """
  @spec hibernate(State.t(), atom, integer | :infinity, non_neg_integer | nil) ::
          {:ok, State.t(), :ok | {:error, {:release_failed, term}}} | {:stop, term, State.t()}
  def hibernate(state, why, deadline, release_ms \\ nil) do
    started = System.monotonic_time()

    with {:ok, state} <- Pipeline.drain(state),
         {:ok, state} <- Idle.reopen_if_dirty(state),
         state = Publisher.flush(state),
         # Never answer a release with `:ok` while frames are unreplicated,
         # whatever the option says.
         {:ok, state} <- Pipeline.replicated(state) do
      state = finish_local(state)
      {compacted, tail, spent} = compact_tail(state, why, deadline, release_ms)
      released = release(state)

      Telemetry.span_stop([:cell, :hibernate], started, %{tail: tail, compact_duration: spent}, %{
        cell: state.id,
        location: state.location.id,
        epoch: state.lease.epoch,
        reason: why,
        compaction: compacted
      })

      {:ok, state, released}
    end
  end

  @doc """
  Ends serving without a clean hibernation: answers every waiting caller with
  an error, frees held resources, and returns a GenServer stop tuple.
  """
  @spec stop_serving(State.t(), term) :: {:stop, {:shutdown, term}, State.t()}
  def stop_serving(state, reason) do
    {:stop, {:shutdown, reason}, do_stop_serving(state, reason)}
  end

  @doc "Like `stop_serving/2`, also replying `reply` to the current call."
  @spec stop_serving(State.t(), term, term) :: {:stop, {:shutdown, term}, term, State.t()}
  def stop_serving(state, reason, reply) do
    {:stop, {:shutdown, reason}, reply, do_stop_serving(state, reason)}
  end

  @doc "Closes the connection and releases the lease if one was acquired."
  @spec abandon(State.t()) :: :ok | {:error, term}
  def abandon(%State{lease: nil} = state), do: close(state)

  def abandon(state) do
    _ = close(state)
    release(state)
  end

  @doc "Final cleanup invoked from `GenServer.terminate/2`."
  @spec terminate(term, State.t(), pos_integer) :: :ok | {:error, term}
  def terminate(reason, state, shutdown_ms) do
    # A sidecar write does not outlive the cell: a link does not end it on a
    # normal stop.
    if is_pid(state.sidecar), do: Process.exit(state.sidecar, :kill)
    mark_stopped(state)
    result = Inflight.busy(state.inflight, fn -> finish(reason, state, shutdown_ms) end)
    # After the last acknowledgement of a clean stop.
    Hold.drop_cell(state.config, state.id)
    Admission.forget(state.config, self())
    result
  end

  defp do_stop_serving(state, reason) do
    error = {:error, reason}
    Enum.each(state.pending, fn {_kind, from, _} -> GenServer.reply(from, error) end)
    Enum.each(state.parked, fn {_call, from, _at} -> GenServer.reply(from, error) end)

    for {kind, from, _} <- Pipe.items(state.pipe) do
      GenServer.reply(from, if(kind == :write, do: {:error, :outcome_unknown}, else: error))
    end

    Pipe.kill(state.pipe)
    mark_stopped(state)

    Telemetry.emit([:cell, :stop], %{}, %{
      cell: state.id,
      epoch: state.lease && state.lease.epoch,
      reason: reason
    })

    state = %{state | pending: [], parked: [], pipe: %{state.pipe | queue: []}}
    # A fenced or lost lease belongs to someone else; any other lease is ours to give back.
    # An expired one no longer lets us publish. A file that failed to hydrate cannot be read.
    state =
      if reason not in [:fenced, :lease_lost, :lease_expired] and
           not match?({:hydration_failed, _}, reason),
         do: Publisher.flush(state),
         else: state

    # The cell stops whatever the release answers, and it logs its failure.
    _ = if reason in [:fenced, :lease_lost], do: close(state), else: abandon(state)
    %{state | mode: :stopped, conn: nil, kept: nil, feed: %{state.feed | reader: nil}}
  end

  # Set when the cell stops serving, before its stop event.
  defp mark_stopped(state), do: :atomics.put(state.load, Layout.slot(:stopped), 1)

  # A release compacts a long level-0 tail before it gives the lease away, so
  # the next node wakes on a short chain (design §9), when its reason is in
  # `compaction: [release_on:]`: `:request` (`Alambique.hibernate/3`, a drain,
  # a move), `:shutdown` (the stop of the instance), `:evict` (room for another
  # cell), `:idle` and `:frozen`. It stops at `release_deadline_ms`, or earlier at
  # the end of the lease, and `release_reserve_ms` before the time the caller
  # stops waiting (`deadline`, monotonic; the stop of the instance has its
  # shutdown time), and hands over with what it merged. Returns the outcome
  # (`:none`, `:busy`, `:done`, `:deadline`, `:deadline_error` or `:error`), the level-0
  # files still in the chain (0 when it did not look) and the time spent.
  defp compact_tail(%State{config: %{compaction: c}} = state, why, deadline, release_ms) do
    budget =
      if c != nil and why in c.release_on,
        do:
          [
            release_ms || c.release_deadline_ms,
            State.lease_left_ms(state),
            call_left(deadline, c)
          ]
          |> Enum.min()
          |> max(0),
        else: 0

    if budget == 0, do: {:none, 0, 0}, else: compact_within(state, c, budget)
  end

  # Waits for one of the `release_concurrency` places of the node inside the
  # budget, and compacts with what is left of it. A cell that finds none by
  # then releases without looking at the chain (`:busy`).
  defp compact_within(%State{config: config} = state, c, budget) do
    started = System.monotonic_time()
    deadline = Retry.deadline_in(budget)

    {outcome, tail} =
      case Slots.acquire(config, c.release_concurrency, deadline) do
        :busy ->
          {:busy, 0}

        {:ok, place} ->
          try do
            compact_left(state, c, deadline)
          after
            Slots.release(config, place)
          end
      end

    {outcome, tail, System.monotonic_time() - started}
  end

  defp compact_left(state, c, deadline) do
    case deadline - System.monotonic_time(:millisecond) do
      left when left > 0 ->
        result = Compactor.compact(state.config, state.repl_ctx, state.id, left)
        release_compaction(result, deadline, state.id, c.release_min_tail)

      _ ->
        {:busy, 0}
    end
  end

  defp call_left(:infinity, _c), do: :infinity

  defp call_left(deadline, c),
    do: deadline - System.monotonic_time(:millisecond) - c.release_reserve_ms

  # A pass that found a short tail did nothing; one that merged and left a
  # short tail is `:done`.
  defp release_compaction({:ok, %{merges: 0, tail: tail}}, _deadline, _cell, min)
       when tail < min,
       do: {:none, tail}

  defp release_compaction({:ok, %{more: false, tail: tail}}, _deadline, _cell, _min),
    do: {:done, tail}

  defp release_compaction({:ok, %{more: true, tail: tail}}, _deadline, _cell, _min),
    do: {:deadline, tail}

  defp release_compaction({:error, reason}, deadline, cell, _min) do
    if System.monotonic_time(:millisecond) >= deadline do
      # The budget ended inside a request before the pass knew the chain.
      {:deadline_error, 0}
    else
      Logger.warning(
        "Alambique could not compact #{cell} before releasing it: #{inspect(reason)}"
      )

      {:error, 0}
    end
  end

  # The checkpoint follows the last upload, so the file holds every
  # replicated frame before the marker says so. Closing never checkpoints
  # (design §6).
  defp finish_local(%State{conn: nil, kept: kept, pending: [], pipe: %{queue: []}} = state)
       when kept != nil do
    %{repl: repl, path: path} = state

    # The idle close checkpointed; closing left the emptied WAL and its index.
    Enum.each(["-wal", "-shm"], &File.rm(path <> &1))
    mark_local(path, repl)
    Sqlite.release(kept)
    %{state | kept: nil}
  end

  defp finish_local(%State{pending: [], pipe: %{queue: []}} = state) do
    # A reader would keep the checkpoint from finishing and the file open.
    state = Publisher.close_reader(state)
    checkpointed = Replicator.checkpoint(state.repl, state.conn)
    _ = Db.close(state.conn)
    state = %{state | conn: nil}

    # A file that is still being filled is not kept (design §16).
    if Hydration.hydrating?(state) do
      Hydration.discard(state)
    else
      case checkpointed do
        {:ok, repl} ->
          # Closing leaves the emptied WAL and its index behind.
          Enum.each(["-wal", "-shm"], &File.rm(state.path <> &1))
          mark_local(state.path, repl)

        _ ->
          :ok
      end

      state
    end
  end

  # The marker only lets the next wake reuse the file: without it the file is
  # restored again.
  defp mark_local(path, repl) do
    _ = Local.mark(path, repl.txid, repl.checksum, repl.page_size)
    :ok
  end

  defp release(%State{lease: lease, lease_ctx: ctx}) do
    case Lease.release(ctx, lease) do
      :ok ->
        :ok

      # Someone took the cell meanwhile (design §5); the lease is theirs.
      {:error, :lost} ->
        :ok

      {:error, reason} ->
        Logger.warning("Alambique could not release a lease: #{inspect(reason)}")
        {:error, {:release_failed, reason}}
    end
  end

  # The reader first: it never outlives the connection it reads next to.
  defp close(%State{conn: conn, kept: kept} = state) do
    _ = Publisher.close_reader(state)
    if kept, do: Sqlite.release(kept)
    if conn, do: Db.close(conn), else: :ok
  end

  defp finish(:shutdown, %State{mode: :serving} = state, shutdown_ms) do
    case hibernate(state, :shutdown, System.monotonic_time(:millisecond) + shutdown_ms) do
      {:ok, _state, _released} -> :ok
      {:stop, _reason, state} -> abandon(state)
    end
  end

  # A cell that ends before its wake did gives its wake slot back.
  defp finish(_reason, %State{mode: :waking} = state, _shutdown_ms) do
    Admission.end_wake(state.config, self())
    close(state)
  end

  defp finish(_reason, state, _shutdown_ms), do: close(state)
end
