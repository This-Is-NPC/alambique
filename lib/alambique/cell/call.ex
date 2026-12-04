defmodule Alambique.Cell.Call do
  @moduledoc false
  # Request dispatch and write/migration execution for one serving cell process
  # (`GenServer.handle_call/3` and parked-call release after lazy hydration).

  require Alambique.Cell.Layout

  alias Alambique.{DiskFull, Fault, Inflight, Sqlite, Telemetry, Tx}

  alias Alambique.Cell.{
    Checkpoint,
    Db,
    Facts,
    Idle,
    Layout,
    Pipeline,
    Refresh,
    Shutdown,
    State,
    Wake
  }

  alias Alambique.Feed.Publisher
  alias Alambique.Replication.Replicator

  @doc """
  Handles a `GenServer.handle_call/3` request on a cell process, enforcing
  call deadlines, lazy-hydration parking, the inflight busy marker and fact
  publication.
  """
  @spec handle(term, GenServer.from(), State.t()) ::
          {:noreply, State.t()}
          | {:reply, term, State.t()}
          | {:stop, term, State.t()}
          | {:stop, term, term, State.t()}
  # The router stamps a call with the time its caller stops waiting. A call
  # taken from the mailbox after that is dropped unrun: nobody can read its
  # answer (`GenServer.call` does not cancel it).
  def handle({:deadline, at, request} = call, from, state) do
    if System.monotonic_time(:millisecond) < at do
      if parkable?(state, request),
        do: park(state, call, from),
        else: handle(request, from, state)
    else
      :atomics.sub(state.load, Layout.slot(:admitted), 1)
      {:noreply, state}
    end
  end

  # A refresh of the options is no activity and no write: it leaves the idle
  # clock, the cache and the marker alone, and does not wait for a hydration.
  # The answer comes from `info({:options_resolved, ...})`.
  def handle(:refresh_options, from, %State{mode: :serving} = state) do
    # The router counted the call (`Cell.admit/2`); taken back at once, as the
    # call is answered later without being parked.
    :atomics.sub(state.load, Layout.slot(:admitted), 1)
    Refresh.start(state, from)
  end

  def handle(request, from, %State{mode: :serving} = state) do
    if parkable?(state, request) do
      park(state, request, from)
    else
      answer =
        state.inflight |> Inflight.busy(fn -> call(request, from, state) end) |> tracked()

      # Taken back once the call is parked or answered, so it counts all along.
      unless hibernation?(request), do: :atomics.sub(state.load, Layout.slot(:admitted), 1)
      answer
    end
  end

  @doc "Runs parked calls in arrival order once lazy hydration finishes."
  @spec release_parked(State.t()) :: {:noreply, State.t()} | {:stop, term, State.t()}
  def release_parked(%State{parked: []} = state), do: {:noreply, Publisher.after_ack(state)}

  def release_parked(state) do
    parked = Enum.reverse(state.parked)
    {_call, _from, oldest} = hd(parked)

    Telemetry.emit(
      [:cell, :writes_released],
      %{
        count: length(parked),
        wait_ms: System.convert_time_unit(System.monotonic_time() - oldest, :native, :millisecond)
      },
      %{cell: state.id}
    )

    # What the previous owner left unpublished waited for the checksum too.
    state = Publisher.after_ack(state)

    Enum.reduce_while(parked, {:noreply, %{state | parked: []}}, fn {call, from, _at},
                                                                    {:noreply, state} ->
      case handle(call, from, state) do
        {:noreply, state} ->
          {:cont, {:noreply, state}}

        {:reply, reply, state} ->
          GenServer.reply(from, reply)
          {:cont, {:noreply, state}}

        {:stop, reason, reply, state} ->
          GenServer.reply(from, reply)
          {:halt, {:stop, reason, state}}

        {:stop, _reason, _state} = stop ->
          {:halt, stop}
      end
    end)
  end

  # A write that arrives while the file is still being filled waits for the
  # end of the hydration (design §16): until then the pages the transaction
  # reads, and the CRCs of its segment, may come from a file that no checksum
  # has covered. With `verify_reads` so does a read, so that no statement
  # blocks a dirty IO scheduler on a page that is not there yet. The call keeps
  # counting in `load`, so the cell is not idle.
  defp parkable?(%State{mode: :serving, hydrator: hydrator} = state, request)
       when hydrator != nil do
    lazy = state.config.lazy_restore

    (lazy.verify_writes and write_call?(request)) or (lazy.verify_reads and read_call?(request))
  end

  defp parkable?(_state, _request), do: false

  defp write_call?({:transaction, _fun, _ms}), do: true
  defp write_call?({:execute, _sql, _params, _ms}), do: true
  defp write_call?({:isolated, _request}), do: true
  defp write_call?({:migrate, _wake}), do: true
  defp write_call?(_request), do: false

  defp read_call?({:query, _sql, _params, _ms}), do: true
  defp read_call?({:checked_query, _sql, _params, _ms}), do: true
  defp read_call?(_request), do: false

  defp park(state, call, from) do
    state = %{state | parked: [{call, from, System.monotonic_time()} | state.parked]}
    Facts.publish(state)
    {:noreply, state}
  end

  defp hibernation?({:hibernate, _, _}), do: true
  defp hibernation?({:hibernate_if_idle, _, _}), do: true
  defp hibernation?({:evict, _, _}), do: true
  defp hibernation?(_), do: false

  defp tracked(answer) do
    case elem(answer, tuple_size(answer) - 1) do
      %State{mode: :serving} = state -> Facts.publish(state, true)
      _ -> :ok
    end

    answer
  end

  defp call(request, from, state) do
    state = %{state | last_active: System.monotonic_time(:millisecond)}
    :atomics.put(state.load, Layout.slot(:last_used), state.last_active)

    if State.lease_valid?(state) do
      case Idle.reopen_for(request, state) do
        {:ok, state} -> serve_call(request, from, Idle.restore_cache(state))
        {:stop, reason, state} -> Shutdown.stop_serving(state, reason, {:error, reason})
      end
    else
      Shutdown.stop_serving(state, :lease_expired, {:error, :lease_expired})
    end
  end

  # A read that may see unacknowledged writes is answered after the newest
  # batch that carries one is durable, which implies every earlier batch is, so
  # no caller observes a write that could still be lost. A feed cleanup batch
  # carries none: it only removes rows already published, so reads do not wait
  # for it.
  defp serve_call({:query, sql, params, ms}, from, state) do
    reply = Db.read(state.conn, sql, params, Db.limits(state.config, ms))

    case Pipeline.wait(state, {:read, from, reply}) do
      {:ok, state} -> {:noreply, state}
      :none -> {:reply, reply, state}
    end
  end

  # A checked read (design §5) is answered only if the lease is still ours
  # after the read ran. When it is not, the caller gets no answer and the
  # router sends the call to the new owner.
  defp serve_call({:checked_query, sql, params, ms}, from, state) do
    reply = Db.read(state.conn, sql, params, Db.limits(state.config, ms))

    case Pipeline.wait(state, {:checked_read, from, reply}) do
      {:ok, state} ->
        {:noreply, state}

      :none ->
        case Pipeline.check_lease(state) do
          :ok -> {:reply, reply, state}
          :lost -> Shutdown.stop_serving(state, :lease_lost)
          {:unreadable, reason} -> {:reply, {:error, {:lease_unreadable, reason}}, state}
        end
    end
  end

  defp serve_call({:transaction, fun, ms}, from, state), do: write(state, from, fun, ms)

  defp serve_call({:execute, sql, params, ms}, from, state),
    do: write(state, from, execute_fun(sql, params), ms)

  # An isolated write owns its batch (design §13): the pending commits are
  # encoded first, and its own batch is encoded before the next call runs.
  defp serve_call({:isolated, request}, from, state) do
    case Pipeline.flush_now(state) do
      {:ok, state} -> isolated(request, from, state)
      {:stop, reason, state} -> Shutdown.stop_serving(state, reason, {:error, reason})
    end
  end

  # Every earlier commit is durable, so the TXID is a cut: all writes committed
  # before this call are at or below it, all after are above.
  defp serve_call(:position, _from, state) do
    case Pipeline.drain(state) do
      {:ok, %State{pipe: %{acked: acked}} = state} ->
        {:reply, {:ok, Map.put(acked, :awake, true)}, state}

      {:stop, reason, state} ->
        Shutdown.stop_serving(state, reason, {:error, reason})
    end
  end

  defp serve_call(:touch, _from, state), do: {:reply, :ok, state}

  # Like `Shutdown.hibernate/4` and the checkpoint of a big WAL: every upload is
  # acknowledged before the WAL is truncated, but the cell stays awake. A queue
  # that does not empty within the deadline leaves the WAL for later.
  # A closed database has checkpointed: nothing is left in the WAL.
  defp serve_call({:checkpoint, _deadline_ms}, _from, %State{conn: nil} = state),
    do: {:reply, :ok, state}

  defp serve_call({:checkpoint, deadline_ms}, _from, state) do
    case Pipeline.drain_within(state, deadline_ms) do
      {:ok, state} -> Checkpoint.requested(state)
      {:busy, state} -> {:reply, {:error, :busy}, state}
      {:stop, reason, state} -> Shutdown.stop_serving(state, reason, {:error, reason})
    end
  end

  # `at` is the time the caller stops waiting (`:infinity` for none);
  # `release_ms` replaces `release_deadline_ms` for this release (`nil`: keep it).
  defp serve_call({:hibernate, at, release_ms}, _from, state) do
    case Shutdown.hibernate(state, :request, at, release_ms) do
      {:ok, state, released} -> {:stop, :normal, released, %{state | mode: :stopped}}
      {:stop, reason, state} -> Shutdown.stop_serving(state, reason, {:error, reason})
    end
  end

  # Another cell needs the room (`Admission`): a hibernation like the request's,
  # with its own reason so that `compaction: [release_on:]` can tell them apart.
  defp serve_call({:evict, at, release_ms}, _from, state) do
    case Shutdown.hibernate(state, :evict, at, release_ms) do
      {:ok, state, released} -> {:stop, :normal, released, %{state | mode: :stopped}}
      {:stop, reason, state} -> Shutdown.stop_serving(state, reason, {:error, reason})
    end
  end

  # A move that must not disturb the cell (`Alambique.move/4`,
  # `only_if_idle: true`). The request itself is not counted, so a count above
  # zero is another call: one waiting in the mailbox or parked on a write. The
  # wake is over: a call that arrived during it is counted.
  defp serve_call({:hibernate_if_idle, at, release_ms}, from, state) do
    case pending_calls(state.load) do
      0 -> serve_call({:hibernate, at, release_ms}, from, state)
      _ -> {:reply, {:error, :busy}, state}
    end
  end

  # Writes are durable before the migrations run, which then upload their own
  # batch. The wake already migrated a cell that `{:migrate, true}` woke.
  defp serve_call({:migrate, _wake}, _from, state) do
    case Pipeline.drain(state) do
      {:ok, state} -> migrate(state)
      {:stop, reason, state} -> Shutdown.stop_serving(state, reason, {:error, reason})
    end
  end

  defp pending_calls(load),
    do: :atomics.get(load, Layout.slot(:callers)) + :atomics.get(load, Layout.slot(:admitted))

  defp execute_fun(sql, params) do
    fn tx ->
      case Tx.execute(tx, sql, params) do
        {:ok, result} -> result
        {:error, reason} -> Tx.rollback(tx, reason)
      end
    end
  end

  defp isolated({:transaction, fun, ms}, from, state), do: write(state, from, fun, ms, true)

  defp isolated({:execute, sql, params, ms}, from, state),
    do: write(state, from, execute_fun(sql, params), ms, true)

  defp write(state, from, fun, ms, isolated? \\ false, retried? \\ false) do
    txid = Replicator.next_txid(state.repl)

    case Db.transaction(state.conn, txid, Publisher.wrap(state, fun),
           select: state.config.feed,
           isolated: isolated?,
           limits: Db.write_limits(state.config, ms)
         ) do
      {:ok, value} ->
        committed(state, from, value, isolated?)

      # The write did not run: something else wrote to the file.
      {:error, :foreign_write} ->
        foreign_write(state, from, {fun, ms, isolated?}, retried?)

      {:error, reason} ->
        write_failed(state, from, reason)
    end
  end

  defp committed(state, from, value, isolated?) do
    state = Publisher.committed(state)
    state = %{state | pending: [{:write, from, {:ok, value}} | state.pending]}
    :atomics.add(state.load, Layout.slot(:callers), 1)
    Fault.point(:cell_after_commit, %{cell: state.id, txid: state.repl.txid})
    if isolated?, do: encode_now(state), else: {:noreply, Pipeline.queue_flush(state)}
  end

  # A function closed the connection: nothing can be read from it, so
  # nothing is handed to the feed.
  defp write_failed(state, _from, {:rollback_failed, :connection_closed} = reason),
    do: Shutdown.stop_serving(%{state | conn: nil}, reason, {:error, reason})

  defp write_failed(state, _from, {:rollback_failed, _} = reason),
    do: Shutdown.stop_serving(state, reason, {:error, reason})

  defp write_failed(state, from, reason) do
    case Sqlite.wal_advanced?(state.conn) do
      false -> write_failed_clean(state, reason)
      _ -> orphaned_write(state, from, reason)
    end
  end

  # No frames were left. A commit of no frames whose `query_only` failed stops
  # the cell.
  defp write_failed_clean(state, reason) do
    case Db.fatal?(reason) do
      true -> Shutdown.stop_serving(state, reason, {:error, reason})
      false -> {:reply, {:error, reason}, state}
    end
  end

  defp encode_now(state) do
    case Pipeline.flush_now(state) do
      {:ok, state} -> {:noreply, state}
      {:stop, reason, state} -> Shutdown.stop_serving(state, reason)
    end
  end

  # The connection found a header its own writes do not account for before the
  # write began (`Db.transaction/4`) and did not run it. `:stop` stops the
  # cell and the caller gets `{:error, :orphan_frames}`. `:replicate` makes
  # the frames a batch, when they are in the WAL, and runs the write again;
  # a WAL that restarted, or a second refusal, stops the cell.
  defp foreign_write(state, from, {fun, ms, isolated?}, retried?) do
    Pipeline.log_orphans(state)
    found = Sqlite.foreign_write(state.conn)

    if found == :advanced and state.config.sql.orphan_frames == :replicate and not retried? do
      replicate_and_retry(state, from, {fun, ms, isolated?})
    else
      Shutdown.stop_serving(state, :orphan_frames, {:error, :orphan_frames})
    end
  end

  defp replicate_and_retry(state, from, {fun, ms, isolated?}) do
    with {:ok, state} <- Pipeline.orphan_batch(state),
         {:ok, state} <- Pipeline.settle(state) do
      write(state, from, fun, ms, isolated?, true)
    else
      {:stop, reason, state} -> Shutdown.stop_serving(state, reason, {:error, reason})
    end
  end

  # A write failed and left committed frames (the WAL moved during its
  # transaction). `:stop` answers the caller with its error and stops: writes
  # not sent get the stop reason and those in flight `:outcome_unknown`.
  # `:replicate` parks the caller as a write: the stamp, the reads' wait and
  # the batch apply, and it is answered after the batch with
  # `{:error, {:committed, reason}}`, because its rows are durable then. A
  # failed `query_only` stops the cell after that batch.
  defp orphaned_write(state, from, reason) do
    Pipeline.log_orphans(state)

    case state.config.sql.orphan_frames do
      :stop ->
        Shutdown.stop_serving(state, :orphan_frames, {:error, reason})

      :replicate ->
        item = {:write, from, {:error, {:committed, reason}}}
        :atomics.add(state.load, Layout.slot(:callers), 1)
        state = %{state | pending: [item | state.pending]}

        if Db.fatal?(reason),
          do: replicate_and_stop(state, reason),
          else: {:noreply, Pipeline.queue_flush(state)}
    end
  end

  # The connection is in an unknown mode after a commit: what it committed is
  # made durable and the callers are answered, then the cell stops.
  defp replicate_and_stop(state, reason) do
    case with({:ok, state} <- Pipeline.orphan_batch(state), do: Pipeline.settle(state)) do
      {:ok, state} -> Shutdown.stop_serving(state, reason)
      {:stop, reason, state} -> Shutdown.stop_serving(state, reason)
    end
  end

  # A refused or failed migration leaves the cell serving; anything else, such
  # as a failed upload, stops it like a failed commit.
  defp migrate(%State{repl: %{txid: before}} = state) do
    case Wake.remigrate(state) do
      {:ok, state} ->
        migrated(state, before, nil)

      {:error, reason, state} when elem(reason, 0) in [:bad_migrations, :schema_too_new] ->
        {:reply, {:error, reason}, state}

      {:error, {:migration, version, inner} = reason, state} when is_integer(version) ->
        if Db.fatal?(inner),
          do: stop_migrating(state, reason),
          else: migrated(state, before, DiskFull.classify(reason))

      {:error, reason, state} ->
        stop_migrating(state, reason)
    end
  end

  defp stop_migrating(state, reason) do
    stop = stop_reason(reason)
    Shutdown.stop_serving(state, stop, {:error, stop})
  end

  defp migrated(state, before, error) do
    state = if state.repl.txid == before, do: state, else: Publisher.after_ack(state)

    case {error, Db.user_version(state.conn)} do
      {nil, {:ok, version}} -> {:reply, {:ok, version}, state}
      {nil, {:error, reason}} -> {:reply, {:error, {:migration, reason}}, state}
      {error, _} -> {:reply, {:error, error}, state}
    end
  end

  defp stop_reason({:migration_sync, :fenced}), do: :fenced
  defp stop_reason({:migration_sync, reason}), do: {:sync_failed, reason}
  defp stop_reason(reason), do: {:migrate_failed, reason}
end
