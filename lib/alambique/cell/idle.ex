defmodule Alambique.Cell.Idle do
  @moduledoc false
  # Idle lifecycle of an awake cell: idle timers, page-cache shrink/restore,
  # idle connection close and transparent reopen on the next SQL request.

  require Alambique.Cell.Layout

  alias Alambique.Cell.{Checkpoint, Cleanup, Facts, Layout, Pipeline, State, Wake}
  alias Alambique.{Fault, Sqlite, Telemetry}
  alias Alambique.Feed.Publisher
  alias Alambique.Replication.Replicator

  @doc "Arms the `:idle` hibernation timer for `ms` milliseconds."
  @spec arm_idle(State.t(), non_neg_integer) :: State.t()
  def arm_idle(state, ms),
    do: %{state | idle: %{state.idle | timer: :erlang.start_timer(ms, self(), :idle)}}

  @doc """
  Arms the `:idle_cache` shrink timer from the cell's `:idle_cache_after_ms`
  option, if enabled. The timer carries its ref, so a message already queued
  when the timer was replaced is ignored.
  """
  @spec arm_cache(State.t()) :: State.t()
  def arm_cache(state) do
    case State.cell_opt(state, :idle_cache_after_ms) do
      nil -> state
      ms -> arm_cache(state, ms)
    end
  end

  @doc "Arms the `:idle_cache` shrink timer for `ms` milliseconds."
  @spec arm_cache(State.t(), non_neg_integer) :: State.t()
  def arm_cache(state, ms),
    do: %{state | idle: %{state.idle | cache: :erlang.start_timer(ms, self(), :idle_cache)}}

  @doc """
  Arms the `:idle_close` timer from the cell's `:idle_close_after_ms` option,
  if enabled. The timer carries its ref like the shrink timer does.
  """
  @spec arm_close(State.t()) :: State.t()
  def arm_close(state) do
    case State.cell_opt(state, :idle_close_after_ms) do
      nil -> state
      ms -> arm_close(state, ms)
    end
  end

  @doc "Arms the `:idle_close` timer for `ms` milliseconds."
  @spec arm_close(State.t(), non_neg_integer) :: State.t()
  def arm_close(state, ms),
    do: %{state | idle: %{state.idle | close: :erlang.start_timer(ms, self(), :idle_close)}}

  @doc "Cancels a timer reference if one is held."
  @spec cancel_timer(term) :: :ok
  def cancel_timer(ref) when is_reference(ref) do
    _ = :erlang.cancel_timer(ref, async: true, info: false)
    :ok
  end

  def cancel_timer(_ref), do: :ok

  @doc """
  Gives a shrunk connection its full `:cache_kib` limit back on the next call.
  If the pragma fails the cache is still small: the cell stays `:shrunk`, so
  the facts tell the truth and the next call tries again.
  """
  @spec restore_cache(State.t()) :: State.t()
  def restore_cache(%State{idle: %{cache: :shrunk}} = state) do
    case Sqlite.execute(state.conn, "PRAGMA cache_size = -#{State.cell_opt(state, :cache_kib)}",
           write: true
         ) do
      :ok -> arm_cache(state)
      {:error, _reason} -> state
    end
  end

  def restore_cache(state), do: state

  @doc "Handles the `:idle` timer for a serving cell."
  @spec on_idle(State.t()) :: {:ok, State.t()} | {:hibernate, State.t()}
  def on_idle(state) do
    idle = State.cell_opt(state, :idle_timeout_ms)
    elapsed = System.monotonic_time(:millisecond) - state.last_active

    cond do
      elapsed < idle -> {:ok, arm_idle(state, idle - elapsed)}
      Pipeline.busy?(state) -> {:ok, arm_idle(state, idle)}
      true -> {:hibernate, state}
    end
  end

  @doc "Handles the `:idle_cache` timer for a serving cell."
  @spec on_idle_cache(State.t()) :: {:ok, State.t()} | {:stop, term, State.t()}
  def on_idle_cache(state) do
    after_ms = State.cell_opt(state, :idle_cache_after_ms)
    elapsed = System.monotonic_time(:millisecond) - state.last_active

    cond do
      elapsed < after_ms ->
        {:ok, arm_cache(state, after_ms - elapsed)}

      not Pipeline.idle?(state) or :atomics.get(state.load, Layout.slot(:admitted)) != 0 ->
        {:ok, arm_cache(state)}

      true ->
        # The published rows go first: the cleanup reads pages that the shrink
        # would drop and leaves garbage that the collection would not see. Rows
        # that remain (a bounded cleanup, a failure) postpone the shrink.
        with {:ok, state} <- Cleanup.if_due(state), do: {:ok, shrink_or_wait(state)}
    end
  end

  @doc """
  Handles the `:idle_close` timer for a serving cell. Published feed rows go
  first, as for the shrink; the cleanup may have sent a batch, so the quiet
  checks run again after it.
  """
  @spec on_idle_close(State.t()) :: {:ok, State.t()} | {:stop, term, State.t()}
  def on_idle_close(state) do
    state = %{state | idle: %{state.idle | close: nil}}
    after_ms = State.cell_opt(state, :idle_close_after_ms)
    elapsed = System.monotonic_time(:millisecond) - state.last_active

    cond do
      elapsed < after_ms -> {:ok, arm_close(state, after_ms - elapsed)}
      not quiet?(state) -> {:ok, arm_close(state)}
      true -> cleanup_then_close(state)
    end
  end

  @doc "Opens a closed database again only when `request` runs SQL."
  @spec reopen_for(term, State.t()) :: {:ok, State.t()} | {:stop, term, State.t()}
  def reopen_for(request, %State{conn: nil} = state) do
    if sql?(request), do: reopen(state), else: {:ok, state}
  end

  def reopen_for(_request, state), do: {:ok, state}

  @doc """
  Reopens a closed database before hibernation if its files changed while
  closed; a clean closed database has nothing to reopen.
  """
  @spec reopen_if_dirty(State.t()) :: {:ok, State.t()} | {:stop, term, State.t()}
  def reopen_if_dirty(%State{conn: nil} = state) do
    if closed_verdict(state) == :clean, do: {:ok, state}, else: reopen(state)
  end

  def reopen_if_dirty(state), do: {:ok, state}

  defp sql?({:query, _sql, _params, _ms}), do: true
  defp sql?({:checked_query, _sql, _params, _ms}), do: true
  defp sql?({:transaction, _fun, _ms}), do: true
  defp sql?({:execute, _sql, _params, _ms}), do: true
  defp sql?({:isolated, _request}), do: true
  defp sql?({:migrate, _wake}), do: true
  defp sql?(_request), do: false

  defp cleanup_then_close(state) do
    with {:ok, state} <- Cleanup.if_due(state) do
      if closable?(state), do: close_idle(state), else: {:ok, arm_close(state)}
    end
  end

  # Nothing in flight, parked or waiting for the feed, so no message or call
  # that is already queued needs the connection: the feed sender, whose
  # exit would read it, has nothing left to publish (`Publisher.delivered?/1`).
  # A cleanup that is due is the close's own first step, so `quiet?/1` leaves
  # it out and `closable?/1` does not.
  defp quiet?(%State{conn: conn} = state) do
    conn != nil and Pipeline.idle?(state) and
      :atomics.get(state.load, Layout.slot(:admitted)) == 0 and
      state.parked == [] and state.hydrator == nil and not state.feed.unsent and
      Publisher.delivered?(state) and State.lease_valid?(state)
  end

  defp closable?(state), do: quiet?(state) and not Publisher.cleanup_due?(state)

  # Idle close (`idle_close_after_ms`): checkpoint, close the connection and
  # keep the hold on the file. The cell stays the owner: lease, renewals,
  # timers and facts go on, and the next request that needs SQLite opens the
  # database again (`reopen/1`). A checkpoint that cannot finish leaves the
  # connection open.
  defp close_idle(state) do
    started = System.monotonic_time()
    bytes = Checkpoint.wal_size(state)
    # The reader never outlives the connection it reads next to.
    state = Publisher.close_reader(state)
    floor = Facts.closed_floor(state)

    case Replicator.checkpoint(state.repl, state.conn) do
      {:ok, repl} -> close_kept(%{state | repl: repl}, started, bytes, floor)
      {:error, reason} -> not_closed(state, started, bytes, close_failure(reason))
    end
  end

  defp close_kept(state, started, bytes, floor) do
    case Sqlite.close_keep(state.conn) do
      {:ok, kept} ->
        state = %{
          state
          | conn: nil,
            kept: kept,
            reopen_floor: floor,
            idle: %{state.idle | cache: nil}
        }

        Checkpoint.wal_size(state)
        idle_closed(state, started, bytes, :ok)
        # The page cache and the statements are gone: so is their garbage.
        if State.cell_opt(state, :idle_gc), do: :erlang.garbage_collect()
        {:ok, state}

      # The file is not the one the connection held: it is closed already.
      {:error, :changed} ->
        idle_closed(state, started, bytes, :changed)
        {:stop, :orphan_frames, %{state | conn: nil}}

      {:error, reason} ->
        not_closed(state, started, bytes, close_failure(reason))
    end
  end

  defp not_closed(state, started, bytes, result) do
    idle_closed(state, started, bytes, result)
    Checkpoint.wal_size(state)
    {:ok, arm_close(state)}
  end

  defp close_failure(:unreplicated_frames), do: :unreplicated
  defp close_failure(:checkpoint_busy), do: :checkpoint_error
  defp close_failure({:checkpoint, _}), do: :checkpoint_error
  defp close_failure({:wal, _}), do: :checkpoint_error
  defp close_failure(_reason), do: :close_error

  defp idle_closed(state, started, bytes, result) do
    Telemetry.span_stop([:cell, :idle_close], started, %{bytes: bytes}, %{
      cell: state.id,
      result: result
    })
  end

  # Opens the database again after an idle close. What a foreign writer did
  # while it was closed is judged before the new connection takes the WAL as
  # its baseline (`closed_verdict/1`). A failed open or a lost file stops the
  # cell like a failed wake.
  defp reopen(%State{conn: nil} = state) do
    started = System.monotonic_time()
    verdict = closed_verdict(state)

    outcome =
      case verdict do
        :lost -> {:stop, :orphan_frames, state}
        _ -> open_again(state, verdict)
      end

    Telemetry.span_stop([:cell, :reopen], started, %{}, %{
      cell: state.id,
      wal_dirty?: verdict == :frames,
      result: if(match?({:ok, _}, outcome), do: :ok, else: :error)
    })

    with {:ok, state} <- outcome do
      Facts.publish(state, true)
      {:ok, state}
    end
  end

  defp open_again(state, verdict) do
    with :ok <- reopen_fault(state),
         {:ok, conn} <- reopened(state) do
      state = %{state | conn: conn, kept: nil, reopen_floor: 0}
      state = state |> arm_cache() |> arm_close()
      if verdict == :frames, do: closed_frames(state), else: {:ok, state}
    else
      {:error, reason} -> {:stop, {:reopen, reason}, state}
    end
  end

  defp reopen_fault(state), do: Fault.check(:cell_before_reopen, %{cell: state.id})

  defp reopened(state) do
    case Wake.open(state) do
      {:ok, conn} -> {:ok, conn}
      {:error, {:open, reason}, _state} -> {:error, reason}
    end
  end

  # What the files of the closed cell say: `:clean` (as the close left them),
  # `:frames` (committed frames in the WAL that no batch carried) or `:lost`
  # (the database file is not the one that was closed, or a rollback journal
  # exists), which no batch can repair.
  defp closed_verdict(%State{path: path, kept: kept} = state) do
    if journal?(path) or not same_file?(kept, path), do: :lost, else: wal_verdict(state)
  end

  defp journal?(path), do: File.exists?(path <> "-journal")

  defp same_file?(kept, path), do: Sqlite.kept_state(kept, path) == :same

  defp wal_verdict(state) do
    case Checkpoint.wal_size(state) do
      0 -> :clean
      _ -> if Replicator.unreplicated?(state.repl), do: :frames, else: :clean
    end
  end

  # Frames were committed in the WAL while the cell was closed: the new
  # connection has taken them as its baseline, so they are judged as any
  # other frames no write carries (`sql: [orphan_frames:]`).
  defp closed_frames(state) do
    Pipeline.log_orphans(state)

    case state.config.sql.orphan_frames do
      :stop -> {:stop, :orphan_frames, state}
      :replicate -> Pipeline.replicate_orphans(state)
    end
  end

  defp shrink_or_wait(state) do
    if Publisher.cleanup_due?(state), do: arm_cache(state), else: shrink(state)
  end

  # A pragma that fails leaves the cache as it was: not shrunk, tried again.
  defp shrink(state) do
    with :ok <- Fault.check(:cell_before_shrink_pragma, %{cell: state.id}),
         :ok <-
           Sqlite.execute(
             state.conn,
             "PRAGMA cache_size = -#{State.cell_opt(state, :idle_cache_kib)}",
             write: true
           ) do
      collect_idle_garbage(state)
      %{state | idle: %{state.idle | cache: :shrunk}}
    else
      {:error, _reason} -> arm_cache(state)
    end
  end

  # The garbage of the last calls would stay for as long as the cell is idle.
  defp collect_idle_garbage(state) do
    if State.cell_opt(state, :idle_gc), do: :erlang.garbage_collect()
    :ok
  end
end
