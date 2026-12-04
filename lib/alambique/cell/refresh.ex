defmodule Alambique.Cell.Refresh do
  @moduledoc false
  # Live refresh of per-cell options (`Alambique.refresh_options/3`): resolves
  # options in a worker process while the cell keeps serving, applies pragma
  # changes under the busy marker and rearms affected timers.

  alias Alambique.Cell.{Cleanup, Facts, Idle, Options, State}
  alias Alambique.{Config, Fault, Inflight, Sqlite, Telemetry}

  @doc """
  Starts or queues an options refresh for a serving cell. With no `:cell_options`
  callback configured, resolves synchronously and updates published facts.
  """
  @spec start(State.t(), GenServer.from()) :: {:reply, term, State.t()} | {:noreply, State.t()}
  def start(%State{refresh: nil, config: %{cell_options: nil}} = state, from) do
    # No callback: the options are the node's and resolving takes no time.
    refresh = %{started: System.monotonic_time(), waiting: [from]}

    {reply, state} =
      apply_refresh(state, refresh, Options.resolve(state.config, state.id, :refresh))

    Facts.publish(state, true)
    {:reply, reply, state}
  end

  def start(%State{refresh: nil} = state, from),
    do: {:noreply, start_refresh(state, [from], [])}

  def start(%State{refresh: refresh} = state, from),
    do: {:noreply, %{state | refresh: %{refresh | queued: [from | refresh.queued]}}}

  @doc "Applies the result from the options resolver worker and starts any queued refresh."
  @spec resolved(State.t(), {:ok, map, Options.info()} | {:error, String.t(), Options.info()}) ::
          {:noreply, State.t()}
  def resolved(%State{refresh: refresh} = state, result) do
    Process.demonitor(refresh.mon, [:flush])
    {reply, state} = apply_refresh(%{state | refresh: nil}, refresh, result)
    for from <- refresh.waiting, do: GenServer.reply(from, reply)

    state =
      if refresh.queued == [],
        do: state,
        else: start_refresh(state, Enum.reverse(refresh.queued), [])

    {:noreply, state}
  end

  @doc "Handles an exit of the options resolver worker process."
  @spec worker_down(State.t(), term) :: {:noreply, State.t()}
  def worker_down(state, reason) do
    failed = Options.failed("failed: " <> Exception.format_exit(reason))
    resolved(state, failed)
  end

  defp start_refresh(state, waiting, queued) do
    cell = self()
    gen = make_ref()
    {config, id} = {state.config, state.id}

    {pid, mon} =
      spawn_monitor(fn ->
        send(cell, {:options_resolved, gen, Options.resolve(config, id, :refresh)})
      end)

    refresh = %{
      gen: gen,
      pid: pid,
      mon: mon,
      started: System.monotonic_time(),
      waiting: waiting,
      queued: queued
    }

    %{state | refresh: refresh}
  end

  # The pragma goes first: when it fails nothing else changes, so the cell
  # never holds a part of the new options.
  defp apply_refresh(state, refresh, {:ok, override, info}) do
    case apply_options(state, override) do
      {:ok, state, changed, rearmed} ->
        refresh_done(
          state,
          refresh,
          :ok,
          %{options_time: info.time, timers_rearmed: rearmed},
          %{
            options: info.source,
            changed: changed,
            clamped: info.clamped,
            repaired: info.repaired
          }
        )

        {{:ok, info.source, changed: changed}, state}

      {:error, message} ->
        refresh_done(state, refresh, :error, %{options_time: info.time, timers_rearmed: 0}, %{
          options: :kept,
          reason: message
        })

        {{:error, {:cell_options, message}}, state}
    end
  end

  defp apply_refresh(state, refresh, {:error, message, info}) do
    refresh_done(state, refresh, :error, %{options_time: info.time, timers_rearmed: 0}, %{
      options: :kept,
      reason: message
    })

    {{:error, {:cell_options, message}}, state}
  end

  defp refresh_done(state, refresh, result, measurements, meta) do
    Telemetry.span_stop(
      [:cell, :options, :refresh],
      refresh.started,
      measurements,
      Map.merge(meta, %{cell: state.id, result: result, callers: length(refresh.waiting)})
    )
  end

  defp apply_options(state, override) do
    next = %{state | cell_opts: override}

    changed =
      for key <- Config.cell_option_keys(),
          State.cell_opt(state, key) != State.cell_opt(next, key),
          do: key

    with :ok <- locking_unchanged(state, next),
         :ok <- refresh_cache(state, next, changed) do
      {next, rearmed} = rearm(state, next, changed)

      if :track_bytes in changed and not Facts.track_bytes?(next),
        do: Facts.clear_memory(next.load)

      {:ok, next, changed, rearmed}
    end
  end

  # The lock is taken when the connection opens, and the cell chose it for
  # what the connection does (the idle close and the feed depend on it), so a
  # refresh cannot change it: the whole refresh is refused and the cell keeps
  # its options. The new value applies at the next wake.
  defp locking_unchanged(state, next) do
    if State.cell_opt(state, :locking_mode) == State.cell_opt(next, :locking_mode),
      do: :ok,
      else: {:error, "locking_mode cannot change while the cell is awake"}
  end

  # The cache limit the new options ask for, if the connection holds another.
  # A cell that is shrunk keeps the idle limit, and gets its full one back at
  # the next call (`Idle.restore_cache/1`) unless the shrink is now off. A
  # closed connection takes the options when it opens again; a refresh never
  # opens it.
  defp refresh_cache(%State{conn: nil}, _next, _changed), do: :ok

  defp refresh_cache(%State{idle: %{cache: :shrunk}} = state, next, changed) do
    if State.cell_opt(next, :idle_cache_after_ms) == nil do
      set_cache(state, State.cell_opt(next, :cache_kib))
    else
      case kib_changed?(changed) do
        true -> set_cache(state, State.cell_opt(next, :idle_cache_kib))
        false -> :ok
      end
    end
  end

  defp refresh_cache(state, next, changed) do
    if :cache_kib in changed, do: set_cache(state, State.cell_opt(next, :cache_kib)), else: :ok
  end

  defp kib_changed?(changed), do: :idle_cache_kib in changed

  # Only the pragma runs native code, so only it holds the marker.
  defp set_cache(state, kib) do
    Inflight.busy(state.inflight, fn ->
      with :ok <- Fault.check(:cell_before_refresh_pragma, %{cell: state.id}),
           :ok <- Sqlite.execute(state.conn, "PRAGMA cache_size = -#{kib}", write: true) do
        :ok
      else
        {:error, reason} -> {:error, "cache_size failed: " <> inspect(reason)}
      end
    end)
  end

  # Timers that the changed options moved: each is cancelled and armed again
  # for what is left of the new time since the last call. A message of a
  # cancelled timer that was queued carries a ref nobody holds any more.
  defp rearm(state, next, changed) do
    elapsed = System.monotonic_time(:millisecond) - state.last_active
    left = fn key -> max(State.cell_opt(next, key) - elapsed, 0) end

    {next, 0}
    |> rearm_idle(state, changed, left)
    |> rearm_idle_cache(state, changed, left)
    |> rearm_idle_close(state, changed, left)
    |> rearm_cleanup(state, changed, left)
  end

  defp rearm_idle({next, rearmed}, state, changed, left) do
    if :idle_timeout_ms in changed do
      Idle.cancel_timer(state.idle.timer)
      {Idle.arm_idle(next, left.(:idle_timeout_ms)), rearmed + 1}
    else
      {next, rearmed}
    end
  end

  defp rearm_idle_cache({next, rearmed}, state, changed, left) do
    cond do
      :idle_cache_after_ms not in changed or state.conn == nil ->
        {next, rearmed}

      state.idle.cache == :shrunk ->
        # Stays shrunk; the shrink off means the pragma above gave the cache back.
        if State.cell_opt(next, :idle_cache_after_ms) == nil,
          do: {%{next | idle: %{next.idle | cache: nil}}, rearmed},
          else: {next, rearmed}

      true ->
        Idle.cancel_timer(state.idle.cache)

        arm_or_off(
          %{next | idle: %{next.idle | cache: nil}},
          rearmed,
          :idle_cache_after_ms,
          left,
          &Idle.arm_cache/2
        )
    end
  end

  defp rearm_idle_close({next, rearmed}, state, changed, left) do
    if :idle_close_after_ms in changed and state.conn != nil do
      Idle.cancel_timer(state.idle.close)

      arm_or_off(
        %{next | idle: %{next.idle | close: nil}},
        rearmed,
        :idle_close_after_ms,
        left,
        &Idle.arm_close/2
      )
    else
      {next, rearmed}
    end
  end

  # The timer is armed again for what is left of the option, or stays off when
  # the option is off.
  defp arm_or_off(next, rearmed, key, left, arm) do
    case State.cell_opt(next, key) do
      nil -> {next, rearmed + 1}
      _ -> {arm.(next, left.(key)), rearmed + 1}
    end
  end

  # The wait before a feed cleanup. A timer that waits out a failure keeps
  # its backoff, and `:after_publish` waits for nothing.
  defp rearm_cleanup({next, rearmed}, state, changed, left) do
    if :cleanup_after_ms in changed and is_reference(state.feed.cleanup) and
         state.feed.cleanup_failures == 0 and state.config.feed.cleanup != :after_publish do
      Idle.cancel_timer(state.feed.cleanup)

      {Cleanup.arm(%{next | feed: %{next.feed | cleanup: nil}}, left.(:cleanup_after_ms)),
       rearmed + 1}
    else
      {next, rearmed}
    end
  end
end
