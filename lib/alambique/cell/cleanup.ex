defmodule Alambique.Cell.Cleanup do
  @moduledoc false
  # Feed cleanup scheduling and execution for an awake cell (design §13).
  # Published rows are removed in a transaction of the cell's own and sent as a
  # batch through `Pipeline.flush/1`, so pipeline depth and batch order apply.

  require Alambique.Cell.Layout

  alias Alambique.Cell.{Hydration, Layout, Pipe, Pipeline, State}
  alias Alambique.Fault
  alias Alambique.Feed.Publisher

  @doc "Handles the `:feed_cleanup` timer for a serving cell."
  @spec on_timeout(State.t()) :: {:ok, State.t()} | {:stop, term, State.t()}
  def on_timeout(state) do
    state = %{state | feed: %{state.feed | cleanup: nil}}

    cond do
      not Publisher.cleanup_due?(state) ->
        {:ok, state}

      (wait = quiet_left(state)) > 0 ->
        {:ok, arm(state, wait)}

      not ready?(state) ->
        {:ok, arm(state, State.cell_opt(state, :cleanup_after_ms))}

      true ->
        run(state)
    end
  end

  @doc "Runs a feed cleanup now when rows are due and the cell is ready."
  @spec if_due(State.t()) :: {:ok, State.t()} | {:stop, term, State.t()}
  def if_due(state) do
    if Publisher.cleanup_due?(state) and ready?(state),
      do: run(state),
      else: {:ok, state}
  end

  @doc """
  Arms the `:feed_cleanup` timer when published rows are waiting to be removed.
  The timer carries its ref, so a message already queued when the timer was
  replaced is ignored.
  """
  @spec arm(State.t()) :: State.t()
  def arm(%State{feed: %{cleanup: nil}} = state) do
    delay =
      if state.config.feed.cleanup == :after_publish,
        do: 0,
        else: State.cell_opt(state, :cleanup_after_ms)

    arm(state, delay)
  end

  def arm(state), do: state

  @doc "Arms the `:feed_cleanup` timer for `ms` milliseconds when rows are due."
  @spec arm(State.t(), non_neg_integer) :: State.t()
  def arm(%State{feed: %{cleanup: nil}} = state, ms) do
    if Publisher.cleanup_due?(state),
      do: %{state | feed: %{state.feed | cleanup: :erlang.start_timer(ms, self(), :feed_cleanup)}},
      else: state
  end

  def arm(state, _ms), do: state

  # Frames no write carries are accounted for first: the cleanup batch must
  # not carry them, and its deletion would take their feed rows away unsent.
  defp run(state) do
    with {:ok, state} <- Pipeline.backstop(state, false), do: clean(state)
  end

  defp clean(state) do
    case Publisher.cleanup(state) do
      {:ok, state} ->
        Fault.point(:feed_after_cleanup, %{cell: state.id, txid: state.repl.txid})

        # Rows left by a bounded cleanup follow at once.
        case Pipeline.flush(%{state | feed: %{state.feed | unsent: true, cleanup_failures: 0}}) do
          {:ok, state} -> {:ok, arm(state, 0)}
          {:stop, _reason, _state} = stop -> stop
        end

      {:stop, reason, state} ->
        {:stop, reason, state}

      {:error, state} ->
        %{retry_backoff_max_ms: max} = state.config.upload
        base = State.cell_opt(state, :cleanup_after_ms)
        failures = state.feed.cleanup_failures
        delay = min(base * Integer.pow(2, min(failures, 20)), max(max, base))
        {:ok, arm(%{state | feed: %{state.feed | cleanup_failures: failures + 1}}, delay)}
    end
  end

  # What a cleanup needs besides the rows, in a serving cell (every caller
  # matched `mode: :serving`): a valid lease, a complete file and a pipeline
  # that takes a batch. The idle modes also want no call waiting or uploading.
  defp ready?(state) do
    State.lease_valid?(state) and not Hydration.hydrating?(state) and
      if state.config.feed.cleanup == :after_publish,
        do: not Pipe.full?(state.pipe),
        else: Pipeline.idle?(state) and :atomics.get(state.load, Layout.slot(:admitted)) == 0
  end

  # Quiet time the idle modes still wait for; `:after_publish` waits for none.
  defp quiet_left(%State{config: %{feed: %{cleanup: :after_publish}}}), do: 0

  defp quiet_left(state) do
    elapsed = System.monotonic_time(:millisecond) - state.last_active
    max(State.cell_opt(state, :cleanup_after_ms) - elapsed, 0)
  end
end
