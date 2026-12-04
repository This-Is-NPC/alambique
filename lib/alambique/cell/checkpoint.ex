defmodule Alambique.Cell.Checkpoint do
  @moduledoc false
  # WAL size publication and checkpointing for an awake cell (design §6).

  require Alambique.Cell.Layout

  alias Alambique.Cell.{Hydration, Layout, Pipeline, State}
  alias Alambique.{Fault, Telemetry}
  alias Alambique.Replication.Replicator

  @doc """
  Checkpoint while awake (design §6): once the WAL passes the limit, encode
  what is pending, wait for the queue to empty and move the WAL into the file,
  so a cell that never sleeps does not grow its WAL without bound. A file that
  is still being filled waits for the end of the hydration.
  """
  @spec if_due(State.t()) :: {:ok, State.t()} | {:stop, term, State.t()}
  def if_due(%State{conn: conn} = state) when conn != nil do
    limit = state.config.wal.checkpoint_bytes
    size = wal_size(state)

    with true <- size >= limit,
         false <- Hydration.hydrating?(state),
         {:ok, state} <- Pipeline.drain(state) do
      {_result, state} = run(state, size)
      {:ok, state}
    else
      {:stop, _, _} = stop -> stop
      _ -> {:ok, state}
    end
  end

  def if_due(state), do: {:ok, state}

  @doc "Runs an explicitly requested checkpoint (`Alambique.checkpoint/3`)."
  @spec requested(State.t()) :: {:reply, :ok | {:error, :busy}, State.t()}
  def requested(state) do
    if Hydration.hydrating?(state) do
      {:reply, {:error, :busy}, state}
    else
      case run(state, wal_size(state)) do
        {:ok, state} -> {:reply, :ok, state}
        {:error, state} -> {:reply, {:error, :busy}, state}
      end
    end
  end

  @doc """
  Publishes the size of the WAL for `Alambique.cells/2`; the stat is the one
  the checkpoint check needs anyway.
  """
  @spec wal_size(State.t()) :: non_neg_integer
  def wal_size(state) do
    size =
      case File.stat(state.path <> "-wal") do
        {:ok, %{size: size}} -> size
        _ -> 0
      end

    :atomics.put(state.load, Layout.slot(:wal_bytes), size)
    size
  end

  # Busy or unreplicated frames leave the WAL for the next acknowledgement.
  defp run(state, bytes) do
    started = System.monotonic_time()
    result = Replicator.checkpoint(state.repl, state.conn)

    Telemetry.span_stop(
      [:cell, :checkpoint],
      started,
      %{bytes: bytes},
      %{cell: state.id, result: if(match?({:ok, _}, result), do: :ok, else: :error)}
    )

    case result do
      {:ok, repl} ->
        Fault.point(:cell_after_checkpoint, %{cell: state.id, txid: repl.txid})
        wal_size(state)
        {:ok, %{state | repl: repl}}

      {:error, _} ->
        wal_size(state)
        {:error, state}
    end
  end
end
