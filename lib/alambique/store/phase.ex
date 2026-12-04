defmodule Alambique.Store.Phase do
  @moduledoc false
  # Where the request of a store call is, so the circuit breaker can tell a
  # failure of the store from one that was born in the node (design §3).
  #
  # The breaker marks the process that makes a store call with the operation
  # and a phase. Finch emits, in that same process, events as the request moves
  # through the pool and socket: `:queued` (waiting for a connection: the
  # request has not left), `:checked_out` (a pool slot is held, before any
  # connect or send), `:connecting` (opening a TCP/TLS connection), `:sent`
  # (sending the request or waiting for the store's answer) and `:received` (the
  # store answered without an error or 5xx, so only local post-processing
  # remains). A store that does not use Finch leaves `:unknown`, which the
  # breaker counts like a request that left.

  @key :alambique_store_call
  @events [
    [:finch, :queue, :start],
    [:finch, :queue, :stop],
    [:finch, :connect, :start],
    [:finch, :send, :start],
    [:finch, :recv, :stop]
  ]

  @type phase :: :unknown | :queued | :checked_out | :connecting | :sent | :received

  @doc "Starts following the Finch requests of the processes that call a store (idempotent)."
  @spec attach() :: :ok
  def attach do
    _ = :telemetry.attach_many(__MODULE__, @events, &__MODULE__.handle/4, nil)
    :ok
  end

  @doc "Marks this process as in a call of `operation`."
  @spec begin(atom) :: :ok
  def begin(operation) do
    Process.put(@key, {operation, :unknown})
    :ok
  end

  @doc "The `{operation, phase}` of this process, or `nil` outside a call."
  @spec current() :: {atom, phase} | nil
  def current, do: Process.get(@key)

  @doc "Leaves the call."
  @spec finish() :: :ok
  def finish do
    Process.delete(@key)
    :ok
  end

  @doc "The `{operation, phase}` of the process `pid`, or `nil` outside a call or when it is gone."
  @spec of(pid) :: {atom, phase} | nil
  def of(pid) do
    with {:dictionary, dictionary} <- Process.info(pid, :dictionary),
         {@key, state} <- List.keyfind(dictionary, @key, 0) do
      state
    else
      _ -> nil
    end
  end

  @doc false
  @spec handle(:telemetry.event_name(), term, term, term) :: :ok
  def handle([:finch, :queue, :start], _, _, _), do: move(:queued)
  def handle([:finch, :queue, :stop], _, _, _), do: move(:checked_out)
  def handle([:finch, :connect, :start], _, _, _), do: move(:connecting)
  def handle([:finch, :send, :start], _, _, _), do: move(:sent)
  def handle([:finch, :recv, :stop], _, meta, _), do: handle_recv_stop(meta)

  defp handle_recv_stop(%{error: error}) when not is_nil(error), do: :ok
  defp handle_recv_stop(%{status: status}) when is_integer(status) and status >= 500, do: :ok
  defp handle_recv_stop(_meta), do: move(:received)

  defp move(phase) do
    case Process.get(@key) do
      {operation, _} -> Process.put(@key, {operation, phase})
      nil -> :ok
    end

    :ok
  end
end
