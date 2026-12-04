defmodule Alambique.Store.Crash do
  @moduledoc false
  # What a crash of a store call says (design §3): whether it was the node's
  # own wait, and a short bounded summary for telemetry and the log.

  # Finch reraises the timeout of its pool's checkout with this message.
  @finch_checkout "Finch was unable to provide a connection"

  @doc """
  Whether a crash of `kind` with `reason` happened before the request left: the
  wait for a connection of a `NimblePool` pool gave up or the pool closed (as
  the exit of `NimblePool.checkout!/4` or as Finch reraises it), Finch had no
  pool available, or the local pool supervisor call failed.
  """
  @spec local?(atom, term) :: boolean
  def local?(kind, reason), do: local_summary(kind, reason) != nil

  @doc """
  `reason` in at most `limit` characters: a short atom for known local pool
  exits and errors (`:pool_checkout_timeout`, `:pool_checkout_noproc`,
  `:pool_checkout_closed`, `:pool_not_available`, `:pool_supervisor_timeout`,
  `:pool_supervisor_noproc`, `:pool_supervisor_closed`), else `inspect/2` of it
  cut to `limit`, a string. Finch's own error for the timeout is
  `:pool_checkout_timeout`.
  """
  @spec summary(atom, term, pos_integer) :: atom | String.t()
  def summary(kind, reason, limit) do
    case local_summary(kind, reason) do
      nil ->
        reason
        |> inspect(limit: 10, printable_limit: limit, pretty: false)
        |> String.slice(0, limit)

      tag ->
        tag
    end
  end

  defp local_summary(:exit, {cause, {NimblePool, :checkout, _}}), do: pool_exit(cause)

  defp local_summary(:exit, {cause, {GenServer, :call, [Req.FinchSupervisor | _]}}),
    do: supervisor_exit(cause)

  defp local_summary(:error, %RuntimeError{message: @finch_checkout <> _}),
    do: :pool_checkout_timeout

  defp local_summary(:error, %{__struct__: mod, reason: :pool_not_available})
       when mod in [Finch.Error, Req.HTTPError],
       do: :pool_not_available

  defp local_summary(:error, %{__struct__: Req.TransportError, reason: :pool_timeout}),
    do: :pool_checkout_timeout

  defp local_summary(_kind, _reason), do: nil

  defp pool_exit(:timeout), do: :pool_checkout_timeout
  defp pool_exit(:noproc), do: :pool_checkout_noproc
  defp pool_exit(cause) when cause in [:shutdown, :normal, :killed], do: :pool_checkout_closed
  defp pool_exit({:shutdown, _}), do: :pool_checkout_closed
  defp pool_exit(_), do: nil

  defp supervisor_exit(:timeout), do: :pool_supervisor_timeout
  defp supervisor_exit(:noproc), do: :pool_supervisor_noproc

  defp supervisor_exit(cause) when cause in [:shutdown, :normal, :killed],
    do: :pool_supervisor_closed

  defp supervisor_exit({:shutdown, _}), do: :pool_supervisor_closed
  defp supervisor_exit(_), do: nil
end
