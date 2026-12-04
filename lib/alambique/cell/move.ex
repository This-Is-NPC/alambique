defmodule Alambique.Cell.Move do
  @moduledoc false
  # Two-phase cell handoff (pre-compaction and target local-cache pre-warm
  # while the current owner keeps serving, followed by hibernate, delta
  # catch-up and wake on the target).

  alias Alambique.Cell.LocalCache
  alias Alambique.Compaction.{Compactor, Slots}
  alias Alambique.{Config, Membership, Placement, Router}
  alias Alambique.Replication.Retry

  @doc """
  Moves `cell` to `target`. Options:

    * `:timeout` - overall timeout in ms or `:infinity` (default `config.call_timeout_ms`)
    * `:only_if_idle` - refuse with `{:error, :busy}` when calls are waiting (default `false`)
    * `:release_deadline_ms` - override release compaction deadline in ms (`0` disables compaction)
    * `:pre_warm` - pre-populate `target`'s local cache before hibernating (default `true`)
    * `:pre_compact` - compact a long level-0 tail before hibernating (default `true`)
    * `:pre_warm_timeout_ms` - time budget for pre-warming, bounded by `:timeout`
  """
  @spec run(atom, String.t(), node, keyword) :: {:ok, node} | {:error, term}
  def run(name, cell, target, opts \\ []) do
    config = Config.fetch!(name)
    timeout = opts[:timeout] || config.call_timeout_ms

    move = %{
      config: config,
      name: name,
      cell: cell,
      target: target,
      deadline: deadline_for(timeout),
      only_if_idle?: opts[:only_if_idle] == true,
      release_ms: opts[:release_deadline_ms],
      pre_warm?: Keyword.get(opts, :pre_warm, true),
      pre_compact?: Keyword.get(opts, :pre_compact, true),
      pre_warm_timeout_ms: opts[:pre_warm_timeout_ms]
    }

    execute(move)
  end

  @doc false
  # Best-effort preparatory tail compaction on the owning node while the cell
  # keeps serving traffic. Never raises or stops the owner.
  @spec pre_compact_local(atom, String.t(), pos_integer) :: :ok
  def pre_compact_local(name, cell, budget) do
    with {:ok, config} <- Config.fetch(name),
         %{compaction: c} when c != nil <- config,
         :ok <- Placement.validate_id(config, cell),
         {:ok, location} <- Placement.locate(config, cell, fresh: true) do
      run_pre_compact(config, location, cell, budget)
    else
      _ -> :ok
    end
  rescue
    _ -> :ok
  catch
    _, _ -> :ok
  end

  @doc false
  # Target-side Phase 1b pre-warm: populates the target's local cache without
  # taking a lease or starting a cell process.
  @spec prewarm_local(atom, String.t(), pos_integer) ::
          {:ok, LocalCache.prewarm_result()} | {:error, term}
  def prewarm_local(name, cell, timeout_ms) do
    case Config.fetch(name) do
      {:ok, config} -> prewarm_config(config, cell, timeout_ms)
      :error -> {:error, :draining}
    end
  end

  @doc false
  # Target-side best-effort delta catch-up before or during cutover.
  @spec catch_up_local(atom, String.t(), pos_integer) :: :ok
  def catch_up_local(name, cell, timeout_ms) do
    best_effort_catch_up(name, cell, timeout_ms)
  end

  @doc false
  # Target-side Phase 2 cutover: catches up any delta segments committed during
  # Phase 1, then wakes the cell locally with 0 forwarding hops.
  @spec cutover_local(atom, String.t(), timeout, boolean) :: {node | nil, term}
  def cutover_local(name, cell, wake_timeout, pre_warm?) do
    if pre_warm?, do: best_effort_catch_up(name, cell, wake_timeout)
    Router.remote(name, cell, :touch, wake_timeout, 0)
  end

  # Orchestration

  defp execute(%{config: config, name: name, cell: cell, target: target} = move) do
    with :ok <- Placement.validate_id(config, cell),
         true <- target in Membership.fresh_nodes(config) or {:error, :unknown_node} do
      case Router.owner(name, cell) do
        {:ok, ^target} -> {:ok, target}
        {:ok, owner_node} -> handoff(move, owner_node)
        _other -> handoff(move, nil)
      end
    end
  end

  defp handoff(move, owner_node) do
    :ok = maybe_pre_compact(move, owner_node)

    with :ok <- maybe_pre_warm(move) do
      cutover(move, max(move.config.routing.attempts, 3))
    end
  end

  # Phase 1a: best-effort preparatory compaction

  defp maybe_pre_compact(%{pre_compact?: false}, _owner_node), do: :ok
  defp maybe_pre_compact(%{release_ms: 0}, _owner_node), do: :ok
  defp maybe_pre_compact(%{config: %{compaction: nil}}, _owner_node), do: :ok

  defp maybe_pre_compact(%{config: %{compaction: c}} = move, owner_node) do
    if :request in c.release_on do
      dispatch_pre_compact(move, owner_node, pre_compact_budget(move))
    else
      :ok
    end
  end

  defp dispatch_pre_compact(_move, _owner_node, budget) when budget <= 0, do: :ok

  defp dispatch_pre_compact(move, owner_node, budget) do
    compact_node = owner_node || node()

    if compact_node == node() do
      pre_compact_local(move.name, move.cell, budget)
    else
      erpc_pre_compact(compact_node, move.name, move.cell, budget, move.config.routing.slack_ms)
    end
  end

  defp erpc_pre_compact(target, name, cell, budget, slack_ms) do
    :erpc.call(target, __MODULE__, :pre_compact_local, [name, cell, budget], budget + slack_ms)
  catch
    _, _ -> :ok
  end

  defp pre_compact_budget(%{config: %{compaction: c}} = move) do
    requested = move.release_ms || c.release_deadline_ms
    cap = budget_cap(move.deadline, c.release_reserve_ms)
    requested |> min(cap) |> max(0)
  end

  defp budget_cap(:infinity, _reserve), do: :infinity
  defp budget_cap(deadline, reserve), do: deadline - now_ms() - reserve

  defp run_pre_compact(config, location, cell, budget) do
    deadline = Retry.deadline_in(budget)

    case Slots.acquire(config, config.compaction.release_concurrency, deadline) do
      :busy ->
        :ok

      {:ok, place} ->
        try do
          compact_in_slot(config, location, cell, deadline)
        after
          Slots.release(config, place)
        end
    end
  end

  defp compact_in_slot(config, location, cell, deadline) do
    case deadline - now_ms() do
      left when left > 0 ->
        _ = Compactor.compact(config, Config.repl_ctx(config, location), cell, left)
        :ok

      _ ->
        :ok
    end
  end

  # Phase 1b: target local-cache pre-warm

  defp maybe_pre_warm(%{pre_warm?: false}), do: :ok

  defp maybe_pre_warm(move) do
    case pre_warm_budget(move) do
      budget when budget <= 0 -> {:error, :timeout}
      budget -> dispatch_pre_warm(move, budget)
    end
  end

  defp pre_warm_budget(%{deadline: :infinity, pre_warm_timeout_ms: ms, config: config}) do
    ms || config.call_timeout_ms
  end

  defp pre_warm_budget(%{deadline: deadline, pre_warm_timeout_ms: ms}) do
    left = deadline - now_ms()

    cond do
      left <= 0 -> 0
      is_integer(ms) -> min(ms, left)
      true -> left
    end
  end

  defp dispatch_pre_warm(%{target: target, name: name, cell: cell, config: config} = move, budget) do
    result =
      if target == node() do
        prewarm_local(name, cell, budget)
      else
        erpc_prewarm(target, name, cell, budget, config.routing.slack_ms)
      end

    case result do
      {:ok, %{mode: :restore}} ->
        maybe_pre_hibernate_catch_up(move)
        :ok

      {:ok, _info} ->
        :ok

      {:error, _} = error ->
        error
    end
  end

  defp maybe_pre_hibernate_catch_up(
         %{target: target, name: name, cell: cell, config: config} = move
       ) do
    case pre_warm_budget(move) do
      budget when budget > 0 ->
        if target == node() do
          best_effort_catch_up(name, cell, budget)
        else
          erpc_catch_up(target, name, cell, budget, config.routing.slack_ms)
        end

      _ ->
        :ok
    end
  end

  defp erpc_catch_up(target, name, cell, budget, slack_ms) do
    :erpc.call(target, __MODULE__, :catch_up_local, [name, cell, budget], budget + slack_ms)
  catch
    _, _ -> :ok
  end

  defp erpc_prewarm(target, name, cell, budget, slack_ms) do
    :erpc.call(target, __MODULE__, :prewarm_local, [name, cell, budget], budget + slack_ms)
  catch
    :error, {:erpc, :timeout} -> {:error, :timeout}
    :error, {:erpc, reason} -> {:error, {:forward_failed, reason}}
  end

  defp prewarm_config(config, cell, timeout_ms) do
    with :ok <- Placement.validate_id(config, cell),
         true <- not Membership.draining?(config) or {:error, :draining},
         {:ok, location} <- Placement.locate(config, cell, fresh: true) do
      LocalCache.prewarm(config, Config.repl_ctx(config, location), cell, timeout_ms: timeout_ms)
    end
  end

  # Phase 2: hibernate on current owner, delta catch-up and wake on target

  defp cutover(%{name: name, cell: cell} = move, attempts) do
    with {:ok, hib_timeout} <- step_timeout(move.deadline),
         :ok <-
           Router.call(name, cell, hibernation(move.only_if_idle?, move.release_ms), hib_timeout),
         {:ok, wake_timeout} <- step_timeout(move.deadline) do
      finish_cutover(wake_on_target(move, wake_timeout), move, attempts)
    end
  end

  defp finish_cutover({:ok, target} = ok, %{target: target}, _attempts), do: ok

  defp finish_cutover({:error, {:owned, target}}, %{target: target} = move, _attempts) do
    Membership.put_hint(move.config, move.cell, target)
    {:ok, target}
  end

  defp finish_cutover({:error, {:owned, _other}}, %{only_if_idle?: false} = move, attempts)
       when attempts > 1 do
    cutover(move, attempts - 1)
  end

  defp finish_cutover(other, _move, _attempts), do: other

  defp wake_on_target(
         %{target: target, name: name, cell: cell, config: config} = move,
         wake_timeout
       ) do
    reply =
      if target == node() do
        cutover_local(name, cell, wake_timeout, move.pre_warm?)
      else
        rpc_timeout = erpc_timeout(wake_timeout, config.routing.slack_ms)

        :erpc.call(
          target,
          __MODULE__,
          :cutover_local,
          [name, cell, wake_timeout, move.pre_warm?],
          rpc_timeout
        )
      end

    case reply do
      {^target, :ok} ->
        Membership.put_hint(config, cell, target)
        {:ok, target}

      {_, {:error, _} = error} ->
        error
    end
  catch
    :error, {:erpc, reason} -> {:error, {:forward_failed, reason}}
  end

  defp best_effort_catch_up(name, cell, wake_timeout) do
    with {:ok, config} <- Config.fetch(name),
         :ok <- Placement.validate_id(config, cell),
         false <- Membership.draining?(config),
         {:ok, location} <- Placement.locate(config, cell, fresh: true) do
      budget = catch_up_budget(config, wake_timeout)
      _ = LocalCache.catch_up(config, Config.repl_ctx(config, location), cell, timeout_ms: budget)
      :ok
    else
      _ -> :ok
    end
  rescue
    _ -> :ok
  catch
    _, _ -> :ok
  end

  defp catch_up_budget(config, :infinity), do: config.op_timeout_ms

  defp catch_up_budget(config, wake_timeout) do
    wake_timeout |> div(2) |> min(config.op_timeout_ms) |> max(1)
  end

  defp hibernation(true, release_ms), do: {:hibernate_if_idle, release_ms}
  defp hibernation(false, release_ms), do: {:hibernate, release_ms}

  defp deadline_for(:infinity), do: :infinity
  defp deadline_for(timeout), do: now_ms() + timeout

  defp step_timeout(:infinity), do: {:ok, :infinity}

  defp step_timeout(deadline) do
    case deadline - now_ms() do
      left when left > 0 -> {:ok, left}
      _ -> {:error, :timeout}
    end
  end

  defp erpc_timeout(:infinity, _slack_ms), do: :infinity
  defp erpc_timeout(timeout, slack_ms), do: timeout + slack_ms

  defp now_ms, do: System.monotonic_time(:millisecond)
end
