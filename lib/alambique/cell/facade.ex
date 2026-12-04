defmodule Alambique.Cell.Facade do
  @moduledoc false
  # Request validation, routing helpers and control operations behind the
  # `Alambique` public facade.

  alias Alambique.{
    Admission,
    Cell,
    Config,
    Freeze,
    Lease,
    Live,
    Membership,
    Placement,
    Quarantine,
    Replica,
    Router,
    Schema,
    Tx
  }

  alias Alambique.Cell.{Facts, Local}
  alias Alambique.Replica.Read
  alias Alambique.Replication.Retry

  @type instance :: atom
  @type cell :: String.t()
  @type result :: %{columns: [String.t()], rows: [[term]]}
  @type lease :: %{
          owner: node | nil,
          owner_id: String.t() | nil,
          epoch: non_neg_integer,
          expires_at_ms: integer | nil,
          released: boolean,
          moved_to: String.t() | nil,
          moved_from: String.t() | nil
        }

  @spec query(instance, cell, String.t(), list, keyword) :: {:ok, result} | {:error, term}
  def query(instance, cell, sql, params, opts) do
    case {consistency(opts), statement_timeout(opts)} do
      {_, :error} ->
        {:error, :bad_option}

      {:strong, limit} ->
        request =
          if opts[:verify_lease] == true,
            do: {:checked_query, sql, params, limit},
            else: {:query, sql, params, limit}

        Router.call(instance, cell, request, opts[:timeout])

      {{:bounded, ms}, _} ->
        Read.query(Config.fetch!(instance), cell, sql, params, ms, opts[:timeout])

      {:error, _} ->
        {:error, :bad_option}
    end
  end

  @spec execute(instance, cell, String.t(), list, keyword) :: {:ok, result} | {:error, term}
  def execute(instance, cell, sql, params, opts),
    do: write(instance, cell, &{:execute, sql, params, &1}, opts)

  @spec transaction(instance, cell, (Tx.t() -> term), keyword) :: {:ok, term} | {:error, term}
  def transaction(instance, cell, fun, opts),
    do: write(instance, cell, &{:transaction, fun, &1}, opts)

  @spec check_deploy(instance | keyword, keyword) :: {:ok, Schema.report()} | {:error, term}
  def check_deploy(instance, opts) when is_atom(instance),
    do: Schema.check(Config.fetch!(instance), opts)

  def check_deploy(options, opts) when is_list(options) do
    options
    |> Keyword.put_new(:data_dir, System.tmp_dir!())
    |> Config.build()
    |> Schema.check(opts)
  end

  @spec hibernate(instance, cell, keyword) :: :ok | {:error, term}
  def hibernate(instance, cell, opts),
    do: Router.call(instance, cell, {:hibernate, release_deadline!(opts)}, opts[:timeout])

  @spec move(instance, cell, node, keyword) :: {:ok, node} | {:error, term}
  def move(instance, cell, node, opts) do
    Router.move(instance, cell, node,
      timeout: opts[:timeout],
      only_if_idle: opts[:only_if_idle] == true,
      release_deadline_ms: release_deadline!(opts),
      pre_warm: boolean_opt!(opts, :pre_warm, true),
      pre_compact: boolean_opt!(opts, :pre_compact, true),
      pre_warm_timeout_ms: pos_int_opt!(opts, :pre_warm_timeout_ms)
    )
  end

  @spec refresh_options(instance, cell | :all, keyword) ::
          {:ok, :node | :override, changed: [atom]}
          | {:ok, :asleep}
          | {:ok, map}
          | {:error, term}
  def refresh_options(instance, :all, opts) do
    [concurrency: concurrency, timeout: timeout] =
      opts |> Keyword.validate!(concurrency: 8, timeout: nil) |> Enum.sort()

    unless is_integer(concurrency) and concurrency > 0,
      do:
        raise(
          ArgumentError,
          ":concurrency must be a positive integer, got: #{inspect(concurrency)}"
        )

    config = Config.fetch!(instance)
    timeout = refresh_timeout(config, timeout)
    ids = Registry.select(config.registry, [{{:"$1", :_, :_}, [], [:"$1"]}])

    results =
      Task.async_stream(ids, &{&1, Router.refresh_local(config, &1, timeout)},
        max_concurrency: concurrency,
        ordered: false,
        timeout: timeout + config.routing.slack_ms,
        on_timeout: :kill_task,
        zip_input_on_exit: true
      )

    {:ok, Enum.reduce(results, refreshed_summary(), &count_refresh/2)}
  end

  def refresh_options(instance, cell, opts) do
    [timeout: timeout] = opts |> Keyword.validate!(timeout: nil) |> Enum.sort()
    config = Config.fetch!(instance)
    Router.call(instance, cell, :refresh_options, refresh_timeout(config, timeout))
  end

  @spec checkpoint(instance, cell, keyword) :: :ok | :asleep | {:error, term}
  def checkpoint(instance, cell, opts) do
    [deadline_ms: deadline, timeout: timeout] =
      opts |> Keyword.validate!(deadline_ms: nil, timeout: nil) |> Enum.sort()

    config = Config.fetch!(instance)
    deadline = deadline || config.wal.checkpoint_deadline_ms

    unless is_integer(deadline) and deadline > 0,
      do:
        raise(ArgumentError, ":deadline_ms must be a positive integer, got: #{inspect(deadline)}")

    timeout = timeout || max(config.call_timeout_ms, deadline + config.routing.slack_ms)
    Router.call(instance, cell, {:checkpoint, deadline}, timeout)
  end

  @spec migrate(instance, cell, keyword) :: {:ok, non_neg_integer | :asleep} | {:error, term}
  def migrate(instance, cell, opts) do
    [timeout: timeout, wake: wake] =
      opts |> Keyword.validate!(timeout: nil, wake: false) |> Enum.sort()

    unless is_boolean(wake),
      do: raise(ArgumentError, ":wake must be a boolean, got: #{inspect(wake)}")

    Router.call(instance, cell, {:migrate, wake}, timeout)
  end

  @spec freeze(instance, cell, keyword) :: :ok | {:error, term}
  def freeze(instance, cell, opts) do
    config = Config.fetch!(instance)

    with {:ok, ctx} <- repl_ctx(config, cell),
         :ok <- Freeze.freeze(ctx, cell) do
      case hibernate(instance, cell, opts) do
        :ok -> :ok
        {:error, reason} -> {:error, {:hibernate, reason}}
      end
    end
  end

  @spec unfreeze(instance, cell) :: :ok | {:error, term}
  def unfreeze(instance, cell) do
    config = Config.fetch!(instance)
    with {:ok, ctx} <- repl_ctx(config, cell), do: Freeze.unfreeze(ctx, cell)
  end

  @spec frozen?(instance, cell) :: {:ok, boolean} | {:error, term}
  def frozen?(instance, cell) do
    config = Config.fetch!(instance)
    with {:ok, ctx} <- repl_ctx(config, cell), do: Freeze.frozen?(ctx, cell)
  end

  @spec crashes(instance, cell) :: {:ok, Quarantine.counter() | nil} | {:error, term}
  def crashes(instance, cell) do
    config = Config.fetch!(instance)
    with {:ok, ctx} <- repl_ctx(config, cell), do: Quarantine.read(ctx, cell)
  end

  @spec replicas(instance, cell, boolean) :: :ok | {:error, term}
  def replicas(instance, cell, enabled) do
    config = Config.fetch!(instance)

    with {:ok, location} <- Placement.locate(config, cell, fresh: true),
         ctx = Config.repl_ctx(config, location),
         :ok <-
           if(enabled,
             do: Replica.Marker.enable(ctx, cell),
             else: Replica.Marker.disable(ctx, cell)
           ) do
      if config.replicas, do: Replica.Marker.remember(config, location, cell, enabled)
      :ok
    end
  end

  @spec replicas(instance, cell) :: {:ok, boolean} | {:error, term}
  def replicas(instance, cell) do
    config = Config.fetch!(instance)

    with {:ok, ctx} <- repl_ctx(config, cell),
         do: Replica.Marker.enabled?(ctx, cell, Retry.deadline_in(ctx.timeout_ms))
  end

  @spec owner(instance, cell, keyword) :: {:ok, node} | :none | {:error, term}
  def owner(instance, cell, opts), do: Router.owner(instance, cell, owner_source(opts))

  @spec lease(instance, cell, keyword) :: {:ok, lease} | {:error, term}
  def lease(instance, cell, opts) do
    opts = Keyword.validate!(opts, timeout: nil)
    config = Config.fetch!(instance)
    timeout = opts[:timeout] || config.call_timeout_ms

    unless is_integer(timeout) and timeout > 0,
      do: raise(ArgumentError, ":timeout must be a positive integer or nil")

    task = Task.async(fn -> read_lease(config, cell) end)

    case Task.yield(task, timeout) || Task.shutdown(task, :brutal_kill) do
      {:ok, result} -> result
      {:exit, reason} -> {:error, {:lease_crashed, reason}}
      nil -> {:error, :timeout}
    end
  end

  @spec load(instance, cell) :: {:ok, %{pending: non_neg_integer, waking: boolean}} | :none
  def load(instance, cell) do
    case Cell.load(Config.fetch!(instance), cell) do
      {:ok, pending, waking} -> {:ok, %{pending: pending, waking: waking}}
      :none -> :none
    end
  end

  @spec cells(instance, keyword) :: %{
          cells: [cell] | [map],
          next: cell | nil,
          count: non_neg_integer
        }
  def cells(instance, opts) do
    [after: after_id, details: details?, limit: limit] =
      opts |> Keyword.validate!(after: nil, details: false, limit: 100) |> Enum.sort()

    unless is_nil(after_id) or is_binary(after_id),
      do: raise(ArgumentError, ":after must be a cell id or nil, got: #{inspect(after_id)}")

    unless is_integer(limit) and limit > 0,
      do: raise(ArgumentError, ":limit must be a positive integer, got: #{inspect(limit)}")

    unless is_boolean(details?),
      do: raise(ArgumentError, ":details must be a boolean, got: #{inspect(details?)}")

    Live.page(Config.fetch!(instance), after_id, limit, details?)
  end

  @spec facts(instance, cell) :: {:ok, map} | {:error, term}
  def facts(instance, cell) do
    config = Config.fetch!(instance)

    with :ok <- Placement.validate_id(config, cell) do
      local =
        case Cell.find(config, cell) do
          {pid, load} -> Map.put(Facts.read(load, pid), :local_process, true)
          nil -> %{local_process: false}
        end

      file =
        case File.stat(Local.db_path(config, cell)) do
          {:ok, %{size: size}} -> size
          {:error, _} -> nil
        end

      {:ok,
       Map.merge(local, %{
         id: cell,
         local_file_bytes: file,
         wake_backoff: Admission.backoff(config, cell)
       })}
    end
  end

  @spec list_cells(instance, keyword) ::
          {:ok, %{cells: [cell], next: cell | nil}} | {:error, term}
  def list_cells(instance, opts) do
    config = Config.fetch!(instance)
    settings = config.list_cells

    opts =
      Keyword.validate!(opts,
        location: nil,
        prefix: "",
        after: nil,
        limit: settings.page_size,
        timeout_ms: settings.timeout_ms
      )

    validate_list_cells!(opts, settings.max_limit)

    with {:ok, location} <- Placement.listed_location(config, opts[:location]),
         {:ok, cells, next} <-
           Schema.cells(
             config,
             location,
             opts[:prefix],
             opts[:after],
             opts[:limit],
             Retry.deadline_in(opts[:timeout_ms])
           ) do
      {:ok, %{cells: cells, next: next}}
    end
  end

  # The per-call `:statement_timeout_ms`: `nil` when absent.
  defp statement_timeout(opts) do
    case Keyword.fetch(opts, :statement_timeout_ms) do
      :error -> nil
      {:ok, ms} when is_integer(ms) and ms > 0 -> ms
      {:ok, _} -> :error
    end
  end

  defp consistency(opts) do
    case {Keyword.get(opts, :consistency, :strong), opts[:verify_lease]} do
      {:strong, _} -> :strong
      {{:bounded, ms}, verify} when is_integer(ms) and ms > 0 and verify != true -> {:bounded, ms}
      _ -> :error
    end
  end

  # Writes always go to the owner: `consistency:` belongs to `query/5`.
  defp write(instance, cell, request, opts) do
    limit = statement_timeout(opts)

    if Keyword.has_key?(opts, :consistency) or limit == :error do
      {:error, :bad_option}
    else
      request = request.(limit)
      request = if opts[:isolated] == true, do: {:isolated, request}, else: request
      Router.call(instance, cell, request, opts[:timeout], opts[:idempotent] == true)
    end
  end

  defp release_deadline!(opts) do
    case opts[:release_deadline_ms] do
      nil ->
        nil

      ms when is_integer(ms) and ms >= 0 ->
        ms

      other ->
        raise ArgumentError,
              ":release_deadline_ms must be a non-negative integer, got: #{inspect(other)}"
    end
  end

  defp boolean_opt!(opts, key, default) do
    case Keyword.get(opts, key, default) do
      value when is_boolean(value) ->
        value

      other ->
        raise ArgumentError, "#{inspect(key)} must be a boolean, got: #{inspect(other)}"
    end
  end

  defp pos_int_opt!(opts, key) do
    case opts[key] do
      nil ->
        nil

      ms when is_integer(ms) and ms > 0 ->
        ms

      other ->
        raise ArgumentError,
              "#{inspect(key)} must be a positive integer or nil, got: #{inspect(other)}"
    end
  end

  # A refresh may wait for the one before it, so it can take two callbacks.
  defp refresh_timeout(config, timeout) do
    timeout ||
      max(config.call_timeout_ms, 2 * config.cell_options_timeout_ms + config.routing.slack_ms)
  end

  defp refreshed_summary,
    do: %{cells: 0, refreshed: 0, changed: 0, asleep: 0, failed: 0, failures: []}

  defp count_refresh({:ok, {_cell, {:ok, :asleep}}}, acc),
    do: %{acc | cells: acc.cells + 1, asleep: acc.asleep + 1}

  defp count_refresh({:ok, {_cell, {:ok, _source, changed: changed}}}, acc) do
    %{
      acc
      | cells: acc.cells + 1,
        refreshed: acc.refreshed + 1,
        changed: acc.changed + if(changed == [], do: 0, else: 1)
    }
  end

  defp count_refresh({:ok, {cell, {:error, reason}}}, acc), do: failed_refresh(acc, cell, reason)
  defp count_refresh({:exit, {cell, reason}}, acc), do: failed_refresh(acc, cell, reason)

  defp failed_refresh(acc, cell, reason) do
    %{
      acc
      | cells: acc.cells + 1,
        failed: acc.failed + 1,
        failures: [%{cell: cell, reason: reason} | acc.failures]
    }
  end

  defp repl_ctx(config, cell) do
    with {:ok, location} <- Placement.locate(config, cell, fresh: true),
         do: {:ok, Config.repl_ctx(config, location)}
  end

  defp owner_source(opts) do
    cond do
      opts[:peers] == true -> :peers
      opts[:hint] == true -> :hint
      true -> :lease
    end
  end

  defp read_lease(config, cell) do
    with :ok <- Placement.validate_id(config, cell),
         {:ok, location} <- Placement.locate(config, cell) do
      case Lease.read(Config.lease_ctx(config, location), cell) do
        :none -> {:ok, empty_lease()}
        {:ok, lease} -> {:ok, lease_view(config, lease)}
        {:error, _} = error -> error
      end
    end
  end

  defp empty_lease do
    %{
      owner: nil,
      owner_id: nil,
      epoch: 0,
      expires_at_ms: nil,
      released: true,
      moved_to: nil,
      moved_from: nil
    }
  end

  defp lease_view(config, lease) do
    owner =
      case Membership.node_of(config, lease.owner, lease.incarnation) do
        {:ok, node} -> node
        :error -> nil
      end

    %{
      owner: owner,
      owner_id: lease.owner,
      epoch: lease.epoch,
      expires_at_ms: lease.expires_at_ms,
      released: lease.released,
      moved_to: lease.moved_to,
      moved_from: lease.moved_from
    }
  end

  defp validate_list_cells!(opts, max_limit) do
    prefix = opts[:prefix]
    after_id = opts[:after]
    limit = opts[:limit]
    timeout = opts[:timeout_ms]

    unless is_binary(prefix),
      do: raise(ArgumentError, ":prefix must be a string, got: #{inspect(prefix)}")

    unless is_nil(after_id) or is_binary(after_id),
      do: raise(ArgumentError, ":after must be a cell id or nil, got: #{inspect(after_id)}")

    unless is_integer(limit) and limit in 1..max_limit//1,
      do:
        raise(
          ArgumentError,
          ":limit must be an integer from 1 to #{max_limit}, got: #{inspect(limit)}"
        )

    unless is_integer(timeout) and timeout > 0,
      do: raise(ArgumentError, ":timeout_ms must be a positive integer, got: #{inspect(timeout)}")

    :ok
  end
end
