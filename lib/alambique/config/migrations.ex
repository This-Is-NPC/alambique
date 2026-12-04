defmodule Alambique.Config.Migrations do
  @moduledoc false
  # Validation and resolution of `:migrations`, `:wake`, and `:schema` options.

  alias Alambique.BoundedCall
  alias Alambique.Config.Validate

  @wake_defaults [
    fence_attempts: 5,
    failure_backoff_ms: 5_000,
    backoff_ms: 200,
    backoff_max_ms: 10_000
  ]
  @wake_backoff_factor 2
  @wake_backoff_jitter 0.2
  @schema_defaults [check_page: 1_000, listing_timeout_ms: nil]

  @type migration :: {pos_integer, String.t() | (Alambique.Tx.t() -> any)}

  @doc false
  @spec section(keyword, pos_integer, number, pos_integer) :: %{
          migrations: [migration] | {module, atom, list},
          schema_version: non_neg_integer | nil,
          wake: map,
          schema: map
        }
  def section(opts, ttl_ms, renew_jitter, op_timeout_ms) do
    migrations = migrations!(opts[:migrations])

    %{
      migrations: migrations,
      schema_version: if(is_list(migrations), do: length(migrations)),
      wake: wake!(opts[:wake], migrations, ttl_ms, renew_jitter),
      schema: schema!(opts[:schema], op_timeout_ms)
    }
  end

  @doc false
  @spec validate(term) :: {:ok, [{pos_integer, term}]} | {:error, String.t()}
  def validate(list) when is_list(list) do
    if Enum.all?(list, &migration?/1),
      do: list |> Enum.sort_by(&elem(&1, 0)) |> check_versions(),
      else: {:error, ":migrations must be {version, sql | fun/1} with positive integer versions"}
  end

  def validate(_), do: {:error, ":migrations must be a list"}

  @doc false
  @spec resolve({module, atom, list}, pos_integer, String.t()) ::
          {:ok, [migration]} | {:error, {:bad_migrations, String.t()}}
  def resolve({module, function, args}, timeout, cell) do
    with {:ok, list} <- call_migrations(timeout, module, function, [cell | args]),
         {:ok, _sorted} = ok <- validate(list) do
      ok
    else
      {:error, message} when is_binary(message) ->
        arity = 1 + length(args)

        {:error,
         {:bad_migrations, "#{inspect(module)}.#{function}/#{arity} for #{cell}: #{message}"}}
    end
  end

  # The migrations callback is waited for at most `migrations_timeout_ms`: a
  # serving cell asks again while it holds the lease, and its renewals wait.
  # The factor and the jitter of the wake backoff are numbers, not integers
  # (design §7).
  defp wake!(opts, migrations, ttl, renew_jitter) do
    opts =
      Validate.checked_keyword!(
        :wake,
        opts,
        [:backoff_factor, :backoff_jitter, :migrations_timeout_ms | Keyword.keys(@wake_defaults)]
      )

    {factor, rest} = Keyword.pop(opts, :backoff_factor, @wake_backoff_factor)
    {jitter, rest} = Keyword.pop(rest, :backoff_jitter, @wake_backoff_jitter)
    {timeout, rest} = Keyword.pop(rest, :migrations_timeout_ms)

    unless is_number(factor) and factor >= 1,
      do: Validate.bad!(":wake :backoff_factor must be a number of at least 1")

    unless is_number(jitter) and jitter >= 0 and jitter < 1,
      do: Validate.bad!(":wake :backoff_jitter must be a number from 0 up to 1 (not included)")

    wake = Validate.options!(:wake, rest, @wake_defaults)

    unless wake.backoff_ms <= wake.backoff_max_ms,
      do: Validate.bad!(":wake :backoff_ms must not exceed :backoff_max_ms")

    timeout =
      Validate.callback_timeout!(
        :migrations_timeout_ms,
        timeout,
        not is_list(migrations),
        ttl,
        renew_jitter
      )

    Map.merge(wake, %{
      backoff_factor: factor,
      backoff_jitter: jitter,
      migrations_timeout_ms: timeout
    })
  end

  # `:listing_timeout_ms` defaults to five store operations, as `:list_cells`.
  defp schema!(opts, op_timeout) do
    opts = Validate.checked_keyword!(:schema, opts, Keyword.keys(@schema_defaults))

    merged =
      opts
      |> then(&Keyword.merge(@schema_defaults, &1))
      |> Keyword.update!(:listing_timeout_ms, &(&1 || 5 * op_timeout))

    for {key, value} <- merged,
        not (is_integer(value) and value > 0),
        do: Validate.bad!(":schema #{inspect(key)} must be a positive integer")

    Map.new(merged)
  end

  defp migrations!(module) when is_atom(module) and module not in [nil, []] do
    unless Code.ensure_loaded?(module) and function_exported?(module, :migrations, 0),
      do: Validate.bad!(":migrations module #{inspect(module)} must export migrations/0")

    migrations!(module.migrations())
  end

  # Per-cell migrations have one internal form, `{module, function, extra_args}`.
  defp migrations!({module, function}) when is_atom(module) and is_atom(function),
    do: migrations!({module, function, []})

  defp migrations!({module, function, args} = per_cell)
       when is_atom(module) and is_atom(function) and is_list(args) do
    arity = 1 + length(args)

    unless Code.ensure_loaded?(module) and function_exported?(module, function, arity),
      do: Validate.bad!(":migrations #{inspect(module)}.#{function}/#{arity} must be exported")

    per_cell
  end

  defp migrations!(list) when is_list(list) do
    case validate(list) do
      {:ok, sorted} -> sorted
      {:error, message} -> Validate.bad!(message)
    end
  end

  defp migrations!(_),
    do:
      Validate.bad!(":migrations must be a module, a {module, function[, extra_args]} or a list")

  defp migration?({v, sql}) when is_integer(v) and v > 0 and is_binary(sql), do: true
  defp migration?({v, fun}) when is_integer(v) and v > 0 and is_function(fun, 1), do: true
  defp migration?(_), do: false

  defp check_versions(sorted) do
    versions = Enum.map(sorted, &elem(&1, 0))

    cond do
      versions != Enum.uniq(versions) ->
        {:error, ":migrations has a duplicate version"}

      versions != Enum.to_list(1..length(sorted)//1) ->
        {:error, ":migrations must have contiguous versions starting at 1"}

      true ->
        {:ok, sorted}
    end
  end

  defp call_migrations(timeout, module, function, args) do
    case BoundedCall.run(fn -> apply(module, function, args) end, timeout) do
      {:ok, value} ->
        {:ok, value}

      {:error, :timeout} ->
        {:error, "failed: timed out after #{timeout} ms"}

      {:error, {:raised, kind, reason}} ->
        {:error, "failed: " <> Exception.format_banner(kind, reason)}
    end
  end
end
