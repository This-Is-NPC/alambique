defmodule Alambique.Config.Cluster do
  @moduledoc false
  # Validation of cluster, routing, relocation, query, replica, registry, drain,
  # quarantine, and listing options.

  alias Alambique.Config.Validate

  @routing_defaults [hops: 2, attempts: 3, slack_ms: 1_000]
  @relocate_defaults [fence_attempts: 5, timeout_ms: 60_000, poll_ms: 100]

  @quarantine_defaults [
    threshold: 3,
    window_ms: 3_600_000,
    startup_timeout_ms: 5_000,
    retry_ms: 30_000,
    concurrency: 8
  ]

  # `ttl_ms` defaults to `lease_ttl_ms` and `renew_ms` to a third of `ttl_ms`;
  # `refresh_ms` defaults to `renew_ms`. `advertise` has no default.
  @registry_defaults [
    advertise: nil,
    ttl_ms: nil,
    renew_ms: nil,
    refresh_ms: nil,
    meta: %{},
    page_size: 100,
    sweep_ms: 3_600_000
  ]

  @list_cells_defaults [page_size: 100, max_limit: 1_000, timeout_ms: nil]

  @drain_defaults [
    concurrency: 64,
    timeout_ms: 15_000,
    deadline_ms: 60_000,
    rounds: 3,
    page_size: 1_000,
    shutdown_ms: 75_000
  ]

  @query_defaults [
    cache_bytes: 1_073_741_824,
    concurrency: 16,
    max_statement_share: 0.5,
    timeout_ms: 30_000,
    page_size: 1_000,
    stale_tmp_seconds: 600,
    restore_attempts: 3,
    reflink: true
  ]

  @replicas_defaults [
    max_cells: 32,
    max_bytes: 1_073_741_824,
    cache_kib: 4_096,
    poll_ms: 250,
    poll_max_ms: 5_000,
    idle_ms: 600_000,
    marker_ttl_ms: 5_000,
    on_stale: :refresh,
    refresh_timeout_ms: 2_000,
    drift_ppm: 200
  ]

  @doc false
  @spec relocate(term) :: map
  def relocate(opts), do: Validate.options!(:relocate, opts, @relocate_defaults)

  @doc false
  @spec routing(term) :: map
  def routing(opts), do: Validate.options!(:routing, opts, @routing_defaults)

  @doc false
  @spec query(term) :: map
  def query(query) do
    unless Keyword.keyword?(query), do: Validate.bad!(":query must be a keyword list")

    case Keyword.keys(query) -- Keyword.keys(@query_defaults) do
      [] -> :ok
      unknown -> Validate.bad!("unknown :query options #{inspect(unknown)}")
    end

    query = Keyword.merge(@query_defaults, query)
    # `nil` is the default.
    query = Keyword.update!(query, :concurrency, &(&1 || @query_defaults[:concurrency]))

    %{
      cache_bytes: Validate.pos_int!(query, :cache_bytes),
      concurrency: Validate.pos_int!(query, :concurrency),
      max_statement_share: share!(query),
      timeout_ms: Validate.pos_int!(query, :timeout_ms),
      page_size: Validate.pos_int!(query, :page_size),
      stale_tmp_seconds: Validate.pos_int!(query, :stale_tmp_seconds),
      restore_attempts: Validate.pos_int!(query, :restore_attempts),
      reflink: Validate.bool!(query, :reflink)
    }
  end

  @doc false
  @spec section(keyword, pos_integer, non_neg_integer, pos_integer) :: %{
          drain: map,
          quarantine: map | nil,
          replicas: map | nil,
          nodes: map | nil,
          list_cells: map
        }
  def section(opts, ttl_ms, skew_margin_ms, op_timeout_ms) do
    %{
      drain: drain!(opts[:drain]),
      quarantine: quarantine!(opts[:quarantine]),
      replicas: replicas!(opts[:replicas]),
      nodes: registry!(opts[:registry], ttl_ms, skew_margin_ms),
      list_cells: list_cells!(opts[:list_cells], op_timeout_ms)
    }
  end

  defp drain!(opts) do
    opts = Validate.checked_keyword!(:drain, opts, Keyword.keys(@drain_defaults))
    merged = Keyword.merge(@drain_defaults, opts)

    for {key, value} <- merged,
        not (is_integer(value) and value > 0),
        do: Validate.bad!(":drain #{inspect(key)} must be a positive integer")

    Map.new(merged)
  end

  # `:timeout_ms` defaults to five store operations, as the other listings.
  defp list_cells!(opts, op_timeout) do
    opts = Validate.checked_keyword!(:list_cells, opts, Keyword.keys(@list_cells_defaults))
    merged = Keyword.merge(@list_cells_defaults, opts)

    for {key, value} <- merged,
        not (is_integer(value) and value > 0) and not (key == :timeout_ms and is_nil(value)),
        do: Validate.bad!(":list_cells #{inspect(key)} must be a positive integer")

    if merged[:page_size] > merged[:max_limit],
      do: Validate.bad!(":list_cells :page_size must not exceed :max_limit")

    merged |> Keyword.update!(:timeout_ms, &(&1 || 5 * op_timeout)) |> Map.new()
  end

  defp quarantine!(false), do: nil

  defp quarantine!(opts) do
    opts = Validate.checked_keyword!(:quarantine, opts, Keyword.keys(@quarantine_defaults))
    merged = Keyword.merge(@quarantine_defaults, opts)

    for {key, value} <- merged,
        not (is_integer(value) and value > 0),
        do: Validate.bad!(":quarantine #{inspect(key)} must be a positive integer")

    Map.new(merged)
  end

  defp registry!(false, _lease_ttl, _skew), do: nil

  defp registry!(opts, lease_ttl, skew) do
    opts = Validate.checked_keyword!(:registry, opts, Keyword.keys(@registry_defaults))
    merged = Keyword.merge(@registry_defaults, opts)
    ttl = merged[:ttl_ms] || lease_ttl
    renew = merged[:renew_ms] || div(ttl, 3)
    refresh = merged[:refresh_ms] || renew

    unless is_binary(merged[:advertise]) and merged[:advertise] != "",
      do: Validate.bad!(":registry :advertise must be a non-empty string")

    unless is_map(merged[:meta]), do: Validate.bad!(":registry :meta must be a map")

    times = [ttl_ms: ttl, renew_ms: renew, refresh_ms: refresh]
    check_registry_times!(times ++ Keyword.take(merged, [:page_size, :sweep_ms]), skew)

    merged |> Keyword.merge(times) |> Map.new()
  end

  defp check_registry_times!(values, skew) do
    for {key, value} <- values,
        not (is_integer(value) and value > 0),
        do: Validate.bad!(":registry #{inspect(key)} must be a positive integer")

    unless values[:ttl_ms] > 2 * skew,
      do: Validate.bad!(":registry :ttl_ms must be greater than twice :skew_margin_ms")

    unless values[:renew_ms] < values[:ttl_ms],
      do: Validate.bad!(":registry :renew_ms must be less than :ttl_ms")

    :ok
  end

  defp replicas!(false), do: nil

  defp replicas!(opts) do
    opts = Validate.checked_keyword!(:replicas, opts, Keyword.keys(@replicas_defaults))
    merged = Keyword.merge(@replicas_defaults, opts)
    {on_stale, merged} = Keyword.pop(merged, :on_stale)
    {drift, merged} = Keyword.pop(merged, :drift_ppm)

    unless on_stale in [:refresh, :owner],
      do: Validate.bad!(":replicas :on_stale must be :refresh or :owner")

    unless is_integer(drift) and drift >= 0,
      do: Validate.bad!(":replicas :drift_ppm must be a non-negative integer")

    for {key, value} <- merged,
        not (is_integer(value) and value > 0),
        do: Validate.bad!(":replicas #{inspect(key)} must be a positive integer")

    merged |> Map.new() |> Map.merge(%{on_stale: on_stale, drift_ppm: drift})
  end

  defp share!(query) do
    share = query[:max_statement_share]

    unless is_number(share) and share > 0 and share <= 1,
      do: Validate.bad!(":query :max_statement_share must be a number above 0 and at most 1")

    share
  end
end
