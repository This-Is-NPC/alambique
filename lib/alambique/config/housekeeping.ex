defmodule Alambique.Config.Housekeeping do
  @moduledoc false
  # Validation of background maintenance and cache options: `:trash`, `:scrub`,
  # `:sweeper`, `:local_cache`, `:compaction`, and `:retention`.

  alias Alambique.Cell.LocalCache
  alias Alambique.Compaction
  alias Alambique.Config.Validate
  alias Alambique.Retention
  alias Alambique.Scrub
  alias Alambique.Trash

  @compaction_defaults [
    interval_ms: 5_000,
    concurrency: 2,
    urgent_concurrency: 4,
    queue_limit: 10_000,
    max_age_ms: 300_000,
    retry_ms: 30_000,
    moved_scan_ms: 60_000,
    moved_scan_page: 100,
    max_chain_segments: 256,
    hold_bytes: 33_554_432,
    hold_object_bytes: 1_048_576,
    release_deadline_ms: 3_000,
    release_reserve_ms: 2_000,
    release_min_tail: 32,
    release_concurrency: 4,
    release_on: [:request, :shutdown, :evict, :idle]
  ]
  @release_reasons [:request, :shutdown, :evict, :idle, :frozen]
  @compaction_non_positive [
    :hold_bytes,
    :hold_object_bytes,
    :urgent_concurrency,
    :release_deadline_ms,
    :release_reserve_ms
  ]

  @sweeper_defaults [
    interval_ms: 60_000,
    concurrency: 2,
    rate: 20,
    page_size: 100,
    max_backoff_ms: 600_000
  ]

  @doc false
  @spec section(keyword) :: %{
          trash: map,
          scrub: map | nil,
          sweeper: map | nil,
          local_cache: map | nil,
          compaction: map | nil,
          retention: keyword | nil
        }
  def section(opts) do
    %{
      trash: trash!(opts[:trash]),
      scrub: scrub!(opts[:scrub]),
      sweeper: sweeper!(opts[:sweeper]),
      local_cache: local_cache!(opts[:local_cache]),
      compaction: compaction!(opts[:compaction]),
      retention: retention!(opts[:retention])
    }
  end

  @doc false
  @spec sweeper_defaults() :: keyword
  def sweeper_defaults, do: @sweeper_defaults

  defp compaction!(false), do: nil

  defp compaction!(opts) do
    known = Keyword.keys(@compaction_defaults) ++ Keyword.keys(Compaction.defaults())
    opts = Validate.checked_keyword!(:compaction, opts, known)
    merged = Keyword.merge(@compaction_defaults ++ Compaction.defaults(), opts)

    check_compaction_values!(merged)
    check_compaction_counts!(merged)

    on = merged[:release_on]

    unless is_list(on) and on -- @release_reasons == [],
      do: Validate.bad!(":compaction :release_on must be a list of #{inspect(@release_reasons)}")

    check_compaction_chain!(merged)
    Map.new(merged)
  end

  defp check_compaction_values!(merged) do
    unless is_boolean(merged[:delete_superseded]),
      do: Validate.bad!(":compaction :delete_superseded must be true or false")

    ratio = merged[:snapshot_ratio]

    unless is_number(ratio) and ratio > 0,
      do: Validate.bad!(":compaction :snapshot_ratio must be a number above 0")

    keep = merged[:snapshot_keep_ms]

    unless is_integer(keep) and keep >= 0,
      do: Validate.bad!(":compaction :snapshot_keep_ms must be a non-negative integer")

    :ok
  end

  defp check_compaction_counts!(merged) do
    for {key, value} <- merged,
        key not in (@compaction_non_positive ++
                      [
                        :delete_superseded,
                        :snapshot_ratio,
                        :snapshot_keep_ms,
                        :pitr_window_ms,
                        :release_on
                      ]),
        not (is_integer(value) and value > 0),
        do: Validate.bad!(":compaction #{inspect(key)} must be a positive integer")

    for key <- @compaction_non_positive,
        not (is_integer(merged[key]) and merged[key] >= 0),
        do: Validate.bad!(":compaction #{inspect(key)} must be a non-negative integer")

    :ok
  end

  defp check_compaction_chain!(merged) do
    if merged[:max_chain_segments] < merged[:fanout],
      do: Validate.bad!(":compaction :max_chain_segments must be at least :fanout")

    if merged[:fanout] < 2, do: Validate.bad!(":compaction :fanout must be at least 2")

    if merged[:max_level] > 8,
      do:
        Validate.bad!(":compaction :max_level must be at most 8 (snapshots are kept at level 9)")

    :ok
  end

  defp trash!(opts) do
    opts = Validate.checked_keyword!(:trash, opts, Keyword.keys(Trash.defaults()))
    {reaper, merged} = opts |> then(&Keyword.merge(Trash.defaults(), &1)) |> Keyword.pop(:reaper)

    unless is_boolean(reaper), do: Validate.bad!(":trash :reaper must be true or false")

    for {key, value} <- merged,
        not (is_integer(value) and value > 0),
        do: Validate.bad!(":trash #{inspect(key)} must be a positive integer")

    merged |> Map.new() |> Map.put(:reaper, reaper)
  end

  defp scrub!(false), do: nil

  defp scrub!(opts) do
    opts = Validate.checked_keyword!(:scrub, opts, Keyword.keys(Scrub.defaults()))
    merged = Keyword.merge(Scrub.defaults(), opts)
    {check, merged} = Keyword.pop(merged, :check)
    {prefix, merged} = Keyword.pop(merged, :prefix)

    unless check in [:integrity_check, :quick_check],
      do: Validate.bad!(":scrub :check must be :integrity_check or :quick_check")

    unless is_binary(prefix), do: Validate.bad!(":scrub :prefix must be a string")

    for {key, value} <- merged,
        not (is_integer(value) and value > 0),
        do: Validate.bad!(":scrub #{inspect(key)} must be a positive integer")

    merged |> Map.new() |> Map.merge(%{check: check, prefix: prefix})
  end

  defp local_cache!(false), do: nil
  defp local_cache!(opts), do: Validate.options!(:local_cache, opts, LocalCache.defaults())

  defp sweeper!(false), do: nil

  defp sweeper!(opts) do
    opts = Validate.checked_keyword!(:sweeper, opts, Keyword.keys(@sweeper_defaults))
    merged = Keyword.merge(@sweeper_defaults, opts)

    for {key, value} <- merged,
        not (is_integer(value) and value > 0),
        do: Validate.bad!(":sweeper #{inspect(key)} must be a positive integer")

    Map.new(merged)
  end

  defp retention!(false), do: nil

  defp retention!(opts) do
    opts = Validate.checked_keyword!(:retention, opts, Keyword.keys(Retention.defaults()))
    merged = Keyword.merge(Retention.defaults(), opts)

    for {key, value} <- merged,
        not (is_integer(value) and value >= 0),
        do: Validate.bad!(":retention #{inspect(key)} must be a non-negative integer")

    merged
  end
end
