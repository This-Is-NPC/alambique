defmodule Alambique.Config.Replication do
  @moduledoc false
  # Validation of replication, WAL, restore, rewind, and store transport
  # options (`:wal`, `:restore`, `:lazy_restore`, `:read_limits`, `:rewind`,
  # `:retry`, `:upload`, `:breaker`, `:hydrator`).

  alias Alambique.Config.Validate
  alias Alambique.Store

  @wal_defaults [
    checkpoint_bytes: 67_108_864,
    checkpoint_deadline_ms: 10_000,
    budget_interval_ms: 1_000
  ]
  @rewind_defaults [fence_attempts: 5, timeout_ms: 60_000, poll_ms: 100, max_bytes: 268_435_456]
  @restore_defaults [edge_bytes: 65_536, fetch_concurrency: 16, max_inflight_bytes: 67_108_864]
  @hydrator_defaults [poll_ms: 100]
  @retry_defaults [max_attempts: 10]
  @check_timeout_ms 1_000
  @upload_defaults [retry_backoff_ms: 500, retry_backoff_max_ms: 5_000]
  @breaker_defaults [
    failures: 5,
    cooldown_ms: 5_000,
    probe_timeout_ms: 10_000,
    detail_limit: 200,
    log_interval_ms: 10_000
  ]
  @lazy_defaults [
    min_bytes: 4_194_304,
    concurrency: 4,
    batch_bytes: 4_194_304,
    miss_pages: 16,
    verify_bytes: 1_048_576,
    verify_writes: true,
    verify_reads: false,
    page_sidecar: false,
    mode: :ranged
  ]

  @doc false
  @spec lazy_restore(term) :: map | nil
  def lazy_restore(false), do: nil

  def lazy_restore(opts) do
    opts = Validate.checked_keyword!(:lazy_restore, opts, Keyword.keys(@lazy_defaults))
    merged = Keyword.merge(@lazy_defaults, opts)

    for {key, value} <-
          Keyword.drop(merged, [:verify_writes, :verify_reads, :page_sidecar, :mode]),
        not (is_integer(value) and
               (value > 0 or (key in [:min_bytes, :verify_bytes] and value == 0))),
        do: Validate.bad!(":lazy_restore #{inspect(key)} must be a positive integer")

    for key <- [:verify_writes, :verify_reads, :page_sidecar],
        not is_boolean(merged[key]),
        do: Validate.bad!(":lazy_restore #{inspect(key)} must be a boolean")

    unless merged[:mode] in [:ranged, :whole],
      do: Validate.bad!(":lazy_restore :mode must be :ranged or :whole")

    Map.new(merged)
  end

  # `max_bytes: nil` (the default) sets no budget for the WAL files of the
  # awake cells (design §6).
  @doc false
  @spec wal(term) :: map
  def wal(opts) do
    opts = Validate.checked_keyword!(:wal, opts, [:max_bytes | Keyword.keys(@wal_defaults)])
    {max_bytes, rest} = Keyword.pop(opts, :max_bytes)

    unless is_nil(max_bytes) or (is_integer(max_bytes) and max_bytes > 0),
      do: Validate.bad!(":wal :max_bytes must be nil or a positive integer")

    Validate.options!(:wal, rest, @wal_defaults) |> Map.put(:max_bytes, max_bytes)
  end

  # `max_bytes: nil` turns the size limit of a rewind off.
  @doc false
  @spec rewind(term) :: map
  def rewind(opts) do
    opts = Validate.checked_keyword!(:rewind, opts, Keyword.keys(@rewind_defaults))

    case Keyword.pop(opts, :max_bytes, :default) do
      {nil, rest} ->
        Map.put(
          Validate.options!(:rewind, rest, Keyword.delete(@rewind_defaults, :max_bytes)),
          :max_bytes,
          nil
        )

      {:default, rest} ->
        Validate.options!(:rewind, rest, @rewind_defaults)

      {max, rest} ->
        Validate.options!(:rewind, [max_bytes: max] ++ rest, @rewind_defaults)
    end
  end

  @doc false
  @spec restore(term) :: map
  def restore(opts), do: Validate.options!(:restore, opts, @restore_defaults)

  @doc false
  @spec read_limits(term) :: map
  def read_limits(opts) do
    Validate.options!(:read_limits, opts,
      max_object_bytes: Store.max_object_bytes(),
      max_control_bytes: Store.max_control_bytes()
    )
  end

  @doc false
  @spec protocol_section(keyword, pos_integer, non_neg_integer, number) :: %{
          retry: map,
          upload: map,
          breaker: map,
          hydrator: map
        }
  def protocol_section(opts, ttl_ms, skew_margin_ms, renew_jitter) do
    %{
      retry: retry!(opts[:retry], ttl_ms, skew_margin_ms, renew_jitter),
      upload: upload!(opts[:upload]),
      breaker: Validate.options!(:breaker, opts[:breaker], @breaker_defaults),
      hydrator: Validate.options!(:hydrator, opts[:hydrator], @hydrator_defaults)
    }
  end

  # The freeze check blocks the cell before each renewal (design §3), so it
  # gets at most half of what the shortest renewal interval (a third of the
  # TTL, less the jitter) leaves before the lease stops being usable. Given
  # nothing, it is that bound capped at 1 000 ms.
  defp retry!(opts, ttl, skew, jitter) do
    base = div(ttl, 3)
    bound = div(base - trunc(base * jitter) - skew, 2)

    if bound < 1,
      do:
        Validate.bad!(
          ":lease_ttl_ms is too short for the freeze check: a third of it, less " <>
            ":lease_renew_jitter and :skew_margin_ms, leaves no time to read the marker"
        )

    retry =
      Validate.options!(:retry, opts, [
        {:check_timeout_ms, min(@check_timeout_ms, bound)} | @retry_defaults
      ])

    if retry.check_timeout_ms > bound,
      do:
        Validate.bad!(
          ":retry :check_timeout_ms must be at most #{bound} ms, half of what a renewal " <>
            "every :lease_ttl_ms / 3 (less :lease_renew_jitter) leaves before " <>
            ":skew_margin_ms; raise :lease_ttl_ms or lower it"
        )

    retry
  end

  defp upload!(opts) do
    upload = Validate.options!(:upload, opts, @upload_defaults)

    if upload.retry_backoff_max_ms < upload.retry_backoff_ms,
      do: Validate.bad!(":upload retry_backoff_max_ms must be at least retry_backoff_ms")

    upload
  end
end
