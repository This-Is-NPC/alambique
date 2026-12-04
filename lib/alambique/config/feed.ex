defmodule Alambique.Config.Feed do
  @moduledoc false
  # Validation and normalization of the `:feed` option group.

  alias Alambique.Config.Validate
  alias Alambique.Feed.Keys
  alias Alambique.Feed.Record

  @feed_cleanups [:in_write, :idle, :after_publish, :idle_or_write]

  # Default of `reader_close`; one place to flip it.
  @reader_close_default :after_read

  @doc false
  @spec section(term, pos_integer) :: %{
          feed: map,
          feed_capture: boolean,
          feed_host_prefixes: [String.t()]
        }
  def section(feed_opt, idle_timeout) do
    feed = build(feed_opt, idle_timeout)

    %{
      feed: feed,
      feed_capture: feed_opt != false,
      feed_host_prefixes: if(feed_opt == false, do: [], else: feed.internal_prefixes)
    }
  end

  defp defaults do
    [
      window_ms: 10_000,
      retention_ms: 604_800_000,
      prune_interval_ms: 3_600_000,
      publish_retry_ms: 1_000,
      publish_retry_max_ms: 30_000,
      max_backlog_batches: 256,
      object_batches: 1,
      linger_ms: 0,
      stop_publish_ms: 5_000,
      cleanup: :idle_or_write,
      cleanup_after_ms: 1_000,
      cleanup_rows: nil,
      hand_over_rows: nil,
      hand_over: :cell,
      reader_cache_kib: nil,
      reader_close: nil,
      shards: Keys.default_shards(),
      internal_prefixes: [],
      tables: %{},
      other_tables: :capture,
      max_object_bytes: Record.default_max_bytes()
    ]
  end

  # `feed: false` captures no table: the instance writes and publishes nothing
  # for the feed, and `Alambique.Feed` reads an empty one. The empty prefix
  # makes every table internal to the capture. `:feed_host_prefixes` stays the
  # host's own list, which rewinds carry over.
  defp build(false, idle_timeout) do
    %{build([], idle_timeout) | retention_ms: nil, internal_prefixes: [""]}
  end

  defp build(feed, idle_timeout) do
    unless Keyword.keyword?(feed), do: Validate.bad!(":feed must be a keyword list")

    feed_defaults = defaults()

    case Keyword.keys(feed) -- Keyword.keys(feed_defaults) do
      [] -> :ok
      unknown -> Validate.bad!("unknown :feed options #{inspect(unknown)}")
    end

    given = feed
    feed = Keyword.merge(feed_defaults, feed)
    check_feed_retry!(feed)

    hand_over_mode = feed[:hand_over]

    unless hand_over_mode in [:cell, :sender, :native],
      do: Validate.bad!(":feed hand_over must be :cell, :sender or :native")

    feed_timing(feed, given, idle_timeout)
    |> Map.merge(feed_cleanup(feed, hand_over_mode))
    |> Map.merge(feed_capture(feed))
  end

  defp check_feed_retry!(feed) do
    _ = nil_or_pos_value!(feed[:retention_ms], ":feed retention_ms")

    if Validate.pos_int!(feed, :publish_retry_max_ms) <
         Validate.pos_int!(feed, :publish_retry_ms),
       do: Validate.bad!(":feed publish_retry_max_ms must be at least publish_retry_ms")

    if Validate.pos_int!(feed, :object_batches) > Validate.pos_int!(feed, :max_backlog_batches),
      do: Validate.bad!(":feed object_batches must be at most max_backlog_batches")

    :ok
  end

  defp feed_timing(feed, given, idle_timeout) do
    %{
      window_ms: Validate.pos_int!(feed, :window_ms),
      retention_ms: feed[:retention_ms],
      prune_interval_ms: Validate.pos_int!(feed, :prune_interval_ms),
      publish_retry_ms: Validate.pos_int!(feed, :publish_retry_ms),
      publish_retry_max_ms: Validate.pos_int!(feed, :publish_retry_max_ms),
      max_backlog_batches: Validate.pos_int!(feed, :max_backlog_batches),
      object_batches: feed[:object_batches],
      linger_ms: nonneg_value!(feed[:linger_ms], ":feed linger_ms"),
      stop_publish_ms: nonneg_value!(feed[:stop_publish_ms], ":feed stop_publish_ms"),
      cleanup_after_ms: cleanup_after!(feed, given, idle_timeout)
    }
  end

  defp feed_cleanup(feed, hand_over_mode) do
    cleanup = feed[:cleanup]

    unless cleanup in @feed_cleanups,
      do: Validate.bad!(":feed cleanup must be one of #{inspect(@feed_cleanups)}")

    %{
      cleanup: cleanup,
      cleanup_rows: nil_or_pos_value!(feed[:cleanup_rows], ":feed cleanup_rows"),
      hand_over_rows: nil_or_pos_value!(feed[:hand_over_rows], ":feed hand_over_rows"),
      hand_over: hand_over_mode,
      reader_cache_kib: reader_cache!(feed, hand_over_mode),
      reader_close: reader_close!(feed, hand_over_mode)
    }
  end

  defp feed_capture(feed) do
    %{
      shards: shards!(feed),
      internal_prefixes: internal_prefixes!(feed[:internal_prefixes]),
      tables: tables!(feed[:tables]),
      other_tables: other_tables!(feed[:other_tables]),
      max_object_bytes: Validate.pos_int!(feed, :max_object_bytes)
    }
  end

  defp nonneg_value!(value, label) do
    unless is_integer(value) and value >= 0,
      do: Validate.bad!("#{label} must be a non-negative integer")

    value
  end

  defp nil_or_pos_value!(value, label) do
    unless value == nil or (is_integer(value) and value > 0),
      do: Validate.bad!("#{label} must be nil or a positive integer")

    value
  end

  # The sender's reader, its page cache and its lifetime exist only with
  # `hand_over: :sender`.
  defp reader_cache!(feed, mode) when mode in [:cell, :native] do
    if feed[:reader_cache_kib] != nil,
      do: Validate.bad!(":feed reader_cache_kib applies only with hand_over: :sender")

    nil
  end

  defp reader_cache!(feed, :sender),
    do:
      if(feed[:reader_cache_kib] == nil, do: 64, else: Validate.pos_int!(feed, :reader_cache_kib))

  defp reader_close!(feed, :sender) do
    case feed[:reader_close] || @reader_close_default do
      mode when mode in [:after_read, :after_burst] -> mode
      _ -> Validate.bad!(":feed reader_close must be :after_read or :after_burst")
    end
  end

  defp reader_close!(feed, _mode) do
    if feed[:reader_close] != nil,
      do: Validate.bad!(":feed reader_close applies only with hand_over: :sender")

    nil
  end

  # A value that is not given is `cleanup_after_ms`'s default, kept below an
  # `idle_timeout_ms` that is shorter; a value that is given must be below it.
  defp cleanup_after!(feed, given, idle_timeout) do
    if Keyword.has_key?(given, :cleanup_after_ms) do
      after_ms = Validate.pos_int!(feed, :cleanup_after_ms)

      if after_ms >= idle_timeout,
        do: Validate.bad!(":feed cleanup_after_ms must be less than :idle_timeout_ms")

      after_ms
    else
      min(feed[:cleanup_after_ms], max(idle_timeout - 1, 1))
    end
  end

  defp other_tables!(value) when value in [:capture, :skip], do: value
  defp other_tables!(_), do: Validate.bad!(":feed other_tables must be :capture or :skip")

  # `true` and `false` capture the table whole or not at all; `[omit: columns]`
  # captures every column but those, `[only: columns]` the key and those.
  defp tables!(tables) when is_map(tables) do
    Map.new(tables, fn {name, spec} ->
      unless name_ok?(name), do: Validate.bad!(":feed tables names must be non-empty strings")
      {name, table_spec!(name, spec)}
    end)
  end

  defp tables!(_),
    do: Validate.bad!(":feed tables must be a map of table name to its selection")

  defp table_spec!(_name, true), do: :capture
  defp table_spec!(_name, false), do: :skip

  defp table_spec!(name, [{_, _} | _] = opts) when length(opts) <= 2 do
    keys = Enum.map(opts, &elem(&1, 0))
    selection = Keyword.take(opts, [:omit, :only])

    if keys != Enum.uniq(keys) or
         length(opts) != length(selection) + length(Keyword.take(opts, [:ops])) or
         length(selection) > 1,
       do: spec_error!(name)

    what =
      case selection do
        [] -> :capture
        [{kind, columns}] -> columns!(name, kind, columns)
      end

    case Keyword.fetch(opts, :ops) do
      :error -> what
      {:ok, ops} -> with_ops(what, ops!(name, ops))
    end
  end

  defp table_spec!(name, _spec), do: spec_error!(name)

  defp columns!(name, kind, columns) do
    unless is_list(columns) and Enum.all?(columns, &name_ok?/1),
      do: Validate.bad!(":feed tables #{inspect(name)}: #{kind} must be a list of column names")

    {kind, columns |> Enum.uniq() |> Enum.sort()}
  end

  # A selection of all three operations is the one without `ops`.
  defp ops!(name, ops) do
    cond do
      ops == [] ->
        Validate.bad!(
          ":feed tables #{inspect(name)}: ops must not be empty, use false to capture nothing"
        )

      is_list(ops) and Enum.all?(ops, &(&1 in [:insert, :update, :delete])) ->
        ops |> Enum.uniq() |> Enum.sort()

      true ->
        Validate.bad!(
          ":feed tables #{inspect(name)}: ops must be a list of :insert, :update or :delete"
        )
    end
  end

  defp with_ops(what, [:delete, :insert, :update]), do: what
  defp with_ops(what, ops), do: {:ops, ops, what}

  @spec spec_error!(term) :: no_return
  defp spec_error!(name),
    do:
      Validate.bad!(
        ":feed tables #{inspect(name)} must be true, false, or a list of ops: and one of omit: or only:"
      )

  defp name_ok?(name), do: is_binary(name) and name != "" and String.valid?(name)

  defp internal_prefixes!(prefixes) do
    unless is_list(prefixes) and
             Enum.all?(prefixes, &(is_binary(&1) and &1 != "" and String.valid?(&1))),
           do: Validate.bad!(":feed internal_prefixes must be a list of non-empty strings")

    Enum.uniq(prefixes)
  end

  defp shards!(feed) do
    shards = Validate.pos_int!(feed, :shards)
    if shards > 1000, do: Validate.bad!(":feed shards must be at most 1000")
    shards
  end
end
