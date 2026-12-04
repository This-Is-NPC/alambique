defmodule Alambique.Config.Awake do
  @moduledoc false
  # Validation and rules for `:awake`, `:sql`, lookaside memory, and per-cell
  # option overrides (`:cell_options`).

  alias Alambique.Config.Validate

  @orphan_frames [:stop, :replicate]
  @locking_modes [:normal, :exclusive]

  # `statement_timeout_ms` defaults to `op_timeout_ms`.
  @sql_defaults [
    script_timeout_ms: 60_000,
    max_result_rows: 100_000,
    max_result_bytes: 67_108_864
  ]

  @idle_cache_kib 64
  @awake_defaults [
    max_cells: 20_000,
    max_wakes: 256,
    max_pending: 10_000,
    cache_kib: 512,
    wake_queue_ms: 500
  ]

  # SQLite's lookaside memory of a connection: slot bytes times slots; at most
  # `@lookaside_max_bytes` per connection, slots of a multiple of 8 above 8.
  @lookaside_default_bytes 512
  @lookaside_default_count 16
  @lookaside_max_slot 65_528
  @lookaside_max_bytes 1_048_576

  # The `:awake` options validated by themselves, with their defaults.
  @awake_own [
    max_bytes: nil,
    max_wake_queue: nil,
    idle_cache_after_ms: nil,
    idle_close_after_ms: nil,
    idle_cache_kib: @idle_cache_kib,
    lookaside_bytes: @lookaside_default_bytes,
    lookaside_count: @lookaside_default_count,
    idle_gc: true,
    track_bytes: true,
    cache_kib: @awake_defaults[:cache_kib],
    cell_cache_kib_max: nil,
    cell_idle_timeout_ms_min: nil,
    cell_idle_timeout_ms_max: nil
  ]

  # The options a cell may set for itself (`:cell_options`), with the rule of
  # each. `awake!/2` and the resolution at wake use these same rules.
  @cell_option_keys [
    :cache_kib,
    :idle_cache_after_ms,
    :idle_cache_kib,
    :idle_close_after_ms,
    :idle_gc,
    :idle_timeout_ms,
    :locking_mode,
    :lazy_restore_mode,
    :cleanup_after_ms,
    :track_bytes,
    :lookaside_bytes,
    :lookaside_count
  ]

  @doc false
  @spec cell_options_section(keyword, pos_integer, number) :: %{
          cell_options: {module, atom, list} | nil,
          cell_options_timeout_ms: pos_integer,
          cell_options_invalid: :fallback | :refuse
        }
  def cell_options_section(opts, ttl_ms, renew_jitter) do
    cell_options = cell_options!(opts[:cell_options])

    timeout =
      Validate.callback_timeout!(
        :cell_options_timeout_ms,
        opts[:cell_options_timeout_ms],
        not is_nil(cell_options),
        ttl_ms,
        renew_jitter
      )

    invalid = opts[:cell_options_invalid]

    unless invalid in [:fallback, :refuse],
      do: Validate.bad!(":cell_options_invalid must be :fallback or :refuse")

    %{
      cell_options: cell_options,
      cell_options_timeout_ms: timeout,
      cell_options_invalid: invalid
    }
  end

  @doc false
  @spec sql_and_awake(keyword, pos_integer, pos_integer, map, map | nil) :: %{
          sql: map,
          awake: map
        }
  def sql_and_awake(opts, op_timeout_ms, idle_timeout_ms, feed, lazy_restore) do
    sql = sql(opts[:sql], op_timeout_ms, feed, lazy_restore)
    awake = awake!(opts[:awake], idle_timeout_ms)
    no_close_with_exclusive!(awake, sql)
    %{sql: sql, awake: awake}
  end

  @doc false
  @spec default_statement_slots(pos_integer) :: pos_integer
  def default_statement_slots(dirty_io) when is_integer(dirty_io),
    do: max(dirty_io - 2, min(dirty_io, 2))

  # The message of a pair of lookaside values SQLite could not use, or `nil`.
  # Also the rule the resolution of a cell's options applies to the merged pair.
  @doc false
  @spec lookaside_error(term, term) :: String.t() | nil
  def lookaside_error(nil, nil), do: nil

  def lookaside_error(bytes, count) do
    cond do
      not lookaside_ints?(bytes, count) ->
        ":awake :lookaside_bytes and :lookaside_count must be set together, non-negative integers"

      bytes > 0 and count > 0 ->
        lookaside_size_error(bytes, count)

      true ->
        nil
    end
  end

  @doc false
  @spec cell_option_keys() :: [atom]
  def cell_option_keys, do: @cell_option_keys

  @doc false
  @spec check_cell_option(atom, term) :: :ok | {:error, String.t()}
  def check_cell_option(:cache_kib, v) when is_integer(v) and v > 0, do: :ok

  def check_cell_option(:cache_kib, _),
    do: {:error, ":awake :cache_kib must be a positive integer"}

  def check_cell_option(:idle_cache_after_ms, v) when is_nil(v) or (is_integer(v) and v > 0),
    do: :ok

  def check_cell_option(:idle_cache_after_ms, _),
    do: {:error, ":awake :idle_cache_after_ms must be nil or a positive integer"}

  def check_cell_option(:idle_cache_kib, v) when is_integer(v) and v >= 0, do: :ok

  def check_cell_option(:idle_cache_kib, _),
    do: {:error, ":awake :idle_cache_kib must be a non-negative integer"}

  def check_cell_option(:idle_close_after_ms, v) when is_nil(v) or (is_integer(v) and v > 0),
    do: :ok

  def check_cell_option(:idle_close_after_ms, _),
    do: {:error, ":awake :idle_close_after_ms must be nil or a positive integer"}

  def check_cell_option(:idle_gc, v) when is_boolean(v), do: :ok
  def check_cell_option(:idle_gc, _), do: {:error, ":awake :idle_gc must be true or false"}
  def check_cell_option(:track_bytes, v) when is_boolean(v), do: :ok

  def check_cell_option(:track_bytes, _),
    do: {:error, ":awake :track_bytes must be true or false"}

  def check_cell_option(:cleanup_after_ms, v) when is_integer(v) and v > 0, do: :ok

  def check_cell_option(:cleanup_after_ms, _),
    do: {:error, ":feed :cleanup_after_ms must be a positive integer"}

  def check_cell_option(:lookaside_bytes, nil), do: :ok

  def check_cell_option(:lookaside_bytes, v) do
    # Alone, a size is checked as for a pair; the pair is checked when merged.
    case lookaside_error(v, 1) do
      nil -> :ok
      message -> {:error, message}
    end
  end

  def check_cell_option(:lookaside_count, v) when is_nil(v) or (is_integer(v) and v >= 0),
    do: :ok

  def check_cell_option(:lookaside_count, _),
    do: {:error, ":awake :lookaside_count must be nil or a non-negative integer"}

  def check_cell_option(:idle_timeout_ms, v) when is_integer(v) and v > 0, do: :ok

  def check_cell_option(:idle_timeout_ms, _),
    do: {:error, ":idle_timeout_ms must be a positive integer"}

  def check_cell_option(:locking_mode, v) when v in @locking_modes, do: :ok

  def check_cell_option(:locking_mode, _),
    do: {:error, ":sql :locking_mode must be one of #{inspect(@locking_modes)}"}

  def check_cell_option(:lazy_restore_mode, v) when v in [:ranged, :whole], do: :ok

  def check_cell_option(:lazy_restore_mode, _),
    do: {:error, ":lazy_restore_mode must be :ranged or :whole"}

  # Statements of callers run on the dirty IO schedulers, which the commits of
  # the node share; the default leaves two for them. With few schedulers it
  # keeps two slots: a write's statements hold slots too, so one slot refused
  # reads while a scheduler was free.
  defp sql(opts, op_timeout, feed, lazy_restore) do
    opts = if Keyword.keyword?(opts), do: opts, else: Validate.bad!(":sql must be a keyword list")
    {orphans, opts} = Keyword.pop(opts, :orphan_frames, :stop)

    unless orphans in @orphan_frames,
      do: Validate.bad!(":sql orphan_frames must be one of #{inspect(@orphan_frames)}")

    {locking, opts} = Keyword.pop(opts, :locking_mode, :normal)
    locking_mode!(locking, feed, lazy_restore)

    :sql
    |> Validate.options!(
      opts,
      [
        statement_timeout_ms: op_timeout,
        max_concurrent_statements:
          default_statement_slots(:erlang.system_info(:dirty_io_schedulers))
      ] ++
        @sql_defaults
    )
    |> Map.put(:orphan_frames, orphans)
    |> Map.put(:locking_mode, locking)
  end

  # An exclusive connection keeps SQLite's lock on the file for its life, so
  # every second connection that honours SQLite's locks gets `SQLITE_BUSY`
  # (the feed's sender reader), and any descriptor of the file that is closed
  # drops the lock (the file a lazy restore fills).
  defp locking_mode!(mode, _feed, _lazy) when mode not in @locking_modes,
    do: Validate.bad!(":sql locking_mode must be one of #{inspect(@locking_modes)}")

  defp locking_mode!(:exclusive, %{hand_over: :sender}, _lazy),
    do: Validate.bad!(":sql locking_mode: :exclusive does not work with feed hand_over: :sender")

  defp locking_mode!(:exclusive, _feed, lazy) when lazy != nil,
    do: Validate.bad!(":sql locking_mode: :exclusive needs lazy_restore: false")

  defp locking_mode!(_mode, _feed, _lazy), do: :ok

  # Closing the connection of an idle cell drops the lock an exclusive
  # connection keeps for its life (and the cell would be open to every other
  # process meanwhile), so the two do not go together.
  defp no_close_with_exclusive!(%{idle_close_after_ms: close}, %{locking_mode: :exclusive})
       when close != nil,
       do:
         Validate.bad!(
           ":awake :idle_close_after_ms does not work with :sql locking_mode: :exclusive"
         )

  defp no_close_with_exclusive!(_awake, _sql), do: :ok

  # `max_bytes: nil` (the default) leaves the memory of the awake cells
  # unbounded; `max_wake_queue: nil` is four times `max_wakes`. `track_bytes`
  # measures the memory of each cell for `Alambique.cells/2`; a budget measures
  # it whatever its value.
  defp awake!(opts, idle_timeout_ms) do
    own_keys = Keyword.keys(@awake_own)

    opts =
      Validate.checked_keyword!(
        :awake,
        opts,
        Enum.uniq(own_keys ++ Keyword.keys(@awake_defaults))
      )

    {given, rest} = Keyword.split(opts, own_keys)
    own = Keyword.merge(@awake_own, given)
    check_awake_own!(own)

    awake =
      Validate.options!(:awake, rest, Keyword.delete(@awake_defaults, :cache_kib))
      |> Map.put(:cache_kib, own[:cache_kib])

    idle_after = own[:idle_cache_after_ms]
    close_after = own[:idle_close_after_ms]
    check_cell_option!(:idle_cache_after_ms, idle_after)
    idle_cache!(awake, idle_after, own[:idle_cache_kib], idle_timeout_ms)
    check_cell_option!(:idle_close_after_ms, close_after)
    idle_close!(close_after, idle_after, idle_timeout_ms)

    limits =
      Keyword.take(own, [
        :cell_cache_kib_max,
        :cell_idle_timeout_ms_min,
        :cell_idle_timeout_ms_max
      ])

    limits!(awake, limits, idle_timeout_ms, own[:max_bytes])

    awake
    |> Map.merge(Map.new(own))
    |> Map.put(:max_wake_queue, own[:max_wake_queue] || 4 * awake.max_wakes)
  end

  defp check_awake_own!(own) do
    lookaside!(own[:lookaside_bytes], own[:lookaside_count])
    check_cell_option!(:idle_cache_kib, own[:idle_cache_kib])
    check_cell_option!(:idle_gc, own[:idle_gc])

    unless is_boolean(own[:track_bytes]),
      do: Validate.bad!(":awake :track_bytes must be true or false")

    nil_or_pos!(Keyword.take(own, [:max_bytes, :max_wake_queue]), ":awake")
    check_cell_option!(:cache_kib, own[:cache_kib])
  end

  # The limits a cell's own options are clamped to (`nil`: none). The node's
  # own values must be inside them, so the fallback is always within limits,
  # and a cache limit must fit the memory budget.
  defp limits!(awake, limits, idle_timeout_ms, max_bytes) do
    nil_or_pos!(limits, ":awake")

    kib_max = limits[:cell_cache_kib_max]
    idle_min = limits[:cell_idle_timeout_ms_min]
    idle_max = limits[:cell_idle_timeout_ms_max]

    if above?(awake.cache_kib, kib_max),
      do: Validate.bad!(":awake :cache_kib must not exceed :cell_cache_kib_max")

    if kib_max && above?(kib_max * 1024, max_bytes),
      do: Validate.bad!(":awake :cell_cache_kib_max must fit in :max_bytes")

    if above?(idle_min, idle_max),
      do:
        Validate.bad!(
          ":awake :cell_idle_timeout_ms_min must not exceed :cell_idle_timeout_ms_max"
        )

    if above?(idle_min, idle_timeout_ms) or above?(idle_timeout_ms, idle_max),
      do:
        Validate.bad!(":idle_timeout_ms must be within :awake :cell_idle_timeout_ms_min and _max")

    :ok
  end

  # Every value of the keyword list is `nil` or a positive integer.
  defp nil_or_pos!(values, label) do
    for {key, value} <- values,
        not (is_nil(value) or (is_integer(value) and value > 0)),
        do: Validate.bad!("#{label} #{inspect(key)} must be nil or a positive integer")

    :ok
  end

  # `a > b` where `nil` is no bound.
  defp above?(nil, _b), do: false
  defp above?(_a, nil), do: false
  defp above?(a, b), do: a > b

  # The default is 512 bytes by 16 slots. Both `nil` leave SQLite's own
  # lookaside memory (1200 bytes by 40 slots) on every connection. Otherwise
  # both are set: `0` in either gives none; else the slot size is a multiple of
  # 8 above 8 and the memory of one connection is bounded.
  defp lookaside!(bytes, count) do
    if message = lookaside_error(bytes, count), do: Validate.bad!(message)
    :ok
  end

  defp lookaside_ints?(bytes, count),
    do: is_integer(bytes) and is_integer(count) and bytes >= 0 and count >= 0

  defp lookaside_size_error(bytes, count) do
    cond do
      not (bytes > 8 and rem(bytes, 8) == 0 and bytes <= @lookaside_max_slot) ->
        ":awake :lookaside_bytes must be 0 or a multiple of 8 from 16 up to #{@lookaside_max_slot}"

      bytes * count > @lookaside_max_bytes ->
        ":awake :lookaside_bytes times :lookaside_count must not exceed #{@lookaside_max_bytes}"

      true ->
        nil
    end
  end

  # `:cell_options` has one internal form, `{module, function, extra_args}`;
  # the function receives the cell id first.
  defp cell_options!(nil), do: nil

  defp cell_options!({module, function}) when is_atom(module) and is_atom(function),
    do: cell_options!({module, function, []})

  defp cell_options!({module, function, args} = mfa)
       when is_atom(module) and is_atom(function) and is_list(args) do
    arity = 1 + length(args)

    unless Code.ensure_loaded?(module) and function_exported?(module, function, arity),
      do: Validate.bad!(":cell_options #{inspect(module)}.#{function}/#{arity} must be exported")

    mfa
  end

  defp cell_options!(_),
    do:
      Validate.bad!(
        ":cell_options must be nil, {module, function} or {module, function, extra_args}"
      )

  defp check_cell_option!(key, value) do
    with {:error, message} <- check_cell_option(key, value), do: Validate.bad!(message)
  end

  # `idle_cache_after_ms: nil` (the default) keeps the full page cache until the
  # cell hibernates; a value that is not below `idle_timeout_ms` would never
  # shrink it.
  defp idle_cache!(_awake, nil, _kib, _idle_timeout_ms), do: :ok

  defp idle_cache!(awake, after_ms, kib, idle_timeout_ms) do
    if after_ms >= idle_timeout_ms,
      do: Validate.bad!(":awake :idle_cache_after_ms must be less than :idle_timeout_ms")

    if kib >= awake.cache_kib,
      do: Validate.bad!(":awake :idle_cache_kib must be less than :cache_kib")

    :ok
  end

  # `idle_close_after_ms: nil` (the default) keeps the connection open until
  # the cell hibernates; the close comes after the shrink and before the
  # hibernation.
  defp idle_close!(nil, _idle_after, _idle_timeout_ms), do: :ok

  defp idle_close!(after_ms, idle_after, idle_timeout_ms) do
    if after_ms >= idle_timeout_ms,
      do: Validate.bad!(":awake :idle_close_after_ms must be less than :idle_timeout_ms")

    if idle_after && after_ms <= idle_after,
      do: Validate.bad!(":awake :idle_close_after_ms must be greater than :idle_cache_after_ms")

    :ok
  end
end
