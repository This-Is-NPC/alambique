defmodule Alambique.Config.Validate do
  @moduledoc false
  # Shared option validation helpers used by `Alambique.Config` and its domain
  # option modules.

  @doc false
  @spec bad!(String.t()) :: no_return
  def bad!(message), do: raise(ArgumentError, "invalid Alambique options: #{message}")

  @doc false
  @spec checked_keyword!(atom, term, [atom]) :: keyword
  def checked_keyword!(name, opts, known) do
    unless Keyword.keyword?(opts), do: bad!(":#{name} must be false or a keyword list")

    case Keyword.keys(opts) -- known do
      [] -> opts
      unknown -> bad!("unknown #{inspect(name)} options #{inspect(unknown)}")
    end
  end

  @doc false
  @spec options!(atom, term, keyword) :: map
  def options!(name, opts, defaults) do
    opts = checked_keyword!(name, opts, Keyword.keys(defaults))
    merged = Keyword.merge(defaults, opts)

    for {key, value} <- merged,
        not (is_integer(value) and value > 0),
        do: bad!(":#{name} #{inspect(key)} must be a positive integer")

    Map.new(merged)
  end

  @doc false
  @spec pos_int!(keyword, atom) :: pos_integer
  def pos_int!(opts, key) do
    value = opts[key]
    unless is_integer(value) and value > 0, do: bad!("#{inspect(key)} must be a positive integer")
    value
  end

  @doc false
  @spec bool!(keyword, atom) :: boolean
  def bool!(opts, key) do
    value = opts[key]
    unless is_boolean(value), do: bad!("#{inspect(key)} must be true or false")
    value
  end

  # The timeout of a callback the cell waits for: a positive integer; `nil` is
  # one second, or less where the renewal interval is shorter. When `waited?`
  # a given value must be below that interval.
  @doc false
  @spec callback_timeout!(atom, term, boolean, pos_integer, number) :: pos_integer
  def callback_timeout!(name, given, waited?, ttl, jitter) do
    floor = renew_floor(ttl, jitter)

    case given do
      nil ->
        max(min(1_000, floor - 1), 1)

      ms when is_integer(ms) and ms > 0 ->
        if waited? and ms >= floor,
          do: bad!(":#{name} must be less than the lease renewal interval")

        ms

      _ ->
        bad!(":#{name} must be a positive integer")
    end
  end

  # The shortest interval `Cell.renew_interval/1` can give: a callback that
  # the cell waits for must end before it.
  defp renew_floor(ttl, jitter) do
    base = div(ttl, 3)
    base - trunc(base * jitter)
  end
end
