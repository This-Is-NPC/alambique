defmodule Alambique.Config.Presets do
  @moduledoc false
  # Opinionated option presets applied above the base defaults and below
  # budget-derived and explicit caller options.

  alias Alambique.Config.Validate

  @type name :: :high_density | :low_latency | :low_memory

  @names [:high_density, :low_latency, :low_memory]

  @high_density [
    idle_timeout_ms: 60_000,
    awake: [
      cache_kib: 256,
      idle_cache_after_ms: 15_000,
      idle_cache_kib: 32,
      idle_close_after_ms: 45_000,
      idle_gc: true
    ],
    lazy_restore: [mode: :ranged]
  ]

  @low_latency [
    idle_timeout_ms: 600_000,
    awake: [
      cache_kib: 2_048,
      idle_cache_after_ms: nil,
      idle_close_after_ms: nil
    ],
    pipeline_depth: 12,
    lazy_restore: false
  ]

  @low_memory [
    idle_timeout_ms: 30_000,
    awake: [
      cache_kib: 128,
      idle_cache_after_ms: 5_000,
      idle_cache_kib: 16,
      idle_close_after_ms: 15_000,
      idle_gc: true,
      max_cells: 2_000,
      max_wakes: 32
    ],
    lazy_restore: [mode: :ranged]
  ]

  @doc false
  @spec names() :: [name]
  def names, do: @names

  @doc false
  @spec options!(term) :: keyword
  def options!(nil), do: []
  def options!(:high_density), do: @high_density
  def options!(:low_latency), do: @low_latency
  def options!(:low_memory), do: @low_memory

  def options!(other) do
    Validate.bad!(":preset must be nil or one of #{inspect(@names)}, got #{inspect(other)}")
  end
end
