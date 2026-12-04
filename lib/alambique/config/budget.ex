defmodule Alambique.Config.Budget do
  @moduledoc false
  # Validation and derivation of option defaults from top-level node resource
  # budgets (`:memory_budget_bytes` and `:disk_budget_bytes`).

  alias Alambique.Config.Validate

  # Memory budget splits: 70% for awake SQLite connections and cell state,
  # leaving 30% headroom for BEAM runtime, restore buffers, and GC spikes.
  @awake_memory_percent 70
  @bytes_per_cell 524_288
  @bytes_per_wake 16_777_216
  @max_cells_cap 20_000
  @max_wakes_cap 256

  # Disk budget splits: 70% for the hibernated local cache and 20% for active
  # WAL files, leaving 10% headroom for active databases and temporary files.
  @local_cache_disk_percent 70
  @wal_disk_percent 20
  @wal_checkpoint_cap 67_108_864
  @wal_checkpoint_divisor 4

  @doc false
  @spec derive!(keyword) :: keyword
  def derive!(opts) do
    memory = budget!(opts, :memory_budget_bytes)
    disk = budget!(opts, :disk_budget_bytes)
    memory_opts(memory) ++ disk_opts(disk)
  end

  defp budget!(opts, key) do
    case Keyword.get(opts, key) do
      nil -> nil
      value when is_integer(value) and value > 0 -> value
      _ -> Validate.bad!("#{inspect(key)} must be nil or a positive integer")
    end
  end

  defp memory_opts(nil), do: []

  defp memory_opts(bytes) do
    max_bytes = max(div(bytes * @awake_memory_percent, 100), 1)
    max_cells = clamp(div(max_bytes, @bytes_per_cell), 1, @max_cells_cap)
    max_wakes = clamp(div(bytes, @bytes_per_wake), 1, min(@max_wakes_cap, max_cells))

    [awake: [max_bytes: max_bytes, max_cells: max_cells, max_wakes: max_wakes]]
  end

  defp disk_opts(nil), do: []

  defp disk_opts(bytes) do
    local_cache_max = max(div(bytes * @local_cache_disk_percent, 100), 1)
    wal_max = max(div(bytes * @wal_disk_percent, 100), 1)
    wal_checkpoint = clamp(div(wal_max, @wal_checkpoint_divisor), 1, @wal_checkpoint_cap)

    [
      local_cache: [max_bytes: local_cache_max],
      wal: [max_bytes: wal_max, checkpoint_bytes: wal_checkpoint]
    ]
  end

  defp clamp(value, lower, upper), do: value |> max(lower) |> min(upper)
end
