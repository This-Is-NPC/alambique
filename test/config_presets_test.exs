defmodule Alambique.ConfigPresetsTest do
  @moduledoc "Presets, memory/disk budget derivation, precedence, and conflict validation."
  use ExUnit.Case, async: true

  alias Alambique.Config
  alias Alambique.Config.Presets

  defp base(opts \\ []) do
    Keyword.merge(
      [
        name: :config_presets,
        store: {AlambiqueTestkit.MemoryStore, nil},
        data_dir: "/tmp/config-presets",
        node_id: "config-presets"
      ],
      opts
    )
  end

  describe "default behavior without presets or budgets" do
    test "omitting preset and budgets preserves existing defaults exactly" do
      omitted = Config.build(base())

      explicit_nil =
        Config.build(base(preset: nil, memory_budget_bytes: nil, disk_budget_bytes: nil))

      assert Map.delete(explicit_nil, :incarnation) == Map.delete(omitted, :incarnation)
      assert omitted.preset == nil
      assert omitted.memory_budget_bytes == nil
      assert omitted.disk_budget_bytes == nil
      assert omitted.idle_timeout_ms == 300_000
      assert omitted.pipeline_depth == 8
      assert omitted.awake.cache_kib == 512
      assert omitted.awake.idle_cache_after_ms == nil
      assert omitted.awake.idle_close_after_ms == nil
      assert omitted.awake.idle_cache_kib == 64
      assert omitted.awake.max_cells == 20_000
      assert omitted.awake.max_wakes == 256
      assert omitted.awake.max_bytes == nil
      assert omitted.lazy_restore.mode == :ranged
      assert omitted.local_cache.max_bytes == 21_474_836_480
      assert omitted.wal.checkpoint_bytes == 67_108_864
      assert omitted.wal.max_bytes == nil
    end
  end

  describe "presets" do
    test "lists the supported preset names" do
      assert Presets.names() == [:high_density, :low_latency, :low_memory]
    end

    test ":high_density tunes for many cells per node" do
      config = Config.build(base(preset: :high_density))

      assert config.preset == :high_density
      assert config.idle_timeout_ms == 60_000
      assert config.pipeline_depth == 8
      assert config.lazy_restore.mode == :ranged

      assert %{
               cache_kib: 256,
               idle_cache_after_ms: 15_000,
               idle_cache_kib: 32,
               idle_close_after_ms: 45_000,
               idle_gc: true,
               max_cells: 20_000,
               max_wakes: 256
             } = config.awake
    end

    test ":low_latency tunes for hot and latency-sensitive cells" do
      config = Config.build(base(preset: :low_latency))

      assert config.preset == :low_latency
      assert config.idle_timeout_ms == 600_000
      assert config.pipeline_depth == 12
      assert config.lazy_restore == nil

      assert %{
               cache_kib: 2_048,
               idle_cache_after_ms: nil,
               idle_close_after_ms: nil
             } = config.awake

      # Compatible with exclusive locking because lazy_restore and idle_close_after_ms are off.
      exclusive = Config.build(base(preset: :low_latency, sql: [locking_mode: :exclusive]))
      assert exclusive.sql.locking_mode == :exclusive
    end

    test ":low_memory tunes for constrained RAM nodes" do
      config = Config.build(base(preset: :low_memory))

      assert config.preset == :low_memory
      assert config.idle_timeout_ms == 30_000
      assert config.lazy_restore.mode == :ranged

      assert %{
               cache_kib: 128,
               idle_cache_after_ms: 5_000,
               idle_cache_kib: 16,
               idle_close_after_ms: 15_000,
               idle_gc: true,
               max_cells: 2_000,
               max_wakes: 32,
               max_wake_queue: 128
             } = config.awake
    end

    test "rejects unknown or invalid preset values" do
      for bad <- [:turbo, :default, "high_density", false, true, 1, []] do
        error =
          assert_raise ArgumentError, fn ->
            Config.build(base(preset: bad))
          end

        assert error.message =~ ":preset must be nil or one of"
        assert error.message =~ ":high_density"
      end
    end
  end

  describe "memory_budget_bytes" do
    test "derives coherent awake bounds from the memory budget" do
      budget = 512 * 1024 * 1024
      config = Config.build(base(memory_budget_bytes: budget))

      assert config.memory_budget_bytes == budget
      assert config.awake.max_bytes == 375_809_638
      assert config.awake.max_cells == 716
      assert config.awake.max_wakes == 32
      assert config.awake.max_wake_queue == 128
    end

    test "caps max_cells and max_wakes on large budgets and floors at 1 on tiny budgets" do
      large = Config.build(base(memory_budget_bytes: 32 * 1_073_741_824))
      assert large.awake.max_bytes == 24_051_816_857
      assert large.awake.max_cells == 20_000
      assert large.awake.max_wakes == 256

      tiny = Config.build(base(memory_budget_bytes: 1))
      assert tiny.awake.max_bytes == 1
      assert tiny.awake.max_cells == 1
      assert tiny.awake.max_wakes == 1
    end

    test "rejects non-positive or non-integer memory budgets" do
      for bad <- [0, -1, 1.5, "512MB", :large, false] do
        assert_raise ArgumentError,
                     ~r/:memory_budget_bytes must be nil or a positive integer/,
                     fn ->
                       Config.build(base(memory_budget_bytes: bad))
                     end
      end
    end
  end

  describe "disk_budget_bytes" do
    test "derives local_cache and wal bounds from the disk budget" do
      budget = 1_073_741_824
      config = Config.build(base(disk_budget_bytes: budget))

      assert config.disk_budget_bytes == budget
      assert config.local_cache.max_bytes == 751_619_276
      assert config.wal.max_bytes == 214_748_364
      assert config.wal.checkpoint_bytes == 53_687_091
    end

    test "caps wal.checkpoint_bytes at 64 MiB on large budgets and floors at 1 on tiny budgets" do
      large = Config.build(base(disk_budget_bytes: 10 * 1_073_741_824))
      assert large.local_cache.max_bytes == 7_516_192_768
      assert large.wal.max_bytes == 2_147_483_648
      assert large.wal.checkpoint_bytes == 67_108_864

      tiny = Config.build(base(disk_budget_bytes: 1))
      assert tiny.local_cache.max_bytes == 1
      assert tiny.wal.max_bytes == 1
      assert tiny.wal.checkpoint_bytes == 1
    end

    test "rejects non-positive or non-integer disk budgets" do
      for bad <- [0, -1, 1.5, "10GB", :big, false] do
        assert_raise ArgumentError,
                     ~r/:disk_budget_bytes must be nil or a positive integer/,
                     fn ->
                       Config.build(base(disk_budget_bytes: bad))
                     end
      end
    end
  end

  describe "precedence and deep merging" do
    test "explicit sub-options deep-merge over preset defaults" do
      config = Config.build(base(preset: :high_density, awake: [cache_kib: 1_024]))

      assert %{
               cache_kib: 1_024,
               idle_cache_after_ms: 15_000,
               idle_cache_kib: 32,
               idle_close_after_ms: 45_000,
               idle_gc: true
             } = config.awake

      assert Config.build(base(preset: :high_density, awake: [])).awake.cache_kib == 256
    end

    test "budget overrides preset and explicit options override budget" do
      config =
        Config.build(
          base(
            preset: :low_memory,
            memory_budget_bytes: 1_073_741_824,
            disk_budget_bytes: 1_073_741_824,
            awake: [max_wakes: 16],
            wal: [checkpoint_bytes: 8_388_608]
          )
        )

      # From preset
      assert config.idle_timeout_ms == 30_000
      assert config.awake.cache_kib == 128
      assert config.awake.idle_cache_after_ms == 5_000
      assert config.awake.idle_cache_kib == 16
      assert config.awake.idle_close_after_ms == 15_000

      # From budget (overriding preset's max_cells: 2_000)
      assert config.awake.max_bytes == 751_619_276
      assert config.awake.max_cells == 1_433
      assert config.local_cache.max_bytes == 751_619_276
      assert config.wal.max_bytes == 214_748_364

      # From explicit caller options (overriding budget and preset)
      assert config.awake.max_wakes == 16
      assert config.awake.max_wake_queue == 64
      assert config.wal.checkpoint_bytes == 8_388_608
    end

    test "explicit false or nil disables preset and budget defaults cleanly" do
      off_lazy = Config.build(base(preset: :high_density, lazy_restore: false))
      assert off_lazy.lazy_restore == nil

      on_lazy = Config.build(base(preset: :low_latency, lazy_restore: [min_bytes: 0]))
      assert %{min_bytes: 0, mode: :ranged} = on_lazy.lazy_restore

      merged_lazy = Config.build(base(preset: :high_density, lazy_restore: [min_bytes: 0]))
      assert %{min_bytes: 0, mode: :ranged} = merged_lazy.lazy_restore

      unbounded =
        Config.build(
          base(
            memory_budget_bytes: 512 * 1024 * 1024,
            disk_budget_bytes: 1_073_741_824,
            awake: [max_bytes: nil],
            local_cache: false,
            wal: [max_bytes: nil]
          )
        )

      assert unbounded.awake.max_bytes == nil
      assert unbounded.awake.max_cells == 716
      assert unbounded.local_cache == nil
      assert unbounded.wal.max_bytes == nil
      assert unbounded.wal.checkpoint_bytes == 53_687_091
    end
  end

  describe "cross-option conflict validation" do
    test "runs on merged preset and explicit options" do
      assert_raise ArgumentError, ~r/locking_mode: :exclusive needs lazy_restore: false/, fn ->
        Config.build(base(preset: :high_density, sql: [locking_mode: :exclusive]))
      end

      assert_raise ArgumentError,
                   ~r/idle_close_after_ms does not work with :sql locking_mode: :exclusive/,
                   fn ->
                     Config.build(
                       base(
                         preset: :high_density,
                         lazy_restore: false,
                         sql: [locking_mode: :exclusive]
                       )
                     )
                   end

      compatible =
        Config.build(
          base(
            preset: :high_density,
            lazy_restore: false,
            awake: [idle_close_after_ms: nil],
            sql: [locking_mode: :exclusive]
          )
        )

      assert compatible.sql.locking_mode == :exclusive
      assert compatible.awake.cache_kib == 256
      assert compatible.awake.idle_cache_after_ms == 15_000
      assert compatible.awake.idle_close_after_ms == nil
    end

    test "rejects idle timeout, cache shrink, and budget conflicts after merge" do
      assert_raise ArgumentError,
                   ~r/:idle_cache_after_ms must be less than :idle_timeout_ms/,
                   fn ->
                     Config.build(base(preset: :high_density, idle_timeout_ms: 10_000))
                   end

      assert_raise ArgumentError,
                   ~r/:idle_close_after_ms must be less than :idle_timeout_ms/,
                   fn ->
                     Config.build(base(preset: :low_memory, idle_timeout_ms: 10_000))
                   end

      assert_raise ArgumentError, ~r/:idle_cache_kib must be less than :cache_kib/, fn ->
        Config.build(base(preset: :high_density, awake: [idle_cache_kib: 256]))
      end

      assert_raise ArgumentError, ~r/:cell_cache_kib_max must fit in :max_bytes/, fn ->
        Config.build(base(memory_budget_bytes: 1_000_000, awake: [cell_cache_kib_max: 1_024]))
      end

      assert_raise ArgumentError, ~r/:awake must be false or a keyword list/, fn ->
        Config.build(base(preset: :high_density, awake: :invalid))
      end
    end
  end
end
