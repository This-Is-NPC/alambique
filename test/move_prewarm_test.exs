defmodule Alambique.MovePrewarmTest do
  @moduledoc """
  Two-phase cell move with preparatory tail compaction (`pre_compact:`) and
  target local-cache pre-warming with delta catch-up (`pre_warm:`).
  """
  use ExUnit.Case, async: false

  import Alambique.CellHelpers

  alias Alambique.{Cell, ClusterFuns, Compaction, Config, Membership}
  alias Alambique.Cell.{Local, LocalCache, Move}
  alias Alambique.Compaction.Plan
  alias Alambique.Replication.Keys
  alias AlambiqueTestkit.{Cluster, MemoryStore}

  @schema [{1, "CREATE TABLE log (id INTEGER PRIMARY KEY AUTOINCREMENT, n INTEGER NOT NULL)"}]
  @idle_compactor [interval_ms: 3_600_000, max_age_ms: 3_600_000]

  describe "move option validation" do
    setup do
      ctx = setup_store()
      inst = start_instance(ctx, migrations: @schema, retention: false)
      {:ok, Map.put(ctx, :inst, inst)}
    end

    test "rejects invalid pre_warm, pre_compact, pre_warm_timeout_ms and release_deadline_ms",
         ctx do
      cell = unique_cell()

      for bad <- [:yes, 1, nil, "true"] do
        assert_raise ArgumentError, ~r/pre_warm/, fn ->
          Alambique.move(ctx.inst, cell, node(), pre_warm: bad)
        end

        assert_raise ArgumentError, ~r/pre_compact/, fn ->
          Alambique.move(ctx.inst, cell, node(), pre_compact: bad)
        end
      end

      for bad <- [0, -10, 1.5, :infinity, "500"] do
        assert_raise ArgumentError, ~r/pre_warm_timeout_ms/, fn ->
          Alambique.move(ctx.inst, cell, node(), pre_warm_timeout_ms: bad)
        end
      end

      for bad <- [-1, :infinity, "100"] do
        assert_raise ArgumentError, ~r/release_deadline_ms/, fn ->
          Alambique.move(ctx.inst, cell, node(), release_deadline_ms: bad)
        end
      end
    end

    test "rejects invalid cell id and unknown target node", ctx do
      assert {:error, :invalid_cell_id} = Alambique.move(ctx.inst, "bad/id", node())
      assert {:error, :unknown_node} = Alambique.move(ctx.inst, unique_cell(), :nobody@nowhere)
    end
  end

  describe "LocalCache prewarm and delta catch-up" do
    setup do
      setup_store()
    end

    defp insert_rows(inst, cell, range) do
      for n <- range do
        {:ok, _} = Alambique.execute(inst, cell, "INSERT INTO log (n) VALUES (?)", [n])
      end
    end

    test "prewarm hydrates a cold cache without taking a lease, then replays delta segments",
         ctx do
      capture([[:alambique, :cell, :wake]])
      writer = start_instance(ctx, migrations: @schema, retention: false, compaction: false)
      target = start_instance(ctx, migrations: @schema, retention: false, compaction: false)
      cell = unique_cell()

      insert_rows(writer, cell, 1..5)
      target_cfg = Config.fetch!(target)
      target_ctx = repl_ctx(target, cell)

      refute File.exists?(Local.db_path(target_cfg, cell))

      # Phase 1b pre-warm populates target's LocalCache while writer still owns the cell.
      assert {:ok, %{mode: :restore, txid: tx1, segments: segs1}} =
               LocalCache.prewarm(target_cfg, target_ctx, cell)

      assert tx1 >= 5
      assert segs1 >= 5
      assert %{txid: ^tx1} = Local.read(Local.db_path(target_cfg, cell))
      assert Cell.whereis(target_cfg, cell) == nil
      assert {:ok, _} = Alambique.owner(writer, cell)

      # Repeating pre-warm when nothing changed is a cache hit.
      assert {:ok, %{mode: :hit, txid: ^tx1, segments: 0}} =
               LocalCache.prewarm(target_cfg, target_ctx, cell)

      assert {:ok, %{mode: :hit, txid: ^tx1, segments: 0}} =
               LocalCache.catch_up(target_cfg, target_ctx, cell)

      # Writer commits 3 more rows while still serving traffic.
      insert_rows(writer, cell, 6..8)

      # Delta catch-up replays only the 3 new segments, not the whole history.
      assert {:ok, %{mode: :delta, txid: tx2, segments: 3}} =
               LocalCache.catch_up(target_cfg, target_ctx, cell)

      assert tx2 == tx1 + 3
      assert %{txid: ^tx2} = Local.read(Local.db_path(target_cfg, cell))

      # After writer hibernates, target wakes directly from its pre-warmed local file.
      assert :ok = Alambique.hibernate(writer, cell)

      assert {:ok, %{rows: [[8]]}} =
               Alambique.query(target, cell, "SELECT count(*) FROM log", [])

      assert {_, %{source: :local, requests: reqs}} =
               await_event([:alambique, :cell, :wake], cell, 5_000, fn meta ->
                 meta.txid == tx2 + 1
               end)

      # A :local wake reads only the head's edges (1-2 range GETs), not the 8+ segments.
      assert Map.get(reqs, {:get, :segment}, 0) <= 2

      # Pre-warm and catch-up on an already-awake cell leave it untouched.
      assert {:ok, %{mode: :awake, txid: 0, segments: 0}} =
               LocalCache.prewarm(target_cfg, target_ctx, cell)

      assert {:ok, %{mode: :awake, txid: 0, segments: 0}} =
               LocalCache.catch_up(target_cfg, target_ctx, cell)
    end

    test "handles empty cells, cold catch-up skip, snapshot fallback and stale marker fallback",
         ctx do
      writer = start_instance(ctx, migrations: @schema, retention: false, compaction: false)
      target = start_instance(ctx, migrations: @schema, retention: false, compaction: false)
      target_cfg = Config.fetch!(target)

      empty_cell = unique_cell()
      empty_ctx = repl_ctx(target, empty_cell)

      assert {:ok, %{mode: :empty, txid: 0, segments: 0}} =
               LocalCache.prewarm(target_cfg, empty_ctx, empty_cell)

      assert {:ok, %{mode: :skip, txid: 0, segments: 0}} =
               LocalCache.catch_up(target_cfg, empty_ctx, empty_cell)

      # Populate a cell, pre-warm it, then create a newer snapshot in the store.
      cell = unique_cell()
      insert_rows(writer, cell, 1..4)
      target_ctx = repl_ctx(target, cell)

      assert {:ok, %{mode: :restore, txid: tx1}} =
               LocalCache.prewarm(target_cfg, target_ctx, cell)

      insert_rows(writer, cell, 5..8)

      assert {:ok, %{snapshot: snap}} =
               Compaction.run(target_ctx, cell, snapshot_interval_txids: 1)

      assert is_integer(snap) and snap > tx1

      # catch_up skips when a newer snapshot exists; prewarm falls back to full restore.
      assert {:ok, %{mode: :skip, txid: 0, segments: 0}} =
               LocalCache.catch_up(target_cfg, target_ctx, cell)

      assert {:ok, %{mode: :restore, txid: ^snap}} =
               LocalCache.prewarm(target_cfg, target_ctx, cell)

      # Corrupted marker checksum forces prewarm to fall back cleanly to full restore.
      db_path = Local.db_path(target_cfg, cell)
      marker = Local.read(db_path)
      :ok = Local.mark(db_path, marker.txid, marker.checksum + 1, marker.page_size)

      assert {:ok, %{mode: :restore, txid: ^snap}} =
               LocalCache.prewarm(target_cfg, target_ctx, cell)

      assert Local.read(db_path).checksum == marker.checksum
    end

    test "prewarm times out cleanly and removes staging work directories", ctx do
      writer = start_instance(ctx, migrations: @schema, retention: false, compaction: false)
      target = start_instance(ctx, migrations: @schema, retention: false, compaction: false)
      cell = unique_cell()
      insert_rows(writer, cell, 1..3)

      target_cfg = Config.fetch!(target)
      target_ctx = repl_ctx(target, cell)

      fault = MemoryStore.inject(ctx.store_config, kind: :latency, ms: 500, times: :infinity)

      try do
        assert {:error, :timeout} =
                 LocalCache.prewarm(target_cfg, target_ctx, cell, timeout_ms: 80)
      after
        MemoryStore.remove(ctx.store_config, fault)
      end

      work_dir = Path.join(target_cfg.data_dir, "work")
      leftovers = if File.exists?(work_dir), do: File.ls!(work_dir), else: []
      assert leftovers == []
    end

    test "prewarm_local refuses stopped and draining instances", ctx do
      inst = start_instance(ctx, migrations: @schema, retention: false)
      cell = unique_cell()

      assert {:error, :draining} = Move.prewarm_local(:nonexistent_instance_prewarm, cell, 1_000)

      assert {:ok, _} = Alambique.drain(inst)
      assert {:error, :draining} = Move.prewarm_local(inst, cell, 1_000)
    end
  end

  describe "local move with pre-warm and pre-compact" do
    setup do
      setup_store()
    end

    defp tail_length(ctx, cell) do
      prefix = Keys.files_prefix("cells-test", cell)
      {:ok, keys, nil} = MemoryStore.list(ctx.store_config, prefix, nil, 100_000)
      {segments, snapshots} = Keys.parse("cells-test", cell, keys)
      from = snapshots |> List.last() |> then(&((&1 && &1.txid) || 0))
      segments |> Plan.index() |> Plan.chain(from) |> Enum.count(&(&1.level == 0))
    end

    test "local move with pre_warm: true wakes from local cache vs pre_warm: false from restore",
         ctx do
      capture([[:alambique, :cell, :wake]])
      inst = start_instance(ctx, migrations: @schema, retention: false, compaction: false)
      config = Config.fetch!(inst)

      for {pre_warm, expected_source} <- [{true, :local}, {false, :restore}] do
        cell = unique_cell()
        assert {:ok, _} = Alambique.execute(inst, cell, "INSERT INTO log (n) VALUES (42)")
        assert :ok = Alambique.hibernate(inst, cell)
        _ = await_event([:alambique, :cell, :wake], cell)

        # Evict local cache so the target starts cold.
        _ = File.rm_rf!(Local.dir(config, cell))
        refute File.exists?(Local.db_path(config, cell))

        assert {:ok, me} =
                 Alambique.move(inst, cell, node(), pre_warm: pre_warm, pre_compact: false)

        assert me == node()

        assert {_, %{source: ^expected_source}} = await_event([:alambique, :cell, :wake], cell)
        assert {:ok, %{rows: [[42]]}} = Alambique.query(inst, cell, "SELECT n FROM log")
      end
    end

    test "local move already on target is a no-op and infinity timeout works", ctx do
      inst = start_instance(ctx, migrations: @schema, retention: false, compaction: false)
      cell = unique_cell()
      assert {:ok, _} = Alambique.execute(inst, cell, "INSERT INTO log (n) VALUES (1)")
      pid = Cell.whereis(Config.fetch!(inst), cell)

      assert {:ok, me} = Alambique.move(inst, cell, node())
      assert me == node()
      assert Cell.whereis(Config.fetch!(inst), cell) == pid

      # Empty asleep cell with :infinity timeout succeeds.
      empty = unique_cell()
      assert {:ok, me} = Alambique.move(inst, empty, node(), timeout: :infinity)
      assert me == node()
    end

    test "pre_compact: true compacts a long tail before hibernate and ignores pre-compact errors",
         ctx do
      capture([[:alambique, :compaction, :pass]])

      inst =
        start_instance(ctx,
          migrations: @schema,
          retention: false,
          compaction: @idle_compactor ++ [release_min_tail: 16]
        )

      cell = unique_cell()

      for n <- 1..24 do
        assert {:ok, _} = Alambique.execute(inst, cell, "INSERT INTO log (n) VALUES (?)", [n])
      end

      assert :ok = Alambique.hibernate(inst, cell, release_deadline_ms: 0)
      assert tail_length(ctx, cell) >= 24

      # Move wakes cell after Phase 1a pre-compacts the long tail.
      assert {:ok, _} = Alambique.move(inst, cell, node(), pre_compact: true, pre_warm: true)
      assert {_, %{result: :ok}} = await_event([:alambique, :compaction, :pass], cell)
      assert tail_length(ctx, cell) < 16
      assert {:ok, %{rows: [[24]]}} = Alambique.query(inst, cell, "SELECT count(*) FROM log")

      # Best-effort pre_compact_local swallows store failures without raising.
      fault = MemoryStore.inject(ctx.store_config, kind: :error, times: :infinity)

      try do
        assert :ok = Move.pre_compact_local(inst, cell, 200)
      after
        MemoryStore.remove(ctx.store_config, fault)
      end
    end

    test "pre_warm_timeout_ms aborts move before waking or disturbing the cell", ctx do
      inst = start_instance(ctx, migrations: @schema, retention: false, compaction: false)
      cell = unique_cell()
      assert {:ok, _} = Alambique.execute(inst, cell, "INSERT INTO log (n) VALUES (7)")
      assert :ok = Alambique.hibernate(inst, cell)
      _ = File.rm_rf!(Local.dir(Config.fetch!(inst), cell))

      fault = MemoryStore.inject(ctx.store_config, kind: :latency, ms: 500, times: :infinity)

      try do
        assert {:error, :timeout} =
                 Alambique.move(inst, cell, node(),
                   pre_warm: true,
                   pre_compact: false,
                   pre_warm_timeout_ms: 80,
                   timeout: 2_000
                 )
      after
        MemoryStore.remove(ctx.store_config, fault)
      end

      # Cell remained asleep; never woke on aborted pre-warm.
      assert Cell.whereis(Config.fetch!(inst), cell) == nil
    end
  end

  describe "cluster two-phase move" do
    setup do
      cluster =
        start_supervised!(
          {Cluster,
           names: [:n1, :n2],
           ttl_ms: 2_000,
           skew_margin_ms: 400,
           migrations: ClusterFuns.schema(),
           instance_opts: [retention: false, compaction: @idle_compactor]}
        )

      inst = Cluster.instance(cluster)

      eventually(
        fn ->
          Enum.all?(Cluster.names(cluster), fn name ->
            {:ok, config} = Cluster.call(cluster, name, Config, :fetch!, [inst])
            {:ok, nodes} = Cluster.call(cluster, name, Membership, :nodes, [config])
            length(nodes) == 2
          end)
        end,
        5_000
      )

      {:ok, cluster: cluster, inst: inst}
    end

    defp on(cluster, name, fun, args) do
      {:ok, result} = Cluster.call(cluster, name, Alambique, fun, args)
      result
    end

    defp owner_and_target(c, inst, cell) do
      {:ok, owner} = on(c, :n1, :owner, [inst, cell])
      owner_name = Enum.find(Cluster.names(c), &(Cluster.node(c, &1) == owner))
      target_name = Enum.find(Cluster.names(c), &(&1 != owner_name))
      {owner_name, owner, target_name, Cluster.node(c, target_name)}
    end

    defp wake_event(c, target_name, cell) do
      eventually(
        fn ->
          Enum.find(Cluster.events(c), fn
            %{event: [:alambique, :cell, :wake], node: ^target_name, meta: %{cell: ^cell}} -> true
            _ -> false
          end)
        end,
        5_000
      )
    end

    test "pre_warm: true populates target cache and wakes from :local; false restores directly",
         %{cluster: c, inst: inst} do
      # Case 1: pre_warm: true hits target LocalCache with 0 segment GETs on wake.
      cell1 = unique_cell()

      for n <- 1..10 do
        assert {:ok, _} = on(c, :n1, :execute, [inst, cell1, "INSERT INTO log (n) VALUES (#{n})"])
      end

      {_owner_name, _owner, target_name, target} = owner_and_target(c, inst, cell1)

      {:ok, target_cfg} = Cluster.call(c, target_name, Config, :fetch!, [inst])
      {:ok, db_path} = Cluster.call(c, target_name, Local, :db_path, [target_cfg, cell1])
      assert {:ok, false} = Cluster.call(c, target_name, File, :exists?, [db_path])

      assert {:ok, ^target} =
               on(c, :n1, :move, [inst, cell1, target, [pre_warm: true, pre_compact: false]])

      assert {:ok, ^target} = on(c, :n2, :owner, [inst, cell1])
      wake1 = wake_event(c, target_name, cell1)
      assert wake1.meta.source == :local
      assert Map.get(wake1.meta.requests, {:get, :segment}, 0) <= 2

      assert {:ok, %{rows: [[10]]}} =
               on(c, target_name, :query, [inst, cell1, "SELECT count(*) FROM log"])

      # Case 2: pre_warm: false, pre_compact: false does direct hibernate-then-wake.
      cell2 = unique_cell()

      for n <- 1..5 do
        assert {:ok, _} = on(c, :n1, :execute, [inst, cell2, "INSERT INTO log (n) VALUES (#{n})"])
      end

      {_owner_name2, _owner2, target_name2, target2} = owner_and_target(c, inst, cell2)

      assert {:ok, ^target2} =
               on(c, :n1, :move, [inst, cell2, target2, [pre_warm: false, pre_compact: false]])

      assert {:ok, ^target2} = on(c, :n2, :owner, [inst, cell2])
      wake2 = wake_event(c, target_name2, cell2)
      assert wake2.meta.source == :restore

      assert {:ok, %{rows: [[5]]}} =
               on(c, target_name2, :query, [inst, cell2, "SELECT count(*) FROM log"])
    end

    test "concurrent writes during Phase 1 are preserved with linearizable read-after-move",
         %{cluster: c, inst: inst} do
      cell = unique_cell()

      for n <- 1..10 do
        assert {:ok, _} = on(c, :n1, :execute, [inst, cell, "INSERT INTO log (n) VALUES (#{n})"])
      end

      {owner_name, _owner, target_name, target} = owner_and_target(c, inst, cell)

      # Slow target GETs slightly so Phase 1b stays open while writes commit on owner.
      :ok = Cluster.inject(c, target_name, kind: :latency, ms: 20, ops: [:get], times: :infinity)

      move_task =
        Task.async(fn ->
          on(c, owner_name, :move, [inst, cell, target, [pre_warm: true, pre_compact: true]])
        end)

      writer_task =
        Task.async(fn ->
          for n <- 11..30 do
            case on(c, owner_name, :execute, [inst, cell, "INSERT INTO log (n) VALUES (#{n})"]) do
              {:ok, _} -> {:acked, n}
              {:error, _} -> {:failed, n}
            end
          end
        end)

      assert {:ok, ^target} = Task.await(move_task, 15_000)
      write_results = Task.await(writer_task, 15_000)

      acked =
        Enum.to_list(1..10) ++
          for({:acked, n} <- write_results, do: n)

      assert length(acked) > 10

      # Linearizable read-after-move on both nodes sees every acknowledged write.
      for peer <- [target_name, owner_name] do
        assert {:ok, %{rows: rows}} =
                 on(c, peer, :query, [inst, cell, "SELECT n FROM log ORDER BY n"])

        present = List.flatten(rows)
        assert acked -- present == []
      end

      # Target woke from its pre-warmed + delta-caught-up local cache.
      wake = wake_event(c, target_name, cell)
      assert wake.meta.source == :local
    end

    test "pre_compact: true compacts long tail before hibernate on cluster move",
         %{cluster: c, inst: inst} do
      cell = unique_cell()

      for n <- 1..40 do
        assert {:ok, _} = on(c, :n1, :execute, [inst, cell, "INSERT INTO log (n) VALUES (#{n})"])
      end

      {owner_name, _owner, target_name, target} = owner_and_target(c, inst, cell)

      assert {:ok, ^target} =
               on(c, :n1, :move, [inst, cell, target, [pre_compact: true, pre_warm: true]])

      # Release hibernation had little/nothing left to compact.
      hib =
        eventually(
          fn ->
            Enum.find(Cluster.events(c), fn
              %{event: [:alambique, :cell, :hibernate], node: ^owner_name, meta: %{cell: ^cell}} ->
                true

              _ ->
                false
            end)
          end,
          5_000
        )

      assert hib.meta.compaction == :none
      assert hib.measurements.tail < 32

      wake = wake_event(c, target_name, cell)
      assert wake.meta.source == :local

      assert {:ok, %{rows: [[40]]}} =
               on(c, target_name, :query, [inst, cell, "SELECT count(*) FROM log"])
    end

    test "failing or unreachable target aborts pre-warm without hibernating the current owner",
         %{cluster: c, inst: inst} do
      cell = unique_cell()
      assert {:ok, _} = on(c, :n1, :execute, [inst, cell, "INSERT INTO log (n) VALUES (1)"])
      {owner_name, owner, target_name, target} = owner_and_target(c, inst, cell)

      {:ok, owner_pid} = Cluster.call(c, owner_name, ClusterFuns, :cell_pid, [inst, cell])
      assert is_pid(owner_pid)

      # Partition target from the store: Phase 1b pre-warm fails cleanly.
      :ok = Cluster.partition_store(c, target_name)

      assert {:error, _reason} =
               on(c, owner_name, :move, [
                 inst,
                 cell,
                 target,
                 [pre_warm: true, pre_warm_timeout_ms: 400, timeout: 2_000]
               ])

      # Current owner never hibernated and continues serving reads and writes.
      assert {:ok, ^owner_pid} = Cluster.call(c, owner_name, ClusterFuns, :cell_pid, [inst, cell])
      assert {:ok, ^owner} = on(c, owner_name, :owner, [inst, cell])

      refute Enum.any?(Cluster.events(c), fn
               %{event: [:alambique, :cell, :hibernate], meta: %{cell: ^cell}} -> true
               _ -> false
             end)

      assert {:ok, _} =
               on(c, owner_name, :execute, [inst, cell, "INSERT INTO log (n) VALUES (2)"])

      assert {:ok, %{rows: [[1], [2]]}} =
               on(c, owner_name, :query, [inst, cell, "SELECT n FROM log ORDER BY n"])

      # Partition network link to target: move aborts cleanly, owner still serves uninterrupted.
      :ok = Cluster.heal_store(c, target_name)
      :ok = Cluster.partition_nodes(c, owner_name, target_name)

      assert {:error, _reason} =
               on(c, owner_name, :move, [
                 inst,
                 cell,
                 target,
                 [pre_warm: true, pre_warm_timeout_ms: 500, timeout: 2_000]
               ])

      assert {:ok, ^owner_pid} = Cluster.call(c, owner_name, ClusterFuns, :cell_pid, [inst, cell])

      assert {:ok, _} =
               on(c, owner_name, :execute, [inst, cell, "INSERT INTO log (n) VALUES (3)"])

      assert {:ok, %{rows: [[3]]}} =
               on(c, owner_name, :query, [inst, cell, "SELECT count(*) FROM log"])
    end

    test "only_if_idle: true with pre_warm: true refuses busy cell and moves once idle",
         %{cluster: c, inst: inst} do
      cell = unique_cell()
      assert {:ok, _} = on(c, :n1, :execute, [inst, cell, "INSERT INTO log (n) VALUES (1)"])
      {owner_name, owner, target_name, target} = owner_and_target(c, inst, cell)

      {:ok, pid} = Cluster.call(c, owner_name, ClusterFuns, :cell_pid, [inst, cell])
      :ok = :sys.suspend(pid)

      move =
        Task.async(fn ->
          on(c, :n1, :move, [inst, cell, target, [only_if_idle: true, pre_warm: true]])
        end)

      eventually(fn ->
        {:ok, {:messages, messages}} =
          Cluster.call(c, owner_name, Process, :info, [pid, :messages])

        Enum.any?(messages, &match?({:"$gen_call", _, {:hibernate_if_idle, _, _}}, &1))
      end)

      call =
        Task.async(fn ->
          on(c, :n1, :execute, [inst, cell, "INSERT INTO log (n) VALUES (2)"])
        end)

      eventually(fn -> match?({:ok, %{pending: 1}}, on(c, owner_name, :load, [inst, cell])) end)

      :ok = :sys.resume(pid)

      assert {:error, :busy} = Task.await(move, 10_000)
      assert {:ok, _} = Task.await(call, 10_000)
      assert {:ok, ^owner} = on(c, :n1, :owner, [inst, cell])

      # Idle now: the same call moves the cell and reuses the pre-warmed target cache.
      assert {:ok, ^target} =
               on(c, :n1, :move, [inst, cell, target, [only_if_idle: true, pre_warm: true]])

      wake = wake_event(c, target_name, cell)
      assert wake.meta.source == :local

      assert {:ok, %{rows: [[2]]}} =
               on(c, target_name, :query, [inst, cell, "SELECT count(*) FROM log"])
    end
  end
end
