defmodule Alambique.CloneTest do
  @moduledoc "Non-destructive logical cell cloning (`Alambique.clone/4`)."
  use ExUnit.Case, async: false

  import Alambique.CellHelpers

  alias Alambique.{Compaction, Config, Feed, Location, Membership, Placement}
  alias AlambiqueTestkit.{ManualClock, MemoryStore}

  @schema [
    {1, "CREATE TABLE t (n INTEGER PRIMARY KEY, v TEXT)"},
    {2, "CREATE INDEX idx_t_v ON t (v)"}
  ]

  setup do
    ctx = setup_store()
    inst = start_instance(ctx, migrations: @schema)
    %{ctx: ctx, inst: inst}
  end

  defp insert(inst, cell, n, v \\ nil) do
    Alambique.execute(inst, cell, "INSERT INTO t (n, v) VALUES (?, ?)", [n, v || "v-#{n}"])
  end

  defp rows(inst, cell) do
    {:ok, %{rows: rows}} = Alambique.query(inst, cell, "SELECT n, v FROM t ORDER BY n")
    rows
  end

  defp numbers(inst, cell) do
    {:ok, %{rows: rows}} = Alambique.query(inst, cell, "SELECT n FROM t ORDER BY n")
    List.flatten(rows)
  end

  defp position(inst, cell) do
    {:ok, %{txid: txid}} = Alambique.position(inst, cell)
    txid
  end

  defp clone_work_dirs(inst) do
    dir = Path.join(Config.fetch!(inst).data_dir, "work")

    case File.ls(dir) do
      {:ok, entries} -> Enum.filter(entries, &String.starts_with?(&1, "clone-"))
      {:error, :enoent} -> []
    end
  end

  defp schema_of(inst, cell) do
    {:ok, %{rows: rows}} =
      Alambique.query(
        inst,
        cell,
        "SELECT type, name, sql FROM sqlite_schema WHERE name NOT LIKE '_alambique_%' AND name NOT LIKE 'sqlite_%' ORDER BY type, name"
      )

    {:ok, %{rows: [[version]]}} = Alambique.query(inst, cell, "PRAGMA user_version")
    {version, rows}
  end

  describe "cloning at :latest" do
    test "clones a sleeping cell with identical rows, schema, lease, and negotiated format", %{
      ctx: ctx,
      inst: inst
    } do
      src = unique_cell()
      dst = unique_cell()

      for n <- 1..3, do: assert({:ok, _} = insert(inst, src, n))
      expected_schema = schema_of(inst, src)
      assert :ok = Alambique.hibernate(inst, src)
      assert {:ok, %{txid: head, awake: false}} = Alambique.position(inst, src)
      assert :none = Alambique.owner(inst, src)

      assert {:ok, %{source: ^src, target: ^dst, txid: ^head, location: "default"}} =
               Alambique.clone(inst, src, dst)

      # Source stays asleep and untouched.
      assert :none = Alambique.owner(inst, src)

      # Target has a released epoch-1 lease, snapshot at TXID 1 with negotiated format,
      # and appears in the schema index before ever waking.
      assert {:ok, %{epoch: 1, released: true, owner: nil, owner_id: "clone"}} =
               Alambique.lease(inst, dst)

      assert :none = Alambique.owner(inst, dst)

      snap_key = "cells-test/cells/#{dst}/0009/0000000000000001-0000000000000001.ltx"
      assert {:ok, _body, _etag, meta} = MemoryStore.get(ctx.store_config, snap_key)
      {:ok, format} = Membership.write_format(Config.fetch!(inst))
      assert meta["format"] == Integer.to_string(format.version)
      assert meta["epoch"] == "1"

      assert {:ok, %{cells: listed}} = Alambique.list_cells(inst)
      assert dst in listed

      # Waking the clone serves identical rows and schema.
      assert rows(inst, dst) == [[1, "v-1"], [2, "v-2"], [3, "v-3"]]
      assert schema_of(inst, dst) == expected_schema
      assert clone_work_dirs(inst) == []
    end

    test "clones an awake cell without waking, fencing, or disturbing the source owner", %{
      inst: inst
    } do
      src = unique_cell()
      dst = unique_cell()

      for n <- 1..3, do: assert({:ok, _} = insert(inst, src, n))
      {:ok, before_facts} = Alambique.facts(inst, src)
      {:ok, before_lease} = Alambique.lease(inst, src)
      assert before_facts.local_process == true
      assert is_pid(before_facts.pid)
      assert Process.alive?(before_facts.pid)

      assert {:ok, %{source: ^src, target: ^dst, txid: txid, location: "default"}} =
               Alambique.clone(inst, src, dst)

      assert txid >= 3

      # Source stays awake with the exact same process and lease epoch.
      {:ok, after_facts} = Alambique.facts(inst, src)
      {:ok, after_lease} = Alambique.lease(inst, src)
      assert after_facts.local_process == true
      assert after_facts.pid == before_facts.pid
      assert after_facts.lease_epoch == before_facts.lease_epoch
      assert after_lease.epoch == before_lease.epoch
      assert after_lease.owner == before_lease.owner
      assert after_lease.released == false

      # Source continues serving and target holds the cloned rows.
      assert {:ok, _} = insert(inst, src, 4)
      assert numbers(inst, src) == [1, 2, 3, 4]
      assert numbers(inst, dst) == [1, 2, 3]
    end

    test "clones a cell when the change feed is disabled", %{ctx: ctx} do
      inst = start_instance(ctx, migrations: @schema, feed: false)
      src = unique_cell()
      dst = unique_cell()

      assert {:ok, _} = insert(inst, src, 1)
      assert {:ok, _} = insert(inst, src, 2)
      assert :ok = Alambique.hibernate(inst, src)

      assert {:ok, %{source: ^src, target: ^dst, location: "default"}} =
               Alambique.clone(inst, src, dst, timeout: 10_000)

      assert numbers(inst, dst) == [1, 2]
    end
  end

  describe "point-in-time cloning" do
    test "clones at an exact historical {:txid, n}", %{inst: inst} do
      src = unique_cell()
      dst = unique_cell()

      assert {:ok, _} = insert(inst, src, 1)
      assert {:ok, _} = insert(inst, src, 2)
      cut = position(inst, src)
      assert {:ok, _} = insert(inst, src, 3)
      assert {:ok, _} = insert(inst, src, 4)

      assert {:ok, %{source: ^src, target: ^dst, txid: ^cut, location: "default"}} =
               Alambique.clone(inst, src, dst, at: {:txid, cut})

      assert numbers(inst, dst) == [1, 2]
      assert numbers(inst, src) == [1, 2, 3, 4]
    end

    test "clones at a historical {:at, ms} timestamp", %{ctx: ctx} do
      world = ManualClock.new(1_800_000_000_000)
      clock = {ManualClock, ManualClock.config(world, 0)}
      inst = start_instance(ctx, migrations: @schema, clock: clock, lease_ttl_ms: 30_000)

      src = unique_cell()
      dst = unique_cell()

      assert {:ok, _} = insert(inst, src, 1)
      ManualClock.advance(world, 500)
      assert {:ok, _} = insert(inst, src, 2)
      cut_txid = position(inst, src)
      cut_ms = 1_800_000_000_750
      ManualClock.advance(world, 500)
      assert {:ok, _} = insert(inst, src, 3)
      assert :ok = Alambique.hibernate(inst, src)

      assert {:ok, %{source: ^src, target: ^dst, txid: ^cut_txid, location: "default"}} =
               Alambique.clone(inst, src, dst, at: {:at, cut_ms})

      assert numbers(inst, dst) == [1, 2]
      assert numbers(inst, src) == [1, 2, 3]

      # A timestamp before the cell's first segment has no replicated state.
      assert {:error, :not_found} =
               Alambique.clone(inst, src, unique_cell(), at: {:at, 1_799_999_999_000})
    end
  end

  describe "independence" do
    test "writes, compaction, and rewind on source and clone are completely isolated", %{
      inst: inst
    } do
      src = unique_cell()
      dst = unique_cell()

      for n <- 1..3, do: assert({:ok, _} = insert(inst, src, n))
      src_cut = position(inst, src)
      assert {:ok, _} = insert(inst, src, 4)
      assert :ok = Alambique.hibernate(inst, src)

      assert {:ok, _} = Alambique.clone(inst, src, dst)
      assert numbers(inst, dst) == [1, 2, 3, 4]

      # Diverging writes on both cells.
      assert {:ok, _} = insert(inst, src, 10)
      assert {:ok, _} = insert(inst, src, 11)
      assert {:ok, _} = insert(inst, dst, 20)
      dst_cut = position(inst, dst)
      assert {:ok, _} = insert(inst, dst, 21)
      assert {:ok, _} = insert(inst, dst, 22)

      assert numbers(inst, src) == [1, 2, 3, 4, 10, 11]
      assert numbers(inst, dst) == [1, 2, 3, 4, 20, 21, 22]

      # Compaction on source does not affect clone, and vice versa.
      assert :ok = Alambique.hibernate(inst, src)
      assert :ok = Alambique.hibernate(inst, dst)

      assert {:ok, _} =
               Compaction.run(repl_ctx(inst, src), src, fanout: 2, snapshot_interval_txids: 2)

      assert {:ok, _} =
               Compaction.run(repl_ctx(inst, dst), dst, fanout: 2, snapshot_interval_txids: 2)

      assert numbers(inst, src) == [1, 2, 3, 4, 10, 11]
      assert numbers(inst, dst) == [1, 2, 3, 4, 20, 21, 22]

      # Rewind on source does not affect clone.
      assert {:ok, _} = Alambique.rewind(inst, src, {:txid, src_cut})
      assert numbers(inst, src) == [1, 2, 3]
      assert numbers(inst, dst) == [1, 2, 3, 4, 20, 21, 22]

      # Rewind on clone does not affect source.
      assert {:ok, _} = Alambique.rewind(inst, dst, {:txid, dst_cut})
      assert numbers(inst, dst) == [1, 2, 3, 4, 20]
      assert numbers(inst, src) == [1, 2, 3]
    end

    test "clone starts with a clean change feed and does not republish source rows", %{
      ctx: ctx
    } do
      inst = start_instance(ctx, migrations: @schema, feed: [publish_retry_ms: 50])
      src = unique_cell()
      dst = unique_cell()

      assert {:ok, _} = insert(inst, src, 1, "from-source")
      assert :ok = Alambique.hibernate(inst, src)

      assert {:ok, _} = Alambique.clone(inst, src, dst)
      assert {:ok, _} = insert(inst, dst, 2, "from-clone")

      feed_ctx = %{Feed.ctx(inst) | settle_ms: 0}

      dst_records =
        eventually(fn ->
          {:ok, records, _} = Feed.read(feed_ctx, nil, 100)
          mine = Enum.filter(records, &(&1.cell == dst))
          if mine != [], do: mine
        end)

      assert Enum.map(dst_records, & &1.values["n"]) == [2]
    end
  end

  describe "collision safety" do
    test "refuses to overwrite an existing sleeping or awake cell", %{inst: inst} do
      src = unique_cell()
      sleeping = unique_cell()
      awake = unique_cell()

      assert {:ok, _} = insert(inst, src, 1)
      assert {:ok, _} = insert(inst, sleeping, 99)
      assert :ok = Alambique.hibernate(inst, sleeping)
      assert {:ok, _} = insert(inst, awake, 88)
      {:ok, awake_before} = Alambique.facts(inst, awake)

      assert {:error, :already_exists} = Alambique.clone(inst, src, sleeping)
      assert {:error, :already_exists} = Alambique.clone(inst, src, awake)

      assert numbers(inst, sleeping) == [99]
      assert numbers(inst, awake) == [88]
      {:ok, awake_after} = Alambique.facts(inst, awake)
      assert awake_after.pid == awake_before.pid
    end

    test "refuses to overwrite a destination prefix that already holds data files", %{
      ctx: ctx,
      inst: inst
    } do
      src = unique_cell()
      dst = unique_cell()

      assert {:ok, _} = insert(inst, src, 1)
      orphan = "cells-test/cells/#{dst}/0000/0000000000000001-0000000000000001.ltx"
      {:ok, _} = MemoryStore.put(ctx.store_config, orphan, "existing", :none, %{})

      assert {:error, :already_exists} = Alambique.clone(inst, src, dst)
      assert {:ok, "existing", _, _} = MemoryStore.get(ctx.store_config, orphan)
    end

    test "concurrent clones to the same target allow only one winner", %{ctx: ctx, inst: inst} do
      src = unique_cell()
      dst = unique_cell()

      assert {:ok, _} = insert(inst, src, 1)
      assert {:ok, _} = insert(inst, src, 2)
      assert :ok = Alambique.hibernate(inst, src)

      fault =
        MemoryStore.inject(ctx.store_config,
          kind: :latency,
          ops: [:get],
          key: ~r{/cells/#{src}/0000/},
          ms: 60
        )

      tasks = for _ <- 1..3, do: Task.async(fn -> Alambique.clone(inst, src, dst) end)
      results = await_all(tasks)
      MemoryStore.remove(ctx.store_config, fault)

      assert Enum.count(results, &match?({:ok, %{target: ^dst}}, &1)) == 1
      assert Enum.count(results, &(&1 == {:error, :already_exists})) == 2
      assert numbers(inst, dst) == [1, 2]
    end

    test "handles conditional write collisions and lost acks during publish", %{ctx: ctx} do
      inst = start_instance(ctx, migrations: @schema, retry: [max_attempts: 1])
      src = unique_cell()
      assert {:ok, _} = insert(inst, src, 1)
      assert :ok = Alambique.hibernate(inst, src)

      # Lease If-None-Match precondition failure maps to :already_exists.
      dst1 = unique_cell()

      MemoryStore.inject(ctx.store_config,
        kind: :error,
        reason: :precondition_failed,
        ops: [:put],
        key: ~r{/cells/#{dst1}/lease$},
        times: 1
      )

      assert {:error, :already_exists} = Alambique.clone(inst, src, dst1)

      # Lease lost_ack reconciles and completes cleanly.
      dst2 = unique_cell()

      MemoryStore.inject(ctx.store_config,
        kind: :lost_ack,
        ops: [:put],
        key: ~r{/cells/#{dst2}/lease$},
        times: 1
      )

      assert {:ok, %{target: ^dst2}} = Alambique.clone(inst, src, dst2)
      assert numbers(inst, dst2) == [1]

      # Snapshot If-None-Match precondition failure cleans up the held lease.
      dst3 = unique_cell()

      MemoryStore.inject(ctx.store_config,
        kind: :error,
        reason: :precondition_failed,
        ops: [:put],
        key: ~r{/cells/#{dst3}/0009/},
        times: 1
      )

      assert {:error, :already_exists} = Alambique.clone(inst, src, dst3)

      assert {:error, :not_found} =
               MemoryStore.get(ctx.store_config, "cells-test/cells/#{dst3}/lease")
    end
  end

  describe "destination location (:to)" do
    test "clones across locations using location id or Location struct", %{ctx: ctx} do
      pid_a = start_supervised!(Supervisor.child_spec({MemoryStore, []}, id: :clone_a))
      pid_b = start_supervised!(Supervisor.child_spec({MemoryStore, []}, id: :clone_b))
      pid_t = start_supervised!(Supervisor.child_spec({MemoryStore, []}, id: :clone_t))

      store_a = MemoryStore.config(pid_a)
      store_b = MemoryStore.config(pid_b)
      store_t = MemoryStore.config(pid_t)

      loc_a = %Location{id: "a", store: {MemoryStore, store_a}, prefix: "pa"}
      loc_b = %Location{id: "b", store: {MemoryStore, store_b}, prefix: "pb"}

      placement =
        {AlambiqueTestkit.Placement,
         locations: [loc_a, loc_b],
         table: {MemoryStore, store_t},
         initial: %{"src-a" => "a", "dst-b1" => "b", "dst-b2" => "b"}}

      inst = start_instance(ctx, placement: placement, migrations: @schema)

      assert {:ok, _} = insert(inst, "src-a", 1)
      assert {:ok, _} = insert(inst, "src-a", 2)
      assert :ok = Alambique.hibernate(inst, "src-a")

      assert {:ok, %{source: "src-a", target: "dst-b1", location: "b"}} =
               Alambique.clone(inst, "src-a", "dst-b1", to: "b")

      assert {:ok, %{source: "src-a", target: "dst-b2", location: "b"}} =
               Alambique.clone(inst, "src-a", "dst-b2", to: loc_b)

      assert {:ok, %{id: "b"}} = Placement.locate(Config.fetch!(inst), "dst-b1", fresh: true)
      assert numbers(inst, "dst-b1") == [1, 2]
      assert numbers(inst, "dst-b2") == [1, 2]

      assert {:error, {:unknown_location, "zzz"}} =
               Alambique.clone(inst, "src-a", "dst-x", to: "zzz")

      assert {:error, :bad_location} = Alambique.clone(inst, "src-a", "dst-x", to: :bad)

      bad_loc = %Location{id: "", store: nil, prefix: nil}
      assert {:error, :bad_location} = Alambique.clone(inst, "src-a", "dst-x", to: bad_loc)
    end
  end

  describe "errors and cleanup" do
    test "rejects missing source, same cell, invalid ids, and invalid options", %{inst: inst} do
      src = unique_cell()
      assert {:ok, _} = insert(inst, src, 1)

      # Missing source.
      assert {:error, :not_found} = Alambique.clone(inst, unique_cell(), unique_cell())

      assert {:error, :not_found} =
               Alambique.clone(inst, unique_cell(), unique_cell(), at: {:txid, 1})

      # Same cell.
      assert {:error, :same_cell} = Alambique.clone(inst, src, src)

      # Invalid cell ids.
      assert {:error, :invalid_cell_id} = Alambique.clone(inst, "bad/id", unique_cell())
      assert {:error, :invalid_cell_id} = Alambique.clone(inst, src, "bad/id")
      assert {:error, :invalid_cell_id} = Alambique.clone(inst, "", unique_cell())
      assert {:error, :invalid_cell_id} = Alambique.clone(inst, src, "..")

      # Invalid :at option shapes.
      for bad_at <- [
            {:txid, 0},
            {:txid, -1},
            {:txid, "1"},
            {:at, "123"},
            :oldest,
            {:timestamp, 1}
          ] do
        assert {:error, {:invalid_option, :at}} =
                 Alambique.clone(inst, src, unique_cell(), at: bad_at)
      end

      # Invalid :timeout and unknown options.
      for bad_timeout <- [0, -10, :infinity, "1000"] do
        assert {:error, {:invalid_option, :timeout}} =
                 Alambique.clone(inst, src, unique_cell(), timeout: bad_timeout)
      end

      assert {:error, {:unknown_option, :bogus}} =
               Alambique.clone(inst, src, unique_cell(), bogus: true)

      assert clone_work_dirs(inst) == []
    end

    test "cleans up temp work directories and un-published lease on store failures", %{ctx: ctx} do
      inst = start_instance(ctx, migrations: @schema, retry: [max_attempts: 1])
      src = unique_cell()
      dst = unique_cell()

      assert {:ok, _} = insert(inst, src, 1)
      assert :ok = Alambique.hibernate(inst, src)

      # Snapshot upload failure removes the held lease and temp dir, allowing a retry.
      MemoryStore.inject(ctx.store_config,
        kind: :error,
        ops: [:put],
        key: ~r{/cells/#{dst}/0009/},
        times: 1
      )

      assert {:error, :injected} = Alambique.clone(inst, src, dst)
      assert clone_work_dirs(inst) == []

      assert {:error, :not_found} =
               MemoryStore.get(ctx.store_config, "cells-test/cells/#{dst}/lease")

      # Retrying after the transient failure succeeds.
      assert {:ok, %{target: ^dst}} = Alambique.clone(inst, src, dst)
      assert numbers(inst, dst) == [1]
      assert clone_work_dirs(inst) == []

      # Schema index failure releases the destination lease and cleans up temp dir.
      dst2 = unique_cell()

      MemoryStore.inject(ctx.store_config,
        kind: :error,
        ops: [:put],
        key: ~r{/schema/.*#{dst2}$},
        times: 1
      )

      assert {:error, :injected} = Alambique.clone(inst, src, dst2)
      assert clone_work_dirs(inst) == []
      assert {:ok, %{epoch: 1, released: true}} = Alambique.lease(inst, dst2)

      # Lease put error without landing fails cleanly and leaves no temp dir.
      dst3 = unique_cell()

      MemoryStore.inject(ctx.store_config,
        kind: :error,
        ops: [:put],
        key: ~r{/cells/#{dst3}/lease$},
        times: 1
      )

      assert {:error, :injected} = Alambique.clone(inst, src, dst3)
      assert clone_work_dirs(inst) == []
    end

    test "refuses a consolidated snapshot larger than max_object_bytes", %{ctx: ctx} do
      writer = start_instance(ctx, migrations: @schema, feed: false)
      src = unique_cell()
      dst = unique_cell()

      assert {:ok, _} =
               Alambique.execute(
                 writer,
                 src,
                 "CREATE TABLE blobs (id INTEGER PRIMARY KEY, data BLOB)"
               )

      for i <- 1..8 do
        assert {:ok, _} =
                 Alambique.execute(writer, src, "INSERT INTO blobs VALUES (?, ?)", [
                   i,
                   {:blob, :crypto.strong_rand_bytes(10_000)}
                 ])
      end

      assert :ok = Alambique.hibernate(writer, src)

      capped =
        start_instance(ctx,
          migrations: @schema,
          feed: false,
          read_limits: [max_object_bytes: 50_000]
        )

      assert {:error, {:too_large, size, 50_000}} = Alambique.clone(capped, src, dst)
      assert size > 50_000
      assert clone_work_dirs(capped) == []

      assert {:error, :not_found} =
               MemoryStore.get(ctx.store_config, "cells-test/cells/#{dst}/lease")
    end
  end
end
