defmodule Alambique.RollingUpgradeCompatTest do
  @moduledoc """
  N / N-1 storage format versioning and cluster capability negotiation for
  zero-downtime rolling upgrades (`docs/segment-format.md`, design §8).
  """
  use ExUnit.Case, async: false
  use ExUnitProperties

  import Alambique.CellHelpers,
    only: [capture: 1, eventually: 1, setup_store: 0, start_instance: 1]

  import Alambique.CompactionHelpers

  alias Alambique.{Config, LtxExample, LtxReader, Membership, Replication, ReplicationHelpers}
  alias Alambique.Replication.{Format, Hydrator, Keys, Lazy, Native, Replicator, Sidecar}

  @n_minus_1 %{
    version: 1,
    min_read_version: 1,
    max_read_version: 1,
    ltx_version: 3,
    sidecar_version: nil,
    features: [:pipeline]
  }

  @n_plus_1 %{
    version: 3,
    min_read_version: 2,
    max_read_version: 3,
    ltx_version: 3,
    sidecar_version: 1,
    features: [:next_feature, :page_sidecar, :pipeline]
  }

  @n_plus_2 %{
    version: 4,
    min_read_version: 3,
    max_read_version: 4,
    ltx_version: 3,
    sidecar_version: 2,
    features: [:page_sidecar, :pipeline]
  }

  describe "Format constants and read contract" do
    test "exposes N / N-1 version bounds and node capabilities" do
      assert Format.min_read_version() == 1
      assert Format.current_version() == 2
      assert Format.max_read_version() == 2
      assert Format.ltx_version() == 3
      assert Format.sidecar_version() == 1

      assert Format.capabilities() == %{
               version: 2,
               min_read_version: 1,
               max_read_version: 2,
               ltx_version: 3,
               sidecar_version: 1,
               features: [:page_sidecar, :pipeline]
             }

      assert Format.legacy_capabilities() == %{
               version: 1,
               min_read_version: 1,
               max_read_version: 1,
               ltx_version: 3,
               sidecar_version: nil,
               features: []
             }

      assert Format.default_write_format() == %{
               version: 2,
               ltx_version: 3,
               sidecar_version: 1,
               features: [:page_sidecar, :pipeline]
             }
    end

    test "readable_version?/1 enforces the N / N-1 read window" do
      assert Format.readable_version?(1)
      assert Format.readable_version?(2)
      refute Format.readable_version?(0)
      refute Format.readable_version?(-1)
      refute Format.readable_version?(3)
      refute Format.readable_version?(4)
      refute Format.readable_version?("2")
      refute Format.readable_version?(nil)

      assert Format.supports?(Format.capabilities(), :page_sidecar)
      assert Format.supports?(Format.capabilities(), :pipeline)
      refute Format.supports?(Format.legacy_capabilities(), :page_sidecar)
    end

    test "normalize/1 unwraps nested :format metadata and maps legacy peers to N-1 baseline" do
      current = Format.capabilities()
      assert Format.normalize(current) == current
      assert Format.normalize(%{format: current}) == current

      # Legacy peers without :format metadata or with malformed ranges fall back to N-1.
      assert Format.normalize(%{node: :old}) == Format.legacy_capabilities()
      assert Format.normalize(%{}) == Format.legacy_capabilities()
      assert Format.normalize(:legacy) == Format.legacy_capabilities()
      assert Format.normalize(nil) == Format.legacy_capabilities()

      assert Format.normalize(%{version: 0, min_read_version: 1, max_read_version: 1}) ==
               Format.legacy_capabilities()

      assert Format.normalize(%{
               version: 2,
               min_read_version: 1,
               max_read_version: 2,
               ltx_version: :bad,
               sidecar_version: 0,
               features: :not_a_list
             }) == %{
               version: 2,
               min_read_version: 1,
               max_read_version: 2,
               ltx_version: 3,
               sidecar_version: nil,
               features: []
             }
    end

    test "validate_meta/1 accepts N and N-1 and rejects unsupported future versions" do
      assert Format.validate_meta(%{}) == :ok
      assert Format.validate_meta(%{"epoch" => "1"}) == :ok
      assert Format.validate_meta(%{"format" => "1"}) == :ok
      assert Format.validate_meta(%{"format" => "2"}) == :ok
      assert Format.validate_meta(%{"format" => 1}) == :ok
      assert Format.validate_meta(%{"format" => 2}) == :ok

      assert {:error, {:unsupported_format, %{version: 4, min: 1, max: 2}}} =
               Format.validate_meta(%{"format" => "4"})

      assert {:error, {:unsupported_format, %{version: 3, min: 1, max: 2}}} =
               Format.validate_meta(%{"format" => 3})

      assert {:error, {:unsupported_format, %{version: 0, min: 1, max: 2}}} =
               Format.validate_meta(%{"format" => "0"})

      assert {:error, {:invalid_format, "v2"}} = Format.validate_meta(%{"format" => "v2"})
      assert {:error, {:invalid_format, :bad}} = Format.validate_meta(%{"format" => :bad})
    end

    test "resolve_write/1 validates negotiated write formats and passes errors through" do
      default = Format.default_write_format()
      assert {:ok, ^default} = Format.resolve_write(nil)
      assert {:ok, ^default} = Format.resolve_write({:ok, default})
      assert {:ok, ^default} = Format.resolve_write(default)

      assert {:ok, %{version: 1, ltx_version: 3, sidecar_version: nil, features: []}} =
               Format.resolve_write(%{version: 1, ltx_version: 3, features: []})

      err = {:error, {:incompatible_format, %{reason: :version_gap}}}
      assert ^err = Format.resolve_write(err)

      assert {:error, {:unsupported_format, %{version: 4, min: 1, max: 2}}} =
               Format.resolve_write(%{version: 4, ltx_version: 3, features: []})

      assert {:error,
              {:incompatible_format, %{reason: :ltx_version_mismatch, ltx_versions: [3, 4]}}} =
               Format.resolve_write(%{version: 2, ltx_version: 4, features: []})

      assert {:error, {:invalid_format, :bogus}} = Format.resolve_write(:bogus)
    end
  end

  describe "Format.negotiate/1 unit and property tests" do
    test "empty list defaults to local current write format" do
      assert {:ok, Format.default_write_format()} == Format.negotiate([])
    end

    test "homogeneous N cluster negotiates full N capabilities" do
      n = Format.capabilities()

      assert {:ok,
              %{
                version: 2,
                ltx_version: 3,
                sidecar_version: 1,
                features: [:page_sidecar, :pipeline]
              }} = Format.negotiate([n, n, n])
    end

    test "mixed N and N-1 cluster drops write version to N-1 and intersects features" do
      n = Format.capabilities()

      assert {:ok,
              %{
                version: 1,
                ltx_version: 3,
                sidecar_version: nil,
                features: [:pipeline]
              }} = Format.negotiate([n, @n_minus_1])
    end

    test "mixed N and legacy peer without :format metadata drops to N-1 baseline" do
      n = Format.capabilities()

      assert {:ok,
              %{
                version: 1,
                ltx_version: 3,
                sidecar_version: nil,
                features: []
              }} = Format.negotiate([%{format: n}, %{node: :legacy_peer}])
    end

    test "mixed N and N+1 cluster negotiates N during forward rolling upgrade" do
      n = Format.capabilities()

      assert {:ok,
              %{
                version: 2,
                ltx_version: 3,
                sidecar_version: 1,
                features: [:page_sidecar, :pipeline]
              }} = Format.negotiate([n, @n_plus_1])
    end

    test "refuses incompatible >N+1 version gaps and LTX wire mismatches" do
      n = Format.capabilities()

      assert {:error,
              {:incompatible_format,
               %{reason: :version_gap, min_read_version: 3, max_write_version: 2}}} =
               Format.negotiate([n, @n_plus_2])

      assert {:error,
              {:incompatible_format,
               %{reason: :version_gap, min_read_version: 2, max_write_version: 1}}} =
               Format.negotiate([@n_minus_1, n, @n_plus_1])

      ltx4 = %{n | ltx_version: 4}

      assert {:error,
              {:incompatible_format, %{reason: :ltx_version_mismatch, ltx_versions: [3, 4]}}} =
               Format.negotiate([n, ltx4])
    end

    test "sidecar feature is dropped if a peer advertises :page_sidecar without sidecar_version" do
      n = Format.capabilities()
      no_sidecar_ver = %{n | sidecar_version: nil}

      assert {:ok, %{version: 2, sidecar_version: nil, features: [:pipeline]}} =
               Format.negotiate([n, no_sidecar_ver])

      higher_sidecar = %{n | sidecar_version: 2}

      assert {:ok, %{version: 2, sidecar_version: 1, features: [:page_sidecar, :pipeline]}} =
               Format.negotiate([n, higher_sidecar])
    end

    test "rolling upgrade N-1 -> N and rollback N -> N-1 converge deterministically" do
      n = Format.capabilities()

      # Start homogeneous N-1.
      assert {:ok, %{version: 1, sidecar_version: nil}} =
               Format.negotiate([@n_minus_1, @n_minus_1])

      # First N node joins: cluster writes N-1.
      assert {:ok, %{version: 1, sidecar_version: nil}} = Format.negotiate([@n_minus_1, n])

      # Last N-1 node leaves: cluster converges to N.
      assert {:ok, %{version: 2, sidecar_version: 1}} = Format.negotiate([n, n])

      # Rollback: an N-1 node rejoins -> write format drops back to N-1.
      assert {:ok, %{version: 1, sidecar_version: nil}} = Format.negotiate([n, @n_minus_1])

      # N nodes drain out -> cluster stays on N-1.
      assert {:ok, %{version: 1, sidecar_version: nil}} = Format.negotiate([@n_minus_1])
    end

    property "negotiate/1 is order-independent, idempotent, and satisfies the N / N-1 contract" do
      feature_gen = member_of([:page_sidecar, :pipeline, :extra])

      cap_gen =
        gen all(
              min_r <- integer(1..5),
              span <- integer(0..2),
              max_r = min_r + span,
              version <- integer(min_r..max_r),
              ltx_version <- member_of([3, 3, 3, 4]),
              sidecar_version <- member_of([nil, 1, 2]),
              features <- list_of(feature_gen, max_length: 4)
            ) do
          %{
            version: version,
            min_read_version: min_r,
            max_read_version: max_r,
            ltx_version: ltx_version,
            sidecar_version: sidecar_version,
            features: features
          }
        end

      check all(peers <- list_of(cap_gen, min_length: 1, max_length: 6)) do
        result = Format.negotiate(peers)
        assert result == Format.negotiate(Enum.reverse(peers))
        assert result == Format.negotiate(peers ++ peers)

        normalized = Enum.map(peers, &Format.normalize/1)

        case result do
          {:ok, fmt} ->
            for cap <- normalized do
              assert cap.min_read_version <= fmt.version
              assert fmt.version <= min(cap.version, cap.max_read_version)
              assert fmt.ltx_version == cap.ltx_version

              for f <- fmt.features do
                assert f in cap.features
              end
            end

            if :page_sidecar in fmt.features do
              assert is_integer(fmt.sidecar_version)
            else
              assert fmt.sidecar_version == nil
            end

          {:error, {:incompatible_format, %{reason: :ltx_version_mismatch, ltx_versions: vs}}} ->
            assert length(vs) > 1

          {:error,
           {:incompatible_format,
            %{reason: :version_gap, min_read_version: lo, max_write_version: hi}}} ->
            assert lo > hi
        end
      end
    end
  end

  describe "Golden LTX segment and sidecar compatibility" do
    setup do
      capture([[:alambique, :replication, :sidecar], [:alambique, :replication, :hydrate]])
      env = setup_world()
      on_exit(fn -> File.rm_rf(env.dir) end)
      env
    end

    defp lazy_restore(env, path, opts \\ []) do
      ctx = Keyword.get(opts, :ctx, env.ctx)
      lazy_opts = %{min_bytes: 0, wait_ms: 1_000, verify_bytes: 0}
      Replication.restore(ctx, cell(), path, :latest, lazy: lazy_opts)
    end

    defp hydrate(lazy) do
      {:ok, hydrator} = Hydrator.start_link(lazy, concurrency: 2, fetch_ms: 1_000, poll_ms: 10)

      receive do
        {:hydrated, ^hydrator} -> :ok
        {:hydration_failed, ^hydrator, reason} -> {:error, reason}
      after
        10_000 -> flunk("hydration did not finish")
      end
    end

    defp sidecar_events do
      receive do
        {:telemetry, [:alambique, :replication, :sidecar], _, meta} ->
          [meta | sidecar_events()]
      after
        0 -> []
      end
    end

    test "golden N-1 LTX fixtures are accepted and restored in full and lazy modes", env do
      assert :ok = Format.validate_ltx_header(LtxExample.sparse())
      assert :ok = Format.validate_ltx_header(LtxExample.snapshot())
      assert :ok = Format.validate_ltx_header(<<0, 1, 2>>)

      # Write a real chain under N-1 format (and strip "format" metadata on TXID 1 to simulate
      # a legacy N-1 writer that predates format metadata).
      owner = new_owner(env, "n1.db")
      n1 = %{version: 1, ltx_version: 3, sidecar_version: nil, features: []}
      {:ok, owner} = write(env, owner, [{:put, 1, 500}], 1, format: n1)
      {:ok, owner} = write(env, owner, [{:put, 2, 500}], 1, format: n1)

      k1 = Keys.segment(env.ctx.prefix, cell(), 0, 1, 1)
      {:ok, body1, _etag, meta1} = env.mod.get(env.cfg, k1)
      assert meta1["format"] == "1"
      assert {:ok, _} = LtxReader.decode(body1)

      # Rewrite TXID 1 without "format" metadata to mimic a legacy N-1 node.
      {:ok, _} = env.mod.put(env.cfg, k1, body1, :none, Map.delete(meta1, "format"))

      assert {:ok, %{txid: 2}, restored_dump} = restore(env, :latest)
      assert restored_dump == ReplicationHelpers.dump(owner.conn)

      lazy_path = Path.join(env.dir, "lazy-n1.db")
      assert {:ok, result} = lazy_restore(env, lazy_path)
      assert result.txid == 2
      lazy = Lazy.new(result, env.ctx, miss_pages: 2, batch_bytes: 256, verify_bytes: 0)
      assert :ok = hydrate(lazy)
      assert ReplicationHelpers.dump_file(lazy_path) == ReplicationHelpers.dump(owner.conn)
    end

    test "rejects N+2 format metadata cleanly on both full and lazy restore", env do
      owner = history(env, new_owner(env, "owner.db"), 2)
      {:ok, snap_key} = Replicator.snapshot(owner.state, env.ctx)

      # Tag segment 2 with N+2 ("4"): full and lazy restores must fail with structured error.
      k2 = Keys.segment(env.ctx.prefix, cell(), 0, 2, 2)
      {:ok, body2, _etag, meta2} = env.mod.get(env.cfg, k2)
      {:ok, _} = env.mod.put(env.cfg, k2, body2, :none, Map.put(meta2, "format", "4"))

      # Also tag snapshot with N+2 ("4") so restore fails immediately without falling back.
      {:ok, snap_body, _etag, snap_meta} = env.mod.get(env.cfg, snap_key)

      {:ok, _} =
        env.mod.put(env.cfg, snap_key, snap_body, :none, Map.put(snap_meta, "format", "4"))

      assert {:error,
              {:snapshot, ^snap_key, {:unsupported_format, %{version: 4, min: 1, max: 2}}}} =
               restore(env, :latest)

      assert {:error,
              {:snapshot, ^snap_key, {:unsupported_format, %{version: 4, min: 1, max: 2}}}} =
               lazy_restore(env, Path.join(env.dir, "lazy-n2-snap.db"))

      # Remove the snapshot and verify the segment check triggers the same structured error.
      :ok = env.mod.delete(env.cfg, snap_key)

      assert {:error, {:segment, ^k2, {:unsupported_format, %{version: 4, min: 1, max: 2}}}} =
               restore(env, :latest)

      assert {:error, {:segment, ^k2, {:unsupported_format, %{version: 4, min: 1, max: 2}}}} =
               lazy_restore(env, Path.join(env.dir, "lazy-n2-seg.db"))

      # Malformed format string is also rejected cleanly.
      {:ok, _} = env.mod.put(env.cfg, k2, body2, :none, Map.put(meta2, "format", "future"))

      assert {:error, {:segment, ^k2, {:invalid_format, "future"}}} = restore(env, :latest)
    end

    test "rejects future LTX magic bytes cleanly before native decode", env do
      owner = history(env, new_owner(env, "magic.db"), 1)
      k1 = Keys.segment(env.ctx.prefix, cell(), 0, 1, 1)
      {:ok, <<"LTX1", rest::binary>>, _etag, meta1} = env.mod.get(env.cfg, k1)
      future_body = <<"LTX4", rest::binary>>
      {:ok, _} = env.mod.put(env.cfg, k1, future_body, :none, meta1)

      assert {:error, {:unsupported_format, %{magic: "LTX4"}}} =
               Format.validate_ltx_header(future_body)

      assert {:error, {:segment, ^k1, {:unsupported_format, %{magic: "LTX4"}}}} =
               restore(env, :latest)

      assert {:error, {:segment, ^k1, {:unsupported_format, %{magic: "LTX4"}}}} =
               lazy_restore(env, Path.join(env.dir, "lazy-ltx4.db"))

      assert owner.state.txid == 1
    end

    test "validates golden sidecar v1 and rejects N+2 sidecar v3 cleanly with whole-file fallback",
         env do
      writer = %{env | ctx: Map.put(env.ctx, :page_sidecar, 0)}
      owner = history(writer, new_owner(writer, "sidecar.db"), 2)
      k1 = Keys.segment(env.ctx.prefix, cell(), 0, 1, 1)
      {:ok, side1, _etag, _meta} = env.mod.get(env.cfg, Keys.sidecar(k1))

      assert :ok = Sidecar.validate(side1)
      assert {:error, {:invalid_sidecar, :bad_header}} = Sidecar.validate(<<"NOPE", 1, 0>>)

      # Patch version byte from 1 to 3 (N+2 sidecar version).
      <<"ALPH", 1, tail::binary>> = side1
      future_sidecar = <<"ALPH", 3, tail::binary>>

      assert {:error, {:unsupported_sidecar_version, %{version: 3, supported: 1}}} =
               Sidecar.validate(future_sidecar)

      {:ok, _} = env.mod.put(env.cfg, Keys.sidecar(k1), future_sidecar, :none, %{})

      lazy_path = Path.join(env.dir, "lazy-future-sidecar.db")
      assert {:ok, result} = lazy_restore(writer, lazy_path)
      lazy = Lazy.new(result, writer.ctx, miss_pages: 2, batch_bytes: 256, verify_bytes: 0)
      assert Native.lazy_covered(lazy.handle) == [1]

      events = sidecar_events()

      assert Enum.any?(events, fn e ->
               e.key == k1 and e.result == :rejected and
                 e.reason == {:unsupported_sidecar_version, %{version: 3, supported: 1}}
             end)

      assert :ok = hydrate(lazy)
      assert ReplicationHelpers.dump_file(lazy_path) == ReplicationHelpers.dump(owner.conn)
    end
  end

  describe "Replicator and Sidecar respect negotiated format" do
    setup do
      env = setup_world()
      on_exit(fn -> File.rm_rf(env.dir) end)
      %{env | ctx: Map.put(env.ctx, :page_sidecar, 0)}
    end

    defp sidecar_exists?(env, key) do
      match?({:ok, _, _, _}, env.mod.get(env.cfg, Keys.sidecar(key)))
    end

    test "emits format 2 and sidecars under N, suppresses sidecars and tags format 1 under N-1",
         env do
      n = {:ok, Format.default_write_format()}
      n1 = Format.negotiate([Format.capabilities(), @n_minus_1])
      owner = new_owner(env, "mix.db")

      # TXID 1 under N: format "2" + sidecar written.
      {:ok, owner} = write(env, owner, [{:put, 1, 400}], 1, format: n)
      k1 = Keys.segment(env.ctx.prefix, cell(), 0, 1, 1)
      assert {:ok, _, _, %{"format" => "2"}} = env.mod.get(env.cfg, k1)
      assert sidecar_exists?(env, k1)

      # TXID 2 under N-1: format "1", sidecar suppressed.
      {:ok, owner} = write(env, owner, [{:put, 2, 400}], 1, format: n1)
      k2 = Keys.segment(env.ctx.prefix, cell(), 0, 2, 2)
      assert {:ok, body2, _, %{"format" => "1"}} = env.mod.get(env.cfg, k2)
      refute sidecar_exists?(env, k2)
      assert {:ok, _} = LtxReader.decode(body2)

      # Async sidecar under N-1 is also skipped.
      {:ok, owner} = write(env, owner, [{:put, 3, 400}], 1, format: n1, sidecar: :async)
      k3 = Keys.segment(env.ctx.prefix, cell(), 0, 3, 3)
      assert {:ok, _, _, %{"format" => "1"}} = env.mod.get(env.cfg, k3)
      refute sidecar_exists?(env, k3)

      # Snapshot under N-1 tags format "1" and suppresses sidecar.
      assert {:ok, snap_key} = Replicator.snapshot(owner.state, env.ctx, format: n1)
      assert {:ok, _, _, %{"format" => "1"}} = env.mod.get(env.cfg, snap_key)
      refute sidecar_exists?(env, snap_key)

      # Fence under N-1 tags format "1" and suppresses sidecar.
      assert {:ok, fenced_state} = Replicator.fence(owner.state, env.ctx, format: n1)
      k4 = Keys.segment(env.ctx.prefix, cell(), 0, 4, 4)
      assert {:ok, _, _, %{"format" => "1"}} = env.mod.get(env.cfg, k4)
      refute sidecar_exists?(env, k4)

      # Replace (rewind) under N-1 tags format "1" and suppresses sidecar.
      {:ok, head} = Replication.head(env.ctx, cell())

      assert {:ok, 5} =
               Replicator.replace(env.ctx, cell(), fenced_state.db_path, head,
                 page_size: 4096,
                 epoch: 1,
                 pages: head.commit,
                 format: n1
               )

      k5 = Keys.segment(env.ctx.prefix, cell(), 0, 5, 5)
      assert {:ok, _, _, %{"format" => "1"}} = env.mod.get(env.cfg, k5)
      refute sidecar_exists?(env, k5)

      # Sidecar.wanted?/2 and Replicator.write_sidecar/3 directly respect :format.
      assert Sidecar.wanted?(env.ctx, 100)
      assert Sidecar.wanted?(Map.put(env.ctx, :format, n), 100)
      refute Sidecar.wanted?(Map.put(env.ctx, :format, n1), 100)
      refute Sidecar.wanted?(Map.put(env.ctx, :format, {:error, :incompatible}), 100)

      ReplicationHelpers.safe_op(owner.conn, {:put, 6, 400})
      assert {:ok, _next, up_n1} = Replicator.encode(fenced_state, env.ctx, :batch, format: n1)
      assert :skipped = Replicator.write_sidecar(up_n1, env.ctx)
    end

    test "refuses writes when negotiated format is incompatible", env do
      bad = Format.negotiate([Format.capabilities(), @n_plus_2])
      assert {:error, {:incompatible_format, _}} = bad

      owner = new_owner(env, "incompat.db")
      ReplicationHelpers.safe_op(owner.conn, {:put, 1, 200})

      assert ^bad = Replicator.sync(owner.state, env.ctx, format: bad)
      assert ^bad = Replicator.encode(owner.state, env.ctx, :batch, format: bad)
      assert ^bad = Replicator.fence(owner.state, env.ctx, format: bad)

      # Encode valid upload, then verify upload/3 also enforces an incompatible override.
      assert {:ok, next_state, up} = Replicator.encode(owner.state, env.ctx, :batch, [])
      assert ^bad = Replicator.upload(up, env.ctx, format: bad)
      assert :ok = Replicator.upload(up, env.ctx, [])

      assert ^bad = Replicator.snapshot(next_state, env.ctx, format: bad)

      {:ok, head} = Replication.head(env.ctx, cell())

      assert ^bad =
               Replicator.replace(env.ctx, cell(), next_state.db_path, head,
                 page_size: 4096,
                 epoch: 1,
                 pages: head.commit,
                 format: bad
               )
    end
  end

  describe "Membership capability advertisement and negotiation" do
    setup do
      env = setup_store()
      inst = start_instance(env)
      config = Config.fetch!(inst)
      %{env: env, inst: inst, config: config}
    end

    defp spawn_peer(config, caps) do
      pid =
        spawn(fn ->
          receive do
            :stop -> :ok
          end
        end)

      on_exit(fn -> send(pid, :stop) end)

      if caps != :legacy do
        :ok = :pg.join(config.scope, Membership.format_group(caps), pid)
      end

      :ok = :pg.join(config.scope, :members, pid)
      pid
    end

    defp stop_peer(config, pid) do
      :ok = :pg.leave(config.scope, :members, pid)
      send(pid, :stop)
    end

    test "advertises N capabilities and reads negotiated format without scanning :pg", %{
      config: config
    } do
      expected = Format.default_write_format()
      assert {:ok, ^expected} = Membership.write_format(config)
      assert Membership.supports?(config, :page_sidecar)
      assert Membership.supports?(config, :pipeline)

      # Reading write_format/1 and supports?/2 reads :persistent_term without blocking.
      {:reductions, before} = Process.info(self(), :reductions)
      _ = Membership.write_format(config)
      _ = Membership.supports?(config, :page_sidecar)
      {:reductions, after_} = Process.info(self(), :reductions)
      assert after_ - before < 200
    end

    test "drops to N-1 when an N-1 peer joins and converges back to N when it leaves", %{
      config: config
    } do
      peer = spawn_peer(config, @n_minus_1)

      eventually(fn ->
        match?(
          {:ok, %{version: 1, ltx_version: 3, sidecar_version: nil, features: [:pipeline]}},
          Membership.write_format(config)
        )
      end)

      refute Membership.supports?(config, :page_sidecar)
      assert Membership.supports?(config, :pipeline)

      stop_peer(config, peer)

      eventually(fn ->
        match?(
          {:ok,
           %{version: 2, ltx_version: 3, sidecar_version: 1, features: [:page_sidecar, :pipeline]}},
          Membership.write_format(config)
        )
      end)

      assert Membership.supports?(config, :page_sidecar)
      assert Membership.supports?(config, :pipeline)
    end

    test "treats a legacy peer without :format metadata as N-1 baseline", %{config: config} do
      legacy = spawn_peer(config, :legacy)

      eventually(fn ->
        match?(
          {:ok, %{version: 1, ltx_version: 3, sidecar_version: nil, features: []}},
          Membership.write_format(config)
        )
      end)

      refute Membership.supports?(config, :page_sidecar)
      refute Membership.supports?(config, :pipeline)

      stop_peer(config, legacy)

      eventually(fn ->
        match?({:ok, %{version: 2}}, Membership.write_format(config))
      end)

      assert Membership.supports?(config, :page_sidecar)
    end

    test "reports incompatible format when an N+2 peer joins and recovers when it leaves", %{
      config: config
    } do
      future = spawn_peer(config, @n_plus_2)

      eventually(fn ->
        match?(
          {:error,
           {:incompatible_format,
            %{reason: :version_gap, min_read_version: 3, max_write_version: 2}}},
          Membership.write_format(config)
        )
      end)

      refute Membership.supports?(config, :page_sidecar)
      refute Membership.supports?(config, :pipeline)

      stop_peer(config, future)

      eventually(fn ->
        match?({:ok, %{version: 2}}, Membership.write_format(config))
      end)

      assert Membership.supports?(config, :page_sidecar)
    end

    test "end-to-end mixed-version write, converge, rollback, and restore", %{config: config} do
      world = setup_world()
      on_exit(fn -> File.rm_rf(world.dir) end)
      world = %{world | ctx: Map.put(world.ctx, :page_sidecar, 0)}

      owner = new_owner(world, "rolling.db")

      # Step 1: homogeneous N -> TXID 1 tagged format 2 with sidecar.
      {:ok, owner} =
        write(world, owner, [{:put, 1, 300}], 1, format: Membership.write_format(config))

      k1 = Keys.segment(world.ctx.prefix, cell(), 0, 1, 1)
      assert {:ok, _, _, %{"format" => "2"}} = world.mod.get(world.cfg, k1)
      assert match?({:ok, _, _, _}, world.mod.get(world.cfg, Keys.sidecar(k1)))

      # Step 2: N-1 peer joins (rolling upgrade or rollback) -> TXID 2 tagged format 1, no sidecar.
      peer = spawn_peer(config, @n_minus_1)
      eventually(fn -> match?({:ok, %{version: 1}}, Membership.write_format(config)) end)

      {:ok, owner} =
        write(world, owner, [{:put, 2, 300}], 1, format: Membership.write_format(config))

      k2 = Keys.segment(world.ctx.prefix, cell(), 0, 2, 2)
      assert {:ok, body2, _, %{"format" => "1"}} = world.mod.get(world.cfg, k2)
      assert {:error, :not_found} = world.mod.get(world.cfg, Keys.sidecar(k2))
      assert {:ok, _} = LtxReader.decode(body2)

      # Step 3: N-1 peer drains out -> cluster returns to N -> TXID 3 tagged format 2 with sidecar.
      stop_peer(config, peer)
      eventually(fn -> match?({:ok, %{version: 2}}, Membership.write_format(config)) end)

      {:ok, owner} =
        write(world, owner, [{:put, 3, 300}], 1, format: Membership.write_format(config))

      k3 = Keys.segment(world.ctx.prefix, cell(), 0, 3, 3)
      assert {:ok, _, _, %{"format" => "2"}} = world.mod.get(world.cfg, k3)
      assert match?({:ok, _, _, _}, world.mod.get(world.cfg, Keys.sidecar(k3)))

      # Full restore across mixed N / N-1 / N segments reproduces the exact database.
      assert {:ok, %{txid: 3}, restored_dump} = restore(world, :latest)
      assert restored_dump == ReplicationHelpers.dump(owner.conn)
    end
  end
end
