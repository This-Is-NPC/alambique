defmodule Alambique.EncryptionTest do
  @moduledoc "Optional per-cell client-side AEAD envelope encryption tests."
  use ExUnit.Case, async: true

  import Alambique.CellHelpers

  alias Alambique.{Compaction, Config, Crypto, KeyProvider, Replication}
  alias Alambique.Replication.{Codec, Keys, Objects, Replicator, Retry}
  alias AlambiqueTestkit.MemoryStore

  @schema [{1, "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)"}]

  defmodule MemoryKeyProvider do
    @moduledoc false
    @behaviour Alambique.KeyProvider

    def start(opts \\ []) do
      secret = Keyword.get(opts, :secret, "super-secret-master-token")
      {:ok, pid} = Agent.start_link(fn -> %{active: %{}, keys: %{}, shredded: MapSet.new()} end)
      %{agent: pid, secret: secret}
    end

    def put_key(%{agent: pid}, cell_id, key_id, key) do
      Agent.update(pid, fn state ->
        cell_keys = state.keys |> Map.get(cell_id, %{}) |> Map.put(key_id, key)

        %{
          state
          | active: Map.put(state.active, cell_id, key_id),
            keys: Map.put(state.keys, cell_id, cell_keys),
            shredded: MapSet.delete(state.shredded, cell_id)
        }
      end)
    end

    def rotate(cfg, cell_id, new_key_id, new_key \\ :crypto.strong_rand_bytes(32)) do
      put_key(cfg, cell_id, new_key_id, new_key)
      {new_key_id, new_key}
    end

    def shred(%{agent: pid}, cell_id) do
      Agent.update(pid, fn state ->
        %{
          state
          | active: Map.delete(state.active, cell_id),
            keys: Map.delete(state.keys, cell_id),
            shredded: MapSet.put(state.shredded, cell_id)
        }
      end)
    end

    @impl Alambique.KeyProvider
    def conceal(%{secret: secret} = cfg) when is_binary(secret) do
      %{cfg | secret: fn -> secret end}
    end

    def conceal(cfg), do: cfg

    @impl Alambique.KeyProvider
    def fetch_key(%{agent: pid}, cell_id) do
      Agent.get_and_update(pid, fn state ->
        cond do
          MapSet.member?(state.shredded, cell_id) ->
            {{:error, :shredded}, state}

          Map.has_key?(state.active, cell_id) ->
            key_id = Map.fetch!(state.active, cell_id)
            key = state.keys |> Map.fetch!(cell_id) |> Map.fetch!(key_id)
            {{:ok, {key_id, key}}, state}

          true ->
            key_id = "v1"
            key = :crypto.strong_rand_bytes(32)
            cell_keys = %{key_id => key}

            next = %{
              state
              | active: Map.put(state.active, cell_id, key_id),
                keys: Map.put(state.keys, cell_id, cell_keys)
            }

            {{:ok, {key_id, key}}, next}
        end
      end)
    end

    @impl Alambique.KeyProvider
    def fetch_key(%{agent: pid}, cell_id, key_id) do
      Agent.get(pid, fn state ->
        if MapSet.member?(state.shredded, cell_id) do
          {:error, :shredded}
        else
          case get_in(state.keys, [cell_id, key_id]) do
            nil -> {:error, :key_not_found}
            key -> {:ok, key}
          end
        end
      end)
    end
  end

  defmodule PlainProvider do
    @moduledoc false
    @behaviour Alambique.KeyProvider

    @impl true
    def fetch_key(%{mode: :bad_size}, _cell), do: {:ok, {"v1", <<1, 2, 3>>}}
    def fetch_key(%{mode: :bad_key_id}, _cell), do: {:ok, {"", :crypto.strong_rand_bytes(32)}}

    def fetch_key(%{mode: :long_key_id}, _cell),
      do: {:ok, {String.duplicate("a", 1_025), :crypto.strong_rand_bytes(32)}}

    def fetch_key(%{mode: :weird}, _cell), do: :unexpected
    def fetch_key(%{mode: :crash}, _cell), do: raise("provider boom")
    def fetch_key(%{key: key, key_id: key_id}, _cell), do: {:ok, {key_id, key}}

    @impl true
    def fetch_key(%{mode: :bad_size}, _cell, _id), do: {:ok, <<1, 2, 3>>}
    def fetch_key(%{mode: :weird}, _cell, _id), do: :unexpected
    def fetch_key(%{mode: :crash}, _cell, _id), do: raise("version boom")
    def fetch_key(%{key: key}, _cell, _id), do: {:ok, key}
  end

  defmodule IncompleteProvider do
    @moduledoc false
    def fetch_key(_cfg, _cell), do: {:error, :nope}
  end

  defp flip_byte(bin, offset) do
    <<prefix::binary-size(offset), byte::8, suffix::binary>> = bin
    <<prefix::binary, Bitwise.bxor(byte, 0xFF)::8, suffix::binary>>
  end

  defp list_ltx_keys(store_config, prefix, cell) do
    {:ok, keys, nil} = MemoryStore.list(store_config, Keys.files_prefix(prefix, cell), nil, 1_000)
    Enum.filter(keys, &String.ends_with?(&1, ".ltx"))
  end

  defp wipe_local_cell(inst, cell) do
    config = Config.fetch!(inst)
    File.rm_rf!(Alambique.Cell.Local.dir(config, cell))
    assert :none == Alambique.owner(inst, cell)
  end

  describe "Config.Crypto and Config :encryption option" do
    setup do
      setup_store()
    end

    defp base_opts(ctx, extra \\ []) do
      Keyword.merge(
        [
          name: :"enc_cfg_#{System.unique_integer([:positive])}",
          store: ctx.store,
          prefix: "enc-cfg",
          data_dir: Path.join(ctx.dir, "cfg-#{System.unique_integer([:positive])}"),
          node_id: "enc-cfg"
        ],
        extra
      )
    end

    test "defaults to nil when omitted, false, or nil", ctx do
      assert Config.build(base_opts(ctx)).encryption == nil
      assert Config.build(base_opts(ctx, encryption: false)).encryption == nil
      assert Config.build(base_opts(ctx, encryption: nil)).encryption == nil
    end

    test "validates provider and allow_plaintext and conceals provider config", ctx do
      kp_cfg = MemoryKeyProvider.start(secret: "TOP_SECRET_KMS_CREDENTIAL")
      config = Config.build(base_opts(ctx, encryption: [provider: {MemoryKeyProvider, kp_cfg}]))

      assert %{provider: {MemoryKeyProvider, {:concealed, fun}}, allow_plaintext: true} =
               config.encryption

      assert is_function(fun, 0)
      refute inspect(config) =~ "TOP_SECRET_KMS_CREDENTIAL"
      refute inspect(config.encryption) =~ "TOP_SECRET_KMS_CREDENTIAL"

      # Conceal is idempotent and also works for providers without c:conceal/1.
      assert KeyProvider.conceal(config.encryption.provider) == config.encryption.provider

      plain_cfg = %{key_id: "v1", key: :crypto.strong_rand_bytes(32), token: "RAW_TOKEN_99"}

      plain_built =
        Config.build(
          base_opts(ctx,
            encryption: [provider: {PlainProvider, plain_cfg}, allow_plaintext: false]
          )
        )

      assert plain_built.encryption.allow_plaintext == false
      refute inspect(plain_built) =~ "RAW_TOKEN_99"

      # repl_ctx attaches encryption and suppresses page_sidecar when enabled.
      {:ok, location} = Alambique.Placement.locate(config, "cell-1")
      enc_ctx = Config.repl_ctx(config, location)
      assert enc_ctx.encryption == config.encryption
      assert enc_ctx.page_sidecar == nil

      off = Config.build(base_opts(ctx, lazy_restore: [page_sidecar: true]))
      {:ok, loc_off} = Alambique.Placement.locate(off, "cell-1")
      plain_repl = Config.repl_ctx(off, loc_off)
      refute Map.has_key?(plain_repl, :encryption)
      assert plain_repl.page_sidecar == off.lazy_restore.verify_bytes
    end

    test "rejects invalid :encryption options", ctx do
      kp_cfg = MemoryKeyProvider.start()

      cases = [
        {:on, ~r/:encryption must be false or a keyword list/},
        {[provider: {MemoryKeyProvider, kp_cfg}, bogus: 1], ~r/unknown :encryption options/},
        {[], ~r/:encryption :provider is required/},
        {[provider: :not_a_tuple], ~r/:encryption :provider must be/},
        {[provider: {nil, nil}], ~r/:encryption :provider must be/},
        {[provider: {IncompleteProvider, %{}}], ~r/must implement Alambique.KeyProvider/},
        {[provider: {NoSuchKeyProviderMod, %{}}], ~r/must implement Alambique.KeyProvider/},
        {[provider: {MemoryKeyProvider, kp_cfg}, allow_plaintext: :yes],
         ~r/:allow_plaintext must be true or false/}
      ]

      for {bad, pattern} <- cases do
        assert_raise ArgumentError, pattern, fn ->
          Config.build(base_opts(ctx, encryption: bad))
        end
      end
    end
  end

  describe "KeyProvider error validation" do
    test "validates key size, key_id, malformed responses, and crashes" do
      for {mode, expected} <- [
            {:bad_size, :invalid_key_size},
            {:bad_key_id, :invalid_key_id},
            {:long_key_id, :invalid_key_id},
            {:weird, :invalid_provider_response}
          ] do
        assert {:error, {:key_error, ^expected}} =
                 KeyProvider.fetch_active({PlainProvider, %{mode: mode}}, "cell-1")
      end

      assert {:error, {:key_error, {:provider_crashed, :error, %RuntimeError{}}}} =
               KeyProvider.fetch_active({PlainProvider, %{mode: :crash}}, "cell-1")

      assert {:error, {:key_error, :invalid_key_size}} =
               KeyProvider.fetch_version({PlainProvider, %{mode: :bad_size}}, "cell-1", "v1")

      assert {:error, {:key_error, :invalid_provider_response}} =
               KeyProvider.fetch_version({PlainProvider, %{mode: :weird}}, "cell-1", "v1")

      assert {:error, {:key_error, {:provider_crashed, :error, %RuntimeError{}}}} =
               KeyProvider.fetch_version({PlainProvider, %{mode: :crash}}, "cell-1", "v1")
    end
  end

  describe "Crypto envelope unit tests" do
    test "round-trips normal, empty, and large payloads with randomized DEK/IV" do
      kp = {MemoryKeyProvider, MemoryKeyProvider.start()}
      key = "app/cells/cell-a/0000/0000000000000001-0000000000000001.ltx"

      for payload <- ["", "hello world", :crypto.strong_rand_bytes(100_000)] do
        assert {:ok, env1} = Crypto.seal(kp, "cell-a", key, payload)
        assert {:ok, env2} = Crypto.seal(kp, "cell-a", key, payload)
        assert Crypto.encrypted?(env1)
        refute Crypto.encrypted?(payload)
        assert env1 != env2
        assert {:ok, "v1"} = Crypto.key_id(env1)
        assert {:ok, ^payload} = Crypto.open(kp, "cell-a", key, env1)
        assert {:ok, ^payload} = Crypto.open(kp, "cell-a", key, env2)
      end
    end

    test "supports key rotation (v1 -> v2) and crypto-shredding" do
      kp_cfg = MemoryKeyProvider.start()
      kp = {MemoryKeyProvider, kp_cfg}
      k1 = "app/cells/tenant-1/0000/0000000000000001-0000000000000001.ltx"
      k2 = "app/cells/tenant-1/0000/0000000000000002-0000000000000002.ltx"

      {:ok, env_v1} = Crypto.seal(kp, "tenant-1", k1, "payload-v1")
      assert {:ok, "v1"} = Crypto.key_id(env_v1)

      MemoryKeyProvider.rotate(kp_cfg, "tenant-1", "v2")
      {:ok, env_v2} = Crypto.seal(kp, "tenant-1", k2, "payload-v2")
      assert {:ok, "v2"} = Crypto.key_id(env_v2)

      assert {:ok, "payload-v1"} = Crypto.open(kp, "tenant-1", k1, env_v1)
      assert {:ok, "payload-v2"} = Crypto.open(kp, "tenant-1", k2, env_v2)

      MemoryKeyProvider.shred(kp_cfg, "tenant-1")
      assert {:error, {:key_error, :shredded}} = Crypto.open(kp, "tenant-1", k1, env_v1)
      assert {:error, {:key_error, :shredded}} = Crypto.open(kp, "tenant-1", k2, env_v2)
      assert {:error, {:key_error, :shredded}} = Crypto.seal(kp, "tenant-1", k2, "new")
    end

    test "rejects every form of tampering, truncation, trailing bytes, replay, and wrong KEK" do
      kek = :crypto.strong_rand_bytes(32)
      wrong_kek = :crypto.strong_rand_bytes(32)
      cell = "cell-tamper"
      obj_key = "app/cells/cell-tamper/0000/0000000000000001-0000000000000001.ltx"
      plaintext = "sensitive sqlite page payload 1234567890"

      env = Crypto.seal_with_key("k1", kek, cell, obj_key, plaintext)
      assert {:ok, ^plaintext} = Crypto.open_with_key(kek, cell, obj_key, env)

      # Header offsets:
      # 0..5   magic ("ALMENC")
      # 6      version (1)
      # 7..8   key_id_len (2)
      # 9..10  key_id ("k1")
      # 11..22 wrap_iv (12)
      # 23..54 wrapped_dek (32)
      # 55..70 wrap_tag (16)
      # 71..82 payload_iv (12)
      # 83..90 payload_len (8)
      # 91..(91+len-1) ciphertext
      # last 16 bytes  payload_tag

      # Flipped magic
      assert {:error, {:decryption_failed, :invalid_header}} =
               Crypto.open_with_key(kek, cell, obj_key, flip_byte(env, 0))

      # Unsupported version
      assert {:error, {:decryption_failed, {:unsupported_version, 2}}} =
               Crypto.open_with_key(
                 kek,
                 cell,
                 obj_key,
                 <<"ALMENC", 2::8, binary_part(env, 7, byte_size(env) - 7)::binary>>
               )

      # Invalid key_id_len (0 and > 1024)
      assert {:error, {:decryption_failed, :invalid_header}} =
               Crypto.open_with_key(kek, cell, obj_key, <<"ALMENC", 1::8, 0::16, "rest">>)

      assert {:error, {:decryption_failed, :invalid_header}} =
               Crypto.open_with_key(kek, cell, obj_key, <<"ALMENC", 1::8, 1025::16, "rest">>)

      # Truncations across header and payload
      assert {:error, {:decryption_failed, :truncated}} =
               Crypto.open_with_key(kek, cell, obj_key, "ALMENC")

      assert {:error, {:decryption_failed, :truncated}} =
               Crypto.open_with_key(kek, cell, obj_key, <<"ALMENC", 1::8, 0>>)

      assert {:error, {:decryption_failed, :truncated}} =
               Crypto.open_with_key(kek, cell, obj_key, binary_part(env, 0, 20))

      assert {:error, {:decryption_failed, :truncated}} =
               Crypto.open_with_key(kek, cell, obj_key, binary_part(env, 0, byte_size(env) - 1))

      # Trailing bytes
      assert {:error, {:decryption_failed, :trailing_bytes}} =
               Crypto.open_with_key(kek, cell, obj_key, env <> <<0>>)

      # Wrap IV, wrapped DEK, wrap tag bit-flips
      assert {:error, {:decryption_failed, :dek_unwrap_failed}} =
               Crypto.open_with_key(kek, cell, obj_key, flip_byte(env, 11))

      assert {:error, {:decryption_failed, :dek_unwrap_failed}} =
               Crypto.open_with_key(kek, cell, obj_key, flip_byte(env, 30))

      assert {:error, {:decryption_failed, :dek_unwrap_failed}} =
               Crypto.open_with_key(kek, cell, obj_key, flip_byte(env, 60))

      # Payload IV, ciphertext, payload tag bit-flips
      assert {:error, {:decryption_failed, :payload_auth_failed}} =
               Crypto.open_with_key(kek, cell, obj_key, flip_byte(env, 75))

      assert {:error, {:decryption_failed, :payload_auth_failed}} =
               Crypto.open_with_key(kek, cell, obj_key, flip_byte(env, 95))

      assert {:error, {:decryption_failed, :payload_auth_failed}} =
               Crypto.open_with_key(kek, cell, obj_key, flip_byte(env, byte_size(env) - 1))

      # Tampered key_id with same KEK fails payload AAD authentication
      assert {:error, {:decryption_failed, :payload_auth_failed}} =
               Crypto.open_with_key(kek, cell, obj_key, flip_byte(env, 9))

      # Wrong KEK
      assert {:error, {:decryption_failed, :dek_unwrap_failed}} =
               Crypto.open_with_key(wrong_kek, cell, obj_key, env)

      # Cross-cell replay (same KEK, different cell_id)
      assert {:error, {:decryption_failed, :dek_unwrap_failed}} =
               Crypto.open_with_key(kek, "other-cell", obj_key, env)

      # Swapped object key replay (same cell & KEK, different object_key)
      other_key = "app/cells/cell-tamper/0000/0000000000000002-0000000000000002.ltx"

      assert {:error, {:decryption_failed, :dek_unwrap_failed}} =
               Crypto.open_with_key(kek, cell, other_key, env)

      # key_id/1 rejects invalid header
      assert {:error, {:decryption_failed, :invalid_header}} = Crypto.key_id("LTX1plain")
    end
  end

  describe "Replication.Codec unit tests" do
    test "extracts cell IDs only for LTX segment and snapshot keys" do
      seg = Keys.segment("app", "tenant-42", 0, 1, 1)
      snap = Keys.snapshot("app", "tenant-42", 5)
      sidecar = Keys.sidecar(seg)
      chain = Keys.chain("app", "tenant-42")

      assert {:ok, "tenant-42"} = Codec.cell_from_key("app", seg)
      assert {:ok, "tenant-42"} = Codec.cell_from_key("app", snap)
      assert :not_cell_object == Codec.cell_from_key("app", sidecar)
      assert :not_cell_object == Codec.cell_from_key("app", chain)
      assert :not_cell_object == Codec.cell_from_key("other", seg)
    end

    test "handles encryption enabled, plaintext migration policy, and disabled modes" do
      kp = KeyProvider.conceal({MemoryKeyProvider, MemoryKeyProvider.start()})
      key = Keys.segment("app", "c1", 0, 1, 1)

      ctx_allow = %{encryption: %{provider: kp, allow_plaintext: true}}
      ctx_strict = %{encryption: %{provider: kp, allow_plaintext: false}}
      ctx_off = %{}

      assert Codec.enabled?(ctx_allow)
      refute Codec.enabled?(ctx_off)

      # Passthrough when disabled
      assert {:ok, "LTX1plain", %{}} = Codec.encode(ctx_off, "c1", key, "LTX1plain")
      assert {:ok, "LTX1plain"} = Codec.decode(ctx_off, "c1", key, "LTX1plain", %{})

      # Seal + decode when enabled
      assert {:ok, sealed, %{"enc" => "aead-v1"} = meta} =
               Codec.encode(ctx_allow, "c1", key, "LTX1secret")

      assert Codec.encrypted_object?(sealed, meta)
      assert {:ok, "LTX1secret"} = Codec.decode(ctx_allow, "c1", key, sealed, meta)
      assert {:ok, "LTX1secret"} = Codec.decode(ctx_strict, "c1", key, sealed, %{})

      # Legacy plaintext migration
      assert {:ok, "LTX1legacy"} = Codec.decode(ctx_allow, "c1", key, "LTX1legacy", %{})

      assert {:error, {:unencrypted_object, ^key}} =
               Codec.decode(ctx_strict, "c1", key, "LTX1legacy", %{})

      # Metadata claiming encryption on non-ALMENC bytes or unknown algorithm
      assert {:error, {:decryption_failed, :invalid_header}} =
               Codec.decode(ctx_allow, "c1", key, "LTX1tampered", %{"enc" => "aead-v1"})

      assert {:error, {:decryption_failed, {:unsupported_encryption, "aead-v99"}}} =
               Codec.decode(ctx_allow, "c1", key, sealed, %{"enc" => "aead-v99"})

      # Encrypted object read with encryption disabled
      assert {:error, {:decryption_failed, :encryption_not_configured}} =
               Codec.decode(ctx_off, "c1", key, sealed, meta)

      assert {:error, {:decryption_failed, :encryption_not_configured}} =
               Codec.decode(ctx_off, "c1", key, "anything", %{"enc" => "aead-v1"})
    end
  end

  describe "end-to-end encrypted cell lifecycle" do
    setup do
      env = setup_store()
      kp_cfg = MemoryKeyProvider.start()
      Map.put(env, :kp_cfg, kp_cfg)
    end

    test "encrypts objects in store, restores on wake, and falls back from lazy restore", ctx do
      secret_marker = "CONFIDENTIAL_CUSTOMER_RECORD_987654321"

      inst =
        start_instance(ctx,
          migrations: @schema,
          encryption: [provider: {MemoryKeyProvider, ctx.kp_cfg}],
          lazy_restore: [min_bytes: 0, page_sidecar: true]
        )

      cell = unique_cell()

      assert {:ok, _} =
               Alambique.execute(inst, cell, "INSERT INTO notes (body) VALUES (?)", [
                 secret_marker
               ])

      assert {:ok, _} =
               Alambique.execute(inst, cell, "INSERT INTO notes (body) VALUES (?)", ["second row"])

      # Inspect raw objects in the store directly: every .ltx must be ciphertext.
      ltx_keys = list_ltx_keys(ctx.store_config, "cells-test", cell)
      assert ltx_keys != []

      for key <- ltx_keys do
        {:ok, raw, _etag, meta} = MemoryStore.get(ctx.store_config, key)
        assert Crypto.encrypted?(raw)
        assert meta["enc"] == "aead-v1"
        refute raw =~ secret_marker
        refute raw =~ "SQLite format 3"
        refute String.starts_with?(raw, "LTX1")
      end

      # No page-hash sidecars were written when encryption is enabled.
      {:ok, all_keys, nil} =
        MemoryStore.list(ctx.store_config, Keys.files_prefix("cells-test", cell), nil, 1_000)

      refute Enum.any?(all_keys, &String.ends_with?(&1, ".pages"))

      # Hibernate, wipe local disk, and wake from encrypted store.
      assert :ok = Alambique.hibernate(inst, cell)
      wipe_local_cell(inst, cell)

      assert {:ok, %{rows: [[1, ^secret_marker], [2, "second row"]]}} =
               Alambique.query(inst, cell, "SELECT id, body FROM notes ORDER BY id")
    end

    test "detects tampered store objects and refuses restore", ctx do
      inst =
        start_instance(ctx,
          migrations: @schema,
          encryption: [provider: {MemoryKeyProvider, ctx.kp_cfg}]
        )

      cell = unique_cell()

      assert {:ok, _} =
               Alambique.execute(inst, cell, "INSERT INTO notes (body) VALUES (?)", ["ok"])

      assert :ok = Alambique.hibernate(inst, cell)
      wipe_local_cell(inst, cell)

      [key | _] = list_ltx_keys(ctx.store_config, "cells-test", cell)
      {:ok, raw, etag, meta} = MemoryStore.get(ctx.store_config, key)
      tampered = flip_byte(raw, byte_size(raw) - 5)
      assert {:ok, _} = MemoryStore.put(ctx.store_config, key, tampered, {:if_match, etag}, meta)

      dest = Path.join(ctx.dir, "tampered.db")

      assert {:error, {:decryption_failed, :payload_auth_failed}} =
               Replication.restore(repl_ctx(inst, cell), cell, dest, :latest)

      assert {:error, _} = Alambique.query(inst, cell, "SELECT body FROM notes")
    end

    test "supports key rotation, compaction, rewind, and per-cell crypto-shredding", ctx do
      inst =
        start_instance(ctx,
          migrations: @schema,
          compaction: false,
          encryption: [provider: {MemoryKeyProvider, ctx.kp_cfg}]
        )

      cell = unique_cell()
      other_cell = unique_cell()

      # Write under v1
      assert {:ok, _} =
               Alambique.execute(inst, cell, "INSERT INTO notes (body) VALUES (?)", ["SECRET_V1"])

      assert {:ok, _} =
               Alambique.execute(inst, other_cell, "INSERT INTO notes (body) VALUES (?)", [
                 "OTHER_CELL_DATA"
               ])

      {:ok, %{txid: rewind_target}} = Alambique.position(inst, cell)

      # Rotate cell key to v2 and write more batches
      MemoryKeyProvider.rotate(ctx.kp_cfg, cell, "v2")

      for i <- 2..5 do
        assert {:ok, _} =
                 Alambique.execute(inst, cell, "INSERT INTO notes (body) VALUES (?)", [
                   "SECRET_V2_#{i}"
                 ])
      end

      # Verify both v1 and v2 envelopes exist in the store
      key_ids =
        ctx.store_config
        |> list_ltx_keys("cells-test", cell)
        |> Enum.map(fn key ->
          {:ok, raw, _etag, _meta} = MemoryStore.get(ctx.store_config, key)
          {:ok, kid} = Crypto.key_id(raw)
          kid
        end)
        |> MapSet.new()

      assert MapSet.member?(key_ids, "v1")
      assert MapSet.member?(key_ids, "v2")

      # Compact segments & build a snapshot from the store (no hold)
      rctx = repl_ctx(inst, cell)

      assert {:ok, summary} =
               Compaction.run(rctx, cell, fanout: 2, snapshot_interval_txids: 3, max_level: 2)

      assert summary.merges > 0
      assert is_integer(summary.snapshot)

      # Verify compacted outputs and snapshot are ciphertext in the store
      compacted_keys = list_ltx_keys(ctx.store_config, "cells-test", cell)
      assert Enum.any?(compacted_keys, &String.contains?(&1, "/0009/"))
      assert Enum.any?(compacted_keys, &String.contains?(&1, "/0001/"))

      for key <- compacted_keys do
        {:ok, raw, _etag, meta} = MemoryStore.get(ctx.store_config, key)
        assert Crypto.encrypted?(raw)
        assert meta["enc"] == "aead-v1"
        refute raw =~ "SECRET_V1"
        refute raw =~ "SECRET_V2_"
      end

      # Hibernate, wipe local files, and restore from compacted encrypted snapshot
      assert :ok = Alambique.hibernate(inst, cell)
      wipe_local_cell(inst, cell)

      assert {:ok, %{rows: rows}} =
               Alambique.query(inst, cell, "SELECT body FROM notes ORDER BY id")

      assert List.flatten(rows) == [
               "SECRET_V1",
               "SECRET_V2_2",
               "SECRET_V2_3",
               "SECRET_V2_4",
               "SECRET_V2_5"
             ]

      # Rewind back to rewind_target (only SECRET_V1)
      assert {:ok, %{to: ^rewind_target}} = Alambique.rewind(inst, cell, {:txid, rewind_target})
      wipe_local_cell(inst, cell)

      assert {:ok, %{rows: [["SECRET_V1"]]}} =
               Alambique.query(inst, cell, "SELECT body FROM notes ORDER BY id")

      # Crypto-shred `cell` and verify it becomes unrecoverable while `other_cell` stays intact
      assert :ok = Alambique.hibernate(inst, cell)
      assert :ok = Alambique.hibernate(inst, other_cell)
      wipe_local_cell(inst, cell)
      MemoryKeyProvider.shred(ctx.kp_cfg, cell)

      dest = Path.join(ctx.dir, "shredded.db")

      assert {:error, {:key_error, :shredded}} =
               Replication.restore(repl_ctx(inst, cell), cell, dest, :latest)

      assert {:ok, %{rows: [["OTHER_CELL_DATA"]]}} =
               Alambique.query(inst, other_cell, "SELECT body FROM notes ORDER BY id")
    end

    test "supports legacy plaintext migration and refuses encrypted data without config", ctx do
      cell = unique_cell()

      # 1. Write legacy plaintext data with encryption off
      plain_inst = start_instance(ctx, migrations: @schema, compaction: false)

      assert {:ok, _} =
               Alambique.execute(plain_inst, cell, "INSERT INTO notes (body) VALUES (?)", [
                 "legacy-row"
               ])

      assert :ok = Alambique.hibernate(plain_inst, cell)
      stop_supervised!(plain_inst)

      # 2. Strict encrypted instance (allow_plaintext: false) refuses legacy plaintext
      strict_inst =
        start_instance(ctx,
          migrations: @schema,
          compaction: false,
          encryption: [provider: {MemoryKeyProvider, ctx.kp_cfg}, allow_plaintext: false]
        )

      assert {:error, {:unencrypted_object, _key}} =
               Replication.restore(
                 repl_ctx(strict_inst, cell),
                 cell,
                 Path.join(ctx.dir, "strict.db"),
                 :latest
               )

      stop_supervised!(strict_inst)

      # 3. Migration encrypted instance (allow_plaintext: true) reads plaintext and writes encrypted
      migr_inst =
        start_instance(ctx,
          migrations: @schema,
          compaction: false,
          encryption: [provider: {MemoryKeyProvider, ctx.kp_cfg}, allow_plaintext: true]
        )

      assert {:ok, %{rows: [["legacy-row"]]}} =
               Alambique.query(migr_inst, cell, "SELECT body FROM notes ORDER BY id")

      assert {:ok, _} =
               Alambique.execute(migr_inst, cell, "INSERT INTO notes (body) VALUES (?)", [
                 "encrypted-row"
               ])

      assert :ok = Alambique.hibernate(migr_inst, cell)
      wipe_local_cell(migr_inst, cell)

      # Restore mixed plaintext + encrypted chain cleanly
      assert {:ok, %{rows: [["legacy-row"], ["encrypted-row"]]}} =
               Alambique.query(migr_inst, cell, "SELECT body FROM notes ORDER BY id")

      assert :ok = Alambique.hibernate(migr_inst, cell)
      stop_supervised!(migr_inst)

      # 4. Unencrypted instance refuses encrypted objects on restore and head
      unenc_inst = start_instance(ctx, migrations: @schema, compaction: false)
      unenc_ctx = repl_ctx(unenc_inst, cell)

      assert {:error, {:decryption_failed, :encryption_not_configured}} =
               Replication.restore(unenc_ctx, cell, Path.join(ctx.dir, "unenc.db"), :latest)

      assert {:error, {:decryption_failed, :encryption_not_configured}} =
               Replication.head(unenc_ctx, cell)
    end

    test "upload retry after lost_ack accepts previously landed encrypted object", ctx do
      inst =
        start_instance(ctx,
          migrations: @schema,
          compaction: false,
          encryption: [provider: {MemoryKeyProvider, ctx.kp_cfg}]
        )

      cell = unique_cell()
      rctx = repl_ctx(inst, cell)

      db_path = Path.join(ctx.dir, "retry-enc.db")
      {:ok, conn} = Alambique.Sqlite.open(db_path)
      {:ok, _} = Alambique.Sqlite.run(conn, "CREATE TABLE t (x INTEGER)", [])
      {:ok, _} = Alambique.Sqlite.run(conn, "INSERT INTO t VALUES (42)", [])

      repl = Replicator.new(cell, db_path, 4096, 1)
      {:ok, _next, up} = Replicator.encode(repl, rctx, :batch, conn: conn)
      :ok = Alambique.Sqlite.close(conn)

      # First upload lands in store then returns an error (lost_ack), so a
      # fresh Replicator.upload call generates new random DEK/IV and collides.
      fault = MemoryStore.inject(ctx.store_config, kind: :lost_ack, ops: [:put], times: 1)
      assert :ok == Replicator.upload(up, rctx, deadline: Retry.deadline_in(5_000))
      MemoryStore.remove(ctx.store_config, fault)

      # Second independent upload call with fresh random DEK/IV sees collision
      # at same epoch, decrypts stored ciphertext, matches plaintext, returns :ok.
      assert :ok == Replicator.upload(up, rctx, deadline: Retry.deadline_in(5_000))

      # Objects.fetch_range with wrong ETag returns {:error, {:changed, key}}
      assert {:error, {:changed, _}} =
               Objects.fetch_range(rctx, up.key, 0, 100, Retry.deadline_in(5_000), "wrong-etag")
    end
  end
end
