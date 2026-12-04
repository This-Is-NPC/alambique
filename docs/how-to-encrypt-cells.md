# How to encrypt cells

**The question:** how do I enable client-side envelope encryption for cell
segments and snapshots, rotate keys, migrate existing plaintext cells, and
crypto-shred a cell?

This guide stands alone. The examples use placeholder names: an instance named
`:demo`, a provider module `MyApp.KeyProvider`, and cells `"org-1"` and
`"org-2"`. Output blocks show the shape of each result; exact values depend on
your store and keys.

## Prerequisites

- A running Alambique instance ([how-to-call-cells.md](how-to-call-cells.md)).
- A key management system or secret store capable of storing and resolving
  per-cell 32-byte Key Encryption Keys (KEKs) by `(cell_id, key_id)`.
- Every node serving the same prefix must share access to the same key
  material.

## 1. Implement `Alambique.KeyProvider`

Create a module implementing the `Alambique.KeyProvider` behaviour with two
required callbacks:

- `fetch_key(config, cell_id)` — returns `{:ok, {key_id, key}}` for writes,
  where `key_id` is an opaque non-empty string up to 1,024 bytes and `key` is a
  32-byte binary KEK.
- `fetch_key(config, cell_id, key_id)` — returns `{:ok, key}` (a 32-byte binary
  KEK) to decrypt historical objects sealed under `key_id`.

Optionally implement `conceal/1` to hide secret fields inside closures. Even
without `conceal/1`, `Alambique.Config.Crypto` wraps the provider config in an
opaque closure via `Alambique.KeyProvider.conceal/1` so credentials and keys do
not appear in `inspect/1`, crash reports, or process dumps.

The example below uses an in-memory `Agent` for illustration. In production,
back these callbacks with your KMS, HSM, or encrypted key store:

```elixir
defmodule MyApp.KeyProvider do
  @behaviour Alambique.KeyProvider

  def start_link(opts \\ []) do
    secret = Keyword.get(opts, :api_token, "kms-token")
    {:ok, pid} = Agent.start_link(fn -> %{active: %{}, keys: %{}, shredded: MapSet.new()} end)
    {:ok, %{agent: pid, api_token: secret}}
  end

  def rotate(%{agent: pid}, cell_id, new_key_id, new_key \\ :crypto.strong_rand_bytes(32)) do
    Agent.update(pid, fn state ->
      cell_keys = state.keys |> Map.get(cell_id, %{}) |> Map.put(new_key_id, new_key)

      %{
        state
        | active: Map.put(state.active, cell_id, new_key_id),
          keys: Map.put(state.keys, cell_id, cell_keys),
          shredded: MapSet.delete(state.shredded, cell_id)
      }
    end)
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
  def conceal(%{api_token: token} = cfg) when is_binary(token) do
    %{cfg | api_token: fn -> token end}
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

          next = %{
            state
            | active: Map.put(state.active, cell_id, key_id),
              keys: Map.put(state.keys, cell_id, %{key_id => key})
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
```

## 2. Enable `:encryption` on the instance

Pass `:encryption` in the instance options with `:provider` and (optionally)
`:allow_plaintext` (defaults to `true`):

```elixir
{:ok, provider_cfg} = MyApp.KeyProvider.start_link()

children = [
  {Alambique,
   name: :demo,
   store: {Alambique.Store.S3, s3_config},
   prefix: "myapp",
   data_dir: "/var/lib/myapp/cells",
   migrations: [{1, "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)"}],
   encryption: [
     provider: {MyApp.KeyProvider, provider_cfg},
     allow_plaintext: false
   ]}
]
```

Write and read a cell as usual:

```elixir
{:ok, _} = Alambique.execute(:demo, "org-1", "INSERT INTO notes (body) VALUES (?)", ["secret"])
{:ok, %{rows: [["secret"]]}} = Alambique.query(:demo, "org-1", "SELECT body FROM notes")
```

Expected result:

- Every uploaded segment and snapshot (`.ltx` object under
  `<prefix>/cells/<cell>/`) is sealed client-side in an AES-256-GCM envelope
  (`ALMENC` v1, metadata `"enc" => "aead-v1"`), with a fresh random 32-byte
  Data Encryption Key (DEK) and independent 96-bit nonces per object. See
  [segment-format.md](segment-format.md#authenticated-encryption-envelope) for
  the exact byte layout and AAD fields.
- Control objects (leases, markers, schema index, trash manifests) and change
  feed objects remain unencrypted. If your cells hold confidential data and you
  do not want row values in unencrypted feed objects, set `feed: false` or
  exclude sensitive tables and columns in `:feed`.
- Local SQLite files under `:data_dir` remain regular SQLite files on the node's
  disk; protect `:data_dir` with disk-level encryption if required.

## 3. Migrate existing plaintext cells

To turn encryption on for a deployment that already has plaintext cells in the
store without downtime:

1. Deploy every node with `allow_plaintext: true` (the default when
   `:encryption` is configured):

   ```elixir
   encryption: [
     provider: {MyApp.KeyProvider, provider_cfg},
     allow_plaintext: true
   ]
   ```

   Nodes with `allow_plaintext: true` read existing plaintext segments and
   snapshots while encrypting all new batches, compacted merges, and snapshots.
   Do not leave nodes with `encryption: false` in the cluster once encrypted
   writes start: an unencrypted node refuses encrypted objects with
   `{:error, {:decryption_failed, :encryption_not_configured}}`.

2. Ensure every live cell has a new encrypted snapshot covering its active
   chain (through background compaction or `Alambique.Compaction.run/3`) and
   allow retention and trash to remove superseded plaintext segments if you no
   longer need plaintext point-in-time targets.

3. Once no live cell's restore chain depends on plaintext objects, deploy with
   `allow_plaintext: false`:

   ```elixir
   encryption: [
     provider: {MyApp.KeyProvider, provider_cfg},
     allow_plaintext: false
   ]
   ```

Expected result: all subsequent restores reject any unencrypted `.ltx` object
with `{:error, {:unencrypted_object, key}}`.

## 4. Rotate a cell's key

Because every envelope records its `key_id` in the header, rotation requires no
downtime or immediate rewrite of historical objects:

1. Register a new key version in your provider so `fetch_key(cfg, cell_id)`
   returns `{:ok, {"v2", new_kek}}` while `fetch_key(cfg, cell_id, "v1")`
   continues returning `{:ok, old_kek}`:

   ```elixir
   MyApp.KeyProvider.rotate(provider_cfg, "org-1", "v2")
   ```

2. Subsequent writes, compaction merges, and snapshots for `"org-1"` are sealed
   with `"v2"`, while restores, `Alambique.rewind/4`, and `Alambique.clone/4`
   that read older segments sealed under `"v1"` resolve `"v1"` through
   `fetch_key/3`.

3. Retire `"v1"` only after a snapshot sealed under `"v2"` exists and retention
   plus trash have deleted every `"v1"` object that could still be read.

Expected result: mixed `"v1"` and `"v2"` chains restore, compact, and rewind
transparently without interrupting traffic.

## 5. Crypto-shred a cell

To make a cell's stored history cryptographically unrecoverable without waiting
for bucket-wide deletion or touching other cells:

1. Stop the cell from serving so no node holds an awake process or writes new
   batches (for example `Alambique.freeze(:demo, "org-1")` or
   `Alambique.hibernate(:demo, "org-1")`).
2. Revoke and delete all keys for `"org-1"` in your key provider so both
   `fetch_key/2` and `fetch_key/3` return `{:error, :shredded}` (or
   `{:error, :key_not_found}`):

   ```elixir
   MyApp.KeyProvider.shred(provider_cfg, "org-1")
   ```

3. Remove any cached local SQLite directory for `"org-1"` under `:data_dir` on
   nodes that recently served it (hibernated local files stay on disk until
   evicted by `:local_cache`).

Expected result: attempting to wake or restore `"org-1"` from the store fails
with `{:error, {:key_error, :shredded}}`, while `"org-2"` and all other cells
continue serving normally.

## 6. Understand the lazy-restore and sidecar trade-off

AES-256-GCM authenticates an entire `.ltx` object with a single 16-byte tag at
the end of the envelope. Serving individual SQLite pages by ranged reads before
verifying that tag would expose SQLite to unauthenticated ciphertext.

Therefore, when `:encryption` is enabled:

- **Lazy ranged restore is disabled.** `Alambique.Replication.Restore` ignores
  `:lazy` and downloads, authenticates, and decrypts each object in the restore
  chain whole before SQLite reads any page.
- **Page-hash sidecars are suppressed.** `Alambique.Config.repl_ctx/2` sets
  `page_sidecar: nil` even when `lazy_restore: [page_sidecar: true]` is
  configured, saving the extra sidecar PUTs because AEAD already authenticates
  every object whole.

To keep cold wake latency predictable under encryption, keep background
compaction enabled so restore chains stay short, and size `:local_cache` so
frequently accessed cells reuse their local files instead of restoring from the
store.

## Troubleshooting

- **`ArgumentError` at instance start.** `:encryption` must be `false`, `nil`,
  or a keyword list with `:provider` as `{module, config}` (where `module`
  exports `fetch_key/2` and `fetch_key/3`) and optional boolean
  `:allow_plaintext`.
- **`{:error, {:decryption_failed, :encryption_not_configured}}`.** An instance
  without `:encryption` attempted to read an encrypted segment or snapshot.
  Enable `:encryption` with the matching `Alambique.KeyProvider`.
- **`{:error, {:unencrypted_object, key}}`.** An instance with
  `allow_plaintext: false` encountered a plaintext segment or snapshot in the
  cell's chain. Switch temporarily to `allow_plaintext: true`, compact and
  snapshot the cell, and remove superseded plaintext objects before reenabling
  strict mode.
- **`{:error, {:decryption_failed, :dek_unwrap_failed}}` or
  `{:error, {:decryption_failed, :payload_auth_failed}}`.** Either the object
  was tampered with in storage, the provider returned the wrong KEK for the
  envelope's `key_id`, or the object was copied from another cell or key path
  (violating the AAD binding). Restores never fall back to an older chain after
  an authentication failure.
- **`{:error, {:key_error, :invalid_key_size}}` or
  `{:error, {:key_error, :invalid_key_id}}`.** Your `KeyProvider` returned a
  key whose byte size is not 32, or a `key_id` that is empty or longer than
  1,024 bytes.
- **`{:error, {:key_error, {:provider_crashed, kind, reason}}}`.** Your
  `KeyProvider` raised, threw, or exited during `fetch_key/2` or `fetch_key/3`.
- **Cell still readable after crypto-shredding.** Check whether a node still
  holds an awake process or a hibernated local file under `:data_dir`; freeze
  or hibernate the cell and remove its local cached directory.

## Next steps

- [segment-format.md](segment-format.md#authenticated-encryption-envelope) for
  the exact binary layout of `ALMENC` v1 envelopes and AAD bindings.
- [design.md](design.md), section 3.1, for the trust model and what remains
  unencrypted.
- [known-limitations.md](known-limitations.md) for deployment security limits
  and prefix isolation.
- [how-to-operate-a-cell.md](how-to-operate-a-cell.md) for inspecting,
  freezing, and restoring cells.
