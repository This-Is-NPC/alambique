# Segment format

This page records which file format Alambique replicates in, how it maps to
transactions, and how replication and restore use it.

## Format

Segments and snapshots are **LTX version 3**, the format of
[superfly/ltx](https://github.com/superfly/ltx), the one Litestream v0.5
writes. The files follow the specification of that repository, and the keys
follow the layout of Litestream's S3 replica client. Litestream 0.5.18
restores Alambique's replicas (see "Litestream compatibility"). Alambique
cannot apply files that Litestream writes.

Followed exactly: upstream `main` at commit
`f299ac5b951cdb69ed7a99e957b4ed66cba32560`, files `README.md`,
`ltx.go`, `encoder.go`, `decoder.go`, `checksum.go` and `compactor.go`. The
README of that commit says LTX files carry no version field and that versions
2 and 3 share the `LTX1` magic; we write and read version 3 only.

The encoder, decoder, checksums and merge are in Rust (`native/alambique_nif`,
modules `ltx`, `crc`, `dbsum`, `merge`). Compression is LZ4 block format
through the `lz4_flex` crate.

### What a file contains

| Part | Size | Notes |
| --- | --- | --- |
| Header | 100 bytes | Magic `LTX1`, flags, page size, `commit` (database size in pages), `min`/`max` TXID, timestamp (ms), pre-apply checksum, WAL offset, WAL size, WAL salts, node id, reserved bytes. |
| Page frames | variable | 6-byte page header (page number, flags with bit 0 set), 4-byte compressed size, LZ4 block of one page. Ascending page numbers. |
| End marker | 6 bytes | A zero page header. |
| Page index | variable | One varint triple per page (page number, frame offset, frame size), a zero varint, then the 8-byte byte size of the triples. |
| Trailer | 16 bytes | Post-apply database checksum, file checksum (CRC-64/ISO, top bit set). |

**Where the database checksums live.** The specification says that with the
`NoChecksum` header flag the pre-apply and post-apply checksums are zero, and
the sources of Litestream v0.5.17 merge the files of a chain with that flag
and reject inputs whose trailer holds a post-apply checksum. So every file we
write sets `NoChecksum`, with zero pre-apply checksum in the header and zero
post-apply checksum in the trailer, and keeps the two real checksums in the
reserved header bytes `80..88` (pre-apply) and `88..96` (post-apply), which
the specification writes as zero and gives no meaning. The file checksum
covers the header, so they are protected like everything else. The decoder
reads the same files, and also files without the flag (checksums in header
and trailer, as upstream writes them without `NoChecksum`), which the golden
tests use.

Every page is compressed with LZ4, and the file has a page index, as described
above. Integers are big-endian.

**Database checksum.** `1 << 63 | xor(crc64_iso(be32(pgno) || page))` over
every page except the lock page (the page at byte `0x40000000`). Replacing a
page costs two page checksums, so the replicator tracks the checksum
incrementally from a per-page CRC list (`Replicator` field `sums`, 8 bytes per
page, kept in a native resource that a commit copies only where it changes
it). An empty database has the checksum `1 << 63`.

**File checksum.** CRC-64/ISO over the header, every page frame header and
size prefix as stored plus the *decompressed* page, the end marker, the page
index with its size field, and the post-apply checksum. Because it covers the
compressed *size* but not the compressed bytes, two compressors give
different file checksums for the same logical file. Every reader recomputes
the checksum from the sizes in the file, so files written by this crate verify
anywhere; they are not byte-identical to files from the Go encoder.

### Mapping to Alambique

| LTX field | Value |
| --- | --- |
| `min == max` TXID | The replicated batch: one level-0 file per batch, key `0000/<txid>-<txid>.ltx`, TXIDs as 16 lowercase hex digits. |
| Snapshot | `0009/0000000000000001-<max>.ltx`, a file of the snapshot level with `min == 1` and `max` = the TXID it represents. |
| TXID 1 | The whole database (an LTX file that starts at TXID 1 is a snapshot). A fence at TXID 1 is the same file. |
| `timestamp` | Milliseconds from the context's `Alambique.Clock` when the segment was encoded. Point-in-time restore compares against it. |
| WAL offset, size, salts | Filled for batch files: where the frames were in the WAL. Zero for snapshots, fences and merged files. |
| Pre-apply checksum | The database checksum after the previous TXID. Zero in snapshots. |
| `commit` | Database size in pages after the batch. A batch can shrink it (`VACUUM`); pages past `commit` are not part of the chain. |
| Fence | An empty file (no pages) at the next TXID, with equal pre- and post-apply checksums. |
| Node id | Zero. The node name is in the object metadata instead. |

**Epoch.** The epoch of the writer lives in the S3 object metadata
(`x-amz-meta-epoch`, read back as `epoch`), next to `node`, not in the LTX
file (design §6). A missing or unreadable `epoch` counts as 0. A merged file
has the highest epoch of its inputs and a snapshot the epoch of the last
segment it covers (compaction guarantees the first, see design §9;
`Replicator.snapshot/3` does the second). Restore reads the epoch from the
metadata of each object it fetches.

The other metadata keys are `node` (the writer), `format` (the negotiated
storage format version as a decimal integer; objects without it count as
version `1`), `enc` (`"aead-v1"` when client-side encryption is enabled; absent
for plaintext objects), `ts` (the stamp of the newest state in the file, as in
the header) and, on snapshots, `created` (when the object was written, used by
retention's grace period). A reader that finds no `ts` on a snapshot reads the
header.

### Key layout

Followed from the sources of Litestream v0.5.17 (`s3/replica_client.go`,
`replica.go`, `compaction_level.go`). Restores by v0.5.18 confirm the layout of
levels and snapshots on our replicas (below), not the metadata. The S3 client
reads and writes
`<path>/<level as %04x>/<min>-<max>.ltx` with 16 lowercase hex digits per
TXID. There is no `ltx/` directory in S3 (the `ltx/<level>/` shape belongs to
the file replica client). Level 0 holds the per-commit files, levels 1 to 8
merged files and `SnapshotLevel = 9` the snapshots. `CalcRestorePlan` picks
the newest snapshot at or below the target, then from levels 8 down to 0 the
file that reaches furthest from the next TXID. Objects whose last path
element is not an LTX filename are skipped, and only the level directories
are listed, so the `lease` and `frozen` objects of a cell never reach it.
For a timestamp restore it reads the stamp from the object metadata key
`litestream-timestamp` (RFC 3339), which we write next to `ts`, and falls
back to the last-modified time. Compaction `:max_level` is therefore
limited to 8.

### Page-hash sidecar

A segment or snapshot may have a second object, `<key>.pages`, such as
`0000/0000000000000001-0000000000000001.ltx.pages`. Litestream skips it like
any name that is not an LTX filename (the rule above; `mise run test:litestream`
restores a replica that has sidecars). Alambique's planning and listings do
not see it: only the deletion of a cell's data does.

It holds one BLAKE3-128 hash per page, and one of every byte of the file that
is not a page frame, so that a lazy restore can trust the pages it reads by
range without reading the file whole (design §16). Big endian:

| Offset | Size | Field |
| --- | --- | --- |
| 0 | 4 | `ALPH` |
| 4 | 1 | version (1; another version is read as no sidecar) |
| 5 | 1 | hash id (1: BLAKE3, first 16 bytes) |
| 6 | 1 | level of the file (0 to 9) |
| 7 | 1 | 0 |
| 8 | 8 | min TXID |
| 16 | 8 | max TXID |
| 24 | 4 | page size |
| 28 | 4 | page count |
| 32 | 8 | file checksum (the last 8 bytes of the file) |
| 40 | 8 | size of the file |
| 48 | 16 | hash of the LTX header (100 bytes) and of everything after the last page frame: page index, index size, trailer |
| 64 | 20 each | page number (4), page hash (16), by ascending page number |
| end - 16 | 16 | hash of all the bytes before it |

The page hash is BLAKE3 of `"alambique-page-v1"`, the page number, the file
checksum and the decompressed page. Unlike the CRC-64 of the file it is not
linear, so errors cannot cancel in it, and it names the page and the file it
belongs to. A sidecar is `80 + 20 × pages` bytes: 5 MiB for 1 GiB of 4 KiB
pages.

A writer puts the file first and its sidecar after it (after the commit that
wrote the file was acknowledged), only for files larger
than `lazy_restore: [verify_bytes:]` and only with `lazy_restore:
[page_sidecar: true]`. A crash between the two leaves a file without a
sidecar, which a restore reads whole. A sidecar of a file that was
overwritten (a zombie owner's file, see design §6) is replaced with
`If-Match`. A key that already exists gets a sidecar only if its file
checksum is the one of the file the writer holds.

Deleting an object deletes its sidecar in the same manifest, and objects sort
before their sidecars (`x.ltx` before `x.ltx.pages`). A sidecar whose file is
not in the listing is an orphan: retention marks it with the deletion grace.
The cleanup of a moved cell removes the sidecars with their files.

## Authenticated encryption envelope

When `:encryption` is enabled (`Alambique.KeyProvider`; guide in
[how-to-encrypt-cells.md](how-to-encrypt-cells.md)), `Alambique.Replication.Codec`
seals every cell segment and snapshot key
(`<prefix>/cells/<cell>/<4hex>/<16hex>-<16hex>.ltx`) with `Alambique.Crypto`
before upload and sets object metadata `"enc" => "aead-v1"`. Control objects
(leases, markers, schema index, manifests) and non-cell keys are passed through
unencrypted.

Each sealed object uses OTP `:crypto` AES-256-GCM with a fresh random 32-byte
Data Encryption Key (DEK) wrapped under the cell's active 32-byte Key Encryption
Key (KEK) and two independent random 96-bit nonces (`wrap_iv` and `payload_iv`).
All integer lengths are unsigned big-endian:

| Field | Size | Description |
| --- | --- | --- |
| `magic` | 6 bytes | ASCII `"ALMENC"` |
| `version` | 1 byte | Envelope format version (`1`) |
| `key_id_len` | 2 bytes | Unsigned 16-bit byte length of `key_id` (`1..1024`) |
| `key_id` | `key_id_len` bytes | Opaque key identifier returned by `Alambique.KeyProvider.fetch_key/2` |
| `wrap_iv` | 12 bytes | Random 96-bit nonce for DEK wrapping |
| `wrapped_dek` | 32 bytes | AES-256-GCM ciphertext of the 32-byte random DEK |
| `wrap_tag` | 16 bytes | 128-bit GCM authentication tag for `wrapped_dek` |
| `payload_iv` | 12 bytes | Random 96-bit nonce for payload encryption |
| `payload_len` | 8 bytes | Unsigned 64-bit byte length of `ciphertext` |
| `ciphertext` | `payload_len` bytes | AES-256-GCM ciphertext of the LTX segment or snapshot bytes |
| `payload_tag` | 16 bytes | 128-bit GCM authentication tag for `ciphertext` |

Fixed envelope overhead is `105 + key_id_len` bytes.

**AAD bindings.** Both GCM operations bind the ciphertext to its cell and object
key with NUL-delimited Additional Authenticated Data:

- **Wrap AAD:** `cell_id <> <<0>> <> object_key <> <<0>> <> "wrap"`
- **Payload AAD:** `cell_id <> <<0>> <> object_key <> <<0>> <> key_id`

**Validation and decode policy (`Alambique.Crypto` and `Alambique.Replication.Codec`).**

- `Alambique.Crypto.open/4` rejects bad magic or out-of-range `key_id_len`
  (`:invalid_header`), unknown version bytes (`{:unsupported_version, byte}`),
  short input (`:truncated`), extra bytes (`:trailing_bytes`), DEK unwrap or
  wrap-AAD mismatch (`:dek_unwrap_failed`), and payload or payload-AAD mismatch
  (`:payload_auth_failed`), returning `{:error, {:decryption_failed, reason}}`.
- `Codec.decode/5` rejects unknown `"enc"` metadata values with
  `{:error, {:decryption_failed, {:unsupported_encryption, value}}}` and rejects
  `"enc" => "aead-v1"` metadata on non-`ALMENC` bytes with
  `{:error, {:decryption_failed, :invalid_header}}`.
- Plaintext objects (neither `ALMENC` magic nor `"enc"` metadata) are accepted
  when `allow_plaintext: true` (the default) and rejected with
  `{:error, {:unencrypted_object, key}}` when `allow_plaintext: false`.
- When `:encryption` is disabled, any encrypted object (detected by `ALMENC`
  magic or `"enc"` metadata) fails with
  `{:error, {:decryption_failed, :encryption_not_configured}}`.
- Because `payload_tag` authenticates the full object, encrypted instances
  disable lazy ranged restores (`Alambique.Replication.Restore` clears `:lazy`,
  and `Objects.fetch_range/6` fetches and authenticates the full object before
  slicing) and suppress page-hash sidecars (`page_sidecar: nil`).

## Versioning and rolling compatibility

Alambique enforces an **N / N-1** storage format compatibility contract so
mixed-version clusters can wake, write, compact, hibernate, and roll back cells
without older nodes failing to read data written by newer nodes.

`Alambique.Replication.Format` declares the version bounds and capabilities of
the running release:

| Field | Value | Meaning |
| --- | --- | --- |
| `min_read_version/0` | `1` | Oldest storage format version readable (N-1 baseline; segments without `"format"` metadata). |
| `current_version/0` | `2` | Current storage format version written by a homogeneous cluster on this release. |
| `max_read_version/0` | `2` | Newest storage format version readable by this release. |
| `ltx_version/0` | `3` | LTX wire format version (`LTX1` header magic). |
| `sidecar_version/0` | `1` | Page-hash sidecar version (`ALPH` magic, version byte `1`). |
| `features` | `[:page_sidecar, :pipeline]` | Optional capabilities negotiated across cluster members. |

**Write negotiation.** `Format.negotiate/1` computes `min_readable` (the highest
`min_read_version` across all peers) and `max_writable` (the lowest
`min(version, max_read_version)` across all peers), intersects feature flags,
and takes the lowest integer `sidecar_version` when every peer supports
`:page_sidecar`. `Alambique.Membership.write_format/1` and
`Alambique.Membership.supports?/2` expose the cached result (design §8), and
`Format.resolve_write/1` validates it before `Replicator` encodes a segment:

- When all members run version N, writers emit `"format" => "2"` and enable
  optional features (`:page_sidecar`, `:pipeline`).
- When an N-1 peer or a legacy peer without `:format` advertisement joins
  `:members`, the negotiated write format drops to `1` and drops features not
  supported by every peer (such as `:page_sidecar`), keeping LTX v3 segments
  readable by N-1 nodes. When all N-1 peers leave, the cluster converges back
  to `2`.
- When members span a gap wider than one release (`min_readable > max_writable`)
  or disagree on `ltx_version`, negotiation returns
  `{:error, {:incompatible_format, %{reason: :version_gap | :ltx_version_mismatch, ...}}}`
  and `Replicator` refuses writes under that result.

**Read validation.** Before decoding a segment or snapshot, `Restore` validates
both the `"format"` object metadata (`Format.validate_meta/1`, treating absent
`"format"` as `1`) and the LTX header magic (`Format.validate_ltx_header/1`).
Unsupported future versions (such as N+2 metadata or non-`LTX1` magic) fail
immediately with `{:error, {kind, key, {:unsupported_format, ...}}}` without
falling back to an older chain. Before staging a page-hash sidecar, `Restore`
checks the header and version byte (`Format.validate_sidecar/1` via
`Sidecar.validate/1`); an unsupported sidecar version is rejected with
`{:unsupported_sidecar_version, ...}` on `[:alambique, :replication, :sidecar]`
and the restore falls back to verifying the LTX object whole.

### Deviations from upstream

- Only the format version 3 page frame (size prefix set) is read. Version 2
  frames (LZ4 frame format, no size prefix) are rejected.
- The pre- and post-apply checksums are in reserved header bytes, not in the
  places upstream defines (see above). Files that set `NoChecksum` without
  checksums in those bytes, such as the files Litestream writes, are not
  applied (apply needs the checksums).
- Page frames use `lz4_flex`'s block output, so file checksums differ from
  Go-written files with the same content (see above).
- Merge requires inputs that follow each other exactly (each starts at the
  next TXID and its pre-apply checksum equals the previous post-apply
  checksum), where upstream tolerates overlap. It verifies each input one page
  at a time and copies the compressed page blocks, so memory use is the
  inputs plus the output rather than the decompressed database (see [cost-of-a-cell.md](cost-of-a-cell.md)).

### Verification against upstream

What was checked against the upstream sources:

- Both golden file checksums from upstream's `encoder_golden_test.go`
  (`0xe27f4c18f0da2c10` sparse non-snapshot, `0xd926967672f7ca53` snapshot)
  reproduce exactly when the frames use upstream's payload length (31 bytes
  for those pages). That pins header, page header, size prefix, page index,
  varints, trailer and CRC-64/ISO order byte for byte. The Rust tests do it
  with the Rust encoder, `test/ltx_format_test.exs` with the independent
  reader's code (below).
- The CRC-64/ISO check value for `123456789` equals Go's
  (`0xb909_56c7_75a4_1001`).
- The decoder enforces the same rules as `decoder.go`: header validation,
  page order, lock page, index entries equal to the decoded frames, size
  field, trailer length, file checksum. Flipping any single bit of a small
  test file makes decoding fail (Rust test).
- Beyond upstream, because a store object is untrusted input:
  - Page numbers strictly ascend in every file, so a page never repeats and
    an increment cannot leave a hole that no checksum covers.
  - A file carries every page the database grows by (each page past the
    previous size, except the lock page). Lazy restore checks this before it
    sizes the page map, so the map is never larger than the objects it was
    read from: a `commit` field that claims more pages than the file holds is
    an error, not an allocation.
  - Lazy restore reads the page index from the tail of the object. An index
    larger than 25 bytes per page of `commit` (the longest entry) is refused
    before the host reads it, so a forged size field cannot turn a ranged
    read of the edge into a download of the whole object.
- The merge follows `compactor.go`: header from the first and last input,
  latest page wins, pages past the final size dropped. Rust tests apply a
  merged file and the chain it replaces to the same database and compare the
  bytes.

### How the format is checked

Four things back the claim that our files are valid LTX version 3. None needs
Go, Litestream or an external service.

1. **The specification.** The `README.md` of superfly/ltx at commit
   `f299ac5b951cdb69ed7a99e957b4ed66cba32560` is the reference for header,
   page frames, page index, trailer and the file checksum. The database
   checksum comes from `checksum.go` of the same commit.
2. **Upstream examples.** That commit has no `.ltx` files. The only file
   checksums it pins are the two of `encoder_golden_test.go`. The test
   `Alambique.LtxExample` (`test/support/ltx_example.ex`) builds the two files
   from the inputs of that test: 512-byte pages with byte `i` equal to
   `seed + i mod 7`, the TXIDs, the page numbers, the timestamp 1000 and the
   checksums it sets. The file checksum covers the size of each compressed
   payload but not its bytes, and upstream's compressor writes 31 bytes for
   these pages, so the frames hold a valid 31-byte LZ4 block of the page.
   Upstream's license is Apache 2.0; only these inputs and the two constants
   are reused.
3. **An independent reader.** `Alambique.LtxReader` (`test/support/`) is
   written from the specification alone, in Elixir. It has its own LZ4 block
   decompressor and CRC-64/ISO and does not call the NIF. It checks the magic,
   flags, page size, TXID range, page order and the lock page, that each page
   decompresses to the page size, that the page index equals the frames and
   its size field, the trailer length and the file checksum. For our files it
   also reads the database checksums from the reserved header bytes and
   requires the specified fields to be zero. It applies a chain of files
   (snapshot, then files that follow each other) to an in-memory database,
   checking the pre- and post-apply checksums at each step, and produces the
   database image.
4. **Tests of the default suite** (`test/ltx_format_test.exs`):
   - the reader decodes both examples and their file checksums equal the
     constants upstream states; the CRC and the LZ4 decompressor have their own
     cases;
   - the Rust decoder verifies the sparse example, and applying the snapshot
     example (with the real database checksum of its pages in place of the
     arbitrary one upstream sets) writes the same pages the reader decodes;
   - a real workload (key-value writes, tables, drops, a `VACUUM` that shrinks
     the database, two compaction passes with merges to level 3 and two
     snapshots) replicates through `Alambique.Replication` into a memory
     store. The reader decodes every file. For the latest TXID and three
     earlier ones, applying the chain it selects (newest snapshot at or below
     the target, then the file reaching furthest) gives an image byte-identical
     to the database written by `Alambique.Replication.restore/5`;
   - flipping a bit in any byte of a small file, and in a spread of bytes of
     the largest one, makes the reader reject it. The exception is a flip
     inside an LZ4 payload that leaves the decompressed page unchanged, which
     the specification's checksum cannot see (it covers sizes, not payload
     bytes); the test requires then that the decoded file is identical.

The format tests are part of the default suite; [contributing.md](contributing.md)
shows how to run them alone.

What this does not show: that the Go encoder and ours write the same bytes
(they do not, see above), or the object metadata and key layout, which come
from reading Litestream's sources. The next section covers Litestream itself.

## Litestream compatibility

Alambique's interop tests run Litestream **v0.5.18** against replicas that
Alambique wrote to a local SeaweedFS: level-0 files, a checkpoint and a level-9
snapshot, built with `Replicator.sync/2` and `Replicator.snapshot/3`. The
default suite skips them; [contributing.md](contributing.md) shows how to run
them.

Observed, with the exact command shape
`litestream restore -o OUT [-txid HEX16] 's3://BUCKET/PREFIX/cells/CELL?endpoint=URL&force-path-style=true'`
and credentials in `LITESTREAM_ACCESS_KEY_ID` and
`LITESTREAM_SECRET_ACCESS_KEY`:

| Case | Result |
| --- | --- |
| Latest state (uses the snapshot) | Exit 0, no output. `PRAGMA integrity_check` is `ok`; every table and the schema equal the source database and Alambique's own restore. |
| `-txid 0000000000000002` (before the snapshot, level-0 files only) and `-txid 0000000000000004` | Exit 0. Content equals Alambique's restore of the same TXID; integrity `ok`. |
| Level-0 file 4 missing, file 5 left as a tail (design §6) | Latest state: exit 1, `Error: cannot calc restore plan: non-contiguous ltx files: have up to 0000000000000003 but next file starts at 0000000000000005`. Alambique's restore ends at TXID 3. `-txid 0000000000000003` restores, equal to Alambique's. |

So Litestream can read what Alambique writes, including the key layout and the
checksum chain it validates. Two limits remain:

- Litestream cannot restore the latest state of a cell that has a tail, as
  above. A cell that crashed with uploads in flight is in that state until a
  later owner writes over the gap. Restore it with `mix alambique.restore`, or
  with Litestream up to a TXID before the gap.
- Alambique cannot apply files written by Litestream: they carry no database
  checksums, which the NIF and the lazy restore need (see "Deviations from
  upstream"). Alambique does not read a Litestream replica of a database it
  did not write.
- Litestream reads unencrypted LTX objects only. Replicas written with
  `:encryption` enabled are wrapped in `ALMENC` envelopes and must be restored
  through Alambique (or decrypted with `Alambique.Crypto.open/4` first).

Not tested: Litestream's other commands (`ltx`, `litestream replicate` into a
prefix Alambique owns), timestamp restores (`-timestamp`, which reads the
`litestream-timestamp` metadata), and other Litestream versions.

## Lazy restore

`Alambique.Replication.Restore` with the `:lazy` option (design §16) reads
only the first and last 64 KiB of each file of the chain, with ranged reads:
the header for the TXIDs, the page size, `commit` and the checksums; the
trailer for the post-apply checksum; and the page index at the end, a list of
`(page number, frame offset, frame size)` that points at each page's frame
(page header, size prefix, LZ4 block). The page index is what makes a page
readable on its own. A frame read this way is not covered by the file
checksum, which spans the whole file. A file with a page-hash sidecar
(above) has each page checked against it as it arrives; the pages of the
other files are checked when the last page has arrived, against the whole
objects and the database checksum. Files that are not ours
(without the checksums in the reserved bytes) cannot be read lazily for the
same reason they cannot be applied.

## WAL capture

The cell opens the database in WAL mode; its connection never checkpoints on
its own (design §6).
`Replicator.sync/3` reads the WAL from the last position (`wal_pos`: offset,
the two salts and the running frame checksum), and builds a segment with the
latest committed version of each changed page.

- A frame counts only if its salts equal the WAL header's, its checksum
  continues the chain, and a commit frame closes its transaction. Frames after
  the last commit frame (uncommitted or torn) are ignored and read again next
  time.
- After `Replicator.checkpoint/2` (`Alambique.Sqlite.checkpoint/1`) the
  position is cleared. The next write starts a new WAL with new salts, and the
  scan starts at its first frame. A WAL whose salts changed any other way is
  treated the same.
- `checkpoint/2` refuses to run while committed frames are not replicated,
  because a checkpoint discards them from the WAL. Closing a connection does
  not checkpoint, so frames that were not replicated stay in the WAL of a
  cell that crashed; its next wake restores and removes them.
- The database checksum before a batch comes from the per-page CRC list, not
  from the database file, so unchanged pages are never read.
- Snapshots are built from the database file plus the WAL frames before the
  replicated position, and must produce the state's checksum.

## Restore

`Alambique.Replication.restore/5` lists the cell prefix, then tries
starting points from the newest snapshot at or below the target down to
"from TXID 1":

1. Apply the snapshot into a temporary file next to the destination.
2. Repeatedly take the file whose `min` is the next TXID, preferring the
   largest `max` that does not pass the target, and apply it. The pre-apply
   checksum must equal the current database checksum; a mismatch tries the
   next candidate, and the post-apply checksum must equal the trailer's. When
   nothing starts at the next TXID, the chain ends there if the files left are
   a tail: level-0 files of one TXID, none more than 16 past the chain, and no
   snapshot (design §6, R3). Otherwise, when later files exist inside the
   target, restore fails with `{:gap, txid}`; a start from scratch that finds files but
   none at TXID 1 fails with `:history_truncated`; a timestamp target stopped
   only by merged files fails with `{:history_coarse, txid}` (design §6).
3. Epochs must not decrease (R2): a candidate with a lower epoch than the
   chain so far is skipped, and if only such candidates are left the chain
   ends there when the files left are a tail (step 2). Otherwise restore
   fails with `{:error, {:epoch_regression, key, epoch, chain_epoch}}`, and it
   never falls back to another starting point after that error.
4. Stop at the target. `{:txid, n}` must be reached exactly or restore fails
   with `{:target_not_reached, txid}`. `{:timestamp, ms}` stops before the
   first file stamped later than `ms`; stamps from clocks with skew can make
   this order differ slightly from TXID order. A store with nothing, or a
   timestamp before the first file, gives an empty database at TXID 0.
5. Sync the temporary file, remove the old `-wal` and `-shm`, rename.

Litestream is stricter about a tail. Its `CalcRestorePlan` fails a restore of
the latest state with "non-contiguous ltx files" when a file starts after the
end of the plan (run against v0.5.18, see "Litestream compatibility"). A
restore of a TXID up to the head is not affected. A cell that crashed with
several uploads in flight cannot be restored to its latest state by Litestream
until a later owner writes over the gap.

A crash leaves `.restore-*` temporary files behind at worst; the destination
is either untouched or complete. If a crash lands between removing the old
`-wal` and the rename, the old file loses its WAL: treat a local file as a
cache that restore may replace.

## Crash points

Points on the replication, restore, compaction and retention path where a
crash test can stop the process. The test kit arms them one at a time; see
[contributing.md](contributing.md).

| Point | Where |
| --- | --- |
| `:repl_before_capture` | `sync` start: the transaction is committed locally and nothing is captured. |
| `:repl_after_encode` | The segment is encoded and not uploaded. |
| `:repl_after_put` | The segment landed and the caller was not told. Runs in the upload process; the context has `owner_pid`, the cell that encoded the segment. |
| `:repl_before_sidecar` | An object landed and its page-hash sidecar is not written. Every writer passes it; the context has the `key` of the object. |
| `:cell_after_land` | An upload process reported a landed put and the cell has not acknowledged anything yet. |
| `:cell_before_ack` | A batch is at the head of the queue and landed; its callers are not answered yet. |
| `:cell_after_ack` | The callers of a batch were answered and nothing else ran yet. |
| `:repl_before_checkpoint` | The batch is acknowledged and the checkpoint has not run. |
| `:cell_after_checkpoint` | An awake cell checkpointed its WAL (`wal.checkpoint_bytes`, design §6) and nothing else ran yet. |
| `:repl_mid_restore` | Between two applied files of a restore. |
| `:local_before_mark` | The file is checkpointed and closed; its complete-file marker is not written yet. |
| `:local_after_mark` | The complete-file marker was renamed into place. |
| `:hydrate_before_fetch` | In a background read of a lazy restore, before the ranged read. Pages that statements miss do not pass it. |
| `:hydrate_before_miss` | In the hydrator, after a statement missed a page and before its fetch. |
| `:wake_lazy_fallback` | A lazy page-1 fetch failed and the wake discards the plan to restore the chain in full. |
| `:compact_before_put` | A merged file is built and not uploaded. |
| `:compact_after_put` | A merged file landed and the pass has not noted it. |
| `:compact_before_snapshot` | A snapshot is built and not uploaded. |
| `:compact_after_snapshot` | A snapshot landed and the pass has not noted it. |
| `:trash_before_mark` | A deletion manifest is built and not uploaded (design §9.1). |
| `:trash_after_mark` | A deletion manifest landed and retention has not noted it. |
| `:retain_before_marker` | The manifests landed; the `trashed` marker is not written. |
| `:trash_before_delete` | In a deletion task, before the `DELETE` of an object. |
| `:trash_after_delete` | In a deletion task, after the `DELETE` of an object. |
| `:trash_before_entry_delete` | The reaper deleted the objects of a manifest and not the manifest. |

## Telemetry

See [telemetry.md](telemetry.md), section "Replication events".
