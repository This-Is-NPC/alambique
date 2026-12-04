# How to clone a cell

**The question:** how do I create an independent copy of an existing cell—at its
latest state or at an earlier point in time—without waking, fencing, or
disturbing the source cell?

This guide stands alone. The examples use placeholder names: an instance named
`:demo`, a source cell `"org-1"`, a target cell `"org-1-staging"`, and a table
`notes`. Output blocks show the shape of each result; exact TXIDs and values
depend on your cells.

## Prerequisites

- A running Alambique instance (for example `:demo`) configured with `:store` or
  `:placement` and `:data_dir`.
- Room under `:data_dir` on the calling node for one temporary copy of the
  cloned database (removed automatically when the clone finishes or fails).
- For historical clones (`at: {:txid, n}` or `at: {:at, ms}`), retention must
  still hold the segments needed to restore that point in time (seven days by
  default; see [design.md](design.md), section 9).

## 1. Clone a cell at its latest replicated state

Call `Alambique.clone/4` with the instance name, the source cell id, and a new
target cell id:

```elixir
Alambique.clone(:demo, "org-1", "org-1-staging")
```

```elixir
{:ok, %{source: "org-1", target: "org-1-staging", txid: 12, location: "default"}}
```

Expected result:

- `txid` is the source TXID captured in the clone.
- `"org-1"` is neither woken, fenced, nor hibernated. If it is awake on any
  node, its process and lease epoch stay unchanged and it keeps serving traffic.
- `"org-1-staging"` is written to the store as a fresh consolidated snapshot
  (TXID 1, epoch 1) with a released initial lease (`released: true, epoch: 1`)
  and a schema index entry.
- Any node in the cluster can wake and serve `"org-1-staging"` immediately:

```elixir
Alambique.query(:demo, "org-1-staging", "SELECT id, body FROM notes ORDER BY id")
```

```elixir
{:ok, %{columns: ["id", "body"], rows: [[1, "first"], [2, "second"]]}}
```

## 2. Clone at a historical point in time

Pass `at:` to branch a cell from an earlier TXID or timestamp without changing
the source cell.

### By TXID

Read a cut point with `Alambique.position/3` (or `Alambique.Tx.before/1` inside
an isolated transaction) and pass `{:txid, n}`:

```elixir
{:ok, %{txid: cut}} = Alambique.position(:demo, "org-1")
# ... later writes happen on "org-1" ...

Alambique.clone(:demo, "org-1", "org-1-before", at: {:txid, cut})
```

```elixir
{:ok, %{source: "org-1", target: "org-1-before", txid: 5, location: "default"}}
```

### By Unix millisecond timestamp

Pass `{:at, ms}` with a Unix timestamp in milliseconds to clone the newest
replicated state stamped at or before `ms`:

```elixir
Alambique.clone(:demo, "org-1", "org-1-noon", at: {:at, 1_800_000_000_000})
```

```elixir
{:ok, %{source: "org-1", target: "org-1-noon", txid: 8, location: "default"}}
```

Expected result: the cloned cell holds the schema and rows at that historical
point, while `"org-1"` retains all later writes.

## 3. Clone into a specific location or with a custom timeout

By default, the clone lands in the location that
`Alambique.Placement.locate/3` resolves for `target_id`, and uses
`relocate: [timeout_ms:]` (60 000 ms) as its deadline.

Override either with `:to` (a location id string or `Alambique.Location`) and
`:timeout` (positive integer milliseconds):

```elixir
Alambique.clone(:demo, "org-1", "org-1-eu", to: "eu", timeout: 120_000)
```

```elixir
{:ok, %{source: "org-1", target: "org-1-eu", txid: 12, location: "eu"}}
```

Make sure your placement routes `target_id` to the same location so subsequent
calls reach the cloned cell.

## 4. Verify independence

Once created, the source cell and the cloned cell share no files, leases,
epochs, or change-feed state:

- Writes, schema migrations, compaction, and `Alambique.rewind/4` on either cell
  never affect the other.
- The cloned cell starts with an empty internal change-feed queue, so waking and
  writing to it publishes only its own new changes.

## Troubleshooting

- **`{:error, :already_exists}`.** `target_id` already has a lease or replicated
  files in the destination prefix, or a concurrent clone or wake created it
  first. `Alambique.clone/4` never overwrites an existing cell; choose a fresh
  target id.
- **`{:error, :not_found}`.** `source_id` has no replicated state in the store
  (it never existed or never woke), or `at: {:at, ms}` predates the cell's first
  replicated segment.
- **`{:error, :same_cell}`.** `source_id` and `target_id` are identical. Pick a
  different `target_id`, or use `Alambique.rewind/4` if you want to roll a cell
  back in place.
- **`{:error, {:invalid_option, :at}}`.** `:at` must be `:latest`,
  `{:txid, pos_integer}`, or `{:at, unix_ms}`.
- **`{:error, {:invalid_option, :timeout}}`.** `:timeout` must be a positive
  integer in milliseconds.
- **`{:error, {:target_not_reached, txid}}`.** The requested `{:txid, n}` is
  ahead of the source cell's replicated chain (which ends at `txid`).
- **`{:error, :history_truncated}` or `{:error, {:history_coarse, txid}}`.**
  Retention already removed or coarsened the segments required for the requested
  historical point.
- **`{:error, {:too_large, bytes, max_bytes}}`.** The consolidated snapshot
  exceeds `read_limits: [max_object_bytes:]`.
- **Temporary files after a failure.** `Alambique.clone/4` restores into a
  private directory under `<data_dir>/work/clone-*` and removes it in an `after`
  block on both success and failure. If the VM crashes mid-clone, the instance
  cleans `<data_dir>/work` on next start.

## Next steps

- [how-to-rewind-a-cell.md](how-to-rewind-a-cell.md) to roll an existing cell
  back in place instead of branching a copy.
- [how-to-operate-a-cell.md](how-to-operate-a-cell.md) to inspect, restore to a
  local SQLite file, freeze, or move cells.
- [how-to-call-cells.md](how-to-call-cells.md) for querying and writing to cells
  from your application.
- [segment-format.md](segment-format.md) for the LTX snapshot format and cluster
  format negotiation.
