# How to use Ecto schemas, changesets and queries with cells

**The question:** how do I use `Ecto.Schema`, `Ecto.Changeset` and `Ecto.Query`
against Alambique cells without `ecto_sql` or database pools?

This guide stands alone. Alambique owns each cell's SQLite connection, routing
and replication; `Alambique.Ecto` compiles `Ecto.Query` ASTs and CRUD changesets
directly to parameterized SQLite statements and executes them through
`Alambique` or `Alambique.Tx`.

## Prerequisites

- A running `Alambique` instance ([how-to-call-cells.md](how-to-call-cells.md)).
- `:ecto` (`"~> 3.12"`) in your application's `deps/0` in `mix.exs`. Do not add
  `ecto_sql` or a database pool for Alambique cells.

## 1. Add `:ecto` to your application

Alambique declares `:ecto` as an optional dependency. When `:ecto` is present
in your project's dependencies, `Alambique.Ecto` and its helper modules compile
automatically.

```elixir
defp deps do
  [
    {:alambique, "~> 0.19"},
    {:ecto, "~> 3.12"}
  ]
end
```

## 2. Define schemas and cell migrations

Define normal `Ecto.Schema` modules and changesets, and create matching SQLite
tables in the instance's `:migrations`:

```elixir
defmodule MyApp.Note do
  use Ecto.Schema
  import Ecto.Changeset

  schema "notes" do
    field :title, :string
    field :body, :string
    field :published, :boolean, default: false
    field :tags, :map, default: %{}
    field :labels, {:array, :string}, default: []
    field :score, :float
    timestamps(type: :utc_datetime)
  end

  def changeset(note, attrs) do
    note
    |> cast(attrs, [:title, :body, :published, :tags, :labels, :score])
    |> validate_required([:title])
  end
end
```

```elixir
migrations = [
  {1,
   """
   CREATE TABLE notes (
     id INTEGER PRIMARY KEY,
     title TEXT NOT NULL,
     body TEXT,
     published INTEGER NOT NULL DEFAULT 0,
     tags TEXT NOT NULL DEFAULT '{}',
     labels TEXT NOT NULL DEFAULT '[]',
     score REAL,
     inserted_at TEXT,
     updated_at TEXT
   )
   """}
]
```

Expected result: when a cell wakes for the first time, Alambique applies the
migration and the table is ready for `Alambique.Ecto`.

## 3. Insert, read, update and delete on a cell

Pass `{instance, cell_id}` as the first argument (`target`) to every operation:

```elixir
import Ecto.Query

target = {MyApp.Cells, "org-1"}

# Insert (validates the changeset before hitting SQLite and loads via RETURNING)
{:ok, note} =
  Alambique.Ecto.insert(target, MyApp.Note.changeset(%MyApp.Note{}, %{title: "Hello"}))

# Lookup by primary key
{:ok, ^note} = Alambique.Ecto.get(target, MyApp.Note, note.id)

# Query with Ecto.Query
min_score = 0.0

{:ok, notes} =
  Alambique.Ecto.all(
    target,
    from(n in MyApp.Note,
      where: n.published == false and (is_nil(n.score) or n.score >= ^min_score),
      order_by: [desc: n.id],
      limit: 20
    )
  )

# Single row or count
{:ok, count} =
  Alambique.Ecto.one(target, from(n in MyApp.Note, select: count(n.id)))

# Update
{:ok, note} =
  Alambique.Ecto.update(target, MyApp.Note.changeset(note, %{published: true}))

# Delete
{:ok, deleted} = Alambique.Ecto.delete(target, note)
# deleted.__meta__.state == :deleted
```

Read calls (`all/3`, `one/3`, `get/4`) forward options such as
`consistency: {:bounded, 500}`, `verify_lease: true`, `timeout:` and
`statement_timeout_ms:` directly to `Alambique.query/5`:

```elixir
{:ok, notes} =
  Alambique.Ecto.all(
    {MyApp.Cells, "org-1"},
    from(n in MyApp.Note, where: n.published == true),
    consistency: {:bounded, 500}
  )
```

Expected result: structs return with `__meta__.state == :loaded` and decoded
Elixir types (booleans, `DateTime`, `NaiveDateTime`, `Date`, JSON maps and
arrays, raw binaries, UUIDs and `Ecto.Enum` values). Invalid changesets return
`{:error, %Ecto.Changeset{valid?: false}}` without contacting the cell.

## 4. Run multi-statement atomic transactions

Use `Alambique.Ecto.transaction/4` and pass the `tx` handle (`Alambique.Tx.t()`)
as `target` so every read and write runs in one atomic SQLite transaction:

```elixir
{:ok, result} =
  Alambique.Ecto.transaction(MyApp.Cells, "org-1", fn tx ->
    {:ok, note} =
      Alambique.Ecto.insert(tx, MyApp.Note.changeset(%MyApp.Note{}, %{title: "Draft"}))

    {:ok, saved} =
      Alambique.Ecto.update(tx, MyApp.Note.changeset(note, %{published: true}))

    saved
  end)
```

Call `Alambique.Tx.rollback(tx, reason)` inside the function to abort the
transaction; `transaction/4` rolls back all writes and returns
`{:error, reason}`.

## Supported query features and types

- **Query clauses:** `from`, `where`, `or_where`, `order_by` (`asc`, `desc`,
  `asc_nulls_first`, `asc_nulls_last`, `desc_nulls_first`, `desc_nulls_last`),
  `limit`, `offset`, `distinct: true`, and `select` (whole schema, single
  fields, tuples, lists, maps, `map/2`, `struct/2`, `count/0`, `count/1`,
  `count/2`).
- **Expressions:** `==`, `!=`, `<`, `<=`, `>`, `>=`, `and`, `or`, `not`,
  `is_nil`, `in` (pinned or literal lists, including empty lists), `like`,
  `ilike`, pinned `^val`, and `type/2`.
- **SQLite type mapping:** `:id`, `:integer`, `:float`, `:string`, `:binary`
  (bound as `{:blob, binary}`), `:boolean` (`0`/`1`), `:utc_datetime`,
  `:utc_datetime_usec`, `:naive_datetime`, `:naive_datetime_usec`, `:date`,
  `:map`, `{:map, _}`, `{:array, _}` (JSON via `Jason`), `:binary_id` /
  `Ecto.UUID` (canonical UUID text; also loads 16-byte binary UUIDs), and
  custom/parameterized `Ecto.Type` modules such as `Ecto.Enum`.

## Troubleshooting

- **`UndefinedFunctionError` for `Alambique.Ecto`:** verify `{:ecto, "~> 3.12"}`
  is in your application's `deps/0` and recompile dependencies
  (`mix deps.compile alambique --force`) so the `Code.ensure_loaded?(Ecto)`
  guard compiles `Alambique.Ecto*`.
- **`{:error, {:unsupported_query, reason}}` or `{:error, {:unsupported_expr, expr}}`:**
  `Alambique.Ecto` compiles single-table queries without joins, `group_by`,
  `having`, set combinations (`union`), or `DISTINCT ON`. Fall back to
  `Alambique.query/5` or `Alambique.Tx.query/3` for raw SQLite SQL when you need
  joins, CTEs or SQLite-specific functions.
- **`{:error, :stale}` on `update/3` or `delete/3`:** no row matched the
  struct's primary key (it was already deleted or never inserted).
- **`{:error, :missing_primary_key}` on `update/3` or `delete/3`:** the struct
  passed to `update/3` or `delete/3` has a `nil` primary key or no primary key
  defined on the schema.

## Next

- Starting instances, routing and write semantics:
  [how-to-call-cells.md](how-to-call-cells.md).
- Bounded-lag reads from replicas:
  [how-to-read-replicas.md](how-to-read-replicas.md).
- Rolling out schema migrations across cells:
  [how-to-roll-out-a-schema-change.md](how-to-roll-out-a-schema-change.md).
