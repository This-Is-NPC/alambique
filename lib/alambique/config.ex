defmodule Alambique.Config do
  @moduledoc false
  # Validated options of one instance. The result is kept in `:persistent_term`
  # under the instance name, so every call reads it without a message.

  alias Alambique.Config.Awake
  alias Alambique.Config.Budget
  alias Alambique.Config.Cluster
  alias Alambique.Config.Crypto
  alias Alambique.Config.Feed
  alias Alambique.Config.Housekeeping
  alias Alambique.Config.Migrations
  alias Alambique.Config.Presets
  alias Alambique.Config.Replication, as: ReplicationConfig
  alias Alambique.Config.Validate
  alias Alambique.Feed.Capture
  alias Alambique.Lease
  alias Alambique.Location
  alias Alambique.Nodes
  alias Alambique.Replication
  alias Alambique.Replication.Codec
  alias Alambique.Store
  alias Alambique.Store.Breaker
  alias Alambique.Trash

  @defaults [
    preset: nil,
    memory_budget_bytes: nil,
    disk_budget_bytes: nil,
    join: true,
    check_store: true,
    clock: {Alambique.Clock.System, nil},
    lease_ttl_ms: 30_000,
    lease_renew_jitter: 0.1,
    skew_margin_ms: 2_000,
    idle_timeout_ms: 300_000,
    op_timeout_ms: 10_000,
    call_timeout_ms: 15_000,
    hint_limit: 10_000,
    migrations: [],
    migration_window: 1,
    moved_grace_ms: 600_000,
    trash: [],
    scrub: false,
    sweeper: false,
    local_cache: [],
    after_ack: nil,
    pipeline_depth: 8,
    feed: [],
    compaction: [],
    retention: [],
    query: [],
    sql: [],
    routing: [],
    wake: [],
    wal: [],
    awake: [],
    cell_options: nil,
    cell_options_timeout_ms: nil,
    cell_options_invalid: :fallback,
    relocate: [],
    rewind: [],
    schema: [],
    restore: [],
    read_limits: [],
    retry: [],
    upload: [],
    breaker: [],
    hydrator: [],
    lazy_restore: [],
    drain: [],
    list_cells: [],
    quarantine: [],
    registry: false,
    replicas: false,
    encryption: false
  ]

  # `:deletion_grace_ms` defaults to `Trash.default_grace_ms/0`, read when the
  # options are built so that this module has no compile-time dependency on it.
  @known [
    :name,
    :store,
    :prefix,
    :placement,
    :data_dir,
    :node_id,
    :deletion_grace_ms | Keyword.keys(@defaults)
  ]

  # The names of the processes and tables of an instance.
  @names [
    supervisor: CellSupervisor,
    registry: Registry,
    live: Live,
    scope: Scope,
    hints: Hints,
    breakers: Breakers,
    drain_status: DrainStatus,
    admission: Admission,
    wakes: Wakes,
    locations: Locations,
    compactor: Compactor,
    cleanups: Cleanups,
    holds: Holds,
    release_slots: ReleaseSlots,
    query_supervisor: QuerySupervisor,
    inflight: Inflight,
    replica_registry: ReplicaRegistry,
    replica_supervisor: ReplicaSupervisor,
    replica_manager: Replicas,
    replica_memo: ReplicaMemo,
    node_registry: NodeRegistry,
    peers: Peers
  ]

  @type t :: %{
          name: atom,
          node_id: String.t(),
          incarnation: String.t(),
          preset: Presets.name() | nil,
          memory_budget_bytes: pos_integer | nil,
          disk_budget_bytes: pos_integer | nil,
          join: boolean,
          check_store: boolean,
          placement: {module, term},
          data_dir: Path.t(),
          clock: {module, term},
          ttl_ms: pos_integer,
          renew_jitter: float,
          skew_margin_ms: non_neg_integer,
          idle_timeout_ms: pos_integer,
          op_timeout_ms: pos_integer,
          call_timeout_ms: pos_integer,
          hint_limit: pos_integer,
          migrations:
            [{pos_integer, String.t() | (Alambique.Tx.t() -> any)}] | {module, atom, list},
          schema_version: non_neg_integer | nil,
          cell_options: {module, atom, list} | nil,
          cell_options_timeout_ms: pos_integer,
          cell_options_invalid: :fallback | :refuse,
          migration_window: pos_integer,
          moved_grace_ms: non_neg_integer,
          deletion_grace_ms: non_neg_integer,
          trash: map,
          scrub: map | nil,
          sweeper: map | nil,
          local_cache: %{max_bytes: pos_integer, interval_ms: pos_integer} | nil,
          after_ack: (String.t(), pos_integer -> any) | nil,
          pipeline_depth: pos_integer,
          feed_capture: boolean,
          feed_host_prefixes: [String.t()],
          feed: %{
            window_ms: pos_integer,
            retention_ms: pos_integer | nil,
            prune_interval_ms: pos_integer,
            publish_retry_ms: pos_integer,
            publish_retry_max_ms: pos_integer,
            max_backlog_batches: pos_integer,
            object_batches: pos_integer,
            linger_ms: non_neg_integer,
            stop_publish_ms: non_neg_integer,
            cleanup: :in_write | :idle | :after_publish | :idle_or_write,
            cleanup_after_ms: pos_integer,
            cleanup_rows: pos_integer | nil,
            hand_over_rows: pos_integer | nil,
            hand_over: :cell | :sender | :native,
            reader_cache_kib: pos_integer | nil,
            reader_close: :after_read | :after_burst | nil,
            shards: pos_integer,
            internal_prefixes: [String.t()],
            tables: %{String.t() => Capture.spec()},
            other_tables: :capture | :skip,
            max_object_bytes: pos_integer
          },
          compaction: map | nil,
          retention: keyword | nil,
          compactor: atom,
          cleanups: atom,
          holds: atom,
          nodes: map | nil,
          node_registry: atom,
          peers: atom,
          release_slots: atom,
          lazy_restore: map | nil,
          drain: map,
          quarantine: map | nil,
          list_cells: %{
            page_size: pos_integer,
            max_limit: pos_integer,
            timeout_ms: pos_integer
          },
          query: %{
            cache_bytes: pos_integer,
            concurrency: pos_integer,
            max_statement_share: float,
            timeout_ms: pos_integer,
            page_size: pos_integer,
            stale_tmp_seconds: pos_integer,
            restore_attempts: pos_integer,
            reflink: boolean
          },
          sql: %{
            statement_timeout_ms: pos_integer,
            script_timeout_ms: pos_integer,
            max_result_rows: pos_integer,
            max_result_bytes: pos_integer,
            max_concurrent_statements: pos_integer,
            orphan_frames: :stop | :replicate,
            locking_mode: :normal | :exclusive
          },
          replicas:
            %{
              max_cells: pos_integer,
              max_bytes: pos_integer,
              cache_kib: pos_integer,
              poll_ms: pos_integer,
              poll_max_ms: pos_integer,
              idle_ms: pos_integer,
              marker_ttl_ms: pos_integer,
              on_stale: :refresh | :owner,
              refresh_timeout_ms: pos_integer,
              drift_ppm: non_neg_integer
            }
            | nil,
          routing: %{hops: pos_integer, attempts: pos_integer, slack_ms: pos_integer},
          wake: %{
            fence_attempts: pos_integer,
            failure_backoff_ms: pos_integer,
            backoff_ms: pos_integer,
            backoff_max_ms: pos_integer,
            migrations_timeout_ms: pos_integer,
            backoff_factor: number,
            backoff_jitter: float
          },
          wal: %{
            checkpoint_bytes: pos_integer,
            checkpoint_deadline_ms: pos_integer,
            budget_interval_ms: pos_integer,
            max_bytes: pos_integer | nil
          },
          awake: %{
            max_cells: pos_integer,
            max_wakes: pos_integer,
            max_pending: pos_integer,
            cache_kib: pos_integer,
            idle_cache_after_ms: pos_integer | nil,
            idle_close_after_ms: pos_integer | nil,
            idle_cache_kib: non_neg_integer,
            lookaside_bytes: non_neg_integer | nil,
            lookaside_count: non_neg_integer | nil,
            idle_gc: boolean,
            track_bytes: boolean,
            wake_queue_ms: pos_integer,
            max_wake_queue: pos_integer,
            max_bytes: pos_integer | nil,
            cell_cache_kib_max: pos_integer | nil,
            cell_idle_timeout_ms_min: pos_integer | nil,
            cell_idle_timeout_ms_max: pos_integer | nil
          },
          relocate: %{fence_attempts: pos_integer, timeout_ms: pos_integer, poll_ms: pos_integer},
          rewind: %{
            fence_attempts: pos_integer,
            timeout_ms: pos_integer,
            poll_ms: pos_integer,
            max_bytes: pos_integer | nil
          },
          schema: %{check_page: pos_integer, listing_timeout_ms: pos_integer},
          restore: %{
            edge_bytes: pos_integer,
            fetch_concurrency: pos_integer,
            max_inflight_bytes: pos_integer
          },
          read_limits: %{max_object_bytes: pos_integer, max_control_bytes: pos_integer},
          encryption: Crypto.t() | nil,
          retry: %{max_attempts: pos_integer, check_timeout_ms: pos_integer},
          upload: %{retry_backoff_ms: pos_integer, retry_backoff_max_ms: pos_integer},
          breaker: %{
            failures: pos_integer,
            cooldown_ms: pos_integer,
            probe_timeout_ms: pos_integer,
            detail_limit: pos_integer,
            log_interval_ms: pos_integer
          },
          hydrator: %{poll_ms: pos_integer},
          supervisor: atom,
          registry: atom,
          live: atom,
          scope: atom,
          store_identity: String.t(),
          hints: atom,
          breakers: atom,
          drain_status: atom,
          admission: atom,
          wakes: atom,
          locations: atom,
          query_supervisor: atom,
          inflight: atom,
          replica_registry: atom,
          replica_supervisor: atom,
          replica_manager: atom,
          replica_memo: atom
        }

  @doc "Validates `opts` and builds the configuration; raises `ArgumentError` with the reason."
  @spec build(keyword) :: t
  def build(opts) do
    unless Keyword.keyword?(opts), do: Validate.bad!("options must be a keyword list")

    case Keyword.keys(opts) -- @known do
      [] -> :ok
      unknown -> Validate.bad!("unknown options #{inspect(unknown)}")
    end

    preset_opts = Presets.options!(Keyword.get(opts, :preset))
    budget_opts = Budget.derive!(opts)
    opts = merge_layers([@defaults, preset_opts, budget_opts, opts])

    # Each section reads the options and what the sections before it built.
    Enum.reduce(sections(), %{}, fn section, config ->
      Map.merge(config, section.(opts, config))
    end)
  end

  defp merge_layers(layers), do: Enum.reduce(layers, [], &merge_layer/2)

  defp merge_layer([], acc), do: acc
  defp merge_layer(layer, []), do: layer
  defp merge_layer(layer, acc), do: Keyword.merge(acc, layer, &merge_option/3)

  defp merge_option(_key, base, override) do
    if Keyword.keyword?(base) and Keyword.keyword?(override) do
      Keyword.merge(base, override)
    else
      override
    end
  end

  defp sections, do: basic_sections() ++ feature_sections()

  defp basic_sections,
    do: [&identity/2, &placement_section/2, &lease/2, &timeouts/2, &graces/2]

  defp feature_sections do
    [
      &feed_section/2,
      &lazy_and_query/2,
      &migrations_section/2,
      &cell_options_section/2,
      &sql_and_awake/2,
      &housekeeping/2,
      &storage/2,
      &protocol/2,
      &cluster/2,
      &names/2
    ]
  end

  defp identity(opts, _config) do
    %{
      name: fetch_atom!(opts, :name),
      node_id: node_id!(opts),
      incarnation: Base.url_encode64(:crypto.strong_rand_bytes(16), padding: false),
      preset: opts[:preset],
      memory_budget_bytes: opts[:memory_budget_bytes],
      disk_budget_bytes: opts[:disk_budget_bytes],
      join: Validate.bool!(opts, :join),
      check_store: Validate.bool!(opts, :check_store)
    }
  end

  defp node_id!(opts) do
    node_id = Keyword.get_lazy(opts, :node_id, fn -> Atom.to_string(node()) end)

    unless is_binary(node_id) and node_id != "",
      do: Validate.bad!(":node_id must be a non-empty string")

    node_id
  end

  defp placement_section(opts, _config) do
    placement = placement!(opts)

    unless match?({mod, _} when is_atom(mod), opts[:clock]),
      do: Validate.bad!(":clock must be {module, config}")

    data_dir = required!(opts, :data_dir)
    unless is_binary(data_dir), do: Validate.bad!(":data_dir must be a path string")

    %{
      placement: placement,
      store_identity: store_identity(placement),
      data_dir: data_dir,
      clock: opts[:clock]
    }
  end

  defp lease(opts, _config) do
    ttl = Validate.pos_int!(opts, :lease_ttl_ms)
    skew = opts[:skew_margin_ms]

    unless is_integer(skew) and skew >= 0,
      do: Validate.bad!(":skew_margin_ms must be a non-negative integer")

    unless ttl > 2 * skew,
      do: Validate.bad!(":lease_ttl_ms must be greater than twice :skew_margin_ms")

    %{ttl_ms: ttl, skew_margin_ms: skew, renew_jitter: jitter!(opts)}
  end

  defp timeouts(opts, _config) do
    %{
      idle_timeout_ms: Validate.pos_int!(opts, :idle_timeout_ms),
      op_timeout_ms: Validate.pos_int!(opts, :op_timeout_ms),
      call_timeout_ms: Validate.pos_int!(opts, :call_timeout_ms),
      hint_limit: Validate.pos_int!(opts, :hint_limit),
      migration_window: Validate.pos_int!(opts, :migration_window)
    }
  end

  defp graces(opts, _config) do
    after_ack = opts[:after_ack]

    unless after_ack == nil or is_function(after_ack, 2),
      do: Validate.bad!(":after_ack must be a function of (cell, txid)")

    %{
      moved_grace_ms: moved_grace!(opts),
      deletion_grace_ms: deletion_grace!(opts),
      after_ack: after_ack,
      pipeline_depth: pipeline_depth!(opts)
    }
  end

  defp feed_section(opts, config), do: Feed.section(opts[:feed], config.idle_timeout_ms)

  defp lazy_and_query(opts, _config),
    do: %{
      lazy_restore: ReplicationConfig.lazy_restore(opts[:lazy_restore]),
      query: Cluster.query(opts[:query])
    }

  defp migrations_section(opts, config),
    do: Migrations.section(opts, config.ttl_ms, config.renew_jitter, config.op_timeout_ms)

  defp cell_options_section(opts, config),
    do: Awake.cell_options_section(opts, config.ttl_ms, config.renew_jitter)

  defp sql_and_awake(opts, config) do
    Awake.sql_and_awake(
      opts,
      config.op_timeout_ms,
      config.idle_timeout_ms,
      config.feed,
      config.lazy_restore
    )
  end

  defp housekeeping(opts, _config), do: Housekeeping.section(opts)

  defp storage(opts, _config) do
    %{
      wal: ReplicationConfig.wal(opts[:wal]),
      relocate: Cluster.relocate(opts[:relocate]),
      rewind: ReplicationConfig.rewind(opts[:rewind]),
      restore: ReplicationConfig.restore(opts[:restore]),
      read_limits: ReplicationConfig.read_limits(opts[:read_limits]),
      routing: Cluster.routing(opts[:routing]),
      encryption: Crypto.encryption!(opts[:encryption])
    }
  end

  defp protocol(opts, config) do
    ReplicationConfig.protocol_section(
      opts,
      config.ttl_ms,
      config.skew_margin_ms,
      config.renew_jitter
    )
  end

  defp cluster(opts, config),
    do: Cluster.section(opts, config.ttl_ms, config.skew_margin_ms, config.op_timeout_ms)

  defp names(_opts, %{name: name}),
    do: Map.new(@names, fn {key, suffix} -> {key, Module.concat(name, suffix)} end)

  # Names where the data lives, not how it is reached: the sorted locations of
  # the placement with the location of their stores (design §8). Equal on every
  # node of one deployment whatever its credentials or timeouts, and hashed so
  # that nothing else travels with it.
  @doc false
  @spec store_identity({module, term}) :: String.t()
  def store_identity({mod, opts}) do
    locations =
      case mod.locations(opts) do
        {:ok, [_ | _] = list} ->
          list

        other ->
          Validate.bad!(":placement locations must be a non-empty list, got #{inspect(other)}")
      end

    named =
      locations
      |> Enum.map(&{&1.id, &1.prefix, Store.location(&1.store)})
      |> Enum.sort()

    :sha256
    |> :crypto.hash(:erlang.term_to_binary(named, [:deterministic]))
    |> binary_part(0, 8)
    |> Base.encode16(case: :lower)
  end

  @doc "Defaults of the `:sweeper` option."
  @spec sweeper_defaults() :: keyword
  def sweeper_defaults, do: Housekeeping.sweeper_defaults()

  @doc "Configuration of a running instance, or `:error`."
  @spec fetch(atom) :: {:ok, t} | :error
  def fetch(name) do
    case :persistent_term.get({__MODULE__, name}, nil) do
      nil -> :error
      config -> {:ok, config}
    end
  end

  @doc "Configuration of a running instance."
  @spec fetch!(atom) :: t
  def fetch!(name) do
    case fetch(name) do
      {:ok, config} -> config
      :error -> raise ArgumentError, "no Alambique instance named #{inspect(name)} is running"
    end
  end

  @doc false
  @spec put(t) :: :ok
  def put(config), do: :persistent_term.put({__MODULE__, config.name}, config)

  @doc false
  @spec delete(atom) :: boolean
  def delete(name), do: :persistent_term.erase({__MODULE__, name})

  # Every store call of the cell, the compactor and the router goes through a
  # context built here, so the store is guarded once (design §3).
  defp guarded(config, location), do: Breaker.guard(config, location)

  @doc "Lease context for the cell data in `location`."
  @spec lease_ctx(t, Location.t()) :: Lease.ctx()
  def lease_ctx(config, %Location{} = location) do
    Lease.ctx(
      store: guarded(config, location),
      clock: config.clock,
      prefix: location.prefix,
      ttl_ms: config.ttl_ms,
      skew_margin_ms: config.skew_margin_ms,
      incarnation: config.incarnation,
      max_control_bytes: config.read_limits.max_control_bytes
    )
  end

  @doc "Node registry context for `location`; its TTL is the `:registry` one."
  @spec nodes_ctx(t, Location.t()) :: Nodes.ctx()
  def nodes_ctx(%{nodes: registry} = config, %Location{} = location) do
    Nodes.ctx(
      store: guarded(config, location),
      clock: config.clock,
      prefix: location.prefix,
      ttl_ms: registry.ttl_ms,
      skew_margin_ms: config.skew_margin_ms,
      page_size: registry.page_size,
      max_control_bytes: config.read_limits.max_control_bytes
    )
  end

  @doc """
  How the cell wakes from the store: `:ranged` (a lazy restore, the file is
  served while pages arrive) or `:whole` (the whole chain is read before the
  first statement). The one place that decides it; today it is the setting of
  the instance.
  """
  @spec lazy_mode(t, :ranged | :whole | nil) :: :ranged | :whole
  def lazy_mode(%{lazy_restore: nil}, _cell_mode), do: :whole
  def lazy_mode(%{lazy_restore: %{mode: mode}}, nil), do: mode
  def lazy_mode(_config, cell_mode), do: cell_mode

  @doc "Replication context for the cell data in `location`."
  @spec repl_ctx(t, Location.t()) :: Codec.ctx()
  def repl_ctx(config, %Location{} = location) do
    ctx =
      Replication.ctx(
        store: guarded(config, location),
        prefix: location.prefix,
        node: config.node_id,
        clock: config.clock,
        timeout_ms: config.op_timeout_ms,
        max_attempts: config.retry.max_attempts,
        check_timeout_ms: config.retry.check_timeout_ms,
        edge_bytes: config.restore.edge_bytes,
        fetch_concurrency: config.restore.fetch_concurrency,
        max_inflight_bytes: config.restore.max_inflight_bytes,
        max_object_bytes: config.read_limits.max_object_bytes,
        max_control_bytes: config.read_limits.max_control_bytes,
        page_sidecar: page_sidecar(config.lazy_restore, config.encryption)
      )

    attach_encryption(ctx, config.encryption)
  end

  defp attach_encryption(ctx, nil), do: ctx
  defp attach_encryption(ctx, encryption), do: Map.put(ctx, :encryption, encryption)

  @doc false
  @spec default_statement_slots(pos_integer) :: pos_integer
  def default_statement_slots(dirty_io) when is_integer(dirty_io),
    do: Awake.default_statement_slots(dirty_io)

  @doc false
  @spec lookaside_error(term, term) :: String.t() | nil
  def lookaside_error(bytes, count), do: Awake.lookaside_error(bytes, count)

  @doc false
  @spec cell_option_keys() :: [atom]
  def cell_option_keys, do: Awake.cell_option_keys()

  @doc false
  @spec check_cell_option(atom, term) :: :ok | {:error, String.t()}
  def check_cell_option(key, value), do: Awake.check_cell_option(key, value)

  @doc """
  Checks a list of migrations: `{version, sql | fun/1}` with unique, positive
  versions contiguous from 1 (`[]` is allowed). Returns it sorted by version.
  """
  @spec validate_migrations(term) :: {:ok, [{pos_integer, term}]} | {:error, String.t()}
  def validate_migrations(list), do: Migrations.validate(list)

  @doc """
  The migrations of `cell`: the instance's list, or the result of
  `apply(module, function, [cell | extra_args])` for a per-cell instance,
  validated like the list. The function runs in a process of its own and is
  waited for at most `wake.migrations_timeout_ms`. A failure, a timeout
  included, is `{:error, {:bad_migrations, message}}`.
  """
  @spec migrations_for(t, String.t()) ::
          {:ok, [{pos_integer, String.t() | (Alambique.Tx.t() -> any)}]}
          | {:error, {:bad_migrations, String.t()}}
  def migrations_for(%{migrations: list}, _cell) when is_list(list), do: {:ok, list}

  def migrations_for(%{migrations: mfa, wake: %{migrations_timeout_ms: timeout}}, cell),
    do: Migrations.resolve(mfa, timeout, cell)

  # Objects larger than `:verify_bytes` get a page-hash sidecar; smaller ones
  # are read whole and checked before they are served anyway. Encrypted
  # instances authenticate whole envelopes with AEAD and skip page sidecars.
  defp page_sidecar(%{page_sidecar: true, verify_bytes: bytes}, nil), do: bytes
  defp page_sidecar(_lazy_restore, _encryption), do: nil

  # `:placement` names the module; `:store` and `:prefix` are the shorthand for
  # `Alambique.Placement.Single`.
  defp placement!(opts) do
    placement =
      case {opts[:placement], opts[:store]} do
        {nil, nil} ->
          Validate.bad!(":store or :placement is required")

        {nil, store} ->
          {Alambique.Placement.Single,
           [
             store: Store.conceal(store),
             prefix: Keyword.get(opts, :prefix, "alambique")
           ]}

        {placement, nil} ->
          if Keyword.has_key?(opts, :prefix),
            do: Validate.bad!(":prefix belongs to the placement options")

          placement

        {_, _} ->
          Validate.bad!(":placement replaces :store and :prefix, give one of them")
      end

    check_placement!(placement)
  end

  defp check_placement!({mod, _} = placement) when is_atom(mod) and mod != nil do
    unless Code.ensure_loaded?(mod) and function_exported?(mod, :locate, 2) and
             function_exported?(mod, :locations, 1),
           do:
             Validate.bad!(":placement module #{inspect(mod)} must implement Alambique.Placement")

    with true <- function_exported?(mod, :validate_options, 1),
         {:error, message} <- mod.validate_options(elem(placement, 1)) do
      Validate.bad!(message)
    end

    placement
  end

  defp check_placement!(_), do: Validate.bad!(":placement must be {module, opts}")

  defp moved_grace!(opts) do
    value = opts[:moved_grace_ms]

    unless is_integer(value) and value >= 0,
      do: Validate.bad!(":moved_grace_ms must be a non-negative integer")

    value
  end

  defp deletion_grace!(opts) do
    value = Keyword.get_lazy(opts, :deletion_grace_ms, &Trash.default_grace_ms/0)

    unless is_integer(value) and value >= 0,
      do: Validate.bad!(":deletion_grace_ms must be a non-negative integer")

    value
  end

  defp required!(opts, key) do
    case Keyword.fetch(opts, key) do
      {:ok, value} -> value
      :error -> Validate.bad!("#{inspect(key)} is required")
    end
  end

  defp fetch_atom!(opts, key) do
    value = Keyword.get(opts, key, Alambique)
    unless is_atom(value) and value != nil, do: Validate.bad!("#{inspect(key)} must be an atom")
    value
  end

  defp jitter!(opts) do
    jitter = opts[:lease_renew_jitter]

    unless is_number(jitter) and jitter >= 0 and jitter <= 0.5,
      do: Validate.bad!(":lease_renew_jitter must be a number from 0 to 0.5")

    jitter
  end

  defp pipeline_depth!(opts) do
    depth = Validate.pos_int!(opts, :pipeline_depth)
    max = Replication.Chain.window()
    if depth > max, do: Validate.bad!(":pipeline_depth must be at most #{max}")
    depth
  end
end
