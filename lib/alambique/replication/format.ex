defmodule Alambique.Replication.Format do
  @moduledoc """
  Storage format versioning and cluster capability negotiation for N / N-1
  rolling upgrades (`docs/segment-format.md`, design §8).

  Each release declares the format version range it can read
  (`min_read_version/0`..`max_read_version/0`), the highest version it writes
  (`current_version/0`), the LTX wire version, the page-hash sidecar version,
  and optional feature flags (`:page_sidecar`, `:pipeline`).

  `negotiate/1` computes the highest write format and feature intersection
  supported by every member of a cluster, dropping to N-1 during mixed-version
  rollouts or rollbacks and rejecting incompatible version gaps (`> 1` release
  apart) or mismatched LTX wire versions.
  """

  @min_read_version 1
  @current_version 2
  @max_read_version 2
  @ltx_version 3
  @sidecar_version 1
  @features [:page_sidecar, :pipeline]

  @type feature :: :page_sidecar | :pipeline | atom()

  @type capabilities :: %{
          version: pos_integer(),
          min_read_version: pos_integer(),
          max_read_version: pos_integer(),
          ltx_version: pos_integer(),
          sidecar_version: pos_integer() | nil,
          features: [feature()]
        }

  @type negotiated :: %{
          version: pos_integer(),
          ltx_version: pos_integer(),
          sidecar_version: pos_integer() | nil,
          features: [feature()]
        }

  @type incompatible_reason ::
          {:incompatible_format,
           %{
             required(:reason) => :version_gap | :ltx_version_mismatch,
             optional(:min_read_version) => pos_integer(),
             optional(:max_write_version) => pos_integer(),
             optional(:ltx_versions) => [pos_integer()]
           }}

  @type unsupported_reason ::
          {:unsupported_format,
           %{
             optional(:version) => integer(),
             optional(:min) => pos_integer(),
             optional(:max) => pos_integer(),
             optional(:magic) => binary()
           }}
          | {:invalid_format, term()}

  @type sidecar_error ::
          {:unsupported_sidecar_version, %{version: non_neg_integer(), supported: pos_integer()}}
          | {:invalid_sidecar, :bad_header}

  @doc "Lowest storage format version this release can read (N-1 baseline)."
  @spec min_read_version() :: pos_integer()
  def min_read_version, do: @min_read_version

  @doc "Highest storage format version this release can read."
  @spec max_read_version() :: pos_integer()
  def max_read_version, do: @max_read_version

  @doc "Current storage format version written by a homogeneous cluster on this release."
  @spec current_version() :: pos_integer()
  def current_version, do: @current_version

  @doc "LTX wire format version written and read by this release."
  @spec ltx_version() :: pos_integer()
  def ltx_version, do: @ltx_version

  @doc "Page-hash sidecar format version written and read by this release."
  @spec sidecar_version() :: pos_integer()
  def sidecar_version, do: @sidecar_version

  @doc "Format capabilities advertised by a node running this release."
  @spec capabilities() :: capabilities()
  def capabilities do
    %{
      version: @current_version,
      min_read_version: @min_read_version,
      max_read_version: @max_read_version,
      ltx_version: @ltx_version,
      sidecar_version: @sidecar_version,
      features: @features
    }
  end

  @doc """
  N-1 baseline capabilities assumed for a legacy peer that joined `:members`
  without advertising `:format` capabilities.
  """
  @spec legacy_capabilities() :: capabilities()
  def legacy_capabilities do
    %{
      version: @min_read_version,
      min_read_version: @min_read_version,
      max_read_version: @min_read_version,
      ltx_version: @ltx_version,
      sidecar_version: nil,
      features: []
    }
  end

  @doc "Write format used when no cluster-negotiated override is supplied."
  @spec default_write_format() :: negotiated()
  def default_write_format do
    %{
      version: @current_version,
      ltx_version: @ltx_version,
      sidecar_version: @sidecar_version,
      features: @features
    }
  end

  @doc """
  Normalizes a peer capability advertisement or member metadata entry into a
  `t:capabilities/0` map. Legacy peers without `:format` metadata map to
  `legacy_capabilities/0`.
  """
  @spec normalize(term()) :: capabilities()
  def normalize(%{format: inner}), do: normalize(inner)

  def normalize(%{version: v, min_read_version: min_r, max_read_version: max_r} = cap)
      when is_integer(v) and is_integer(min_r) and is_integer(max_r) do
    if v > 0 and min_r > 0 and max_r >= min_r do
      %{
        version: v,
        min_read_version: min_r,
        max_read_version: max_r,
        ltx_version: norm_ltx(Map.get(cap, :ltx_version, @ltx_version)),
        sidecar_version: norm_sidecar(Map.get(cap, :sidecar_version)),
        features: norm_features(Map.get(cap, :features, []))
      }
    else
      legacy_capabilities()
    end
  end

  def normalize(_legacy), do: legacy_capabilities()

  defp norm_ltx(n) when is_integer(n) and n > 0, do: n
  defp norm_ltx(_), do: @ltx_version

  defp norm_sidecar(n) when is_integer(n) and n > 0, do: n
  defp norm_sidecar(_), do: nil

  defp norm_features(list) when is_list(list), do: list |> Enum.uniq() |> Enum.sort()
  defp norm_features(_), do: []

  @doc """
  Computes the highest write format version and feature set supported by every
  member in `peers`.

  Returns `{:ok, negotiated}` when all peers share a common LTX wire version
  and an overlapping readable/writable format version range. Returns
  `{:error, {:incompatible_format, details}}` when peers span an incompatible
  version gap (`> 1` release) or disagree on the LTX wire version.
  """
  @spec negotiate([term()]) :: {:ok, negotiated()} | {:error, incompatible_reason()}
  def negotiate([]), do: {:ok, default_write_format()}

  def negotiate(peers) when is_list(peers) do
    caps = Enum.map(peers, &normalize/1)
    ltx_versions = caps |> Enum.map(& &1.ltx_version) |> Enum.uniq() |> Enum.sort()

    case ltx_versions do
      [ltx_version] ->
        negotiate_version(caps, ltx_version)

      many ->
        {:error, {:incompatible_format, %{reason: :ltx_version_mismatch, ltx_versions: many}}}
    end
  end

  defp negotiate_version(caps, ltx_version) do
    min_readable = caps |> Enum.map(& &1.min_read_version) |> Enum.max()
    max_writable = caps |> Enum.map(&min(&1.version, &1.max_read_version)) |> Enum.min()

    if min_readable > max_writable do
      {:error,
       {:incompatible_format,
        %{reason: :version_gap, min_read_version: min_readable, max_write_version: max_writable}}}
    else
      {sidecar_version, features} = negotiate_features(caps)

      {:ok,
       %{
         version: max_writable,
         ltx_version: ltx_version,
         sidecar_version: sidecar_version,
         features: features
       }}
    end
  end

  defp negotiate_features(caps) do
    common = common_features(caps)
    sidecars = Enum.map(caps, & &1.sidecar_version)

    if :page_sidecar in common and Enum.all?(sidecars, &is_integer/1) do
      {Enum.min(sidecars), common}
    else
      {nil, List.delete(common, :page_sidecar)}
    end
  end

  defp common_features([first | rest]) do
    rest
    |> Enum.reduce(MapSet.new(first.features), fn cap, acc ->
      MapSet.intersection(acc, MapSet.new(cap.features))
    end)
    |> MapSet.to_list()
    |> Enum.sort()
  end

  @doc "Whether `version` falls within this release's readable N / N-1 range."
  @spec readable_version?(term()) :: boolean()
  def readable_version?(version)
      when is_integer(version) and version >= @min_read_version and version <= @max_read_version,
      do: true

  def readable_version?(_version), do: false

  @doc "Whether `format` supports `feature`."
  @spec supports?(negotiated() | capabilities(), feature()) :: boolean()
  def supports?(%{features: features}, feature) when is_list(features), do: feature in features

  @doc "Annotates object metadata with the storage format version."
  @spec put_meta(map(), negotiated()) :: map()
  def put_meta(meta, %{version: version}) when is_map(meta) and is_integer(version) do
    Map.put(meta, "format", Integer.to_string(version))
  end

  @doc """
  Validates the `"format"` key of object metadata before decoding a segment or
  snapshot. Objects without `"format"` are treated as N-1 baseline (`#{@min_read_version}`).
  """
  @spec validate_meta(map()) :: :ok | {:error, unsupported_reason()}
  def validate_meta(meta) when is_map(meta) do
    case Map.get(meta, "format") do
      nil -> :ok
      raw -> validate_version_value(raw)
    end
  end

  defp validate_version_value(raw) when is_binary(raw) do
    case Integer.parse(raw) do
      {version, ""} -> check_readable_version(version)
      _ -> {:error, {:invalid_format, raw}}
    end
  end

  defp validate_version_value(version) when is_integer(version),
    do: check_readable_version(version)

  defp validate_version_value(other), do: {:error, {:invalid_format, other}}

  defp check_readable_version(version) do
    if readable_version?(version) do
      :ok
    else
      {:error,
       {:unsupported_format, %{version: version, min: @min_read_version, max: @max_read_version}}}
    end
  end

  @doc """
  Validates the LTX header magic before decoding. Rejects future LTX magic
  revisions (such as `"LTX2"` or `"LTX4"`) with `{:error, {:unsupported_format, ...}}`.
  """
  @spec validate_ltx_header(binary()) :: :ok | {:error, {:unsupported_format, %{magic: binary()}}}
  def validate_ltx_header(<<"LTX1", _::binary>>), do: :ok

  def validate_ltx_header(<<"LTX", tag, _::binary>>),
    do: {:error, {:unsupported_format, %{magic: <<"LTX", tag>>}}}

  def validate_ltx_header(bin) when is_binary(bin), do: :ok

  @doc """
  Validates the header and version byte of a page-hash sidecar before decoding.
  """
  @spec validate_sidecar(binary()) :: :ok | {:error, sidecar_error()}
  def validate_sidecar(<<"ALPH", @sidecar_version, _::binary>>), do: :ok

  def validate_sidecar(<<"ALPH", version, _::binary>>),
    do: {:error, {:unsupported_sidecar_version, %{version: version, supported: @sidecar_version}}}

  def validate_sidecar(bin) when is_binary(bin), do: {:error, {:invalid_sidecar, :bad_header}}

  @doc """
  Resolves a write format option (a `t:negotiated/0` map, `{:ok, negotiated}`,
  `{:error, reason}`, or `nil` for the default write format) and verifies that
  this release can write it.
  """
  @spec resolve_write(term()) :: {:ok, negotiated()} | {:error, term()}
  def resolve_write(nil), do: {:ok, default_write_format()}
  def resolve_write({:ok, format}), do: resolve_write(format)
  def resolve_write({:error, _} = error), do: error

  def resolve_write(%{version: version, ltx_version: ltx_version, features: features} = format)
      when is_integer(version) and is_integer(ltx_version) and is_list(features) do
    cond do
      ltx_version != @ltx_version ->
        {:error,
         {:incompatible_format,
          %{reason: :ltx_version_mismatch, ltx_versions: Enum.sort([@ltx_version, ltx_version])}}}

      not readable_version?(version) ->
        {:error,
         {:unsupported_format,
          %{version: version, min: @min_read_version, max: @max_read_version}}}

      true ->
        {:ok, Map.put_new(format, :sidecar_version, nil)}
    end
  end

  def resolve_write(other), do: {:error, {:invalid_format, other}}
end
