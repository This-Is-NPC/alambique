defmodule Alambique.Replication.Codec do
  @moduledoc false
  # Seam between replication I/O (`Replicator`, `Restore`, `Objects`) and
  # optional per-cell envelope encryption (`Alambique.Crypto`).

  alias Alambique.Config.Crypto, as: CryptoConfig
  alias Alambique.Crypto
  alias Alambique.Replication.Keys

  @enc_value "aead-v1"
  # Fixed suffix of every segment or snapshot key: "/<4hex>/<16hex>-<16hex>.ltx"
  @ltx_suffix_len 43

  @type ctx :: %{
          optional(:budget_cut) => boolean,
          optional(:missing_final) => boolean,
          optional(:encryption) => CryptoConfig.t(),
          store: {module, term},
          prefix: String.t(),
          node: String.t(),
          clock: {module, term},
          backoff_ms: pos_integer,
          max_backoff_ms: pos_integer,
          max_attempts: pos_integer,
          check_timeout_ms: pos_integer,
          timeout_ms: pos_integer,
          edge_bytes: pos_integer,
          fetch_concurrency: pos_integer,
          max_inflight_bytes: pos_integer,
          max_object_bytes: pos_integer,
          max_control_bytes: pos_integer,
          page_sidecar: non_neg_integer | nil
        }

  @type codec_decrypt_reason ::
          Crypto.decrypt_reason()
          | :encryption_not_configured
          | {:unsupported_encryption, term()}

  @type decode_error ::
          {:decryption_failed, codec_decrypt_reason()}
          | {:key_error, term()}
          | {:unencrypted_object, String.t()}

  @doc "Whether client-side envelope encryption is enabled on `ctx`."
  @spec enabled?(map()) :: boolean()
  def enabled?(%{encryption: %{provider: _}}), do: true
  def enabled?(_ctx), do: false

  @doc "Whether `bytes` or `meta` indicates an encrypted object."
  @spec encrypted_object?(binary(), map()) :: boolean()
  def encrypted_object?(bytes, meta) when is_binary(bytes) and is_map(meta),
    do: Crypto.encrypted?(bytes) or Map.get(meta, "enc") != nil

  @doc """
  Extracts the cell ID from a segment or snapshot object key under `prefix`.
  Returns `:not_cell_object` for sidecars, control objects, and other keys.
  """
  @spec cell_from_key(String.t(), String.t()) :: {:ok, String.t()} | :not_cell_object
  def cell_from_key(prefix, key) when is_binary(prefix) and is_binary(key) do
    cells_prefix = prefix <> "/cells/"
    prefix_len = byte_size(cells_prefix)

    with true <- String.starts_with?(key, cells_prefix),
         %{} <- Keys.file_info(key),
         cell_len = byte_size(key) - prefix_len - @ltx_suffix_len,
         true <- cell_len > 0 do
      {:ok, binary_part(key, prefix_len, cell_len)}
    else
      _ -> :not_cell_object
    end
  end

  @doc """
  Seals `bytes` when encryption is enabled on `ctx`, returning
  `{:ok, wire_bytes, %{"enc" => "aead-v1"}}`. Passes plaintext through
  unchanged with empty metadata when encryption is disabled.
  """
  @spec encode(map(), String.t(), String.t(), binary()) ::
          {:ok, binary(), %{optional(String.t()) => String.t()}}
          | {:error, {:key_error, term()}}
  def encode(%{encryption: %{provider: provider}}, cell, key, bytes)
      when is_binary(cell) and is_binary(key) and is_binary(bytes) do
    with {:ok, envelope} <- Crypto.seal(provider, cell, key, bytes) do
      {:ok, envelope, %{"enc" => @enc_value}}
    end
  end

  def encode(_ctx, _cell, _key, bytes) when is_binary(bytes), do: {:ok, bytes, %{}}

  @doc """
  Unseals and authenticates `bytes` for `(cell, key)` when the object is
  encrypted (by magic or metadata). Handles `allow_plaintext` migration policy
  when encryption is enabled, and refuses encrypted objects when encryption is
  not configured.
  """
  @spec decode(map(), String.t(), String.t(), binary(), map()) ::
          {:ok, binary()} | {:error, decode_error()}
  def decode(ctx, cell, key, bytes, meta)
      when is_map(ctx) and is_binary(cell) and is_binary(key) and is_binary(bytes) and
             is_map(meta) do
    enc_meta = Map.get(meta, "enc")
    encrypted? = Crypto.encrypted?(bytes)

    case Map.get(ctx, :encryption) do
      %{provider: provider, allow_plaintext: allow_plaintext} ->
        decode_enabled(provider, allow_plaintext, {cell, key, bytes}, {encrypted?, enc_meta})

      nil ->
        decode_disabled(bytes, encrypted?, enc_meta)
    end
  end

  defp decode_enabled(_provider, _allow, _obj, {_encrypted?, enc})
       when enc != nil and enc != @enc_value do
    {:error, {:decryption_failed, {:unsupported_encryption, enc}}}
  end

  defp decode_enabled(provider, _allow, {cell, key, bytes}, {true, _enc}),
    do: Crypto.open(provider, cell, key, bytes)

  defp decode_enabled(_provider, _allow, _obj, {false, @enc_value}),
    do: {:error, {:decryption_failed, :invalid_header}}

  defp decode_enabled(_provider, true, {_cell, _key, bytes}, {false, nil}),
    do: {:ok, bytes}

  defp decode_enabled(_provider, false, {_cell, key, _bytes}, {false, nil}),
    do: {:error, {:unencrypted_object, key}}

  defp decode_disabled(bytes, false, nil), do: {:ok, bytes}

  defp decode_disabled(_bytes, _encrypted?, _enc),
    do: {:error, {:decryption_failed, :encryption_not_configured}}
end
