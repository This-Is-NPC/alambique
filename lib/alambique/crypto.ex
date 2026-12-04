defmodule Alambique.Crypto do
  @moduledoc """
  Authenticated per-object envelope encryption using OTP `:crypto` AES-256-GCM.

  Each sealed object gets a fresh random 32-byte Data Encryption Key (DEK) and
  independent 96-bit IVs for DEK wrapping and payload encryption:

      <<"ALMENC",
        1::8,
        key_id_len::unsigned-big-16,
        key_id::binary-size(key_id_len),
        wrap_iv::binary-size(12),
        wrapped_dek::binary-size(32),
        wrap_tag::binary-size(16),
        payload_iv::binary-size(12),
        payload_len::unsigned-big-64,
        ciphertext::binary-size(payload_len),
        payload_tag::binary-size(16)>>

  Both AEAD operations bind the object to its cell and key via AAD:

    * Wrap AAD: `cell_id <> <<0>> <> object_key <> <<0>> <> "wrap"`
    * Payload AAD: `cell_id <> <<0>> <> object_key <> <<0>> <> key_id`

  Any tampering with the header, wrapped DEK, IVs, ciphertext, tags, length,
  cell binding, or object key binding is rejected with
  `{:error, {:decryption_failed, reason}}`.
  """

  alias Alambique.KeyProvider

  @magic "ALMENC"
  @version 1
  @key_len 32
  @iv_len 12
  @tag_len 16
  @max_key_id_len 1_024
  @fixed_body_len @iv_len + @key_len + @tag_len + @iv_len + 8

  @type parse_reason ::
          :invalid_header
          | {:unsupported_version, byte()}
          | :truncated
          | :trailing_bytes

  @type decrypt_reason ::
          parse_reason()
          | :dek_unwrap_failed
          | :payload_auth_failed

  @type envelope_error :: {:decryption_failed, decrypt_reason()} | {:key_error, term()}

  @doc "Returns `true` when `bytes` begins with the `ALMENC` envelope magic."
  @spec encrypted?(binary()) :: boolean()
  def encrypted?(<<@magic, _::binary>>), do: true
  def encrypted?(bytes) when is_binary(bytes), do: false

  @doc "Extracts the `key_id` recorded in an `ALMENC` envelope header."
  @spec key_id(binary()) :: {:ok, String.t()} | {:error, {:decryption_failed, parse_reason()}}
  def key_id(envelope) when is_binary(envelope) do
    with {:ok, parsed} <- parse_envelope(envelope), do: {:ok, parsed.key_id}
  end

  @doc """
  Seals `plaintext` for `(cell_id, object_key)` using the active KEK fetched
  from `provider`.
  """
  @spec seal(KeyProvider.any_provider(), String.t(), String.t(), binary()) ::
          {:ok, binary()} | {:error, {:key_error, term()}}
  def seal(provider, cell_id, object_key, plaintext)
      when is_binary(cell_id) and is_binary(object_key) and is_binary(plaintext) do
    with {:ok, {key_id, kek}} <- KeyProvider.fetch_active(provider, cell_id) do
      {:ok, seal_with_key(key_id, kek, cell_id, object_key, plaintext)}
    end
  end

  @doc """
  Opens and authenticates `envelope` for `(cell_id, object_key)` by resolving
  the envelope's `key_id` through `provider`.
  """
  @spec open(KeyProvider.any_provider(), String.t(), String.t(), binary()) ::
          {:ok, binary()} | {:error, envelope_error()}
  def open(provider, cell_id, object_key, envelope)
      when is_binary(cell_id) and is_binary(object_key) and is_binary(envelope) do
    with {:ok, parsed} <- parse_envelope(envelope),
         {:ok, kek} <- KeyProvider.fetch_version(provider, cell_id, parsed.key_id) do
      open_parsed(kek, cell_id, object_key, parsed)
    end
  end

  @doc """
  Seals `plaintext` directly with a 32-byte `kek` and opaque `key_id`.
  """
  @spec seal_with_key(String.t(), binary(), String.t(), String.t(), binary()) :: binary()
  def seal_with_key(key_id, kek, cell_id, object_key, plaintext)
      when is_binary(key_id) and byte_size(key_id) >= 1 and byte_size(key_id) <= @max_key_id_len and
             is_binary(kek) and byte_size(kek) == @key_len and is_binary(cell_id) and
             is_binary(object_key) and is_binary(plaintext) do
    dek = :crypto.strong_rand_bytes(@key_len)
    wrap_iv = :crypto.strong_rand_bytes(@iv_len)
    payload_iv = :crypto.strong_rand_bytes(@iv_len)

    {wrapped_dek, wrap_tag} =
      aead_encrypt(kek, wrap_iv, dek, wrap_aad(cell_id, object_key))

    {ciphertext, payload_tag} =
      aead_encrypt(dek, payload_iv, plaintext, payload_aad(cell_id, object_key, key_id))

    key_id_len = byte_size(key_id)
    payload_len = byte_size(ciphertext)

    <<@magic, @version::8, key_id_len::unsigned-big-16, key_id::binary, wrap_iv::binary,
      wrapped_dek::binary, wrap_tag::binary, payload_iv::binary, payload_len::unsigned-big-64,
      ciphertext::binary, payload_tag::binary>>
  end

  @doc """
  Opens and authenticates `envelope` directly with a 32-byte `kek`.
  """
  @spec open_with_key(binary(), String.t(), String.t(), binary()) ::
          {:ok, binary()} | {:error, {:decryption_failed, decrypt_reason()}}
  def open_with_key(kek, cell_id, object_key, envelope)
      when is_binary(kek) and byte_size(kek) == @key_len and is_binary(cell_id) and
             is_binary(object_key) and is_binary(envelope) do
    with {:ok, parsed} <- parse_envelope(envelope) do
      open_parsed(kek, cell_id, object_key, parsed)
    end
  end

  defp open_parsed(kek, cell_id, object_key, parsed) do
    w_aad = wrap_aad(cell_id, object_key)
    p_aad = payload_aad(cell_id, object_key, parsed.key_id)

    with {:ok, dek} <-
           aead_decrypt(
             kek,
             parsed.wrap_iv,
             parsed.wrapped_dek,
             w_aad,
             parsed.wrap_tag,
             :dek_unwrap_failed
           ) do
      aead_decrypt(
        dek,
        parsed.payload_iv,
        parsed.ciphertext,
        p_aad,
        parsed.payload_tag,
        :payload_auth_failed
      )
    end
  end

  defp aead_encrypt(key, iv, plaintext, aad) do
    :crypto.crypto_one_time_aead(:aes_256_gcm, key, iv, plaintext, aad, @tag_len, true)
  end

  defp aead_decrypt(key, iv, ciphertext, aad, tag, error_reason) do
    case :crypto.crypto_one_time_aead(:aes_256_gcm, key, iv, ciphertext, aad, tag, false) do
      plaintext when is_binary(plaintext) -> {:ok, plaintext}
      :error -> {:error, {:decryption_failed, error_reason}}
    end
  end

  defp wrap_aad(cell_id, object_key), do: <<cell_id::binary, 0, object_key::binary, 0, "wrap">>

  defp payload_aad(cell_id, object_key, key_id),
    do: <<cell_id::binary, 0, object_key::binary, 0, key_id::binary>>

  defp parse_envelope(<<@magic, @version::8, key_id_len::unsigned-big-16, rest::binary>>) do
    if key_id_len < 1 or key_id_len > @max_key_id_len do
      {:error, {:decryption_failed, :invalid_header}}
    else
      parse_key_id(rest, key_id_len)
    end
  end

  defp parse_envelope(<<@magic, @version::8, _::binary>>),
    do: {:error, {:decryption_failed, :truncated}}

  defp parse_envelope(<<@magic, version::8, _::binary>>),
    do: {:error, {:decryption_failed, {:unsupported_version, version}}}

  defp parse_envelope(<<@magic>>), do: {:error, {:decryption_failed, :truncated}}

  defp parse_envelope(_other), do: {:error, {:decryption_failed, :invalid_header}}

  defp parse_key_id(rest, key_id_len) when byte_size(rest) < key_id_len + @fixed_body_len,
    do: {:error, {:decryption_failed, :truncated}}

  defp parse_key_id(rest, key_id_len) do
    <<key_id::binary-size(^key_id_len), wrap_iv::binary-size(@iv_len),
      wrapped_dek::binary-size(@key_len), wrap_tag::binary-size(@tag_len),
      payload_iv::binary-size(@iv_len), payload_len::unsigned-big-64, tail::binary>> = rest

    expected_tail = payload_len + @tag_len

    cond do
      byte_size(tail) < expected_tail ->
        {:error, {:decryption_failed, :truncated}}

      byte_size(tail) > expected_tail ->
        {:error, {:decryption_failed, :trailing_bytes}}

      true ->
        <<ciphertext::binary-size(^payload_len), payload_tag::binary-size(@tag_len)>> = tail

        {:ok,
         %{
           key_id: key_id,
           wrap_iv: wrap_iv,
           wrapped_dek: wrapped_dek,
           wrap_tag: wrap_tag,
           payload_iv: payload_iv,
           ciphertext: ciphertext,
           payload_tag: payload_tag
         }}
    end
  end
end
