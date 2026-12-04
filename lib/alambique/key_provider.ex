defmodule Alambique.KeyProvider do
  @moduledoc """
  Behaviour for supplying per-cell Key Encryption Keys (KEKs) used by
  client-side envelope encryption (`Alambique.Crypto`).

  Each cell has an active 32-byte KEK identified by an opaque `key_id` string
  (1..1024 bytes). Recording `key_id` inside each encrypted object's envelope
  allows:

    * **Key rotation** — `c:fetch_key/2` returns the newest `{key_id, key}` for
      writes while `c:fetch_key/3` resolves historical `key_id` values for
      reads of older segments and snapshots.
    * **Per-cell crypto-shredding** — deleting or revoking a cell's key(s) so
      that `c:fetch_key/2` and `c:fetch_key/3` return `{:error, :key_not_found}`
      (or `{:error, :shredded}`) renders all stored objects for that cell
      cryptographically unrecoverable.

  Providers whose configuration holds credentials or master keys may also
  implement the optional `c:conceal/1` callback. Regardless of whether
  `c:conceal/1` is implemented, `Alambique.Config.Crypto` wraps the provider
  config in an opaque closure via `conceal/1` so secret material never appears
  in `inspect/1`, crash reports, or process dumps.
  """

  @key_len 32
  @max_key_id_len 1_024

  @type config :: term()
  @type cell_id :: String.t()
  @type key_id :: String.t()
  @type key :: binary()
  @type provider :: {module(), config()}
  @type concealed_provider :: {module(), {:concealed, (-> config())}}
  @type any_provider :: provider() | concealed_provider()

  @doc "Returns the active `{key_id, key}` pair (32-byte KEK) for `cell_id`."
  @callback fetch_key(config(), cell_id()) :: {:ok, {key_id(), key()}} | {:error, term()}

  @doc "Resolves a specific historical `key_id` (32-byte KEK) for `cell_id`."
  @callback fetch_key(config(), cell_id(), key_id()) :: {:ok, key()} | {:error, term()}

  @doc "Optional hook returning `config` with secrets hidden inside closures."
  @callback conceal(config()) :: config()

  @optional_callbacks conceal: 1

  @doc """
  Conceals `provider` so its configuration cannot leak in `inspect/1` or crash
  dumps. Applies `c:conceal/1` first when exported and wraps the resulting
  config in a zero-arity closure.
  """
  @spec conceal(any_provider()) :: concealed_provider()
  def conceal({mod, {:concealed, fun}} = provider) when is_atom(mod) and is_function(fun, 0),
    do: provider

  def conceal({mod, cfg}) when is_atom(mod) do
    hidden =
      if Code.ensure_loaded?(mod) and function_exported?(mod, :conceal, 1),
        do: mod.conceal(cfg),
        else: cfg

    {mod, {:concealed, fn -> hidden end}}
  end

  @doc """
  Fetches and validates the active `{key_id, key}` for `cell_id` from `provider`.
  """
  @spec fetch_active(any_provider(), cell_id()) ::
          {:ok, {key_id(), key()}} | {:error, {:key_error, term()}}
  def fetch_active({mod, raw_cfg}, cell_id) when is_atom(mod) and is_binary(cell_id) do
    cfg = unwrap(raw_cfg)

    case call_active(mod, cfg, cell_id) do
      {:ok, {key_id, key}} -> validate_active(key_id, key)
      {:error, reason} -> {:error, {:key_error, reason}}
      _other -> {:error, {:key_error, :invalid_provider_response}}
    end
  end

  @doc """
  Fetches and validates the 32-byte KEK for `(cell_id, key_id)` from `provider`.
  """
  @spec fetch_version(any_provider(), cell_id(), key_id()) ::
          {:ok, key()} | {:error, {:key_error, term()}}
  def fetch_version({mod, raw_cfg}, cell_id, key_id)
      when is_atom(mod) and is_binary(cell_id) and is_binary(key_id) do
    cfg = unwrap(raw_cfg)

    case call_version(mod, cfg, cell_id, key_id) do
      {:ok, key} -> validate_key(key)
      {:error, reason} -> {:error, {:key_error, reason}}
      _other -> {:error, {:key_error, :invalid_provider_response}}
    end
  end

  defp call_active(mod, cfg, cell_id) do
    mod.fetch_key(cfg, cell_id)
  catch
    kind, reason -> {:error, {:provider_crashed, kind, reason}}
  end

  defp call_version(mod, cfg, cell_id, key_id) do
    mod.fetch_key(cfg, cell_id, key_id)
  catch
    kind, reason -> {:error, {:provider_crashed, kind, reason}}
  end

  defp validate_active(key_id, key) do
    cond do
      not (is_binary(key_id) and byte_size(key_id) >= 1 and byte_size(key_id) <= @max_key_id_len) ->
        {:error, {:key_error, :invalid_key_id}}

      not (is_binary(key) and byte_size(key) == @key_len) ->
        {:error, {:key_error, :invalid_key_size}}

      true ->
        {:ok, {key_id, key}}
    end
  end

  defp validate_key(key) when is_binary(key) and byte_size(key) == @key_len, do: {:ok, key}
  defp validate_key(_other), do: {:error, {:key_error, :invalid_key_size}}

  defp unwrap({:concealed, fun}) when is_function(fun, 0), do: fun.()
  defp unwrap(cfg), do: cfg
end
