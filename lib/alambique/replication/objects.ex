defmodule Alambique.Replication.Objects do
  @moduledoc false
  # Store access shared by restore, head, compaction and retention: paged
  # listing, and gets, heads, puts and deletes retried until a deadline.

  alias Alambique.Replication.{Codec, Keys, Retry}
  alias Alambique.Store

  @doc "Keys under `prefix`, after `start_after` when given."
  @spec list(map, String.t(), integer, String.t() | nil) :: {:ok, [String.t()]} | {:error, term}
  def list(ctx, prefix, deadline, start_after \\ nil),
    do: list(ctx, prefix, deadline, start_after, [])

  defp list(ctx, prefix, deadline, start_after, acc) do
    case page(ctx, prefix, deadline, start_after, 1000) do
      {:ok, keys, nil} -> {:ok, Enum.reverse([keys | acc]) |> Enum.concat()}
      {:ok, keys, next} -> list(ctx, prefix, deadline, next, [keys | acc])
      {:error, _} = error -> error
    end
  end

  @doc "One page of at most `limit` keys under `prefix` and the cursor of the next, retried."
  @spec page(map, String.t(), integer, String.t() | nil, pos_integer) ::
          {:ok, [String.t()], String.t() | nil} | {:error, term}
  def page(ctx, prefix, deadline, start_after, limit) do
    {store, config} = ctx.store

    Retry.run(ctx, deadline, fn ->
      case store.list(config, prefix, start_after, limit) do
        {:ok, keys, next} -> {:ok, keys, next}
        {:error, reason} -> {:retry, reason}
      end
    end)
  end

  @doc "Lists the cell once and splits it into segments and snapshots (`Keys.parse/3`)."
  @spec list_cell(map, String.t(), integer) :: {:ok, {[map], [map]}} | {:error, term}
  def list_cell(ctx, cell, deadline) do
    with {:ok, keys} <- list(ctx, Keys.files_prefix(ctx.prefix, cell), deadline),
         do: {:ok, Keys.parse(ctx.prefix, cell, keys)}
  end

  @doc """
  Like `list_cell/3`, with the keys of the segments and snapshots whose
  page-hash sidecar is listed (`Keys.sidecars/3`), whether or not the object
  itself is.
  """
  @spec list_cell_sidecars(map, String.t(), integer) ::
          {:ok, {[map], [map]}, MapSet.t(String.t())} | {:error, term}
  def list_cell_sidecars(ctx, cell, deadline) do
    with {:ok, keys} <- list(ctx, Keys.files_prefix(ctx.prefix, cell), deadline),
         do: {:ok, Keys.parse(ctx.prefix, cell, keys), Keys.sidecars(ctx.prefix, cell, keys)}
  end

  @doc """
  An object and its metadata, retried. A missing object is retried too, in
  case the listing was ahead of the read, unless `ctx.missing_final` is set:
  a reader that lists first (`Alambique.Query`) then knows the file was
  deleted and lists again.

  An object over the cap of its `kind` (`:object`, `ctx.max_object_bytes`, or
  `:control`, `ctx.max_control_bytes`) is `{:error, {:too_large, size, max}}`
  at once.
  """
  @spec fetch(map, String.t(), integer, :object | :control) ::
          {:ok, binary, map} | {:error, term}
  def fetch(ctx, key, deadline, kind \\ :object) do
    max = cap(ctx, kind)

    result =
      Retry.run(ctx, deadline, fn ->
        case Store.get_capped(ctx.store, key, max) do
          {:ok, body, _etag, meta} -> {:ok, body, meta}
          {:error, reason} -> retry_or_final(ctx, reason)
        end
      end)

    decode_fetched(result, ctx, key, kind)
  end

  defp cap(ctx, :object), do: ctx.max_object_bytes
  defp cap(ctx, :control), do: ctx.max_control_bytes

  defp retry_or_final(%{missing_final: true}, :not_found), do: {:error, :not_found}
  defp retry_or_final(_ctx, {:too_large, _, _} = reason), do: {:error, reason}
  defp retry_or_final(_ctx, reason), do: {:retry, reason}

  @doc "Like `fetch/4`, but a missing object is `:none` at once instead of being retried."
  @spec fetch_optional(map, String.t(), integer, :object | :control) ::
          {:ok, binary, map} | :none | {:error, term}
  def fetch_optional(ctx, key, deadline, kind \\ :object) do
    max = cap(ctx, kind)

    result =
      Retry.run(ctx, deadline, fn ->
        case Store.get_capped(ctx.store, key, max) do
          {:ok, body, _etag, meta} -> {:ok, body, meta}
          {:error, :not_found} -> :none
          {:error, reason} -> retry_or_final(%{}, reason)
        end
      end)

    decode_fetched(result, ctx, key, kind)
  end

  defp decode_fetched({:ok, body, meta}, ctx, key, :object) do
    case Codec.cell_from_key(ctx.prefix, key) do
      {:ok, cell} ->
        with {:ok, plaintext} <- Codec.decode(ctx, cell, key, body, meta),
             do: {:ok, plaintext, meta}

      :not_cell_object ->
        {:ok, body, meta}
    end
  end

  defp decode_fetched(other, _ctx, _key, _kind), do: other

  @doc """
  Part of an object, its size and its metadata, retried. With `etag` the read
  is of that version of the object only: another one, whether the store
  refuses the read or says so in the metadata, is `{:error, {:changed, key}}`
  at once.

  When encryption is enabled on `ctx` for a cell segment or snapshot, the whole
  object is fetched, authenticated, and decrypted before slicing so tampered
  ciphertext is never returned.
  """
  @spec fetch_range(map, String.t(), non_neg_integer, pos_integer, integer, String.t() | nil) ::
          {:ok, binary, non_neg_integer, map} | {:error, term}
  def fetch_range(ctx, key, offset, length, deadline, etag \\ nil) do
    if Codec.enabled?(ctx) do
      fetch_range_maybe_encrypted(ctx, key, {offset, length}, deadline, etag)
    else
      do_fetch_range(ctx, key, {offset, length}, deadline, etag)
    end
  end

  defp fetch_range_maybe_encrypted(ctx, key, range, deadline, etag) do
    case Codec.cell_from_key(ctx.prefix, key) do
      {:ok, cell} -> fetch_range_authenticated(ctx, {cell, key}, range, deadline, etag)
      :not_cell_object -> do_fetch_range(ctx, key, range, deadline, etag)
    end
  end

  defp fetch_range_authenticated(ctx, {cell, key}, {offset, length}, deadline, etag) do
    with {:ok, body, fetched_etag, meta} <- fetch_raw(ctx, key, deadline, etag),
         {:ok, plaintext} <- Codec.decode(ctx, cell, key, body, meta) do
      total = byte_size(plaintext)
      {:ok, slice_binary(plaintext, offset, length), total, attach_etag(meta, fetched_etag)}
    end
  end

  defp fetch_raw(ctx, key, deadline, etag) do
    max = ctx.max_object_bytes

    Retry.run(ctx, deadline, fn ->
      case Store.get_capped(ctx.store, key, max) do
        {:ok, _body, found, _meta} when etag != nil and found != etag ->
          {:error, {:changed, key}}

        {:ok, body, found, meta} ->
          {:ok, body, found, meta}

        {:error, reason} ->
          retry_or_final(ctx, reason)
      end
    end)
  end

  defp do_fetch_range(ctx, key, {offset, length}, deadline, etag) do
    result =
      Retry.run(ctx, deadline, fn ->
        case Store.call_get_range(ctx.store, key, offset, length, etag) do
          {:ok, _body, _total, %{"etag" => found}} when etag != nil and found != etag ->
            {:error, {:changed, key}}

          {:ok, body, total, meta} ->
            {:ok, body, total, meta}

          {:error, :precondition_failed} when etag != nil ->
            {:error, {:changed, key}}

          {:error, reason} ->
            retry_or_final(ctx, reason)
        end
      end)

    check_unencrypted_range(result)
  end

  defp check_unencrypted_range({:ok, body, _total, meta} = ok) do
    if Codec.encrypted_object?(body, meta),
      do: {:error, {:decryption_failed, :encryption_not_configured}},
      else: ok
  end

  defp check_unencrypted_range(error), do: error

  defp slice_binary(body, offset, _length) when offset >= byte_size(body), do: ""

  defp slice_binary(body, offset, length),
    do: binary_part(body, offset, min(length, byte_size(body) - offset))

  defp attach_etag(meta, etag) when is_binary(etag) and etag != "",
    do: Map.put_new(meta, "etag", etag)

  defp attach_etag(meta, _etag), do: meta

  @doc "Epoch recorded in the object metadata; a missing or unreadable one counts as 0."
  @spec epoch_of(map) :: non_neg_integer
  def epoch_of(meta) do
    case Integer.parse(Map.get(meta, "epoch", "0")) do
      {epoch, ""} -> epoch
      _ -> 0
    end
  end

  @doc """
  Data TXID recorded in the object metadata (design §6): the newest commit of
  the chain, up to this object, that changed data. An object without a
  readable one counts as `max_txid`: that can
  only flag a fence as data, never hide data.
  """
  @spec data_of(map, non_neg_integer) :: non_neg_integer
  def data_of(meta, max_txid) do
    case int(meta, "data") do
      nil -> max_txid
      data -> data
    end
  end

  @doc "Metadata of an object, retried."
  @spec head(map, String.t(), integer) :: {:ok, map} | {:error, term}
  def head(ctx, key, deadline) do
    {store, config} = ctx.store

    Retry.run(ctx, deadline, fn ->
      case store.head(config, key) do
        {:ok, _etag, meta} -> {:ok, meta}
        {:error, :not_found} = missing -> missing
        {:error, reason} -> {:retry, reason}
      end
    end)
  end

  @doc """
  Writes an object only if the key is free. `:exists` means another writer
  got there first. A failed attempt may have landed: the retry then sees
  `:exists`, which is the right answer for content-addressed keys such as
  compacted files.
  """
  @spec put_new(map, String.t(), iodata, map, integer) :: :ok | :exists | {:error, term}
  def put_new(ctx, key, body, info, deadline) do
    meta = meta(ctx, info)

    with {:ok, wire_body, enc_meta} <- encode_for_key(ctx, key, body) do
      put(ctx, key, wire_body, :if_none_match, Map.merge(meta, enc_meta), deadline)
    end
  end

  defp encode_for_key(ctx, key, body) do
    if Codec.enabled?(ctx) do
      encode_cell_key(ctx, key, body)
    else
      {:ok, body, %{}}
    end
  end

  defp encode_cell_key(ctx, key, body) do
    case Codec.cell_from_key(ctx.prefix, key) do
      {:ok, cell} -> Codec.encode(ctx, cell, key, IO.iodata_to_binary(body))
      :not_cell_object -> {:ok, body, %{}}
    end
  end

  @doc "Writes an object with the given condition and metadata, retried; `:exists` is a failed `:if_none_match`."
  @spec put(map, String.t(), iodata, Alambique.Store.condition(), map, integer) ::
          :ok | :exists | {:error, term}
  def put(ctx, key, body, condition, meta, deadline) do
    {store, config} = ctx.store

    Retry.run(ctx, deadline, fn ->
      case store.put(config, key, body, condition, meta) do
        {:ok, _etag} -> :ok
        {:error, :precondition_failed} -> :exists
        {:error, reason} -> {:retry, reason}
      end
    end)
  end

  @doc "Deletes an object, retried; a missing object counts as deleted."
  @spec delete(map, String.t(), integer) :: :ok | {:error, term}
  def delete(ctx, key, deadline) do
    {store, config} = ctx.store

    Retry.run(ctx, deadline, fn ->
      case store.delete(config, key) do
        :ok -> :ok
        {:error, :not_found} -> :ok
        {:error, reason} -> {:retry, reason}
      end
    end)
  end

  @doc """
  Object metadata for an upload: `epoch`, `data` (the data TXID, design §6)
  and `ts` (the stamp of the newest state the object holds) always, plus the
  same stamp as `litestream-timestamp` (the key of Litestream's replica
  layout), `created` (when the object was written, for retention) when given.
  The writer's node comes from the context.
  """
  @spec meta(map, %{
          required(:epoch) => integer,
          required(:data) => integer,
          optional(atom) => integer
        }) ::
          map
  def meta(ctx, %{epoch: epoch, data: data} = info) do
    base =
      for {key, value} <- [ts: info[:ts], created: info[:created]],
          value != nil,
          into: %{
            "epoch" => Integer.to_string(epoch),
            "data" => Integer.to_string(data),
            "node" => ctx.node
          },
          do: {Atom.to_string(key), Integer.to_string(value)}

    case info[:ts] do
      nil -> base
      ts -> Map.put(base, "litestream-timestamp", litestream_timestamp(ts))
    end
  end

  # Litestream's S3 replica client reads the stamp of a file from this key
  # (RFC 3339) for point-in-time restores.
  defp litestream_timestamp(ms),
    do: ms |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601()

  @doc "An integer metadata value such as `ts`; `nil` when missing or unreadable."
  @spec int(map, String.t()) :: integer | nil
  def int(meta, key) do
    case Integer.parse(Map.get(meta, key, "")) do
      {value, ""} -> value
      _ -> nil
    end
  end
end
