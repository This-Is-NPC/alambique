defmodule Alambique.Store.S3 do
  @moduledoc """
  `Alambique.Store` over the S3 API (AWS S3, Cloudflare R2, SeaweedFS).

  Config is a map:

    * `:bucket` - required
    * `:endpoint` - base URL, for example `"http://127.0.0.1:18333"`. Without
      it the store uses AWS: `"https://s3.<region>.amazonaws.com"`, from
      `:region`. Give it for SeaweedFS, MinIO and R2.
    * `:access_key_id`, `:secret_access_key` - the credentials, binaries or
      functions of no arguments that return one. Required without
      `:credentials`.
    * `:session_token` - the temporary-credentials token (STS, IMDS, web
      identity), a binary, a function of no arguments or `nil`. It is sent as
      `x-amz-security-token` and signed.
    * `:credentials` - a function of no arguments that returns
      `{access_key_id, secret_access_key, token | nil}` or the same with a
      `DateTime` of expiry as a fourth element, or `{:error, reason}` (the
      request then answers `{:error, {:credentials, reason}}`). It replaces
      the three options above. The result is cached: the function is called
      again when the expiry is less than `:credentials_refresh_margin_ms`
      away (default `300_000`), when it gave no expiry and
      `:credentials_ttl_ms` (default `300_000`) have passed, or when the store
      answers `ExpiredToken` or `TokenRefreshRequired` with status 400 or 403
      (the request is then sent once more with the new credentials). Concurrent
      requests may call it
      more than once. The cache lives in `:persistent_term`, keyed by the
      function: pass a stable one such as `&MyMod.creds/0`, because a new
      closure per config leaves an extra entry.
    * The library keeps the credentials in functions (see `conceal/1`), which
      print as `#Function<...>`, so a crash report, a process dump or an error
      never shows them. A placement that builds its own store configs should
      do the same.
    * `:region` - signing region, default `"us-east-1"` (R2 uses `"auto"`)
    * `:path_style` - `true` (default) puts the bucket in the path, as
      SeaweedFS needs and AWS accepts; `false` uses `bucket.host`, the
      virtual-hosted style (`bucket.s3.<region>.amazonaws.com` on AWS; a
      bucket name with dots does not match the AWS certificate)
    * `:receive_timeout` - milliseconds, default `8_000`, below the default `:op_timeout_ms` (10 000) so that the client gives up before the library does; raise it only together with `:op_timeout_ms`
    * `:error_limit` - bytes kept of the code and message of an error answer,
      default `512` (see below)
    * `:pool_size` - connections to the endpoint that the store may hold
      open at once, default `256`. Connections are opened when a request needs
      one and closed when idle. A request waits for a free connection
      (`:pool_timeout`), so a pool smaller than the requests in
      flight queues them: 12 cells waking together read ahead 16 files each,
      192 requests, and the default pool of Finch (50) made them 30% slower.
      Size it for `awake: [max_wakes:]` times `restore: [fetch_concurrency:]`
      if you wake that many at once.
    * `:pool_timeout` - milliseconds a request may wait for a free connection
      of the pool, default `2_000`, below `:receive_timeout`. A request that
      waits longer fails at once with a short error (a pool checkout timeout)
      instead of queueing until the client gives up on a read, and the library
      retries it as any failed request. That wait never left the node, so the
      circuit breaker does not count it (design §3). Raise it together with
      `:pool_size` if you expect bursts that queue longer.
    * `:req_options` - extra options merged into every `Req` request, for
      example `finch: [pool_timeout: 5_000]`, which wins over `:pool_timeout`. With `finch: [name: pool]` the store uses a
      pool of your own and `:pool_size` does not apply.

  `from_url/2` builds the config from `"s3://bucket/prefix"`.

  A response with a redirect status is an error, `{:error, {:http, status,
  summary}}`: following it would send the body and a fresh signature to another
  host. Point `:endpoint` at the region of the bucket.

  An error answer never returns its body, because stores echo request details
  in it (the session token, the canonical request). `summary` is
  `"Code: Message"` read from the S3 error XML, or `""` when the body is not
  one, cut to `:error_limit` bytes (default `512`).

  A request that fails answers `{:error, reason}`, also when the HTTP client
  raises or exits (`{:request_crashed, kind, reason}`), for example when its
  pool of connections is exhausted.

  Returned etags have whitespace, any weak `W/` prefix, and quotes stripped.
  Metadata keys come back lowercased, because HTTP header names are
  case-insensitive.
  """
  @behaviour Alambique.Store

  @default_timeout 8_000
  @default_pool_size 256
  @default_pool_timeout 2_000
  @default_error_limit 512
  @credentials [:access_key_id, :secret_access_key, :session_token]
  @credentials_margin_ms 300_000
  @credentials_ttl_ms 300_000

  defguardp is_credential(access_key_id, secret_access_key, token)
            when is_binary(access_key_id) and is_binary(secret_access_key) and
                   (is_binary(token) or is_nil(token))

  @impl true
  def conceal(config) when is_map(config) do
    Enum.reduce(@credentials, config, fn key, acc ->
      case acc do
        %{^key => value} when is_binary(value) -> %{acc | key => fn -> value end}
        _ -> acc
      end
    end)
  end

  def conceal(config), do: config

  @doc """
  Builds a config and a prefix from `"s3://bucket/prefix"`.

  `opts` (a keyword list or a map) are the other config keys. The bucket of the
  URL wins over a `:bucket` in `opts`. The prefix is the path without its
  slashes, or `nil` when there is none, so `prefix || "alambique"` gives the
  default.

      {:ok, config, prefix} = Alambique.Store.S3.from_url("s3://my-bucket/app", region: "eu-west-1")
  """
  @spec from_url(String.t(), keyword | map) ::
          {:ok, map, String.t() | nil} | {:error, {:invalid_s3_url, String.t()}}
  def from_url(url, opts \\ []) when is_binary(url) do
    case URI.parse(url) do
      %URI{scheme: "s3", host: host, query: nil, fragment: nil, path: path}
      when is_binary(host) and host != "" ->
        prefix = path |> to_string() |> URI.decode() |> String.trim("/")
        {:ok, Map.put(Map.new(opts), :bucket, host), if(prefix == "", do: nil, else: prefix)}

      _ ->
        {:error, {:invalid_s3_url, url}}
    end
  end

  @impl true
  def put(config, key, body, condition, meta) do
    headers = condition_headers(condition) ++ meta_headers(meta)

    case request(config, :put, key, headers: headers, body: IO.iodata_to_binary(body)) do
      {:ok, %{status: status} = resp} when status in 200..299 -> {:ok, etag(resp)}
      other -> put_error(condition, other)
    end
  end

  # AWS S3 answers 409 ConditionalRequestConflict when concurrent conditional
  # puts race on the same key, and 404 NoSuchKey when an If-Match put targets
  # an object that does not exist.
  defp put_error(condition, {:ok, %{status: 409, body: body}}) when condition != :none do
    if String.starts_with?(body, "ConditionalRequestConflict"),
      do: {:error, :precondition_failed},
      else: {:error, {:http, 409, body}}
  end

  defp put_error({:if_match, _}, {:ok, %{status: 404, body: body}}) do
    if String.starts_with?(body, "NoSuchKey"),
      do: {:error, :precondition_failed},
      else: {:error, :not_found}
  end

  defp put_error(_condition, other), do: error(other)

  @impl true
  def get(config, key) do
    case request(config, :get, key) do
      {:ok, %{status: 200, body: body} = resp} -> {:ok, body, etag(resp), meta(resp)}
      other -> error(other)
    end
  end

  # Streams the body and halts at the declared size (or the bytes received)
  # past `max_bytes`, so an object that is too large is never held.
  @impl true
  def get(config, key, max_bytes) do
    case request(config, :get, key, into: capped_into(max_bytes)) do
      {:ok, %{private: %{too_large: size}}} ->
        {:error, {:too_large, size, max_bytes}}

      {:ok, %{status: 200, body: body} = resp} when byte_size(body) <= max_bytes ->
        {:ok, body, etag(resp), meta(resp)}

      # A client that did not stream (a test adapter) returned the whole body.
      {:ok, %{status: 200, body: body}} ->
        {:error, {:too_large, byte_size(body), max_bytes}}

      other ->
        error(other)
    end
  end

  defp capped_into(max_bytes) do
    fn {:data, data}, {req, resp} ->
      size = byte_size(resp.body) + byte_size(data)
      declared = declared_size(resp)

      cond do
        resp.status == 200 and max(size, declared) > max_bytes ->
          {:halt, {req, Req.Response.put_private(resp, :too_large, max(size, declared))}}

        # An error body is read up to the cap too.
        size > max_bytes ->
          {:halt, {req, resp}}

        true ->
          {:cont, {req, %{resp | body: resp.body <> data}}}
      end
    end
  end

  defp declared_size(resp) do
    with [value | _] <- Req.Response.get_header(resp, "content-length"),
         {size, ""} <- Integer.parse(value) do
      size
    else
      _ -> 0
    end
  end

  @impl true
  def get_range(config, key, offset, length), do: ranged(config, key, offset, length, [])

  # `If-Match` makes the server refuse (412) a read of an object that is not
  # the one with this ETag.
  @impl true
  def get_range(config, key, offset, length, etag),
    do: ranged(config, key, offset, length, [{"if-match", ~s("#{etag}")}])

  defp ranged(config, key, offset, length, conditions) do
    range = "bytes=#{offset}-#{offset + length - 1}"

    case request(config, :get, key, headers: [{"range", range} | conditions]) do
      {:ok, %{status: 206, body: body} = resp} ->
        with {:ok, total} <- content_range(resp, offset, byte_size(body)) do
          {:ok, body, total, range_meta(resp)}
        end

      # The whole object was returned: the server ignored the range.
      {:ok, %{status: 200, body: body} = resp} ->
        {:ok, binary_part_at(body, offset, length), byte_size(body), range_meta(resp)}

      # The offset is at or past the end.
      {:ok, %{status: 416} = resp} ->
        {:ok, "", total_size(resp), range_meta(resp)}

      other ->
        error(other)
    end
  end

  @impl true
  def head(config, key) do
    case request(config, :head, key) do
      {:ok, %{status: 200} = resp} -> {:ok, etag(resp), meta(resp)}
      other -> error(other)
    end
  end

  @impl true
  def list(config, prefix, start_after, limit) do
    params =
      [{"list-type", "2"}, {"prefix", prefix}, {"max-keys", Integer.to_string(limit)}] ++
        if(start_after, do: [{"start-after", start_after}], else: [])

    case request(config, :get, nil, params: params) do
      {:ok, %{status: 200, body: xml}} ->
        keys = ~r{<Key>(.*?)</Key>}s |> Regex.scan(xml) |> Enum.map(fn [_, k] -> unescape(k) end)
        truncated? = xml =~ "<IsTruncated>true</IsTruncated>"
        {:ok, keys, if(truncated?, do: List.last(keys))}

      other ->
        error(other)
    end
  end

  @impl true
  def delete(config, key) do
    case request(config, :delete, key) do
      {:ok, %{status: status}} when status in [200, 204, 404] -> :ok
      other -> error(other)
    end
  end

  defp request(config, method, key, opts \\ []) do
    with {:ok, creds} <- credentials(config) do
      config |> send_request(creds, method, key, opts) |> summarize_error(config)
    end
  end

  defp send_request(config, creds, method, key, opts) do
    case signed_request(config, creds, method, key, opts) do
      {:ok, %{status: status, body: body}} = resp when status in [400, 403] ->
        if expired_token?(body) and is_function(config[:credentials], 0),
          do: renewed_request(config, creds, method, key, opts),
          else: resp

      other ->
        other
    end
  end

  defp renewed_request(config, creds, method, key, opts) do
    with {:ok, renewed} <- renew(config, creds),
         do: signed_request(config, renewed, method, key, opts)
  end

  # Error bodies echo request details (token, canonical request): keep the
  # S3 code and message only.
  defp summarize_error({:ok, %{status: status} = resp}, config) when status >= 300 do
    {:ok, %{resp | body: error_summary(resp.body, config)}}
  end

  defp summarize_error(other, _config), do: other

  defp error_summary(body, config) when is_binary(body) do
    limit = Map.get(config, :error_limit, @default_error_limit)

    [tag(body, "Code"), tag(body, "Message")]
    |> Enum.reject(&is_nil/1)
    |> Enum.join(": ")
    |> truncate(limit)
  end

  defp error_summary(_body, _config), do: ""

  defp tag(body, name) do
    case Regex.run(~r{<#{name}>(.*?)</#{name}>}s, body) do
      [_, value] -> unescape(value)
      _ -> nil
    end
  end

  # At most `limit` bytes, never cutting a character.
  defp truncate(text, limit) when byte_size(text) <= limit, do: text

  defp truncate(text, limit) do
    cut = binary_part(text, 0, limit)
    if String.valid?(cut), do: cut, else: truncate(cut, byte_size(cut) - 1)
  end

  defp signed_request(config, {access_key_id, secret_access_key, token}, method, key, opts) do
    sigv4 = [
      access_key_id: access_key_id,
      secret_access_key: secret_access_key,
      service: "s3",
      region: region(config)
    ]

    base = [
      method: method,
      url: url(config, key),
      aws_sigv4: if(token, do: [{:token, token} | sigv4], else: sigv4),
      retry: false,
      redirect: false,
      decode_body: false,
      receive_timeout: Map.get(config, :receive_timeout, @default_timeout)
    ]

    extra = Map.get(config, :req_options, [])

    base
    |> Keyword.merge(opts)
    |> Keyword.merge(extra)
    |> Keyword.put(:finch, finch_options(config, extra[:finch]))
    |> send_request()
  end

  # The pool of `:pool_size` and the wait of `:pool_timeout`, with the `:finch`
  # options of `:req_options` over them; a pool given by name is not sized here.
  defp finch_options(config, extra) when is_list(extra) do
    options = Keyword.merge(pool_options(config), extra)
    if options[:name], do: Keyword.delete(options, :size), else: options
  end

  defp finch_options(config, name) when is_atom(name) and name != nil,
    do: [name: name, pool_timeout: pool_timeout(config)]

  defp finch_options(config, _extra), do: pool_options(config)

  defp pool_options(config),
    do: [
      size: Map.get(config, :pool_size, @default_pool_size),
      pool_timeout: pool_timeout(config)
    ]

  defp pool_timeout(config), do: Map.get(config, :pool_timeout, @default_pool_timeout)

  # The client also raises or exits, for example when its connection pool is
  # exhausted; every operation reports those as errors.
  defp send_request(options) do
    Req.request(options)
  catch
    kind, reason -> {:error, {:request_crashed, kind, reason}}
  end

  @impl true
  def location(config) do
    uri = URI.parse(endpoint(config))
    path = String.trim_trailing(uri.path || "", "/")
    {uri.scheme, String.downcase(uri.host), uri.port, path, fetch!(config, :bucket)}
  end

  defp url(config, key) do
    uri = URI.parse(endpoint(config))
    bucket = fetch!(config, :bucket)
    path = if key, do: "/" <> encode_path(key), else: "/"

    if Map.get(config, :path_style, true) do
      URI.to_string(%{uri | path: "/" <> bucket <> path})
    else
      URI.to_string(%{uri | host: bucket <> "." <> uri.host, path: path})
    end
  end

  # Errors name the key, never the config: it holds the credentials.
  defp fetch!(config, key) when is_map(config) do
    case config do
      %{^key => value} -> value
      _ -> raise ArgumentError, "the S3 store config has no #{inspect(key)}"
    end
  end

  defp fetch!(_config, _key), do: raise(ArgumentError, "the S3 store config must be a map")

  defp region(config), do: Map.get(config, :region, "us-east-1")

  defp endpoint(config),
    do: Map.get(config, :endpoint) || "https://s3.#{region(config)}.amazonaws.com"

  defp resolve(fun) when is_function(fun, 0), do: fun.()
  defp resolve(value), do: value

  # The key pair and token of a request: from the `:credentials` function,
  # cached, or from the static options.
  defp credentials(%{credentials: fun} = config) when is_function(fun, 0) do
    now = System.monotonic_time(:millisecond)

    case :persistent_term.get({__MODULE__, fun}, nil) do
      {creds, refresh_at} when now < refresh_at -> {:ok, creds}
      _ -> fetch_credentials(config, fun, now)
    end
  end

  defp credentials(config) do
    {:ok,
     {resolve(fetch!(config, :access_key_id)), resolve(fetch!(config, :secret_access_key)),
      resolve(Map.get(config, :session_token))}}
  end

  # Called after an expired-token answer to `used`. Another request may have
  # renewed them already: then those are used and the function is not called.
  defp renew(%{credentials: fun} = config, used) do
    case :persistent_term.get({__MODULE__, fun}, nil) do
      {^used, _} -> fetch_credentials(config, fun, System.monotonic_time(:millisecond))
      _ -> credentials(config)
    end
  end

  defp fetch_credentials(config, fun, now) do
    case call_credentials(fun) do
      {:ok, creds, nil} ->
        cache(fun, creds, now + Map.get(config, :credentials_ttl_ms, @credentials_ttl_ms))

      {:ok, creds, %DateTime{} = expires_at} ->
        margin = Map.get(config, :credentials_refresh_margin_ms, @credentials_margin_ms)
        left = DateTime.diff(expires_at, DateTime.utc_now(), :millisecond)
        cache(fun, creds, now + left - margin)

      {:error, reason} ->
        {:error, {:credentials, reason}}
    end
  end

  defp cache(fun, creds, refresh_at) do
    :persistent_term.put({__MODULE__, fun}, {creds, refresh_at})
    {:ok, creds}
  end

  # The error never carries the returned value: it holds the secrets.
  defp call_credentials(fun) do
    case fun.() do
      {access_key_id, secret_access_key, token}
      when is_credential(access_key_id, secret_access_key, token) ->
        {:ok, {access_key_id, secret_access_key, token}, nil}

      {access_key_id, secret_access_key, token, %DateTime{} = expires_at}
      when is_credential(access_key_id, secret_access_key, token) ->
        {:ok, {access_key_id, secret_access_key, token}, expires_at}

      {:error, reason} ->
        {:error, reason}

      _ ->
        {:error, :invalid_credentials}
    end
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  defp expired_token?(body),
    do:
      is_binary(body) and
        body =~ ~r{<Code>(?:ExpiredToken(?:Exception)?|TokenRefreshRequired)</Code>}

  defp encode_path(key) do
    key
    |> String.split("/")
    |> Enum.map_join("/", &URI.encode(&1, fn c -> URI.char_unreserved?(c) end))
  end

  defp condition_headers(:none), do: []
  defp condition_headers(:if_none_match), do: [{"if-none-match", "*"}]
  defp condition_headers({:if_match, etag}), do: [{"if-match", ~s("#{etag}")}]

  defp meta_headers(meta), do: for({k, v} <- meta, do: {"x-amz-meta-" <> k, v})

  defp etag(resp) do
    resp
    |> Req.Response.get_header("etag")
    |> List.first("")
    |> String.trim()
    |> strip_weak_etag()
    |> String.trim("\"")
  end

  defp strip_weak_etag("W/" <> rest), do: rest
  defp strip_weak_etag("w/" <> rest), do: rest
  defp strip_weak_etag(value), do: value

  # `Content-Range: bytes 0-99/12345` or, for an unsatisfiable range, `bytes */12345`.
  defp total_size(resp) do
    with [value | _] <- Req.Response.get_header(resp, "content-range"),
         [_, total] <- Regex.run(~r{/(\d+)\z}, value) do
      String.to_integer(total)
    else
      _ -> 0
    end
  end

  # The part the server says it sent, `Content-Range: bytes 10-19/12345`, must
  # be the one asked for: it starts at `offset` and is as long as the body.
  defp content_range(resp, offset, size) do
    with [value | _] <- Req.Response.get_header(resp, "content-range"),
         [_, first, last, total] <- Regex.run(~r{\Abytes (\d+)-(\d+)/(\d+)\z}, value),
         true <- String.to_integer(first) == offset,
         true <- String.to_integer(last) - offset + 1 == size do
      {:ok, String.to_integer(total)}
    else
      _ -> {:error, {:bad_range, offset}}
    end
  end

  # The metadata of a ranged read carry the ETag of the object that served it.
  defp range_meta(resp) do
    case etag(resp) do
      "" -> meta(resp)
      etag -> Map.put(meta(resp), "etag", etag)
    end
  end

  defp binary_part_at(body, offset, _length) when offset >= byte_size(body), do: ""

  defp binary_part_at(body, offset, length),
    do: binary_part(body, offset, min(length, byte_size(body) - offset))

  defp meta(resp) do
    for {"x-amz-meta-" <> k, [v | _]} <- resp.headers, into: %{}, do: {k, v}
  end

  defp error({:ok, %{status: 404}}), do: {:error, :not_found}
  defp error({:ok, %{status: 412}}), do: {:error, :precondition_failed}
  defp error({:ok, %{status: status, body: body}}), do: {:error, {:http, status, body}}
  defp error({:error, %{reason: reason}}), do: {:error, reason}
  defp error({:error, reason}), do: {:error, reason}

  defp unescape(s) do
    s
    |> String.replace("&lt;", "<")
    |> String.replace("&gt;", ">")
    |> String.replace("&quot;", "\"")
    |> String.replace("&apos;", "'")
    |> String.replace("&amp;", "&")
  end
end
