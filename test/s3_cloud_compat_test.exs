defmodule Alambique.Store.S3CloudQuirksTest do
  @moduledoc """
  Verifies `Alambique.Store.S3` against AWS S3 and Cloudflare R2 protocol
  semantics (conditional 409/404 status codes, weak/padded ETags, `region: "auto"`,
  virtual-hosted URLs, `TokenRefreshRequired`, ranged reads with `If-Match`,
  `Store.Conformance`, and encrypted cell + versioned-bucket trash lifecycles).
  """
  use ExUnit.Case, async: true

  import Alambique.CellHelpers, only: [start_instance: 2]
  import Alambique.ReplicationHelpers, only: [new_world: 0]

  alias Alambique.{Compaction, Config, Placement, Retention, Trash}
  alias Alambique.Store.{Breaker, Conformance, S3}
  alias AlambiqueTestkit.ManualClock

  defmodule StaticKeyProvider do
    @moduledoc false
    @behaviour Alambique.KeyProvider

    @impl true
    def fetch_key({key_id, key}, _cell_id), do: {:ok, {key_id, key}}

    @impl true
    def fetch_key({key_id, key}, _cell_id, key_id), do: {:ok, key}
    def fetch_key(_cfg, _cell_id, _other), do: {:error, :unknown_key_id}
  end

  @day 86_400_000
  @schema [{1, "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)"}]

  defmodule StubAdapter do
    @moduledoc false
    def run(request) do
      %{test: test, respond: respond} = Process.get(:cloud_s3_stub)
      send(test, {:request, request})
      {request, respond.(request)}
    end
  end

  defmodule VersionedCloudAdapter do
    @moduledoc false
    # In-process HTTP adapter simulating AWS S3 / Cloudflare R2 with bucket
    # versioning, delete markers, conditional write semantics (409/412/404),
    # ranged GET with If-Match, and ListObjectsV2 pagination.
    def start_backend(bucket, opts \\ []) do
      mode = Keyword.get(opts, :mode, :aws_s3)
      path_style? = Keyword.get(opts, :path_style, true)

      spec = %{
        id: {__MODULE__, bucket},
        start: {Agent, :start_link, [fn -> %{mode: mode, live: %{}, versions: %{}} end]}
      }

      {:ok, agent} = ExUnit.Callbacks.start_supervised(spec)
      :persistent_term.put({__MODULE__, bucket}, {agent, path_style?})
      {:ok, agent}
    end

    def cleanup(bucket), do: :persistent_term.erase({__MODULE__, bucket})

    def versions(agent), do: Agent.get(agent, & &1.versions)

    def run(request) do
      {bucket, agent, path_style?} = resolve_backend(request)
      {request, dispatch(agent, bucket, path_style?, request)}
    end

    defp resolve_backend(%{url: %{host: host, path: path}}) do
      first_seg = path |> to_string() |> String.trim_leading("/") |> String.split("/") |> hd()
      host_bucket = host |> to_string() |> String.split(".") |> hd()

      case :persistent_term.get({__MODULE__, first_seg}, nil) do
        {agent, path_style?} ->
          {first_seg, agent, path_style?}

        nil ->
          {agent, path_style?} = :persistent_term.get({__MODULE__, host_bucket})
          {host_bucket, agent, path_style?}
      end
    end

    defp dispatch(agent, bucket, path_style?, %{method: :put} = req) do
      key = extract_key(req, bucket, path_style?)
      if_none_match = first_header(req, "if-none-match")
      if_match = first_header(req, "if-match")
      meta = extract_meta(req)
      body = IO.iodata_to_binary(req.body || "")

      Agent.get_and_update(agent, fn state ->
        do_put(state, key, body, meta, if_none_match, if_match)
      end)
    end

    defp dispatch(agent, bucket, path_style?, %{method: :get} = req) do
      query = URI.decode_query(req.url.query || "")

      if query["list-type"] == "2" do
        do_list(agent, query)
      else
        do_get(agent, bucket, path_style?, req)
      end
    end

    defp dispatch(agent, bucket, path_style?, %{method: :head} = req) do
      key = extract_key(req, bucket, path_style?)

      case Agent.get(agent, &Map.get(&1.live, key)) do
        nil -> Req.Response.new(status: 404, body: "")
        obj -> Req.Response.new(status: 200, headers: object_headers(obj), body: "")
      end
    end

    defp dispatch(agent, bucket, path_style?, %{method: :delete} = req) do
      key = extract_key(req, bucket, path_style?)

      Agent.update(agent, fn state ->
        marker = {:delete_marker, System.unique_integer([:positive])}
        versions = Map.update(state.versions, key, [marker], &[marker | &1])
        %{state | live: Map.delete(state.live, key), versions: versions}
      end)

      Req.Response.new(status: 204, body: "")
    end

    defp do_put(state, key, body, meta, "*", _if_match) do
      case Map.get(state.live, key) do
        nil ->
          store_object(state, key, body, meta)

        _existing ->
          resp =
            if state.mode == :aws_s3_conflict_409 do
              xml_error(409, "ConditionalRequestConflict", "A conflicting operation occurred.")
            else
              xml_error(412, "PreconditionFailed", "At least one precondition did not hold.")
            end

          {resp, state}
      end
    end

    defp do_put(state, key, body, meta, nil, expected) when is_binary(expected) do
      wanted = String.trim(expected, "\"")

      case Map.get(state.live, key) do
        nil ->
          resp =
            if state.mode in [:aws_s3, :aws_s3_conflict_409] do
              xml_error(404, "NoSuchKey", "The specified key does not exist.")
            else
              xml_error(412, "PreconditionFailed", "Object does not exist.")
            end

          {resp, state}

        %{etag: ^wanted} ->
          store_object(state, key, body, meta)

        _other ->
          resp =
            if state.mode == :aws_s3_conflict_409 do
              xml_error(
                409,
                "ConditionalRequestConflict",
                "ETag changed during concurrent write."
              )
            else
              xml_error(412, "PreconditionFailed", "ETag mismatch.")
            end

          {resp, state}
      end
    end

    defp do_put(state, key, body, meta, _inm, _im) do
      store_object(state, key, body, meta)
    end

    defp store_object(state, key, body, meta) do
      etag = :crypto.hash(:sha256, body) |> Base.encode16(case: :lower) |> binary_part(0, 32)
      obj = %{body: body, etag: etag, meta: meta}
      versions = Map.update(state.versions, key, [{:version, etag}], &[{:version, etag} | &1])
      next = %{state | live: Map.put(state.live, key, obj), versions: versions}
      raw_etag = if state.mode == :r2_weak_etag, do: ~s(W/"#{etag}"), else: ~s("#{etag}")
      {Req.Response.new(status: 200, headers: [{"etag", raw_etag}], body: ""), next}
    end

    defp do_list(agent, query) do
      prefix = Map.get(query, "prefix", "")
      start_after = Map.get(query, "start-after")
      max_keys = query |> Map.get("max-keys", "1000") |> String.to_integer()

      matching =
        Agent.get(agent, fn state ->
          state.live
          |> Map.keys()
          |> Enum.filter(&String.starts_with?(&1, prefix))
          |> Enum.filter(&(is_nil(start_after) or &1 > start_after))
          |> Enum.sort()
        end)

      page = Enum.take(matching, max_keys)
      truncated? = length(matching) > max_keys

      contents =
        Enum.map_join(page, "", fn k -> "<Contents><Key>#{escape_xml(k)}</Key></Contents>" end)

      xml =
        "<ListBucketResult><IsTruncated>#{truncated?}</IsTruncated>#{contents}</ListBucketResult>"

      Req.Response.new(status: 200, body: xml)
    end

    defp do_get(agent, bucket, path_style?, req) do
      key = extract_key(req, bucket, path_style?)
      if_match = first_header(req, "if-match")
      range = first_header(req, "range")

      case Agent.get(agent, &Map.get(&1.live, key)) do
        nil ->
          xml_error(404, "NoSuchKey", "The specified key does not exist.")

        obj ->
          serve_get(obj, if_match, range)
      end
    end

    defp serve_get(obj, if_match, range) do
      if is_binary(if_match) and String.trim(if_match, "\"") != obj.etag do
        xml_error(412, "PreconditionFailed", "ETag mismatch.")
      else
        serve_range_or_full(obj, range)
      end
    end

    defp serve_range_or_full(obj, nil) do
      Req.Response.new(status: 200, headers: object_headers(obj), body: obj.body)
    end

    defp serve_range_or_full(obj, "bytes=" <> spec) do
      [s, e] = String.split(spec, "-", parts: 2)
      first = String.to_integer(s)
      last = String.to_integer(e)
      total = byte_size(obj.body)

      if first >= total do
        headers = [{"content-range", "bytes */#{total}"} | object_headers(obj)]
        Req.Response.new(status: 416, headers: headers, body: "")
      else
        actual_last = min(last, total - 1)
        slice = binary_part(obj.body, first, actual_last - first + 1)

        headers = [
          {"content-range", "bytes #{first}-#{actual_last}/#{total}"} | object_headers(obj)
        ]

        Req.Response.new(status: 206, headers: headers, body: slice)
      end
    end

    defp object_headers(obj) do
      meta = for {k, v} <- obj.meta, do: {"x-amz-meta-" <> k, v}
      [{"etag", ~s("#{obj.etag}")} | meta]
    end

    defp extract_key(%{url: %{path: path}}, bucket, path_style?) do
      decoded = URI.decode(path || "/")

      if path_style? do
        String.replace_prefix(decoded, "/#{bucket}/", "")
      else
        String.trim_leading(decoded, "/")
      end
    end

    defp extract_meta(req) do
      for {"x-amz-meta-" <> k, [v | _]} <- req.headers, into: %{}, do: {k, v}
    end

    defp first_header(req, name) do
      case Map.get(req.headers, name) do
        [v | _] -> v
        _ -> nil
      end
    end

    defp xml_error(status, code, msg) do
      Req.Response.new(
        status: status,
        body: "<Error><Code>#{code}</Code><Message>#{msg}</Message></Error>"
      )
    end

    defp escape_xml(s) do
      s
      |> String.replace("&", "&amp;")
      |> String.replace("<", "&lt;")
      |> String.replace(">", "&gt;")
      |> String.replace("\"", "&quot;")
      |> String.replace("'", "&apos;")
    end
  end

  defp stub_config(respond, extra \\ %{}) do
    Process.put(:cloud_s3_stub, %{test: self(), respond: respond})

    Map.merge(
      %{
        bucket: "prod-cells",
        region: "eu-west-1",
        access_key_id: "AKIAEXAMPLE",
        secret_access_key: "SECRETEXAMPLE",
        req_options: [adapter: StubAdapter]
      },
      extra
    )
  end

  defp reply(status, headers), do: reply(status, headers, "")

  defp reply(status, headers, body),
    do: fn _ -> Req.Response.new(status: status, headers: headers, body: body) end

  defp sent do
    assert_received {:request, req}
    req
  end

  defp header(req, name), do: req.headers |> Map.fetch!(name) |> hd()

  defp cloud_store_config(bucket, extra) do
    path_style = Map.get(extra, :path_style, true)

    Map.merge(
      %{
        endpoint: "https://account123.r2.cloudflarestorage.com",
        bucket: bucket,
        region: "auto",
        path_style: path_style,
        access_key_id: "R2KEY",
        secret_access_key: "R2SECRET",
        req_options: [adapter: VersionedCloudAdapter]
      },
      extra
    )
  end

  describe "AWS S3 conditional write and endpoint quirks" do
    test "maps 409 ConditionalRequestConflict on conditional puts to :precondition_failed" do
      xml =
        "<Error><Code>ConditionalRequestConflict</Code>" <>
          "<Message>A conflicting operation occurred.</Message></Error>"

      c = stub_config(reply(409, [], xml))

      assert {:error, :precondition_failed} = S3.put(c, "k", "v", :if_none_match, %{})
      assert {:error, :precondition_failed} = S3.put(c, "k", "v", {:if_match, "e1"}, %{})

      # Unconditional 409 or unrelated 409 code stays an HTTP error.
      assert {:error,
              {:http, 409, "ConditionalRequestConflict: A conflicting operation occurred."}} =
               S3.put(c, "k", "v", :none, %{})

      other = "<Error><Code>BucketAlreadyOwnedByYou</Code><Message>exists</Message></Error>"
      c2 = stub_config(reply(409, [], other))

      assert {:error, {:http, 409, "BucketAlreadyOwnedByYou: exists"}} =
               S3.put(c2, "k", "v", :if_none_match, %{})
    end

    test "maps 404 NoSuchKey on If-Match puts to :precondition_failed while keeping NoSuchBucket as :not_found" do
      no_key =
        "<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>"

      no_bucket = "<Error><Code>NoSuchBucket</Code><Message>Missing bucket.</Message></Error>"

      assert {:error, :precondition_failed} =
               S3.put(stub_config(reply(404, [], no_key)), "k", "v", {:if_match, "e1"}, %{})

      assert {:error, :not_found} =
               S3.put(stub_config(reply(404, [], no_bucket)), "k", "v", {:if_match, "e1"}, %{})

      assert {:error, :not_found} =
               S3.put(stub_config(reply(404, [], no_key)), "k", "v", :none, %{})
    end

    test "uses derived AWS regional virtual-hosted URL when path_style: false" do
      c =
        stub_config(reply(200, [{"etag", ~s("abc")}]), %{path_style: false, region: "us-west-2"})

      assert {:ok, "abc"} = S3.put(c, "cells/c1/lease", "x", :if_none_match, %{})
      req = sent()

      assert req.url.scheme == "https"
      assert req.url.host == "prod-cells.s3.us-west-2.amazonaws.com"
      assert req.url.path == "/cells/c1/lease"
      assert header(req, "authorization") =~ "/us-west-2/s3/aws4_request,"
    end

    test "renews credentials on TokenRefreshRequired (400 and 403)" do
      calls = :atomics.new(1, [])

      creds = fn ->
        n = :atomics.add_get(calls, 1, 1)
        {"AK#{n}", "SK#{n}", "TOK#{n}"}
      end

      xml = "<Error><Code>TokenRefreshRequired</Code><Message>Refresh token.</Message></Error>"

      respond = fn req ->
        if header(req, "x-amz-security-token") == "TOK1" do
          Req.Response.new(status: 400, body: xml)
        else
          Req.Response.new(status: 200, headers: [{"etag", ~s("ok")}], body: "body")
        end
      end

      c = stub_config(respond, %{credentials: creds})
      assert {:ok, "body", "ok", %{}} = S3.get(c, "k")
      assert :atomics.get(calls, 1) == 2
    end

    test "conditional 409 conflicts do not trip the store circuit breaker" do
      breaker =
        Breaker.new(
          %{
            failures: 2,
            cooldown_ms: 5_000,
            probe_timeout_ms: 5_000,
            log_interval_ms: 60_000,
            detail_limit: 256
          },
          %{instance: :cloud_breaker_test, location: "s3", class: :default}
        )

      xml =
        "<Error><Code>ConditionalRequestConflict</Code><Message>Race lost.</Message></Error>"

      c = stub_config(reply(409, [], xml))
      guarded = %{store: {S3, c}, breaker: breaker}

      for _ <- 1..5 do
        assert {:error, :precondition_failed} =
                 Breaker.put(guarded, "cells/c1/lease", "x", :if_none_match, %{})
      end

      assert %{state: :closed, failures: 0} = Breaker.status(breaker)
    end
  end

  describe "Cloudflare R2 quirks and ETag normalization" do
    test "signs with region auto and normalizes weak and whitespace-padded ETags" do
      c =
        stub_config(
          reply(200, [{"etag", ~s(  W/"r2etag-99"  )}], "payload"),
          %{
            endpoint: "https://acct.r2.cloudflarestorage.com",
            region: "auto",
            path_style: true
          }
        )

      assert {:ok, "payload", "r2etag-99", %{}} = S3.get(c, "cells/a/0000/seg.ltx")
      req = sent()
      assert req.url.host == "acct.r2.cloudflarestorage.com"
      assert req.url.path == "/prod-cells/cells/a/0000/seg.ltx"
      assert header(req, "authorization") =~ "/auto/s3/aws4_request,"

      c_lower = stub_config(reply(200, [{"etag", ~s(w/"lower123")}]))
      assert {:ok, "lower123", %{}} = S3.head(c_lower, "k")
    end

    test "get_range sends If-Match and parses Content-Range and ETag metadata" do
      c =
        stub_config(
          reply(
            206,
            [{"content-range", "bytes 4-7/16"}, {"etag", ~s(W/"e42")}, {"x-amz-meta-k", "v"}],
            "4567"
          ),
          %{endpoint: "https://acct.r2.cloudflarestorage.com", region: "auto"}
        )

      assert {:ok, "4567", 16, %{"etag" => "e42", "k" => "v"}} =
               S3.get_range(c, "seg", 4, 4, "e42")

      req = sent()
      assert header(req, "range") == "bytes=4-7"
      assert header(req, "if-match") == ~s("e42")
    end
  end

  describe "Store.Conformance and encrypted versioned-bucket lifecycle" do
    test "Store.Conformance passes on simulated AWS S3 (409/404) and Cloudflare R2 (weak ETag)" do
      for mode <- [:aws_s3, :aws_s3_conflict_409, :r2_weak_etag] do
        bucket = "conformance-#{mode}-#{System.unique_integer([:positive])}"
        path_style = mode != :aws_s3

        {:ok, _agent} =
          VersionedCloudAdapter.start_backend(bucket, mode: mode, path_style: path_style)

        on_exit(fn -> VersionedCloudAdapter.cleanup(bucket) end)
        cfg = cloud_store_config(bucket, %{path_style: path_style})
        assert :ok = Conformance.check({S3, cfg}, "conformance-#{mode}", 5_000)
      end
    end

    test "encrypted cell compaction, retention, trash reaping, and scrub succeed on a versioned cloud bucket" do
      bucket = "enc-cloud-#{System.unique_integer([:positive])}"

      {:ok, agent} =
        VersionedCloudAdapter.start_backend(bucket, mode: :aws_s3_conflict_409, path_style: false)

      on_exit(fn -> VersionedCloudAdapter.cleanup(bucket) end)
      cfg = cloud_store_config(bucket, %{path_style: false, region: "us-east-1"})

      dir =
        Path.join(
          System.tmp_dir!(),
          "alambique-cloud-compat-#{System.unique_integer([:positive])}"
        )

      File.mkdir_p!(dir)
      on_exit(fn -> File.rm_rf!(dir) end)

      world = new_world()
      key = :crypto.strong_rand_bytes(32)

      inst =
        start_instance(
          %{store: {S3, cfg}, dir: dir},
          migrations: @schema,
          prefix: "cloud-enc",
          clock: {ManualClock, ManualClock.config(world, 0)},
          deletion_grace_ms: @day,
          retention: false,
          trash: [reaper: false],
          compaction: [
            interval_ms: 600_000,
            snapshot_interval_txids: 4,
            release_on: []
          ],
          encryption: [
            provider: {StaticKeyProvider, {"cloud-k1", key}}
          ]
        )

      for i <- 1..5 do
        assert {:ok, _} =
                 Alambique.execute(inst, "tenant-1", "INSERT INTO items VALUES (?, ?)", [
                   i,
                   "secret-label-#{i}"
                 ])
      end

      assert :ok = Alambique.hibernate(inst, "tenant-1")

      # Confirm persisted segment bytes are encrypted on the simulated S3 store.
      {:ok, keys, nil} = S3.list(cfg, "cloud-enc/cells/tenant-1/0000/", nil, 100)
      assert keys != []

      for k <- keys do
        {:ok, raw, _etag, _meta} = S3.get(cfg, k)
        refute String.contains?(raw, "secret-label-")
      end

      # Compact -> advance clock past PITR window -> retain -> advance past grace -> reap.
      config = Config.fetch!(inst)
      {:ok, location} = Placement.locate(config, "tenant-1", fresh: true)
      repl_ctx = Config.repl_ctx(config, location)

      assert {:ok, %{snapshot: snap_txid}} =
               Compaction.run(repl_ctx, "tenant-1",
                 snapshot_interval_txids: 4,
                 timeout_ms: 10_000
               )

      assert is_integer(snap_txid) and snap_txid >= 5

      ManualClock.advance(world, 2 * @day)

      assert {:ok, %{anchor: ^snap_txid, waiting: false, segments: marked}} =
               Retention.run(repl_ctx, "tenant-1",
                 pitr_window_ms: @day,
                 grace_ms: 0,
                 deletion_grace_ms: @day
               )

      assert marked > 0

      ManualClock.advance(world, @day + 1_000)
      assert {:ok, %{objects: reaped, errors: 0}} = Trash.reap(inst)
      assert reaped >= marked

      # Delete markers exist in bucket versions, while ListObjectsV2 hides deleted keys.
      versions = VersionedCloudAdapter.versions(agent)

      assert Enum.any?(versions, fn {_k, vs} ->
               Enum.any?(vs, &match?({:delete_marker, _}, &1))
             end)

      # Scrub and full wake/read after reaping verify snapshot + sidecar + encryption integrity.
      assert {:ok, %{cells: 1, ok: 1, failed: 0}} =
               Alambique.scrub(inst, cells: 1, attempts: 1, timeout_ms: 10_000)

      assert {:ok, %{rows: rows}} =
               Alambique.query(inst, "tenant-1", "SELECT id, label FROM items ORDER BY id")

      assert rows == for(i <- 1..5, do: [i, "secret-label-#{i}"])
      assert :ok = Alambique.hibernate(inst, "tenant-1")
    end
  end
end

defmodule Alambique.Store.S3CloudLiveTest do
  @moduledoc """
  Opt-in live compatibility suite for AWS S3 and Cloudflare R2.

  Run against a real bucket with:

      ALAMBIQUE_CLOUD_S3_BUCKET=my-bucket \\
      ALAMBIQUE_CLOUD_S3_REGION=us-east-1 \\
      ALAMBIQUE_CLOUD_S3_ACCESS_KEY_ID=... \\
      ALAMBIQUE_CLOUD_S3_SECRET_ACCESS_KEY=... \\
      mix test --only cloud_s3 test/s3_cloud_compat_test.exs

  For Cloudflare R2, also set:

      ALAMBIQUE_CLOUD_S3_ENDPOINT=https://<account-id>.r2.cloudflarestorage.com
      ALAMBIQUE_CLOUD_S3_REGION=auto
  """
  use ExUnit.Case, async: false

  @moduletag :cloud_s3
  @moduletag timeout: 300_000

  import Alambique.CellHelpers, only: [start_instance: 2]

  alias Alambique.{Compaction, Config, Placement}
  alias Alambique.Store.{Conformance, S3}
  alias Alambique.Store.S3CloudQuirksTest.StaticKeyProvider

  @schema [{1, "CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT)"}]

  setup do
    cfg = live_config!()

    prefix =
      "alambique-cloud-compat/" <> Base.url_encode64(:crypto.strong_rand_bytes(9), padding: false)

    dir = Path.join(System.tmp_dir!(), "alambique-live-#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)

    on_exit(fn ->
      cleanup_prefix(cfg, prefix <> "/")
      File.rm_rf!(dir)
    end)

    %{cfg: cfg, prefix: prefix, dir: dir}
  end

  test "Store.Conformance passes on live cloud bucket", %{cfg: cfg, prefix: prefix} do
    assert :ok = Conformance.check({S3, cfg}, prefix, 15_000)
  end

  test "conditional writes, concurrent races, ranged If-Match reads, and pagination", %{
    cfg: cfg,
    prefix: prefix
  } do
    key = "#{prefix}/obj"
    assert {:error, :not_found} = S3.get(cfg, key)
    assert {:error, :precondition_failed} = S3.put(cfg, key, "x", {:if_match, "missing"}, %{})

    assert {:ok, etag1} =
             S3.put(cfg, key, "0123456789abcdef", :if_none_match, %{"env" => "cloud"})

    assert {:error, :precondition_failed} = S3.put(cfg, key, "dup", :if_none_match, %{})

    assert {:ok, "4567", 16, %{"env" => "cloud", "etag" => ^etag1}} =
             S3.get_range(cfg, key, 4, 4, etag1)

    assert {:error, :precondition_failed} = S3.get_range(cfg, key, 0, 4, "wrong-etag")

    # Concurrent If-None-Match race: exactly one winner.
    race_key = "#{prefix}/race"

    results =
      1..12
      |> Task.async_stream(
        fn i -> S3.put(cfg, race_key, "w-#{i}", :if_none_match, %{}) end,
        max_concurrency: 12,
        timeout: 30_000
      )
      |> Enum.map(fn {:ok, res} -> res end)

    winners = Enum.filter(results, &match?({:ok, _}, &1))
    losers = Enum.filter(results, &(&1 == {:error, :precondition_failed}))
    assert length(winners) == 1
    assert length(losers) == 11

    # Pagination across 5 keys with page size 2.
    page_keys = for i <- 1..5, do: "#{prefix}/page/k#{i}"
    for k <- page_keys, do: assert({:ok, _} = S3.put(cfg, k, "v", :none, %{}))

    {:ok, p1, c1} = S3.list(cfg, "#{prefix}/page/", nil, 2)
    {:ok, p2, c2} = S3.list(cfg, "#{prefix}/page/", c1, 2)
    {:ok, p3, c3} = S3.list(cfg, "#{prefix}/page/", c2, 2)
    assert p1 ++ p2 ++ p3 == page_keys
    assert c3 == nil
  end

  test "encrypted cell write, compact, hibernate, scrub, and wake on live bucket", %{
    cfg: cfg,
    prefix: prefix,
    dir: dir
  } do
    key = :crypto.strong_rand_bytes(32)

    inst =
      start_instance(
        %{store: {S3, cfg}, dir: dir},
        migrations: @schema,
        prefix: prefix,
        op_timeout_ms: 20_000,
        encryption: [provider: {StaticKeyProvider, {"live-k1", key}}]
      )

    assert {:ok, _} = Alambique.execute(inst, "live-cell", "INSERT INTO kv VALUES ('a', '1')")
    assert {:ok, _} = Alambique.execute(inst, "live-cell", "INSERT INTO kv VALUES ('b', '2')")
    assert :ok = Alambique.hibernate(inst, "live-cell")

    config = Config.fetch!(inst)
    {:ok, location} = Placement.locate(config, "live-cell", fresh: true)

    assert {:ok, %{snapshot: snap}} =
             Compaction.run(Config.repl_ctx(config, location), "live-cell",
               snapshot_interval_txids: 1,
               timeout_ms: 20_000
             )

    assert is_integer(snap) and snap >= 2

    assert {:ok, %{cells: 1, ok: 1, failed: 0}} =
             Alambique.scrub(inst, cells: 1, attempts: 1, timeout_ms: 20_000)

    assert {:ok, %{rows: [["a", "1"], ["b", "2"]]}} =
             Alambique.query(inst, "live-cell", "SELECT k, v FROM kv ORDER BY k")
  end

  defp live_config! do
    bucket = System.fetch_env!("ALAMBIQUE_CLOUD_S3_BUCKET")
    access_key = System.fetch_env!("ALAMBIQUE_CLOUD_S3_ACCESS_KEY_ID")
    secret_key = System.fetch_env!("ALAMBIQUE_CLOUD_S3_SECRET_ACCESS_KEY")

    base = %{
      bucket: bucket,
      region: System.get_env("ALAMBIQUE_CLOUD_S3_REGION", "us-east-1"),
      access_key_id: access_key,
      secret_access_key: secret_key,
      path_style: System.get_env("ALAMBIQUE_CLOUD_S3_PATH_STYLE", "false") == "true",
      receive_timeout: 20_000
    }

    base =
      case System.get_env("ALAMBIQUE_CLOUD_S3_ENDPOINT") do
        nil -> base
        "" -> base
        endpoint -> Map.put(base, :endpoint, endpoint)
      end

    case System.get_env("ALAMBIQUE_CLOUD_S3_SESSION_TOKEN") do
      nil -> base
      "" -> base
      token -> Map.put(base, :session_token, token)
    end
  end

  defp cleanup_prefix(cfg, prefix, cursor \\ nil) do
    case S3.list(cfg, prefix, cursor, 1000) do
      {:ok, keys, next} ->
        Enum.each(keys, &S3.delete(cfg, &1))
        if next, do: cleanup_prefix(cfg, prefix, next)

      _ ->
        :ok
    end
  end
end
