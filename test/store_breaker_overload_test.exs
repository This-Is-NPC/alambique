defmodule Alambique.StoreBreakerOverloadTest do
  @moduledoc """
  Root-cause diagnostics (`first_failure`, `opened_by`) and local overload
  classification hardening for `Alambique.Store.Breaker`, `Store.Phase`, and
  `Store.Crash` (design §3).
  """
  use ExUnit.Case, async: true

  @moduletag :capture_log

  import Alambique.CellHelpers,
    only: [capture: 1, eventually: 1, setup_store: 0, start_instance: 2, unique_cell: 0]

  alias Alambique.Store.{Breaker, Crash, Guard, Phase}
  alias AlambiqueTestkit.MemoryStore

  defmodule ScriptedStore do
    @moduledoc false
    @behaviour Alambique.Store

    @impl true
    def put(fun, _key, _body, _condition, _meta), do: fun.()
    @impl true
    def get(fun, _key), do: fun.()
    @impl true
    def head(fun, _key), do: fun.()
    @impl true
    def get_range(fun, _key, _offset, _length), do: fun.()
    @impl true
    def list(fun, _prefix, _start_after, _limit), do: fun.()
    @impl true
    def delete(fun, _key), do: fun.()
  end

  @settings %{
    failures: 3,
    cooldown_ms: 1_000,
    probe_timeout_ms: 5_000,
    detail_limit: 200,
    log_interval_ms: 10_000
  }

  defp new_breaker(fun, settings \\ %{}) do
    {:ok, clock} = Agent.start_link(fn -> 1_000 end)
    location = "overload-#{System.unique_integer([:positive])}"

    breaker =
      Breaker.new(Map.merge(@settings, settings), %{instance: :test, location: location},
        now: fn -> Agent.get(clock, & &1) end,
        jitter: 0.0
      )

    %{
      breaker: breaker,
      location: location,
      store: {Breaker, %{store: {Guard, {ScriptedStore, fun}}, breaker: breaker}},
      advance: fn ms -> Agent.update(clock, &(&1 + ms)) end
    }
  end

  defp scripted(actions) do
    {:ok, agent} = Agent.start_link(fn -> actions end)

    fn ->
      action =
        Agent.get_and_update(agent, fn
          [head | tail] -> {head, tail}
          [] -> {fn -> {:ok, "", "etag", %{}} end, []}
        end)

      action.()
    end
  end

  defp call(%{store: {m, c}}, :get), do: m.get(c, "k")
  defp call(%{store: {m, c}}, :put), do: m.put(c, "k", "v", :none, %{})
  defp call(%{store: {m, c}}, :head), do: m.head(c, "k")
  defp call(%{store: {m, c}}, :get_range), do: m.get_range(c, "k", 0, 10)
  defp call(%{store: {m, c}}, :list), do: m.list(c, "", nil, 10)
  defp call(%{store: {m, c}}, :delete), do: m.delete(c, "k")

  describe "root-cause diagnostics" do
    test "records first_failure and opened_by in status/1 and telemetry, and clears on close" do
      capture([[:alambique, :store, :breaker, :open], [:alambique, :store, :breaker, :close]])

      b =
        new_breaker(
          scripted([
            fn -> {:error, {:http, 503, "busy"}} end,
            fn -> {:error, :timeout} end,
            fn -> {:error, :econnrefused} end,
            fn -> {:error, {:http, 502, "bad gateway"}} end,
            fn -> {:ok, "", "e", %{}} end
          ])
        )

      initial = Breaker.status(b.breaker)
      assert initial.state == :closed
      assert initial.failures == 0
      refute Map.has_key?(initial, :first_failure)
      refute Map.has_key?(initial, :opened_by)

      # Failure 1 starts the streak.
      assert {:error, {:http, 503, "busy"}} = call(b, :put)
      after_one = Breaker.status(b.breaker)
      assert after_one.state == :closed
      assert after_one.failures == 1
      assert after_one.first_failure == %{reason: {:http, 503}, class: :http, operation: :put}
      refute Map.has_key?(after_one, :opened_by)

      # Failure 2 preserves first_failure.
      assert {:error, :timeout} = call(b, :get)
      after_two = Breaker.status(b.breaker)
      assert after_two.failures == 2
      assert after_two.first_failure == %{reason: {:http, 503}, class: :http, operation: :put}
      refute Map.has_key?(after_two, :opened_by)

      # Failure 3 trips the breaker and records opened_by.
      assert {:error, :econnrefused} = call(b, :head)
      opened = Breaker.status(b.breaker)
      assert opened.state == :open
      assert opened.failures == 3
      assert opened.first_failure == %{reason: {:http, 503}, class: :http, operation: :put}
      assert opened.opened_by == %{reason: :transport, class: :transport, operation: :head}

      location = b.location

      assert_receive {:telemetry, [:alambique, :store, :breaker, :open], %{cooldown_ms: 1_000},
                      %{
                        instance: :test,
                        location: ^location,
                        reason: :failures,
                        first_failure: %{reason: {:http, 503}, class: :http, operation: :put},
                        opened_by: %{reason: :transport, class: :transport, operation: :head}
                      }}

      # Half-open keeps both diagnostics.
      b.advance.(1_000)
      half_open = Breaker.status(b.breaker)
      assert half_open.state == :half_open
      assert half_open.first_failure == %{reason: {:http, 503}, class: :http, operation: :put}
      assert half_open.opened_by == %{reason: :transport, class: :transport, operation: :head}

      # Failed probe preserves first_failure and updates opened_by.
      assert {:error, {:http, 502, "bad gateway"}} = call(b, :delete)
      reopened = Breaker.status(b.breaker)
      assert reopened.state == :open
      assert reopened.first_failure == %{reason: {:http, 503}, class: :http, operation: :put}
      assert reopened.opened_by == %{reason: {:http, 502}, class: :http, operation: :delete}

      assert_receive {:telemetry, [:alambique, :store, :breaker, :open], %{cooldown_ms: 1_000},
                      %{
                        location: ^location,
                        reason: :probe_failed,
                        first_failure: %{reason: {:http, 503}, class: :http, operation: :put},
                        opened_by: %{reason: {:http, 502}, class: :http, operation: :delete}
                      }}

      # Probe success closes and clears both diagnostics.
      b.advance.(1_000)
      assert {:ok, "", "e", %{}} = call(b, :get)
      closed = Breaker.status(b.breaker)
      assert closed.state == :closed
      assert closed.failures == 0
      refute Map.has_key?(closed, :first_failure)
      refute Map.has_key?(closed, :opened_by)

      assert_receive {:telemetry, [:alambique, :store, :breaker, :close], %{},
                      %{location: ^location}}
    end

    test "success while closed clears first_failure so a later streak starts fresh" do
      b =
        new_breaker(
          scripted([
            fn -> {:error, {:http, 500, ""}} end,
            fn -> {:ok, "", "e", %{}} end,
            fn -> {:error, :closed} end
          ])
        )

      assert {:error, {:http, 500, ""}} = call(b, :list)

      assert Breaker.status(b.breaker).first_failure == %{
               reason: {:http, 500},
               class: :http,
               operation: :list
             }

      assert {:ok, "", "e", %{}} = call(b, :get)
      reset = Breaker.status(b.breaker)
      assert reset.failures == 0
      refute Map.has_key?(reset, :first_failure)
      refute Map.has_key?(reset, :opened_by)

      assert {:error, :closed} = call(b, :get_range)

      assert Breaker.status(b.breaker).first_failure == %{
               reason: :transport,
               class: :transport,
               operation: :get_range
             }
    end

    test "records crash and timeout diagnostics including nil operation on timed_out/2" do
      capture([[:alambique, :store, :breaker, :open]])

      b = new_breaker(fn -> raise "store exploded" end, %{failures: 2})
      assert {:error, {:store_crashed, :error, _}} = call(b, :get)

      assert Breaker.status(b.breaker).first_failure == %{
               reason: :crashed,
               class: :crash,
               operation: :get
             }

      Breaker.timed_out(b.store, {nil, :connecting})
      status = Breaker.status(b.breaker)
      assert status.state == :open
      assert status.first_failure == %{reason: :crashed, class: :crash, operation: :get}
      assert status.opened_by == %{reason: :timeout_connect, class: :timeout, operation: nil}

      location = b.location

      assert_receive {:telemetry, [:alambique, :store, :breaker, :open], _,
                      %{
                        location: ^location,
                        first_failure: %{reason: :crashed, class: :crash, operation: :get},
                        opened_by: %{reason: :timeout_connect, class: :timeout, operation: nil}
                      }}
    end

    test "Alambique.breaker_status/1 exposes first_failure and opened_by for an instance" do
      ctx = setup_store()
      inst = start_instance(ctx, breaker: [failures: 1, cooldown_ms: 60_000])
      [{location, initial}] = Map.to_list(Alambique.breaker_status(inst))
      refute Map.has_key?(initial, :first_failure)
      refute Map.has_key?(initial, :opened_by)

      MemoryStore.inject(ctx.store_config, kind: :error, reason: {:http, 503, ""})
      assert {:error, _} = Alambique.execute(inst, unique_cell(), "SELECT 1", [])
      eventually(fn -> Alambique.breaker_status(inst)[location].state == :open end)

      opened = Alambique.breaker_status(inst)[location]
      assert %{reason: {:http, 503}, class: :http} = opened.first_failure
      assert %{reason: {:http, 503}, class: :http} = opened.opened_by
    end
  end

  describe "Store.Phase transitions and deadline kills" do
    test "tracks Finch lifecycle through queued, checked_out, connecting, sent, and received" do
      Phase.begin(:get)

      try do
        assert Phase.current() == {:get, :unknown}

        Phase.handle([:finch, :queue, :start], %{}, %{}, nil)
        assert Phase.current() == {:get, :queued}

        Phase.handle([:finch, :queue, :stop], %{}, %{}, nil)
        assert Phase.current() == {:get, :checked_out}

        Phase.handle([:finch, :connect, :start], %{}, %{}, nil)
        assert Phase.current() == {:get, :connecting}

        Phase.handle([:finch, :send, :start], %{}, %{}, nil)
        assert Phase.current() == {:get, :sent}

        # Error or 5xx recv stop does not advance to :received.
        Phase.handle([:finch, :recv, :stop], %{}, %{error: :timeout}, nil)
        assert Phase.current() == {:get, :sent}

        Phase.handle([:finch, :recv, :stop], %{}, %{status: 503}, nil)
        assert Phase.current() == {:get, :sent}

        # Clean non-5xx answer advances to :received.
        Phase.handle([:finch, :recv, :stop], %{}, %{status: 200}, nil)
        assert Phase.current() == {:get, :received}
      after
        Phase.finish()
      end
    end

    test "local deadline kills (nil, queued, checked_out, received) do not count" do
      capture([[:alambique, :store, :failure]])
      b = new_breaker(fn -> {:ok, "", "e", %{}} end, %{failures: 2})

      for where <- [nil, {:get, :queued}, {:put, :checked_out}, {:get, :received}] do
        assert :ok = Breaker.timed_out(b.store, where)
      end

      refute Breaker.open?(b.breaker)
      assert Breaker.status(b.breaker).failures == 0

      location = b.location

      for _ <- 1..4 do
        assert_receive {:telemetry, [:alambique, :store, :failure], _,
                        %{location: ^location, reason: :local, counted: false}}
      end
    end

    test "remote deadline kills (connecting, sent, unknown) count and open the breaker" do
      capture([[:alambique, :store, :failure]])
      b = new_breaker(fn -> {:ok, "", "e", %{}} end, %{failures: 3})

      Breaker.timed_out(b.store, {:get, :connecting})
      Breaker.timed_out(b.store, {:put, :sent})
      Breaker.timed_out(b.store, {:head, :unknown})

      assert Breaker.open?(b.breaker)
      status = Breaker.status(b.breaker)
      assert status.failures == 3
      assert status.first_failure == %{reason: :timeout_connect, class: :timeout, operation: :get}
      assert status.opened_by == %{reason: :timeout_recv, class: :timeout, operation: :head}

      location = b.location

      assert_receive {:telemetry, [:alambique, :store, :failure], _,
                      %{location: ^location, reason: :timeout_connect, counted: true}}

      assert_receive {:telemetry, [:alambique, :store, :failure], _,
                      %{location: ^location, reason: :timeout_recv, counted: true}}

      assert_receive {:telemetry, [:alambique, :store, :failure], _,
                      %{location: ^location, reason: :timeout_recv, counted: true}}
    end
  end

  describe "local overload and pool exhaustion classification" do
    test "classifies pool exhaustion exits, supervisor exits, and pool errors as local" do
      local_crashes = [
        {:exit, {:timeout, {NimblePool, :checkout, []}}, :pool_checkout_timeout},
        {:exit, {:noproc, {NimblePool, :checkout, []}}, :pool_checkout_noproc},
        {:exit, {:shutdown, {NimblePool, :checkout, []}}, :pool_checkout_closed},
        {:exit, {{:shutdown, :idle}, {NimblePool, :checkout, []}}, :pool_checkout_closed},
        {:exit, {:normal, {NimblePool, :checkout, []}}, :pool_checkout_closed},
        {:exit, {:killed, {NimblePool, :checkout, []}}, :pool_checkout_closed},
        {:exit, {:timeout, {GenServer, :call, [Req.FinchSupervisor, :start]}},
         :pool_supervisor_timeout},
        {:exit, {:noproc, {GenServer, :call, [Req.FinchSupervisor, :start]}},
         :pool_supervisor_noproc},
        {:exit, {:shutdown, {GenServer, :call, [Req.FinchSupervisor, :start]}},
         :pool_supervisor_closed},
        {:exit, {{:shutdown, :normal}, {GenServer, :call, [Req.FinchSupervisor, :start]}},
         :pool_supervisor_closed},
        {:error, %RuntimeError{message: "Finch was unable to provide a connection"},
         :pool_checkout_timeout},
        {:error, %Finch.Error{reason: :pool_not_available}, :pool_not_available},
        {:error, %Req.HTTPError{protocol: :http2, reason: :pool_not_available},
         :pool_not_available},
        {:error, %Req.TransportError{reason: :pool_timeout}, :pool_checkout_timeout}
      ]

      for {kind, reason, expected_summary} <- local_crashes do
        assert Crash.local?(kind, reason), "expected local: #{inspect({kind, reason})}"
        assert Crash.summary(kind, reason, 80) == expected_summary
      end

      # Unrelated exits on NimblePool or other GenServers stay non-local.
      refute Crash.local?(:exit, {:boom, {NimblePool, :checkout, []}})
      refute Crash.local?(:exit, {:boom, {GenServer, :call, [Req.FinchSupervisor, :x]}})
      refute Crash.local?(:exit, {:timeout, {GenServer, :call, [SomeOtherServer, :x]}})
      refute Crash.local?(:exit, :normal)
    end

    test "pool errors and pre-connect checked_out errors never increment or trip the breaker" do
      local_replies = [
        fn -> {:error, :pool_timeout} end,
        fn -> {:error, :pool_not_available} end,
        fn -> {:error, %Finch.Error{reason: :pool_not_available}} end,
        fn -> {:error, %Req.HTTPError{protocol: :http2, reason: :pool_not_available}} end,
        fn -> {:error, %Req.TransportError{reason: :pool_timeout}} end,
        fn ->
          Phase.handle([:finch, :queue, :stop], %{}, %{}, nil)
          {:error, %Req.TransportError{reason: :timeout}}
        end,
        fn -> exit({:shutdown, {NimblePool, :checkout, []}}) end,
        fn -> exit({:timeout, {GenServer, :call, [Req.FinchSupervisor, :start]}}) end,
        fn -> {:error, {:request_crashed, :error, %Finch.Error{reason: :pool_not_available}}} end
      ]

      b = new_breaker(scripted(local_replies), %{failures: 2})

      for _ <- local_replies do
        assert {:error, _} = call(b, :get)
      end

      refute Breaker.open?(b.breaker)
      status = Breaker.status(b.breaker)
      assert status.failures == 0
      refute Map.has_key?(status, :first_failure)
    end

    test "interleaved local overload failures neither reset nor count, while remote failures still trip" do
      b =
        new_breaker(
          scripted([
            fn -> {:error, {:http, 503, ""}} end,
            fn -> {:error, :pool_not_available} end,
            fn ->
              Phase.handle([:finch, :queue, :stop], %{}, %{}, nil)
              {:error, :timeout}
            end,
            fn ->
              Phase.handle([:finch, :connect, :start], %{}, %{}, nil)
              {:error, %Req.TransportError{reason: :timeout}}
            end,
            fn -> exit({:timeout, {GenServer, :call, [Req.FinchSupervisor, :start]}}) end,
            fn ->
              Phase.handle([:finch, :send, :start], %{}, %{}, nil)
              {:error, %Req.TransportError{reason: :econnreset}}
            end
          ]),
          %{failures: 3}
        )

      assert {:error, {:http, 503, ""}} = call(b, :put)
      assert Breaker.status(b.breaker).failures == 1

      # Two local overload errors leave streak and first_failure intact.
      assert {:error, :pool_not_available} = call(b, :get)
      assert {:error, :timeout} = call(b, :get)
      assert Breaker.status(b.breaker).failures == 1

      assert Breaker.status(b.breaker).first_failure == %{
               reason: {:http, 503},
               class: :http,
               operation: :put
             }

      # Remote connect timeout counts as failure #2.
      assert {:error, %Req.TransportError{reason: :timeout}} = call(b, :head)
      assert Breaker.status(b.breaker).failures == 2

      # Local supervisor timeout leaves streak at 2.
      assert {:error, {:store_crashed, :exit, _}} = call(b, :get)
      assert Breaker.status(b.breaker).failures == 2

      # Remote econnreset counts as failure #3 and opens the breaker.
      assert {:error, %Req.TransportError{reason: :econnreset}} = call(b, :get)
      status = Breaker.status(b.breaker)
      assert status.state == :open
      assert status.failures == 3
      assert status.first_failure == %{reason: {:http, 503}, class: :http, operation: :put}
      assert status.opened_by == %{reason: :transport, class: :transport, operation: :get}
    end

    test "genuine remote transport and timeout errors open the breaker promptly" do
      remote_cases = [
        {fn -> {:error, {:http, 500, ""}} end, {:http, 500}, :http},
        {fn -> {:error, %Req.TransportError{reason: :econnrefused}} end, :transport, :transport},
        {fn -> {:error, %Req.TransportError{reason: :closed}} end, :transport, :transport},
        {fn -> {:error, %Req.TransportError{reason: :econnreset}} end, :transport, :transport},
        {fn -> {:error, %Req.TransportError{reason: :nxdomain}} end, :transport, :transport},
        {fn ->
           Phase.handle([:finch, :connect, :start], %{}, %{}, nil)
           {:error, %Req.TransportError{reason: :timeout}}
         end, :timeout_connect, :timeout},
        {fn ->
           Phase.handle([:finch, :send, :start], %{}, %{}, nil)
           {:error, %Req.TransportError{reason: :timeout}}
         end, :timeout_recv, :timeout}
      ]

      for {action, expected_reason, expected_class} <- remote_cases do
        b = new_breaker(action, %{failures: 2})
        call(b, :get)
        call(b, :get)

        status = Breaker.status(b.breaker)
        assert status.state == :open, "expected open for #{inspect(expected_reason)}"

        assert status.first_failure == %{
                 reason: expected_reason,
                 class: expected_class,
                 operation: :get
               }

        assert status.opened_by == %{
                 reason: expected_reason,
                 class: expected_class,
                 operation: :get
               }
      end
    end

    test "a probe that fails locally is abandoned so the next request probes" do
      b =
        new_breaker(
          scripted([
            fn -> {:error, {:http, 503, ""}} end,
            fn -> {:error, :pool_not_available} end,
            fn -> {:ok, "", "e", %{}} end
          ]),
          %{failures: 1}
        )

      assert {:error, {:http, 503, ""}} = call(b, :get)
      assert Breaker.open?(b.breaker)

      b.advance.(1_000)
      # Probe hits local pool unavailability -> abandoned, breaker stays half-open.
      assert {:error, :pool_not_available} = call(b, :get)
      assert Breaker.status(b.breaker).state == :half_open

      # Next request becomes the probe and closes the breaker.
      assert {:ok, "", "e", %{}} = call(b, :get)
      assert Breaker.status(b.breaker).state == :closed
    end
  end
end
