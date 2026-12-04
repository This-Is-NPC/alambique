defmodule Alambique.MixProject do
  use Mix.Project

  def project do
    [
      app: :alambique,
      version: "0.20.0",
      elixir: "~> 1.17",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      dialyzer: dialyzer(),
      test_coverage: test_coverage(),
      description:
        "SQLite databases that wake on demand and replicate to S3-compatible storage, " <>
          "one lease-fenced owner per cell.",
      package: package(),
      releases: releases()
    ]
  end

  # Cargo.toml and the sources of the NIF are shipped because Rustler
  # compiles the crate on the host; the fuzz crate and its corpus are not.
  defp package do
    [
      licenses: ["MIT"],
      files:
        ~w(lib docs native/alambique_nif/src native/alambique_nif/.cargo) ++
          ~w(native/alambique_nif/Cargo.toml native/alambique_nif/Cargo.lock) ++
          ~w(mix.exs README.md CHANGELOG.md LICENSE)
    ]
  end

  # The service of the load test (docs/how-to-load-test.md), built by
  # `mise run load:image` with MIX_ENV=load. The ERTS comes from the image.
  defp releases do
    [alambique_load: [applications: [alambique: :permanent], include_erts: false]]
  end

  # `mix test --cover` fails below the threshold. The environment variable
  # lets scripts/test-coverage keep one documented value for both languages.
  # The ignored modules are test support and the testkit, which the test build
  # compiles into the application, and the NIF stubs of Replication.Native
  # (their bodies never run; scripts/test-coverage measures the Rust side).
  # The load test harness (load/lib, Alambique.Load.*) is tooling: it drives
  # containers and a service, and what decides outcomes is unit-tested in
  # test/load. Nothing else is excluded.
  defp test_coverage do
    threshold = String.to_integer(System.get_env("ALAMBIQUE_COVERAGE_MIN", "90"))

    [
      summary: [threshold: threshold],
      ignore_modules: [
        ~r/^Alambique\.(AuditStore|CellHelpers|ClusterFuns|CompactionHelpers|CountingStore)$/,
        ~r/^Alambique\.(LazyFailStore|LeaseContract|LeaseHelpers|LtxExample|LtxReader)(\.|$)/,
        ~r/^Alambique\.Replication\.Native$/,
        ~r/^Alambique\.(OptionFuns|RecordingStore|ReplicationHelpers|StoreContract)$/,
        ~r/^Alambique\.(BenchText|TestDirs)(\.|$)/,
        ~r/^Alambique\.Load(\.|$)/,
        ~r/^AlambiqueTestkit\./
      ]
    ]
  end

  # PLTs live in _build, so they are cached with it. :mix is for the Mix tasks
  # in lib/alambique/ops.
  defp dialyzer do
    [
      plt_local_path: "_build/plts",
      plt_core_path: "_build/plts",
      plt_add_apps: [:mix, :ex_unit],
      flags: [:unmatched_returns, :error_handling, :extra_return, :missing_return]
    ]
  end

  def application do
    [extra_applications: [:logger | test_applications(Mix.env())]] ++ service(Mix.env())
  end

  defp service(:load), do: [mod: {Alambique.Load.Service.App, []}]
  defp service(_), do: []

  # The testkit uses :cover, which ships in :tools.
  defp test_applications(:test), do: [:tools]
  defp test_applications(_), do: []

  # The testkit sources are compiled into the test build instead of being a
  # path dependency, because alambique_testkit itself depends on alambique
  # and Mix rejects that cycle.
  # The load harness (load/lib) compiles in the test build, which runs its
  # tests and its driver, and in the load build, which is its service.
  defp elixirc_paths(:test), do: ["lib", "load/lib", "test/support", "testkit/lib"]
  defp elixirc_paths(:load), do: ["lib", "load/lib", "test/support/bench_text.ex"]
  defp elixirc_paths(_), do: ["lib"]

  defp deps do
    [
      {:req, "~> 0.5"},
      {:jason, "~> 1.4"},
      {:telemetry, "~> 1.3"},
      {:rustler, "~> 0.38", runtime: false},
      {:broadway, "~> 1.1", optional: true},
      {:ecto, "~> 3.12", optional: true},
      {:stream_data, "~> 1.1", only: :test},
      {:recon, "~> 2.5", only: :test},
      {:telemetry_poller, "~> 1.1", optional: true},
      {:credo, "~> 1.7", only: [:dev, :test], runtime: false},
      {:dialyxir, "~> 1.4", only: [:dev, :test], runtime: false},
      {:mix_audit, "~> 2.1", only: [:dev, :test], runtime: false}
    ]
  end
end
