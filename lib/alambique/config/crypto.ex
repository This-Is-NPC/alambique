defmodule Alambique.Config.Crypto do
  @moduledoc false
  # Validation of `:encryption` options.

  alias Alambique.Config.Validate
  alias Alambique.KeyProvider

  @known [:provider, :allow_plaintext]

  @type t :: %{
          provider: KeyProvider.concealed_provider(),
          allow_plaintext: boolean()
        }

  @doc false
  @spec encryption!(term()) :: t() | nil
  def encryption!(false), do: nil
  def encryption!(nil), do: nil

  def encryption!(opts) do
    opts = Validate.checked_keyword!(:encryption, opts, @known)
    provider = validate_provider!(Keyword.get(opts, :provider))
    allow_plaintext = Keyword.get(opts, :allow_plaintext, true)

    unless is_boolean(allow_plaintext),
      do: Validate.bad!(":encryption :allow_plaintext must be true or false")

    %{provider: KeyProvider.conceal(provider), allow_plaintext: allow_plaintext}
  end

  defp validate_provider!({mod, _cfg} = provider) when is_atom(mod) and mod != nil do
    unless Code.ensure_loaded?(mod) and function_exported?(mod, :fetch_key, 2) and
             function_exported?(mod, :fetch_key, 3) do
      Validate.bad!(
        ":encryption :provider module #{inspect(mod)} must implement Alambique.KeyProvider"
      )
    end

    provider
  end

  defp validate_provider!(nil),
    do: Validate.bad!(":encryption :provider is required as {module, config}")

  defp validate_provider!(_other),
    do: Validate.bad!(":encryption :provider must be {module, config}")
end
