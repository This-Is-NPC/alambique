# The Ecto integration exists only when the optional Ecto dependency is present.
if Code.ensure_loaded?(Ecto) do
  defmodule Alambique.Ecto.Loader do
    @moduledoc """
    Loads SQLite query result maps (`%{columns: cols, rows: rows}`) into
    `Ecto.Schema` structs or projected Elixir values according to a projection
    plan built by `Alambique.Ecto.SQL`.
    """

    alias Alambique.Ecto.Types

    @type projection ::
            {:scalar, term}
            | {:schema, module, [atom]}
            | {:tuple, [projection]}
            | {:list, [projection]}
            | {:map, [{term, projection}]}

    @doc "Decodes all rows in a query result according to `projection`."
    @spec load_rows(%{required(:rows) => [[term]], optional(atom) => term}, projection) ::
            {:ok, [term]} | {:error, term}
    def load_rows(%{rows: rows}, projection) do
      do_load_rows(rows, projection, [])
    end

    @doc "Loads a list of raw SQLite column values into a loaded `Ecto.Schema` struct."
    @spec load_schema(module, [atom], [term]) :: {:ok, Ecto.Schema.t()} | {:error, term}
    def load_schema(schema, fields, row)
        when is_atom(schema) and is_list(fields) and is_list(row) do
      if length(fields) == length(row) do
        do_load_fields(schema, fields, row, %{})
      else
        {:error, {:column_count_mismatch, length(fields), length(row)}}
      end
    end

    defp do_load_rows([], _projection, acc), do: {:ok, Enum.reverse(acc)}

    defp do_load_rows([row | rest], projection, acc) do
      case decode_exact(projection, row) do
        {:ok, value} -> do_load_rows(rest, projection, [value | acc])
        {:error, _} = error -> error
      end
    end

    defp decode_exact(projection, row) do
      case decode(projection, row) do
        {:ok, value, []} -> {:ok, value}
        {:ok, _value, extra} -> {:error, {:unexpected_columns, length(extra)}}
        {:error, _} = error -> error
      end
    end

    defp decode({:scalar, type}, [raw | rest]) do
      case Types.load(type, raw) do
        {:ok, value} -> {:ok, value, rest}
        :error -> {:error, {:load_error, type, raw}}
      end
    end

    defp decode({:scalar, _type}, []), do: {:error, :unexpected_end_of_row}

    defp decode({:schema, schema, fields}, row) do
      {values, rest} = Enum.split(row, length(fields))

      with {:ok, record} <- load_schema(schema, fields, values) do
        {:ok, record, rest}
      end
    end

    defp decode({:tuple, plans}, row) do
      with {:ok, values, rest} <- decode_list(plans, row, []) do
        {:ok, List.to_tuple(values), rest}
      end
    end

    defp decode({:list, plans}, row) do
      decode_list(plans, row, [])
    end

    defp decode({:map, key_plans}, row) do
      decode_map(key_plans, row, [])
    end

    defp decode_list([], rest, acc), do: {:ok, Enum.reverse(acc), rest}

    defp decode_list([plan | plans], row, acc) do
      case decode(plan, row) do
        {:ok, value, rest} -> decode_list(plans, rest, [value | acc])
        {:error, _} = error -> error
      end
    end

    defp decode_map([], rest, acc), do: {:ok, Map.new(acc), rest}

    defp decode_map([{key, plan} | key_plans], row, acc) do
      case decode(plan, row) do
        {:ok, value, rest} -> decode_map(key_plans, rest, [{key, value} | acc])
        {:error, _} = error -> error
      end
    end

    defp do_load_fields(schema, [], [], acc) do
      {:ok, schema |> struct(acc) |> Ecto.put_meta(state: :loaded)}
    end

    defp do_load_fields(schema, [field | fields], [raw | rest], acc) do
      type = schema.__schema__(:type, field)

      case Types.load(type, raw) do
        {:ok, value} -> do_load_fields(schema, fields, rest, Map.put(acc, field, value))
        :error -> {:error, {:load_error, field, type, raw}}
      end
    end
  end
end
