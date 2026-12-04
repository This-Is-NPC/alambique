# The Ecto integration exists only when the optional Ecto dependency is present.
if Code.ensure_loaded?(Ecto) do
  defmodule Alambique.Ecto.Types do
    @moduledoc """
    SQLite parameter dumping and row value loading for `Alambique.Ecto`.

    Maps Ecto primitive and parameterized types to SQLite values bound by
    `Alambique.Sqlite`:

      * `:id`, `:integer` - SQLite `INTEGER`
      * `:float` - SQLite `REAL` (integers loaded as floats)
      * `:string` - SQLite `TEXT`
      * `:binary` - SQLite `BLOB` (`{:blob, binary}` on bind, `binary` on load)
      * `:boolean` - `0` / `1` <-> `false` / `true`
      * `:utc_datetime`, `:utc_datetime_usec` - ISO-8601 UTC `TEXT`
      * `:naive_datetime`, `:naive_datetime_usec` - ISO-8601 `TEXT`
      * `:date` - ISO-8601 `YYYY-MM-DD` `TEXT`
      * `:map`, `{:map, _}`, `{:array, _}` - JSON `TEXT` via `Jason`
      * `:binary_id`, `Ecto.UUID` - canonical 36-character UUID `TEXT`
        (also loads 16-byte raw binary UUIDs)
      * custom `Ecto.Type` and parameterized types (such as `Ecto.Enum`)
    """

    @type sqlite_param :: integer | float | String.t() | {:blob, binary} | nil

    @doc "Encodes an Elixir value into a parameter suitable for `Alambique.Sqlite`."
    @spec dump(term, term) :: {:ok, sqlite_param} | :error
    def dump(_type, nil), do: {:ok, nil}
    def dump(type, value) when type in [:id, :integer] and is_integer(value), do: {:ok, value}
    def dump(:float, value) when is_float(value), do: {:ok, value}
    def dump(:float, value) when is_integer(value), do: {:ok, value / 1}
    def dump(:string, value) when is_binary(value), do: {:ok, value}
    def dump(:binary, value) when is_binary(value), do: {:ok, {:blob, value}}
    def dump(:boolean, true), do: {:ok, 1}
    def dump(:boolean, false), do: {:ok, 0}
    def dump(:utc_datetime, %DateTime{} = dt), do: {:ok, format_utc(dt, :second)}
    def dump(:utc_datetime_usec, %DateTime{} = dt), do: {:ok, format_utc(dt, :microsecond)}

    def dump(:naive_datetime, %NaiveDateTime{} = ndt),
      do: {:ok, ndt |> NaiveDateTime.truncate(:second) |> NaiveDateTime.to_iso8601()}

    def dump(:naive_datetime_usec, %NaiveDateTime{} = ndt),
      do: {:ok, ndt |> NaiveDateTime.truncate(:microsecond) |> NaiveDateTime.to_iso8601()}

    def dump(:date, %Date{} = date), do: {:ok, Date.to_iso8601(date)}
    def dump(:map, value) when is_map(value), do: encode_json(value)
    def dump({:map, _inner}, value) when is_map(value), do: encode_json(value)
    def dump({:array, inner}, value) when is_list(value), do: dump_array(inner, value)
    def dump(type, value) when type in [:binary_id, Ecto.UUID], do: normalize_uuid(value)
    def dump(:any, value), do: dump_any(value)
    def dump(type, value), do: dump_custom(type, value)

    @doc "Decodes a SQLite result value into the target Ecto type."
    @spec load(term, term) :: {:ok, term} | :error
    def load(_type, nil), do: {:ok, nil}
    def load(type, value) when type in [:id, :integer] and is_integer(value), do: {:ok, value}
    def load(:float, value) when is_float(value), do: {:ok, value}
    def load(:float, value) when is_integer(value), do: {:ok, value / 1}
    def load(type, value) when type in [:string, :binary] and is_binary(value), do: {:ok, value}
    def load(:boolean, value) when value in [1, true], do: {:ok, true}
    def load(:boolean, value) when value in [0, false], do: {:ok, false}
    def load(:utc_datetime, value) when is_binary(value), do: parse_utc(value, :second)
    def load(:utc_datetime_usec, value) when is_binary(value), do: parse_utc(value, :microsecond)
    def load(:naive_datetime, value) when is_binary(value), do: parse_naive(value, :second)

    def load(:naive_datetime_usec, value) when is_binary(value),
      do: parse_naive(value, :microsecond)

    def load(:date, value) when is_binary(value), do: parse_date(value)
    def load(:map, value) when is_binary(value), do: load_map(value)
    def load({:map, _inner}, value) when is_binary(value), do: load_map(value)
    def load({:array, inner}, value) when is_binary(value), do: load_array(inner, value)
    def load(type, value) when type in [:binary_id, Ecto.UUID], do: normalize_uuid(value)
    def load(:any, value), do: {:ok, value}
    def load(type, value), do: load_custom(type, value)

    defp dump_any(true), do: {:ok, 1}
    defp dump_any(false), do: {:ok, 0}
    defp dump_any(v) when is_integer(v) or is_float(v) or is_binary(v), do: {:ok, v}
    defp dump_any({:blob, v}) when is_binary(v), do: {:ok, {:blob, v}}
    defp dump_any(%DateTime{} = dt), do: dump(:utc_datetime_usec, dt)
    defp dump_any(%NaiveDateTime{} = ndt), do: dump(:naive_datetime_usec, ndt)
    defp dump_any(%Date{} = date), do: dump(:date, date)
    defp dump_any(v) when is_map(v) or is_list(v), do: encode_json(v)
    defp dump_any(_), do: :error

    defp dump_custom(type, value) do
      if custom_type?(type) do
        with {:ok, inner} <- Ecto.Type.dump(type, value) do
          dump(Ecto.Type.type(type), inner)
        end
      else
        :error
      end
    end

    defp load_custom(type, value) do
      if custom_type?(type) do
        with {:ok, inner} <- load(Ecto.Type.type(type), value) do
          Ecto.Type.load(type, inner)
        end
      else
        :error
      end
    end

    defp custom_type?({:parameterized, _}), do: true
    defp custom_type?({:parameterized, _, _}), do: true

    defp custom_type?(mod) when is_atom(mod) do
      Code.ensure_loaded?(mod) and function_exported?(mod, :type, 0)
    end

    defp custom_type?(_), do: false

    defp format_utc(%DateTime{} = dt, precision) do
      dt
      |> DateTime.to_unix(precision)
      |> DateTime.from_unix!(precision)
      |> DateTime.to_iso8601()
    end

    defp parse_utc(value, precision) do
      case DateTime.from_iso8601(value) do
        {:ok, dt, _offset} -> {:ok, normalize_utc(dt, precision)}
        {:error, _} -> parse_naive_as_utc(value, precision)
      end
    end

    defp parse_naive_as_utc(value, precision) do
      case NaiveDateTime.from_iso8601(value) do
        {:ok, ndt} -> {:ok, ndt |> DateTime.from_naive!("Etc/UTC") |> normalize_utc(precision)}
        {:error, _} -> :error
      end
    end

    defp normalize_utc(dt, precision) do
      dt
      |> DateTime.to_unix(precision)
      |> DateTime.from_unix!(precision)
    end

    defp parse_naive(value, precision) do
      case NaiveDateTime.from_iso8601(value) do
        {:ok, ndt} -> {:ok, NaiveDateTime.truncate(ndt, precision)}
        {:error, _} -> :error
      end
    end

    defp parse_date(value) do
      case Date.from_iso8601(value) do
        {:ok, date} -> {:ok, date}
        {:error, _} -> :error
      end
    end

    defp normalize_uuid(<<_::128>> = raw), do: Ecto.UUID.load(raw)
    defp normalize_uuid(value) when is_binary(value), do: Ecto.UUID.cast(value)
    defp normalize_uuid(_), do: :error

    defp encode_json(value) do
      case Jason.encode(value) do
        {:ok, json} -> {:ok, json}
        {:error, _} -> :error
      end
    end

    defp decode_json(value) do
      case Jason.decode(value) do
        {:ok, decoded} -> {:ok, decoded}
        {:error, _} -> :error
      end
    end

    defp load_map(value) do
      case decode_json(value) do
        {:ok, map} when is_map(map) -> {:ok, map}
        _ -> :error
      end
    end

    defp dump_array(inner, list) do
      with {:ok, items} <- map_ok(list, &dump_json_elem(inner, &1)) do
        encode_json(items)
      end
    end

    defp dump_json_elem(_type, nil), do: {:ok, nil}
    defp dump_json_elem(:boolean, value) when is_boolean(value), do: {:ok, value}
    defp dump_json_elem(:map, value) when is_map(value), do: {:ok, value}

    defp dump_json_elem({:array, sub}, value) when is_list(value),
      do: map_ok(value, &dump_json_elem(sub, &1))

    defp dump_json_elem(type, value), do: dump(type, value)

    defp load_array(inner, value) do
      case decode_json(value) do
        {:ok, list} when is_list(list) -> map_ok(list, &load_json_elem(inner, &1))
        _ -> :error
      end
    end

    defp load_json_elem(_type, nil), do: {:ok, nil}
    defp load_json_elem(:map, value) when is_map(value), do: {:ok, value}

    defp load_json_elem({:array, sub}, value) when is_list(value),
      do: map_ok(value, &load_json_elem(sub, &1))

    defp load_json_elem(type, value), do: load(type, value)

    defp map_ok(list, fun), do: do_map_ok(list, fun, [])

    defp do_map_ok([], _fun, acc), do: {:ok, Enum.reverse(acc)}

    defp do_map_ok([item | rest], fun, acc) do
      case fun.(item) do
        {:ok, val} -> do_map_ok(rest, fun, [val | acc])
        :error -> :error
      end
    end
  end
end
