# The Ecto integration exists only when the optional Ecto dependency is present.
if Code.ensure_loaded?(Ecto) do
  defmodule Alambique.Ecto.SQL do
    @moduledoc """
    Compiles `Ecto.Query` ASTs and CRUD operations into parameterized SQLite
    statements and `Alambique.Ecto.Loader` projection plans.

    Identifiers are double-quoted for SQLite and all values are passed as
    positional `?` parameters. Unsupported query clauses or expressions return
    `{:error, {:unsupported_query, reason}}` or `{:error, {:unsupported_expr, expr}}`.
    """

    alias Alambique.Ecto.{Loader, Types}
    alias Ecto.Query.Tagged

    @comparison_ops %{
      ==: "=",
      !=: "!=",
      <: "<",
      <=: "<=",
      >: ">",
      >=: ">="
    }

    @order_dirs %{
      asc: "ASC",
      desc: "DESC",
      asc_nulls_first: "ASC NULLS FIRST",
      asc_nulls_last: "ASC NULLS LAST",
      desc_nulls_first: "DESC NULLS FIRST",
      desc_nulls_last: "DESC NULLS LAST"
    }

    @doc "Quotes a table or column identifier for SQLite."
    @spec quote_ident(String.t() | atom) :: String.t()
    def quote_ident(name) when is_atom(name), do: quote_ident(Atom.to_string(name))

    def quote_ident(name) when is_binary(name) do
      "\"" <> String.replace(name, "\"", "\"\"") <> "\""
    end

    @doc "Compiles an `Ecto.Queryable` into a parameterized SQLite `SELECT` statement."
    @spec compile_select(Ecto.Queryable.t()) ::
            {:ok, String.t(), [Types.sqlite_param()], Loader.projection()} | {:error, term}
    def compile_select(queryable) do
      query = Ecto.Queryable.to_query(queryable)

      with :ok <- check_supported_clauses(query),
           {:ok, table, schema} <- extract_source(query) do
        compile_query_parts(query, %{table: table, schema: schema})
      end
    end

    @doc "Compiles a primary-key lookup `SELECT` for `schema`."
    @spec compile_get(module, term) ::
            {:ok, String.t(), [Types.sqlite_param()], [atom]} | {:error, term}
    def compile_get(schema, id) when is_atom(schema) do
      case schema.__schema__(:primary_key) do
        [pk] ->
          with {:ok, dumped_id} <- dump_field(schema, pk, id) do
            fields = schema.__schema__(:fields)
            cols = Enum.map_join(fields, ", ", &column_sql(schema, &1))
            table = quote_ident(schema.__schema__(:source))
            pk_col = column_sql(schema, pk)
            sql = "SELECT #{cols} FROM #{table} WHERE #{pk_col} = ? LIMIT 1"
            {:ok, sql, [dumped_id], fields}
          end

        pks ->
          {:error, {:unsupported_primary_key, pks}}
      end
    end

    @doc "Compiles a parameterized `INSERT ... RETURNING ...` statement for `schema`."
    @spec compile_insert(module, [{atom, term}]) ::
            {:ok, String.t(), [Types.sqlite_param()], [atom]} | {:error, term}
    def compile_insert(schema, field_values) when is_atom(schema) and is_list(field_values) do
      with {:ok, cols, params} <- dump_field_pairs(schema, field_values) do
        all_fields = schema.__schema__(:fields)
        table = quote_ident(schema.__schema__(:source))
        returning = Enum.map_join(all_fields, ", ", &column_sql(schema, &1))
        sql = build_insert_sql(table, cols, returning)
        {:ok, sql, params, all_fields}
      end
    end

    @doc "Compiles a parameterized `UPDATE ... SET ... WHERE ... RETURNING ...` statement."
    @spec compile_update(module, [{atom, term}], [{atom, term}]) ::
            {:ok, String.t(), [Types.sqlite_param()], [atom]} | {:error, term}
    def compile_update(schema, changes, pks)
        when is_atom(schema) and is_list(changes) and is_list(pks) do
      with {:ok, set_cols, set_params} <- dump_field_pairs(schema, changes),
           {:ok, pk_cols, pk_params} <- dump_field_pairs(schema, pks) do
        all_fields = schema.__schema__(:fields)
        table = quote_ident(schema.__schema__(:source))
        set_clause = Enum.map_join(set_cols, ", ", &"#{&1} = ?")
        where_clause = Enum.map_join(pk_cols, " AND ", &"#{&1} = ?")
        returning = Enum.map_join(all_fields, ", ", &column_sql(schema, &1))
        sql = "UPDATE #{table} SET #{set_clause} WHERE #{where_clause} RETURNING #{returning}"
        {:ok, sql, set_params ++ pk_params, all_fields}
      end
    end

    @doc "Compiles a parameterized `DELETE FROM ... WHERE ... RETURNING ...` statement."
    @spec compile_delete(module, [{atom, term}]) ::
            {:ok, String.t(), [Types.sqlite_param()]} | {:error, term}
    def compile_delete(schema, pks) when is_atom(schema) and is_list(pks) do
      with {:ok, pk_cols, pk_params} <- dump_field_pairs(schema, pks) do
        table = quote_ident(schema.__schema__(:source))
        where_clause = Enum.map_join(pk_cols, " AND ", &"#{&1} = ?")
        returning = Enum.join(pk_cols, ", ")
        sql = "DELETE FROM #{table} WHERE #{where_clause} RETURNING #{returning}"
        {:ok, sql, pk_params}
      end
    end

    defp build_insert_sql(table, [], returning),
      do: "INSERT INTO #{table} DEFAULT VALUES RETURNING #{returning}"

    defp build_insert_sql(table, cols, returning) do
      col_list = Enum.join(cols, ", ")
      placeholders = Enum.map_join(cols, ", ", fn _ -> "?" end)
      "INSERT INTO #{table} (#{col_list}) VALUES (#{placeholders}) RETURNING #{returning}"
    end

    defp check_supported_clauses(%Ecto.Query{joins: [_ | _]}),
      do: {:error, {:unsupported_query, :joins}}

    defp check_supported_clauses(%Ecto.Query{group_bys: [_ | _]}),
      do: {:error, {:unsupported_query, :group_bys}}

    defp check_supported_clauses(%Ecto.Query{havings: [_ | _]}),
      do: {:error, {:unsupported_query, :havings}}

    defp check_supported_clauses(%Ecto.Query{combinations: [_ | _]}),
      do: {:error, {:unsupported_query, :combinations}}

    defp check_supported_clauses(%Ecto.Query{}), do: :ok

    defp extract_source(%Ecto.Query{from: %{source: {table, schema}}})
         when is_binary(table) and is_atom(schema),
         do: {:ok, table, schema}

    defp extract_source(_), do: {:error, {:unsupported_query, :from}}

    defp compile_query_parts(query, ctx) do
      with {:ok, head_sql, head_params, projection} <- compile_head(query, ctx),
           {:ok, tail_sql, tail_params} <- compile_tail(query, ctx) do
        sql = "#{head_sql} FROM #{quote_ident(ctx.table)}#{tail_sql}"
        {:ok, sql, head_params ++ tail_params, projection}
      end
    end

    defp compile_head(query, ctx) do
      with {:ok, distinct_sql} <- compile_distinct(query.distinct),
           {:ok, select_sql, select_params, projection} <-
             compile_select_clause(query.select, ctx) do
        {:ok, "SELECT #{distinct_sql}#{select_sql}", select_params, projection}
      end
    end

    defp compile_tail(query, ctx) do
      with {:ok, where_sql, where_params} <- compile_wheres(query.wheres, ctx),
           {:ok, order_sql, order_params} <- compile_order_bys(query.order_bys, ctx),
           {:ok, limit_sql, limit_params} <- compile_limit_offset(query.limit, query.offset, ctx) do
        {:ok, where_sql <> order_sql <> limit_sql, where_params ++ order_params ++ limit_params}
      end
    end

    defp compile_distinct(nil), do: {:ok, ""}
    defp compile_distinct(%{expr: false}), do: {:ok, ""}
    defp compile_distinct(%{expr: true}), do: {:ok, "DISTINCT "}
    defp compile_distinct(_), do: {:error, {:unsupported_query, :distinct}}

    defp compile_select_clause(nil, %{schema: nil}),
      do: {:error, {:unsupported_query, :schemaless_select}}

    defp compile_select_clause(nil, %{schema: schema}) do
      fields = schema.__schema__(:fields)
      cols = Enum.map_join(fields, ", ", &column_sql(schema, &1))
      {:ok, cols, [], {:schema, schema, fields}}
    end

    defp compile_select_clause(%{expr: expr, params: params} = select, ctx) do
      state = %{params: params, take: Map.get(select, :take) || %{}, ctx: ctx}

      with {:ok, cols, out_params, projection} <- compile_select_expr(expr, state) do
        {:ok, Enum.join(cols, ", "), out_params, projection}
      end
    end

    defp compile_select_expr({:&, [], [0]}, %{take: take, ctx: ctx}),
      do: compile_binding_select(Map.get(take, 0), ctx)

    defp compile_select_expr({:%{}, [], pairs}, state),
      do: compile_map_select(pairs, state, {[], [], []})

    defp compile_select_expr({:{}, [], elems}, state),
      do: compile_seq_select(elems, state, :tuple)

    defp compile_select_expr({a, b}, state),
      do: compile_seq_select([a, b], state, :tuple)

    defp compile_select_expr(elems, state) when is_list(elems),
      do: compile_seq_select(elems, state, :list)

    defp compile_select_expr(expr, %{params: params, ctx: ctx}) do
      with {:ok, sql, out_params} <- compile_expr(expr, params, ctx, nil) do
        {:ok, [sql], out_params, {:scalar, select_type(expr, params, ctx)}}
      end
    end

    defp compile_binding_select(nil, %{schema: nil}),
      do: {:error, {:unsupported_query, :schemaless_select}}

    defp compile_binding_select(nil, %{schema: schema}) do
      fields = schema.__schema__(:fields)
      {:ok, Enum.map(fields, &column_sql(schema, &1)), [], {:schema, schema, fields}}
    end

    defp compile_binding_select({:struct, fields}, %{schema: schema}) when schema != nil do
      {:ok, Enum.map(fields, &column_sql(schema, &1)), [], {:schema, schema, fields}}
    end

    defp compile_binding_select({:map, fields}, %{schema: schema}) do
      cols = Enum.map(fields, &column_sql(schema, &1))
      pairs = Enum.map(fields, &{&1, {:scalar, field_type(schema, &1)}})
      {:ok, cols, [], {:map, pairs}}
    end

    defp compile_binding_select({:any, fields}, %{schema: nil} = ctx),
      do: compile_binding_select({:map, fields}, ctx)

    defp compile_binding_select({:any, fields}, ctx),
      do: compile_binding_select({:struct, fields}, ctx)

    defp compile_seq_select(elems, state, tag) do
      with {:ok, cols, params, projs} <- compile_seq_items(elems, state, {[], [], []}) do
        {:ok, cols, params, {tag, projs}}
      end
    end

    defp compile_seq_items([], _state, {cols, params, projs}),
      do: {:ok, cols, params, Enum.reverse(projs)}

    defp compile_seq_items([elem | rest], state, {cols, params, projs}) do
      with {:ok, c, p, proj} <- compile_select_expr(elem, state) do
        compile_seq_items(rest, state, {cols ++ c, params ++ p, [proj | projs]})
      end
    end

    defp compile_map_select([], _state, {cols, params, pairs}),
      do: {:ok, cols, params, {:map, Enum.reverse(pairs)}}

    defp compile_map_select([{key, expr} | rest], state, {cols, params, pairs}) do
      with {:ok, c, p, proj} <- compile_select_expr(expr, state) do
        compile_map_select(rest, state, {cols ++ c, params ++ p, [{key, proj} | pairs]})
      end
    end

    defp compile_wheres([], _ctx), do: {:ok, "", []}

    defp compile_wheres([%{expr: expr, params: params} | rest], ctx) do
      with {:ok, first_sql, first_params} <- compile_expr(expr, params, ctx, nil),
           {:ok, full_sql, full_params} <- combine_wheres(rest, first_sql, first_params, ctx) do
        {:ok, " WHERE #{full_sql}", full_params}
      end
    end

    defp combine_wheres([], acc_sql, acc_params, _ctx), do: {:ok, acc_sql, acc_params}

    defp combine_wheres([%{op: op, expr: expr, params: params} | rest], acc_sql, acc_params, ctx) do
      with {:ok, next_sql, next_params} <- compile_expr(expr, params, ctx, nil) do
        combined = "(#{acc_sql}) #{where_op(op)} (#{next_sql})"
        combine_wheres(rest, combined, acc_params ++ next_params, ctx)
      end
    end

    defp where_op(:and), do: "AND"
    defp where_op(:or), do: "OR"

    defp compile_order_bys([], _ctx), do: {:ok, "", []}

    defp compile_order_bys(order_bys, ctx) do
      with {:ok, items, params} <- compile_order_clauses(order_bys, ctx, [], []) do
        {:ok, " ORDER BY " <> Enum.join(items, ", "), params}
      end
    end

    defp compile_order_clauses([], _ctx, items, params), do: {:ok, Enum.reverse(items), params}

    defp compile_order_clauses([%{expr: exprs, params: expr_params} | rest], ctx, items, params) do
      with {:ok, new_items, new_params} <-
             compile_order_items(exprs, expr_params, ctx, items, params) do
        compile_order_clauses(rest, ctx, new_items, new_params)
      end
    end

    defp compile_order_items([], _expr_params, _ctx, items, params), do: {:ok, items, params}

    defp compile_order_items([{dir, ast} | rest], expr_params, ctx, items, params)
         when is_map_key(@order_dirs, dir) do
      with {:ok, sql, p} <- compile_expr(ast, expr_params, ctx, nil) do
        dir_sql = Map.fetch!(@order_dirs, dir)
        compile_order_items(rest, expr_params, ctx, ["#{sql} #{dir_sql}" | items], params ++ p)
      end
    end

    defp compile_order_items([{dir, _ast} | _rest], _expr_params, _ctx, _items, _params),
      do: {:error, {:unsupported_expr, {:order_by, dir}}}

    defp compile_limit_offset(nil, nil, _ctx), do: {:ok, "", []}

    defp compile_limit_offset(%{expr: expr, params: params}, nil, ctx) do
      with {:ok, sql, p} <- compile_expr(expr, params, ctx, :integer) do
        {:ok, " LIMIT #{sql}", p}
      end
    end

    defp compile_limit_offset(nil, %{expr: expr, params: params}, ctx) do
      with {:ok, sql, p} <- compile_expr(expr, params, ctx, :integer) do
        {:ok, " LIMIT -1 OFFSET #{sql}", p}
      end
    end

    defp compile_limit_offset(
           %{expr: l_expr, params: l_params},
           %{expr: o_expr, params: o_params},
           ctx
         ) do
      with {:ok, l_sql, lp} <- compile_expr(l_expr, l_params, ctx, :integer),
           {:ok, o_sql, op} <- compile_expr(o_expr, o_params, ctx, :integer) do
        {:ok, " LIMIT #{l_sql} OFFSET #{o_sql}", lp ++ op}
      end
    end

    defp compile_expr({{:., [], [{:&, [], [0]}, field]}, [], []}, _params, ctx, _hint)
         when is_atom(field) do
      {:ok, column_sql(ctx.schema, field), []}
    end

    defp compile_expr({:^, [], [idx]}, params, ctx, hint) when is_integer(idx) do
      compile_param(idx, params, ctx, hint)
    end

    defp compile_expr(%Tagged{value: inner, type: type}, params, ctx, hint) do
      resolved = resolve_param_type(type, ctx.schema, hint)
      compile_expr(inner, params, ctx, resolved)
    end

    defp compile_expr({:type, [], [inner, type]}, params, ctx, hint) do
      resolved = resolve_param_type(type, ctx.schema, hint)
      compile_expr(inner, params, ctx, resolved)
    end

    defp compile_expr({op, [], [lhs, rhs]}, params, ctx, _hint)
         when is_map_key(@comparison_ops, op) do
      lhs_hint = expr_field_type(rhs, ctx)
      rhs_hint = expr_field_type(lhs, ctx)

      with {:ok, lhs_sql, lhs_params} <- compile_expr(lhs, params, ctx, lhs_hint),
           {:ok, rhs_sql, rhs_params} <- compile_expr(rhs, params, ctx, rhs_hint) do
        sql_op = Map.fetch!(@comparison_ops, op)
        {:ok, "(#{lhs_sql} #{sql_op} #{rhs_sql})", lhs_params ++ rhs_params}
      end
    end

    defp compile_expr({:and, [], [lhs, rhs]}, params, ctx, _hint) do
      compile_binary_logical("AND", lhs, rhs, params, ctx)
    end

    defp compile_expr({:or, [], [lhs, rhs]}, params, ctx, _hint) do
      compile_binary_logical("OR", lhs, rhs, params, ctx)
    end

    defp compile_expr({:not, [], [{:is_nil, [], [arg]}]}, params, ctx, _hint) do
      with {:ok, sql, p} <- compile_expr(arg, params, ctx, nil) do
        {:ok, "(#{sql} IS NOT NULL)", p}
      end
    end

    defp compile_expr({:not, [], [arg]}, params, ctx, _hint) do
      with {:ok, sql, p} <- compile_expr(arg, params, ctx, nil) do
        {:ok, "(NOT (#{sql}))", p}
      end
    end

    defp compile_expr({:is_nil, [], [arg]}, params, ctx, _hint) do
      with {:ok, sql, p} <- compile_expr(arg, params, ctx, nil) do
        {:ok, "(#{sql} IS NULL)", p}
      end
    end

    defp compile_expr({:in, [], [lhs, rhs]}, params, ctx, _hint) do
      compile_in(lhs, rhs, params, ctx)
    end

    defp compile_expr({:like, [], [lhs, rhs]}, params, ctx, _hint) do
      with {:ok, lhs_sql, lhs_params} <- compile_expr(lhs, params, ctx, nil),
           {:ok, rhs_sql, rhs_params} <- compile_expr(rhs, params, ctx, :string) do
        {:ok, "(#{lhs_sql} LIKE #{rhs_sql})", lhs_params ++ rhs_params}
      end
    end

    defp compile_expr({:ilike, [], [lhs, rhs]}, params, ctx, _hint) do
      with {:ok, lhs_sql, lhs_params} <- compile_expr(lhs, params, ctx, nil),
           {:ok, rhs_sql, rhs_params} <- compile_expr(rhs, params, ctx, :string) do
        {:ok, "(LOWER(#{lhs_sql}) LIKE LOWER(#{rhs_sql}))", lhs_params ++ rhs_params}
      end
    end

    defp compile_expr({:count, [], []}, _params, _ctx, _hint), do: {:ok, "COUNT(*)", []}

    defp compile_expr({:count, [], [arg]}, params, ctx, _hint) do
      with {:ok, sql, p} <- compile_expr(arg, params, ctx, nil) do
        {:ok, "COUNT(#{sql})", p}
      end
    end

    defp compile_expr({:count, [], [arg, :distinct]}, params, ctx, _hint) do
      with {:ok, sql, p} <- compile_expr(arg, params, ctx, nil) do
        {:ok, "COUNT(DISTINCT #{sql})", p}
      end
    end

    defp compile_expr(nil, _params, _ctx, _hint), do: {:ok, "NULL", []}

    defp compile_expr(val, _params, _ctx, hint)
         when is_boolean(val) or is_integer(val) or is_float(val) or is_binary(val) do
      dump_param(hint || :any, val)
    end

    defp compile_expr(val, _params, _ctx, hint) when is_atom(val) and not is_nil(hint) do
      dump_param(hint, val)
    end

    defp compile_expr(other, _params, _ctx, _hint), do: {:error, {:unsupported_expr, other}}

    defp compile_binary_logical(op, lhs, rhs, params, ctx) do
      with {:ok, lhs_sql, lhs_params} <- compile_expr(lhs, params, ctx, nil),
           {:ok, rhs_sql, rhs_params} <- compile_expr(rhs, params, ctx, nil) do
        {:ok, "(#{lhs_sql} #{op} #{rhs_sql})", lhs_params ++ rhs_params}
      end
    end

    defp compile_in(lhs, {:^, [], [idx]}, params, ctx) when is_integer(idx) do
      lhs_hint = expr_field_type(lhs, ctx)

      with {:ok, lhs_sql, lhs_params} <- compile_expr(lhs, params, ctx, nil),
           {:ok, {values, param_type}} <- fetch_param(params, idx) do
        compile_in_values(lhs_sql, lhs_params, values, param_type, lhs_hint, ctx.schema)
      end
    end

    defp compile_in(lhs, %Tagged{value: values, type: param_type}, params, ctx)
         when is_list(values) do
      lhs_hint = expr_field_type(lhs, ctx)

      with {:ok, lhs_sql, lhs_params} <- compile_expr(lhs, params, ctx, nil) do
        compile_in_values(lhs_sql, lhs_params, values, param_type, lhs_hint, ctx.schema)
      end
    end

    defp compile_in(_lhs, [], _params, _ctx), do: {:ok, "0 = 1", []}

    defp compile_in(lhs, list, params, ctx) when is_list(list) do
      lhs_hint = expr_field_type(lhs, ctx)

      with {:ok, lhs_sql, lhs_params} <- compile_expr(lhs, params, ctx, nil),
           {:ok, elem_sqls, elem_params} <- compile_in_list(list, params, ctx, lhs_hint) do
        {:ok, "(#{lhs_sql} IN (#{Enum.join(elem_sqls, ", ")}))", lhs_params ++ elem_params}
      end
    end

    defp compile_in(_lhs, rhs, _params, _ctx), do: {:error, {:unsupported_expr, {:in, rhs}}}

    defp compile_in_values(_lhs_sql, _lhs_params, [], _param_type, _hint, _schema),
      do: {:ok, "0 = 1", []}

    defp compile_in_values(lhs_sql, lhs_params, values, param_type, hint, schema)
         when is_list(values) do
      elem_type = resolve_in_elem_type(param_type, schema, hint)

      with {:ok, dumped} <- dump_list(values, elem_type, []) do
        placeholders = Enum.map_join(dumped, ", ", fn _ -> "?" end)
        {:ok, "(#{lhs_sql} IN (#{placeholders}))", lhs_params ++ dumped}
      end
    end

    defp compile_in_values(_lhs_sql, _lhs_params, values, _param_type, _hint, _schema),
      do: {:error, {:invalid_in_param, values}}

    defp compile_in_list(list, params, ctx, hint) do
      do_compile_in_list(list, params, ctx, hint, [], [])
    end

    defp do_compile_in_list([], _params, _ctx, _hint, sqls, acc_params),
      do: {:ok, Enum.reverse(sqls), acc_params}

    defp do_compile_in_list([el | rest], params, ctx, hint, sqls, acc_params) do
      with {:ok, sql, p} <- compile_expr(el, params, ctx, hint) do
        do_compile_in_list(rest, params, ctx, hint, [sql | sqls], acc_params ++ p)
      end
    end

    defp compile_param(idx, params, ctx, hint) do
      with {:ok, {value, param_type}} <- fetch_param(params, idx) do
        type = resolve_param_type(param_type, ctx.schema, hint)
        dump_param(type, value)
      end
    end

    defp fetch_param(params, idx) do
      case Enum.fetch(params, idx) do
        {:ok, {_value, _param_type} = entry} -> {:ok, entry}
        {:ok, other} -> {:error, {:invalid_param, idx, other}}
        :error -> {:error, {:missing_param, idx}}
      end
    end

    defp dump_param(type, value) do
      case Types.dump(type, value) do
        {:ok, dumped} -> {:ok, "?", [dumped]}
        :error -> {:error, {:dump_error, type, value}}
      end
    end

    defp dump_list([], _type, acc), do: {:ok, Enum.reverse(acc)}

    defp dump_list([val | rest], type, acc) do
      case Types.dump(type, val) do
        {:ok, dumped} -> dump_list(rest, type, [dumped | acc])
        :error -> {:error, {:dump_error, type, val}}
      end
    end

    defp dump_field(schema, field, value) do
      type = field_type(schema, field)

      case Types.dump(type, value) do
        {:ok, dumped} -> {:ok, dumped}
        :error -> {:error, {:dump_error, field, type, value}}
      end
    end

    defp dump_field_pairs(schema, pairs), do: do_dump_field_pairs(schema, pairs, [], [])

    defp do_dump_field_pairs(_schema, [], cols, params),
      do: {:ok, Enum.reverse(cols), Enum.reverse(params)}

    defp do_dump_field_pairs(schema, [{field, value} | rest], cols, params) do
      with {:ok, dumped} <- dump_field(schema, field, value) do
        do_dump_field_pairs(schema, rest, [column_sql(schema, field) | cols], [dumped | params])
      end
    end

    defp resolve_in_elem_type({:array, inner}, schema, hint),
      do: resolve_param_type(inner, schema, hint)

    defp resolve_in_elem_type({:in, inner}, schema, hint),
      do: resolve_param_type(inner, schema, hint)

    defp resolve_in_elem_type(type, schema, hint),
      do: resolve_param_type(type, schema, hint)

    defp resolve_param_type({0, field}, schema, _hint) when is_atom(field),
      do: field_type(schema, field)

    defp resolve_param_type({:in, inner}, schema, hint),
      do: resolve_param_type(inner, schema, hint)

    defp resolve_param_type(type, _schema, hint) when type in [nil, :any],
      do: hint || :any

    defp resolve_param_type(type, _schema, _hint), do: type

    defp expr_field_type({{:., [], [{:&, [], [0]}, field]}, [], []}, %{schema: schema})
         when is_atom(field) and not is_nil(schema),
         do: field_type(schema, field)

    defp expr_field_type(_expr, _ctx), do: nil

    defp select_type({{:., [], [{:&, [], [0]}, field]}, [], []}, _params, %{schema: schema})
         when is_atom(field),
         do: field_type(schema, field)

    defp select_type({:count, [], _args}, _params, _ctx), do: :integer

    defp select_type(%Tagged{type: type}, _params, %{schema: schema}),
      do: resolve_param_type(type, schema, :any)

    defp select_type({:type, [], [_inner, type]}, _params, %{schema: schema}),
      do: resolve_param_type(type, schema, :any)

    defp select_type({:^, [], [idx]}, params, %{schema: schema}) when is_integer(idx) do
      case Enum.fetch(params, idx) do
        {:ok, {_val, param_type}} -> resolve_param_type(param_type, schema, :any)
        :error -> :any
      end
    end

    defp select_type(val, _params, _ctx) when is_boolean(val), do: :boolean
    defp select_type(val, _params, _ctx) when is_integer(val), do: :integer
    defp select_type(val, _params, _ctx) when is_float(val), do: :float
    defp select_type(val, _params, _ctx) when is_binary(val), do: :string
    defp select_type(_expr, _params, _ctx), do: :any

    defp field_type(nil, _field), do: :any
    defp field_type(schema, field), do: schema.__schema__(:type, field) || :any

    defp column_sql(nil, field), do: quote_ident(field)

    defp column_sql(schema, field),
      do: quote_ident(schema.__schema__(:field_source, field) || field)
  end
end
