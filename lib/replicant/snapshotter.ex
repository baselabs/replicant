# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.Snapshotter do
  @moduledoc """
  Coordinates point-in-time snapshot reads and delivers table-scoped batches to
  the sink. Each reader imports the snapshot exported by the durable slot. The
  replication connection stays idle to keep that export valid until handoff.

  Discovery validates all projections before readers start. Readers scan one
  table at a time, largest first, and wait for the coordinator to acknowledge
  each batch before fetching again. The coordinator calls the sink serially.
  Each reader has at most 1,000 rows in flight, for up to `readers * 1_000` rows
  across the readers. The bound counts rows, independent of their byte size.

  Both snapshot modes project only published columns, in physical column order:
  pgoutput uses `pg_publication_tables.attnames` on PostgreSQL 15+, pglogical uses
  `set_att_list`. Both modes apply
  server row filters too: pgoutput ORs INSERT predicates (an unfiltered INSERT
  publication wins);
  pglogical ANDs its non-NULL set filters, matching its 2.4.8 output plugin. Conflicting lists
  halt `:snapshot_column_list_conflict` before any snapshot row is read or delivered.

  ## Value-free boundary (Critical Rule 1)
  A Postgrex query/cursor fault — raised OR returned — can embed row/column values in its
  message. Every fault is scrubbed to a value-free `%Replicant.Error{reason:
  :snapshot_failed}` (only a structural module name kept) before the Connection is told.
  After every reader closes its transaction, it sends the consistent point
  with its PID and attempt reference. Failure messages carry the same identity.
  The coordinator is linked to the replication connection, and readers are
  linked to the coordinator. Pipeline teardown also ends their work.

  ## Source-side cost
  Long-running repeatable read transactions pin `xmin` and can delay VACUUM.
  A slow sink extends that window through batch backpressure.
  """

  alias Replicant.{Casting.Types, Change, Decoder.OidDatabase, Error, QueryBuilder, Telemetry}

  # Cursor page size — bounds memory (Postgrex.stream FETCHes `max_rows` at a time).
  @batch 1000

  @type args :: %{
          required(:snapshot_name) => String.t(),
          required(:attempt) => reference(),
          required(:consistent_point) => Replicant.lsn(),
          required(:connection) => keyword(),
          required(:publication) => [String.t()] | nil,
          required(:sink) => module(),
          required(:reply_to) => pid(),
          optional(:readers) => pos_integer(),
          optional(:mode) => :sink_owned | :lib,
          optional(:tables) => [{String.t(), String.t()}] | nil,
          optional(:replication_sets) => [String.t()] | nil,
          required(:server_version_num) => non_neg_integer()
        }

  @doc "Spawn + LINK the snapshotter to the caller (the Connection) so it is torn down with the pipeline. Returns the pid."
  @spec start(args()) :: pid()
  def start(args), do: spawn_link(__MODULE__, :run, [args])

  @doc false
  @spec run(args()) :: :ok
  def run(%{reply_to: reply_to, consistent_point: cp, attempt: attempt} = args) do
    Telemetry.event([:replicant, :snapshot, :started], %{}, %{commit_lsn: cp})

    case value_free(fn -> snapshot(args) end) do
      {:ok, lsn} ->
        send(reply_to, {:snapshot_done, self(), attempt, lsn})

      {:error, %Error{} = e} ->
        Telemetry.event([:replicant, :snapshot, :failed], %{}, error_metadata(e))
        send(reply_to, {:snapshot_failed, self(), attempt, e})
    end

    :ok
  end

  # Scrub faults before an error crosses the reader or coordinator boundary.
  defp value_free(fun) do
    fun.()
  rescue
    e -> {:error, snapshot_error(e)}
  catch
    _kind, _reason -> {:error, %Error{reason: :snapshot_failed}}
  end

  defp snapshot(args) do
    start_mono = System.monotonic_time(:millisecond)

    with {:ok, sql} <- QueryBuilder.set_transaction_snapshot(args.snapshot_name),
         {:ok, tables} <-
           with_imported_snapshot(args.connection, sql, &discover_tables(&1, args)),
         {:ok, total} <- read_tables(tables, args, sql) do
      mode = Map.get(args, :mode, :sink_owned)
      complete(args.sink, args.consistent_point, total, start_mono, mode)
    else
      {:error, %Error{} = error} -> {:error, error}
      {:error, reason} -> {:error, snapshot_error(reason)}
    end
  end

  defp with_imported_snapshot(conn_opts, sql, fun) do
    # Each importer owns an unnamed pool with one connection. Source routing,
    # authentication, and session parameters still come from the caller.
    opts = conn_opts |> Keyword.delete(:name) |> Keyword.put(:pool_size, 1)
    {:ok, db} = Postgrex.start_link(opts)

    try do
      result =
        Postgrex.transaction(
          db,
          fn conn ->
            Postgrex.query!(conn, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY", [])
            Postgrex.query!(conn, sql, [])
            fun.(conn)
          end,
          timeout: :infinity
        )

      case result do
        {:ok, value} -> {:ok, value}
        {:error, reason} -> {:error, snapshot_error(reason)}
      end
    after
      GenServer.stop(db)
    end
  end

  defp discover_tables(conn, args) do
    tables = table_columns(conn, args)
    names = Enum.map(tables, fn [_, _, qualified | _] -> qualified end)

    # Total size reflects current storage even before ANALYZE updates relpages. It
    # includes TOAST and indexes, and sums the leaves of a partitioned table, whose
    # root stores nothing itself. Qualified names are catalog-quoted and passed as data.
    sql = """
    SELECT qualified,
           COALESCE((SELECT sum(pg_total_relation_size(tree.relid))
                     FROM pg_partition_tree(qualified::regclass) AS tree), 0)::bigint
    FROM unnest($1::text[]) AS names(qualified)
    """

    %Postgrex.Result{rows: rows} = Postgrex.query!(conn, sql, [names])
    sizes = Map.new(rows, fn [qualified, bytes] -> {qualified, bytes} end)
    order_tables(tables, sizes)
  end

  @doc false
  @spec order_tables([[term()]], %{String.t() => non_neg_integer()}) :: [[term()]]
  def order_tables(tables, sizes) do
    Enum.sort_by(tables, fn [_, _, qualified | _] ->
      {-Map.fetch!(sizes, qualified), qualified}
    end)
  end

  defp read_tables([], _args, _sql), do: {:ok, 0}

  defp read_tables(tables, args, sql) do
    coordinator = self()
    attempt = args.attempt
    conn_opts = args.connection
    reader_count = Map.get(args, :readers, 1)

    readers =
      Map.new(1..reader_count, fn _ ->
        read = fn -> read_snapshot(conn_opts, sql, coordinator, attempt) end
        :erlang.spawn_opt(read, [:link, :monitor])
      end)

    sink = {args.sink, args.consistent_point}

    case value_free(fn -> collect_batches(tables, readers, attempt, sink, 0) end) do
      {:ok, _total} = done ->
        done

      {:error, _error} = failed ->
        stop_readers(readers)
        failed
    end
  end

  # Leave exit trapping off during delivery so exporter teardown interrupts a
  # blocked sink. Once only cleanup remains, stop readers with their links intact
  # so a coordinator kill can still reach every reader.
  defp stop_readers(readers) do
    Process.flag(:trap_exit, true)

    stopping =
      Enum.map(readers, fn {pid, ref} ->
        Process.demonitor(ref, [:flush])
        stopped = Process.monitor(pid)
        Process.exit(pid, :shutdown)
        stopped
      end)

    Enum.each(stopping, fn ref ->
      receive do
        {:DOWN, ^ref, :process, _, _} -> :ok
      end
    end)
  end

  defp read_snapshot(conn_opts, sql, coordinator, attempt) do
    result =
      value_free(fn ->
        with_imported_snapshot(conn_opts, sql, &read_next_table(&1, coordinator, attempt))
      end)

    case result do
      {:ok, :done} -> :ok
      {:error, error} -> send(coordinator, {:snapshot_reader, attempt, self(), {:error, error}})
    end
  end

  defp read_next_table(conn, coordinator, attempt) do
    send(coordinator, {:snapshot_reader, attempt, self(), :ready})

    receive do
      {:snapshot_table, ^attempt, table} ->
        copy_table(conn, table, &send_batch(coordinator, attempt, &1, &2, &3))
        read_next_table(conn, coordinator, attempt)

      {:snapshot_finish, ^attempt} ->
        :done
    end
  end

  defp send_batch(coordinator, attempt, changes, table, first?) do
    send(coordinator, {:snapshot_reader, attempt, self(), {changes, table, first?}})

    receive do
      {:snapshot_ack, ^attempt} -> :ok
    end
  end

  @doc false
  @spec collect_batches(
          [[term()]],
          %{pid() => reference()},
          reference(),
          {module(), Replicant.lsn()},
          non_neg_integer()
        ) :: {:ok, non_neg_integer()} | {:error, Error.t()}
  def collect_batches([], readers, _attempt, _sink, total) when map_size(readers) == 0,
    do: {:ok, total}

  def collect_batches(tables, readers, attempt, sink, total) do
    receive do
      {:snapshot_reader, ^attempt, pid, :ready} when is_map_key(readers, pid) ->
        remaining = assign_table(pid, attempt, tables)
        collect_batches(remaining, readers, attempt, sink, total)

      {:snapshot_reader, ^attempt, pid, {changes, table, first?}} when is_map_key(readers, pid) ->
        with :ok <- dispatch_batch(sink, changes, table, first?) do
          send(pid, {:snapshot_ack, attempt})
          collect_batches(tables, readers, attempt, sink, total + length(changes))
        end

      {:snapshot_reader, ^attempt, pid, {:error, error}} when is_map_key(readers, pid) ->
        {:error, error}

      {:snapshot_reader, _, _, _} ->
        collect_batches(tables, readers, attempt, sink, total)

      {:DOWN, ref, :process, pid, :normal} when :erlang.map_get(pid, readers) == ref ->
        collect_batches(tables, Map.delete(readers, pid), attempt, sink, total)

      # Links normally take the coordinator down with a failed reader. A sink that
      # traps exits turns that signal into a message, so fail here instead of waiting.
      {:DOWN, ref, :process, pid, _reason} when :erlang.map_get(pid, readers) == ref ->
        {:error, %Error{reason: :snapshot_failed}}
    end
  end

  defp assign_table(pid, attempt, [table | rest]) do
    send(pid, {:snapshot_table, attempt, table})
    rest
  end

  defp assign_table(pid, attempt, []) do
    send(pid, {:snapshot_finish, attempt})
    []
  end

  @doc false
  @spec table_columns(Postgrex.conn(), map()) :: [[term()]]
  def table_columns(db, args) do
    {sql, params} = columns_query(args)
    db |> Postgrex.query!(sql, params) |> Map.fetch!(:rows) |> validate_columns!()
  end

  @doc false
  @spec validate_columns!([[term()]]) :: [[term()]]
  def validate_columns!(rows) do
    # The query emits one row per distinct effective projection. Validate the WHOLE
    # result before a snapshot scan or sink delivery. Never union lists.
    _seen =
      Enum.reduce(rows, MapSet.new(), fn [_, _, qualified, raw, _, _, _], seen ->
        if is_nil(raw),
          do: raise(Error, reason: :snapshot_no_publishable_columns, table: qualified)

        if MapSet.member?(seen, qualified),
          do: raise(Error, reason: :snapshot_column_list_conflict)

        MapSet.put(seen, qualified)
      end)

    rows
  end

  @doc false
  @spec columns_query(map()) :: {String.t(), list()}
  def columns_query(args) do
    version = Map.get(args, :server_version_num)

    unless Replicant.supported_server_version?(version),
      do: raise(Error, reason: :snapshot_failed)

    case Map.get(args, :tables) do
      nil ->
        {QueryBuilder.table_columns(version), [args.publication]}

      tables ->
        sets = Map.get(args, :replication_sets)

        case QueryBuilder.table_columns_for(tables, sets, version) do
          {:ok, sql} -> {sql, [sets]}
          {:error, reason} -> raise Error, reason: reason
        end
    end
  end

  defp copy_table(
         conn,
         [schema, table, qualified, col_raw, col_quoted, col_type_oids, row_filter],
         deliver
       ) do
    tbl = %{
      schema: schema,
      table: table,
      qualified_display: "#{schema}.#{table}",
      col_raw: col_raw,
      type_names: Enum.map(col_type_oids, &OidDatabase.name_for_type_id/1)
    }

    sql = QueryBuilder.keyless_scan(qualified, col_quoted, row_filter)
    scan_table(conn, tbl, sql, deliver)
  end

  # Every column is projected as `<col>::text AS <col>` (the `sql` from
  # `QueryBuilder.keyless_scan/2`) and each value is cast through the SAME
  # `Casting.Types.cast_record/2` path the stream uses, so the v1 snapshot and the stream
  # deliver byte-identical `%Change{}.record` values for every type (spec §2 convergence —
  # the F1 fix back-ported from the incremental reader; previously `SELECT *` shipped
  # Postgrex's native decode, e.g. NaiveDateTime for a `timestamp` where the stream casts
  # DateTime). `col_quoted` is server-quoted (`table_columns/2`'s `quote_ident`), never raw
  # — Critical Rule 2 (the `format('%I')` precedent), so the projection is injection-safe.
  defp scan_table(conn, tbl, sql, deliver) do
    stream = Postgrex.stream(conn, sql, [], max_rows: @batch)
    count = deliver_rows(stream, tbl, deliver)

    Telemetry.event([:replicant, :snapshot, :table_completed], %{}, %{
      table: tbl.qualified_display,
      change_count: count
    })
  end

  @doc false
  @spec deliver_rows(Enumerable.t(), map(), ([Change.t()], String.t(), boolean() -> :ok)) ::
          non_neg_integer()
  def deliver_rows(stream, tbl, deliver) do
    count =
      Enum.reduce(stream, 0, fn
        %Postgrex.Result{rows: []}, count ->
          count

        %Postgrex.Result{rows: rows}, count ->
          changes =
            Enum.map(rows, &build_change(tbl.schema, tbl.table, tbl.col_raw, tbl.type_names, &1))

          deliver.(changes, tbl.qualified_display, count == 0)
          count + length(rows)
      end)

    if count == 0, do: deliver.([], tbl.qualified_display, true)
    count
  end

  defp dispatch_batch({sink, cp}, changes, table, first?) do
    ctx = %{snapshot_lsn: cp, table: table, first_for_table?: first?}

    case sink.handle_snapshot(changes, ctx) do
      :ok -> :ok
      {:error, _reason} -> {:error, %Error{reason: :snapshot_failed}}
    end
  end

  # The handoff commit. Ack the KNOWN consistent point (never a value the sink returns —
  # spec §14.20 discipline), scrubbing any fault. `total` is the snapshot's total row
  # count; `start_mono` seeds the duration measurement.
  #
  # Sink-owned: the sink's handle_snapshot_complete/1 is the durable handoff. Lib mode:
  # the sink does NOT own the checkpoint — return {:ok, cp} and let the Connection write
  # the store handoff on snapshot completion (ordered before streaming; fault → halt →
  # whole re-run, since the store checkpoint stays nil until then).
  defp complete(sink, cp, total, start_mono, :sink_owned) do
    case sink.handle_snapshot_complete(cp) do
      {:ok, lsn} when is_integer(lsn) -> complete_ok(cp, total, start_mono)
      _other -> {:error, %Error{reason: :snapshot_failed}}
    end
  rescue
    e -> {:error, snapshot_error(e)}
  catch
    _kind, _reason -> {:error, %Error{reason: :snapshot_failed}}
  end

  defp complete(_sink, cp, total, start_mono, :lib), do: complete_ok(cp, total, start_mono)

  defp complete_ok(cp, total, start_mono) do
    duration = System.monotonic_time(:millisecond) - start_mono

    Telemetry.event([:replicant, :snapshot, :completed], %{duration: duration}, %{
      commit_lsn: cp,
      change_count: total
    })

    {:ok, cp}
  end

  # Test-only seam (connection_test.exs drives the completion path directly). Lives in lib, NOT
  # test/support, because complete/5 is `defp`: relocation would force either widening the public
  # API (making complete/5 public) or duplicating the completion + telemetry logic in test code.
  # `@doc false` keeps it out of HexDocs; it is never called by library code. Do NOT move it.
  @doc false
  @spec complete_for_test(module(), Replicant.lsn(), :sink_owned | :lib) ::
          {:ok, Replicant.lsn()} | {:error, term()}
  def complete_for_test(sink, cp, mode),
    do: complete(sink, cp, 0, System.monotonic_time(:millisecond), mode)

  @doc false
  @spec build_change(String.t(), String.t(), [String.t()], [term()], [binary() | nil]) ::
          Change.t()
  def build_change(schema, table, col_names, type_names, text_values) do
    record =
      Enum.zip_with([col_names, type_names, text_values], fn [name, type, value] ->
        {name, cast_value(value, type)}
      end)
      |> Map.new()

    %Change{op: :snapshot, schema: schema, table: table, record: record, commit_lsn: nil}
  end

  # Cast one `<col>::text` value to its Elixir term, mirroring the incremental reader's
  # `cast_value/2` and the stream's cast path: NULL stays nil; a text value routes through
  # the shared `Casting.Types.cast_record/2` (`type` is the pgoutput type name, or an
  # integer OID for an unmapped type — `cast_record/2`'s fallback returns the raw text,
  # matching the stream). No other input shape reaches here: the `::text` projection yields
  # only binaries and NULLs.
  defp cast_value(nil, _type), do: nil
  defp cast_value(value, type) when is_binary(value), do: Types.cast_record(value, type)

  @doc false
  @spec error_metadata(Error.t()) :: map()
  def error_metadata(%Error{reason: :snapshot_no_publishable_columns, table: table}),
    do: %{reason: :snapshot_no_publishable_columns, table: table}

  def error_metadata(%Error{reason: reason}), do: %{reason: reason}

  @doc false
  @spec snapshot_error(term()) :: Error.t()
  def snapshot_error(%Error{reason: reason})
      when reason in [:snapshot_column_list_conflict, :invalid_identifier],
      do: %Error{reason: reason}

  def snapshot_error(%Error{reason: :snapshot_no_publishable_columns, table: table}),
    do: %Error{reason: :snapshot_no_publishable_columns, table: table}

  def snapshot_error(%{__struct__: mod}),
    do: %Error{reason: :snapshot_failed, shape: inspect(mod)}

  def snapshot_error(_other), do: %Error{reason: :snapshot_failed}
end
