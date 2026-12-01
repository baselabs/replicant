# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.Snapshotter do
  @moduledoc """
  Reads a consistent snapshot of the publication's tables (spec §4) on its own normal
  Postgrex connection, at the LSN a durable slot exported via `EXPORT_SNAPSHOT`, and
  pushes the rows to the sink as `%Change{op: :snapshot}` batches — then durably sets the
  sink checkpoint to the snapshot's consistent point (the handoff commit). Spawned and
  LINKED to `Replicant.Connection`, which holds the exported snapshot valid by staying
  idle (proven safe past `wal_sender_timeout`, spec §11). The link binds the snapshotter's
  lifetime to the pipeline: a Connection/pipeline teardown mid-snapshot tears the
  snapshotter down with it, so an orphan can never mutate the sink after the pipeline is
  gone. Graceful completion exits `:normal` (which never propagates over the link), so the
  `{:snapshot_done, lsn}` / `{:snapshot_failed, err}` messages still drive the handoff.

  Both snapshot modes project only published columns, in physical column order:
  pgoutput uses `pg_publication_tables.attnames` on PostgreSQL 15+, pglogical uses
  `set_att_list`. Both readers apply
  server row filters too: pgoutput ORs INSERT predicates (an unfiltered INSERT
  publication wins);
  pglogical ANDs its non-NULL set filters, matching its 2.4.8 output plugin. Conflicting lists
  halt `:snapshot_column_list_conflict` before any snapshot row is read or delivered.

  ## Value-free boundary (Critical Rule 1)
  A Postgrex query/cursor fault — raised OR returned — can embed row/column values in its
  message. Every fault is scrubbed to a value-free `%Replicant.Error{reason:
  :snapshot_failed}` (only a structural module name kept) before the Connection is told.
  On success it sends `{:snapshot_done, consistent_point}`; on any fault
  `{:snapshot_failed, %Error{}}`. It reads on a SEPARATE connection, so it never blocks
  the Connection's keepalive path.

  ## Source-side cost
  The consistent-snapshot read holds a single long-running `REPEATABLE READ` transaction
  open for the whole backfill (a slow sink extends it), which pins `xmin` on the source
  and defers VACUUM there until the snapshot completes.
  """

  alias Replicant.{Casting.Types, Change, Decoder.OidDatabase, Error, QueryBuilder, Telemetry}

  # Cursor page size — bounds memory (Postgrex.stream FETCHes `max_rows` at a time).
  @batch 1000

  @type args :: %{
          required(:snapshot_name) => String.t(),
          required(:consistent_point) => Replicant.lsn(),
          required(:connection) => keyword(),
          required(:publication) => [String.t()],
          required(:sink) => module(),
          required(:reply_to) => pid(),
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
  def run(%{reply_to: reply_to, consistent_point: cp} = args) do
    Telemetry.event([:replicant, :snapshot, :started], %{}, %{commit_lsn: cp})

    case snapshot(args) do
      {:ok, lsn} ->
        send(reply_to, {:snapshot_done, lsn})

      {:error, %Error{} = e} ->
        Telemetry.event([:replicant, :snapshot, :failed], %{}, error_metadata(e))
        send(reply_to, {:snapshot_failed, e})
    end

    :ok
  end

  # The whole snapshot runs inside the value-free boundary (scrub raises AND catches).
  defp snapshot(args) do
    do_snapshot(args)
  rescue
    e -> {:error, snapshot_error(e)}
  catch
    _kind, _reason -> {:error, %Error{reason: :snapshot_failed}}
  end

  defp do_snapshot(%{snapshot_name: name} = args) do
    start_mono = System.monotonic_time(:millisecond)
    mode = Map.get(args, :mode, :sink_owned)

    case QueryBuilder.set_transaction_snapshot(name) do
      {:ok, set_snapshot_sql} ->
        run_snapshot_txn(
          args,
          set_snapshot_sql,
          start_mono,
          mode
        )

      {:error, reason} ->
        {:error, snapshot_error(reason)}
    end
  end

  defp run_snapshot_txn(
         %{connection: conn_opts, sink: sink, consistent_point: cp} = args,
         set_snapshot_sql,
         start_mono,
         mode
       ) do
    # Library control opts win (Keyword.merge, second wins): this reader issues strictly
    # serial queries on a single pooled conn (parity with the store + connection merges).
    {:ok, db} = Postgrex.start_link(Keyword.merge(conn_opts, pool_size: 1))

    try do
      result =
        Postgrex.transaction(
          db,
          fn c ->
            Postgrex.query!(c, "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", [])
            Postgrex.query!(c, set_snapshot_sql, [])

            # One row per snapshot table: [schema, table, qualified, col_raw,
            # col_quoted, col_type_oids, row_filter]. The column metadata (names + OIDs) lets the
            # v1 scan project <col>::text and cast each value through the stream's path.
            tables = table_columns(c, args)

            Enum.reduce(tables, 0, fn [
                                        schema,
                                        table,
                                        qualified,
                                        col_raw,
                                        col_quoted,
                                        col_type_oids,
                                        row_filter
                                      ],
                                      acc ->
              cols = {col_raw, col_quoted, col_type_oids, row_filter}
              acc + copy_table(c, sink, cp, schema, table, qualified, cols)
            end)
          end,
          timeout: :infinity
        )

      case result do
        {:ok, total} -> complete(sink, cp, total, start_mono, mode)
        {:error, reason} -> {:error, snapshot_error(reason)}
      end
    after
      GenServer.stop(db)
    end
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
    # result before either reader can scan a table or call a sink. Never union lists.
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

  # Stream one table's rows via a server-side cursor (bounded memory), delivering each
  # non-empty batch to the sink. Guarantees >= 1 dispatch per table (an empty one with
  # first_for_table? = true when the table has no rows), so the sink's per-table reset
  # always fires (redo-safety, spec §6.1). `cols` carries the parallel `{col_raw, col_quoted,
  # col_type_oids}` arrays plus the server-rendered row filter from `table_columns/2` (same `attnum` order).
  defp copy_table(
         c,
         sink,
         cp,
         schema,
         table,
         qualified,
         {col_raw, col_quoted, col_type_oids, row_filter}
       ) do
    tbl = %{
      schema: schema,
      table: table,
      qualified_display: "#{schema}.#{table}",
      col_raw: col_raw,
      type_names: Enum.map(col_type_oids, &OidDatabase.name_for_type_id/1)
    }

    sql = QueryBuilder.keyless_scan(qualified, col_quoted, row_filter)
    scan_table(c, sink, cp, tbl, sql)
  end

  # Every column is projected as `<col>::text AS <col>` (the `sql` from
  # `QueryBuilder.keyless_scan/2`) and each value is cast through the SAME
  # `Casting.Types.cast_record/2` path the stream uses, so the v1 snapshot and the stream
  # deliver byte-identical `%Change{}.record` values for every type (spec §2 convergence —
  # the F1 fix back-ported from the incremental reader; previously `SELECT *` shipped
  # Postgrex's native decode, e.g. NaiveDateTime for a `timestamp` where the stream casts
  # DateTime). `col_quoted` is server-quoted (`table_columns/2`'s `quote_ident`), never raw
  # — Critical Rule 2 (the `format('%I')` precedent), so the projection is injection-safe.
  defp scan_table(c, sink, cp, tbl, sql) do
    stream = Postgrex.stream(c, sql, [], max_rows: @batch)

    {dispatched?, count} =
      Enum.reduce(stream, {false, 0}, fn %Postgrex.Result{rows: rows}, acc ->
        scan_batch(c, sink, cp, tbl, rows, acc)
      end)

    unless dispatched?, do: dispatch_batch!(c, sink, [], cp, tbl.qualified_display, true)

    Telemetry.event([:replicant, :snapshot, :table_completed], %{}, %{
      table: tbl.qualified_display,
      change_count: count
    })

    count
  end

  defp scan_batch(c, sink, cp, tbl, rows, {dispatched?, count}) do
    if rows == [] do
      {dispatched?, count}
    else
      changes =
        Enum.map(rows, &build_change(tbl.schema, tbl.table, tbl.col_raw, tbl.type_names, &1))

      dispatch_batch!(c, sink, changes, cp, tbl.qualified_display, not dispatched?)
      {true, count + length(rows)}
    end
  end

  # Deliver one batch. A sink {:error, _} rolls the read transaction back with a
  # value-free token → the transaction returns {:error, :sink_snapshot_error}, scrubbed
  # by do_snapshot. A sink RAISE propagates out and is scrubbed by snapshot/1's rescue.
  defp dispatch_batch!(c, sink, changes, cp, qualified_display, first?) do
    ctx = %{snapshot_lsn: cp, table: qualified_display, first_for_table?: first?}

    case sink.handle_snapshot(changes, ctx) do
      :ok -> :ok
      {:error, _reason} -> Postgrex.rollback(c, :sink_snapshot_error)
    end
  end

  # The handoff commit. Ack the KNOWN consistent point (never a value the sink returns —
  # spec §14.20 discipline), scrubbing any fault. `total` is the snapshot's total row
  # count; `start_mono` seeds the duration measurement.
  #
  # Sink-owned: the sink's handle_snapshot_complete/1 is the durable handoff. Lib mode:
  # the sink does NOT own the checkpoint — return {:ok, cp} and let the Connection write
  # the store handoff on {:snapshot_done, cp} (ordered before streaming; fault → halt →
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
