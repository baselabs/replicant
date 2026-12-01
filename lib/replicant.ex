# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant do
  @moduledoc """
  Framework-agnostic Elixir CDC consumer for PostgreSQL 15 through 19 using
  `pgoutput` (default) or `pglogical`. It delivers committed row changes to a **sink** with
  **zero data loss**: the replication slot advances only after the sink has
  durably persisted the transaction.

  `replicant` is **tenant-blind and classification-blind** — the reliable CDC
  consumer sibling to `arcadic`. Multitenancy, classification, and Ash resources
  live one layer up, in the `ash_replicant` sink adapter (published on Hex).

  ## LSN representation

  A Postgres LSN is exposed as a single `non_neg_integer` — the 64-bit value
  `(xlog_file <<< 32) ||| xlog_offset` — so that ordinary integer comparison is
  correct WAL ordering, and the same value feeds the wire-level standby status
  update. Use `lsn_to_string/1` for display (`"0/16E3778"`); LSNs are WAL
  positions, not row data, so they are permitted in telemetry metadata.

  ## Starting a pipeline

  Configure each pipeline explicitly at `start_link/1` (no global mutable state):

      Replicant.start_link(
        connection: [hostname: "standby.internal", port: 5432, username: "u",
                     password: "p", database: "orders", ssl: true],  # point at a STANDBY (R-ISO)
        slot_name: "replicant_orders",
        publication: "orders_pub",
        sink: MyApp.OrdersSink,        # implements Replicant.Sink
        go_forward_only: false         # must be true to start a :state_mirror sink from empty
      )

  The `Replicant.Connection` owns the slot, reports the exact replication-session
  identity to the sink before checkpoint lookup, and advances the slot only after
  the sink has durably persisted a transaction (ack-after-checkpoint); the
  `Replicant.AssemblerServer` applies the sink synchronously off the keepalive path.
  """

  @typedoc """
  A Postgres LSN as a single 64-bit integer `(file <<< 32) ||| offset`.

  Integer comparison (`<=`, `>`) is correct WAL ordering, so the exactly-once
  watermark is `txn.commit_lsn <= checkpoint`.
  """
  @type lsn :: non_neg_integer()

  @doc """
  The hex display form of an LSN, e.g. `lsn_to_string(0x16E3778) == "0/16E3778"`.
  Postgres displays `pg_lsn` as uppercase `file/offset` hex with no padding.
  """
  @spec lsn_to_string(lsn()) :: String.t()
  def lsn_to_string(lsn) when is_integer(lsn) and lsn >= 0 do
    file = Bitwise.bsr(lsn, 32)
    offset = Bitwise.band(lsn, 0xFFFFFFFF)
    "#{Integer.to_string(file, 16)}/#{Integer.to_string(offset, 16)}"
  end

  @doc """
  Parse a Postgres `pg_lsn` display string (`"0/16E3778"`) into the uint64 LSN —
  the inverse of `lsn_to_string/1`. The two hex halves are `file`/`offset`;
  `String.to_integer/2` accepts either case (Postgres renders uppercase).

  Returns `{:ok, lsn}` or the value-free `{:error, :invalid_lsn}` (1.3.0: a public
  API never raises, so a caller's input can never reach a crash report — Critical
  Rule 1; each half must fit 32 bits).
  """
  @spec lsn_from_string(String.t()) :: {:ok, lsn()} | {:error, :invalid_lsn}
  def lsn_from_string(string) when is_binary(string) do
    case String.split(string, "/", parts: 2) do
      [file, offset] ->
        with {:ok, file_int} <- hex_u32(file),
             {:ok, offset_int} <- hex_u32(offset) do
          {:ok, Bitwise.bsl(file_int, 32) + offset_int}
        else
          _ -> {:error, :invalid_lsn}
        end

      _ ->
        {:error, :invalid_lsn}
    end
  end

  defp hex_u32(component) do
    case Integer.parse(component, 16) do
      {value, ""} when value >= 0 and value <= 0xFFFFFFFF -> {:ok, value}
      _ -> {:error, :invalid_lsn}
    end
  end

  @doc """
  Whether Replicant supports the PostgreSQL server reporting `server_version_num`
  (the integer from `SHOW server_version_num`, e.g. `170010` for 17.10).

  Replicant supports PostgreSQL 15 through 19 (ADR-0010). Connection startup applies
  this same check before creating a replication slot and halts
  `{:config, :server_version_unsupported}` when it fails. Call it when admitting a
  source to refuse an unsupported server before any slot exists.

  Anything other than an integer in the supported range returns `false`, including
  the text form `"170010"`; never raises.

      iex> Replicant.supported_server_version?(150_000)
      true
      iex> Replicant.supported_server_version?(190_002)
      true
      iex> Replicant.supported_server_version?(149_999)
      false
      iex> Replicant.supported_server_version?(200_000)
      false
  """
  @spec supported_server_version?(term()) :: boolean()
  def supported_server_version?(server_version_num)
      when is_integer(server_version_num) and server_version_num >= 150_000 and
             server_version_num < 200_000,
      do: true

  def supported_server_version?(_server_version_num), do: false

  @doc """
  Start a CDC pipeline. Validates `opts`, enforces the go-forward-only start guard,
  and supervises a `Replicant.Connection` + `Replicant.AssemblerServer` under the
  pipeline `DynamicSupervisor`.

  Options: `:connection` (a Postgrex connection keyword list — point at a STANDBY
  per R-ISO), `:slot_name`, `:publication` (both allowlist-validated identifiers),
  `:sink` (a module implementing `Replicant.Sink`), and `:go_forward_only`
  (default `false`; must be `true` to start a `:state_mirror` sink from an empty
  checkpoint — see `Replicant.Config`).

  `:snapshot` bootstraps the sink from a populated source: `snapshot: true` is the
  point-in-time backfill (`EXPORT_SNAPSHOT` → `COPY` → hand off; requires
  `handle_snapshot/2` + `handle_snapshot_complete/1`). For large tables, the resumable
  form `snapshot: [mode: :incremental, chunk_rows: 1000, max_pending_chunks: 4]` streams
  from a durable slot while a linked reader backfills in PK-ordered keyset chunks through
  `handle_snapshot/2`, resuming from the last applied chunk after a crash/halt/reconnect
  (sink-owned mode requires `snapshot_progress/0`; lib mode carries progress in the
  checkpoint store). A sink-owned adapter returns `{:ok, :backfill_pending}` after it
  durably arms a backfill but before the first chunk token exists; Replicant then resumes
  discovery from the live slot origin after a pre-chunk crash. Both snapshot modes are
  mutually exclusive with `go_forward_only: true`.

  Both modes read only published columns in physical order, using pgoutput
  publication column lists or pglogical replication-set column lists. Different
  lists for one table halt
  `:snapshot_column_list_conflict` before snapshot delivery. Unpublished keys are
  never added; incremental backfills use a whole-table window if the complete PK
  is unavailable. Snapshots select the same columns and rows as the stream,
  including generated-column policy and server row filters. PG15+ publication
  predicates combine with OR among INSERT publications (an unfiltered INSERT
  publication wins); snapshots are INSERT-equivalent. No INSERT publication means
  no snapshot rows. pglogical 2.4.8 non-NULL set predicates combine with AND, even
  beside an unfiltered set. PostgreSQL 15 excludes generated columns; PG16+ uses the
  effective publication list. A table with columns but no publishable projection
  halts `:snapshot_no_publishable_columns` naming the table. Zero-column and
  all-dropped tables retain the empty reset. ADR-0002 documents PG15's additional
  dropped-column stream refusal.

  Returns `{:ok, pipeline_pid}` or `{:error, reason}` where `reason` includes
  `:invalid_identifier` / `:invalid_sink` / `:config_invalid` / `:go_forward_required`,
  plus the start-gate rejections `:conflicting_start_mode`, `:snapshot_unsupported`,
  `:batch_unsupported`, and `:messages_unsupported` (e.g. `messages: true` without a
  `handle_message/2` callback in the sink). An invalid `decoder:` returns a
  value-free `%Replicant.Error{reason: :config_invalid, shape: "option=decoder"}`.
  """
  @spec start_link(keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(opts) when is_list(opts) do
    with {:ok, config} <- Replicant.Config.validate(opts),
         :ok <- Replicant.Config.guard(config) do
      Replicant.Supervisor.start_pipeline(config)
    end
  end

  @doc "Stop a running pipeline by slot name (idempotent)."
  @spec stop(String.t()) :: :ok
  def stop(slot_name) when is_binary(slot_name) do
    Replicant.Supervisor.stop_pipeline(slot_name)
  end
end
