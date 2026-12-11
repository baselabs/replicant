# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.Telemetry do
  @moduledoc """
  Replicant emits 38 structure-only events for operators who monitor pipelines
  and sinks. Event metadata and measurements use closed key and value-shape
  allowlists. A rejected entry raises without including the rejected value.

  The table lists direct events. See `span/3` for the span API.

  ## Events

  | Event | Fires when | Measurements | Metadata |
  | --- | --- | --- | --- |
  | `[:replicant, :pipeline, :halted]` | A permanent halt begins before asynchronous teardown | None | `slot_name`, structural atom `reason`, optional atom `kind` |
  | `[:replicant, :connection, :connected]` | The replication session connects or reconnects. | None | `kind` (`:primary` or `:standby`) |
  | `[:replicant, :connection, :disconnected]` | The connection drops. | None | None |
  | `[:replicant, :connection, :health]` | The receive watchdog requests a reply from an unpaused stream. | `duration` (milliseconds since the last frame) | `slot_name` |
  | `[:replicant, :connection, :receive_timeout]` | A watchdog probe receives no reply within the receive deadline. | `duration` (milliseconds since the last frame) | `slot_name`, `reason: :receive_timeout` |
  | `[:replicant, :connection, :slot_release_wait]` | A watchdog reconnect finds the slot still held by another backend. Repeats once per second while held. | `duration` (milliseconds waiting) | `slot_name` |
  | `[:replicant, :connection, :paused]` / `:resumed` | The queue crosses its intake watermarks. | `byte_size`, `change_count`, `duration` (elapsed pause in milliseconds) | `slot_name` |
  | `[:replicant, :connection, :stalled]` | Queued work has made no progress for at least five seconds. A warning and event repeat every five seconds until progress resumes. | `byte_size`, `change_count`, `duration` (milliseconds without a completed frame) | `slot_name` |
  | `[:replicant, :buffer, :exhausted]` | Retained payload exceeds the available buffer budget. | `byte_size` | `slot_name`, `reason: :buffer_limit_exceeded` |
  | `[:replicant, :connection, :slot_active]` | Replication starts, or the incremental snapshot starts streaming. | None | None |
  | `[:replicant, :connection, :slot_invalidated]` | Source checks or slot state prevent replication. | None | `reason` (`:failover_unsupported`, `:origin_unsupported`, `:publication_missing`, invalidation class) |
  | `[:replicant, :connection, :session_identity_rejected]` | The sink rejects the replication-session identity. | None | `reason: :session_identity_rejected` |
  | `[:replicant, :connection, :command_error_halt]` | A permanent replication query error is reported, or the pre-frame retry budget is exhausted. | None | `attempt` (one-based), `max_retries`, `slot_name`, `reason` (a fixed condition atom, or `:exhausted`), `error_class` (last classified failure on exhaustion only) |
  | `[:replicant, :checkpoint, :advanced]` | The connection advances the acknowledgment. | None | `commit_lsn` (`kind: :idle` on the idle-advance path) |
  | `[:replicant, :checkpoint_store, :read]` | The pipeline reads its library-owned checkpoint. | None | `slot_name`, `commit_lsn` (nil on a fresh slot) |
  | `[:replicant, :checkpoint_store, :written]` | A library-owned checkpoint commits. | None | `slot_name`, `commit_lsn` |
  | `[:replicant, :checkpoint_store, :batch_flushed]` | A batched checkpoint window flushes. | None | `slot_name`, `change_count`, `byte_size` (LSN span), `reason` (includes `:max_buffer_bytes`) |
  | `[:replicant, :checkpoint_store, :retrying]` | A transient store fault triggers a retry. | None | `slot_name`, `attempt`, `max_retries` |
  | `[:replicant, :checkpoint_store, :failed]` | A permanent or exhausted store fault halts delivery. | `duration` of the sink call preceding an individual checkpoint write failure | `slot_name`, `reason` |
  | `[:replicant, :transaction, :assembled]` | A committed transaction is ready for delivery. | None | `commit_lsn`, `change_count`, `byte_size`, `lag_ms` |
  | `[:replicant, :sink, :committed]` | The sink successfully applies a transaction. | `duration` | `commit_lsn` |
  | `[:replicant, :sink, :batch_committed]` | The sink successfully applies an atomic batch. | `duration` | `commit_lsn`, `change_count`, `reason` |
  | `[:replicant, :sink, :failed]` | The sink callback fails. | `duration` when timing the call | `reason` (for example `:sink_failed` or `:spill_io_failed`) |
  | `[:replicant, :message, :received]` | The assembler handles a logical-decoding message. | None | `commit_lsn`, `byte_size`, `transactional` |
  | `[:replicant, :schema_change, :additive]` | The assembler applies an additive schema change. | None | `table`, `kind: :additive` |
  | `[:replicant, :schema_change, :halted]` | A destructive schema change halts the pipeline. | None | `table`, `kind: :destructive` |
  | `[:replicant, :snapshot, :started]` | A snapshot or incremental backfill starts. | None | `commit_lsn` |
  | `[:replicant, :snapshot, :resumed]` | An incremental backfill resumes from durable progress. | None | `slot_name` |
  | `[:replicant, :snapshot, :table_completed]` | A table finishes snapshotting. | None | `table`, `change_count` |
  | `[:replicant, :snapshot, :chunk_completed]` | A backfill chunk is applied. | None | `table`, `change_count` |
  | `[:replicant, :snapshot, :chunk_retried]` | The reader discards a contended chunk and retries. | None | `table`, `reason: :snapshot_table_contended` |
  | `[:replicant, :snapshot, :completed]` | The snapshot finishes and hands off to streaming. | `duration` | `commit_lsn`, `change_count` |
  | `[:replicant, :snapshot, :failed]` | The snapshot or backfill fails. | None | `reason` (for example `:snapshot_failed` or `:snapshot_table_contended`), plus `table` on table-specific snapshot errors |
  | `[:replicant, :stream, :committed]` | A streamed transaction commits. | None | `commit_lsn`, `byte_size` (`change_count` on the folded path) |
  | `[:replicant, :stream, :aborted]` | A streamed transaction aborts. | None | `reason: :stream_abort` |
  | `[:replicant, :stream, :spilled]` | The assembler flushes streamed changes to disk. | None | `byte_size`, `change_count` |
  | `[:replicant, :stream, :spill_exhausted]` | The spill reaches its disk limit and halts the pipeline. | None | `byte_size`, `reason: :spill_exhausted` |
  """

  # Metadata (the 3rd arg): key => value-shape contract. Derived from every emission site.
  #   * :lsn             — `commit_lsn`: a non-negative integer WAL position, OR nil. The
  #     checkpoint-store `:read` event reports `commit_lsn: nil` on a fresh slot (no stored
  #     checkpoint yet); nil is value-free (an "absent" marker, not row bytes), so it is
  #     admitted while strings and non-nil atoms are still rejected.
  #   * :non_neg_integer — counts (`change_count`, `byte_size`, `attempt`, `max_retries`)
  #     and durations in ms (`lag_ms`, `duration`).
  #   * :boolean         — `transactional`.
  #   * :nullable_name   — a table/slot string or nil. Schema-change sites can carry a
  #     nil table name, and library mode has no replication slot; nil is a value-free
  #     absent marker, not row bytes.
  #   * :atom            — value-free error/`kind` classes (`reason`, `error_class`,
  #     `kind`); these are compile-time atoms, never `String.to_atom` of row bytes.
  @meta_shapes %{
    commit_lsn: :lsn,
    change_count: :non_neg_integer,
    byte_size: :non_neg_integer,
    lag_ms: :non_neg_integer,
    duration: :non_neg_integer,
    attempt: :non_neg_integer,
    max_retries: :non_neg_integer,
    transactional: :boolean,
    table: :nullable_name,
    slot_name: :nullable_name,
    reason: :atom,
    error_class: :atom,
    kind: :atom
  }

  # Measurements (the 2nd arg): key => value-shape contract.
  #   * :non_neg_integer — `duration` (ms), `byte_size`, `change_count`.
  @measurement_shapes %{
    duration: :non_neg_integer,
    byte_size: :non_neg_integer,
    change_count: :non_neg_integer
  }

  @allowed_meta_keys Map.keys(@meta_shapes)
  @allowed_measurement_keys Map.keys(@measurement_shapes)

  @doc """
  Returns default `Telemetry.Metrics` definitions for Replicant's pipeline events.

  Counters count event occurrences. Summaries describe observed durations and sizes.
  Last values retain the most recent observation for a slot until another event updates it.
  Add `:telemetry_metrics` to the host application's dependencies before compiling Replicant.
  See [Report pipeline metrics](report-metrics.html) for reporter setup.
  """
  if Code.ensure_loaded?(Telemetry.Metrics) do
    alias Telemetry.Metrics

    @spec metrics() :: [Metrics.t()]
    def metrics do
      [
        count("replicant.pipeline.halted.count"),
        count("replicant.connection.connected.count", [:kind]),
        count("replicant.connection.disconnected.count"),
        count("replicant.connection.health.count", [:slot_name]),
        Metrics.last_value("replicant.connection.health.duration",
          unit: :millisecond,
          tags: [:slot_name]
        ),
        count("replicant.connection.receive_timeout.count", [:slot_name]),
        Metrics.summary("replicant.connection.receive_timeout.duration", unit: :millisecond),
        count("replicant.connection.slot_release_wait.count", [:slot_name]),
        Metrics.last_value("replicant.connection.slot_release_wait.duration",
          unit: :millisecond,
          tags: [:slot_name]
        ),
        count("replicant.connection.paused.count", [:slot_name]),
        Metrics.summary("replicant.connection.paused.byte_size", unit: :byte),
        Metrics.summary("replicant.connection.paused.change_count"),
        count("replicant.connection.resumed.count", [:slot_name]),
        Metrics.summary("replicant.connection.resumed.byte_size", unit: :byte),
        Metrics.summary("replicant.connection.resumed.change_count"),
        Metrics.summary("replicant.connection.resumed.duration", unit: :millisecond),
        count("replicant.connection.stalled.count", [:slot_name]),
        Metrics.last_value("replicant.connection.stalled.byte_size",
          unit: :byte,
          tags: [:slot_name]
        ),
        Metrics.last_value("replicant.connection.stalled.change_count", tags: [:slot_name]),
        Metrics.last_value("replicant.connection.stalled.duration",
          unit: :millisecond,
          tags: [:slot_name]
        ),
        count("replicant.buffer.exhausted.count"),
        Metrics.summary("replicant.buffer.exhausted.byte_size", unit: :byte),
        count("replicant.connection.slot_active.count"),
        count("replicant.connection.slot_invalidated.count", [:reason]),
        count("replicant.connection.session_identity_rejected.count"),
        count("replicant.connection.command_error_halt.count", [:reason, :slot_name]),
        count("replicant.checkpoint.advanced.count"),
        count("replicant.checkpoint_store.read.count"),
        count("replicant.checkpoint_store.written.count"),
        count("replicant.checkpoint_store.batch_flushed.count"),
        Metrics.summary("replicant.checkpoint_store.batch_flushed.byte_size",
          measurement: metadata_measurement(:byte_size),
          unit: :byte
        ),
        Metrics.summary("replicant.checkpoint_store.batch_flushed.transaction_count",
          measurement: metadata_measurement(:change_count)
        ),
        count("replicant.checkpoint_store.retrying.count"),
        count("replicant.checkpoint_store.failed.count"),
        Metrics.summary("replicant.checkpoint_store.failed.sink_duration",
          measurement: :duration,
          unit: :millisecond
        ),
        count("replicant.transaction.assembled.count"),
        Metrics.summary("replicant.transaction.assembled.change_count",
          measurement: metadata_measurement(:change_count)
        ),
        Metrics.summary("replicant.transaction.assembled.byte_size",
          measurement: metadata_measurement(:byte_size),
          unit: :byte
        ),
        Metrics.summary("replicant.transaction.assembled.lag_ms",
          measurement: metadata_measurement(:lag_ms),
          unit: :millisecond
        ),
        count("replicant.sink.committed.count"),
        Metrics.summary("replicant.sink.committed.duration", unit: :millisecond),
        count("replicant.sink.batch_committed.count"),
        Metrics.summary("replicant.sink.batch_committed.duration", unit: :millisecond),
        Metrics.summary("replicant.sink.batch_committed.transaction_count",
          measurement: metadata_measurement(:change_count)
        ),
        count("replicant.sink.failed.count", [:reason]),
        Metrics.summary("replicant.sink.failed.duration", unit: :millisecond),
        count("replicant.message.received.count", [:transactional]),
        Metrics.summary("replicant.message.received.byte_size",
          measurement: metadata_measurement(:byte_size),
          unit: :byte,
          tags: [:transactional]
        ),
        count("replicant.schema_change.additive.count"),
        count("replicant.schema_change.halted.count"),
        count("replicant.snapshot.started.count"),
        count("replicant.snapshot.resumed.count"),
        count("replicant.snapshot.table_completed.count"),
        count("replicant.snapshot.chunk_completed.count"),
        Metrics.summary("replicant.snapshot.chunk_completed.change_count",
          measurement: metadata_measurement(:change_count)
        ),
        count("replicant.snapshot.chunk_retried.count"),
        count("replicant.snapshot.completed.count"),
        Metrics.summary("replicant.snapshot.completed.duration", unit: :millisecond),
        count("replicant.snapshot.failed.count"),
        count("replicant.stream.committed.count"),
        Metrics.summary("replicant.stream.committed.byte_size",
          measurement: metadata_measurement(:byte_size),
          unit: :byte
        ),
        Metrics.summary("replicant.stream.committed.change_count",
          measurement: metadata_measurement(:change_count)
        ),
        count("replicant.stream.aborted.count"),
        count("replicant.stream.spilled.count"),
        Metrics.summary("replicant.stream.spilled.byte_size",
          measurement: metadata_measurement(:byte_size),
          unit: :byte
        ),
        count("replicant.stream.spill_exhausted.count"),
        Metrics.summary("replicant.stream.spill_exhausted.byte_size",
          measurement: metadata_measurement(:byte_size),
          unit: :byte
        )
      ]
    end

    defp count(name, tags \\ []) do
      Metrics.counter(name, measurement: fn _measurements -> 1 end, tags: tags)
    end

    defp metadata_measurement(key) do
      fn _measurements, metadata -> Map.get(metadata, key) end
    end
  else
    @spec metrics() :: no_return()
    def metrics do
      raise "Replicant.Telemetry.metrics/0 requires the :telemetry_metrics dependency"
    end
  end

  @doc "The permitted span/event metadata keys."
  @spec allowed_meta_keys() :: [atom()]
  def allowed_meta_keys, do: @allowed_meta_keys

  @doc "The permitted event measurement keys."
  @spec allowed_measurement_keys() :: [atom()]
  def allowed_measurement_keys, do: @allowed_measurement_keys

  @doc """
  Wrap `fun` in a `[:replicant, op]` span, validating BOTH the start metadata and the returned
  stop metadata against the value-free contract (`validate!/1` raises on an off-list key or a
  wrong-shape value). `fun` must return `{result, stop_meta}`. The span's own measurements
  (`monotonic_time`/`duration`) are generated by `:telemetry` and are not user-supplied.
  """
  @spec span(atom(), map(), (-> {term(), map()})) :: term()
  def span(op, start_meta, fun) when is_atom(op) and is_map(start_meta) and is_function(fun, 0) do
    :telemetry.span([:replicant, op], validate!(start_meta), fn ->
      {result, stop_meta} = fun.()
      {result, validate!(Map.merge(start_meta, stop_meta))}
    end)
  end

  @doc """
  Emit a value-free telemetry event. BOTH `measurements` and `meta` are validated against their
  closed key + value-shape contracts (`validate!/1` and `validate_measurements!/1` raise on an
  off-list key or a wrong-shape value), so no row/column value can reach a telemetry consumer.
  """
  @spec event([atom(), ...], map(), map()) :: :ok
  def event(name, measurements, meta)
      when is_list(name) and is_map(measurements) and is_map(meta) do
    :telemetry.execute(name, validate_measurements!(measurements), validate!(meta))
  end

  @doc false
  @spec validate!(map()) :: map()
  def validate!(meta) when is_map(meta) do
    validate_keys!(meta, @allowed_meta_keys, "metadata")
    validate_shapes!(meta, @meta_shapes, "metadata")
    meta
  end

  @doc false
  @spec validate_measurements!(map()) :: map()
  def validate_measurements!(measurements) when is_map(measurements) do
    validate_keys!(measurements, @allowed_measurement_keys, "measurement")
    validate_shapes!(measurements, @measurement_shapes, "measurement")
    measurements
  end

  # Key-closure: every key must be on the allowlist. The rejected keys are arbitrary map
  # terms, so the error elides them and reports only a safe count plus the static allowlist.
  defp validate_keys!(map, allowed, kind) do
    case Map.keys(map) -- allowed do
      [] ->
        :ok

      bad ->
        raise ArgumentError,
              "telemetry #{kind} contains #{length(bad)} key(s) not in the value-free allowlist " <>
                "#{inspect(allowed)} (no row values / column values in telemetry)"
    end
  end

  # Value-shape: every value must match its key's contract. On a mismatch the error renders
  # only the key and the value's TYPE NAME — NEVER the value (which could be row/secret bytes).
  defp validate_shapes!(map, shapes, kind) do
    Enum.each(map, fn {key, value} ->
      shape = Map.fetch!(shapes, key)

      shape_ok?(shape, value) ||
        raise(
          ArgumentError,
          "telemetry #{kind} key #{inspect(key)} must be #{describe(shape)} " <>
            "(got type: #{type_name(value)}; value elided — no row/column values in telemetry)"
        )
    end)
  end

  defp shape_ok?(:lsn, value), do: is_nil(value) or (is_integer(value) and value >= 0)
  defp shape_ok?(:non_neg_integer, value), do: is_integer(value) and value >= 0
  defp shape_ok?(:boolean, value), do: is_boolean(value)
  defp shape_ok?(:nullable_name, value), do: is_binary(value) or is_nil(value)
  defp shape_ok?(:atom, value), do: is_atom(value)

  defp describe(:lsn), do: "a non-negative integer or nil"
  defp describe(:non_neg_integer), do: "a non-negative integer"
  defp describe(:boolean), do: "a boolean"
  defp describe(:nullable_name), do: "a string or nil"
  defp describe(:atom), do: "an atom"

  # Type name only — the value is NEVER rendered (Critical Rule 1). `is_boolean` precedes
  # `is_atom` because booleans are atoms.
  defp type_name(value) when is_binary(value), do: "binary"
  defp type_name(value) when is_integer(value), do: "integer"
  defp type_name(value) when is_float(value), do: "float"
  defp type_name(value) when is_boolean(value), do: "boolean"
  defp type_name(value) when is_atom(value), do: "atom"
  defp type_name(value) when is_list(value), do: "list"
  defp type_name(value) when is_map(value), do: "map"
  defp type_name(value) when is_tuple(value), do: "tuple"
  defp type_name(_value), do: "term"
end
