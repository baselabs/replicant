<!--
SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC

SPDX-License-Identifier: MIT
-->

# Recover a stalled or halted pipeline

Use this guide when a pipeline stops delivering. Read the reason in
`Replicant.Telemetry` and restore the conditions that let the pipeline resume
from its durable checkpoint. A permanent halt requires an explicit restart.

| Signal | Cause | Before restarting |
|---|---|---|
| `[:replicant, :sink, :failed]` | Sink callback fails. | Restore the destination and confirm the durable checkpoint. |
| `:buffer_limit_exceeded` | Retained transaction payload exceeds the budget. | Reduce transaction size, enable pgoutput streaming with spill, or raise `max_inflight_lag` within available memory. |
| `[:replicant, :connection, :slot_invalidated]` | The slot is lost or the source refuses replication with the requested settings. | Check the structural reason. Recover missing source coverage or reconcile the slot with the sink before resuming. |
| `[:replicant, :connection, :command_error_halt]` | A permanent replication query error occurs, or the connect-cycle budget is exhausted. | Use the reason to check privileges, source compatibility, slot capacity or active consumers. |
| `:session_identity_rejected` | The sink vetoes the actual replication session. | Point at the intended source or verify continuity before changing the accepted identity. |
| `:slot_origin_rejected` or `:slot_origin_unavailable` | An append sink vetoes the origin, or slot origin state is missing or malformed. | Reconcile the append log with the origin before replay. |
| `[:replicant, :checkpoint_store, :failed]` | Retry budget expires, or a permanent store fault occurs. | Restore the store or correct its schema or configuration. |
| `[:replicant, :schema_change, :halted]` | The source shape changes destructively. | Adapt the sink. Use `c:Replicant.Sink.handle_schema_change/2` to admit the new shape only when the sink can apply it. |
| `:snapshot_table_contended` | A snapshot window exhausts its contention attempts. | Backfill during a quieter period, or reduce `chunk_rows` for a keyed table. |
| `:snapshot_column_list_conflict` | Requested publications or replication sets disagree on a table's projection. | Align the lists. Verify that any incomplete initial snapshot is safe to discard before recreating its slot. |
| `[:replicant, :snapshot, :failed]` with `:snapshot_no_publishable_columns` | A table with columns has no stream-visible projection. | Publish at least one stream-visible column. The event names the table. |
| `[:replicant, :snapshot, :failed]` (other) | Snapshot reading fails. | Check source connectivity and resume from the durable progress token if using incremental mode. |
| `[:replicant, :stream, :spill_exhausted]` | Spill reaches the configured disk ceiling. | Free disk, resize the ceiling, or reduce the source transaction size. |
| `:decode_failure` | Malformed input reaches the decoder or caster. | Check the WAL and source plugin. Keep payloads out of diagnostics. |
| `:decoder_protocol_unsupported` or `:decoder_option_unsupported` | The installed plugin rejects the required protocol or startup options. | Install a [compatible build](../topics/about/compatibility.md). |
| `:decoder_table_missing` | A discovered pglogical replication-set table is absent. | Restore the table or correct the set. |
| `:server_version_unsupported`, `:failover_unsupported`, or `:origin_unsupported` | The source version cannot support the requested pipeline. | Check [compatibility](../topics/about/compatibility.md). |
| `:slot_synced_unpromoted` | A synced failover slot belongs to an unpromoted standby. | Wait for promotion or connect to the primary. |

If the slot no longer covers the durable checkpoint, verify what the sink
misses before starting a replacement. A current-state mirror can use a fresh
snapshot. Preserve or reconstruct missing append-log history from retained
records before moving its checkpoint.

If the recovery changes `origin:`, stop the pipeline and reconcile coverage
or reseed before resuming. Widening from `:none` to `:any` cannot replay
changes the slot has already acknowledged past. Follow the
[origin mode cutover steps](upgrade.md#change-the-replication-origin-mode).

## Report pipeline metrics

Add [Telemetry.Metrics](../topics/about/compatibility.md) to your
application's Mix dependencies. For a local diagnostic, add
`{Telemetry.Metrics.ConsoleReporter, metrics: Replicant.Telemetry.metrics()}`
to your supervision tree before starting the pipeline. The console reporter
prints each matching event to the terminal.

For ongoing monitoring, pass the definitions from
`Replicant.Telemetry.metrics/0` to your reporter. Counters count occurrences,
including repeated watchdog checks and stall warnings. Summaries describe
observations across events. Slot-tagged last values show the most recent
sample and can stay there after the condition clears.

## Understand the retry budgets

An established replication session halts on the first query error with a
recognized permanent SQLSTATE, such as insufficient privilege, invalid syntax
or a missing catalog object. The halt event reports the fixed condition atom
as `reason`. Correct the server configuration or privileges before restarting.

Other pre-frame failures use `max_command_retries`, including busy slots,
exhausted slot capacity and failures Postgrex handles as disconnects during
`START_REPLICATION`. A zero budget allows no retries. The first replication
frame resets the count, and a budget halt reports `reason: :exhausted`.
A transport that never connects keeps retrying under the connection policy.

The checkpoint store has its own `max_retries` and `retry_backoff_ms`
options. Transient reads cause paced reconnects. Transient writes block the
applier while the store retries. Permanent schema or configuration faults
halt immediately. A zero budget disables retries. Each retry emits
`[:replicant, :checkpoint_store, :retrying]`.

If `Replicant.start_link/1` returns an error before creating a pipeline, correct
the option or callback reported by `Replicant.Config.validate/1` and try again.

## Investigate stalled delivery

Use `[:replicant, :connection, :stalled]` to find queued work that has made no
progress for five seconds. Check the sink callback and its destination.
During a pause the pipeline retains slot ownership and acknowledges its
durable checkpoint. Monitor WAL retention separately, as described in
[the upgrade guide](upgrade.md#migrate-backpressure-alerts).

## Recover a silent stream

Set `receive_timeout` in `Replicant.start_link/1` to enable automatic
recovery. The watchdog runs during unpaused streaming. It stays idle during
the connect checks, assembler retirement, and an exported snapshot.
The probe reports the durable checkpoint and asks PostgreSQL for a keepalive.
See the option reference for how the effective session `wal_sender_timeout`
sets the minimum receive deadline.

After a timeout, the replacement session checks the source and the slot.
If another backend still holds the slot, Replicant checks once per second
and emits `[:replicant, :connection, :slot_release_wait]`. It resumes from
the durable checkpoint once the slot is free. This wait leaves
`max_command_retries` available for command failures.

When `wal_sender_timeout` is zero, the source may hold the old connection
indefinitely. Replicant logs a warning when the wait starts. Check
`pg_replication_slots.active_pid` and confirm which session holds the slot
before releasing it. A missing or invalidated slot requires the recovery
steps above.
