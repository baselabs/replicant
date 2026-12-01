<!--
SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC

SPDX-License-Identifier: MIT
-->

# Upgrade a PostgreSQL source or decoder

Use this guide if a pipeline uses an unsupported PostgreSQL major or a
wal2json slot. The steps preserve the sink's checkpoint across a verified
cutover on the same source.

1. Check [compatibility](../topics/about/compatibility.md) before upgrading the
   server or starting the pipeline against it.
2. Replace `decoder: :wal2json` and its `tables:`, `allow_keyless_tables:`
   and `schema_check_interval:` options with a pgoutput configuration. Create
   a publication and verify its table and operation coverage. A pglogical
   pipeline keeps `replication_sets:`.
3. Quiesce writes to the source, drain the old pipeline through its last
   committed change, and persist its checkpoint. Create a new pgoutput slot
   while writes are quiesced. A logical slot keeps its original output plugin.
4. Confirm the new slot's consistent point covers the cutover and reconcile it
   with the sink's checkpoint before resuming writes and consumption. Keep
   checkpoint positions bound to their source and leave unverified WAL
   intervals unacknowledged.

For a state mirror, a fresh snapshot can rebuild current state. For an append
log, preserve the prior history through the handoff or reconcile it using
independently retained records before advancing the checkpoint. See
[ADR-0010](../../docs/adr/0010-postgresql-server-support.md) for the support
decision and [snapshot coverage](../topics/delivery/snapshot-coverage.md) for
backfill behavior.
