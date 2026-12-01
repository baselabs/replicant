<!--
SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC

SPDX-License-Identifier: MIT
-->

# Source decoders

This guide explains the differences between pgoutput and pglogical for
developers configuring a source. Both deliver the same transaction and
checkpoint contract to the sink.

| Source decoder | Select the decoder and its tables | Capabilities |
|---|---|---|
| `pgoutput` | Default. Pass `publication:` as one name or a list. | Logical-decoding messages, in-progress transaction streaming, disk spill and failover slots. |
| `pglogical_output` | Pass `decoder: :pglogical` and `replication_sets:`. | Replication-set column lists and row filters that can call user-defined functions. |

For pgoutput, every named publication must exist. Overlapping
publications deliver a table's changes once. Use matching column lists
for a table in multiple publications. See [snapshot coverage](../delivery/snapshot-coverage.md)
for how the decoders combine row filters.

Provide a replica identity for tables that publish updates or deletes.
pgoutput rejects writes that need an identity the table lacks. pglogical
requires an identity index for tables in sets that replicate updates or deletes.
Both emit relation metadata after DDL. By default, a dropped column halts the
pipeline as a destructive schema change.

Replicant rejects options a decoder cannot express with
`:decoder_capability_unsupported`. See [compatibility](compatibility.md) for
server and plugin requirements.
