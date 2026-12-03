<!--
SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC

SPDX-License-Identifier: MIT
-->

# Report pipeline metrics

Add [Telemetry.Metrics](https://hexdocs.pm/telemetry_metrics) to your
application's Mix dependencies. For a local diagnostic, add
`{Telemetry.Metrics.ConsoleReporter, metrics: Replicant.Telemetry.metrics()}`
to your supervision tree before starting the pipeline. The console reporter
prints each matching event to the terminal.

For ongoing monitoring, pass the definitions from
`Replicant.Telemetry.metrics/0` to your reporter. Counters count occurrences,
including repeated watchdog checks and stall warnings. Summaries describe
observations across events. Slot-tagged last values show the most recent
sample and can stay there after the condition clears.

The supported version range is in [Compatibility](../topics/about/compatibility.md).
