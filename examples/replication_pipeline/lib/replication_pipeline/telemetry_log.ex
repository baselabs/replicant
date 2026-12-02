# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule ReplicationPipeline.TelemetryLog do
  @moduledoc """
  Value-free telemetry logger on replicant's halt-signal and lifecycle events
  (the allowlisted metadata is structural — LSNs, names, counts, reason
  classes; never a row value, Critical Rule 1). Attached before the pipeline
  starts so an early halt is still visible.

  The halt-signal handling is COMPLETE ACROSS CONFIGURATIONS — every event the
  library emits on a fail-closed halt path — so a copy of this logger into a
  snapshot-enabled or spill-enabled pipeline misses nothing. Some signals
  cannot fire under THIS example's configuration (no lib checkpoint store, no
  snapshot, no spill): they are listed anyway for the copy-paste path.

  Queue transitions and stalls report progress alongside the halt signals.
  """

  require Logger

  @halt_signals [
    [:replicant, :buffer, :exhausted],
    [:replicant, :connection, :command_error_halt],
    [:replicant, :connection, :slot_invalidated],
    [:replicant, :connection, :session_identity_rejected],
    [:replicant, :checkpoint_store, :failed],
    [:replicant, :schema_change, :halted],
    [:replicant, :stream, :spill_exhausted],
    [:replicant, :sink, :failed],
    [:replicant, :snapshot, :failed]
  ]

  @stall_signal [:replicant, :connection, :stalled]

  @lifecycle [
    [:replicant, :connection, :connected],
    [:replicant, :connection, :disconnected],
    [:replicant, :connection, :paused],
    [:replicant, :connection, :resumed],
    [:replicant, :checkpoint, :advanced]
  ]

  @doc "Attaches the logger handlers (idempotent by handler id)."
  @spec attach() :: :ok
  def attach do
    events = [@stall_signal | @halt_signals ++ @lifecycle]
    :telemetry.attach_many(__MODULE__, events, &__MODULE__.handle/4, nil)
    :ok
  end

  def handle(@stall_signal = event, measurements, metadata, _config) do
    Logger.warning("replicant #{inspect(event)} #{inspect(measurements)} #{inspect(metadata)}")
  end

  def handle(event, _measurements, metadata, _config) do
    if event in @halt_signals do
      Logger.error("replicant halt-signal #{inspect(event)} #{inspect(metadata)}")
    else
      Logger.info("replicant #{inspect(event)} #{inspect(metadata)}")
    end
  end
end
