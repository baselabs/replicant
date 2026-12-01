# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.Supervisor do
  @moduledoc """
  The top `DynamicSupervisor` — one child per running pipeline (a
  `Replicant.Pipeline` supervisor). Pipelines run as **`:temporary`** children:
  a fail-closed halt terminates one permanently (no restart), while transient
  crashes are recovered inside each `Pipeline`'s own `:one_for_all` strategy.
  """
  use DynamicSupervisor

  @doc """
  Starts the top-level `DynamicSupervisor` (named `Replicant.Supervisor`) that owns every running
  pipeline (one `:temporary` child per `Replicant.start_link/1`, so a fail-closed halt is permanent
  — restart is explicit). Generally started by the `replicant` OTP application, not called directly.
  """
  @spec start_link(term()) :: Supervisor.on_start()
  def start_link(init_arg \\ []) do
    DynamicSupervisor.start_link(__MODULE__, init_arg, name: __MODULE__)
  end

  @impl true
  def init(_init_arg), do: DynamicSupervisor.init(strategy: :one_for_one)

  @doc """
  Start a pipeline as a `:temporary` child — a fail-closed halt (`halt/2`) must
  terminate it permanently, so the DynamicSupervisor must not restart it.
  """
  @spec start_pipeline(Replicant.Config.t()) :: DynamicSupervisor.on_start_child()
  def start_pipeline(config) do
    spec = %{
      id: {Replicant.Pipeline, config.slot_name},
      start: {Replicant.Pipeline, :start_link, [config]},
      type: :supervisor,
      restart: :temporary
    }

    DynamicSupervisor.start_child(__MODULE__, spec)
  end

  @doc "Terminate a running pipeline by slot name (idempotent)."
  @spec stop_pipeline(String.t()) :: :ok
  def stop_pipeline(slot_name), do: terminate(slot_name)

  @doc """
  Fail-closed halt of a pipeline from *within* its own tree. Terminates the whole
  pipeline permanently (it is a `:temporary` DynamicSupervisor child → no
  restart). The teardown runs in an **unlinked spawned process** to avoid the
  self-termination deadlock — a child process cannot synchronously stop its own
  ancestor supervisor. The caller owns the distinguishing telemetry
  (`:slot_invalidated` / `:sink :failed` / `:schema_change :halted`); `halt/2`
  emits `[:replicant, :pipeline, :halted]` with the slot and structural atom reason
  (plus `kind` for a two-atom reason), then starts teardown and returns immediately.
  Arbitrary reason details are discarded.
  """
  @spec halt(String.t(), term()) :: :ok
  def halt(slot_name, reason) do
    Replicant.Telemetry.event(
      [:replicant, :pipeline, :halted],
      %{},
      Map.put(halt_metadata(reason), :slot_name, slot_name)
    )

    _pid = spawn(fn -> terminate(slot_name) end)
    :ok
  end

  # Only fixed atom classes survive. Never forward a raw error message, numeric
  # lag, row value, or nested term supplied by a caller as a halt reason.
  defp halt_metadata({kind, reason}) when is_atom(kind) and is_atom(reason),
    do: %{kind: kind, reason: reason}

  defp halt_metadata(%Replicant.Error{reason: reason}) when is_atom(reason),
    do: %{reason: reason}

  defp halt_metadata({kind, _detail}) when is_atom(kind), do: %{reason: kind}
  defp halt_metadata({reason}) when is_atom(reason), do: %{reason: reason}
  defp halt_metadata(reason) when is_atom(reason), do: %{reason: reason}
  defp halt_metadata(_other), do: %{reason: :pipeline_halted}

  defp terminate(slot_name) do
    case Registry.lookup(Replicant.Registry, {slot_name, :pipeline}) do
      [{pid, _value}] -> _ = DynamicSupervisor.terminate_child(__MODULE__, pid)
      [] -> :ok
    end

    :ok
  end
end
