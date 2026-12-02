# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.PipelineTest do
  use ExUnit.Case, async: false

  alias Replicant.Error

  defmodule StateMirrorEmpty do
    @behaviour Replicant.Sink
    @impl true
    def checkpoint, do: {:ok, nil}
    @impl true
    def handle_transaction(_txn), do: {:ok, 0}
  end

  # Point at a refused port: with sync_connect: false the pipeline starts without a
  # live PG; the Connection retries asynchronously (offline structure test only).
  @conn [hostname: "127.0.0.1", port: 1, username: "u", password: "p", database: "d"]

  defp opts(slot, extra) do
    [connection: @conn, slot_name: slot, publication: "orders_pub", sink: StateMirrorEmpty] ++
      extra
  end

  defp wait_gone(slot, tries \\ 100) do
    cond do
      tries == 0 -> :timeout
      Registry.lookup(Replicant.Registry, {slot, :pipeline}) == [] -> :ok
      true -> Process.sleep(20) && wait_gone(slot, tries - 1)
    end
  end

  test "the go-forward guard refuses a state-mirror sink from an empty checkpoint (nothing started)" do
    assert {:error, :go_forward_required} = Replicant.start_link(opts("pl_guard", []))
    assert Registry.lookup(Replicant.Registry, {"pl_guard", :pipeline}) == []
  end

  test "rejects an invalid slot identifier before starting anything" do
    assert {:error, :invalid_identifier} = Replicant.start_link(opts("bad'; DROP", []))
  end

  test "rejects a misspelled origin before starting a pipeline" do
    on_exit(fn -> Replicant.stop("pl_misspelled") end)

    assert {:error, %Error{reason: :config_invalid, shape: "option=unknown"}} =
             Replicant.start_link(opts("pl_misspelled", orign: :none, go_forward_only: true))

    assert Registry.lookup(Replicant.Registry, {"pl_misspelled", :pipeline}) == []
  end

  test "rejects options that are not a keyword list" do
    assert {:error, :config_invalid} = Replicant.start_link(%{})
  end

  test "starts a supervised pipeline (Connection + AssemblerServer registered) then stops it" do
    assert {:ok, pid} = Replicant.start_link(opts("pl_ok", go_forward_only: true))
    assert is_pid(pid)
    assert [{^pid, _}] = Registry.lookup(Replicant.Registry, {"pl_ok", :pipeline})
    assert [{_conn, _}] = Registry.lookup(Replicant.Registry, {"pl_ok", :connection})
    assert [{_asm, _}] = Registry.lookup(Replicant.Registry, {"pl_ok", :assembler})

    assert :ok = Replicant.stop("pl_ok")
    assert :ok = wait_gone("pl_ok")
  end

  test "Supervisor.halt/2 tears the pipeline down permanently (temporary child → no restart)" do
    {:ok, pid} = Replicant.start_link(opts("pl_halt", go_forward_only: true))
    ref = Process.monitor(pid)

    Replicant.Supervisor.halt("pl_halt", :slot_invalidated)

    assert_receive {:DOWN, ^ref, :process, ^pid, _reason}, 2000
    assert :ok = wait_gone("pl_halt")
    # Not restarted: no pipeline child re-registers under the slot.
    assert Registry.lookup(Replicant.Registry, {"pl_halt", :pipeline}) == []
  end

  test "lib-mode config starts a CheckpointStore child registered by slot" do
    config = %{
      connection: [hostname: "127.0.0.1", port: 1],
      slot_name: "pl_lib_#{System.unique_integer([:positive])}",
      publication: "p",
      sink: Replicant.Test.RecordingSink,
      go_forward_only: false,
      snapshot: false,
      max_inflight_lag: 64 * 1024 * 1024,
      checkpoint_store: [connection: [hostname: "127.0.0.1", port: 1], table: "cp"]
    }

    {:ok, _sup} = Replicant.Pipeline.start_link(config)
    on_exit(fn -> Replicant.Supervisor.stop_pipeline(config.slot_name) end)

    assert [{_pid, _}] =
             Registry.lookup(Replicant.Registry, {config.slot_name, :checkpoint_store})
  end

  test "sink-owned config starts NO CheckpointStore child" do
    config = %{
      connection: [hostname: "127.0.0.1", port: 1],
      slot_name: "pl_owned_#{System.unique_integer([:positive])}",
      publication: "p",
      sink: Replicant.Test.RecordingSink,
      go_forward_only: false,
      snapshot: false,
      max_inflight_lag: 64 * 1024 * 1024,
      checkpoint_store: nil
    }

    {:ok, _sup} = Replicant.Pipeline.start_link(config)
    on_exit(fn -> Replicant.Supervisor.stop_pipeline(config.slot_name) end)

    assert [] == Registry.lookup(Replicant.Registry, {config.slot_name, :checkpoint_store})
  end

  test "lib-mode batch config threads the normalised batch policy to the AssemblerServer" do
    slot = "pl_batch_#{System.unique_integer([:positive])}"
    batch = [max_transactions: 7, max_delay_ms: 250, max_span: 16_000_000]

    config = %{
      connection: [hostname: "127.0.0.1", port: 1],
      slot_name: slot,
      publication: "p",
      sink: Replicant.Test.RecordingSink,
      go_forward_only: false,
      snapshot: false,
      max_inflight_lag: 64 * 1024 * 1024,
      checkpoint_store: [connection: [hostname: "127.0.0.1", port: 1], table: "cp"],
      batch: batch
    }

    {:ok, _sup} = Replicant.Pipeline.start_link(config)
    on_exit(fn -> Replicant.Supervisor.stop_pipeline(slot) end)

    [{asm_pid, _}] = Registry.lookup(Replicant.Registry, {slot, :assembler})
    assert :sys.get_state(asm_pid).asm.batch == batch
  end
end
