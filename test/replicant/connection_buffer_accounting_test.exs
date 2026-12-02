# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.ConnectionBufferAccountingTest do
  use ExUnit.Case, async: false

  alias Replicant.{Connection, FlowControl}

  test "payload bytes pause intake until the assembler drains without advancing the checkpoint" do
    slot = "buffer_pause_#{System.unique_integer([:positive])}"
    {:ok, _} = Registry.register(Replicant.Registry, {slot, :assembler}, nil)
    payload = <<?B, 2_000::64, 0::64, 7::32>>

    state = %Connection{
      slot_name: slot,
      checkpoint_lsn: 1_000,
      max_inflight_lag: byte_size(payload)
    }

    assert {:pause, [ack], state} = Connection.handle_data(frame(payload), state)
    assert_receive {:"$gen_cast", {:message, _, _, _, {epoch, bytes, messages, _queue}}}
    assert <<?r, 1_000::64, 1_000::64, 1_000::64, _::64, 0>> = ack
    assert state.flow.paused
    assert state.checkpoint_lsn == 1_000

    assert {:noreply, unchanged} =
             Connection.handle_info({:assembler_processed, make_ref(), bytes, messages}, state)

    assert unchanged == state

    {timer, token} = state.flow.timer
    Process.cancel_timer(timer)

    assert {:noreply, [ack], state} =
             Connection.handle_info({:flow_feedback, epoch, token}, state)

    assert <<?r, 1_000::64, 1_000::64, 1_000::64, _::64, 0>> = IO.iodata_to_binary(ack)

    assert {:resume, state} =
             Connection.handle_info({:assembler_processed, epoch, bytes, messages}, state)

    assert state.flow.timer == nil
    refute state.flow.paused
    assert state.checkpoint_lsn == 1_000
    assert {:noreply, ^state} = Connection.handle_info({:flow_feedback, epoch, token}, state)
  end

  test "a pause cancels its receive timer and resume starts a fresh generation" do
    slot = "buffer_watchdog_#{System.unique_integer([:positive])}"
    {:ok, _} = Registry.register(Replicant.Registry, {slot, :assembler}, nil)
    payload = <<?B, 2_000::64, 0::64, 7::32>>
    token = make_ref()
    message = {:receive_watchdog, token}
    timer = Process.send_after(self(), message, 60_000)
    on_exit(fn -> Process.cancel_timer(timer) end)

    state = %Connection{
      slot_name: slot,
      step: :streaming,
      max_inflight_lag: byte_size(payload),
      flow: %{FlowControl.new(60_000) | health_timer: {timer, token}}
    }

    assert {:pause, [_ack], paused} = Connection.handle_data(frame(payload), state)
    assert_receive {:"$gen_cast", {:message, _, _, _, {epoch, bytes, messages, _queue}}}
    assert paused.flow.health_timer == nil
    assert Process.read_timer(timer) == false
    assert {:noreply, ^paused} = Connection.handle_info(message, paused)

    assert {:resume, resumed} =
             Connection.handle_info({:assembler_processed, epoch, bytes, messages}, paused)

    {new_timer, new_token} = resumed.flow.health_timer
    on_exit(fn -> Process.cancel_timer(new_timer) end)
    assert new_token != token
    assert {:noreply, ^resumed} = Connection.handle_info(message, resumed)
  end

  test "message count bounds a queue of tiny messages" do
    slot = "buffer_count_#{System.unique_integer([:positive])}"
    {:ok, _} = Registry.register(Replicant.Registry, {slot, :assembler}, nil)
    state = %Connection{slot_name: slot}
    payload = <<?B, 2_000::64, 0::64, 7::32>>

    state =
      Enum.reduce(1..511, state, fn _, state ->
        assert {:noreply, state} = Connection.handle_data(frame(payload), state)
        state
      end)

    assert {:pause, [_ack], state} = Connection.handle_data(frame(payload), state)
    assert Replicant.FlowControl.queued_messages(state.flow) == 512
    assert {:noreply, state} = Connection.handle_disconnect(state)
    refute state.flow.paused
    assert Replicant.FlowControl.queued_messages(state.flow) == 512
  end

  test "a WAL segment gap is not buffered transaction data" do
    slot = "buffer_gap_#{System.unique_integer([:positive])}"
    {:ok, _} = Registry.register(Replicant.Registry, {slot, :assembler}, nil)

    state = %Connection{
      slot_name: slot,
      checkpoint_lsn: 1_000,
      checkpoint_state: :present,
      max_inflight_lag: 1_024
    }

    commit_lsn = 128 * 1_024 * 1_024
    begin_payload = <<?B, commit_lsn::64, 0::64, 7::32>>
    commit_payload = <<?C, 0::8, commit_lsn::64, commit_lsn + 1::64, 0::64>>

    assert {:noreply, state} =
             Connection.handle_data(
               <<?w, 1_000::64, 1_000::64, 0::64, begin_payload::binary>>,
               state
             )

    assert {:noreply, state} =
             Connection.handle_data(
               <<?w, commit_lsn::64, commit_lsn::64, 0::64, commit_payload::binary>>,
               state
             )

    assert state.checkpoint_lsn == 1_000
    assert_receive {:"$gen_cast", {:message, %Replicant.Decoder.Messages.Begin{}, _, _, _}}
    assert_receive {:"$gen_cast", {:message, %Replicant.Decoder.Messages.Commit{}, _, _, _}}
  end

  test "a pending sink commit keeps keepalive acknowledgement at the durable checkpoint" do
    slot = "buffer_pending_#{System.unique_integer([:positive])}"
    {:ok, _} = Registry.register(Replicant.Registry, {slot, :assembler}, nil)

    state = %Connection{
      slot_name: slot,
      checkpoint_lsn: 1_000,
      checkpoint_state: :present,
      in_txn: true,
      last_commit_lsn: 1_000,
      stream_floor_lsn: 1_000,
      max_inflight_lag: 1_024
    }

    commit_lsn = 128 * 1_024 * 1_024
    commit_payload = <<?C, 0::8, commit_lsn::64, commit_lsn + 1::64, 0::64>>

    assert {:noreply, state} =
             Connection.handle_data(
               <<?w, commit_lsn::64, commit_lsn::64, 0::64, commit_payload::binary>>,
               state
             )

    assert {:noreply, [ack], _state} =
             Connection.handle_data(<<?k, commit_lsn + 1::64, 0::64, 1::8>>, state)

    assert <<?r, 1_000::64, 1_000::64, 1_000::64, _clock::64, 0>> =
             IO.iodata_to_binary(ack)
  end

  test "only fresh completed-frame credits reset the stall clock, and stale timers are ignored" do
    flow = FlowControl.new() |> FlowControl.push(20) |> FlowControl.push(30)
    old = System.monotonic_time(:millisecond) - 10_000
    flow = %{flow | stall_since: old}
    assert FlowControl.processed(flow, make_ref(), 20, 1).stall_since == old
    assert FlowControl.processed(flow, flow.epoch, 0, 0).stall_since == old
    advanced = FlowControl.processed(flow, flow.epoch, 20, 1)
    assert advanced.stall_since > old
    assert FlowControl.processed(advanced, flow.epoch, 20, 1) == advanced
    assert FlowControl.processed(advanced, flow.epoch, 50, 2).stall_since == nil
    token = make_ref()
    state = %Connection{flow: %{flow | stall_timer: {make_ref(), token}}}

    assert {:noreply, ^state} =
             Connection.handle_info({:assembler_stall, make_ref(), token}, state)

    assert {:noreply, ^state} =
             Connection.handle_info({:assembler_stall, flow.epoch, make_ref()}, state)
  end

  defp frame(payload), do: <<?w, 1_000::64, 1_000::64, 0::64, payload::binary>>
end
