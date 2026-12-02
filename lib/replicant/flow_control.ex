# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.FlowControl do
  @moduledoc false

  # Cumulative, connection-generation-scoped credits cover the assembler mailbox.
  # They are independent of WAL positions and of durable checkpoint acknowledgements.
  @max_messages 512
  @max_feedback_interval_ms 5_000

  @type t :: %__MODULE__{
          receive_timeout: pos_integer() | :infinity,
          effective_receive_timeout: pos_integer() | :infinity,
          sender_timeout_ms: non_neg_integer(),
          watchdog_recovery: {:disconnect, reference()} | :reconnecting | nil,
          slot_wait: {reference(), reference(), integer()} | nil,
          last_received: integer() | nil,
          health_timer: {reference(), reference()} | nil,
          probing: boolean(),
          epoch: reference() | nil,
          reconnect_barrier: reference() | nil,
          queue: :atomics.atomics_ref() | nil,
          paused_at: integer() | nil,
          feedback_interval_ms: pos_integer(),
          stall_since: integer() | nil,
          stall_timer: {reference(), reference()} | nil,
          sent_bytes: non_neg_integer(),
          sent_messages: non_neg_integer(),
          processed_bytes: non_neg_integer(),
          processed_messages: non_neg_integer(),
          paused: boolean(),
          timer: {reference(), reference()} | nil
        }

  defstruct receive_timeout: :infinity,
            effective_receive_timeout: :infinity,
            sender_timeout_ms: 0,
            watchdog_recovery: nil,
            slot_wait: nil,
            last_received: nil,
            health_timer: nil,
            probing: false,
            epoch: nil,
            reconnect_barrier: nil,
            queue: nil,
            paused_at: nil,
            feedback_interval_ms: @max_feedback_interval_ms,
            stall_since: nil,
            stall_timer: nil,
            sent_bytes: 0,
            sent_messages: 0,
            processed_bytes: 0,
            processed_messages: 0,
            paused: false,
            timer: nil

  def new(timeout \\ :infinity),
    do: %__MODULE__{
      epoch: make_ref(),
      queue: :atomics.new(1, []),
      receive_timeout: timeout,
      effective_receive_timeout: timeout
    }

  def with_sender_timeout(flow, 0), do: %{flow | feedback_interval_ms: @max_feedback_interval_ms}

  def with_sender_timeout(flow, timeout_ms) when is_integer(timeout_ms) and timeout_ms > 0 do
    # The server can already be halfway to its timeout when intake pauses.
    interval = timeout_ms |> div(4) |> max(1) |> min(@max_feedback_interval_ms)
    %{flow | feedback_interval_ms: interval}
  end

  def push(%{epoch: nil} = flow, bytes) do
    push(%{flow | epoch: make_ref(), queue: :atomics.new(1, [])}, bytes)
  end

  def push(flow, bytes) do
    :atomics.add(flow.queue, 1, 1)

    since =
      if queued_messages(flow) == 0,
        do: System.monotonic_time(:millisecond),
        else: flow.stall_since

    %{
      flow
      | sent_bytes: flow.sent_bytes + bytes,
        sent_messages: flow.sent_messages + 1,
        stall_since: since
    }
  end

  def processed(flow, epoch, bytes, messages)
      when epoch == flow.epoch and bytes >= flow.processed_bytes and
             bytes <= flow.sent_bytes and messages >= flow.processed_messages and
             messages <= flow.sent_messages do
    since =
      cond do
        messages == flow.sent_messages -> nil
        messages > flow.processed_messages -> System.monotonic_time(:millisecond)
        true -> flow.stall_since
      end

    %{flow | processed_bytes: bytes, processed_messages: messages, stall_since: since}
  end

  def processed(flow, _epoch, _bytes, _messages), do: flow

  def queued_bytes(flow), do: flow.sent_bytes - flow.processed_bytes
  def queued_messages(flow), do: flow.sent_messages - flow.processed_messages

  def full?(flow, limit),
    do: queued_bytes(flow) >= limit or queued_messages(flow) >= @max_messages

  def drained?(flow, limit),
    do: queued_bytes(flow) <= div(limit, 2) and queued_messages(flow) <= div(@max_messages, 2)
end
