# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.Assembler.Streaming do
  @moduledoc false

  # Proto-v2 streaming reassembly + aggregate-resident spill (spec §5/§8), extracted from
  # `Replicant.Assembler` as a module of pure functions on the shared `%Assembler{}` struct.
  # The struct shape is UNCHANGED; `Assembler` delegates. The sink-dispatch + Rule-1 scrub
  # cluster stays in `Assembler` — this module holds NO sink-call rescue, so a streaming-row
  # raise (e.g. a casting fault) is still caught by `handle_message/2`'s outer rescue in Core.
  # Rule-1 telemetry/`%Error{}` sites that live in the moved functions are value-free (counts
  # + allowlisted reasons) and move WITH the functions.

  alias Replicant.{Assembler, Decoder.Messages, Error, Spill, Telemetry, Transaction}

  alias Messages.{Message, StreamAbort, StreamCommit, StreamStart, StreamStop}

  # Wire bytes are charged once after appending. Separate row/message counters let
  # spilling release only row payloads and aborts release exactly the discarded tail.
  def account_bytes(buf, top, bytes) do
    {subxid, kind} = latest_entry(buf, top)
    counters = Map.update(Map.fetch!(buf, kind), subxid, bytes, &(&1 + bytes))

    buf
    |> Map.put(kind, counters)
    |> Map.put(:byte_size, buf.byte_size + bytes)
    |> Map.put(:resident_bytes, buf.resident_bytes + bytes)
  end

  defp latest_entry(%{changes: [{sx, change} | _], messages: [msg | _]}, _top) do
    if change.ordinal > msg.ordinal, do: {sx, :change_bytes}, else: {msg.xid, :message_bytes}
  end

  defp latest_entry(%{changes: [{sx, _} | _]}, _top), do: {sx, :change_bytes}
  defp latest_entry(%{messages: [msg | _]}, _top), do: {msg.xid, :message_bytes}
  defp latest_entry(_buf, top), do: {top, :change_bytes}

  # --- aggregate-resident spill (spec §5) ---

  # Aggregate-resident spill (spec §5): keep total in-memory reassembly ≈ max_inflight_lag. When the
  # sum of per-buffer resident bytes crosses the bound, flush the LARGEST buffer's tail to its spill
  # file. A no-op when spill is not configured. `observe_bytes` runs OUTSIDE handle_message/2's
  # value-free rescue, so a spill I/O fault is scrubbed to a value-free flag here, not raised.
  def maybe_spill(%Assembler{spill: nil} = asm), do: {:ok, asm}
  def maybe_spill(%Assembler{spill_fault: %Error{}} = asm), do: {:ok, asm}

  def maybe_spill(%Assembler{stream_txns: streams} = asm) when map_size(streams) == 0,
    do: {:ok, asm}

  def maybe_spill(%Assembler{spill: spill} = asm) do
    budget = asm.max_inflight_lag || Replicant.Connection.default_max_inflight_lag()
    ordinary = Assembler.ordinary_transaction_bytes(asm)
    combined = budget + Keyword.fetch!(spill, :max_spill_bytes)

    # A committed batch can flush independently. Reclaim streamed rows when
    # the open transactions alone would breach either resident ceiling.
    spill_to_fit(asm, ordinary, budget, combined)
  end

  defp spill_to_fit(asm, ordinary, budget, combined) do
    streamed = Assembler.buffered_bytes(asm) - ordinary - asm.batch_bytes

    if ordinary <= combined and (streamed > budget or ordinary + streamed > combined) do
      case spill_largest(asm) do
        {:ok, ^asm} -> {:ok, asm}
        {:ok, spilled} -> spill_to_fit(spilled, ordinary, budget, combined)
        result -> result
      end
    else
      {:ok, asm}
    end
  end

  defp spill_largest(%Assembler{stream_txns: streams} = asm) do
    candidate =
      streams
      |> Enum.reject(fn {_xid, buf} -> buf.changes == [] end)
      |> Enum.max_by(fn {_xid, buf} -> Enum.sum(Map.values(buf.change_bytes)) end, fn -> nil end)

    case candidate do
      nil -> {:ok, asm}
      {top, buf} -> spill_buffer(asm, top, buf)
    end
  end

  defp spill_buffer(%Assembler{spill: spill} = asm, top, buf) do
    limit = Keyword.fetch!(spill, :max_spill_bytes)
    remaining = limit - asm.spilled_total

    case ensure_spill_open(asm, top, buf) do
      {:ok, handle} ->
        write_spill_tail(asm, top, buf, handle, remaining)

      {:error, error} ->
        {:halt, error, asm}
    end
  end

  defp write_spill_tail(asm, top, buf, handle, remaining) do
    case append_tail(handle, Enum.reverse(buf.changes), remaining) do
      {:ok, wrote} ->
        Telemetry.event([:replicant, :stream, :spilled], %{}, %{
          byte_size: wrote,
          change_count: 0
        })

        {:ok, record_spill(asm, top, clear_spilled_tail(buf), handle, wrote)}

      {:exhausted, wrote, frame_size} ->
        Telemetry.event([:replicant, :stream, :spill_exhausted], %{}, %{
          byte_size: asm.spilled_total + wrote + frame_size,
          reason: :spill_exhausted
        })

        asm = record_spill(asm, top, buf, handle, wrote)
        {:halt, %Error{reason: :spill_exhausted}, asm}

      {:error, error, wrote} ->
        {:halt, error, record_spill(asm, top, buf, handle, wrote)}
    end
  end

  defp ensure_spill_open(asm, top, %{spill: nil}),
    do: Spill.open(Keyword.fetch!(asm.spill, :dir), asm.slot_name, top)

  defp ensure_spill_open(_asm, _top, %{spill: handle}), do: {:ok, handle}

  defp clear_spilled_tail(buf) do
    by_subxid =
      Enum.reduce(buf.changes, buf.spilled_by_subxid, fn {sx, _change}, counts ->
        Map.update(counts, sx, 1, &(&1 + 1))
      end)

    %{
      buf
      | changes: [],
        resident_bytes: Enum.sum(Map.values(buf.message_bytes)),
        change_bytes: %{},
        spilled_by_subxid: by_subxid
    }
  end

  defp record_spill(asm, top, buf, handle, wrote) do
    buf = %{buf | spill: handle, spilled_bytes: buf.spilled_bytes + wrote}

    %{
      asm
      | stream_txns: Map.put(asm.stream_txns, top, buf),
        spilled_total: asm.spilled_total + wrote
    }
  end

  defp append_tail(handle, tagged_changes, remaining) do
    Enum.reduce_while(tagged_changes, {:ok, 0}, fn {subxid, change}, {:ok, wrote} ->
      case Spill.append(handle, subxid, change, remaining - wrote) do
        {:ok, size} -> {:cont, {:ok, wrote + size}}
        {:exhausted, size} -> {:halt, {:exhausted, wrote, size}}
        {:error, error} -> {:halt, {:error, error, wrote}}
      end
    end)
  end

  # --- streamed-commit delivery (spec §5/§7) — moved from Assembler ---

  def deliver_or_skip_stream(%Assembler{} = asm, top, buf, lsn, ts) do
    resident = Enum.reject(buf.changes, fn {sx, _c} -> MapSet.member?(buf.aborted, sx) end)

    spilled_live =
      Enum.reduce(buf.spilled_by_subxid, 0, fn {sx, c}, acc ->
        if MapSet.member?(buf.aborted, sx), do: acc, else: acc + c
      end)

    # pgoutput tags streamed messages with the top-level xid, even inside a savepoint.
    # The decoder can drop a message only when the wire identifies its aborted subxid.
    # Messages still ride a transaction even when it carries zero row-changes — the v1
    # path (Begin→Message→Commit) delivers exactly that (effect-once, spec §7.1). A message-bearing
    # txn is therefore v1-DISTINGUISHABLE and must NOT be empty-suppressed, or the message is
    # silently lost (regression: the suppression keyed on row-changes alone).
    live_messages = buf.messages

    cond do
      resident == [] and spilled_live == 0 and live_messages == [] ->
        with {:ok, asm} <- discard_stream(asm, top, buf) do
          suppress_empty_stream_commit(asm, lsn)
        end

      buf.spill == nil ->
        {changes, change_count} = replay_resident(resident, lsn)
        asm = drop_stream(asm, top)
        deliver_stream_commit(asm, lsn, ts, buf.byte_size, changes, change_count, live_messages)

      true ->
        # Close the writer before handing a lazy reader to the sink or batch.
        :ok = Spill.close(buf.spill)
        reader = Spill.Reader.new(buf.spill.path, resident, buf.aborted, lsn)
        deliver_spilled_stream_commit(drop_stream(asm, top), lsn, ts, buf, reader)
    end
  end

  defp drop_stream(asm, top) do
    current = if asm.current_stream_xid == top, do: nil, else: asm.current_stream_xid
    %{asm | stream_txns: Map.delete(asm.stream_txns, top), current_stream_xid: current}
  end

  def discard_stream(asm, top, %{spill: nil}), do: {:ok, drop_stream(asm, top)}

  def discard_stream(asm, top, buf) do
    case Spill.discard(buf.spill) do
      :ok ->
        {:ok, drop_stream(%{asm | spilled_total: asm.spilled_total - buf.spilled_bytes}, top)}

      {:error, error} ->
        {:halt, error, asm}
    end
  end

  # Replay the newest-first resident tail into commit order in ONE pass (`Enum.reverse` then
  # `Enum.map_reduce`), stamping the commit-granularity commit_lsn (streamed changes have no LSN
  # before commit, spec §5) and yielding the change_count from the same traversal. The `ordinal` is
  # PRESERVED (stamped at accumulation from the shared per-txn counter, so it interleaves with any
  # transactional message's ordinal) — never re-numbered here; the counter is only a change tally.
  # Extracted VERBATIM from the shipped StreamCommit body to keep `deliver_or_skip_stream` within
  # credo's nesting depth (mirrors the `deliver_stream_commit` extraction).
  def replay_resident(resident, lsn) do
    resident
    |> Enum.reverse()
    |> Enum.map_reduce(0, fn {_subxid, change}, count ->
      {%{change | commit_lsn: lsn}, count + 1}
    end)
  end

  # Deliver a SPILLED streamed txn as a lazy `Spill.Reader` %Transaction{} (spec §5): the sink forces
  # the enumeration inside its own call (single-pass; disk frames then resident tail, aborted subxids
  # rejected, commit_lsn + ordinals stamped by the Reader). `change_count` is unknown without forcing
  # the lazy reader, so the `[:stream, :committed]` telemetry omits it (the allowlist permits a
  # subset). Pre-skip at/below the watermark (effect-once, §2) — delete the file, no delivery — else
  # deliver via the shared apply_sink path, threading the spill PATH so cleanup happens after durable
  # delivery (per-txn / lib+batch delete the file; sink-owned batch keeps it until flush, Task 8).
  def deliver_spilled_stream_commit(%Assembler{} = asm, lsn, ts, buf, reader) do
    buf_messages = buf.messages

    txn = %Transaction{
      commit_lsn: lsn,
      commit_timestamp: ts,
      changes: reader,
      messages: buf_messages
    }

    Telemetry.event([:replicant, :stream, :committed], %{}, %{
      commit_lsn: lsn,
      byte_size: buf.byte_size
    })

    spill = {buf.spill.path, buf.spilled_bytes}

    if Assembler.skip?(asm, txn) do
      with {:ok, asm} <- Assembler.release_committed_spill(asm, spill) do
        {:skipped, lsn, asm}
      end
    else
      Assembler.apply_sink(asm, txn, spill)
    end
  end

  # The non-empty StreamCommit delivery path (the pre-computed `change_count` comes from the replay
  # map_reduce): emit the assembled + stream:committed telemetry, then pre-skip at/below the watermark
  # (effect-once, §2) else deliver via the shared apply_sink/2 — a separate clause to keep the
  # StreamCommit body within credo's nesting depth. An empty streamed txn never reaches here (it is
  # suppressed in the StreamCommit clause, spec §7).
  def deliver_stream_commit(asm, lsn, ts, byte_size, changes, change_count, buf_messages) do
    txn = %Transaction{
      commit_lsn: lsn,
      commit_timestamp: ts,
      changes: changes,
      messages: buf_messages
    }

    Telemetry.event([:replicant, :transaction, :assembled], %{}, %{
      change_count: change_count,
      commit_lsn: lsn,
      byte_size: byte_size,
      lag_ms: Assembler.lag_ms(ts)
    })

    Telemetry.event([:replicant, :stream, :committed], %{}, %{
      change_count: change_count,
      commit_lsn: lsn,
      byte_size: byte_size
    })

    if Assembler.skip?(asm, txn) do
      {:skipped, lsn, asm}
    else
      Assembler.apply_sink(asm, txn)
    end
  end

  # A state mirror can release filtered WAL, but only after any earlier batched data
  # is durable. An append log must retain its last delivered LSN even after the flush
  # so the slot origin can still detect an external advance.
  def suppress_empty_stream_commit(%Assembler{} = asm, lsn) do
    if Assembler.batch_pending?(asm) and Replicant.Sink.sink_kind(asm.sink) == :state_mirror do
      asm = %{asm | pending_lsn: lsn}

      if lsn - Assembler.span_base(asm) >= Keyword.fetch!(asm.batch, :max_span),
        do: {:flush, :max_span, asm},
        else: {:buffered, asm}
    else
      {:skipped_empty, lsn, asm}
    end
  end

  # --- streamed-message handling (spec §5/§8) — moved from Assembler.do_handle_message ---
  # Core's `do_handle_message` keeps the clause HEADS (delegating here) so the load-bearing clause
  # ordering — the xid-guarded streamed-row clauses and the `txn: nil` "row before Begin" guard —
  # is preserved exactly. Only the bodies move.

  # StreamStart opens a per-xid buffer (spec §5). The §8 halt matrix: more than max_concurrent_txns
  # concurrent in-progress streamed transactions halts fail-closed with the spec-named reason so an
  # operator can distinguish a stream-count overflow (tune max_concurrent_txns) from a generic config
  # error.
  def handle_stream_start(%Assembler{} = asm, %StreamStart{xid: xid}) do
    cond do
      Map.has_key?(asm.stream_txns, xid) ->
        {:ok, %{asm | current_stream_xid: xid}}

      map_size(asm.stream_txns) >= (asm.max_concurrent_txns || 64) ->
        {:halt,
         %Error{reason: :too_many_streams, shape: "too many concurrent streamed transactions"},
         asm}

      true ->
        {:ok,
         %{
           asm
           | current_stream_xid: xid,
             stream_txns:
               Map.put(asm.stream_txns, xid, %{
                 changes: [],
                 messages: [],
                 byte_size: 0,
                 resident_bytes: 0,
                 change_bytes: %{},
                 message_bytes: %{},
                 spilled_bytes: 0,
                 spilled_by_subxid: %{},
                 aborted: MapSet.new(),
                 spill: nil,
                 seq: 0
               })
         }}
    end
  end

  def handle_stream_stop(%Assembler{} = asm, %StreamStop{}) do
    {:ok, %{asm | current_stream_xid: nil}}
  end

  # A recorded spill fault (a disk-ceiling breach or an I/O fault flagged on `spill_fault` by the
  # value-free observe_bytes/maybe_spill path, which runs OUTSIDE handle_message/2's rescue) halts
  # the stream fail-closed at its commit boundary (spec §8) — never deliver a transaction assembled
  # past a spill fault. Checked FIRST, before dispatching, so it preempts both the spilled and the
  # resident delivery paths.
  def handle_stream_commit(%Assembler{spill_fault: %Error{} = err} = asm, %StreamCommit{}),
    do: {:halt, err, asm}

  # StreamCommit: route the buffer to empty-suppression, in-memory replay, or lazy-Reader delivery
  # (deliver_or_skip_stream).
  def handle_stream_commit(%Assembler{} = asm, %StreamCommit{
        xid: top,
        commit_lsn: lsn,
        commit_timestamp: ts
      }) do
    case Map.fetch(asm.stream_txns, top) do
      :error ->
        {:halt, %Error{reason: :config_invalid, shape: "stream commit for unknown transaction"},
         asm}

      {:ok, buf} ->
        deliver_or_skip_stream(asm, top, buf, lsn, ts)
    end
  end

  # StreamAbort: whole-transaction (top == sub) discards the buffer + its spill file and decrements
  # spilled bytes; subtransaction (top != sub) drops just the aborted subxid's resident changes and
  # records it in `aborted` for spilled-frame replay filtering (spec §5). An unknown top halts.
  def handle_stream_abort(%Assembler{} = asm, %StreamAbort{xid: top, subxid: sub}) do
    case {Map.fetch(asm.stream_txns, top), top == sub} do
      {{:ok, buf}, true} ->
        Telemetry.event([:replicant, :stream, :aborted], %{}, %{reason: :stream_abort})
        discard_stream(asm, top, buf)

      {{:ok, buf}, false} ->
        # In-memory tail: reject-at-abort. Already-spilled frames can't be rejected from an
        # append-only file, so record `sub` in the aborted set — replay skips any spilled frame
        # tagged `sub` (spec §5).
        kept = Enum.reject(buf.changes, fn {subxid, _change} -> subxid == sub end)
        changes = Map.delete(buf.change_bytes, sub)

        buf = %{
          buf
          | changes: kept,
            change_bytes: changes,
            resident_bytes:
              Enum.sum(Map.values(changes)) + Enum.sum(Map.values(buf.message_bytes)),
            aborted: MapSet.put(buf.aborted, sub)
        }

        {:ok, %{asm | stream_txns: Map.put(asm.stream_txns, top, buf)}}

      {:error, _} ->
        {:halt, %Error{reason: :config_invalid, shape: "stream abort for unknown transaction"},
         asm}
    end
  end

  # A STREAMED transactional message (spec §7.1) carries `xid` and arrives inside an open stream
  # segment. The ordinal is the shared per-txn counter at attach (mirrors the v1 counter) so the
  # message interleaves correctly with the surrounding changes' ordinals (spec §5). `prefix`/
  # `content` are user bytes (Critical Rule 1) — carried on the %Message{} struct, never logged or
  # inspected here; the value-free boundary is Core's `handle_message/2` rescue (which still wraps
  # this call via the delegating clause).
  def handle_streamed_message(
        %Assembler{current_stream_xid: top} = asm,
        %Message{transactional?: true, xid: sx, lsn: lsn, prefix: prefix, content: content}
      )
      when is_integer(top) do
    buf = Map.fetch!(asm.stream_txns, top)

    msg = %Message{
      transactional?: true,
      lsn: lsn,
      prefix: prefix,
      content: content,
      xid: sx,
      ordinal: buf.seq
    }

    buf = %{buf | messages: [msg | buf.messages], seq: buf.seq + 1}
    {:ok, %{asm | stream_txns: Map.put(asm.stream_txns, top, buf)}}
  end
end
