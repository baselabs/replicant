# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.AssemblerTest.AcceptingSink do
  @moduledoc false
  @behaviour Replicant.Sink
  use Agent

  def start_link(_opts \\ []) do
    Agent.start_link(fn -> [] end, name: __MODULE__)
  end

  @impl Replicant.Sink
  def checkpoint, do: {:ok, nil}

  @impl Replicant.Sink
  def handle_transaction(%Replicant.Transaction{} = txn), do: {:ok, txn.commit_lsn}

  @impl Replicant.Sink
  def handle_schema_change(_sc, _ctx), do: :ok
end

defmodule Replicant.AssemblerTest.ThrowingSink do
  @moduledoc false
  @behaviour Replicant.Sink
  @impl true
  def checkpoint, do: {:ok, nil}
  @impl true
  def handle_transaction(_txn), do: throw(:sink_threw)
end

defmodule Replicant.AssemblerTest.ExitingSink do
  @moduledoc false
  @behaviour Replicant.Sink
  @impl true
  def checkpoint, do: {:ok, nil}
  # exit reason embeds the whole transaction — mimics a GenServer.call/Agent timeout
  # whose call args carry the row values (the Critical-Rule-1 leak vector).
  @impl true
  def handle_transaction(txn), do: exit({:sink_down, txn})
end

defmodule Replicant.AssemblerTest.RaisingSink do
  @moduledoc false
  @behaviour Replicant.Sink
  @impl true
  def checkpoint, do: {:ok, nil}
  @impl true
  def handle_transaction(_txn), do: raise("sink boom")
end

defmodule Replicant.AssemblerTest.ExitCheckpointSink do
  @moduledoc false
  @behaviour Replicant.Sink
  # checkpoint/0 exits (e.g. a GenServer.call to a dead checkpoint-store process)
  @impl true
  def checkpoint, do: exit(:checkpoint_store_down)
  @impl true
  def handle_transaction(txn), do: {:ok, txn.commit_lsn}
end

defmodule Replicant.AssemblerTest do
  # One announced relation for the batch-fixture helpers: their filler txns must carry a
  # REAL change, because an EMPTY commit no longer opens/counts a batch (pre-PG15
  # empty-transaction suppression — OBSERVED live on 12.22, 2026-09-30).
  @batch_rel %Replicant.Decoder.Messages.Relation{
    id: 1,
    namespace: "public",
    name: "batch_t",
    replica_identity: :default,
    columns: [
      %Replicant.Decoder.Messages.Relation.Column{
        name: "id",
        type: "int4",
        flags: [:key],
        type_modifier: -1
      }
    ]
  }

  use ExUnit.Case, async: false

  alias Replicant.{
    Assembler,
    Change,
    Decoder.Messages,
    SchemaChange,
    Test.RecordingSink,
    Transaction
  }

  alias Replicant.AssemblerTest.AcceptingSink

  @lsn 0x10

  defp begin_msg, do: %Messages.Begin{final_lsn: @lsn, commit_timestamp: nil, xid: 1}

  defp commit_msg,
    do: %Messages.Commit{
      lsn: @lsn,
      end_lsn: @lsn,
      commit_timestamp: ~U[2026-07-04 00:00:00Z],
      flags: []
    }

  defp relation_msg(columns, id \\ 16_384, identity \\ :default) do
    %Messages.Relation{
      id: id,
      namespace: "public",
      name: "orders",
      replica_identity: identity,
      columns: columns
    }
  end

  defp col(name, type, flags \\ []),
    do: %Messages.Relation.Column{
      name: name,
      type: type,
      flags: flags,
      type_modifier: -1
    }

  setup do
    start_supervised!(RecordingSink)
    RecordingSink.reset()
    :ok
  end

  describe "full transaction cycle (synchronous sink apply)" do
    test "Begin → Relation → Insert → Commit yields a Transaction with commit_lsn and one Change" do
      asm = Assembler.new(RecordingSink)

      {:ok, asm} = Assembler.handle_message(asm, begin_msg())

      {:ok, asm} =
        Assembler.handle_message(
          asm,
          relation_msg([col("id", "int4", [:key]), col("status", "text")])
        )

      insert = %Messages.Insert{relation_id: 16_384, tuple_data: {<<0, 0, 0, 1>>, "paid"}}
      {:ok, asm} = Assembler.handle_message(asm, insert)

      assert {:transaction, %Transaction{commit_lsn: @lsn} = txn, returned_lsn, _asm} =
               Assembler.handle_message(asm, commit_msg())

      assert returned_lsn == @lsn

      assert [%Change{op: :insert, table: "orders", record: record, columns: columns}] =
               txn.changes

      assert record["status"] == "paid"
      # spec §10: keys stay binaries through the real decode→assemble producer path
      # (no String.to_atom) — the non-vacuous string-key guard the seam table assigns here.
      assert Enum.all?(Map.keys(record), &is_binary/1)
      # change.columns carries the relation's per-column metadata (memoized at
      # relation-cache time), projected to Change.Column structs.
      assert Enum.map(columns, & &1.name) == ["id", "status"]
      assert Enum.map(columns, & &1.type) == ["int4", "text"]
      assert hd(columns).flags == [:key]
      # watermark-int: the sink was dispatched exactly once with the txn
      assert [{@lsn, [_change]}] = RecordingSink.seen()
    end
  end

  describe "unchanged TOAST (spec §7) — the sentinel never masquerades as a value" do
    test "an unchanged-TOAST column is in `unchanged`, ABSENT from `record`" do
      asm = Assembler.new(RecordingSink)
      {:ok, asm} = Assembler.handle_message(asm, begin_msg())

      {:ok, asm} =
        Assembler.handle_message(
          asm,
          relation_msg([col("id", "int4", [:key]), col("payload", "text")])
        )

      # tuple_data: id=1 (text "1"), payload = :unchanged_toast sentinel
      update = %Messages.Update{relation_id: 16_384, tuple_data: {"1", :unchanged_toast}}
      {:ok, asm} = Assembler.handle_message(asm, update)

      {:transaction, %Transaction{changes: [change]}, @lsn, _} =
        Assembler.handle_message(asm, commit_msg())

      assert change.op == :update
      assert "payload" in change.unchanged
      refute Map.has_key?(change.record, "payload"), "TOAST sentinel must not appear in record"
      # id is int4 → cast_value("1", "int4") returns the integer 1 (verified against
      # walex casting: Integer.parse("1") → {1, ""}). Asserting the cast happened also
      # proves materialize/2 ran the value through the caster.
      assert change.record["id"] == 1
    end
  end

  describe "watermark skip (spec §2) — re-delivered transaction is not re-dispatched" do
    test "a transaction whose commit_lsn <= checkpoint is skipped, not applied" do
      # Sink already checkpointed AT the txn's LSN → re-delivery must skip.
      RecordingSink
      |> stub_checkpoint(@lsn)

      asm = Assembler.new(RecordingSink)
      {:ok, asm} = Assembler.handle_message(asm, begin_msg())
      {:ok, asm} = Assembler.handle_message(asm, relation_msg([col("id", "int4", [:key])]))

      {:ok, asm} =
        Assembler.handle_message(asm, %Messages.Insert{relation_id: 16_384, tuple_data: {"1"}})

      assert {:skipped, @lsn, _asm} = Assembler.handle_message(asm, commit_msg())
      # the sink was NOT dispatched
      assert RecordingSink.seen() == []
    end
  end

  describe "lib mode (checkpoint-store)" do
    defmodule OkSink do
      # No @behaviour — checkpoint/0 is still mandatory at this commit point (Task 10).
      def handle_transaction(%Replicant.Transaction{} = txn), do: {:ok, txn.commit_lsn}
    end

    alias Replicant.Decoder.Messages.{Begin, Commit, Message}

    test "a committed txn writes the checkpoint via the writer BEFORE returning, and advances the in-memory watermark" do
      parent = self()

      writer = fn lsn ->
        send(parent, {:wrote, lsn})
        :ok
      end

      asm = Assembler.new(OkSink, mode: :lib, checkpoint_writer: writer, lib_checkpoint: nil)

      {:ok, asm} = Assembler.handle_message(asm, @batch_rel)
      {:ok, asm} = Assembler.handle_message(asm, %Begin{final_lsn: 100, xid: 1})

      # a real change (an empty commit is suppressed, pre-PG15 wire behavior)
      {:ok, asm} =
        Assembler.handle_message(
          asm,
          %Replicant.Decoder.Messages.Insert{relation_id: 1, tuple_data: {"1"}}
        )

      assert {:transaction, _txn, 100, asm} =
               Assembler.handle_message(asm, %Commit{lsn: 100, commit_timestamp: nil})

      assert_received {:wrote, 100}
      assert asm.lib_checkpoint == 100
    end

    test "a re-delivered txn <= the in-memory watermark is pre-skipped (no writer call)" do
      parent = self()

      writer = fn lsn ->
        send(parent, {:wrote, lsn})
        :ok
      end

      asm = Assembler.new(OkSink, mode: :lib, checkpoint_writer: writer, lib_checkpoint: 100)

      {:ok, asm} = Assembler.handle_message(asm, %Begin{final_lsn: 50, xid: 2})

      assert {:skipped, 50, _asm} =
               Assembler.handle_message(asm, %Commit{lsn: 50, commit_timestamp: nil})

      refute_received {:wrote, _}
    end

    test "a v1 transaction with no changes or messages is suppressed" do
      parent = self()

      writer = fn lsn ->
        send(parent, {:wrote, lsn})
        :ok
      end

      asm = Assembler.new(OkSink, mode: :lib, checkpoint_writer: writer, lib_checkpoint: nil)

      {:ok, asm} = Assembler.handle_message(asm, %Begin{final_lsn: 300, xid: 9})

      assert {:skipped_empty, 300, _asm} =
               Assembler.handle_message(asm, %Commit{lsn: 300, commit_timestamp: nil})

      # no sink call and no checkpoint write for the empty txn
      refute_received {:wrote, _}
    end

    test "an empty v1 transaction CARRYING a transactional message still delivers (v1-distinguishable, spec §7.1)" do
      # The suppression's red line: a message-bearing transaction is NOT empty — the streamed
      # path's own regression note (a message silently lost by row-count-only suppression)
      # binds the v1 fix the same way.
      parent = self()

      writer = fn lsn ->
        send(parent, {:wrote, lsn})
        :ok
      end

      asm = Assembler.new(OkSink, mode: :lib, checkpoint_writer: writer, lib_checkpoint: nil)

      {:ok, asm} = Assembler.handle_message(asm, %Begin{final_lsn: 400, xid: 10})

      {:ok, asm} =
        Assembler.handle_message(
          asm,
          %Message{transactional?: true, lsn: 399, prefix: "p", content: <<1>>}
        )

      assert {:transaction, txn, 400, _asm} =
               Assembler.handle_message(asm, %Commit{lsn: 400, commit_timestamp: nil})

      assert [%Message{transactional?: true}] = txn.messages
      assert_received {:wrote, 400}
    end

    test "a checkpoint-store WRITE fault halts fail-closed (:checkpoint_store_failed), never announcing commit" do
      # Gate the checkpoint-after-persist ORDERING, not just the halt: a regression
      # that emitted [:sink, :committed] and THEN halted would still satisfy the
      # {:halt, ...} assertion — so we must also prove committed was NEVER emitted.
      attach_telemetry(self())

      writer = fn _lsn -> {:error, :store_down} end
      asm = Assembler.new(OkSink, mode: :lib, checkpoint_writer: writer, lib_checkpoint: nil)

      {:ok, asm} = Assembler.handle_message(asm, @batch_rel)
      {:ok, asm} = Assembler.handle_message(asm, %Begin{final_lsn: 100, xid: 1})

      # a real change: an EMPTY commit is suppressed before the store write (pre-PG15
      # empty-txn suppression) and would never reach the fault under test
      {:ok, asm} =
        Assembler.handle_message(
          asm,
          %Replicant.Decoder.Messages.Insert{relation_id: 1, tuple_data: {"1"}}
        )

      assert {:halt, %Replicant.Error{reason: :checkpoint_store_failed}, _asm} =
               Assembler.handle_message(asm, %Commit{lsn: 100, commit_timestamp: nil})

      # The write faulted → the sink's commit must never have been announced.
      refute_received {:tel, [:replicant, :sink, :committed], _}
    after
      :telemetry.detach({__MODULE__, :telemetry})
    end

    test "a WRITE fault emits [:checkpoint_store, :failed] carrying slot_name (spec §10 shape)" do
      # §10 specifies the :failed metadata as (slot_name, reason). The Assembler is the
      # third emission site (with CheckpointStore + Connection); it must carry slot_name too.
      attach_telemetry(self())

      writer = fn _lsn -> {:error, :store_down} end

      asm =
        Assembler.new(OkSink,
          mode: :lib,
          checkpoint_writer: writer,
          lib_checkpoint: nil,
          slot_name: "rep_slot_x"
        )

      {:ok, asm} = Assembler.handle_message(asm, @batch_rel)
      {:ok, asm} = Assembler.handle_message(asm, %Begin{final_lsn: 100, xid: 1})

      {:ok, asm} =
        Assembler.handle_message(
          asm,
          %Replicant.Decoder.Messages.Insert{relation_id: 1, tuple_data: {"1"}}
        )

      assert {:halt, %Replicant.Error{reason: :checkpoint_store_failed}, _asm} =
               Assembler.handle_message(asm, %Commit{lsn: 100, commit_timestamp: nil})

      assert_received {:tel, [:replicant, :checkpoint_store, :failed],
                       %{slot_name: "rep_slot_x", reason: :checkpoint_store_failed}}
    after
      :telemetry.detach({__MODULE__, :telemetry})
    end

    test "a dead-store writer EXIT is caught value-free and halts :checkpoint_store_failed (not :decode_failure)" do
      writer = fn _lsn -> exit(:noproc) end
      asm = Assembler.new(OkSink, mode: :lib, checkpoint_writer: writer, lib_checkpoint: nil)
      {:ok, asm} = Assembler.handle_message(asm, @batch_rel)
      {:ok, asm} = Assembler.handle_message(asm, %Begin{final_lsn: 7, xid: 1})

      {:ok, asm} =
        Assembler.handle_message(
          asm,
          %Replicant.Decoder.Messages.Insert{relation_id: 1, tuple_data: {"1"}}
        )

      assert {:halt, %Replicant.Error{reason: :checkpoint_store_failed}, _asm} =
               Assembler.handle_message(asm, %Commit{lsn: 7, commit_timestamp: nil})
    end
  end

  describe "schema-change diff (spec §9) — destructive halts fail-closed" do
    test "an added column is additive and does not halt" do
      asm = Assembler.new(RecordingSink)
      {:ok, asm} = Assembler.handle_message(asm, relation_msg([col("id", "int4", [:key])]))
      # second Relation with an added column → additive, no halt
      assert {:schema_change, %SchemaChange{kind: :additive}, _asm} =
               Assembler.handle_message(
                 asm,
                 relation_msg([col("id", "int4", [:key]), col("note", "text")])
               )
    end

    test "a dropped column is destructive and halts" do
      asm = Assembler.new(RecordingSink)

      {:ok, asm} =
        Assembler.handle_message(
          asm,
          relation_msg([col("id", "int4", [:key]), col("payload", "text")])
        )

      assert {:halt, %SchemaChange{kind: :destructive, change: :column_dropped}, _asm} =
               Assembler.handle_message(asm, relation_msg([col("id", "int4", [:key])]))
    end
  end

  describe "Delete + multi-row + schema-change delegation" do
    test "a Delete yields op: :delete with old_record from the key tuple and nil record" do
      asm = Assembler.new(RecordingSink)
      {:ok, asm} = Assembler.handle_message(asm, begin_msg())
      {:ok, asm} = Assembler.handle_message(asm, relation_msg([col("id", "int4", [:key])]))

      delete = %Messages.Delete{
        relation_id: 16_384,
        old_tuple_data: nil,
        changed_key_tuple_data: {"1"}
      }

      {:ok, asm} = Assembler.handle_message(asm, delete)

      {:transaction, %Transaction{changes: [change]}, @lsn, _} =
        Assembler.handle_message(asm, commit_msg())

      assert change.op == :delete
      assert change.record == nil
      assert change.old_record["id"] == 1
    end

    test "a multi-row transaction preserves arrival order and ordinals (guards the O(n) accumulation)" do
      asm = Assembler.new(RecordingSink)
      {:ok, asm} = Assembler.handle_message(asm, begin_msg())

      {:ok, asm} =
        Assembler.handle_message(asm, relation_msg([col("id", "int4", [:key]), col("n", "text")]))

      {:ok, asm} =
        Assembler.handle_message(asm, %Messages.Insert{
          relation_id: 16_384,
          tuple_data: {"1", "a"}
        })

      {:ok, asm} =
        Assembler.handle_message(asm, %Messages.Insert{
          relation_id: 16_384,
          tuple_data: {"2", "b"}
        })

      {:ok, asm} =
        Assembler.handle_message(asm, %Messages.Insert{
          relation_id: 16_384,
          tuple_data: {"3", "c"}
        })

      {:transaction, %Transaction{changes: changes}, @lsn, _} =
        Assembler.handle_message(asm, commit_msg())

      assert Enum.map(changes, & &1.record["n"]) == ["a", "b", "c"]
      assert Enum.map(changes, & &1.ordinal) == [0, 1, 2]
    end

    test "a destructive change is APPLIED (not halted) when the sink accepts it via handle_schema_change/2" do
      start_supervised!(AcceptingSink)
      asm = Assembler.new(AcceptingSink)

      {:ok, asm} =
        Assembler.handle_message(
          asm,
          relation_msg([col("id", "int4", [:key]), col("payload", "text")])
        )

      # dropped column = destructive; the accepting sink returns :ok → {:schema_change, ...}, NOT {:halt, ...}
      assert {:schema_change, %SchemaChange{kind: :destructive, change: :column_dropped}, _asm} =
               Assembler.handle_message(asm, relation_msg([col("id", "int4", [:key])]))
    end
  end

  describe "value-free boundary on casting raises (Critical Rule 1)" do
    test "a malformed numeric is scrubbed to {:halt, _} and never raises or leaks the value" do
      asm = Assembler.new(RecordingSink)
      {:ok, asm} = Assembler.handle_message(asm, begin_msg())

      {:ok, asm} =
        Assembler.handle_message(
          asm,
          relation_msg([col("id", "int4", [:key]), col("amount", "numeric")])
        )

      # "amount" carries a malformed numeric → Decimal.new/1 raises ArgumentError
      # (which embeds the offending string). The Assembler's public boundary must
      # scrub it to a value-free {:halt, _} and NEVER raise out of handle_message/2.
      insert = %Messages.Insert{relation_id: 16_384, tuple_data: {"1", "not-a-number-value"}}
      assert {:halt, err, _asm} = Assembler.handle_message(asm, insert)
      refute inspect(err) <> Exception.message(err) =~ "not-a-number-value"
      assert err.reason == :decode_failure
    end
  end

  describe "telemetry (spec §10 — Assembler-owned events; exercises Task 11's allowlist)" do
    test "a commit emits [:transaction, :assembled] then [:sink, :committed], value-free meta" do
      attach_telemetry(self())

      asm = Assembler.new(RecordingSink)
      {:ok, asm} = Assembler.handle_message(asm, begin_msg())
      {:ok, asm} = Assembler.handle_message(asm, relation_msg([col("id", "int4", [:key])]))

      {:ok, asm} =
        Assembler.handle_message(asm, %Messages.Insert{relation_id: 16_384, tuple_data: {"1"}})

      {:transaction, %Transaction{}, @lsn, _} = Assembler.handle_message(asm, commit_msg())

      assert_received {:tel, [:replicant, :transaction, :assembled],
                       %{commit_lsn: @lsn, change_count: 1}}

      assert_received {:tel, [:replicant, :sink, :committed], %{commit_lsn: @lsn}}
    after
      :telemetry.detach({__MODULE__, :telemetry})
    end
  end

  describe "fail-closed boundary hardening (closeout review, 2026-07-04)" do
    alias Replicant.AssemblerTest.{ExitCheckpointSink, ExitingSink, RaisingSink, ThrowingSink}
    alias Replicant.Error

    test "a sink that THROWS is scrubbed to {:halt, :sink_failed} — never escapes the boundary" do
      assert {:halt, %Error{reason: :sink_failed}, _asm} = drive_single_row(ThrowingSink)
    end

    test "a sink that EXITS with a row-value-bearing reason is scrubbed value-free — no escape, no leak" do
      asm = Assembler.new(ExitingSink)
      {:ok, asm} = Assembler.handle_message(asm, begin_msg())

      {:ok, asm} =
        Assembler.handle_message(
          asm,
          relation_msg([col("id", "int4", [:key]), col("v", "text")])
        )

      {:ok, asm} =
        Assembler.handle_message(asm, %Messages.Insert{
          relation_id: 16_384,
          tuple_data: {"1", "secret-row-97"}
        })

      assert {:halt, %Error{reason: :sink_failed} = err, _asm} =
               Assembler.handle_message(asm, commit_msg())

      refute inspect(err) <> Exception.message(err) =~ "secret-row-97"
    end

    test "a sink that RAISES is labeled :sink_failed (distinguishable from a casting :decode_failure)" do
      assert {:halt, %Error{reason: :sink_failed}, _asm} = drive_single_row(RaisingSink)
    end

    test "a checkpoint/0 that EXITS is caught, does not escape the boundary (fail-open, dup-safe)" do
      assert {:transaction, %Transaction{}, @lsn, _asm} = drive_single_row(ExitCheckpointSink)
    end

    test "a row for an uncached relation halts fail-closed and does NOT dispatch the sink" do
      asm = Assembler.new(RecordingSink)
      {:ok, asm} = Assembler.handle_message(asm, begin_msg())

      assert {:halt, %Error{reason: :config_invalid}, _asm} =
               Assembler.handle_message(asm, %Messages.Insert{
                 relation_id: 999,
                 tuple_data: {"x"}
               })

      assert RecordingSink.seen() == []
    end

    test "a truncate for an uncached relation halts fail-closed" do
      asm = Assembler.new(RecordingSink)
      {:ok, asm} = Assembler.handle_message(asm, begin_msg())

      assert {:halt, %Error{reason: :config_invalid}, _asm} =
               Assembler.handle_message(asm, %Messages.Truncate{
                 number_of_relations: 1,
                 options: [],
                 truncated_relations: [999]
               })
    end
  end

  describe "old_record is key-only under non-FULL identity (spec §7)" do
    test "a key-identity delete drops non-key nil placeholders from old_record" do
      asm = Assembler.new(RecordingSink)
      {:ok, asm} = Assembler.handle_message(asm, begin_msg())

      {:ok, asm} =
        Assembler.handle_message(
          asm,
          relation_msg([col("id", "int4", [:key]), col("name", "text")], 16_384, :index)
        )

      # Delete USING INDEX: full-width key tuple {"5", nil} — id is key, name non-key sent NULL.
      delete = %Messages.Delete{
        relation_id: 16_384,
        old_tuple_data: nil,
        changed_key_tuple_data: {"5", nil}
      }

      {:ok, asm} = Assembler.handle_message(asm, delete)

      {:transaction, %Transaction{changes: [change]}, @lsn, _} =
        Assembler.handle_message(asm, commit_msg())

      assert change.old_record == %{"id" => 5}
      refute Map.has_key?(change.old_record, "name")
    end

    test "a FULL-identity old tuple keeps all columns (real values, none dropped)" do
      asm = Assembler.new(RecordingSink)
      {:ok, asm} = Assembler.handle_message(asm, begin_msg())

      {:ok, asm} =
        Assembler.handle_message(
          asm,
          relation_msg([col("id", "int4", [:key]), col("name", "text")], 16_384, :all_columns)
        )

      # FULL identity → old_tuple_data carries the whole old row; nothing is dropped.
      update = %Messages.Update{
        relation_id: 16_384,
        tuple_data: {"5", "new"},
        old_tuple_data: {"5", "old"},
        changed_key_tuple_data: nil
      }

      {:ok, asm} = Assembler.handle_message(asm, update)

      {:transaction, %Transaction{changes: [change]}, @lsn, _} =
        Assembler.handle_message(asm, commit_msg())

      assert change.old_record == %{"id" => 5, "name" => "old"}
    end
  end

  describe "truncate ordinals (closeout review)" do
    test "truncate assigns unique monotonic ordinals that do not collide with following changes" do
      asm = Assembler.new(RecordingSink)
      {:ok, asm} = Assembler.handle_message(asm, begin_msg())

      {:ok, asm} =
        Assembler.handle_message(asm, relation_msg([col("id", "int4", [:key])], 16_384))

      {:ok, asm} =
        Assembler.handle_message(asm, relation_msg([col("id", "int4", [:key])], 16_385))

      {:ok, asm} =
        Assembler.handle_message(asm, %Messages.Insert{relation_id: 16_384, tuple_data: {"1"}})

      {:ok, asm} =
        Assembler.handle_message(asm, %Messages.Truncate{
          number_of_relations: 2,
          options: [],
          truncated_relations: [16_384, 16_385]
        })

      {:ok, asm} =
        Assembler.handle_message(asm, %Messages.Insert{relation_id: 16_384, tuple_data: {"2"}})

      {:transaction, %Transaction{changes: changes}, @lsn, _} =
        Assembler.handle_message(asm, commit_msg())

      ordinals = Enum.map(changes, & &1.ordinal)
      assert ordinals == [0, 1, 2, 3]
      assert length(Enum.uniq(ordinals)) == length(ordinals)
    end
  end

  # Drive Begin → Relation → Insert → Commit through `sink`, returning the Commit result.
  defp drive_single_row(sink) do
    asm = Assembler.new(sink)
    {:ok, asm} = Assembler.handle_message(asm, begin_msg())
    {:ok, asm} = Assembler.handle_message(asm, relation_msg([col("id", "int4", [:key])]))

    {:ok, asm} =
      Assembler.handle_message(asm, %Messages.Insert{relation_id: 16_384, tuple_data: {"1"}})

    Assembler.handle_message(asm, commit_msg())
  end

  # Helper: configure the recording sink's checkpoint/0 return for the skip test.
  defp stub_checkpoint(_module, lsn) do
    Process.put({RecordingSink, :checkpoint}, lsn)
  end

  defp attach_telemetry(pid) do
    :telemetry.attach_many(
      {__MODULE__, :telemetry},
      [
        [:replicant, :transaction, :assembled],
        [:replicant, :sink, :committed],
        [:replicant, :sink, :failed],
        [:replicant, :checkpoint_store, :failed],
        [:replicant, :schema_change, :additive],
        [:replicant, :schema_change, :halted]
      ],
      fn name, _meas, meta, _cfg -> send(pid, {:tel, name, meta}) end,
      nil
    )
  end

  describe "byte_size + lag_ms enrichment on [:transaction, :assembled]" do
    defmodule EnrichSink do
      @behaviour Replicant.Sink
      @impl true
      def checkpoint, do: {:ok, nil}
      @impl true
      def handle_transaction(txn), do: {:ok, txn.commit_lsn}
    end

    test "a commit carries the accumulated byte_size and a non-negative lag_ms (value-free)" do
      alias Replicant.Decoder.Messages.{Begin, Commit, Insert, Relation}
      alias Replicant.Decoder.Messages.Relation.Column

      :telemetry.attach(
        {__MODULE__, :enrich},
        [:replicant, :transaction, :assembled],
        fn _event, _measurements, meta, pid -> send(pid, {:assembled_meta, meta}) end,
        self()
      )

      relation = %Relation{
        id: 1,
        namespace: "public",
        name: "t",
        replica_identity: :default,
        columns: [%Column{name: "id", type: "int4", flags: [:key], type_modifier: -1}]
      }

      # The AssemblerServer ordering: observe_bytes(payload_size) THEN handle_message.
      # byte_size accrues for the messages processed while a txn buffer is open
      # (Begin's own bytes fall before the buffer exists — a wire-size gauge, not exact).
      asm =
        Replicant.Assembler.new(EnrichSink)
        |> step(20, %Begin{final_lsn: 0x2A, commit_timestamp: ~U[2026-07-04 00:00:00Z], xid: 7})
        |> step(30, relation)
        |> step(15, %Insert{relation_id: 1, tuple_data: {"1"}})

      # Commit is observed (buffer still open) then handled → emit reads byte_size.
      asm = Replicant.Assembler.observe_bytes(asm, 8)

      {:transaction, _txn, _lsn, _asm} =
        Replicant.Assembler.handle_message(asm, %Commit{
          lsn: 0x2A,
          end_lsn: 0x2A,
          commit_timestamp: ~U[2026-07-04 00:00:00Z],
          flags: []
        })

      assert_received {:assembled_meta, meta}
      assert meta.change_count == 1
      assert meta.commit_lsn == 0x2A
      # 30 (relation) + 15 (insert) + 8 (commit) = 53; Begin's 20 fell before the buffer opened.
      assert meta.byte_size == 53
      assert is_integer(meta.lag_ms) and meta.lag_ms >= 0

      :telemetry.detach({__MODULE__, :enrich})
    end

    # observe_bytes THEN handle_message, returning the updated assembler.
    defp step(asm, bytes, message) do
      asm = Replicant.Assembler.observe_bytes(asm, bytes)
      {:ok, asm} = Replicant.Assembler.handle_message(asm, message)
      asm
    end
  end

  describe "batched checkpointing (lib mode, spec §7)" do
    defmodule BatchSink do
      def handle_transaction(%Replicant.Transaction{} = txn), do: {:ok, txn.commit_lsn}
    end

    alias Replicant.Decoder.Messages.{Begin, Commit, Insert}

    defp batched(writer, policy) do
      {:ok, asm} =
        Replicant.Assembler.new(BatchSink,
          mode: :lib,
          checkpoint_writer: writer,
          slot_name: "rep_batch",
          lib_checkpoint: 0,
          batch: policy
        )
        |> Replicant.Assembler.handle_message(@batch_rel)

      asm
    end

    # Drive one committed txn (Begin(lsn) → Commit(lsn)) through `asm`, returning the result.
    # Begin(lsn) → one real Insert → Commit(lsn): the txn must carry a change, or the
    # empty-txn suppression skips it without opening the batch.
    defp commit_txn(asm, lsn) do
      {:ok, asm} = Assembler.handle_message(asm, %Begin{final_lsn: lsn, xid: lsn})

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{relation_id: 1, tuple_data: {"1"}})

      Assembler.handle_message(asm, %Commit{lsn: lsn, commit_timestamp: nil})
    end

    test "a txn under the count/span cap is BUFFERED (no writer call, watermark not advanced)" do
      parent = self()

      writer = fn lsn ->
        send(parent, {:wrote, lsn})
        :ok
      end

      asm = batched(writer, max_transactions: 3, max_delay_ms: 1000, max_span: 1_000_000)

      assert {:buffered, asm} = commit_txn(asm, 100)
      refute_received {:wrote, _}
      assert Assembler.batch_pending?(asm)
      # lib_checkpoint stays at the pre-batch value until a flush (per-batch advance).
      assert asm.lib_checkpoint == 0
    end

    test "reaching max_transactions returns {:flush, :max_transactions, _}; flush_batch writes once and advances the watermark per-batch" do
      parent = self()

      writer = fn lsn ->
        send(parent, {:wrote, lsn})
        :ok
      end

      asm = batched(writer, max_transactions: 2, max_delay_ms: 1000, max_span: 1_000_000)

      assert {:buffered, asm} = commit_txn(asm, 100)
      assert {:flush, :max_transactions, asm} = commit_txn(asm, 200)
      refute_received {:wrote, _}

      assert {:ok, 200, asm} = Assembler.flush_batch(asm, :max_transactions)
      assert_received {:wrote, 200}
      # ONE write for the whole batch, at the highest LSN; watermark now == durable checkpoint.
      assert asm.lib_checkpoint == 200
      refute Assembler.batch_pending?(asm)
    end

    test "the LSN-span cap trips {:flush, :max_span, _} — span measured from max(lib_checkpoint, stream_floor), NOT the first buffered txn (spec §4/§7/decision-log #7)" do
      writer = fn _lsn -> :ok end
      # Fresh-ish: lib_checkpoint 0, stream_floor 100 → span base = max(0, 100) = 100.
      asm = %{
        batched(writer, max_transactions: 100, max_delay_ms: 1000, max_span: 10)
        | stream_floor: 100
      }

      assert {:buffered, asm} = commit_txn(asm, 105)
      # span = 105 - 100 = 5 < 10 → buffered.
      assert {:buffered, asm} = commit_txn(asm, 108)
      # span = 108 - 100 = 8 < 10 → buffered.
      # Third txn lsn 112: span = 112 - 100 = 12 >= 10 → flush by span. (Measured from the FLOOR 100,
      # not the first buffered txn 105 — under the old batch_base_lsn base this would be 112-105=7 and
      # would NOT flush; this is the ratified `pending_lsn − max(lib_checkpoint, stream_floor)`.)
      assert {:flush, :max_span, _asm} = commit_txn(asm, 112)
    end

    test "span base is max(lib_checkpoint, stream_floor): a large absolute first-txn LSN on a fresh slot (lib_checkpoint 0) does NOT spuriously span-flush (cold-start fix)" do
      writer = fn _lsn -> :ok end

      # Fresh slot: lib_checkpoint 0 but the stream started at a large absolute LSN (stream_floor).
      # Without the floor, span would be `1_000_050 − 0` → a spurious flush of the first txn.
      asm = %{
        batched(writer, max_transactions: 100, max_delay_ms: 1000, max_span: 100)
        | stream_floor: 1_000_000
      }

      # span = 1_000_050 - max(0, 1_000_000) = 50 < 100 → buffered, batching NOT defeated.
      assert {:buffered, _asm} = commit_txn(asm, 1_000_050)
    end

    test "flush_batch on a WRITE fault returns {:error, %Error{}, _} and does NOT advance the watermark" do
      writer = fn _lsn -> {:error, :checkpoint_store_failed} end
      asm = batched(writer, max_transactions: 1, max_delay_ms: 1000, max_span: 1_000_000)

      assert {:flush, :max_transactions, asm} = commit_txn(asm, 100)

      assert {:error, %Replicant.Error{reason: :checkpoint_store_failed}, asm} =
               Assembler.flush_batch(asm, :max_transactions)

      # fail-closed: the batch is NOT checkpointed, so the watermark stays behind → restart re-delivers.
      assert asm.lib_checkpoint == 0
    end

    test "flush_batch scrubs a value-bearing write-fault reason to :checkpoint_store_failed (value-free, Critical Rule 1)" do
      # The checkpoint_writer type is (lsn -> :ok | {:error, term()}); a writer returning a
      # value-bearing term must NOT leak it into %Error{} (the per-txn commit_txn path already
      # collapses any {:error, _} to :checkpoint_store_failed — flush_batch must match).
      writer = fn _lsn -> {:error, %{row_payload: "secret"}} end
      asm = batched(writer, max_transactions: 1, max_delay_ms: 1000, max_span: 1_000_000)

      assert {:flush, :max_transactions, asm} = commit_txn(asm, 100)

      assert {:error, %Replicant.Error{reason: :checkpoint_store_failed}, asm} =
               Assembler.flush_batch(asm, :max_transactions)

      assert asm.lib_checkpoint == 0
    end

    test "flush_batch with no open batch is :empty (a stale flush-timer fire is a no-op)" do
      writer = fn _lsn -> :ok end
      asm = batched(writer, max_transactions: 5, max_delay_ms: 1000, max_span: 1_000_000)
      assert :empty = Assembler.flush_batch(asm, :max_delay_ms)
    end

    test "a re-delivered txn <= the watermark is SKIPPED in batch mode (never buffered; watermark unchanged, spec §12.4)" do
      writer = fn _lsn -> :ok end
      # Seed a durable watermark; on resume the slot re-delivers txns <= it, which MUST pre-skip
      # (not buffer) so a skip-ack can never exceed the durable checkpoint (spec §9 invariant).
      asm =
        %{
          batched(writer, max_transactions: 5, max_delay_ms: 1000, max_span: 1_000_000)
          | lib_checkpoint: 500
        }

      {:ok, asm} = Assembler.handle_message(asm, %Begin{final_lsn: 300, xid: 1})

      assert {:skipped, 300, asm} =
               Assembler.handle_message(asm, %Commit{lsn: 300, commit_timestamp: nil})

      # The skip opened NO batch and did NOT advance the watermark past the durable checkpoint.
      refute Assembler.batch_pending?(asm)
      assert asm.batch_count == 0
      assert asm.lib_checkpoint == 500
    end
  end

  describe "batch delivery (sink-owned, spec §6) — flush_batch delivers via handle_batch" do
    # These unit tests call Assembler.flush_batch/2 DIRECTLY (in the test process), so the sink's
    # handle_batch runs in the test process → `self()` IS the test pid. No Application env needed.
    defmodule DeliverSink do
      def checkpoint, do: {:ok, nil}

      def handle_batch(txns) do
        send(self(), {:delivered, txns})
        {:ok, List.last(txns).commit_lsn}
      end
    end

    defmodule ErrorBatchSink do
      def checkpoint, do: {:ok, nil}
      def handle_batch(_txns), do: {:error, %{secret: "row"}}
    end

    defmodule RaisingBatchSink do
      def checkpoint, do: {:ok, nil}
      def handle_batch(_txns), do: raise(ArgumentError, "boom")
    end

    defmodule ExitingBatchSink do
      def checkpoint, do: {:ok, nil}
      # struct-shaped exit reason (a buffered row) → a safe_shape(reason) regression in the
      # catch arm would surface inspect(Replicant.Transaction) here, turning shape: nil red.
      def handle_batch(_txns), do: exit(%Replicant.Transaction{commit_lsn: 999, changes: []})
    end

    defmodule UnexpectedReturnBatchSink do
      def checkpoint, do: {:ok, nil}
      # A NON-conforming NORMAL return (not {:ok,_}/{:error,_}) embedding a row value. The `try`
      # wraps only the handle_batch CALL, so this return reaches the result `case`; without a
      # value-free catch-all it raises CaseClauseError inlining the term → an uncontrolled
      # Rule-1 leak into the OTP crash log (do_flush has no outer rescue). Effect-once/spec §8.
      def handle_batch(_txns),
        do: {:committed, %Replicant.Transaction{commit_lsn: 700, changes: []}}
    end

    # A sink-owned batch assembler with a manually-seeded buffer (Task 4 wires apply_sink to
    # populate it; here we test flush_batch in isolation). batch_txns is stored newest-first
    # (prepend), so flush_batch must reverse it to ascending commit-LSN order.
    defp buffered(sink, txns) do
      lsns = Enum.map(txns, & &1.commit_lsn)

      %{
        Replicant.Assembler.new(sink,
          batch: [max_transactions: 10, max_delay_ms: 1000, max_span: 1_000_000]
        )
        | batch_txns: Enum.reverse(txns),
          batch_count: length(txns),
          pending_lsn: Enum.max(lsns)
      }
    end

    alias Replicant.Decoder.Messages.{Begin, Commit, Insert}

    # Drive one committed txn carrying a real change (an empty commit is suppressed
    # without opening the batch — pre-PG15 empty-txn suppression).
    defp bd_commit(asm, lsn) do
      {:ok, asm} = Assembler.handle_message(asm, %Begin{final_lsn: lsn, xid: lsn})

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{relation_id: 1, tuple_data: {"1"}})

      Assembler.handle_message(asm, %Commit{lsn: lsn, commit_timestamp: nil})
    end

    defp sink_batched(sink, policy) do
      {:ok, asm} =
        Replicant.Assembler.new(sink, batch: policy)
        |> Replicant.Assembler.handle_message(@batch_rel)

      %{asm | stream_floor: 0}
    end

    test "a committed txn is BUFFERED (handle_batch NOT called; not delivered until flush)" do
      asm =
        sink_batched(DeliverSink, max_transactions: 3, max_delay_ms: 1000, max_span: 1_000_000)

      assert {:buffered, asm} = bd_commit(asm, 100)
      refute_received {:delivered, _}
      assert Assembler.batch_pending?(asm)
      assert [%Replicant.Transaction{commit_lsn: 100}] = asm.batch_txns
    end

    test "reaching max_transactions returns {:flush, :max_transactions, _} carrying the ordered buffer" do
      asm =
        sink_batched(DeliverSink, max_transactions: 2, max_delay_ms: 1000, max_span: 1_000_000)

      assert {:buffered, asm} = bd_commit(asm, 100)
      assert {:flush, :max_transactions, asm} = bd_commit(asm, 200)
      # buffered newest-first; flush_batch reverses to ascending order.
      assert [%{commit_lsn: 200}, %{commit_lsn: 100}] = asm.batch_txns

      assert {:ok, 200, _asm} = Assembler.flush_batch(asm, :max_transactions)
      assert_received {:delivered, [%{commit_lsn: 100}, %{commit_lsn: 200}]}
    end

    test "the LSN-span cap trips {:flush, :max_span, _} measured from max(lib_checkpoint, stream_floor)" do
      asm = %{
        sink_batched(DeliverSink, max_transactions: 100, max_delay_ms: 1000, max_span: 10)
        | stream_floor: 100
      }

      assert {:buffered, asm} = bd_commit(asm, 105)
      assert {:flush, :max_span, _asm} = bd_commit(asm, 112)
    end

    test "a re-delivered txn <= the live sink checkpoint is SKIPPED, never buffered" do
      # DeliverSink.checkpoint/0 returns {:ok, nil}; use a sink whose checkpoint is 500.
      defmodule At500Sink do
        def checkpoint, do: {:ok, 500}
        def handle_batch(_txns), do: {:ok, 0}
      end

      asm = sink_batched(At500Sink, max_transactions: 5, max_delay_ms: 1000, max_span: 1_000_000)
      assert {:skipped, 300, asm} = bd_commit(asm, 300)
      refute Assembler.batch_pending?(asm)
      assert asm.batch_txns == []
    end

    test "flush_batch delivers the buffered txns as ONE handle_batch call in ascending LSN order, advances the span base, emits [:sink, :batch_committed]" do
      t1 = %Replicant.Transaction{commit_lsn: 100, changes: []}
      t2 = %Replicant.Transaction{commit_lsn: 200, changes: []}
      asm = buffered(DeliverSink, [t1, t2])

      test = self()

      :telemetry.attach(
        {__MODULE__, :bd_committed},
        [:replicant, :sink, :batch_committed],
        fn _e, _m, meta, _ -> send(test, {:tel, meta}) end,
        nil
      )

      assert {:ok, 200, asm} = Assembler.flush_batch(asm, :max_transactions)
      assert_received {:delivered, [^t1, ^t2]}
      assert asm.lib_checkpoint == 200
      refute Assembler.batch_pending?(asm)
      assert asm.batch_txns == []
      assert_received {:tel, %{change_count: 2, commit_lsn: 200, reason: :max_transactions}}
      :telemetry.detach({__MODULE__, :bd_committed})
    end

    test "a handle_batch {:error, _} halts fail-closed (value-free :sink_failed), watermark unchanged" do
      asm = buffered(ErrorBatchSink, [%Replicant.Transaction{commit_lsn: 100, changes: []}])

      assert {:error, %Replicant.Error{reason: :sink_failed, shape: nil}, asm} =
               Assembler.flush_batch(asm, :max_transactions)

      assert asm.lib_checkpoint == nil
    end

    test "a handle_batch raise is scrubbed value-free to :sink_failed (only the module name kept)" do
      asm = buffered(RaisingBatchSink, [%Replicant.Transaction{commit_lsn: 100, changes: []}])

      assert {:error, %Replicant.Error{reason: :sink_failed, shape: shape}, _asm} =
               Assembler.flush_batch(asm, :max_transactions)

      assert shape == inspect(ArgumentError)
    end

    test "a handle_batch exit is scrubbed WITHOUT inspecting the reason (Critical Rule 1)" do
      asm = buffered(ExitingBatchSink, [%Replicant.Transaction{commit_lsn: 100, changes: []}])

      assert {:error, %Replicant.Error{reason: :sink_failed, shape: nil}, _asm} =
               Assembler.flush_batch(asm, :max_transactions)
    end

    test "an UNEXPECTED handle_batch return shape halts fail-closed value-free (no CaseClauseError leak, Critical Rule 1)" do
      asm =
        buffered(UnexpectedReturnBatchSink, [%Replicant.Transaction{commit_lsn: 100, changes: []}])

      # Must NOT raise CaseClauseError (which would inline the returned term — a buffered row —
      # into an uncontrolled crash outside the value-free boundary). A non-conforming return
      # halts fail-closed value-free, exactly like {:error, _}: no term, no module name.
      assert {:error, %Replicant.Error{reason: :sink_failed, shape: nil}, asm} =
               Assembler.flush_batch(asm, :max_transactions)

      assert asm.lib_checkpoint == nil
    end

    test "flush_batch with no open batch is :empty" do
      asm =
        Replicant.Assembler.new(DeliverSink,
          batch: [max_transactions: 5, max_delay_ms: 1000, max_span: 1_000_000]
        )

      assert :empty = Assembler.flush_batch(asm, :max_delay_ms)
    end
  end

  describe "streaming reassembly (spec §5) — StreamStart/Stop + accumulate" do
    alias Replicant.Decoder.Messages.{
      Delete,
      Insert,
      Relation,
      StreamAbort,
      StreamCommit,
      StreamStart,
      StreamStop,
      Truncate,
      Update
    }

    alias Replicant.Decoder.Messages.Relation.Column

    defp streamed(max_concurrent \\ 64) do
      Replicant.Assembler.new(Replicant.Test.RecordingSink, max_concurrent_txns: max_concurrent)
    end

    defp with_relation(asm, rid) do
      rel = %Relation{
        id: rid,
        namespace: "public",
        name: "t",
        replica_identity: :default,
        columns: [%Column{name: "v", type: "int4", flags: [:key], type_modifier: nil}]
      }

      {:ok, asm} = Assembler.handle_message(asm, rel)
      asm
    end

    defp with_named_relation(asm, rid, name) do
      rel = %Relation{
        id: rid,
        namespace: "public",
        name: name,
        replica_identity: :default,
        columns: [%Column{name: "v", type: "int4", flags: [:key], type_modifier: nil}]
      }

      {:ok, asm} = Assembler.handle_message(asm, rel)
      asm
    end

    test "StreamStart opens a top-xid buffer; a streamed Insert accumulates tagged with its subxid" do
      asm = streamed() |> with_relation(1)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})
      assert asm.current_stream_xid == 100
      assert Map.has_key?(asm.stream_txns, 100)

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"5"}})

      assert [{100, %Replicant.Change{op: :insert, table: "t"}}] = asm.stream_txns[100].changes

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})
      assert asm.current_stream_xid == nil
    end

    test "a streamed change under a SUBTRANSACTION is tagged with the subxid, not the top xid" do
      asm = streamed() |> with_relation(1)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"1"}})

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 101, relation_id: 1, tuple_data: {"2"}})

      # newest-first; both live under top-xid 100's buffer, tagged 100 and 101.
      assert [{101, _}, {100, _}] = asm.stream_txns[100].changes
    end

    test "observe_bytes attributes a streamed change's bytes to the current stream buffer" do
      asm = streamed() |> with_relation(1)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})
      asm = Assembler.observe_bytes(asm, 42)
      assert asm.stream_txns[100].byte_size == 42
    end

    test "exceeding max_concurrent_txns halts fail-closed with the spec-§8 :too_many_streams reason" do
      asm = streamed(1)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})
      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      # spec §8 names this halt :too_many_streams (distinct from the generic :config_invalid) so a
      # stream-count overflow is distinguishable for operator triage.
      assert {:halt, %Replicant.Error{reason: :too_many_streams}, _} =
               Assembler.handle_message(asm, %StreamStart{xid: 200, first_segment: true})
    end

    test "reset_streams/1 discards all in-progress stream buffers" do
      asm = streamed()
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})
      asm = Assembler.reset_streams(asm)
      assert asm.stream_txns == %{}
      assert asm.current_stream_xid == nil
    end

    test "a streamed Truncate of multiple relations accumulates each tagged, reversed for rids order" do
      asm =
        streamed()
        |> with_named_relation(1, "t1")
        |> with_named_relation(2, "t2")

      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})
      {:ok, asm} = Assembler.handle_message(asm, %Truncate{xid: 100, truncated_relations: [1, 2]})

      # `stream_accumulate_truncate` does `Enum.reverse(tagged, buf.changes)`: rids [1, 2] → tagged
      # [t1, t2] reversed onto the (empty) buffer yields head-first [t2, t1]. Head = newest, so a
      # commit-time `Enum.reverse` (Task 6) restores the delivered order to rids order [t1, t2].
      # This exact shape regresses if `Enum.reverse/2` were dropped or replaced with `++`.
      assert [
               {100, %Replicant.Change{op: :truncate, table: "t2"}},
               {100, %Replicant.Change{op: :truncate, table: "t1"}}
             ] = asm.stream_txns[100].changes
    end

    test "a streamed change with no open stream segment halts fail-closed" do
      # No StreamStart → current_stream_xid is nil; a streamed row must halt, never accumulate.
      asm = streamed() |> with_relation(1)

      assert {:halt, %Replicant.Error{reason: :config_invalid}, _} =
               Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"1"}})
    end

    test "a streamed change for an uncached relation halts fail-closed" do
      asm = streamed() |> with_relation(1)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      # relation 999 was never cached → the table cannot be identified → halt (never emit a
      # table-less change that would be checkpointed as success).
      assert {:halt, %Replicant.Error{reason: :config_invalid}, _} =
               Assembler.handle_message(asm, %Insert{
                 xid: 100,
                 relation_id: 999,
                 tuple_data: {"1"}
               })
    end

    test "a streamed Truncate touching an uncached relation halts fail-closed" do
      asm = streamed() |> with_relation(1)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      # relation 1 is cached but 999 is not → `Enum.all?(rids, &Map.has_key?(relations, &1))` fails
      # → the whole truncate halts (fault-path symmetry with the streamed-row uncached-relation halt).
      assert {:halt, %Replicant.Error{reason: :config_invalid}, _} =
               Assembler.handle_message(asm, %Truncate{xid: 100, truncated_relations: [1, 999]})
    end

    test "a streamed Truncate with no open stream segment halts fail-closed" do
      # No StreamStart → current_stream_xid is nil; a streamed truncate must halt, never accumulate
      # (fault-path symmetry with the streamed-row no-open-segment halt).
      asm = streamed() |> with_relation(1)

      assert {:halt, %Replicant.Error{reason: :config_invalid}, _} =
               Assembler.handle_message(asm, %Truncate{xid: 100, truncated_relations: [1]})
    end

    test "streamed Update and Delete accumulate tagged with their subxid" do
      asm = streamed() |> with_relation(1)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      update = %Update{
        xid: 100,
        relation_id: 1,
        tuple_data: {"9"},
        old_tuple_data: nil,
        changed_key_tuple_data: {"5"}
      }

      {:ok, asm} = Assembler.handle_message(asm, update)
      assert [{100, %Replicant.Change{op: :update}}] = asm.stream_txns[100].changes

      delete = %Delete{
        xid: 101,
        relation_id: 1,
        old_tuple_data: nil,
        changed_key_tuple_data: {"9"}
      }

      {:ok, asm} = Assembler.handle_message(asm, delete)
      # newest-first: the Delete (subxid 101) heads the buffer, the Update (subxid 100) follows.
      assert [{101, %Replicant.Change{op: :delete}}, {100, %Replicant.Change{op: :update}}] =
               asm.stream_txns[100].changes
    end

    # --- Task 6: StreamCommit reassembly + StreamAbort ---
    #
    # Named `Stream*Sink` to avoid redefining the same-name `DeliverSink`/`At500Sink` modules in
    # the "batch delivery" describe block (which carry handle_batch/1, not handle_transaction/1) —
    # a redefinition warning fails `--warnings-as-errors`.
    defmodule StreamDeliverSink do
      def checkpoint, do: {:ok, nil}

      def handle_transaction(txn) do
        send(self(), {:delivered, txn})
        {:ok, txn.commit_lsn}
      end
    end

    defmodule StreamAt500Sink do
      def checkpoint, do: {:ok, 500}
      def handle_transaction(txn), do: {:ok, txn.commit_lsn}
    end

    defmodule AppendStreamSink do
      defdelegate handle_transaction(txn), to: StreamDeliverSink
      def sink_kind, do: :append_log
    end

    defp deliver_streamed(sink, xid) do
      asm = %{Replicant.Assembler.new(sink, max_concurrent_txns: 64) | stream_floor: 0}
      asm = with_relation(asm, 1)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: xid, first_segment: true})
      asm
    end

    test "StreamCommit replays the buffer into a complete %Transaction{} (ascending, commit_lsn + ordinals stamped) via handle_transaction" do
      asm = deliver_streamed(StreamDeliverSink, 100)

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"1"}})

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"2"}})

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      assert {:transaction, txn, 900, asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      assert [
               %Replicant.Change{record: %{"v" => 1}, commit_lsn: 900, ordinal: 0},
               %Replicant.Change{record: %{"v" => 2}, commit_lsn: 900, ordinal: 1}
             ] = txn.changes

      assert txn.commit_lsn == 900
      assert_received {:delivered, ^txn}
      # buffer cleared
      refute Map.has_key?(asm.stream_txns, 100)
    end

    test "StreamAbort(top, sub) drops ONLY the sub-aborted changes; the rest deliver on commit" do
      asm = deliver_streamed(StreamDeliverSink, 100)

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"1"}})

      # savepoint
      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 101, relation_id: 1, tuple_data: {"2"}})

      # rollback
      {:ok, asm} = Assembler.handle_message(asm, %StreamAbort{xid: 100, subxid: 101})
      # post-rollback
      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 102, relation_id: 1, tuple_data: {"3"}})

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      assert {:transaction, txn, 900, _asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      # 2 (subxid 101) filtered out
      assert Enum.map(txn.changes, & &1.record["v"]) == [1, 3]
    end

    test "StreamAbort(top, sub) records the subxid in the buffer's aborted set (for spilled-frame filtering) AND still rejects the resident tail" do
      asm = streamed() |> with_relation(1)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"1"}})

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 101, relation_id: 1, tuple_data: {"2"}})

      {:ok, asm} = Assembler.handle_message(asm, %StreamAbort{xid: 100, subxid: 101})

      buf = asm.stream_txns[100]
      # aborted set records 101 (for filtering any 101 frames already on disk)
      assert MapSet.member?(buf.aborted, 101)
      # resident tail STILL reject-at-abort (shipped behavior): only subxid-100 change remains
      assert [{100, _}] = buf.changes
    end

    test "StreamAbort(top, top) discards the whole transaction (no delivery)" do
      asm = deliver_streamed(StreamDeliverSink, 100)

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"1"}})

      {:ok, asm} = Assembler.handle_message(asm, %StreamAbort{xid: 100, subxid: 100})
      refute Map.has_key?(asm.stream_txns, 100)
      refute_received {:delivered, _}
    end

    test "an EMPTY StreamCommit is SUPPRESSED (skipped, sink NOT called) — v1-indistinguishable" do
      # A transaction that spills past logical_decoding_work_mem but touches only UNPUBLISHED
      # tables is emitted by pgoutput v2 as StreamStart/Stop/Commit with zero published changes,
      # whereas v1 skips it entirely (PG15+). Suppress the empty streamed txn so a streamed txn is
      # indistinguishable from a non-streamed one at the sink (spec §7); still advance the slot so
      # it is not re-streamed (loss=0 — it carries no effect).
      asm = deliver_streamed(StreamDeliverSink, 100)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      # {:skipped_empty}: ack is sink-kind-gated at the AssemblerServer (Rule 3's
      # append clause) — a state mirror still acks/releases the empty WAL.
      assert {:skipped_empty, 900, asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      # The sink was never called for the empty txn.
      refute_received {:delivered, _}
      # buffer cleared / stream state reset
      refute Map.has_key?(asm.stream_txns, 100)
      assert asm.current_stream_xid == nil
    end

    test "a streamed txn carrying ONLY a transactional message (zero row-changes) is DELIVERED, not suppressed (spec §7.1; regression — was silently dropped)" do
      # A large txn streamed because its UNPUBLISHED-table changes exceeded logical_decoding_work_mem
      # can still carry a transactional message on a PUBLISHED prefix with zero published row-changes.
      # The v1 path (Begin→Message→Commit) delivers exactly this (effect-once). The streamed
      # empty-suppression keyed on row-changes alone (`resident == [] and spilled_live == 0`) DROPPED
      # the message — silent loss. A message-bearing txn is v1-DISTINGUISHABLE: it must ride the txn.
      asm = deliver_streamed(StreamDeliverSink, 100)

      {:ok, asm} =
        Assembler.handle_message(asm, %Replicant.Decoder.Messages.Message{
          transactional?: true,
          xid: 100,
          lsn: 850,
          prefix: "outbox",
          content: "payload"
        })

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      assert {:transaction, txn, 900, asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      # The message rides the delivered %Transaction{} (effect-once via commit_lsn); sink called once.
      assert_received {:delivered, ^txn}
      assert txn.changes == []
      assert txn.commit_lsn == 900

      assert [
               %Replicant.Decoder.Messages.Message{
                 prefix: "outbox",
                 content: "payload",
                 ordinal: 0
               }
             ] =
               txn.messages

      refute Map.has_key?(asm.stream_txns, 100)
    end

    test "streamed change/message/change ordinals share ONE ascending per-txn space (interleave, no collision) — mirrors v1" do
      # A transactional message emitted BETWEEN two streamed row-changes must sort strictly between
      # them by `ordinal`. The v1 path (Begin→Insert→Message→Insert→Commit) uses a single per-txn
      # `asm.ordinal` counter incremented per change AND per message → 0,1,2. The streamed path
      # historically stamped the message `ordinal = length(buf.changes)` at attach while renumbering
      # changes 0..N-1 at replay → the message tied with the following change (misorder for a consumer
      # interleaving `changes` + `messages` by `ordinal`). Ordinals are a consumer interleaving hint.
      asm = deliver_streamed(StreamDeliverSink, 100)

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"1"}})

      {:ok, asm} =
        Assembler.handle_message(asm, %Replicant.Decoder.Messages.Message{
          transactional?: true,
          xid: 100,
          lsn: 850,
          prefix: "m",
          content: "c"
        })

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"2"}})

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      assert {:transaction, txn, 900, _} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      [c1, c2] = txn.changes
      [m] = txn.messages

      # Emission order was change("1"), message("m"), change("2").
      assert c1.ordinal < m.ordinal, "first change must precede the message by ordinal"
      assert m.ordinal < c2.ordinal, "message must precede the second change by ordinal"
      # No two of the three share an ordinal (the collision this guards against).
      ords = [c1.ordinal, m.ordinal, c2.ordinal]

      assert ords == Enum.uniq(ords),
             "changes and message must not collide on ordinal: #{inspect(ords)}"
    end

    test "an EMPTY StreamCommit does NOT {:skipped}-ack ahead of an OPEN batch — folds into it (CV1 loss guard, spec §7)" do
      # In batch mode a buffered data txn is not yet durable-checkpointed (lib+batch defers the store
      # write to flush; sink-owned defers delivery to flush). An empty streamed txn must NOT
      # {:skipped}-ack its (higher) commit_lsn — that would advance confirmed_flush PAST the buffered,
      # un-checkpointed txn and lose it on a crash-before-flush. It must fold its lsn INTO the batch.
      asm =
        %{
          Replicant.Assembler.new(StreamDeliverSink,
            mode: :lib,
            checkpoint_writer: fn _lsn -> :ok end,
            slot_name: "rep_stream_batch",
            lib_checkpoint: 0,
            batch: [max_transactions: 100, max_delay_ms: 1000, max_span: 1_000_000],
            max_concurrent_txns: 64
          )
          | stream_floor: 0
        }
        |> with_relation(1)

      # A data streamed txn at lsn 900 BUFFERS (batch open, checkpoint NOT yet written).
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"5"}})

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      assert {:buffered, asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      # lib+batch delivers the DATA txn per-txn (consume its :delivered), but the checkpoint is deferred.
      assert_received {:delivered, %Replicant.Transaction{commit_lsn: 900}}
      assert asm.pending_lsn == 900
      assert asm.batch_count == 1

      # An EMPTY streamed txn at lsn 1000 arrives WHILE the 900-batch is still open (un-checkpointed).
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 200, first_segment: true})
      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      result =
        Assembler.handle_message(asm, %StreamCommit{
          xid: 200,
          commit_lsn: 1000,
          end_lsn: 1001,
          commit_timestamp: nil
        })

      # It MUST NOT {:skipped}-ack 1000 ahead of the un-checkpointed 900-batch (that ack would advance
      # the slot past un-checkpointed WAL → loss). It folds 1000 into the batch; the flush acks it only
      # after the buffered data is durable.
      refute match?({:skipped, _, _}, result)
      assert {:buffered, folded} = result
      assert folded.pending_lsn == 1000
      # the empty txn is NOT counted as a delivered txn and delivered nothing.
      assert folded.batch_count == 1
      refute_received {:delivered, _}
    end

    test "a filtered StreamCommit preserves the delivered append frontier in checkpoint-store batching" do
      asm =
        Assembler.new(AppendStreamSink,
          mode: :lib,
          checkpoint_writer: fn lsn ->
            send(self(), {:checkpoint, lsn})
            :ok
          end,
          batch: [max_transactions: 100, max_delay_ms: 1000, max_span: 1_000_000]
        )
        |> with_relation(1)

      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"5"}})

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      assert {:buffered, asm} =
               Assembler.handle_message(asm, %StreamCommit{xid: 100, commit_lsn: 900})

      assert_received {:delivered, %Transaction{commit_lsn: 900}}
      refute_received {:checkpoint, _}

      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 200, first_segment: true})
      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      asm =
        case Assembler.handle_message(asm, %StreamCommit{xid: 200, commit_lsn: 1000}) do
          {:buffered, asm} -> asm
          {:skipped_empty, 1000, asm} -> asm
        end

      assert {:ok, 900, _asm} = Assembler.flush_batch(asm, :max_delay_ms)
      assert_received {:checkpoint, 900}
      refute_received {:delivered, _}
    end

    test "a StreamCommit at or below the sink checkpoint is pre-skipped (effect-once)" do
      asm = deliver_streamed(StreamAt500Sink, 100)

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"1"}})

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      assert {:skipped, 300, _asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 300,
                 end_lsn: 301,
                 commit_timestamp: nil
               })
    end

    test "StreamCommit for an unknown xid halts fail-closed" do
      asm = %{
        Replicant.Assembler.new(StreamDeliverSink, max_concurrent_txns: 64)
        | stream_floor: 0
      }

      assert {:halt, %Replicant.Error{reason: :config_invalid}, _} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 999,
                 commit_lsn: 1,
                 end_lsn: 2,
                 commit_timestamp: nil
               })
    end

    test "a multi-relation streamed Truncate is DELIVERED in rids order (t1 ordinal 0, t2 ordinal 1)" do
      asm =
        %{Replicant.Assembler.new(StreamDeliverSink, max_concurrent_txns: 64) | stream_floor: 0}
        |> with_named_relation(1, "t1")
        |> with_named_relation(2, "t2")

      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})
      {:ok, asm} = Assembler.handle_message(asm, %Truncate{xid: 100, truncated_relations: [1, 2]})
      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      assert {:transaction, _txn, 900, _asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      assert_received {:delivered, txn}

      # End-to-end order lock the Task-5 buffer-level test could not assert: the buffer stores
      # truncate changes reversed (head-first [t2, t1]); commit-time Enum.reverse must restore rids
      # order [t1, t2] with ascending ordinals. FAILS if the delivered order were reversed.
      assert [
               %Replicant.Change{op: :truncate, table: "t1", commit_lsn: 900, ordinal: 0},
               %Replicant.Change{op: :truncate, table: "t2", commit_lsn: 900, ordinal: 1}
             ] = txn.changes
    end
  end

  describe "spill trigger (spec §5) — aggregate resident bytes cross the RAM bound" do
    alias Replicant.Decoder.Messages.{Insert, StreamStart}
    alias Replicant.Decoder.Messages.Relation
    alias Replicant.Decoder.Messages.Relation.Column

    defp spilled_asm(base) do
      Replicant.Assembler.new(Replicant.Test.RecordingSink,
        max_concurrent_txns: 64,
        spill: [dir: base, max_spill_bytes: 1_000_000],
        max_inflight_lag: 200,
        slot_name: "sp"
      )
    end

    defp with_rel(asm, rid) do
      rel = %Relation{
        id: rid,
        namespace: "public",
        name: "t",
        replica_identity: :default,
        columns: [%Column{name: "v", type: "int4", flags: [:key], type_modifier: nil}]
      }

      {:ok, asm} = Assembler.handle_message(asm, rel)
      asm
    end

    setup do
      base = Path.join(System.tmp_dir!(), "asm_spill_#{System.unique_integer([:positive])}")
      on_exit(fn -> File.rm_rf(base) end)
      %{base: base}
    end

    test "when aggregate resident bytes exceed max_inflight_lag, the largest buffer's tail spills to disk",
         %{base: base} do
      asm = spilled_asm(base) |> with_rel(1)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})
      # accumulate changes and observe payload bytes over the 200-byte RAM bound
      asm =
        Enum.reduce(1..5, asm, fn v, acc ->
          {:ok, acc} =
            Assembler.handle_message(acc, %Insert{xid: 100, relation_id: 1, tuple_data: {"#{v}"}})

          # 5 * 60 = 300 > 200 → spill fires
          Assembler.observe_bytes(acc, 60)
        end)

      buf = asm.stream_txns[100]
      # after spill, the resident tail is small (bytes below the bound) and a spill file exists
      assert buf.spilled_bytes > 0
      assert buf.resident_bytes <= 200
      assert buf.spill != nil
      assert File.exists?(buf.spill.path)
      # total spilled tracked on the assembler for the Connection cast (Task 9)
      assert asm.spilled_total == buf.spilled_bytes
    end

    test "with spill NOT configured, buffers never spill (unchanged in-memory behavior)", %{
      base: _base
    } do
      asm =
        Replicant.Assembler.new(Replicant.Test.RecordingSink, max_concurrent_txns: 64)
        |> with_rel(1)

      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      asm =
        Enum.reduce(1..5, asm, fn v, acc ->
          {:ok, acc} =
            Assembler.handle_message(acc, %Insert{xid: 100, relation_id: 1, tuple_data: {"#{v}"}})

          Assembler.observe_bytes(acc, 1_000)
        end)

      assert asm.stream_txns[100].spill == nil
      assert Map.get(asm, :spilled_total, 0) == 0
    end

    test "the LARGEST of several concurrent buffers is the one whose tail spills", %{base: base} do
      # Two concurrent in-progress streamed transactions with DIFFERENT resident bytes. `observe_bytes`
      # targets `current_stream_xid`, which a (re-entrant) StreamStart sets — so a StreamStart before
      # each observe routes bytes to the intended buffer. Buffer B (xid 200, 160 resident) is strictly
      # larger than buffer A (xid 100, 50 resident); crossing the 200-byte aggregate bound must spill
      # B's tail and leave A resident — the defining `Enum.max_by` selection in spill_largest.
      asm = spilled_asm(base) |> with_rel(1)

      # A: xid 100, one insert, 50 resident bytes.
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"a"}})

      asm = Assembler.observe_bytes(asm, 50)

      # B: xid 200, two inserts, 160 resident bytes — crosses the aggregate bound (50 + 160 = 210 > 200).
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 200, first_segment: true})

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 200, relation_id: 1, tuple_data: {"b"}})

      asm = Assembler.observe_bytes(asm, 80)

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 200, relation_id: 1, tuple_data: {"c"}})

      asm = Assembler.observe_bytes(asm, 80)

      # B (the larger buffer) spilled; A (the smaller) stayed fully resident.
      assert asm.stream_txns[200].spill != nil
      assert asm.stream_txns[200].spilled_bytes > 0
      assert asm.stream_txns[200].resident_bytes == 0
      assert asm.stream_txns[100].spill == nil
      assert asm.stream_txns[100].resident_bytes == 50
    end

    test "a SPILLED StreamCommit delivers a lazy Reader %Transaction{} (effect-once), stamped + filtered, and deletes the spill file",
         %{base: base} do
      alias Replicant.Decoder.Messages.{
        Insert,
        StreamAbort,
        StreamCommit,
        StreamStart,
        StreamStop
      }

      defmodule SpillDeliverSink do
        def checkpoint, do: {:ok, nil}

        def handle_transaction(txn) do
          # consume the lazy changes WITHIN the call (single-pass) — send each record
          Enum.each(txn.changes, fn c -> send(self(), {:row, c.record["v"], c.ordinal}) end)
          {:ok, txn.commit_lsn}
        end
      end

      asm =
        %{
          Replicant.Assembler.new(SpillDeliverSink,
            max_concurrent_txns: 64,
            spill: [dir: base, max_spill_bytes: 1_000_000],
            max_inflight_lag: 120,
            slot_name: "sp"
          )
          | stream_floor: 0
        }
        |> with_rel(1)

      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      # force spill: subxid 100 rows 1,2 spilled; subxid 101 row 9 spilled then aborted; row 3 resident
      asm =
        Enum.reduce([{100, 1}, {100, 2}, {101, 9}], asm, fn {sx, v}, acc ->
          {:ok, acc} =
            Assembler.handle_message(acc, %Insert{xid: sx, relation_id: 1, tuple_data: {"#{v}"}})

          Assembler.observe_bytes(acc, 60)
        end)

      {:ok, asm} = Assembler.handle_message(asm, %StreamAbort{xid: 100, subxid: 101})

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"3"}})

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})
      spill_path = asm.stream_txns[100].spill && asm.stream_txns[100].spill.path
      assert spill_path && File.exists?(spill_path)

      assert {:transaction, txn, 900, asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      assert txn.commit_lsn == 900

      # delivered effect-once: rows 1,2 (spilled) then 3 (resident); 9 (subxid 101) filtered.
      # Ordinals come from the shared per-txn accumulation counter (preserved at replay), so the
      # aborted row 9 (seq 2) leaves a GAP — surviving rows are 0,1,3, NOT re-densified to 0,1,2.
      # This mirrors v1 (a message/aborted slot shifts the counter) and keeps changes+messages on
      # one ascending ordinal space; sorting the delivered union by ordinal stays commit-order.
      assert_received {:row, 1, 0}
      assert_received {:row, 2, 1}
      assert_received {:row, 3, 3}
      refute_received {:row, 9, _}
      # spill file deleted after delivery; stream buffer cleared; spilled_total decremented
      refute File.exists?(spill_path)
      refute Map.has_key?(asm.stream_txns, 100)
      assert asm.spilled_total == 0
    end

    test "a transactional message interleaves by ordinal with SPILLED streamed changes (shared per-txn counter, spec §5)",
         %{base: base} do
      alias Replicant.Decoder.Messages.{Insert, Message, StreamCommit, StreamStart, StreamStop}

      defmodule SpillMsgSink do
        def checkpoint, do: {:ok, nil}

        def handle_transaction(txn) do
          Enum.each(txn.changes, fn c -> send(self(), {:row, c.record["v"], c.ordinal}) end)
          Enum.each(txn.messages, fn m -> send(self(), {:msg, m.prefix, m.ordinal}) end)
          {:ok, txn.commit_lsn}
        end
      end

      asm =
        %{
          Replicant.Assembler.new(SpillMsgSink,
            max_concurrent_txns: 64,
            spill: [dir: base, max_spill_bytes: 1_000_000],
            max_inflight_lag: 120,
            slot_name: "spm"
          )
          | stream_floor: 0
        }
        |> with_rel(1)

      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      # Row 1 + row 2 cross the RAM bound and spill; a message is emitted BETWEEN them.
      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"1"}})

      asm = Assembler.observe_bytes(asm, 100)

      {:ok, asm} =
        Assembler.handle_message(asm, %Message{
          transactional?: true,
          xid: 100,
          lsn: 850,
          prefix: "mid",
          content: "c"
        })

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"2"}})

      asm = Assembler.observe_bytes(asm, 100)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})
      assert asm.stream_txns[100].spill && File.exists?(asm.stream_txns[100].spill.path)

      assert {:transaction, _txn, 900, _} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      # Emission order row1, message, row2 → ordinals 0, 1, 2 across the change/message union, even
      # though the changes were delivered lazily from the spill file.
      assert_received {:row, 1, 0}
      assert_received {:msg, "mid", 1}
      assert_received {:row, 2, 2}
    end

    test "empty-suppression (all spilled subxids aborted) CLOSES the spill device, not just unlinks the file — no FD leak (:emfile guard)",
         %{base: base} do
      alias Replicant.Decoder.Messages.{
        Insert,
        StreamAbort,
        StreamCommit,
        StreamStart,
        StreamStop
      }

      asm =
        %{
          Replicant.Assembler.new(Replicant.Test.RecordingSink,
            max_concurrent_txns: 64,
            spill: [dir: base, max_spill_bytes: 1_000_000],
            max_inflight_lag: 120,
            slot_name: "sp"
          )
          | stream_floor: 0
        }
        |> with_rel(1)

      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      # 3 rows ALL under subxid 101, 60 bytes each → 180 > 120 forces a spill (a device opens; the
      # whole resident tail flushes to disk). Aborting subxid 101 then makes every change (spilled +
      # resident) aborted, so the StreamCommit routes to empty-suppression (resident == [] and
      # spilled_live == 0) — the branch that (before the fix) unlinked the file but never closed the
      # device.
      asm =
        Enum.reduce(1..3, asm, fn v, acc ->
          {:ok, acc} =
            Assembler.handle_message(acc, %Insert{xid: 101, relation_id: 1, tuple_data: {"#{v}"}})

          Assembler.observe_bytes(acc, 60)
        end)

      {:ok, asm} = Assembler.handle_message(asm, %StreamAbort{xid: 100, subxid: 101})
      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      handle = asm.stream_txns[100].spill
      assert handle != nil
      assert File.exists?(handle.path)

      # {:skipped_empty}: ack is sink-kind-gated at the AssemblerServer (Rule 3).
      assert {:skipped_empty, 900, _asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      # The device must be CLOSED (Spill.discard), not merely unlinked (Spill.rm): a write to a closed
      # device errors value-free, proving the FD was released. RED with Spill.rm — the file is unlinked
      # but the device stays open, so a POSIX write to the still-open (now-unlinked) inode succeeds.
      change = %Replicant.Change{op: :insert, schema: "public", table: "t", record: %{"v" => 1}}

      assert {:error, %Replicant.Error{reason: :spill_io_failed}} =
               Replicant.Spill.append(handle, 101, change)
    end

    test "a SPILLED StreamCommit whose sink FAULTS halts AND still deletes the spill file (no orphan on fault-halt, spec §8)",
         %{base: base} do
      alias Replicant.Decoder.Messages.{Insert, StreamCommit, StreamStart, StreamStop}

      # A per-txn sink (handle_transaction/1, NO batch:) that FAULTS with {:error, :boom} — routes
      # through deliver_now's {:error, _} branch → {:halt, :sink_failed}. The spilled file must be
      # deleted despite the fault: at StreamCommit the buffer is already out of stream_txns and a
      # per-txn path never records it on batch_spill_paths, so the halt's reset_streams/reset_batch
      # cannot reach it — the delete must happen in deliver_now for ALL outcomes, not only {:ok}.
      defmodule SpillFaultSink do
        def checkpoint, do: {:ok, nil}
        def handle_transaction(_txn), do: {:error, :boom}
      end

      asm =
        %{
          Replicant.Assembler.new(SpillFaultSink,
            max_concurrent_txns: 64,
            spill: [dir: base, max_spill_bytes: 1_000_000],
            max_inflight_lag: 120,
            slot_name: "sp"
          )
          | stream_floor: 0
        }
        |> with_rel(1)

      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      # force spill: two inserts over the 120-byte RAM bound spill the tail to disk
      asm =
        Enum.reduce([1, 2], asm, fn v, acc ->
          {:ok, acc} =
            Assembler.handle_message(acc, %Insert{xid: 100, relation_id: 1, tuple_data: {"#{v}"}})

          Assembler.observe_bytes(acc, 80)
        end)

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"3"}})

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      # the spill file exists on disk before StreamCommit
      spill_path = asm.stream_txns[100].spill && asm.stream_txns[100].spill.path
      assert spill_path && File.exists?(spill_path)

      # StreamCommit delivers the spilled Reader %Transaction{} through the faulting sink → HALT
      assert {:halt, %Replicant.Error{reason: :sink_failed}, _asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      # ...and the spill file is cleaned up DESPITE the fault — not orphaned until the next reconnect
      # sweep. (RED before the fix: the delete lived only in the {:ok, _lsn} branch, so this file
      # survived the fault-halt → File.exists?(spill_path) == true.)
      refute File.exists?(spill_path)
    end

    test "a spill I/O fault (recorded on spill_fault) halts :spill_io_failed at StreamCommit", %{
      base: base
    } do
      alias Replicant.Decoder.Messages.{StreamCommit, StreamStart}

      asm =
        %{spilled_asm(base) | spill_fault: %Replicant.Error{reason: :spill_io_failed}}
        |> with_rel(1)

      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      assert {:halt, %Replicant.Error{reason: :spill_io_failed}, _} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })
    end

    test "exceeding max_spill_bytes halts :spill_exhausted AND emits the value-free [:stream, :spill_exhausted] event",
         %{base: base} do
      alias Replicant.Decoder.Messages.{Insert, StreamStart}

      test_pid = self()

      :telemetry.attach(
        {__MODULE__, :spill_exhausted},
        [:replicant, :stream, :spill_exhausted],
        fn _e, _m, meta, _ -> send(test_pid, {:exhausted, meta}) end,
        nil
      )

      asm =
        %{
          Replicant.Assembler.new(Replicant.Test.RecordingSink,
            max_concurrent_txns: 64,
            spill: [dir: base, max_spill_bytes: 50],
            max_inflight_lag: 40,
            slot_name: "sp"
          )
          | stream_floor: 0
        }
        |> with_rel(1)

      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"1"}})

      asm = Assembler.observe_bytes(asm, 60)
      assert %Replicant.Error{reason: :spill_exhausted} = asm.spill_fault
      assert_received {:exhausted, %{reason: :spill_exhausted, byte_size: bytes}} when bytes > 50
      :telemetry.detach({__MODULE__, :spill_exhausted})

      # The first frame alone exceeds the budget, so no frame reaches disk.
      assert asm.spilled_total == 0

      for path <- Path.wildcard(Path.join([base, "sp", "*.spill"])) do
        assert File.stat!(path).size == 0
      end

      assert {:halt, %Replicant.Error{reason: :spill_exhausted}, asm} =
               Assembler.handle_message(asm, %Messages.StreamCommit{xid: 100, commit_lsn: 900})

      Assembler.reset_replication(asm)
      assert Path.wildcard(Path.join([base, "sp", "*.spill"])) == []
    end

    test "a Reader faulting mid-read (spill file gone) halts :spill_io_failed through deliver_now (NOT :sink_failed), value-free",
         %{base: base} do
      alias Replicant.Decoder.Messages.{Insert, StreamCommit, StreamStart, StreamStop}
      alias Replicant.Decoder.Messages.Relation
      alias Replicant.Decoder.Messages.Relation.Column

      defmodule ForcingSink do
        def checkpoint, do: {:ok, nil}

        def handle_transaction(txn) do
          # FORCE the lazy Reader inside the sink call — a missing spill file raises Spill.Error here.
          _ = Enum.to_list(txn.changes)
          {:ok, txn.commit_lsn}
        end
      end

      # A `text` column so the secret string survives casting into `record["v"]` (an int4 column would
      # reject "SEKRET" at accumulate time and never spill it) — makes the value-free refute non-vacuous.
      text_rel = %Relation{
        id: 1,
        namespace: "public",
        name: "t",
        replica_identity: :default,
        columns: [%Column{name: "v", type: "text", flags: [:key], type_modifier: nil}]
      }

      asm =
        %{
          Replicant.Assembler.new(ForcingSink,
            max_concurrent_txns: 64,
            spill: [dir: base, max_spill_bytes: 1_000_000],
            max_inflight_lag: 120,
            slot_name: "sp"
          )
          | stream_floor: 0
        }

      {:ok, asm} = Assembler.handle_message(asm, text_rel)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})
      # force a spill: the secret-bearing rows land on disk (subxid 100).
      asm =
        Enum.reduce(1..3, asm, fn _i, acc ->
          {:ok, acc} =
            Assembler.handle_message(acc, %Insert{
              xid: 100,
              relation_id: 1,
              tuple_data: {"SEKRET"}
            })

          Assembler.observe_bytes(acc, 60)
        end)

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})
      spill_path = asm.stream_txns[100].spill && asm.stream_txns[100].spill.path
      assert spill_path && File.exists?(spill_path)

      # Delete the spill file BEFORE StreamCommit: at commit `Spill.close` frees the write fd, then the
      # Reader re-opens the now-missing path → ENOENT → Spill.Error raised INSIDE the sink's force.
      File.rm!(spill_path)

      assert {:halt, %Replicant.Error{reason: :spill_io_failed} = err, _} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      # The halt is attributed to :spill_io_failed by deliver_now (NOT :sink_failed) and carries the
      # fixed reason ONLY — no spilled row bytes leak (Critical Rule 1, belt-and-suspenders).
      refute inspect(err) <> Exception.message(err) =~ "SEKRET"
    end
  end

  describe "spill × sink-owned batch (spec §5/§6) — spill-file ownership migrates into the batch" do
    alias Replicant.{AssemblerServer, Connection}
    alias Replicant.Decoder.Messages.StreamCommit

    # Cross-mode composition (Task 8): a SPILLED streamed txn in a SINK-OWNED batch is only BUFFERED
    # at StreamCommit (not delivered until flush), so its spill file must SURVIVE from StreamCommit
    # to flush/reset — the deliver_now delete never runs for this path (it routes to
    # buffer_for_delivery). The migrated path is recorded on `batch_spill_paths` and deleted exactly
    # once at flush (handle_batch re-reads the Reader from the file) OR at reset_batch — no orphan,
    # no use-after-delete, no double-delete (per-txn / lib+batch use deliver_now and never record).
    defmodule SpillBatchSink do
      def checkpoint, do: {:ok, nil}

      def handle_batch(txns) do
        Enum.each(txns, fn t ->
          Enum.each(t.changes, fn c -> send(self(), {:bd, c.record["v"]}) end)
        end)

        {:ok, List.last(txns).commit_lsn}
      end
    end

    defmodule SpillBatchFaultSink do
      def checkpoint, do: {:ok, nil}
      def handle_batch(_txns), do: {:error, :boom}
    end

    # Forces the lazy Reader INSIDE handle_batch, so a missing spill file raises Spill.Error there —
    # the batch-flush parity of deliver_now's ForcingSink (a Reader fault mid-read, spec §5).
    defmodule ForcingFaultBatchSink do
      def checkpoint, do: {:ok, nil}

      def handle_batch(txns) do
        Enum.each(txns, fn t -> Enum.to_list(t.changes) end)
        {:ok, List.last(txns).commit_lsn}
      end
    end

    defp spill_batch_asm(base, sink) do
      alias Replicant.Decoder.Messages.Relation
      alias Replicant.Decoder.Messages.Relation.Column

      rel = %Relation{
        id: 1,
        namespace: "public",
        name: "t",
        replica_identity: :default,
        columns: [%Column{name: "v", type: "int4", flags: [:key], type_modifier: nil}]
      }

      asm = %{
        Replicant.Assembler.new(sink,
          batch: [max_transactions: 100, max_delay_ms: 1000, max_span: 1_000_000],
          max_concurrent_txns: 64,
          spill: [dir: base, max_spill_bytes: 1_000_000],
          max_inflight_lag: 120,
          slot_name: "sp"
        )
        | stream_floor: 0
      }

      {:ok, asm} = Assembler.handle_message(asm, rel)
      asm
    end

    # Stream one txn (top-level `xid`) whose rows carry the distinct integer values in `values`,
    # forced to spill by observing 60 payload bytes per row over the 120-byte RAM bound. Leaves the
    # segment closed (StreamStop) — ready for the caller's StreamCommit. Returns {asm, spill_path}.
    defp stream_spilled_txn(asm, xid, values) do
      alias Replicant.Decoder.Messages.{Insert, StreamStart, StreamStop}

      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: xid, first_segment: true})

      asm =
        Enum.reduce(values, asm, fn v, acc ->
          {:ok, acc} =
            Assembler.handle_message(acc, %Insert{xid: xid, relation_id: 1, tuple_data: {"#{v}"}})

          Assembler.observe_bytes(acc, 60)
        end)

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})
      {asm, asm.stream_txns[xid].spill.path}
    end

    defp spill_batch_setup(base, sink) do
      spill_batch_asm(base, sink) |> stream_spilled_txn(100, 1..3)
    end

    setup do
      base = Path.join(System.tmp_dir!(), "asm_spill_batch_#{System.unique_integer([:positive])}")
      on_exit(fn -> File.rm_rf(base) end)
      %{base: base}
    end

    test "an expired batch timer cannot flush the replacement batch", %{base: base} do
      {:ok, state} = AssemblerServer.init(slot_name: "sp", sink: SpillBatchSink)
      {asm, _path} = spill_batch_setup(base, SpillBatchSink)
      asm = %{asm | batch: Keyword.put(asm.batch, :max_delay_ms, 10)}

      assert {:noreply, state} =
               AssemblerServer.handle_cast(
                 {:message, %StreamCommit{xid: 100, commit_lsn: 900}, 0, self()},
                 %{state | asm: asm}
               )

      expired =
        receive do
          :batch_timeout -> :batch_timeout
          {:timeout, _ref, :batch_timeout} = timeout -> timeout
        after
          1000 -> flunk("the first batch timer did not fire")
        end

      {:noreply, state} = AssemblerServer.handle_cast({:reset_batch}, state)
      {asm, path} = stream_spilled_txn(state.asm, 200, 4..6)
      asm = %{asm | batch: Keyword.put(asm.batch, :max_delay_ms, 60_000)}

      assert {:noreply, state} =
               AssemblerServer.handle_cast(
                 {:message, %StreamCommit{xid: 200, commit_lsn: 1000}, 0, self()},
                 %{state | asm: asm}
               )

      {:noreply, after_expiry} = AssemblerServer.handle_info(expired, state)

      try do
        assert after_expiry.batch_timer == state.batch_timer
        assert after_expiry.asm.pending_lsn == 1000
        assert File.exists?(path)
        refute_received {:sink_committed, _}
        refute_received {:bd, _}
      after
        AssemblerServer.handle_cast({:reset_batch}, after_expiry)
      end
    end

    test "connection activation cannot unlink a spill file before a pending flush opens it",
         %{base: base} do
      {asm, path} = spill_batch_setup(base, SpillBatchSink)

      assert {:buffered, asm} =
               Assembler.handle_message(asm, %StreamCommit{xid: 100, commit_lsn: 900})

      assert File.exists?(path)

      # Run the connection's activation callback while the assembler still owns its batch.
      connection = %Connection{
        step: :read_slot_origin,
        slot_name: asm.slot_name,
        publication: ["pub"],
        streaming: [spill: asm.spill],
        batch_delivery: asm.batch,
        sink: SpillBatchSink
      }

      assert {:stream, _sql, [], _state} =
               Connection.handle_result([%Postgrex.Result{rows: [["0/100"]]}], connection)

      assert {:ok, 900, _asm} = Assembler.flush_batch(asm, :max_delay_ms)
      assert_received {:bd, 1}
      assert_received {:bd, 2}
      assert_received {:bd, 3}
      refute File.exists?(path)
    end

    test "a batch failure removes the batch spill and any open stream spill", %{base: base} do
      {asm, batch_path} = spill_batch_setup(base, SpillBatchFaultSink)

      assert {:buffered, asm} =
               Assembler.handle_message(asm, %StreamCommit{xid: 100, commit_lsn: 900})

      {asm, open_path} = stream_spilled_txn(asm, 200, 4..6)
      assert File.exists?(batch_path)
      assert File.exists?(open_path)

      assert {:error, %Replicant.Error{reason: :sink_failed}, asm} =
               Assembler.flush_batch(asm, :max_delay_ms)

      assert File.ls!(Path.join(base, "sp")) == []
      assert asm.stream_txns == %{}
      assert asm.batch_spill_paths == []
    end

    test "a batch-owned spill consumes disk budget until the reader is flushed", %{base: base} do
      {asm, first_path} = spill_batch_setup(base, SpillBatchSink)
      first_size = File.stat!(first_path).size
      ceiling = first_size + div(first_size, 2)
      asm = %{asm | spill: Keyword.put(asm.spill, :max_spill_bytes, ceiling)}

      assert {:buffered, asm} =
               Assembler.handle_message(asm, %StreamCommit{xid: 100, commit_lsn: 900})

      {asm, second_path} = stream_spilled_txn(asm, 200, 4..6)
      second_size = File.stat!(second_path).size
      assert second_size > 0
      assert first_size + second_size <= ceiling
      assert asm.spilled_total == first_size + second_size
      assert %Replicant.Error{reason: :spill_exhausted} = asm.spill_fault

      assert {:ok, 900, asm} = Assembler.flush_batch(asm, :max_delay_ms)
      assert_received {:bd, 1}
      assert_received {:bd, 2}
      assert_received {:bd, 3}
      refute File.exists?(first_path)
      assert asm.spilled_total == second_size

      assert {:halt, %Replicant.Error{reason: :spill_exhausted}, asm} =
               Assembler.handle_message(asm, %StreamCommit{xid: 200, commit_lsn: 1000})

      Assembler.reset_replication(asm)
      assert File.ls!(Path.join(base, "sp")) == []
    end

    test "a spilled txn in a sink-owned batch migrates its spill file to the batch; flush deletes it (no orphan, no use-after-delete)",
         %{base: base} do
      alias Replicant.Decoder.Messages.StreamCommit
      {asm, path} = spill_batch_setup(base, SpillBatchSink)
      assert File.exists?(path)

      assert {:buffered, asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      # migrated onto the batch accumulator; the stream buffer is gone; the file SURVIVES (buffered,
      # not yet delivered — deliver_now's delete never ran for this sink-owned-batch path).
      assert path in asm.batch_spill_paths
      refute Map.has_key?(asm.stream_txns, 100)
      assert File.exists?(path)

      # flush delivers (handle_batch re-reads the Reader from the file) THEN deletes it exactly once.
      # Assert ALL THREE rows in order — proving handle_batch read the WHOLE migrated Reader from the
      # file (not a half-exhausted stream), not just the first frame.
      assert {:ok, 900, asm} = Assembler.flush_batch(asm, :max_transactions)
      assert_received {:bd, 1}
      assert_received {:bd, 2}
      assert_received {:bd, 3}
      assert asm.batch_spill_paths == []
      refute File.exists?(path)
    end

    test "a handle_batch FAULT deletes the migrated spill file too — no cleartext orphan on the fail-closed halt (CV1)",
         %{base: base} do
      alias Replicant.Decoder.Messages.StreamCommit
      {asm, path} = spill_batch_setup(base, SpillBatchFaultSink)

      assert {:buffered, asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      # The spilled txn is buffered; its migrated file is on disk (cleartext row values at rest).
      assert path in asm.batch_spill_paths
      assert File.exists?(path)

      # handle_batch faults → flush halts fail-closed. The fault branch MUST delete the migrated
      # spill file (the batch re-streams from the durable checkpoint on restart — fresh files), else
      # the cleartext file orphans until the next per-slot startup sweep. Mirrors the {:ok} branch's
      # cleanup + deliver_now's fault cleanup (dab7f2f).
      assert {:error, %Replicant.Error{reason: :sink_failed}, asm} =
               Assembler.flush_batch(asm, :max_transactions)

      refute File.exists?(path)
      assert asm.batch_spill_paths == []
    end

    test "a Reader faulting mid-read during handle_batch halts :spill_io_failed (NOT :sink_failed), value-free — batch parity with deliver_now",
         %{base: base} do
      alias Replicant.Decoder.Messages.{Insert, Relation, StreamCommit, StreamStart, StreamStop}
      alias Replicant.Decoder.Messages.Relation.Column

      # A `text` column so the secret survives casting into record["v"] — makes the value-free refute
      # non-vacuous (the secret lives in the spilled file at rest; a scrub regression that inlined the
      # Reader's rows into %Error{} would surface it).
      text_rel = %Relation{
        id: 1,
        namespace: "public",
        name: "t",
        replica_identity: :default,
        columns: [%Column{name: "v", type: "text", flags: [:key], type_modifier: nil}]
      }

      asm =
        %{
          Replicant.Assembler.new(ForcingFaultBatchSink,
            batch: [max_transactions: 100, max_delay_ms: 1000, max_span: 1_000_000],
            max_concurrent_txns: 64,
            spill: [dir: base, max_spill_bytes: 1_000_000],
            max_inflight_lag: 120,
            slot_name: "sp"
          )
          | stream_floor: 0
        }

      {:ok, asm} = Assembler.handle_message(asm, text_rel)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      # Force a spill: the secret-bearing rows land on disk (subxid 100).
      asm =
        Enum.reduce(1..3, asm, fn _i, acc ->
          {:ok, acc} =
            Assembler.handle_message(acc, %Insert{
              xid: 100,
              relation_id: 1,
              tuple_data: {"SEKRET"}
            })

          Assembler.observe_bytes(acc, 60)
        end)

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})
      spill_path = asm.stream_txns[100].spill && asm.stream_txns[100].spill.path
      assert spill_path && File.exists?(spill_path)

      # Buffer the spilled txn into the sink-owned batch (handle_batch NOT called yet; file survives).
      assert {:buffered, asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      assert spill_path in asm.batch_spill_paths

      # Delete the spill file BEFORE flush: handle_batch's force re-opens the now-missing path → ENOENT
      # → Spill.Error raised INSIDE handle_batch (mirrors deliver_now's per-txn Reader-fault path).
      File.rm!(spill_path)

      # The spill-IO fault is distinguished from a sink fault (:spill_io_failed, NOT :sink_failed) —
      # the batch parity deliver_now already had — and carries the fixed reason ONLY (Critical Rule 1).
      assert {:error, %Replicant.Error{reason: :spill_io_failed} = err, asm} =
               Assembler.flush_batch(asm, :max_transactions)

      refute inspect(err) =~ "SEKRET"

      # CV1 cleanup still runs on the spill-IO fault branch: the (now-gone) migrated path is cleared.
      assert asm.batch_spill_paths == []
    end

    test "reset_batch (mid-batch reconnect) deletes a migrated spill file — no orphan", %{
      base: base
    } do
      alias Replicant.Decoder.Messages.StreamCommit
      {asm, path} = spill_batch_setup(base, SpillBatchSink)

      assert {:buffered, asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      assert path in asm.batch_spill_paths
      assert File.exists?(path)

      asm = Assembler.reset_batch(asm)
      assert asm.batch_spill_paths == []
      refute File.exists?(path)
    end

    test "TWO spilled txns in one sink-owned batch: BOTH files migrate (prepend accumulation), BOTH survive to flush, BOTH deleted after — no orphan",
         %{base: base} do
      alias Replicant.Decoder.Messages.StreamCommit

      # Two sequential spilled streamed txns (xid 100 rows 1,2,3; xid 200 rows 4,5,6) buffered into the
      # SAME open batch. This is the composition behavior Task 8 exists for: `prepend_path` must
      # ACCUMULATE both paths so ALL survive to flush and ALL are deleted — a single-txn test can't
      # catch a bug where recording replaces instead of accumulates (only the last file would delete).
      asm = spill_batch_asm(base, SpillBatchSink)
      {asm, path1} = stream_spilled_txn(asm, 100, 1..3)

      assert {:buffered, asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      {asm, path2} = stream_spilled_txn(asm, 200, 4..6)

      assert {:buffered, asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 200,
                 commit_lsn: 1000,
                 end_lsn: 1001,
                 commit_timestamp: nil
               })

      # BOTH distinct paths recorded (accumulated, not replaced) and BOTH files exist after buffering.
      assert path1 != path2
      assert path1 in asm.batch_spill_paths
      assert path2 in asm.batch_spill_paths
      assert File.exists?(path1)
      assert File.exists?(path2)

      # flush delivers rows from BOTH txns (handle_batch re-reads BOTH migrated Readers), THEN deletes
      # BOTH files exactly once — the list clears and neither file orphans.
      assert {:ok, 1000, asm} = Assembler.flush_batch(asm, :max_transactions)
      assert_received {:bd, 1}
      assert_received {:bd, 2}
      assert_received {:bd, 3}
      assert_received {:bd, 4}
      assert_received {:bd, 5}
      assert_received {:bd, 6}
      assert asm.batch_spill_paths == []
      refute File.exists?(path1)
      refute File.exists?(path2)
    end

    test "lib+batch: a spilled txn is delivered per-txn and its file is deleted by deliver_now — NO path recorded (disjoint from sink-owned batch)",
         %{base: base} do
      alias Replicant.Decoder.Messages.{Insert, Relation, StreamCommit, StreamStart, StreamStop}
      alias Replicant.Decoder.Messages.Relation.Column

      # Lib mode + checkpoint-batch: the sink persists per-txn (handle_transaction) and only the
      # CHECKPOINT is batched. So a spilled txn routes through deliver_now, which deletes the file
      # after the sink returns {:ok, _} durable — and buffer_txn (lib+batch) records NO spill path.
      defmodule LibBatchSpillSink do
        def handle_transaction(txn) do
          _ = Enum.to_list(txn.changes)
          {:ok, txn.commit_lsn}
        end
      end

      rel = %Relation{
        id: 1,
        namespace: "public",
        name: "t",
        replica_identity: :default,
        columns: [%Column{name: "v", type: "int4", flags: [:key], type_modifier: nil}]
      }

      asm =
        %{
          Replicant.Assembler.new(LibBatchSpillSink,
            mode: :lib,
            checkpoint_writer: fn _lsn -> :ok end,
            slot_name: "rep_batch",
            lib_checkpoint: 0,
            batch: [max_transactions: 100, max_delay_ms: 1000, max_span: 1_000_000],
            max_concurrent_txns: 64,
            spill: [dir: base, max_spill_bytes: 1_000_000],
            max_inflight_lag: 120
          )
          | stream_floor: 0
        }

      {:ok, asm} = Assembler.handle_message(asm, rel)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      asm =
        Enum.reduce(1..3, asm, fn v, acc ->
          {:ok, acc} =
            Assembler.handle_message(acc, %Insert{xid: 100, relation_id: 1, tuple_data: {"#{v}"}})

          Assembler.observe_bytes(acc, 60)
        end)

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})
      path = asm.stream_txns[100].spill.path
      assert File.exists?(path)

      # lib+batch buffers the checkpoint (returns {:buffered, _}) AFTER the sink returns durable; the
      # spill file is deleted by deliver_now's {:ok, _} branch, and NO path is recorded on the batch.
      assert {:buffered, asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      refute File.exists?(path)
      assert asm.batch_spill_paths == []
    end
  end

  describe "A2 messages (spec §6/§7)" do
    alias Replicant.Decoder.Messages.{Begin, Commit, Message}

    # A sink that RAISES from handle_message/2 embedding the message content in the
    # exception message — the value-free boundary (Critical Rule 1) must scrub it so
    # neither the %Error{} nor its inspect/message renderings carry the content.
    defmodule RaisingMessageSink do
      @behaviour Replicant.Sink
      def checkpoint, do: {:ok, nil}
      def handle_transaction(_), do: {:ok, 0}
      def handle_message(msg, _ctx), do: raise("boom #{msg.content}")
    end

    # Records the delivered %Transaction{} so a streamed transactional message's
    # arrival in txn.messages is observable (clause (a) regression, A2 Task 8 review).
    defmodule StreamMessageSink do
      def checkpoint, do: {:ok, nil}

      def handle_transaction(txn) do
        send(self(), {:delivered, txn})
        {:ok, txn.commit_lsn}
      end
    end

    test "a transactional Message attaches to the open transaction's messages list with an ordinal" do
      # Begin → Message(flags=1) → Commit; the delivered %Transaction{} carries the message.
      asm = Assembler.new(RecordingSink)
      {:ok, asm} = Assembler.handle_message(asm, %Begin{final_lsn: 100, xid: 1})

      {:ok, asm} =
        Assembler.handle_message(asm, %Message{
          transactional?: true,
          lsn: 100,
          prefix: "p",
          content: "c"
        })

      assert {:transaction, txn, 100, _asm} = Assembler.handle_message(asm, %Commit{lsn: 100})
      assert [%Message{prefix: "p", content: "c", ordinal: 0}] = txn.messages
    end

    # Regression for clause (a) — the STREAMED transactional message accumulate clause (assembler.ex:411).
    # A streamed transactional message carries `xid` and arrives inside an open stream with `txn: nil`;
    # it MUST match clause (a) BEFORE the `txn: nil` guards, accumulating into `stream_txns[top].messages`.
    # If clause (a) were removed, the message would miss clause (b) (no `txn` buffer), miss clause (c)
    # (`xid: nil` guard fails — the streamed message carries an integer xid), miss clause (d)
    # (`transactional?: false` guard fails) and fall through to `:unsupported_message` →
    # `{:halt, _}` with NO delivered transaction. This test would then fail on BOTH the
    # `{:transaction, ...}` match and the message-presence assertion.
    test "a STREAMED transactional Message accumulates into the stream buffer and rides the StreamCommit's %Transaction{} (clause a)" do
      alias Replicant.Decoder.Messages.{Insert, StreamCommit, StreamStart, StreamStop}

      asm = %{
        Assembler.new(StreamMessageSink, max_concurrent_txns: 64)
        | stream_floor: 0
      }

      # A relation must be cached before any streamed change can be identified.
      rel = %Replicant.Decoder.Messages.Relation{
        id: 1,
        namespace: "public",
        name: "t",
        replica_identity: :default,
        columns: [
          %Replicant.Decoder.Messages.Relation.Column{
            name: "v",
            type: "int4",
            flags: [:key],
            type_modifier: nil
          }
        ]
      }

      {:ok, asm} = Assembler.handle_message(asm, rel)
      {:ok, asm} = Assembler.handle_message(asm, %StreamStart{xid: 100, first_segment: true})

      # At least one change keeps the streamed txn NON-empty so StreamCommit delivers (rather than
      # suppressing an empty txn). The message's ordinal is `length(buf.changes)` at attach, so this
      # Insert (→ one change) makes the message's ordinal 1.
      {:ok, asm} =
        Assembler.handle_message(asm, %Insert{xid: 100, relation_id: 1, tuple_data: {"1"}})

      # The streamed transactional message carries `xid` (set by the streamed decode). This is the
      # message that MUST route to clause (a) — not the `txn: nil` row-before-Begin guard.
      {:ok, asm} =
        Assembler.handle_message(asm, %Message{
          transactional?: true,
          xid: 100,
          lsn: 850,
          prefix: "p",
          content: "streamed-msg"
        })

      # The message accumulated into the open stream buffer (clause a), NOT halted.
      assert [%Message{prefix: "p", content: "streamed-msg", xid: 100}] =
               asm.stream_txns[100].messages

      {:ok, asm} = Assembler.handle_message(asm, %StreamStop{})

      assert {:transaction, txn, 900, asm} =
               Assembler.handle_message(asm, %StreamCommit{
                 xid: 100,
                 commit_lsn: 900,
                 end_lsn: 901,
                 commit_timestamp: nil
               })

      # The delivered %Transaction{} carries the message with its `xid` AND the ordinal from the
      # shared per-txn counter at attach (1, after the one Insert above took seq 0). Both assertions
      # regress if clause (a) is removed (the message would mis-route to :unsupported_message →
      # {:halt, _}, no delivered transaction, no txn.messages).
      assert [%Message{prefix: "p", content: "streamed-msg", xid: 100, ordinal: 1}] =
               txn.messages

      assert_received {:delivered, ^txn}
      # buffer cleared
      refute Map.has_key?(asm.stream_txns, 100)
    end

    test "a non-transactional Message delivers via handle_message/2 and returns {:message_delivered, lsn, asm}" do
      asm = Assembler.new(RecordingSink)
      msg = %Message{transactional?: false, lsn: 200, prefix: "p", content: "c"}

      assert {:message_delivered, 200, _asm} = Assembler.handle_message(asm, msg)
    end

    test "a non-transactional Message with a raising handle_message/2 halts fail-closed value-free (Rule 1)" do
      asm = Assembler.new(RaisingMessageSink)
      msg = %Message{transactional?: false, lsn: 200, prefix: "p", content: "secret-content"}

      {:halt, err, _asm} = Assembler.handle_message(asm, msg)
      assert err.reason == :sink_failed

      # Rule 1 value-free proof: the raised exception embedded content ("boom secret-content"); the
      # scrubbed %Error{} and its inspect/message renderings MUST NOT carry it.
      refute inspect(err) <> Exception.message(err) =~ "secret-content"
    end

    # Regression for the batch-boundary branch of clause (d) (assembler.ex:583) — when a batch is
    # open (`batch_pending?/1` true: `pending_lsn` is an integer), a non-transactional message must
    # NOT deliver+ack immediately (that would advance the slot past un-checkpointed buffered WAL →
    # loss on a crash-before-flush, spec §8.4). It signals {:flush_before_message, ...} so the
    # AssemblerServer flushes+acks the batch FIRST, then re-dispatches the message (loss=0).
    # Constructed at the unit level by driving one committed txn through a sink-owned batch
    # assembler (the real path that sets `pending_lsn`); no deep machinery required.
    test "a non-transactional Message arriving with a batch PENDING signals {:flush_before_message, ...} (loss=0, spec §8.4)" do
      # Sink-owned batch: a committed txn is buffered (not delivered), so `pending_lsn` becomes an
      # integer → `batch_pending?/1` is true. This is the exact state clause (d) branches on.
      asm =
        %{
          Assembler.new(RecordingSink,
            batch: [max_transactions: 10, max_delay_ms: 1000, max_span: 1_000_000]
          )
          | stream_floor: 0
        }

      {:ok, asm} = Assembler.handle_message(asm, @batch_rel)
      {:ok, asm} = Assembler.handle_message(asm, %Begin{final_lsn: 100, xid: 1})

      {:ok, asm} =
        Assembler.handle_message(
          asm,
          %Replicant.Decoder.Messages.Insert{relation_id: 1, tuple_data: {"1"}}
        )

      # a real change (an empty commit is suppressed without opening the batch)
      assert {:buffered, asm} = Assembler.handle_message(asm, %Commit{lsn: 100})
      assert Assembler.batch_pending?(asm)

      msg = %Message{transactional?: false, lsn: 200, prefix: "p", content: "c"}

      assert {:flush_before_message, :message_boundary, returned_asm, ^msg} =
               Assembler.handle_message(asm, msg)

      # The Assembler returns the assembler UNCHANGED on this signal (the flush happens in the
      # AssemblerServer); the batch is still pending and the message is NOT yet delivered/acked.
      assert returned_asm.batch_count == 1
      assert Assembler.batch_pending?(returned_asm)
      assert RecordingSink.seen_messages() == []
    end
  end

  describe "transactional message telemetry (spec §10)" do
    alias Replicant.Decoder.Messages.{Begin, Commit, Message}

    test "a delivered transactional message emits [:replicant, :message, :received] with transactional: true" do
      ref = make_ref()
      test_pid = self()

      :telemetry.attach(
        {__MODULE__, ref},
        [:replicant, :message, :received],
        fn _e, _m, meta, _ -> send(test_pid, {:msg_received, meta}) end,
        nil
      )

      asm = Assembler.new(AcceptingSink)
      {:ok, asm} = Assembler.handle_message(asm, %Begin{final_lsn: 100, xid: 1})

      {:ok, asm} =
        Assembler.handle_message(asm, %Message{
          transactional?: true,
          lsn: 101,
          prefix: "outbox",
          content: "payload"
        })

      assert {:transaction, _txn, 200, _} =
               Assembler.handle_message(asm, %Commit{lsn: 200, commit_timestamp: nil})

      # The transactional message rode the txn and is durably delivered → the event fires with
      # transactional: true, the txn's commit_lsn, and the content byte size (Rule 1: never the
      # prefix/content bytes themselves).
      assert_received {:msg_received, meta}
      assert meta.transactional == true
      assert meta.commit_lsn == 200
      assert meta.byte_size == byte_size("payload")

      :telemetry.detach({__MODULE__, ref})
    end

    defmodule NonTxnMsgSink do
      @moduledoc false
      def checkpoint, do: {:ok, nil}
      def handle_message(_msg, _ctx), do: {:ok, nil}
    end

    test "a non-transactional message emits [:replicant, :message, :received] with transactional: false" do
      ref = make_ref()
      test_pid = self()

      :telemetry.attach(
        {__MODULE__, ref},
        [:replicant, :message, :received],
        fn _e, _m, meta, _ -> send(test_pid, {:msg_received, meta}) end,
        nil
      )

      asm = Assembler.new(NonTxnMsgSink)

      assert {:message_delivered, 500, _} =
               Assembler.handle_message(asm, %Message{
                 transactional?: false,
                 lsn: 500,
                 prefix: "hb",
                 content: "tick"
               })

      # The non-txn kind delivers standalone via handle_message/2 and tags the SAME event false —
      # so a consumer distinguishes the two message kinds on `[:message, :received]` (spec §10).
      assert_received {:msg_received, meta}
      assert meta.transactional == false
      assert meta.commit_lsn == 500
      assert meta.byte_size == byte_size("tick")

      :telemetry.detach({__MODULE__, ref})
    end
  end
end
