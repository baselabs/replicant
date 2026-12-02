# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.StreamedSavepointMessagesTest do
  use ExUnit.Case, async: false
  alias Replicant.Test.PG16
  @moduletag :integration

  defmodule Sink do
    @behaviour Replicant.Sink
    def checkpoint, do: {:ok, Agent.get(__MODULE__, & &1.lsn)}

    def handle_transaction(txn) do
      ids = Enum.map(txn.changes, & &1.record["id"])
      message_count = length(txn.messages)

      Agent.update(
        __MODULE__,
        &%{&1 | lsn: txn.commit_lsn, ids: ids, message_count: message_count}
      )

      {:ok, txn.commit_lsn}
    end

    def handle_message(_message, _context), do: :ok
  end

  for spill? <- [false, true] do
    @tag spill: spill?
    test "live pgoutput savepoint message attribution, spill=#{spill?}", %{spill: spill?} do
      start_supervised!(%{
        id: Sink,
        start:
          {Agent, :start_link, [fn -> %{lsn: nil, ids: [], message_count: 0} end, [name: Sink]]}
      })

      ctrl = start_supervised!({Postgrex, PG16.pg_opts()})
      flush = start_supervised!(Supervisor.child_spec({Postgrex, PG16.pg_opts()}, id: :flush))
      slot = "rep_savepoint_msg_#{System.unique_integer([:positive])}"
      spill_dir = Path.join(System.tmp_dir!(), slot)
      Postgrex.query!(ctrl, "CREATE TABLE #{slot} (id int PRIMARY KEY, payload text)", [])
      Postgrex.query!(ctrl, "CREATE PUBLICATION #{slot} FOR TABLE #{slot}", [])

      on_exit(fn ->
        Replicant.stop(slot)
        {:ok, conn} = Postgrex.start_link(PG16.pg_opts())

        PG16.wait_until(fn ->
          Postgrex.query!(conn, "SELECT active FROM pg_replication_slots WHERE slot_name=$1", [
            slot
          ]).rows in [[], [[false]]]
        end)

        Postgrex.query!(
          conn,
          "SELECT pg_drop_replication_slot(slot_name) " <>
            "FROM pg_replication_slots WHERE slot_name = $1",
          [slot]
        )

        Postgrex.query!(conn, "DROP PUBLICATION #{slot}", [])
        Postgrex.query!(conn, "DROP TABLE #{slot}", [])
        PG16.stop_conn(conn)
        File.rm_rf!(spill_dir)
      end)

      streaming = if spill?, do: [spill: [dir: spill_dir, max_spill_bytes: 8_000_000]], else: []

      {:ok, _} =
        Replicant.start_link(
          connection: PG16.pg_opts() ++ [parameters: [logical_decoding_work_mem: "64kB"]],
          slot_name: slot,
          publication: slot,
          sink: Sink,
          go_forward_only: true,
          messages: true,
          streaming: streaming,
          max_inflight_lag: if(spill?, do: 32_000, else: 8_000_000)
        )

      PG16.wait_until(fn ->
        Postgrex.query!(ctrl, "SELECT active FROM pg_replication_slots WHERE slot_name = $1", [
          slot
        ]).rows == [[true]]
      end)

      {:ok, :ok} =
        Postgrex.transaction(
          ctrl,
          fn conn ->
            Postgrex.query!(conn, "INSERT INTO #{slot} VALUES (1, 'parent')", [])
            [[top]] = Postgrex.query!(conn, "SELECT txid_current()", []).rows
            Postgrex.query!(conn, "SAVEPOINT discarded", [])

            Postgrex.query!(
              conn,
              "SELECT pg_logical_emit_message(true, 'savepoint_test', 'synthetic')",
              []
            )

            Postgrex.query!(
              conn,
              """
              INSERT INTO #{slot}
              SELECT g, repeat(md5(g::text), 64) FROM generate_series(2, 1001) g
              """,
              []
            )

            flush_wal(flush)

            PG16.wait_until(
              fn ->
                case buffer(slot, top) do
                  %{message_bytes: bytes} = buf ->
                    Map.get(bytes, top, 0) > 0 and child_xids(buf, top) != [] and
                      (not spill? or buf.spill != nil)

                  _ ->
                    false
                end
              end,
              200
            )

            before = buffer(slot, top)
            message_xids = Enum.map(before.messages, & &1.xid) |> Enum.uniq()

            assert message_xids == [top]
            assert [sub] = child_xids(before, top)
            assert before.resident_bytes >= Map.fetch!(before.message_bytes, top)

            Postgrex.query!(conn, "ROLLBACK TO SAVEPOINT discarded", [])
            flush_wal(flush)
            PG16.wait_until(fn -> MapSet.member?(buffer(slot, top).aborted, sub) end, 200)
            after_abort = buffer(slot, top)

            assert length(after_abort.messages) == 1
            assert after_abort.message_bytes == before.message_bytes
            refute Map.has_key?(after_abort.change_bytes, sub)

            assert after_abort.resident_bytes ==
                     Enum.sum(Map.values(after_abort.change_bytes)) +
                       Enum.sum(Map.values(after_abort.message_bytes))

            Postgrex.query!(conn, "INSERT INTO #{slot} VALUES (1002, 'parent_after')", [])
            :ok
          end,
          timeout: 20_000
        )

      PG16.wait_until(fn -> Agent.get(Sink, & &1.ids) == [1, 1002] end)
      assert Postgrex.query!(ctrl, "SELECT id FROM #{slot} ORDER BY id", []).rows == [[1], [1002]]
      assert %{lsn: delivered, message_count: 1} = Agent.get(Sink, & &1)

      PG16.wait_until(fn ->
        [[flush_lsn]] =
          Postgrex.query!(
            ctrl,
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            [slot]
          ).rows

        {:ok, position} = Replicant.lsn_from_string(flush_lsn)
        position >= delivered
      end)

      if spill?, do: assert(File.ls!(Path.join(spill_dir, slot)) == [])
    end
  end

  defp child_xids(buffer, top) do
    (Enum.map(buffer.changes, &elem(&1, 0)) ++ Map.keys(buffer.spilled_by_subxid))
    |> Enum.uniq()
    |> Enum.reject(&(&1 == top))
  end

  defp buffer(slot, top),
    do:
      :sys.get_state(GenServer.whereis(Replicant.AssemblerServer.via(slot))).asm.stream_txns[top]

  defp flush_wal(conn),
    do: Postgrex.query!(conn, "SELECT pg_logical_emit_message(false, 'flush_test', '')", [])
end
