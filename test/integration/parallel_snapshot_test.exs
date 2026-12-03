# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.ParallelSnapshotTest do
  use ExUnit.Case, async: false
  import ExUnit.CaptureLog

  alias Replicant.Test.PG16

  @moduletag :integration
  @moduletag timeout: 120_000
  @rejected_value "snapshot-test-rejected-row"
  @boundary_id 5000

  defmodule Ledger do
    @moduledoc false
    use Agent

    @behaviour Replicant.Sink

    def start_link(owner), do: Agent.start_link(fn -> {owner, nil} end, name: __MODULE__)

    def reset, do: Agent.update(__MODULE__, fn {owner, _} -> {owner, nil} end)

    @impl true
    def checkpoint, do: {:ok, Agent.get(__MODULE__, &elem(&1, 1))}

    @impl true
    def handle_snapshot(changes, ctx) do
      notify({:batch, self(), changes, ctx})

      receive do
        :persist_batch -> :ok
        {:reject_batch, value} -> {:error, value}
      after
        15_000 -> {:error, :test_timeout}
      end
    end

    @impl true
    def handle_snapshot_complete(lsn) do
      persist(lsn)
      notify({:complete, self(), lsn})
      {:ok, lsn}
    end

    @impl true
    def handle_transaction(txn) do
      persist(txn.commit_lsn)
      notify({:stream, txn.changes})
      {:ok, txn.commit_lsn}
    end

    defp persist(lsn), do: Agent.update(__MODULE__, fn {owner, _} -> {owner, lsn} end)

    defp notify(event), do: send(Agent.get(__MODULE__, &elem(&1, 0)), event)
  end

  setup do
    start_supervised!({Ledger, self()})
    {:ok, ctrl} = Postgrex.start_link(PG16.pg_opts())
    prefix = "rep_parallel_#{System.unique_integer([:positive])}"
    slots = [prefix <> "_serial", prefix <> "_workers"]
    pub = prefix <> "_pub"

    tables = [
      {prefix <> "_large", 2500},
      {prefix <> "_medium", 1250},
      {prefix <> "_small", 17},
      {prefix <> "_filtered", 4},
      {prefix <> "_empty", 0}
    ]

    names = Enum.map(tables, &elem(&1, 0))
    filtered = prefix <> "_filtered"

    on_exit(fn ->
      {:ok, cleanup} = Postgrex.start_link(PG16.pg_opts())

      try do
        Enum.each(slots, &stop_pipeline(cleanup, &1))
        Postgrex.query!(cleanup, "DROP PUBLICATION IF EXISTS #{pub}", [])
        Postgrex.query!(cleanup, "DROP TABLE IF EXISTS #{Enum.join(names, ", ")}", [])
      after
        GenServer.stop(cleanup)
      end
    end)

    for {table, count} <- tables do
      Postgrex.query!(
        ctrl,
        "CREATE TABLE #{table} (id int PRIMARY KEY, private_secret text, visible text)",
        []
      )

      Postgrex.query!(
        ctrl,
        "INSERT INTO #{table} SELECT g, 'test-only-secret', 'seed' FROM generate_series(1, $1) g",
        [count]
      )
    end

    insert(ctrl, filtered, -1)
    entries = Enum.map_join(names, ", ", &publication_entry(&1, filtered))
    Postgrex.query!(ctrl, "CREATE PUBLICATION #{pub} FOR TABLE #{entries}", [])

    %{ctrl: ctrl, pub: pub, slots: slots, tables: tables, filtered: filtered}
  end

  test "three readers deliver the serial ledger and stream every post-export insert", ctx do
    [serial_slot, parallel_slot] = ctx.slots
    start_pipeline(ctx, serial_slot, 1)
    {serial, serial_coordinator} = first_batch(ctx, serial_slot, 1)
    send(serial_coordinator, :persist_batch)
    {serial, _} = drain(serial_coordinator, [serial])
    stop_pipeline(ctx.ctrl, serial_slot)
    Ledger.reset()

    hold_export(parallel_slot)
    start_pipeline(ctx, parallel_slot, 3)
    assert_receive {:exported, coordinator}, 15_000

    # The telemetry handler blocks before discovery or any reader import.
    # A reader using a fresh transaction snapshot would copy these rows.
    {:ok, _} =
      Postgrex.transaction(ctx.ctrl, fn conn ->
        for {table, _size} <- ctx.tables, do: insert(conn, table, @boundary_id)
      end)

    send(coordinator, :import_snapshot)
    {first, ^coordinator} = first_batch(ctx, parallel_slot, 3)
    send(coordinator, :persist_batch)
    {parallel, _} = drain(coordinator, [first])

    assert ledger_rows(serial) == ledger_rows(parallel)
    assert_snapshot_ledger(ctx, serial)
    assert_snapshot_ledger(ctx, parallel)
    assert active_readers(ctx.ctrl, parallel_slot) == 0

    assert_receive {:stream, streamed}, 15_000

    assert Enum.sort(Enum.map(streamed, &{&1.table, &1.record["id"]})) ==
             Enum.sort(Enum.map(ctx.tables, fn {table, _} -> {table, @boundary_id} end))

    refute_received {:stream, _}
  end

  test "a mid-snapshot sink refusal halts and closes every reader", ctx do
    [_serial_slot, slot] = ctx.slots

    attach({:halt, slot}, [:replicant, :pipeline, :halted], fn _, _, meta, owner ->
      send(owner, {:halt, meta})
    end)

    log =
      capture_log(fn ->
        start_pipeline(ctx, slot, 3)
        {_first, coordinator} = first_batch(ctx, slot, 3)
        {_connection, readers} = linked_readers(slot, coordinator)

        send(coordinator, :persist_batch)
        assert_receive {:batch, ^coordinator, _, _}, 15_000
        send(coordinator, {:reject_batch, @rejected_value})

        assert_receive {:halt, %{kind: :snapshot, reason: :snapshot_failed, slot_name: ^slot}},
                       15_000

        refute_received {:complete, _, _}
        assert {:ok, nil} = Ledger.checkpoint()
        refute Enum.any?(readers, &Process.alive?/1)
        PG16.wait_until(fn -> source_backends(ctx.ctrl, slot) == [] end)
      end)

    refute log =~ @rejected_value
  end

  test "a reader whose source backend dies mid-table halts without a handoff", ctx do
    [_serial_slot, slot] = ctx.slots

    attach({:reader_halt, slot}, [:replicant, :pipeline, :halted], fn _, _, meta, owner ->
      send(owner, {:halt, meta})
    end)

    capture_log(fn ->
      start_pipeline(ctx, slot, 3)
      {_first, coordinator} = first_batch(ctx, slot, 3)
      {_connection, readers} = linked_readers(slot, coordinator)

      assert [[true]] =
               Postgrex.query!(
                 ctx.ctrl,
                 """
                 SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                 WHERE application_name = $1 AND backend_type = 'client backend'
                   AND xact_start IS NOT NULL
                 LIMIT 1
                 """,
                 [slot]
               ).rows

      send(coordinator, :persist_batch)
      assert_reader_halt(coordinator, slot)

      refute_received {:complete, _, _}
      assert {:ok, nil} = Ledger.checkpoint()
      PG16.wait_until(fn -> not Enum.any?(readers, &Process.alive?/1) end)
      PG16.wait_until(fn -> source_backends(ctx.ctrl, slot) == [] end)
    end)
  end

  test "killing the exporter while the sink is blocked kills the coordinator and all readers",
       ctx do
    [_serial_slot, slot] = ctx.slots
    start_pipeline(ctx, slot, 3)
    {_batch, coordinator} = first_batch(ctx, slot, 3)
    {connection, readers} = linked_readers(slot, coordinator)
    processes = [coordinator | readers]
    monitors = Enum.map(processes, &Process.monitor/1)

    Process.exit(connection, :kill)

    for monitor <- monitors do
      assert_receive {:DOWN, ^monitor, :process, _, :killed}, 2000
    end

    refute_received {:complete, _, _}
    assert {:ok, nil} = Ledger.checkpoint()
    PG16.wait_until(fn -> source_backends(ctx.ctrl, slot) == [] end)
  end

  test "a terminated exporter resumes from the completed handoff when the slot remains", ctx do
    [_serial_slot, slot] = ctx.slots
    {first, coordinator, connection} = terminate_exporter(ctx, slot)
    lsn = finish_disconnected_snapshot(ctx, slot, coordinator, first)

    assert [{^connection, _}] = Registry.lookup(Replicant.Registry, {slot, :connection})
    assert {:ok, ^lsn} = Ledger.checkpoint()

    [{table, _} | _] = ctx.tables
    insert(ctx.ctrl, table, @boundary_id)
    assert_receive {:stream, [%{op: :insert, table: ^table}]}, 15_000
    refute_received {:batch, _, _, _}
    refute_received {:complete, _, _}
  end

  test "a terminated exporter halts when the slot is dropped before the completed handoff",
       ctx do
    [_serial_slot, slot] = ctx.slots
    {first, coordinator, _connection} = terminate_exporter(ctx, slot)

    attach({:missing_slot, slot}, [:replicant, :pipeline, :halted], fn _, _, meta, owner ->
      send(owner, {:halt, meta})
    end)

    Postgrex.query!(ctx.ctrl, "SELECT pg_drop_replication_slot($1)", [slot])
    lsn = finish_disconnected_snapshot(ctx, slot, coordinator, first)

    assert_receive {:halt,
                    %{kind: :data_gap, reason: :slot_missing_with_checkpoint, slot_name: ^slot}},
                   15_000

    assert {:ok, ^lsn} = Ledger.checkpoint()
    refute_received {:batch, _, _, _}
    refute_received {:complete, _, _}
  end

  test "ignores foreign snapshot results while the current coordinator delivers", ctx do
    [_serial_slot, slot] = ctx.slots
    start_pipeline(ctx, slot, 3)
    {_first, coordinator} = first_batch(ctx, slot, 3)
    {connection, _readers} = linked_readers(slot, coordinator)
    watch_connection(slot, connection, :slot_active)

    attach({:foreign_result, slot}, [:replicant, :pipeline, :halted], fn _, _, meta, owner ->
      send(owner, {:halt, meta})
    end)

    stale = make_ref()
    error = %Replicant.Error{reason: :snapshot_failed}
    send(connection, {:snapshot_done, self(), stale, 1})
    send(connection, {:snapshot_failed, coordinator, stale, error})
    send(connection, {:snapshot_done, 1})
    send(connection, {:snapshot_failed, error})

    send(coordinator, :persist_batch)
    assert_receive {:batch, ^coordinator, changes, meta}, 15_000
    refute_receive {:connection_event, :slot_active}
    refute_received {:halt, %{slot_name: ^slot}}
    assert {:ok, nil} = Ledger.checkpoint()

    send(coordinator, :persist_batch)
    assert {_, lsn} = drain(coordinator, [{changes, meta}])
    assert lsn == meta.snapshot_lsn
    assert_receive {:connection_event, :slot_active}, 15_000
  end

  defp terminate_exporter(ctx, slot) do
    start_pipeline(ctx, slot, 3)
    {first, coordinator} = first_batch(ctx, slot, 3)
    {connection, _readers} = linked_readers(slot, coordinator)
    watch_connection(slot, connection, :disconnected)
    watch_connection(slot, connection, :connected)

    assert [[pid, true]] =
             Postgrex.query!(
               ctx.ctrl,
               """
               SELECT pid, pg_terminate_backend(pid) FROM pg_stat_activity
               WHERE application_name = $1 AND backend_type = 'walsender'
               """,
               [slot]
             ).rows

    PG16.wait_until(fn ->
      Postgrex.query!(ctx.ctrl, "SELECT 1 FROM pg_stat_activity WHERE pid = $1", [pid]).rows == []
    end)

    {first, coordinator, connection}
  end

  defp finish_disconnected_snapshot(ctx, slot, coordinator, first) do
    {_changes, %{snapshot_lsn: expected_lsn}} = first
    ref = Process.monitor(coordinator)

    # Postgrex 0.23 keeps the exporter socket passive after the slot creation query.
    # START_REPLICATION is the next command and observes that the walsender is gone.
    send(coordinator, :persist_batch)
    assert {_, ^expected_lsn} = drain(coordinator, [first])
    assert_receive {:connection_event, :disconnected}, 15_000
    assert_receive {:connection_event, :connected}, 15_000
    assert_receive {:DOWN, ^ref, :process, ^coordinator, :normal}, 15_000
    PG16.wait_until(fn -> source_backends(ctx.ctrl, slot) == [] end)
    expected_lsn
  end

  defp watch_connection(slot, connection, event) do
    attach({event, slot}, [:replicant, :connection, event], fn _, _, _, owner ->
      if self() == connection, do: send(owner, {:connection_event, event})
    end)
  end

  # Keep accepting batches from the surviving readers until the failed one is seen.
  defp assert_reader_halt(coordinator, slot) do
    receive do
      {:batch, ^coordinator, _changes, _metadata} ->
        send(coordinator, :persist_batch)
        assert_reader_halt(coordinator, slot)

      {:halt, %{kind: :snapshot, reason: :snapshot_failed, slot_name: ^slot}} ->
        :ok

      {:complete, ^coordinator, _lsn} ->
        flunk("snapshot handed off after a reader lost its source backend")
    after
      15_000 -> flunk("snapshot did not halt after a reader lost its source backend")
    end
  end

  defp ledger_rows(batches) do
    batches
    |> Enum.flat_map(&elem(&1, 0))
    |> Enum.sort_by(&{&1.table, &1.record["id"]})
  end

  defp assert_snapshot_ledger(ctx, batches) do
    by_table = Enum.group_by(batches, fn {_changes, metadata} -> metadata.table end)

    assert Enum.sort(Map.keys(by_table)) ==
             Enum.sort(Enum.map(ctx.tables, fn {table, _} -> "public.#{table}" end))

    for {table, size} <- ctx.tables do
      entries = Map.fetch!(by_table, "public.#{table}")
      flags = Enum.map(entries, fn {_, metadata} -> metadata.first_for_table? end)
      assert flags == [true | List.duplicate(false, div(max(size - 1, 0), 1000))]

      rows = Enum.flat_map(entries, &elem(&1, 0))
      assert Enum.sort(Enum.map(rows, & &1.record["id"])) == Enum.to_list(1..size//1)

      keys =
        if table == ctx.filtered, do: ["id", "visible"], else: ["id", "private_secret", "visible"]

      assert Enum.all?(rows, &(Enum.sort(Map.keys(&1.record)) == keys))
    end
  end

  defp first_batch(ctx, slot, readers) do
    assert_receive {:batch, coordinator, changes, metadata}, 15_000
    PG16.wait_until(fn -> active_readers(ctx.ctrl, slot) == readers end)
    {{changes, metadata}, coordinator}
  end

  defp linked_readers(slot, coordinator) do
    [{connection, _}] = Registry.lookup(Replicant.Registry, {slot, :connection})
    {:links, links} = Process.info(coordinator, :links)
    readers = links -- [connection]
    assert length(readers) == 3
    {connection, readers}
  end

  defp drain(coordinator, entries) do
    receive do
      {:batch, ^coordinator, changes, metadata} ->
        send(coordinator, :persist_batch)
        drain(coordinator, [{changes, metadata} | entries])

      {:complete, ^coordinator, lsn} ->
        {Enum.reverse(entries), lsn}
    after
      15_000 -> flunk("snapshot did not hand off from the batch coordinator")
    end
  end

  defp hold_export(slot) do
    attach({:exported, slot}, [:replicant, :snapshot, :started], fn _, _, _, owner ->
      send(owner, {:exported, self()})

      receive do
        :import_snapshot -> :ok
      after
        15_000 -> :ok
      end
    end)
  end

  defp attach(id, event, handler) do
    :ok = :telemetry.attach({__MODULE__, id}, event, handler, self())
    on_exit(fn -> :telemetry.detach({__MODULE__, id}) end)
  end

  defp publication_entry(table, table), do: "#{table} (id, visible) WHERE (id > 0)"
  defp publication_entry(table, _filtered), do: table

  defp insert(conn, table, id) do
    Postgrex.query!(conn, "INSERT INTO #{table} VALUES ($1, 'test-only-secret', 'boundary')", [id])
  end

  defp active_readers(ctrl, slot), do: Enum.count(source_backends(ctrl, slot), &hd/1)

  defp source_backends(ctrl, slot) do
    Postgrex.query!(
      ctrl,
      """
      SELECT xact_start IS NOT NULL FROM pg_stat_activity
      WHERE application_name = $1 AND backend_type = 'client backend'
      """,
      [slot]
    ).rows
  end

  defp start_pipeline(ctx, slot, readers) do
    assert {:ok, _} =
             Replicant.start_link(
               connection: PG16.pg_opts() ++ [parameters: [application_name: slot]],
               slot_name: slot,
               publication: ctx.pub,
               sink: Ledger,
               snapshot: [readers: readers]
             )
  end

  defp stop_pipeline(ctrl, slot) do
    Replicant.stop(slot)

    PG16.wait_until(fn ->
      Postgrex.query!(ctrl, "SELECT active FROM pg_replication_slots WHERE slot_name = $1", [
        slot
      ]).rows in [[], [[false]]]
    end)

    Postgrex.query!(
      ctrl,
      "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
      [slot]
    )
  end
end
