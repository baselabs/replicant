# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.ReceiveWatchdogTest do
  use ExUnit.Case, async: false

  alias Replicant.Test.{LedgerSink, PG16, SilentProxy, SlowSnapshotSink}

  @moduletag :integration
  @connection_events [:health, :receive_timeout, :slot_release_wait, :command_error_halt]

  defmodule AppendSink do
    @behaviour Replicant.Sink

    @moduledoc false

    @impl true
    defdelegate checkpoint(), to: LedgerSink

    @impl true
    defdelegate handle_transaction(txn), to: LedgerSink

    @impl true
    def sink_kind, do: :append_log
  end

  setup context do
    ctrl = start_supervised!({Postgrex, PG16.pg_opts()})
    proxy = start_supervised!({SilentProxy, PG16.pg_opts()})
    slot = "rep_health_#{System.unique_integer([:positive])}"
    register_cleanup(slot)
    provision(ctrl, slot)

    start_supervised!(
      {Postgrex,
       PG16.pg_opts() ++
         [name: Replicant.Test.LedgerConn, parameters: [search_path: slot]]},
      id: :watchdog_ledger
    )

    attach_events(slot)

    snapshot? = Map.get(context, :snapshot, false)
    if snapshot?, do: insert(ctrl, slot, 1)

    {:ok, _} =
      Replicant.start_link(
        connection: replication_opts(proxy, context),
        slot_name: slot,
        publication: slot,
        sink: if(snapshot?, do: SlowSnapshotSink, else: AppendSink),
        go_forward_only: not snapshot?,
        snapshot: snapshot?,
        max_command_retries: 0,
        receive_timeout: Map.get(context, :receive_timeout, 800)
      )

    unless snapshot? do
      PG16.wait_until(fn -> match?({pid, _} when is_integer(pid), slot_status(ctrl, slot)) end)
      insert(ctrl, slot, 1)
      assert_delivered(ctrl, slot, [1])
    end

    %{ctrl: ctrl, proxy: proxy, slot: slot}
  end

  test "idle probes keep a healthy walsender alive with server timeouts disabled",
       %{ctrl: ctrl, slot: slot} do
    before = slot_status(ctrl, slot)
    assert_receive {:health, %{duration: age}, %{slot_name: ^slot}}, 4_000
    assert age >= 400
    assert_receive {:health, _, %{slot_name: ^slot}}, 4_000
    refute_received {:receive_timeout, _, _}
    assert slot_status(ctrl, slot) == before
    assert_delivered(ctrl, slot, [1])
  end

  test "a timed-out socket waits past the command budget and replays after slot release",
       %{ctrl: ctrl, proxy: proxy, slot: slot} do
    {old_backend, checkpoint} = slot_status(ctrl, slot)
    old_epoch = state(slot).flow.epoch
    {_, old_timer_token} = state(slot).flow.health_timer
    assert :ok = SilentProxy.blackhole(proxy)
    insert(ctrl, slot, 2)

    assert_receive {:receive_timeout, %{duration: age}, %{slot_name: ^slot}}, 4_000
    assert age >= 800
    assert_receive {:slot_release_wait, %{duration: 0}, %{slot_name: ^slot}}, 8_000
    assert_receive {:slot_release_wait, %{duration: elapsed}, %{slot_name: ^slot}}, 4_000
    assert elapsed >= 1_000
    assert state(slot).step == :waiting_for_slot
    assert state(slot).command_error.count == 0
    assert slot_status(ctrl, slot) == {old_backend, checkpoint}
    assert delivered_ids(ctrl, slot) == [1]
    refute_received {:command_error_halt, _, _}

    assert :ok = SilentProxy.release(proxy)
    assert_delivered(ctrl, slot, [1, 2])
    {new_backend, flush} = slot_status(ctrl, slot)
    assert new_backend != old_backend
    assert flush > checkpoint
    assert state(slot).flow.epoch != old_epoch
    {_, new_timer_token} = state(slot).flow.health_timer
    assert new_timer_token != old_timer_token
    send(connection(slot), {:receive_watchdog, old_timer_token})

    refute_receive {:receive_timeout, _, _}, 1_000
    assert slot_status(ctrl, slot) == {new_backend, flush}
    assert calls(ctrl, slot) == [["applied"], ["applied"]]
  end

  @tag :pg17
  @tag wal_sender_timeout: "2000", receive_timeout: 20
  test "a healthy walsender can decode a large filtered transaction without a false timeout",
       %{ctrl: ctrl, slot: slot} do
    {backend, checkpoint} = slot_status(ctrl, slot)
    assert state(slot).flow.effective_receive_timeout == 1_500

    Postgrex.query!(
      ctrl,
      """
      INSERT INTO #{slot}.filtered_rows
      SELECT n, repeat(md5(n::text), 4) FROM generate_series(1, 150000) AS n
      """,
      [],
      timeout: 30_000
    )

    insert(ctrl, slot, 2)
    assert_delivered(ctrl, slot, [1, 2])

    PG16.wait_until(fn ->
      %{rows: [[spills]]} =
        Postgrex.query!(
          ctrl,
          "SELECT spill_txns FROM pg_stat_replication_slots WHERE slot_name = $1",
          [slot]
        )

      spills > 0
    end)

    {^backend, flush} = slot_status(ctrl, slot)
    assert flush > checkpoint
    assert calls(ctrl, slot) == [["applied"], ["applied"]]
    refute_received {:receive_timeout, _, _}
  end

  @tag snapshot: true
  test "an exported snapshot can outlast the receive timeout before streaming starts",
       %{ctrl: ctrl, slot: slot} do
    assert_receive :snapshot_entered, 5_000
    assert state(slot).step == :snapshotting
    assert state(slot).flow.health_timer == nil
    refute_receive {:receive_timeout, _, _}, 1_000
    assert state(slot).step == :snapshotting

    PG16.wait_until(fn -> state(slot).step == :streaming end)
    insert(ctrl, slot, 2)
    assert_delivered(ctrl, slot, [1, 2])
    assert calls(ctrl, slot) == [["applied"]]
  end

  @tag receive_timeout: 3_000
  test "a slot lost during a silent outage halts without recreating or skipping data",
       %{ctrl: ctrl, proxy: proxy, slot: slot} do
    assert :ok = SilentProxy.blackhole(proxy)
    release_and_drop_slot(ctrl, proxy, slot)
    insert(ctrl, slot, 2)

    assert_receive {:receive_timeout, _, %{slot_name: ^slot}}, 6_000
    assert_receive {:slot_invalidated, %{reason: :data_gap}}, 8_000
    PG16.wait_until(fn -> connection(slot) == nil end)
    assert slot_status(ctrl, slot) == nil
    assert delivered_ids(ctrl, slot) == [1]
  end

  @tag receive_timeout: 3_000
  test "a real START_REPLICATION command fault still exhausts the configured budget",
       %{ctrl: ctrl, proxy: proxy, slot: slot} do
    assert :ok = SilentProxy.blackhole(proxy)
    release_and_drop_slot(ctrl, proxy, slot)
    Postgrex.query!(ctrl, "SELECT pg_create_physical_replication_slot($1, true)", [slot])

    assert_receive {:receive_timeout, _, %{slot_name: ^slot}}, 6_000

    assert_receive {:command_error_halt, _, %{slot_name: ^slot, attempt: 1, max_retries: 0}},
                   8_000

    PG16.wait_until(fn -> connection(slot) == nil end)
    assert delivered_ids(ctrl, slot) == [1]
  end

  defp replication_opts(proxy, context) do
    Keyword.merge(PG16.pg_opts(),
      hostname: "127.0.0.1",
      port: SilentProxy.port(proxy),
      parameters: [
        wal_sender_timeout: Map.get(context, :wal_sender_timeout, "0"),
        logical_decoding_work_mem: "64kB"
      ]
    )
  end

  defp provision(ctrl, slot) do
    Postgrex.query!(ctrl, "CREATE SCHEMA #{slot}", [])
    Postgrex.query!(ctrl, "CREATE TABLE #{slot}.source_rows (id int PRIMARY KEY, note text)", [])

    Postgrex.query!(
      ctrl,
      "CREATE TABLE #{slot}.filtered_rows (id int PRIMARY KEY, note text)",
      []
    )

    Postgrex.query!(ctrl, "CREATE TABLE #{slot}.sink_orders (id int PRIMARY KEY, note text)", [])

    Postgrex.query!(
      ctrl,
      "CREATE TABLE #{slot}._replicant_checkpoint (id int PRIMARY KEY, lsn bigint)",
      []
    )

    Postgrex.query!(
      ctrl,
      """
      CREATE TABLE #{slot}._replicant_calls (seq bigserial PRIMARY KEY, lsn bigint, outcome text)
      """,
      []
    )

    Postgrex.query!(ctrl, "CREATE PUBLICATION #{slot} FOR TABLE #{slot}.source_rows", [])
  end

  defp register_cleanup(slot) do
    on_exit(fn ->
      Replicant.stop(slot)
      {:ok, cleanup} = Postgrex.start_link(PG16.pg_opts())

      try do
        drop_slot(cleanup, slot)
        Postgrex.query!(cleanup, "DROP PUBLICATION IF EXISTS #{slot}", [])
        Postgrex.query!(cleanup, "DROP SCHEMA IF EXISTS #{slot} CASCADE", [])
      after
        PG16.stop_conn(cleanup)
      end
    end)
  end

  defp attach_events(slot) do
    id = {__MODULE__, make_ref()}
    paths = Enum.map(@connection_events, &[:replicant, :connection, &1])

    :ok =
      :telemetry.attach_many(
        id,
        paths,
        fn [_, _, event], measurements, metadata, {owner, pipeline_slot} ->
          if metadata.slot_name == pipeline_slot, do: send(owner, {event, measurements, metadata})
        end,
        {self(), slot}
      )

    attach_snapshot_and_invalidation()
    on_exit(fn -> :telemetry.detach(id) end)
  end

  defp attach_snapshot_and_invalidation do
    id = {__MODULE__, make_ref()}

    paths = [
      [:replicant, :test, :slow_snapshot_sleeping],
      [:replicant, :connection, :slot_invalidated]
    ]

    :ok =
      :telemetry.attach_many(
        id,
        paths,
        fn
          [_, _, :slow_snapshot_sleeping], _, _, owner -> send(owner, :snapshot_entered)
          [_, _, :slot_invalidated], _, meta, owner -> send(owner, {:slot_invalidated, meta})
        end,
        self()
      )

    on_exit(fn -> :telemetry.detach(id) end)
  end

  defp release_and_drop_slot(ctrl, proxy, slot) do
    assert :ok = SilentProxy.release(proxy)
    drop_slot(ctrl, slot)
  end

  defp drop_slot(ctrl, slot) do
    PG16.wait_until(fn ->
      case slot_status(ctrl, slot) do
        nil -> true
        {nil, _} -> true
        {_backend, _} -> false
      end
    end)

    Postgrex.query!(
      ctrl,
      "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
      [slot]
    )
  end

  defp insert(ctrl, slot, id) do
    Postgrex.query!(ctrl, "INSERT INTO #{slot}.source_rows VALUES ($1, 'published')", [id])
  end

  defp assert_delivered(ctrl, slot, ids) do
    PG16.wait_until(fn -> delivered_ids(ctrl, slot) == ids end)
    assert {:ok, checkpoint} = LedgerSink.checkpoint()
    assert is_integer(checkpoint)

    PG16.wait_until(fn ->
      case slot_status(ctrl, slot) do
        {backend, flush} when is_integer(backend) and is_integer(flush) -> flush >= checkpoint
        _ -> false
      end
    end)
  end

  defp delivered_ids(ctrl, slot) do
    ctrl
    |> Postgrex.query!("SELECT id FROM #{slot}.sink_orders ORDER BY id", [])
    |> Map.fetch!(:rows)
    |> List.flatten()
  end

  defp calls(ctrl, slot) do
    Postgrex.query!(ctrl, "SELECT outcome FROM #{slot}._replicant_calls ORDER BY seq", []).rows
  end

  defp slot_status(ctrl, slot) do
    result =
      Postgrex.query!(
        ctrl,
        "SELECT active_pid, confirmed_flush_lsn::text FROM pg_replication_slots " <>
          "WHERE slot_name = $1",
        [slot]
      )

    case result.rows do
      [] ->
        nil

      [[backend, nil]] ->
        {backend, nil}

      [[backend, text_lsn]] ->
        {:ok, lsn} = Replicant.lsn_from_string(text_lsn)
        {backend, lsn}
    end
  end

  defp connection(slot), do: GenServer.whereis(Replicant.Connection.via(slot))

  defp state(slot) do
    {:no_state, %{state: {Replicant.Connection, state}}} = :sys.get_state(connection(slot))
    state
  end
end
