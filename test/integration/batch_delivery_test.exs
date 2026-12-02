# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.BatchDeliveryTest do
  use ExUnit.Case, async: false
  @moduletag :integration

  alias Replicant.Test.{LedgerBatchSink, PG16}

  defmodule AppendBatchSink do
    @moduledoc false
    @behaviour Replicant.Sink

    @impl true
    defdelegate checkpoint(), to: LedgerBatchSink

    @impl true
    defdelegate handle_batch(transactions), to: LedgerBatchSink

    @impl true
    def sink_kind, do: :append_log

    @impl true
    def handle_message(_message, %{lsn: lsn}) do
      send(:persistent_term.get(__MODULE__), {:message_waiting, self(), lsn})

      receive do
        {:persist_message, ^lsn} ->
          Postgrex.query!(
            Replicant.Test.BatchDeliveryConn,
            "UPDATE bd_sink_cp SET lsn = $1 WHERE id = 1",
            [lsn]
          )

          :ok
      after
        15_000 -> {:error, :message_barrier_timeout}
      end
    end
  end

  setup do
    {:ok, ctrl} =
      PG16.named_conn(Replicant.Test.BDCtrlConn, pool_size: 3)

    {:ok, _} = PG16.named_conn(Replicant.Test.BatchDeliveryConn, pool_size: 2)

    slot = "rep_bd_#{System.unique_integer([:positive])}"
    reset_schema(ctrl)
    drop_slot(ctrl, slot)

    on_exit(fn ->
      Replicant.stop(slot)
      PG16.wait_until(fn -> Registry.lookup(Replicant.Registry, {slot, :pipeline}) == [] end, 400)
      {:ok, c} = Postgrex.start_link(PG16.pg_opts())
      drop_slot(c, slot)
    end)

    %{ctrl: ctrl, slot: slot}
  end

  test "MARQUEE: a mid-batch delivery fault rolls the whole batch back; resume re-delivers EFFECT-ONCE (dup=0), never loss",
       %{ctrl: ctrl, slot: slot} do
    if PG16.enabled?() do
      # max_transactions: 3 → batch 1 = {1,2,3}, batch 2 = {4,5,6}. Large delay so COUNT is the trigger.
      start_pipeline(slot, max_transactions: 3, max_delay_ms: 60_000)

      Enum.each([1, 2, 3], &insert(ctrl, &1))
      PG16.wait_until(fn -> cp_lsn(ctrl) not in [nil, 0] end)
      cp_after_batch1 = cp_lsn(ctrl)
      PG16.wait_until(fn -> MapSet.subset?(MapSet.new([1, 2, 3]), order_ids(ctrl)) end)

      # Fail the NEXT batch's atomic checkpoint write → the whole handle_batch transaction rolls back.
      Postgrex.query!(
        ctrl,
        "ALTER TABLE bd_sink_cp ADD CONSTRAINT tmp_block CHECK (lsn < 0) NOT VALID",
        []
      )

      Enum.each([4, 5, 6], &insert(ctrl, &1))
      # Batch 2 {4,5,6} delivery FAILS atomically → NONE of 4,5,6 land; pipeline halts.
      PG16.wait_until(fn -> Registry.lookup(Replicant.Registry, {slot, :pipeline}) == [] end, 800)
      assert cp_lsn(ctrl) == cp_after_batch1
      # Atomic rollback: 4,5,6 are ABSENT (unlike lib-batch where per-txn data was durable).
      refute MapSet.member?(order_ids(ctrl), 4)

      # Clear the fault, restart: resume from batch 1's checkpoint → re-deliver ONLY {4,5,6}
      # (1,2,3 <= checkpoint pre-skipped). The transactional idempotent sink applies each ONCE.
      Postgrex.query!(ctrl, "ALTER TABLE bd_sink_cp DROP CONSTRAINT tmp_block", [])
      start_pipeline(slot, max_transactions: 3, max_delay_ms: 60_000)
      PG16.wait_until(fn -> MapSet.subset?(MapSet.new([1, 2, 3, 4, 5, 6]), order_ids(ctrl)) end)

      # NEVER LOSS: all six present.
      assert MapSet.subset?(MapSet.new([1, 2, 3, 4, 5, 6]), order_ids(ctrl))
      # WELL-FORMED MIRROR: every id appears exactly once in bd_sink_orders. This proves no LOSS
      # and a well-formed state mirror, but is NOT the dup=0 signal — bd_sink_orders.id is a PK and
      # apply_change UPSERTs, so this count is invariant at 1 under a re-delivery (cannot go red).
      assert Enum.all?(1..6, fn id -> order_count(ctrl, id) == 1 end)

      # EFFECT-ONCE, load-bearing (not masked by the PK+UPSERT on bd_sink_orders): bd_sink_calls has
      # NO PK and records one row per COMMITTED delivery, INSIDE the atomic handle_batch transaction.
      # Trace: batch1 {1,2,3} commits → 3 calls; batch2 {4,5,6} first attempt INSERTs 3 calls then the
      # CHECK on bd_sink_cp raises → the whole txn (incl. those 3 calls) rolls back → net 0; halt.
      # Resume re-delivers ONLY {4,5,6} ({1,2,3} pre-skipped by commit_lsn ≤ checkpoint) → 3 calls.
      # Total = 6. A duplicated/re-committed batch would push this > 6, so the assertion CAN go red.
      assert calls_count(ctrl) == 6
      # The checkpoint advanced exactly once for the re-delivered batch.
      assert cp_lsn(ctrl) > cp_after_batch1
    end
  end

  test "a partial batch flushes on the max_delay_ms timer (low-traffic stream advances the checkpoint)",
       %{ctrl: ctrl, slot: slot} do
    if PG16.enabled?() do
      start_pipeline(slot, max_transactions: 1000, max_delay_ms: 400)
      insert(ctrl, 1)
      PG16.wait_until(fn -> MapSet.member?(order_ids(ctrl), 1) end)
      PG16.wait_until(fn -> cp_lsn(ctrl) not in [nil, 0] end)
      assert cp_lsn(ctrl) > 0
    end
  end

  test "sustained batched delivery flushes multiple batches and keeps streaming (no self-trip)",
       %{ctrl: ctrl, slot: slot} do
    if PG16.enabled?() do
      start_pipeline(slot, max_transactions: 3, max_delay_ms: 60_000)
      Enum.each(1..9, &insert(ctrl, &1))
      PG16.wait_until(fn -> MapSet.subset?(MapSet.new(1..9), order_ids(ctrl)) end)
      assert Registry.lookup(Replicant.Registry, {slot, :pipeline}) != []
      assert Enum.all?(1..9, fn id -> order_count(ctrl, id) == 1 end)

      # EFFECT-ONCE, load-bearing: three clean batches {1,2,3},{4,5,6},{7,8,9} commit once each with
      # no fault and no re-delivery → 9 committed deliveries in bd_sink_calls. Any self-trip re-flush
      # would push this > 9.
      assert calls_count(ctrl) == 9
    end
  end

  test "a filtered streamed commit does not advance an append slot past its delivered batch",
       %{ctrl: ctrl, slot: slot} do
    if PG16.enabled?() do
      :persistent_term.put(AppendBatchSink, self())

      on_exit(fn ->
        Replicant.stop(slot)
        :persistent_term.erase(AppendBatchSink)
        {:ok, cleanup} = Postgrex.start_link(PG16.pg_opts())
        Postgrex.query!(cleanup, "ALTER ROLE CURRENT_USER RESET logical_decoding_work_mem", [])
        Postgrex.query!(cleanup, "DROP TABLE IF EXISTS bd_noise", [])
        GenServer.stop(cleanup)
      end)

      Postgrex.query!(ctrl, "CREATE TABLE bd_noise (id int PRIMARY KEY)", [])
      Postgrex.query!(ctrl, "ALTER ROLE CURRENT_USER SET logical_decoding_work_mem = '64kB'", [])

      start_pipeline(slot, [max_transactions: 100, max_delay_ms: 60_000],
        sink: AppendBatchSink,
        streaming: [max_concurrent_txns: 64],
        messages: true
      )

      insert(ctrl, 1)
      Postgrex.query!(ctrl, "INSERT INTO bd_noise SELECT generate_series(1, 20000)", [])
      Postgrex.query!(ctrl, "SELECT pg_logical_emit_message(false, 'boundary', 'flush')", [])

      assert_receive {:message_waiting, assembler, message_lsn}, 15_000

      try do
        assert order_ids(ctrl) == MapSet.new([1])
        assert calls_count(ctrl) == 1
        durable_lsn = cp_lsn(ctrl)
        assert durable_lsn < message_lsn
        PG16.wait_until(fn -> confirmed_flush(ctrl, slot) >= durable_lsn end)
        assert confirmed_flush(ctrl, slot) == durable_lsn
      after
        send(assembler, {:persist_message, message_lsn})
      end

      PG16.wait_until(fn -> confirmed_flush(ctrl, slot) == message_lsn end)
      assert cp_lsn(ctrl) == message_lsn
    end
  end

  test "repeated backend losses retire an unflushed spill-backed batch before replay",
       %{ctrl: ctrl, slot: slot} do
    spill_dir = Path.join(System.tmp_dir!(), slot)

    on_exit(fn ->
      Replicant.stop(slot)
      File.rm_rf!(spill_dir)
    end)

    start_pipeline(slot, [max_transactions: 2, max_delay_ms: 60_000],
      connection: PG16.pg_opts() ++ [parameters: [logical_decoding_work_mem: "64kB"]],
      streaming: [spill: [dir: spill_dir, max_spill_bytes: 8_000_000]],
      max_inflight_lag: 64 * 1024
    )

    assembler = GenServer.whereis(Replicant.AssemblerServer.via(slot))

    # Isolate reconnect retirement from the derived span trigger: the real
    # spilled transaction must stay pending until the second commit.
    :sys.replace_state(assembler, fn %{asm: asm} = state ->
      %{state | asm: %{asm | batch: Keyword.put(asm.batch, :max_span, 1_000_000_000)}}
    end)

    PG16.wait_until(fn -> is_integer(backend_pid(ctrl, slot)) end)

    Postgrex.query!(
      ctrl,
      """
      INSERT INTO bd_orders
      SELECT id, repeat(md5(id::text), 64) FROM generate_series(1, 400) id
      """,
      []
    )

    PG16.wait_until(fn -> pending_spill?(assembler) end)
    %{asm: %{pending_lsn: pending}} = :sys.get_state(assembler)

    for _ <- 1..3 do
      backend = backend_pid(ctrl, slot)
      assert is_integer(backend)
      assert Postgrex.query!(ctrl, "SELECT pg_terminate_backend($1)", [backend]).rows == [[true]]

      PG16.wait_until(fn ->
        replacement = backend_pid(ctrl, slot)
        is_integer(replacement) and replacement != backend and pending_spill?(assembler)
      end)

      assert cp_lsn(ctrl) == nil
      assert order_ids(ctrl) == MapSet.new()
      assert confirmed_flush(ctrl, slot) < pending
      assert [_file] = File.ls!(Path.join(spill_dir, slot))
    end

    insert(ctrl, 401)
    PG16.wait_until(fn -> order_count(ctrl, 401) == 1 end)
    assert order_ids(ctrl) == MapSet.new(1..401)
    assert calls_count(ctrl) == 2
    PG16.wait_until(fn -> confirmed_flush(ctrl, slot) >= cp_lsn(ctrl) end)
    assert File.ls!(Path.join(spill_dir, slot)) == []
  end

  @tag :pglogical
  test "the pglogical startup frame does not eagerly flush the first batch",
       %{ctrl: ctrl, slot: slot} do
    Postgrex.query!(
      ctrl,
      "SELECT pglogical.replication_set_add_table('default', 'public.bd_orders', false)",
      []
    )

    start_pipeline(slot, [max_transactions: 2, max_delay_ms: 60_000],
      decoder: :pglogical,
      replication_sets: ["default"],
      max_inflight_lag: 1_048_576
    )

    PG16.wait_until(fn -> is_integer(backend_pid(ctrl, slot)) end)
    insert(ctrl, 1)

    assembler = GenServer.whereis(Replicant.AssemblerServer.via(slot))
    PG16.wait_until(fn -> :sys.get_state(assembler).asm.batch_count == 1 end)
    %{asm: asm} = :sys.get_state(assembler)
    assert asm.stream_floor > 0
    assert asm.pending_lsn > Keyword.fetch!(asm.batch, :max_span)
    assert cp_lsn(ctrl) == nil
    assert confirmed_flush(ctrl, slot) < asm.pending_lsn

    insert(ctrl, 2)
    PG16.wait_until(fn -> order_count(ctrl, 2) == 1 end)
    assert order_ids(ctrl) == MapSet.new([1, 2])
    assert calls_count(ctrl) == 2
    PG16.wait_until(fn -> confirmed_flush(ctrl, slot) >= cp_lsn(ctrl) end)
  end

  defp pending_spill?(assembler) do
    case :sys.get_state(assembler) do
      %{asm: %{batch_spill_paths: [path]}, batch_timer: timer} when is_reference(timer) ->
        File.regular?(path)

      _ ->
        false
    end
  end

  defp backend_pid(ctrl, slot) do
    case Postgrex.query!(
           ctrl,
           "SELECT active_pid FROM pg_replication_slots WHERE slot_name = $1",
           [slot]
         ).rows do
      [[pid]] -> pid
      [] -> nil
    end
  end

  defp start_pipeline(slot, batch, opts \\ []) do
    ref = make_ref()
    test_pid = self()

    :telemetry.attach(
      {__MODULE__, ref},
      [:replicant, :connection, :slot_active],
      fn _e, _m, _meta, _ -> send(test_pid, {:slot_active, ref}) end,
      nil
    )

    defaults = [
      connection: PG16.pg_opts(),
      slot_name: slot,
      sink: LedgerBatchSink,
      batch_delivery: batch,
      go_forward_only: true
    ]

    defaults =
      if Keyword.get(opts, :decoder) == :pglogical,
        do: defaults,
        else: Keyword.put(defaults, :publication, "bd_pub")

    {:ok, _} = Replicant.start_link(Keyword.merge(defaults, opts))

    receive do
      {:slot_active, ^ref} -> :ok
    after
      15_000 -> ExUnit.Assertions.flunk("pipeline never reached slot_active for #{slot}")
    end

    :telemetry.detach({__MODULE__, ref})
    PG16.wait_until(fn -> connection_pid(slot) != nil end)
  end

  defp reset_schema(c) do
    Postgrex.query!(c, "DROP PUBLICATION IF EXISTS bd_pub", [])
    Postgrex.query!(c, "DROP TABLE IF EXISTS bd_orders CASCADE", [])
    Postgrex.query!(c, "CREATE TABLE bd_orders (id int PRIMARY KEY, note text)", [])
    Postgrex.query!(c, "DROP TABLE IF EXISTS bd_sink_orders", [])
    Postgrex.query!(c, "CREATE TABLE bd_sink_orders (id int PRIMARY KEY, note text)", [])
    Postgrex.query!(c, "DROP TABLE IF EXISTS bd_sink_cp", [])
    Postgrex.query!(c, "CREATE TABLE bd_sink_cp (id int PRIMARY KEY, lsn bigint)", [])
    Postgrex.query!(c, "DROP TABLE IF EXISTS bd_sink_calls", [])
    Postgrex.query!(c, "CREATE TABLE bd_sink_calls (lsn bigint)", [])
    Postgrex.query!(c, "CREATE PUBLICATION bd_pub FOR TABLE bd_orders", [])
  end

  defp insert(c, id),
    do: Postgrex.query!(c, "INSERT INTO bd_orders (id, note) VALUES ($1, $2)", [id, "n#{id}"])

  defp order_ids(c) do
    %Postgrex.Result{rows: rows} = Postgrex.query!(c, "SELECT id FROM bd_sink_orders", [])
    rows |> Enum.map(fn [id] -> id end) |> MapSet.new()
  end

  defp order_count(c, id) do
    %Postgrex.Result{rows: [[n]]} =
      Postgrex.query!(c, "SELECT count(*) FROM bd_sink_orders WHERE id = $1", [id])

    n
  end

  defp calls_count(c) do
    %Postgrex.Result{rows: [[n]]} = Postgrex.query!(c, "SELECT count(*) FROM bd_sink_calls", [])
    n
  end

  defp cp_lsn(c) do
    case Postgrex.query(c, "SELECT lsn FROM bd_sink_cp WHERE id = 1", []) do
      {:ok, %Postgrex.Result{rows: [[lsn]]}} -> lsn
      {:ok, %Postgrex.Result{rows: []}} -> nil
      {:error, %Postgrex.Error{postgres: %{code: :undefined_table}}} -> nil
    end
  end

  defp confirmed_flush(c, slot) do
    %Postgrex.Result{rows: [[position]]} =
      Postgrex.query!(
        c,
        "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
        [slot]
      )

    {:ok, lsn} = Replicant.lsn_from_string(position)
    lsn
  end

  defp connection_pid(slot) do
    case Registry.lookup(Replicant.Registry, {slot, :connection}) do
      [{pid, _}] -> pid
      [] -> nil
    end
  end

  defp drop_slot(c, slot), do: drop_slot(c, slot, 20)

  defp drop_slot(c, slot, 0) do
    Postgrex.query!(
      c,
      "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
      [slot]
    )
  end

  defp drop_slot(c, slot, tries) do
    Postgrex.query!(
      c,
      "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
      [slot]
    )
  rescue
    _ ->
      Process.sleep(50)
      drop_slot(c, slot, tries - 1)
  end
end
