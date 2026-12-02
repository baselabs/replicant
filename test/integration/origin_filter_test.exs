# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.Integration.OriginFilterTest do
  use ExUnit.Case, async: false

  alias Replicant.Decoder.Plugin
  alias Replicant.Test.{ParitySink, PG16}

  @moduletag :integration
  @moduletag timeout: 60_000

  setup do
    {:ok, ctrl} = Postgrex.start_link(PG16.pg_opts())
    start_supervised!(ParitySink)
    %{ctrl: ctrl}
  end

  test "pgoutput with origin omitted delivers origin-tagged and local commits", %{ctrl: ctrl} do
    exercise_filter(ctrl, :pgoutput, [], [1, 2], [3, 4])
  end

  test "pgoutput origin any delivers origin-tagged and local commits", %{ctrl: ctrl} do
    exercise_filter(ctrl, :pgoutput, [origin: :any], [1, 2], [3, 4])
  end

  test "pgoutput origin none delivers only local commits from PG16", %{ctrl: ctrl} do
    [[version]] = Postgrex.query!(ctrl, "SHOW server_version_num", []).rows

    if String.to_integer(version) >= 160_000 do
      exercise_filter(ctrl, :pgoutput, [origin: :none], [2], [4])
    end
  end

  @tag :pglogical
  test "pglogical with origin omitted delivers only local commits", %{ctrl: ctrl} do
    exercise_filter(ctrl, :pglogical, [], [2], [4])
  end

  @tag :pglogical
  test "pglogical origin none delivers only local commits", %{ctrl: ctrl} do
    exercise_filter(ctrl, :pglogical, [origin: :none], [2], [4])
  end

  @tag :pglogical
  test "pglogical origin any delivers origin-tagged and local commits", %{ctrl: ctrl} do
    exercise_filter(ctrl, :pglogical, [origin: :any], [1, 2], [3, 4])
  end

  defp exercise_filter(ctrl, decoder, origin_opts, first_delivery, resumed_delivery) do
    name = "repl_origin_#{System.unique_integer([:positive])}"
    on_exit(fn -> cleanup(decoder, name) end)

    Postgrex.query!(ctrl, "CREATE TABLE public.#{name} (id int PRIMARY KEY)", [])
    table_set = create_table_set(ctrl, decoder, name)
    Postgrex.query!(ctrl, "SELECT pg_replication_origin_create($1)", [name])

    # Create the slot before writing so the fixture is retained and pglogical's
    # connect-time probe runs against the same queued WAL as the stream.
    plugin = Plugin.module_for(decoder)

    Postgrex.query!(
      ctrl,
      "SELECT slot_name FROM pg_create_logical_replication_slot($1, $2)",
      [name, plugin.slot_plugin()]
    )

    opts =
      [
        connection: PG16.pg_opts(),
        slot_name: name,
        sink: ParitySink,
        go_forward_only: true,
        decoder: decoder
      ] ++ table_set ++ origin_opts

    first_mark = ParitySink.mark()
    first_boundary = write_commits(ctrl, name, 1, 2)
    assert {:ok, _pid} = Replicant.start_link(opts)
    assert_delivery(ctrl, name, first_mark, first_boundary, first_delivery)

    assert :ok = Replicant.stop(name)

    PG16.wait_until(fn ->
      Postgrex.query!(ctrl, "SELECT active FROM pg_replication_slots WHERE slot_name = $1", [
        name
      ]).rows == [[false]]
    end)

    # Queue both commits while stopped. Resuming from the current WAL tip would
    # skip the barrier.
    resumed_boundary = write_commits(ctrl, name, 3, 4)
    assert {:ok, _pid} = Replicant.start_link(opts)
    assert_delivery(ctrl, name, first_mark, resumed_boundary, first_delivery ++ resumed_delivery)
  end

  defp create_table_set(ctrl, :pgoutput, name) do
    Postgrex.query!(ctrl, "CREATE PUBLICATION #{name} FOR TABLE public.#{name}", [])
    [publication: name]
  end

  defp create_table_set(ctrl, :pglogical, name) do
    Postgrex.query!(ctrl, "SELECT pglogical.create_replication_set($1)", [name])

    Postgrex.query!(
      ctrl,
      "SELECT pglogical.replication_set_add_table($1, $2::text::regclass, false)",
      [name, "public.#{name}"]
    )

    [replication_sets: [name]]
  end

  defp write_commits(ctrl, name, origin_id, local_id) do
    DBConnection.run(ctrl, fn writer ->
      Postgrex.query!(writer, "SELECT pg_replication_origin_session_setup($1)", [name])

      try do
        assert {:ok, _result} =
                 Postgrex.transaction(writer, fn tx ->
                   Postgrex.query!(
                     tx,
                     "SELECT pg_replication_origin_xact_setup($1::text::pg_lsn, now())",
                     ["0/#{origin_id}"]
                   )

                   Postgrex.query!(tx, "INSERT INTO public.#{name} VALUES ($1)", [origin_id])
                 end)
      after
        Postgrex.query!(writer, "SELECT pg_replication_origin_session_reset()", [])
      end
    end)

    [[boundary]] = Postgrex.query!(ctrl, "SELECT pg_current_wal_insert_lsn()::text", []).rows
    Postgrex.query!(ctrl, "INSERT INTO public.#{name} VALUES ($1)", [local_id])
    boundary
  end

  defp assert_delivery(ctrl, name, mark, boundary, expected) do
    PG16.wait_until(fn -> List.last(expected) in delivered_ids(name, mark) end)

    # A restart can replay a boundary commit. Compare the delivered row IDs in
    # first-seen order to check origin coverage across both sessions.
    assert Enum.uniq(delivered_ids(name, mark)) == expected

    PG16.wait_until(fn ->
      Postgrex.query!(
        ctrl,
        "SELECT confirmed_flush_lsn > $2::text::pg_lsn " <>
          "FROM pg_replication_slots WHERE slot_name = $1",
        [name, boundary]
      ).rows == [[true]]
    end)
  end

  defp delivered_ids(name, mark) do
    for txn <- ParitySink.since(mark), change <- txn.changes, change.table == name do
      change.record["id"]
    end
  end

  defp cleanup(decoder, name) do
    :ok = Replicant.stop(name)
    {:ok, ctrl} = Postgrex.start_link(PG16.pg_opts())

    try do
      PG16.wait_until(fn ->
        Postgrex.query!(
          ctrl,
          "SELECT 1 FROM pg_replication_slots WHERE slot_name = $1 AND active",
          [name]
        ).rows == []
      end)

      Postgrex.query!(
        ctrl,
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = $1",
        [name]
      )

      Postgrex.query!(
        ctrl,
        "SELECT pg_replication_origin_drop(roname) FROM pg_replication_origin WHERE roname = $1",
        [name]
      )

      case decoder do
        :pgoutput ->
          Postgrex.query!(ctrl, "DROP PUBLICATION IF EXISTS #{name}", [])

        :pglogical ->
          Postgrex.query!(ctrl, "SELECT pglogical.drop_replication_set($1, true)", [name])
      end

      Postgrex.query!(ctrl, "DROP TABLE IF EXISTS public.#{name}", [])
    after
      PG16.stop_conn(ctrl)
    end
  end
end
