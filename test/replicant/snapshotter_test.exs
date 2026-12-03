# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.SnapshotterTest do
  use ExUnit.Case, async: true

  alias Replicant.Snapshotter

  defmodule BatchSink do
    @moduledoc false

    def handle_snapshot(changes, context) do
      ids = Enum.map(changes, & &1.record["id"])
      send(Process.get(:snapshot_test), {:batch, ids, context})
      :ok
    end
  end

  test "orders tables by descending size and breaks ties by qualified name" do
    first = ["public", "large", "public.large"]
    second = ["a", "tie", "a.tie"]
    third = ["b", "tie", "b.tie"]
    last = ["public", "empty", "public.empty"]
    sizes = %{"public.large" => 32_768, "a.tie" => 8192, "b.tie" => 8192, "public.empty" => 0}

    assert Snapshotter.order_tables([last, third, second, first], sizes) ==
             [first, second, third, last]
  end

  test "preserves cursor order and first markers, then waits for reader exit" do
    parent = self()
    attempt = make_ref()

    coordinator =
      Task.async(fn ->
        Process.put(:snapshot_test, parent)
        coordinator = self()

        produce = fn -> deliver_fixture(coordinator, parent, attempt) end
        {reader, monitor} = :erlang.spawn_opt(produce, [:link, :monitor])

        Snapshotter.collect_batches([], %{reader => monitor}, attempt, {BatchSink, 42}, 0)
      end)

    assert_receive {:batch, [9, 3], %{table: "public.rows", first_for_table?: true} = context}
    assert context.snapshot_lsn == 42
    assert_receive {:batch, [5], %{table: "public.rows", first_for_table?: false}}
    assert_receive {:batch, [], %{table: "public.empty", first_for_table?: true}}
    assert_receive {:reader_drained, reader}
    refute_received {:batch, _, _}
    assert Task.yield(coordinator, 0) == nil

    send(reader, :close)
    assert Task.await(coordinator) == {:ok, 3}
  end

  defp deliver_fixture(coordinator, parent, attempt) do
    stale = {[], "public.stale", true}
    send(coordinator, {:snapshot_reader, make_ref(), self(), stale})
    send(coordinator, {:snapshot_reader, attempt, parent, stale})

    deliver = fn changes, table, first? ->
      send(coordinator, {:snapshot_reader, attempt, self(), {changes, table, first?}})

      receive do
        {:snapshot_ack, ^attempt} -> :ok
      end
    end

    table = %{
      schema: "public",
      table: "rows",
      qualified_display: "public.rows",
      col_raw: ["id"],
      type_names: ["int4"]
    }

    pages = [%Postgrex.Result{rows: [["9"], ["3"]]}, %Postgrex.Result{rows: [["5"]]}]
    Snapshotter.deliver_rows(pages, table, deliver)
    empty = %{table | table: "empty", qualified_display: "public.empty"}
    Snapshotter.deliver_rows([%Postgrex.Result{rows: []}], empty, deliver)
    send(parent, {:reader_drained, self()})

    receive do
      :close -> :ok
    end
  end

  describe "build_change/5 (spec §6.2, §2 convergence)" do
    test "casts ::text values through the stream's path to a string-keyed %Change{op: :snapshot}" do
      # Values arrive as TEXT (the ::text projection); build_change casts them.
      change =
        Snapshotter.build_change("public", "orders", ["id", "note"], ["int4", "text"], ["1", "hi"])

      assert change.op == :snapshot
      assert change.schema == "public"
      assert change.table == "orders"
      assert change.record == %{"id" => 1, "note" => "hi"}
      assert change.commit_lsn == nil
      assert change.columns == []
      assert Enum.all?(Map.keys(change.record), &is_binary/1)
    end

    test "carries a nil column value through as a real NULL (not dropped)" do
      change =
        Snapshotter.build_change("public", "orders", ["id", "note"], ["int4", "text"], ["1", nil])

      assert change.record == %{"id" => 1, "note" => nil}
    end
  end

  describe "snapshot_error/1 (Critical Rule 1, spec §9)" do
    test "scrubs a Postgrex-style error to a value-free :snapshot_failed, no row value leaks" do
      err = Snapshotter.snapshot_error(%Postgrex.Error{message: "syntax for numeric: SECRET"})
      assert err.reason == :snapshot_failed
      assert err.shape == "Postgrex.Error"
      refute Exception.message(err) =~ "SECRET"
    end

    test "scrubs a non-struct fault to a bare value-free :snapshot_failed" do
      err = Snapshotter.snapshot_error(:some_atom_reason)
      assert %Replicant.Error{reason: :snapshot_failed, shape: nil} = err
    end
  end
end
