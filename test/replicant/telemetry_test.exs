# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.TelemetryTest do
  use ExUnit.Case, async: true

  alias Elixir.Telemetry.Metrics.{ConsoleReporter, Counter, LastValue, Summary}
  alias Replicant.Telemetry

  describe "metrics/0" do
    test "defines a counter for every pipeline event emitted in lib" do
      source_events =
        "../../lib/**/*.ex"
        |> Path.expand(__DIR__)
        |> Path.wildcard()
        |> Enum.flat_map(&emitted_events/1)
        |> MapSet.new()

      metrics = Telemetry.metrics()
      counters = Enum.filter(metrics, &match?(%Counter{}, &1))

      assert MapSet.new(metrics, & &1.event_name) == source_events
      assert MapSet.new(counters, & &1.event_name) == source_events
      assert length(counters) == MapSet.size(source_events)
    end

    test "returns reporter definitions with unique names and bounded tags" do
      metrics = Telemetry.metrics()
      names = Enum.map(metrics, & &1.name)
      assert names == Enum.uniq(names)

      for metric <- metrics do
        assert metric.__struct__ in [Counter, LastValue, Summary]
        assert Enum.drop(metric.name, -1) == metric.event_name
        assert is_list(metric.tags)
        assert metric.tags -- [:kind, :reason, :slot_name, :transactional] == []
      end
    end

    test "counts empty events and extracts numeric observations from both event maps" do
      metrics = Map.new(Telemetry.metrics(), &{&1.name, &1})
      disconnected = Map.fetch!(metrics, [:replicant, :connection, :disconnected, :count])
      assert disconnected.measurement.(%{}) == 1

      health = Map.fetch!(metrics, [:replicant, :connection, :health, :duration])

      assert %LastValue{
               measurement: :duration,
               unit: :millisecond,
               tags: [:slot_name]
             } = health

      message_size = Map.fetch!(metrics, [:replicant, :message, :received, :byte_size])
      assert %Summary{unit: :byte, tags: [:transactional]} = message_size
      assert message_size.measurement.(%{}, %{byte_size: 64, transactional: false}) == 64

      failure = Map.fetch!(metrics, [:replicant, :checkpoint_store, :failed, :sink_duration])
      assert %Summary{measurement: :duration, unit: :millisecond} = failure
    end

    test "starts the console reporter with the default definitions" do
      reporter = {ConsoleReporter, metrics: Telemetry.metrics()}
      assert is_pid(start_supervised!(reporter))
    end
  end

  defp emitted_events(path) do
    ast = path |> File.read!() |> Code.string_to_quoted!(file: path)

    {_, events} =
      Macro.prewalk(ast, [], fn
        {{:., _, [{:__aliases__, _, module}, :event]}, location, [name, _, _]} = node, events
        when module in [[:Telemetry], [:Replicant, :Telemetry]] ->
          assert is_list(name) and Enum.all?(name, &is_atom/1),
                 "expected a literal event name at #{path}:#{location[:line]}"

          {node, [name | events]}

        node, events ->
          {node, events}
      end)

    events
  end

  test "allowed_meta_keys/0 returns the CDC structure-only set (incl. :kind)" do
    keys = Telemetry.allowed_meta_keys() |> MapSet.new()

    assert MapSet.subset?(
             MapSet.new([
               :commit_lsn,
               :change_count,
               :byte_size,
               :lag_ms,
               :duration,
               :table,
               :reason,
               :error_class,
               :kind
             ]),
             keys
           )
  end

  test "event/3 accepts the :kind meta key (used by schema_change events)" do
    # Does not raise — :kind is allowlisted (Task 13 emits %{kind: :additive|:destructive}).
    assert :ok =
             Telemetry.event([:replicant, :schema_change, :additive], %{}, %{
               kind: :additive,
               table: "orders"
             })
  end

  test "event/3 accepts allowlisted metadata" do
    :telemetry.attach_many(
      to_string(__MODULE__) <> "-ok",
      [[:replicant, :transaction, :assembled]],
      fn _event, _meas, meta, _cfg -> send(self(), {:emitted, meta}) end,
      nil
    )

    Telemetry.event([:replicant, :transaction, :assembled], %{change_count: 2, byte_size: 64}, %{
      commit_lsn: 0x10
    })

    assert_received {:emitted, %{commit_lsn: 0x10}}
  after
    :telemetry.detach(to_string(__MODULE__) <> "-ok")
  end

  test "event/3 RAISES on a value-bearing metadata key (Critical Rule 1)" do
    assert_raise ArgumentError, fn ->
      Telemetry.event([:replicant, :sink, :committed], %{duration: 1}, %{row_value: "secret"})
    end
  end

  test "slot_name is a permitted (value-free) metadata key" do
    assert %{slot_name: "rep_x", commit_lsn: 5} =
             Telemetry.validate!(%{slot_name: "rep_x", commit_lsn: 5})
  end

  test "TRIPWIRE: a non-allowlisted (row-value-shaped) key still raises" do
    assert_raise ArgumentError, ~r/value-free allowlist/, fn ->
      Telemetry.validate!(%{customer_email: "a@b.c"})
    end
  end

  test "attempt and max_retries are permitted (value-free) metadata keys" do
    assert %{slot_name: "s", attempt: 2, max_retries: 5} =
             Telemetry.validate!(%{slot_name: "s", attempt: 2, max_retries: 5})
  end

  test "TRIPWIRE: a row-value-shaped key alongside the retry keys still raises" do
    assert_raise ArgumentError, ~r/value-free allowlist/, fn ->
      Telemetry.validate!(%{attempt: 1, max_retries: 5, customer_email: "a@b.c"})
    end
  end

  test "transactional is an allowlisted meta key (A2 messages)" do
    assert :transactional in Replicant.Telemetry.allowed_meta_keys()
  end

  describe "span/3" do
    test "a stop-side off-allowlist metadata key raises (Critical Rule 1 on the merged meta)" do
      # span/3 merges start + stop meta and re-validates before the stop event —
      # a value-bearing key on the STOP side must raise, not ship.
      assert_raise ArgumentError, fn ->
        Telemetry.span(:transaction, %{commit_lsn: 0x10}, fn ->
          {:the_result, %{leaked_value: "secret"}}
        end)
      end
    end

    test "returns the function result when both start and stop metadata are allowlisted" do
      assert :the_result =
               Telemetry.span(:transaction, %{commit_lsn: 0x10}, fn ->
                 {:the_result, %{change_count: 3}}
               end)
    end
  end

  describe "value-shape contract" do
    # Each allowlisted key now carries a type/shape contract, not just key-closure.
    # A row/column value smuggled into an allowlisted key as the WRONG shape (a string
    # where an LSN/count/duration/boolean belongs) must raise, not ship downstream.

    test "TRIPWIRE: a string in the LSN field (commit_lsn) raises" do
      assert_raise ArgumentError, fn -> Telemetry.validate!(%{commit_lsn: "0/16B3748"}) end
    end

    test "commit_lsn admits nil (checkpoint-store :read on a fresh slot = no checkpoint)" do
      assert %{commit_lsn: nil} = Telemetry.validate!(%{commit_lsn: nil})
    end

    test "TRIPWIRE: a NON-nil atom in the LSN field still raises (nil-admission is nil-specific)" do
      assert_raise ArgumentError, fn -> Telemetry.validate!(%{commit_lsn: :absent}) end
    end

    test "TRIPWIRE: a string in a count field (change_count) raises" do
      assert_raise ArgumentError, fn -> Telemetry.validate!(%{change_count: "5"}) end
    end

    test "TRIPWIRE: a string in the boolean field (transactional) raises" do
      assert_raise ArgumentError, fn -> Telemetry.validate!(%{transactional: "true"}) end
    end

    test "TRIPWIRE: a string in a duration field (lag_ms) raises" do
      assert_raise ArgumentError, fn -> Telemetry.validate!(%{lag_ms: "12"}) end
    end

    test "TRIPWIRE: a negative value in a non-negative count field (byte_size) raises" do
      assert_raise ArgumentError, fn -> Telemetry.validate!(%{byte_size: -1}) end
    end

    test "TRIPWIRE: a non-atom in the reason field raises" do
      assert_raise ArgumentError, fn -> Telemetry.validate!(%{reason: "sink_failed"}) end
    end

    test "TRIPWIRE: a string measurement value (duration) raises" do
      assert_raise ArgumentError, fn ->
        Telemetry.event([:replicant, :sink, :committed], %{duration: "1"}, %{commit_lsn: 0})
      end
    end

    test "TRIPWIRE: an off-allowlist MEASUREMENT key raises" do
      assert_raise ArgumentError, ~r/value-free allowlist/, fn ->
        Telemetry.event([:replicant, :sink, :committed], %{customer_balance: 1}, %{commit_lsn: 0})
      end
    end

    test "VALUE-FREE: a shape-violation error never renders the offending value (Rule 1)" do
      # The secret byte-string smuggled into an LSN field must NOT appear in the raised
      # message — only the key and the TYPE. inspect(value) here would be the exact leak.
      secret = "S3CR3T-row-bytes-do-not-leak"

      err =
        assert_raise ArgumentError, fn -> Telemetry.validate!(%{commit_lsn: secret}) end

      refute err.message =~ secret
      assert err.message =~ "commit_lsn"
    end

    test "VALUE-FREE: an off-allowlist metadata error never renders the value" do
      err =
        assert_raise ArgumentError, fn ->
          Telemetry.validate!(%{customer_email: "a@b.c"})
        end

      refute err.message =~ "a@b.c"
    end

    test "all current metadata shapes pass" do
      assert %{} =
               Telemetry.validate!(%{
                 commit_lsn: 0x10,
                 change_count: 0,
                 byte_size: 64,
                 lag_ms: 0,
                 duration: 5,
                 attempt: 2,
                 max_retries: 5,
                 transactional: false,
                 table: "public.orders",
                 slot_name: "rep_x",
                 reason: :sink_failed,
                 kind: :additive
               })
    end

    test "table admits nil (schema-change sites carry String.t() | nil, value-free)" do
      assert %{table: nil} = Telemetry.validate!(%{table: nil})
    end

    test "slot_name admits nil when library mode has no replication slot" do
      assert %{slot_name: nil} = Telemetry.validate!(%{slot_name: nil})
    end

    test "VALUE-FREE: off-list metadata and measurement errors elide arbitrary keys" do
      secret_key = "S3CR3T-attacker-controlled-key-bytes"
      secret_value = "S3CR3T-attacker-controlled-value-bytes"

      errors = [
        assert_raise(ArgumentError, fn ->
          Telemetry.validate!(%{secret_key => secret_value})
        end),
        assert_raise(ArgumentError, fn ->
          Telemetry.event(
            [:replicant, :sink, :committed],
            %{secret_key => secret_value},
            %{}
          )
        end)
      ]

      Enum.each(errors, fn error ->
        refute error.message =~ secret_key
        refute error.message =~ secret_value
      end)
    end

    test "current measurement shapes (duration, byte_size, change_count) pass" do
      assert :ok =
               Telemetry.event(
                 [:replicant, :transaction, :assembled],
                 %{
                   duration: 7,
                   byte_size: 64,
                   change_count: 2
                 },
                 %{commit_lsn: 0x10}
               )
    end
  end
end
