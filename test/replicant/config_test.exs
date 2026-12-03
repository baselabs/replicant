# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

# A plain module (no @behaviour): checkpoint/0 is still a MANDATORY @callback at this
# task's commit point (Task 10 moves it to @optional_callbacks), so declaring @behaviour
# would fail `mix compile --warnings-as-errors`. Config.fetch_sink checks callbacks at
# RUNTIME via function_exported?/3, so a plain module is a faithful lib-mode-sink fixture.
# Defined at file top-level (NOT nested under Replicant.ConfigTest) so its fully-qualified
# name is exactly Replicant.Test.CpStubSink — a nested defmodule would be renamed
# Replicant.ConfigTest.Replicant.Test.CpStubSink and relativize the %Transaction{} match.
defmodule Replicant.Test.CpStubSink do
  def handle_transaction(%Replicant.Transaction{} = txn), do: {:ok, txn.commit_lsn}
end

# A batch-delivery sink: handle_batch/1 + checkpoint/0, NO handle_transaction/1. Plain module
# (no @behaviour) so it is a faithful fixture regardless of which callbacks the behaviour marks
# optional at this task's commit point (mirrors Replicant.Test.CpStubSink's rationale).
defmodule Replicant.Test.BatchOnlySink do
  def checkpoint, do: {:ok, nil}
  def handle_batch(_transactions), do: {:ok, 0}
end

# handle_batch/1 present but checkpoint/0 absent — the watermark read the go-forward guard and
# resume dedup require. Must be rejected :invalid_sink.
defmodule Replicant.Test.BatchNoCheckpointSink do
  def handle_batch(_transactions), do: {:ok, 0}
end

defmodule Replicant.ConfigTest do
  use ExUnit.Case, async: true

  alias Replicant.{Config, Error}
  alias Replicant.Test.{BatchOnlySink, RecordingSink}

  test "receive silence timeout is opt-in" do
    opts = base_opts()
    assert {:ok, %{receive_timeout: :infinity}} = Config.validate(opts)

    assert {:ok, %{receive_timeout: :infinity}} =
             Config.validate(opts ++ [receive_timeout: :infinity])

    assert {:ok, %{receive_timeout: 800}} = Config.validate(opts ++ [receive_timeout: 800])

    for invalid <- [nil, false, 0, -1, 1, "800", 0.5, 4_294_967_296] do
      assert {:error, :config_invalid} = Config.validate(opts ++ [receive_timeout: invalid])
    end
  end

  # --- stub sinks (each a minimal valid Replicant.Sink) ---

  defmodule StateMirrorEmpty do
    @behaviour Replicant.Sink
    @impl true
    def checkpoint, do: {:ok, nil}
    @impl true
    def handle_transaction(_txn), do: {:ok, 0}
    # no sink_kind/0 → defaults to :state_mirror
  end

  defmodule StateMirrorPersisted do
    @behaviour Replicant.Sink
    @impl true
    def checkpoint, do: {:ok, 0x100}
    @impl true
    def handle_transaction(_txn), do: {:ok, 0x100}
  end

  defmodule AppendLogEmpty do
    @behaviour Replicant.Sink
    @impl true
    def checkpoint, do: {:ok, nil}
    @impl true
    def handle_transaction(_txn), do: {:ok, 0}
    @impl true
    def sink_kind, do: :append_log
  end

  defmodule RaisingCheckpoint do
    @behaviour Replicant.Sink
    @impl true
    def checkpoint, do: raise("checkpoint store unreachable")
    @impl true
    def handle_transaction(_txn), do: {:ok, 0}
  end

  defmodule InvalidKindEmpty do
    @behaviour Replicant.Sink
    @impl true
    def checkpoint, do: {:ok, nil}
    @impl true
    def handle_transaction(_txn), do: {:ok, 0}
    # A typo'd / invalid kind (neither :state_mirror nor :append_log). It must be
    # treated as the strict :state_mirror default so the go-forward guard still fires.
    @impl true
    def sink_kind, do: :stat_mirror
  end

  defmodule SnapshotCapableEmpty do
    @behaviour Replicant.Sink
    @impl true
    def checkpoint, do: {:ok, nil}
    @impl true
    def handle_transaction(_txn), do: {:ok, 0}
    @impl true
    def handle_snapshot(_changes, _ctx), do: :ok
    @impl true
    def handle_snapshot_complete(lsn), do: {:ok, lsn}
  end

  defmodule MessageCapableSink do
    @behaviour Replicant.Sink
    def checkpoint, do: {:ok, nil}
    def handle_transaction(_), do: {:ok, 0}
    def handle_message(_msg, _ctx), do: :ok
  end

  @base [
    connection: [
      hostname: "standby.internal",
      port: 5432,
      username: "u",
      password: "p",
      database: "d"
    ],
    slot_name: "replicant_orders",
    publication: "orders_pub"
  ]

  defp base_opts(sink \\ RecordingSink),
    do: [
      connection: [hostname: "h"],
      slot_name: "s",
      publication: "p",
      sink: sink
    ]

  describe "validate/1" do
    test "refuses unknown and misspelled options without including the key or value" do
      for option <- [extra_setting: "caller input", max_inflight_lags: 1] do
        assert {:error, %Error{reason: :config_invalid, shape: "option=unknown"} = error} =
                 Config.validate([option | base_opts()])

        assert Exception.message(error) ==
                 "replicant error reason=config_invalid shape=option=unknown"
      end
    end

    test "refuses duplicate known keys even when the first value is valid" do
      opts = base_opts() ++ [origin: :none, origin: :any]

      assert {:error, %Error{reason: :config_invalid, shape: "option=duplicate"}} =
               Config.validate(opts)
    end

    test "refuses a list with a non-keyword entry" do
      assert {:error, :config_invalid} = Config.validate(base_opts() ++ [:unexpected])
    end

    test "requires a boolean go_forward_only" do
      for bad <- [nil, "true", 1, :disabled] do
        assert {:error, %Error{reason: :config_invalid, shape: "option=go_forward_only"}} =
                 Config.validate(base_opts() ++ [go_forward_only: bad])
      end
    end

    test "requires keyword lists for source and checkpoint connections" do
      assert {:error, %Error{reason: :config_invalid, shape: "option=connection"}} =
               Config.validate(Keyword.put(base_opts(), :connection, [:unexpected]))

      opts = base_opts() ++ [checkpoint_store: [connection: [:unexpected]]]
      shape = "option=checkpoint_store.connection"

      assert {:error, %Error{reason: :config_invalid, shape: ^shape}} = Config.validate(opts)
    end

    test "accepts a well-formed config and normalises go_forward_only" do
      assert {:ok, cfg} = Config.validate(@base ++ [sink: StateMirrorPersisted])
      assert cfg.slot_name == "replicant_orders"
      assert cfg.publication == ["orders_pub"]
      assert cfg.sink == StateMirrorPersisted
      assert cfg.go_forward_only == false
    end

    test "rejects an invalid slot identifier (no raw name reaches SQL)" do
      opts = Keyword.merge(@base, slot_name: "orders'; DROP", sink: StateMirrorPersisted)
      assert {:error, :invalid_identifier} = Config.validate(opts)
    end

    test "rejects an invalid publication identifier" do
      opts = Keyword.merge(@base, publication: "Orders Pub", sink: StateMirrorPersisted)
      assert {:error, :invalid_identifier} = Config.validate(opts)
    end

    test "rejects a sink missing the mandatory callbacks" do
      assert {:error, :invalid_sink} = Config.validate(@base ++ [sink: Enum])
    end

    test "rejects a missing connection" do
      opts = Keyword.delete(@base ++ [sink: StateMirrorPersisted], :connection)
      assert {:error, :config_invalid} = Config.validate(opts)
    end

    test "defaults max_inflight_lag to the Connection ceiling when omitted" do
      {:ok, cfg} = Config.validate(@base ++ [sink: StateMirrorPersisted])
      assert cfg.max_inflight_lag == Replicant.Connection.default_max_inflight_lag()
    end

    test "accepts an explicit positive-integer max_inflight_lag (§4 bounded window)" do
      {:ok, cfg} =
        Config.validate(@base ++ [sink: StateMirrorPersisted, max_inflight_lag: 4_096])

      assert cfg.max_inflight_lag == 4_096
    end

    test "rejects a non-positive-integer max_inflight_lag" do
      for bad <- [0, -1, "1024", 1.5] do
        opts = @base ++ [sink: StateMirrorPersisted, max_inflight_lag: bad]
        assert {:error, :config_invalid} = Config.validate(opts)
      end
    end

    test "defaults max_command_retries to the CheckpointStore default (5) when omitted (A6)" do
      {:ok, cfg} = Config.validate(@base ++ [sink: StateMirrorPersisted])
      assert cfg.max_command_retries == Replicant.CheckpointStore.default_max_retries()
      assert cfg.max_command_retries == 5
    end

    test "accepts a non-negative-integer max_command_retries (0 = halt-now, parity with the store)" do
      for good <- [0, 5] do
        {:ok, cfg} =
          Config.validate(@base ++ [sink: StateMirrorPersisted, max_command_retries: good])

        assert cfg.max_command_retries == good
      end
    end

    test "rejects a negative or non-integer max_command_retries" do
      for bad <- [-1, "5", 1.5] do
        opts = @base ++ [sink: StateMirrorPersisted, max_command_retries: bad]
        assert {:error, :config_invalid} = Config.validate(opts)
      end
    end

    test "defaults failover to false when omitted" do
      {:ok, cfg} = Config.validate(@base ++ [sink: StateMirrorPersisted])
      assert cfg.failover == false
    end

    test "accepts an explicit boolean failover" do
      {:ok, cfg} = Config.validate(@base ++ [sink: StateMirrorPersisted, failover: true])
      assert cfg.failover == true
    end

    test "rejects a non-boolean failover" do
      for bad <- [1, "true", nil, :yes] do
        opts = @base ++ [sink: StateMirrorPersisted, failover: bad]
        assert {:error, :config_invalid} = Config.validate(opts)
      end
    end

    test "publication accepts a single string and normalizes to a one-element list" do
      assert {:ok, cfg} = Config.validate(@base ++ [sink: StateMirrorPersisted])
      assert cfg.publication == ["orders_pub"]
    end

    test "publication accepts a list of validated names" do
      opts = Keyword.put(@base, :publication, ["p1", "p2"])
      assert {:ok, cfg} = Config.validate(opts ++ [sink: StateMirrorPersisted])
      assert cfg.publication == ["p1", "p2"]
    end

    test "publication rejects a list with an invalid identifier" do
      opts = Keyword.put(@base, :publication, ["ok", "bad'name"])
      assert {:error, :invalid_identifier} = Config.validate(opts ++ [sink: StateMirrorPersisted])
    end

    test "publication rejects an empty list" do
      opts = Keyword.put(@base, :publication, [])
      assert {:error, :invalid_identifier} = Config.validate(opts ++ [sink: StateMirrorPersisted])
    end

    test "publication rejects a non-string non-list value" do
      opts = Keyword.put(@base, :publication, :not_a_pub)
      assert {:error, :config_invalid} = Config.validate(opts ++ [sink: StateMirrorPersisted])
    end

    test "messages defaults to false when omitted (byte-unchanged)" do
      assert {:ok, cfg} = Config.validate(@base ++ [sink: StateMirrorPersisted])
      assert cfg.messages == false
    end

    test "messages: true is accepted for a sink implementing handle_message/2" do
      opts = @base ++ [messages: true, sink: MessageCapableSink]
      assert {:ok, cfg} = Config.validate(opts)
      assert cfg.messages == true
    end

    test "messages: true is rejected when the sink lacks handle_message/2" do
      opts = @base ++ [messages: true, sink: StateMirrorPersisted]
      assert {:error, :messages_unsupported} = Config.validate(opts)
    end

    test "messages rejects a non-boolean value" do
      opts = @base ++ [messages: "yes", sink: MessageCapableSink]
      assert {:error, :config_invalid} = Config.validate(opts)
    end
  end

  describe "guard/1 — go-forward-only start guard (spec §3/§6)" do
    # THE tripwire: a state-mirror sink resuming from an empty checkpoint without an
    # explicit go_forward_only would silently deliver partial data. It must refuse.
    test "REFUSES a :state_mirror sink from an empty checkpoint without go_forward_only" do
      {:ok, cfg} = Config.validate(@base ++ [sink: StateMirrorEmpty])
      assert cfg.go_forward_only == false
      assert {:error, :go_forward_required} = Config.guard(cfg)
    end

    test "allows the same sink when go_forward_only: true" do
      {:ok, cfg} = Config.validate(@base ++ [sink: StateMirrorEmpty, go_forward_only: true])
      assert :ok = Config.guard(cfg)
    end

    test "allows an :append_log sink from an empty checkpoint (guard is state-mirror-only)" do
      {:ok, cfg} = Config.validate(@base ++ [sink: AppendLogEmpty])
      assert :ok = Config.guard(cfg)
    end

    test "allows a :state_mirror sink that already has a checkpoint" do
      {:ok, cfg} = Config.validate(@base ++ [sink: StateMirrorPersisted])
      assert :ok = Config.guard(cfg)
    end

    test "a raising checkpoint/0 does NOT trip the guard (fail-open per spec §14.15)" do
      # A checkpoint READ fault is fail-open (dup-safe by the §6 idempotency contract);
      # the guard refuses ONLY on a definitive {:ok, nil}, never on a fault.
      {:ok, cfg} = Config.validate(@base ++ [sink: RaisingCheckpoint])
      assert :ok = Config.guard(cfg)
    end

    test "REFUSES a sink with an INVALID sink_kind from an empty checkpoint (fail-closed, not fail-open)" do
      # An unrecognized sink_kind must be treated as the strict :state_mirror default,
      # so a typo cannot silently bypass the guard and partial-deliver.
      {:ok, cfg} = Config.validate(@base ++ [sink: InvalidKindEmpty])
      assert {:error, :go_forward_required} = Config.guard(cfg)
    end
  end

  describe "snapshot start mode (spec §7)" do
    test "accepts snapshot: true for a snapshot-capable sink and normalises the flag" do
      {:ok, cfg} = Config.validate(@base ++ [sink: SnapshotCapableEmpty, snapshot: true])
      assert cfg.snapshot == true
    end

    test "normalizes a bounded reader count to point-in-time snapshot intent" do
      for count <- [1, 3, 16] do
        opts = @base ++ [sink: SnapshotCapableEmpty, snapshot: [readers: count]]
        assert {:ok, %{snapshot: [readers: ^count]} = cfg} = Config.validate(opts)
        assert :ok = Config.guard(cfg)
        refute Replicant.Connection.incremental?(cfg)
      end
    end

    test "rejects invalid reader counts and unknown point-in-time settings" do
      for count <- [0, -1, 17, 1.0, "3", nil] do
        opts = @base ++ [sink: SnapshotCapableEmpty, snapshot: [readers: count]]

        assert {:error, %Error{reason: :config_invalid, shape: "option=snapshot.readers"}} =
                 Config.validate(opts)
      end

      opts = @base ++ [sink: SnapshotCapableEmpty, snapshot: [readers: 3, unknown: 1]]

      assert {:error, %Error{reason: :config_invalid, shape: "option=snapshot"}} =
               Config.validate(opts)

      opts = @base ++ [sink: SnapshotCapableEmpty, snapshot: [readers: 3, readers: 4]]

      assert {:error, %Error{reason: :config_invalid, shape: "option=duplicate"}} =
               Config.validate(opts)
    end

    test "rejects readers in incremental mode" do
      opts = @base ++ [sink: SnapshotCapableEmpty, snapshot: [readers: 3, mode: :incremental]]

      assert {:error,
              %Error{
                reason: :config_invalid,
                shape: "option=snapshot.readers requires point-in-time mode"
              }} = Config.validate(opts)
    end

    test "snapshot: true satisfies the go-forward guard for an empty state-mirror sink" do
      {:ok, cfg} = Config.validate(@base ++ [sink: SnapshotCapableEmpty, snapshot: true])
      assert :ok = Config.guard(cfg)
    end

    test "rejects go_forward_only + snapshot both true (conflicting intents)" do
      opts = @base ++ [sink: SnapshotCapableEmpty, snapshot: true, go_forward_only: true]
      assert {:error, :conflicting_start_mode} = Config.validate(opts)
    end

    test "rejects snapshot: true when the sink lacks the snapshot callbacks" do
      opts = @base ++ [sink: StateMirrorEmpty, snapshot: true]
      assert {:error, :snapshot_unsupported} = Config.validate(opts)
    end

    test "snapshot defaults to false and does not affect a normal config" do
      {:ok, cfg} = Config.validate(@base ++ [sink: StateMirrorPersisted])
      assert cfg.snapshot == false
    end
  end

  describe "checkpoint_store (lib mode)" do
    test "a valid :checkpoint_store is normalised onto the config" do
      opts = base_opts() ++ [checkpoint_store: [connection: [hostname: "db"], table: "cp"]]
      assert {:ok, cfg} = Config.validate(opts)

      assert Keyword.take(cfg.checkpoint_store, [:connection, :table]) ==
               [connection: [hostname: "db"], table: "cp"]

      assert Keyword.get(cfg.checkpoint_store, :max_retries) == 5
    end

    test "retry opts default to max_retries 5 / retry_backoff_ms 1000 when omitted" do
      {:ok, cfg} =
        Config.validate(base_opts() ++ [checkpoint_store: [connection: [hostname: "db"]]])

      assert Keyword.get(cfg.checkpoint_store, :max_retries) == 5
      assert Keyword.get(cfg.checkpoint_store, :retry_backoff_ms) == 1000
    end

    test "explicit retry opts are preserved; max_retries: 0 (halt-now) is allowed" do
      opts =
        base_opts() ++
          [
            checkpoint_store: [
              connection: [hostname: "db"],
              max_retries: 0,
              retry_backoff_ms: 250
            ]
          ]

      {:ok, cfg} = Config.validate(opts)
      assert Keyword.get(cfg.checkpoint_store, :max_retries) == 0
      assert Keyword.get(cfg.checkpoint_store, :retry_backoff_ms) == 250
    end

    test "a negative max_retries or non-positive backoff is a config error" do
      bad_n = base_opts() ++ [checkpoint_store: [connection: [hostname: "db"], max_retries: -1]]
      assert {:error, :config_invalid} = Config.validate(bad_n)

      bad_b =
        base_opts() ++ [checkpoint_store: [connection: [hostname: "db"], retry_backoff_ms: 0]]

      assert {:error, :config_invalid} = Config.validate(bad_b)

      bad_type =
        base_opts() ++ [checkpoint_store: [connection: [hostname: "db"], retry_backoff_ms: "100"]]

      assert {:error, :config_invalid} = Config.validate(bad_type)

      bad_float =
        base_opts() ++ [checkpoint_store: [connection: [hostname: "db"], max_retries: 1.5]]

      assert {:error, :config_invalid} = Config.validate(bad_float)
    end

    test "lib mode does NOT require the sink to implement checkpoint/0" do
      # CpStubSink implements ONLY handle_transaction/1 (a plain module, no @behaviour).
      opts =
        [
          connection: [hostname: "h"],
          slot_name: "s",
          publication: "p",
          sink: Replicant.Test.CpStubSink
        ] ++
          [checkpoint_store: [connection: [hostname: "db"]]]

      assert {:ok, cfg} = Config.validate(opts)
      assert cfg.sink == Replicant.Test.CpStubSink
    end

    test "sink-owned mode still requires checkpoint/0" do
      opts = [
        connection: [hostname: "h"],
        slot_name: "s",
        publication: "p",
        sink: Replicant.Test.CpStubSink
      ]

      assert {:error, :invalid_sink} = Config.validate(opts)
    end

    test "an invalid checkpoint_store table identifier is rejected" do
      opts = base_opts() ++ [checkpoint_store: [connection: [hostname: "db"], table: "Bad Name"]]
      assert {:error, :invalid_identifier} = Config.validate(opts)
    end

    test "guard defers in lib mode (empty-checkpoint enforcement moves to connect)" do
      {:ok, cfg} =
        Config.validate(base_opts() ++ [checkpoint_store: [connection: [hostname: "db"]]])

      assert Config.guard(cfg) == :ok
    end
  end

  describe "batching (:batch under :checkpoint_store, spec §7)" do
    test "a valid :batch normalises the two knobs and DERIVES max_span = max_inflight_lag/4" do
      opts =
        base_opts() ++
          [
            max_inflight_lag: 64 * 1024 * 1024,
            checkpoint_store: [
              connection: [hostname: "db"],
              batch: [max_transactions: 50, max_delay_ms: 250]
            ]
          ]

      assert {:ok, cfg} = Config.validate(opts)
      assert Keyword.get(cfg.batch, :max_transactions) == 50
      assert Keyword.get(cfg.batch, :max_delay_ms) == 250
      # DERIVED, never a user knob: a quarter of the in-flight-lag ceiling.
      assert Keyword.get(cfg.batch, :max_span) == div(64 * 1024 * 1024, 4)
    end

    test "batch knobs default to max_transactions 100 / max_delay_ms 1000 when omitted" do
      opts =
        base_opts() ++
          [checkpoint_store: [connection: [hostname: "db"], batch: []]]

      {:ok, cfg} = Config.validate(opts)
      assert Keyword.get(cfg.batch, :max_transactions) == 100
      assert Keyword.get(cfg.batch, :max_delay_ms) == 1000
      # default max_inflight_lag (64 MiB) → max_span = 16 MiB
      assert Keyword.get(cfg.batch, :max_span) ==
               div(Replicant.Connection.default_max_inflight_lag(), 4)
    end

    test "max_span tracks a custom max_inflight_lag (the cap is auto-derived, not fixed)" do
      opts =
        base_opts() ++
          [
            max_inflight_lag: 4096,
            checkpoint_store: [connection: [hostname: "db"], batch: []]
          ]

      {:ok, cfg} = Config.validate(opts)
      assert Keyword.get(cfg.batch, :max_span) == 1024
    end

    test "no :batch → cfg.batch is nil (per-transaction path unchanged)" do
      {:ok, cfg} =
        Config.validate(base_opts() ++ [checkpoint_store: [connection: [hostname: "db"]]])

      assert cfg.batch == nil
    end

    test "sink-owned mode (no checkpoint_store) → cfg.batch is nil" do
      {:ok, cfg} = Config.validate(@base ++ [sink: StateMirrorPersisted])
      assert cfg.batch == nil
    end

    test "a non-positive max_transactions or max_delay_ms is a config error" do
      for bad_key <- [:max_transactions, :max_delay_ms], bad <- [0, -1, "5", 1.5] do
        opts =
          base_opts() ++
            [checkpoint_store: [connection: [hostname: "db"], batch: [{bad_key, bad}]]]

        assert {:error, :config_invalid} = Config.validate(opts),
               "expected #{bad_key}=#{inspect(bad)} to be rejected"
      end
    end

    test "a misplaced TOP-LEVEL :batch (belongs under :checkpoint_store) is rejected fail-closed" do
      opts =
        base_opts() ++
          [
            checkpoint_store: [connection: [hostname: "db"]],
            batch: [max_transactions: 10]
          ]

      assert {:error, :config_invalid} = Config.validate(opts)
    end

    test "a non-list :batch value (e.g. a bare atom/string) is rejected fail-closed" do
      for bad <- ["on", :yes, 5] do
        opts =
          base_opts() ++
            [checkpoint_store: [connection: [hostname: "db"], batch: bad]]

        assert {:error, :config_invalid} = Config.validate(opts),
               "expected non-list batch #{inspect(bad)} to be rejected"
      end
    end
  end

  describe "batch_delivery (sink-owned atomic batch delivery, spec §6)" do
    defp bd_base(sink, extra \\ []) do
      [connection: [hostname: "h"], slot_name: "s", publication: "p", sink: sink] ++ extra
    end

    test "a valid batch_delivery normalises the two knobs and DERIVES max_span = max_inflight_lag/4" do
      assert {:ok, cfg} =
               Config.validate(
                 bd_base(Replicant.Test.BatchOnlySink,
                   batch_delivery: [max_transactions: 25, max_delay_ms: 250]
                 )
               )

      assert Keyword.get(cfg.batch_delivery, :max_transactions) == 25
      assert Keyword.get(cfg.batch_delivery, :max_delay_ms) == 250
      assert Keyword.get(cfg.batch_delivery, :max_span) == div(64 * 1024 * 1024, 4)
    end

    test "batch_delivery knobs default to 100 / 1000 when omitted" do
      assert {:ok, cfg} =
               Config.validate(bd_base(Replicant.Test.BatchOnlySink, batch_delivery: []))

      assert Keyword.get(cfg.batch_delivery, :max_transactions) == 100
      assert Keyword.get(cfg.batch_delivery, :max_delay_ms) == 1000
    end

    test "batch_delivery + checkpoint_store is rejected :config_invalid (batch-delivery needs sink-owned atomicity)" do
      opts =
        bd_base(Replicant.Test.BatchOnlySink,
          batch_delivery: [],
          checkpoint_store: [connection: [hostname: "db"]]
        )

      assert {:error, :config_invalid} = Config.validate(opts)
    end

    test "batch_delivery on a sink WITHOUT handle_batch/1 is rejected :batch_unsupported" do
      opts = bd_base(Replicant.Test.CpStubSink, batch_delivery: [])
      assert {:error, :batch_unsupported} = Config.validate(opts)
    end

    test "a batch sink WITHOUT checkpoint/0 is rejected :invalid_sink (checkpoint is the resume/go-forward watermark)" do
      opts = bd_base(Replicant.Test.BatchNoCheckpointSink, batch_delivery: [])
      assert {:error, :invalid_sink} = Config.validate(opts)
    end

    test "a batch sink need NOT implement handle_transaction/1" do
      # BatchOnlySink has handle_batch/1 + checkpoint/0 but no handle_transaction/1 — valid.
      assert {:ok, _cfg} =
               Config.validate(bd_base(Replicant.Test.BatchOnlySink, batch_delivery: []))
    end

    test "mis-shaped batch_delivery knobs are rejected :config_invalid" do
      for bad <- [[max_transactions: 0], [max_delay_ms: -1], [max_transactions: "x"], :not_a_list] do
        opts = bd_base(Replicant.Test.BatchOnlySink, batch_delivery: bad)

        assert {:error, :config_invalid} = Config.validate(opts),
               "expected batch_delivery #{inspect(bad)} to be rejected"
      end
    end

    test "no batch_delivery → cfg.batch_delivery is nil (per-transaction path unchanged)" do
      assert {:ok, cfg} = Config.validate(bd_base(Replicant.Test.RecordingSink))
      assert cfg.batch_delivery == nil
    end
  end

  describe "streaming (proto-v2 in-progress streaming, spec §7)" do
    defp st_base(extra \\ []) do
      [
        connection: [hostname: "h"],
        slot_name: "s",
        publication: "p",
        sink: Replicant.Test.RecordingSink
      ] ++
        extra
    end

    test "a valid streaming config normalises max_concurrent_txns" do
      assert {:ok, cfg} = Config.validate(st_base(streaming: [max_concurrent_txns: 16]))
      assert Keyword.get(cfg.streaming, :max_concurrent_txns) == 16
    end

    test "max_concurrent_txns defaults to 64 when omitted" do
      assert {:ok, cfg} = Config.validate(st_base(streaming: []))
      assert Keyword.get(cfg.streaming, :max_concurrent_txns) == 64
    end

    test "no streaming key → cfg.streaming is nil (v1 path)" do
      assert {:ok, cfg} = Config.validate(st_base())
      assert cfg.streaming == nil
    end

    test "explicit streaming: nil disables streaming (v1 path), matching batch_delivery: nil" do
      assert {:ok, cfg} = Config.validate(st_base(streaming: nil))
      assert cfg.streaming == nil
    end

    test "mis-shaped streaming is rejected :config_invalid" do
      for bad <- [
            [max_concurrent_txns: 0],
            [max_concurrent_txns: -1],
            [max_concurrent_txns: "x"],
            :not_a_list
          ] do
        assert {:error, :config_invalid} = Config.validate(st_base(streaming: bad)),
               "expected streaming #{inspect(bad)} rejected"
      end
    end
  end

  describe "streaming spill (consumer disk spill, spec §7)" do
    defp sp_base(streaming_extra) do
      [
        connection: [hostname: "h"],
        slot_name: "s",
        publication: "p",
        sink: Replicant.Test.RecordingSink,
        streaming: streaming_extra
      ]
    end

    test "a valid spill config normalises dir + max_spill_bytes" do
      assert {:ok, cfg} = Config.validate(sp_base(spill: [dir: "/tmp/x", max_spill_bytes: 1024]))
      spill = Keyword.fetch!(cfg.streaming, :spill)
      assert Keyword.get(spill, :dir) == "/tmp/x"
      assert Keyword.get(spill, :max_spill_bytes) == 1024
    end

    test "max_spill_bytes defaults to 16 * max_inflight_lag; dir defaults under tmp" do
      assert {:ok, cfg} = Config.validate(sp_base(spill: []) ++ [max_inflight_lag: 1000])
      spill = Keyword.fetch!(cfg.streaming, :spill)
      assert Keyword.get(spill, :max_spill_bytes) == 16_000
      assert Keyword.get(spill, :dir) == Path.join(System.tmp_dir!(), "replicant_spill")
    end

    test "no spill key → cfg.streaming has no :spill (unchanged halt path)" do
      assert {:ok, cfg} = Config.validate(sp_base(max_concurrent_txns: 8))
      assert Keyword.get(cfg.streaming, :spill) == nil
    end

    test "mis-shaped spill is rejected :config_invalid" do
      for bad <- [
            [max_spill_bytes: 0],
            [max_spill_bytes: -1],
            [max_spill_bytes: "x"],
            [dir: 123],
            [dir: ""],
            :nope
          ] do
        assert {:error, :config_invalid} = Config.validate(sp_base(spill: bad)),
               "expected spill #{inspect(bad)} rejected"
      end
    end

    test "rejects a misplaced top-level spill option" do
      assert {:error, %Error{reason: :config_invalid, shape: "option=unknown"}} =
               Config.validate(base_opts() ++ [spill: []])
    end
  end

  defmodule IncCfgSink do
    @behaviour Replicant.Sink
    def checkpoint, do: {:ok, nil}
    def handle_transaction(_txn), do: {:ok, 0}
    def handle_snapshot(_changes, _ctx), do: :ok
    def snapshot_progress, do: {:ok, nil}
  end

  defmodule NoProgressSink do
    @behaviour Replicant.Sink
    def checkpoint, do: {:ok, nil}
    def handle_transaction(_txn), do: {:ok, 0}
    def handle_snapshot(_changes, _ctx), do: :ok
    def handle_snapshot_complete(lsn), do: {:ok, lsn}
  end

  defmodule LibNoSnapshotSink do
    @behaviour Replicant.Sink
    def checkpoint, do: {:ok, nil}
    def handle_transaction(_txn), do: {:ok, 0}
  end

  test "accepts every key in the start_link options table" do
    assert {:docs_v1, _, _, _, _, _, docs} = Code.fetch_docs(Replicant)

    assert {{:function, :start_link, 1}, _, _, %{"en" => start_doc}, _} =
             List.keyfind(docs, {:function, :start_link, 1}, 0)

    documented_keys =
      ~r/^\| `:(\w+)` \|/m
      |> Regex.scan(start_doc, capture: :all_but_first)
      |> List.flatten()
      |> Enum.sort()

    pgoutput =
      base_opts(BatchOnlySink) ++
        [
          decoder: :pgoutput,
          origin: :none,
          go_forward_only: true,
          batch_delivery: [],
          streaming: [spill: []],
          max_inflight_lag: 4096,
          receive_timeout: 800,
          max_command_retries: 0,
          messages: false,
          failover: true
        ]

    pglogical =
      Keyword.delete(base_opts(IncCfgSink), :publication) ++
        [
          decoder: :pglogical,
          replication_sets: "orders",
          snapshot: [mode: :incremental],
          checkpoint_store: [connection: [hostname: "db"], batch: []]
        ]

    assert {:ok, _config} = Config.validate(pgoutput)
    assert {:ok, _config} = Config.validate(pglogical)

    supplied_keys =
      (Keyword.keys(pgoutput) ++ Keyword.keys(pglogical))
      |> Enum.uniq()
      |> Enum.map(&Atom.to_string/1)
      |> Enum.sort()

    assert documented_keys == supplied_keys
  end

  test "rejects unknown keys in every Replicant-owned option group" do
    for {opts, shape} <- [
          {base_opts(IncCfgSink) ++ [snapshot: [mode: :incremental, chunk_row: 8]],
           "option=snapshot"},
          {base_opts() ++ [streaming: [max_concurrent_txn: 8]], "option=streaming"},
          {base_opts() ++ [streaming: [spill: [max_spill_byte: 8]]], "option=streaming.spill"},
          {base_opts(BatchOnlySink) ++ [batch_delivery: [max_span: 8]], "option=batch_delivery"},
          {base_opts() ++ [checkpoint_store: [connection: [hostname: "db"], tables: "cp"]],
           "option=checkpoint_store"},
          {base_opts() ++ [checkpoint_store: [connection: [hostname: "db"], batch: [max_span: 8]]],
           "option=checkpoint_store.batch"}
        ] do
      assert {:error, %Error{reason: :config_invalid, shape: ^shape}} = Config.validate(opts)
    end
  end

  test "rejects duplicates and non-keyword entries in nested options" do
    duplicate = [max_concurrent_txns: 8, max_concurrent_txns: 4]

    assert {:error, %Error{reason: :config_invalid, shape: "option=duplicate"}} =
             Config.validate(base_opts() ++ [streaming: duplicate])

    assert {:error, %Error{reason: :config_invalid, shape: "option=streaming"}} =
             Config.validate(base_opts() ++ [streaming: [{"max_concurrent_txns", 8}]])
  end

  test "rejects nil checkpoint table names instead of starting with nil identifiers" do
    for key <- [:table, :progress_table] do
      store = [{key, nil}, {:connection, [hostname: "db"]}]

      assert {:error, :invalid_identifier} =
               Config.validate(base_opts() ++ [checkpoint_store: store])
    end
  end

  describe "snapshot: [mode: :incremental]" do
    defp inc_opts(sink, snapshot) do
      [
        connection: [hostname: "h", username: "u", password: "p", database: "d"],
        slot_name: "s1",
        publication: "p1",
        sink: sink,
        snapshot: snapshot
      ]
    end

    test "normalizes with defaulted knobs" do
      assert {:ok, cfg} = Config.validate(inc_opts(IncCfgSink, mode: :incremental))
      assert cfg.snapshot == [mode: :incremental, chunk_rows: 1000, max_pending_chunks: 4]
    end

    test "accepts explicit positive knobs; rejects bad ones" do
      assert {:ok, cfg} =
               Config.validate(
                 inc_opts(IncCfgSink, mode: :incremental, chunk_rows: 50, max_pending_chunks: 2)
               )

      assert cfg.snapshot[:chunk_rows] == 50

      assert {:error, :config_invalid} =
               Config.validate(inc_opts(IncCfgSink, mode: :incremental, chunk_rows: 0))

      assert {:error, :config_invalid} =
               Config.validate(inc_opts(IncCfgSink, mode: :incremental, max_pending_chunks: 0))
    end

    test "unknown mode / non-boolean-non-keyword snapshot stays :config_invalid" do
      assert {:error, :config_invalid} = Config.validate(inc_opts(IncCfgSink, mode: :bogus))
      assert {:error, :config_invalid} = Config.validate(inc_opts(IncCfgSink, :yes))
    end

    test "snapshot: true still normalizes to the v1 boolean" do
      assert {:ok, cfg} = Config.validate(inc_opts(NoProgressSink, true))
      assert cfg.snapshot == true
    end

    test "sink-owned incremental requires snapshot_progress/0 (fail-closed :snapshot_unsupported)" do
      assert {:error, :snapshot_unsupported} =
               Config.validate(inc_opts(NoProgressSink, mode: :incremental))
    end

    test "lib mode requires only handle_snapshot/2 (progress lives in the store)" do
      opts =
        inc_opts(NoProgressSink, mode: :incremental) ++
          [
            checkpoint_store: [
              connection: [hostname: "h", username: "u", password: "p", database: "d"]
            ]
          ]

      assert {:ok, _cfg} = Config.validate(opts)
    end

    test "lib-mode incremental WITHOUT handle_snapshot/2 is :snapshot_unsupported" do
      opts =
        inc_opts(LibNoSnapshotSink, mode: :incremental) ++
          [
            checkpoint_store: [
              connection: [hostname: "h", username: "u", password: "p", database: "d"]
            ]
          ]

      assert {:error, :snapshot_unsupported} = Config.validate(opts)
    end

    test "lib batched checkpointing + incremental snapshot is ACCEPTED (PK-retention → drop-filter, no livelock)" do
      opts =
        inc_opts(NoProgressSink, mode: :incremental) ++
          [
            checkpoint_store: [
              connection: [hostname: "h", username: "u", password: "p", database: "d"],
              batch: [max_transactions: 100, max_delay_ms: 1000]
            ]
          ]

      # lib+batch retains each delivered txn's changes (last_buffered_changes), so the incremental
      # drop-set learns its PKs and DROP-FILTERS colliding chunk rows — identical to lib-non-batch.
      # No taint, no per-write re-read, no livelock; the earlier :config_invalid rejection is lifted.
      assert {:ok, cfg} = Config.validate(opts)
      assert cfg.snapshot == [mode: :incremental, chunk_rows: 1000, max_pending_chunks: 4]
      assert Keyword.fetch!(cfg.batch, :max_transactions) == 100
    end

    test "incremental + go_forward_only is :conflicting_start_mode" do
      opts = inc_opts(IncCfgSink, mode: :incremental) ++ [go_forward_only: true]
      assert {:error, :conflicting_start_mode} = Config.validate(opts)
    end

    test "guard/1: incremental intent bypasses the empty-checkpoint refusal like snapshot: true" do
      {:ok, cfg} = Config.validate(inc_opts(IncCfgSink, mode: :incremental))
      assert :ok = Config.guard(cfg)
    end

    test "a checkpoint_store :progress_table with an invalid identifier is rejected" do
      opts =
        inc_opts(NoProgressSink, mode: :incremental) ++
          [
            checkpoint_store: [
              connection: [hostname: "h", username: "u", password: "p", database: "d"],
              progress_table: ~s(bad"name)
            ]
          ]

      assert {:error, :invalid_identifier} = Config.validate(opts)
    end
  end

  describe "validate/1 origin filtering" do
    test "preserves omission and both explicit atoms for each supported decoder" do
      pgoutput = base_opts()

      pglogical =
        Keyword.delete(pgoutput, :publication) ++
          [decoder: :pglogical, replication_sets: "alpha"]

      for opts <- [pgoutput, pglogical] do
        assert {:ok, %{origin: nil}} = Config.validate(opts)

        for mode <- [:any, :none] do
          assert {:ok, %{origin: ^mode}} = Config.validate([{:origin, mode} | opts])
        end
      end
    end

    test "refuses every other origin shape and names only the option" do
      for bad <- [:remote, "none", 0, nil] do
        opts = [{:origin, bad} | base_opts()]

        assert {:error, %Error{reason: :config_invalid, shape: "option=origin"} = error} =
                 Config.validate(opts)

        assert {:error, ^error} = Replicant.start_link(opts)

        assert Exception.message(error) ==
                 "replicant error reason=config_invalid shape=option=origin"
      end
    end

    test "refuses either explicit mode when the decoder lacks origin support" do
      assert Config.validate_origin_capability(nil, []) == :ok

      for mode <- [:any, :none] do
        assert Config.validate_origin_capability(mode, [:streaming, :messages]) ==
                 {:error, :decoder_capability_unsupported}

        assert Config.validate_origin_capability(mode, [:origin]) == :ok
      end
    end

    test "allows both origin modes with exported and incremental snapshots" do
      for origin <- [:any, :none] do
        assert {:ok, %{snapshot: true, origin: ^origin}} =
                 Config.validate(
                   @base ++ [sink: SnapshotCapableEmpty, snapshot: true, origin: origin]
                 )

        assert {:ok, %{snapshot: [mode: :incremental] ++ _, origin: ^origin}} =
                 Config.validate(
                   @base ++ [sink: IncCfgSink, snapshot: [mode: :incremental], origin: origin]
                 )
      end
    end
  end

  # ADR-0009 — decoder selection, per-decoder table-set keys, and start-time capability
  # refusals. The default path (decoder absent) is byte-identical to 1.3.0.
  describe "validate/1 decoder selection" do
    test "rejects the removed decoder at validation and names only the option" do
      opts =
        Keyword.delete(base_opts(), :publication) ++
          [decoder: :wal2json, tables: [{"public", "orders"}]]

      assert {:error, %Error{reason: :config_invalid, shape: "option=decoder"} = error} =
               Config.validate(opts)

      assert {:error, ^error} = Replicant.start_link(opts)

      assert Exception.message(error) ==
               "replicant error reason=config_invalid shape=option=decoder"
    end

    test "decoder absent defaults to :pgoutput (the unchanged default path)" do
      {:ok, cfg} = Config.validate(base_opts())
      assert cfg.decoder == :pgoutput
      assert cfg.publication == ["p"]
      assert cfg.replication_sets == nil
    end

    test "decoder: :pgoutput is explicit and equivalent" do
      {:ok, cfg} = Config.validate(base_opts() ++ [decoder: :pgoutput])

      assert cfg.decoder == :pgoutput
    end

    test "unknown and malformed decoder choices name the option" do
      for bad <- [:test_decoding, "pglogical", 1, nil] do
        assert {:error, %Error{reason: :config_invalid, shape: "option=decoder"}} =
                 Config.validate(base_opts() ++ [decoder: bad])
      end
    end

    test "decoder: :pglogical requires replication_sets and refuses the other table-set keys" do
      {:ok, cfg} =
        Config.validate(
          Keyword.delete(base_opts(), :publication) ++
            [decoder: :pglogical, replication_sets: "alpha"]
        )

      assert cfg.decoder == :pglogical
      assert cfg.replication_sets == ["alpha"]
      assert cfg.publication == nil

      missing_set = Keyword.delete(base_opts(), :publication) ++ [decoder: :pglogical]
      assert {:error, :config_invalid} = Config.validate(missing_set)

      both_sets = base_opts() ++ [decoder: :pglogical, replication_sets: "alpha"]
      assert {:error, :config_invalid} = Config.validate(both_sets)
    end

    test "replication_sets accepts a validated list and rejects bad names (Critical Rule 2)" do
      {:ok, cfg} =
        Config.validate(
          Keyword.delete(base_opts(), :publication) ++
            [decoder: :pglogical, replication_sets: ["alpha", "beta"]]
        )

      assert cfg.replication_sets == ["alpha", "beta"]

      for bad <- [[], ["alpha", "bad'name"], ["UPPER"], [""]] do
        assert {:error, :invalid_identifier} =
                 Config.validate(
                   Keyword.delete(base_opts(), :publication) ++
                     [decoder: :pglogical, replication_sets: bad]
                 )
      end
    end

    test "removed decoder options are rejected for both supported decoders" do
      pgoutput = base_opts()

      pglogical =
        Keyword.delete(pgoutput, :publication) ++
          [decoder: :pglogical, replication_sets: "alpha"]

      removed = [
        tables: [{"public", "orders"}],
        allow_keyless_tables: false,
        schema_check_interval: nil
      ]

      for opts <- [pgoutput, pglogical], option <- removed do
        assert {:error, :config_invalid} = Config.validate([option | opts])
      end
    end

    test "streaming with pglogical is refused :decoder_capability_unsupported" do
      assert {:error, :decoder_capability_unsupported} =
               Config.validate(
                 Keyword.delete(base_opts(), :publication) ++
                   [
                     decoder: :pglogical,
                     replication_sets: "alpha",
                     streaming: [max_concurrent_txns: 4]
                   ]
               )
    end

    test "messages: true with :pglogical is refused :decoder_capability_unsupported" do
      assert {:error, :decoder_capability_unsupported} =
               Config.validate(
                 Keyword.delete(base_opts(), :publication) ++
                   [
                     decoder: :pglogical,
                     replication_sets: "alpha",
                     messages: true
                   ]
               )
    end

    test "failover with pglogical is refused :decoder_capability_unsupported" do
      assert {:error, :decoder_capability_unsupported} =
               Config.validate(
                 Keyword.delete(base_opts(), :publication) ++
                   [
                     decoder: :pglogical,
                     replication_sets: "alpha",
                     failover: true
                   ]
               )
    end
  end
end
