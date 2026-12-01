# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.CheckpointStore do
  @moduledoc """
  The lib-owned checkpoint store (spec §7) for non-transactional sinks. A GenServer
  over a normal Postgrex connection that owns one `replicant_checkpoints` row per
  slot and reads/writes `commit_lsn` behind the value-free boundary (Critical Rule
  1 — the store carries slot_name + LSN only; a Postgrex fault is scrubbed to a
  structural `%Replicant.Error{}`, never echoing a parameter).

  The connection uses a **non-sync connect** so a transient store blip at boot does
  not fail the `:temporary` pipeline (Postgrex reconnects in the background); a
  genuine outage surfaces as a query fault that halts fail-closed. The table is
  created + shape-probed lazily on the first read/write (once), so `init/1` never
  blocks on the DB.
  """
  use GenServer

  alias Replicant.{Error, QueryBuilder, Telemetry}

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    slot_name = Keyword.fetch!(opts, :slot_name)
    GenServer.start_link(__MODULE__, opts, name: via(slot_name))
  end

  @doc "The Registry via-name a pipeline's CheckpointStore registers under."
  @spec via(String.t()) :: {:via, module(), term()}
  def via(slot_name), do: {:via, Registry, {Replicant.Registry, {slot_name, :checkpoint_store}}}

  @doc "Read the durable checkpoint for this slot (`nil` = never written) or a value-free error."
  @spec read(GenServer.server()) :: {:ok, Replicant.lsn() | nil} | {:error, Error.t()}
  def read(server) do
    GenServer.call(server, :read)
  catch
    # A store-call EXIT (call timeout, or :noproc if the store died / never started) must
    # NOT crash the calling Connection — convert it to a value-free error so the connect
    # :fault (read) and snapshot-handoff halt (write) fail-closed paths engage. The store's
    # own guarded/1 already scrubs a RETURNED fault; this covers the EXIT class it cannot.
    :exit, _ -> {:error, %Error{reason: :checkpoint_store_failed}}
  end

  @doc "Write the checkpoint (`INSERT ... ON CONFLICT`) or return a value-free error. Never advance the ack on `{:error, _}`."
  @spec write(GenServer.server(), Replicant.lsn()) :: :ok | {:error, Error.t()}
  def write(server, lsn) when is_integer(lsn) and lsn >= 0 do
    GenServer.call(server, {:write, lsn})
  catch
    :exit, _ -> {:error, %Error{reason: :checkpoint_store_failed}}
  end

  @doc "Read the incremental-snapshot progress token (`nil` = none) or a value-free error."
  @spec read_progress(GenServer.server()) :: {:ok, binary() | nil} | {:error, Error.t()}
  def read_progress(server) do
    GenServer.call(server, :read_progress)
  catch
    :exit, _ -> {:error, %Error{reason: :checkpoint_store_failed}}
  end

  @doc "Durably upsert the progress token (an opaque bytea; spec §6.2) or return a value-free error."
  @spec write_progress(GenServer.server(), binary()) :: :ok | {:error, Error.t()}
  def write_progress(server, token) when is_binary(token) do
    GenServer.call(server, {:write_progress, token})
  catch
    :exit, _ -> {:error, %Error{reason: :checkpoint_store_failed}}
  end

  @impl true
  def init(opts) do
    slot_name = Keyword.fetch!(opts, :slot_name)
    store = Keyword.fetch!(opts, :checkpoint_store)
    conn_opts = Keyword.fetch!(store, :connection)
    table = Keyword.get(store, :table, "replicant_checkpoints")
    progress_table = Keyword.get(store, :progress_table, "replicant_snapshot_progress")
    # Library control opts win (Keyword.merge, second wins): non-sync connect so a
    # boot blip self-heals; a single pooled conn (low volume, serialized here).
    merged = Keyword.merge(conn_opts, sync_connect: false, pool_size: 1)
    {:ok, conn} = Postgrex.start_link(merged)

    {:ok,
     %{
       conn: conn,
       table: table,
       slot_name: slot_name,
       ensured: false,
       progress_table: progress_table,
       progress_ensured: false
     }}
  end

  @impl true
  def handle_call(:read, _from, state) do
    with {:ok, state} <- ensure(state),
         {:ok, lsn} <- guarded(fn -> do_read(state) end) do
      Telemetry.event([:replicant, :checkpoint_store, :read], %{}, %{
        slot_name: state.slot_name,
        commit_lsn: lsn
      })

      {:reply, {:ok, lsn}, state}
    else
      {:error, %Error{} = e} -> reply_failed(e, state)
    end
  end

  def handle_call({:write, lsn}, _from, state) do
    with {:ok, state} <- ensure(state),
         :ok <- guarded(fn -> do_write(state, lsn) end) do
      Telemetry.event([:replicant, :checkpoint_store, :written], %{}, %{
        slot_name: state.slot_name,
        commit_lsn: lsn
      })

      {:reply, :ok, state}
    else
      {:error, %Error{} = e} -> reply_failed(e, state)
    end
  end

  def handle_call(:read_progress, _from, state) do
    with {:ok, state} <- ensure_progress(state),
         {:ok, token} <- guarded(fn -> do_read_progress(state) end) do
      {:reply, {:ok, token}, state}
    else
      {:error, %Error{} = e} -> reply_failed(e, state)
    end
  end

  def handle_call({:write_progress, token}, _from, state) do
    with {:ok, state} <- ensure_progress(state),
         :ok <- guarded(fn -> do_write_progress(state, token) end) do
      {:reply, :ok, state}
    else
      {:error, %Error{} = e} -> reply_failed(e, state)
    end
  end

  # Ensure the table exists AND has the expected shape, once. A create/probe fault
  # (incl. a wrong pre-existing column type) is fail-closed.
  defp ensure(%{ensured: true} = state), do: {:ok, state}

  defp ensure(%{ensured: false, conn: conn, table: table} = state) do
    result =
      guarded(fn ->
        with {:ok, create} <- table_ok(QueryBuilder.checkpoint_ensure_table(table)),
             {:ok, _} <- Postgrex.query(conn, create, []) do
          probe_shape(conn, table)
        end
      end)

    case result do
      :ok -> {:ok, %{state | ensured: true}}
      {:error, %Error{}} = err -> err
    end
  end

  # Lazily create the progress table, once (a SECOND table, independent of the
  # checkpoint table's ensured/table state above). No shape-probe: the token column
  # is a bytea the store alone reads/writes, so there is no legacy-schema hazard to
  # detect the way `probe_shape/2` guards `commit_lsn`.
  defp ensure_progress(%{progress_ensured: true} = state), do: {:ok, state}

  defp ensure_progress(%{progress_ensured: false, conn: conn} = state) do
    table = progress_table(state)

    result =
      guarded(fn ->
        with {:ok, create} <- table_ok(QueryBuilder.progress_ensure_table(table)),
             {:ok, _} <- Postgrex.query(conn, create, []) do
          :ok
        end
      end)

    case result do
      :ok -> {:ok, %{state | progress_ensured: true}}
      {:error, %Error{}} = err -> err
    end
  end

  defp probe_shape(conn, table) do
    case Postgrex.query(conn, QueryBuilder.checkpoint_column_probe(), [table]) do
      {:ok, %Postgrex.Result{rows: [["bigint"]]}} ->
        :ok

      {:ok, %Postgrex.Result{rows: [[other]]}} ->
        {:error, %Error{reason: :checkpoint_store_schema_mismatch, shape: "commit_lsn=#{other}"}}

      {:ok, %Postgrex.Result{rows: []}} ->
        {:error, %Error{reason: :checkpoint_store_schema_mismatch, shape: "commit_lsn=absent"}}

      {:error, _} = err ->
        err
    end
  end

  defp do_read(%{conn: conn, table: table, slot_name: slot}) do
    with {:ok, sql} <- table_ok(QueryBuilder.checkpoint_read(table)) do
      case Postgrex.query(conn, sql, [slot]) do
        {:ok, %Postgrex.Result{rows: [[lsn]]}} when is_integer(lsn) -> {:ok, lsn}
        {:ok, %Postgrex.Result{rows: []}} -> {:ok, nil}
        {:error, _} = err -> err
      end
    end
  end

  defp do_write(%{conn: conn, table: table, slot_name: slot}, lsn) do
    with {:ok, sql} <- table_ok(QueryBuilder.checkpoint_upsert(table)) do
      case Postgrex.query(conn, sql, [slot, lsn]) do
        {:ok, %Postgrex.Result{}} -> :ok
        {:error, _} = err -> err
      end
    end
  end

  defp progress_table(state), do: Map.fetch!(state, :progress_table)

  defp do_read_progress(%{conn: conn, slot_name: slot} = state) do
    with {:ok, sql} <- table_ok(QueryBuilder.progress_read(progress_table(state))) do
      case Postgrex.query(conn, sql, [slot]) do
        {:ok, %Postgrex.Result{rows: [[token]]}} when is_binary(token) -> {:ok, token}
        {:ok, %Postgrex.Result{rows: []}} -> {:ok, nil}
        {:error, _} = err -> err
      end
    end
  end

  defp do_write_progress(%{conn: conn, slot_name: slot} = state, token) do
    with {:ok, sql} <- table_ok(QueryBuilder.progress_upsert(progress_table(state))) do
      case Postgrex.query(conn, sql, [slot, token]) do
        {:ok, %Postgrex.Result{}} -> :ok
        {:error, _} = err -> err
      end
    end
  end

  # A QueryBuilder identifier rejection is a config error, surfaced value-free.
  defp table_ok({:ok, _} = ok), do: ok

  defp table_ok({:error, :invalid_identifier}),
    do: {:error, %Error{reason: :config_invalid, shape: "checkpoint_store table"}}

  # The value-free boundary: a store fault (RAISED or RETURNED) can embed a parameter in
  # its message or `.postgres` map — scrub to a structural Error, never inspecting the
  # message (Critical Rule 1; mirrors Snapshotter.snapshot_error/1). This must scrub EVERY
  # exception a query can surface, not only `%Postgrex.Error{}`: a genuine connection outage
  # RETURNS `{:error, %DBConnection.ConnectionError{}}` (the boot-blip / persistent-outage
  # path the design relies on), which is neither a `%Postgrex.Error{}` nor a raise — leaving
  # it unscrubbed would fall through to `ensure/1`'s `case` and crash the store
  # (CaseClauseError). A returned `%Error{}` (schema mismatch, config) passes through unchanged.
  defp guarded(fun) do
    case fun.() do
      # ORDER IS LOAD-BEARING: `%Error{}` is itself a `defexception`, so this pass-through
      # clause MUST precede the `is_exception/1` scrub below — otherwise a returned
      # `%Error{reason: :checkpoint_store_schema_mismatch}` (from probe_shape) would be
      # re-scrubbed to `:checkpoint_store_failed`, losing the schema-mismatch classification.
      # (The schema-mismatch integration test catches a reorder, but only when the DB is up.)
      {:error, %Error{}} = err -> err
      {:error, e} when is_exception(e) -> {:error, store_error(e)}
      other -> other
    end
  rescue
    e -> {:error, store_error(e)}
  catch
    _kind, _reason -> {:error, %Error{reason: :checkpoint_store_failed}}
  end

  # Every caller passes an exception struct: the `{:error, e} when is_exception(e)` branch
  # above (a returned `%Postgrex.Error{}` / `%DBConnection.ConnectionError{}` / any query
  # exception), or the `rescue` clause (a rescued value is always normalized to an exception
  # struct). So the module name is always available — no non-struct fallback (it would be
  # dead code dialyzer flags). This diverges from `Snapshotter.snapshot_error/1`, whose
  # bare-atom clause is live only because `do_snapshot` calls it with a raw validation
  # reason; no such call path exists here.
  defp store_error(%{__struct__: mod}),
    do: %Error{reason: :checkpoint_store_failed, shape: inspect(mod)}

  defp reply_failed(%Error{} = e, state) do
    Telemetry.event([:replicant, :checkpoint_store, :failed], %{}, %{
      slot_name: state.slot_name,
      reason: e.reason
    })

    {:reply, {:error, e}, state}
  end

  # The retry policy defaults (spec §6), owned once here and referenced by Config,
  # Connection, and AssemblerServer (mirroring `Connection.default_max_inflight_lag/0`),
  # so the default cannot drift across the three sites. Config is still the runtime source
  # of truth (it validates + normalizes onto :checkpoint_store); these accessors are the
  # single fallback the sites read for a directly-constructed store keyword.
  @default_max_retries 5
  @default_retry_backoff_ms 1000

  @doc "Default `max_retries` when `:checkpoint_store` omits it (spec §6)."
  @spec default_max_retries() :: non_neg_integer()
  def default_max_retries, do: @default_max_retries

  @doc "Default `retry_backoff_ms` when `:checkpoint_store` omits it (spec §6)."
  @spec default_retry_backoff_ms() :: pos_integer()
  def default_retry_backoff_ms, do: @default_retry_backoff_ms

  @doc """
  True when a store fault reason is PERMANENT (retrying cannot fix it): a wrong
  pre-existing column type (`:checkpoint_store_schema_mismatch`) or an invalid table
  identifier (`:config_invalid`). Every other reason — `:checkpoint_store_failed`, into
  which a `%Postgrex.Error{}` / `%DBConnection.ConnectionError{}` is scrubbed — is
  transient AT THE VALUE-FREE BOUNDARY (a momentary blip and a wrong-host misconfig are
  indistinguishable here), so it is retried, then halted (spec §7).
  """
  @spec permanent_reason?(atom()) :: boolean()
  def permanent_reason?(:checkpoint_store_schema_mismatch), do: true
  def permanent_reason?(:config_invalid), do: true
  def permanent_reason?(_transient), do: false

  @doc """
  The shared retry decision: `:retry` while `attempt < max_retries`, else `:halt`.
  `attempt` is the count of retries ALREADY made (0 on the first fault). `max_retries: 0`
  ⇒ always `:halt` (halt-now opt-out). Used identically by the connect-read (timer) and
  mid-stream write (sleep) sites so their counter semantics cannot drift (spec §4).
  """
  @spec retry_decision(non_neg_integer(), non_neg_integer()) :: :retry | :halt
  def retry_decision(attempt, max_retries) when attempt < max_retries, do: :retry
  def retry_decision(_attempt, _max_retries), do: :halt

  @doc "Emit the value-free `[:replicant, :checkpoint_store, :retrying]` event (slot_name + ints only)."
  @spec emit_retrying(String.t(), pos_integer(), non_neg_integer()) :: :ok
  def emit_retrying(slot_name, attempt, max_retries) do
    Telemetry.event([:replicant, :checkpoint_store, :retrying], %{}, %{
      slot_name: slot_name,
      attempt: attempt,
      max_retries: max_retries
    })
  end
end
