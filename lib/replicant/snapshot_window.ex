# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.SnapshotWindow do
  @moduledoc """
  Pure window algebra for the incremental backfill (spec §2/§4): per-table key
  tracking opened BEFORE the reader captures LW (superset drop-set), pending
  chunks that become ready when the epoch-guarded frontier passes their HW, the
  drop-filter at apply, the derived drop-cap (discard + re-read on breach), and
  the pending-chunk capacity bound.

  Value-free discipline (Critical Rule 1): this module holds key values (tracking
  sets, chunk rows) as data-plane state; nothing here formats, logs, or raises
  them — every public return is a tagged tuple over the caller's own data.
  """

  alias Replicant.Change

  @type identity_key :: :primary_key | :unknown | [String.t()]

  @type chunk :: %{
          required(:qualified) => String.t(),
          required(:schema) => String.t(),
          required(:table) => String.t(),
          required(:pk_raw) => [String.t()],
          optional(:identity_key) => identity_key(),
          # pg-canonical PK tuple per change, read from the delivered CAST record's PK
          # columns — the SAME Casting.Types term the stream side tracks (plan review F1;
          # every snapshot column is now cast through the stream's path). Parallel to
          # :changes, same order.
          required(:pk_canon) => [[term()]],
          required(:changes) => [Change.t()],
          required(:hw) => Replicant.lsn(),
          required(:first?) => boolean(),
          required(:complete?) => boolean(),
          required(:progress) => binary(),
          required(:bound) => [term()] | nil
        }

  @type t :: %__MODULE__{
          epoch: non_neg_integer(),
          frontier: Replicant.lsn(),
          tracking: %{
            optional(String.t()) => %{
              keys: MapSet.t(),
              pk_raw: [String.t()] | nil,
              identity_key: identity_key()
            }
          },
          pending: [chunk()],
          drop_cap: pos_integer(),
          max_pending: pos_integer(),
          discarded: %{optional(String.t()) => true}
        }

  defstruct epoch: 0,
            frontier: 0,
            tracking: %{},
            pending: [],
            drop_cap: 1,
            max_pending: 1,
            # Tables whose pending chunks were DISCARDED by a contention event (keyed drop-cap
            # breach OR any tracked write to a PK-less table) and whose reader has NOT yet learned
            # of it. A set-semantics map (a plain map avoids the opaque-MapSet contract_with_opaque
            # dialyzer wart for a directly-constructed struct field). The caller drains it via a
            # reader-facing {:error, :table_discarded} signal (spec §4/§6.4); cleared once the
            # reader is told (clear_discarded/2).
            discarded: %{}

  @spec new(keyword()) :: t()
  def new(opts) do
    %__MODULE__{
      epoch: Keyword.fetch!(opts, :epoch),
      drop_cap: Keyword.fetch!(opts, :drop_cap),
      max_pending: Keyword.fetch!(opts, :max_pending)
    }
  end

  @doc "Start tracking a table's flushed keys. MUST precede the reader's LW capture (spec §2 R1)."
  @spec open_window(t(), String.t()) :: t()
  def open_window(%__MODULE__{} = w, qualified) do
    tracking = Map.put_new(w.tracking, qualified, tracking_entry())
    %{w | tracking: tracking}
  end

  @doc "Record delivered txn changes' keys for every open table."
  @spec track(t(), [Change.t()]) :: t()
  def track(%__MODULE__{} = w, changes) do
    {w, _discarded} = track_capped(w, changes)
    w
  end

  @doc """
  `track/2` + contention enforcement: a table whose pending chunks must be DISCARDED
  and re-read is returned in the discard list AND recorded in `w.discarded` so the
  caller can signal its reader `{:error, :table_discarded}` (spec §4/§6.4).

    * A keyed table whose tracking set breaches `drop_cap` or saw a change whose
      keys cannot all be matched to the snapshot projection.
    * A PK-less table that received any tracked write (spec §6.4).
  """
  @spec track_capped(t(), [Change.t()]) :: {t(), [String.t()]}
  def track_capped(%__MODULE__{} = w, changes) do
    {tracking, untrackable} = Enum.reduce(changes, {w.tracking, []}, &track_change/2)

    breached =
      for {q, %{keys: keys, pk_raw: pk_raw}} <- tracking,
          pk_raw != [],
          MapSet.size(keys) > w.drop_cap,
          do: q

    apply_contention(w, tracking, Enum.uniq(breached ++ untrackable))
  end

  defp track_change(%Change{schema: s, table: t} = change, {tracking, untrackable}) do
    qualified = "#{s}.#{t}"

    case Map.fetch(tracking, qualified) do
      {:ok, entry} ->
        case put_images(entry, change_images(change)) do
          {:ok, updated} -> {Map.put(tracking, qualified, updated), untrackable}
          :error -> {tracking, [qualified | untrackable]}
        end

      :error ->
        {tracking, untrackable}
    end
  end

  # With an unchanged replica identity PostgreSQL can omit the old image even
  # when the PK moved. In that case the new image must also identify the old row.
  defp change_images(%Change{op: :update, old_record: nil, record: record}),
    do: [{:unchanged_identity, record}]

  # A new image can omit an unchanged TOASTed key column; the old image already
  # carries that key, so the new image adds nothing to track for it.
  defp change_images(%Change{op: :update, old_record: old, record: record, unchanged: unchanged}),
    do: [{:image, old}, {{:new_image, unchanged}, record}]

  defp change_images(%Change{op: :delete, old_record: old}), do: [{:image, old}]
  defp change_images(%Change{op: :truncate}), do: []
  defp change_images(%Change{record: record}), do: [{:image, record}]

  defp apply_contention(w, tracking, []), do: {%{w | tracking: tracking}, []}

  defp apply_contention(w, tracking, discarded) do
    pending = Enum.reject(w.pending, &(&1.qualified in discarded))

    tracking =
      Enum.reduce(discarded, tracking, fn q, acc ->
        # Keyless windows must still taint on any write. Keyed windows rebind
        # from the retry's freshly discovered table metadata.
        Map.update!(acc, q, fn
          %{pk_raw: []} = entry -> %{entry | keys: MapSet.new()}
          _entry -> tracking_entry()
        end)
      end)

    new_discarded = Enum.reduce(discarded, w.discarded, &Map.put(&2, &1, true))
    {%{w | tracking: tracking, pending: pending, discarded: new_discarded}, discarded}
  end

  @doc "True when `qualified`'s pending chunks were discarded (contention) and its reader not yet told."
  @spec discarded?(t(), String.t()) :: boolean()
  def discarded?(%__MODULE__{discarded: d}, qualified), do: Map.has_key?(d, qualified)

  @doc "Any of `qualified`'s chunks still buffered (pending, not yet applied)?"
  @spec table_pending?(t(), String.t()) :: boolean()
  def table_pending?(%__MODULE__{pending: pending}, qualified),
    do: Enum.any?(pending, &(&1.qualified == qualified))

  @doc "Clear a table's discard flag once its reader has been told to re-read."
  @spec clear_discarded(t(), String.t()) :: t()
  def clear_discarded(%__MODULE__{discarded: d} = w, qualified),
    do: %{w | discarded: Map.delete(d, qualified)}

  defp tracking_entry, do: %{keys: MapSet.new(), pk_raw: nil, identity_key: :unknown}

  defp put_images(_entry, []), do: :error
  defp put_images(%{pk_raw: []}, _images), do: :error

  defp put_images(entry, images) do
    Enum.reduce_while(images, {:ok, entry}, fn image, {:ok, current} ->
      case put_image(current, image) do
        {:ok, _} = ok -> {:cont, ok}
        :error -> {:halt, :error}
      end
    end)
  end

  defp put_image(_entry, {_mode, nil}), do: :error

  # Until the first chunk supplies key columns, the cap bounds whole images.
  # Several versions of one row can count separately. Once bound, only keys remain.
  defp put_image(%{pk_raw: nil} = entry, image), do: {:ok, put_key(entry, image)}

  defp put_image(%{pk_raw: pk_raw, identity_key: identity_key} = entry, {mode, record}) do
    case {mode, pk_tuple(record, pk_raw), identity_key} do
      {:unchanged_identity, _pk, :unknown} ->
        :error

      {:unchanged_identity, {:ok, pk}, [_ | _]} ->
        put_identity(put_key(entry, pk), record, identity_key)

      {_mode, {:ok, pk}, _identity} ->
        {:ok, put_key(entry, pk)}

      {{:new_image, unchanged}, :error, _identity} ->
        if unchanged_key?(record, pk_raw, unchanged),
          do: {:ok, entry},
          else: put_identity(entry, record, identity_key)

      {_mode, :error, _identity} ->
        put_identity(entry, record, identity_key)
    end
  end

  defp put_key(entry, key), do: %{entry | keys: MapSet.put(entry.keys, key)}

  defp unchanged_key?(record, pk_raw, unchanged) do
    pk_raw
    |> Enum.reject(&Map.has_key?(record, &1))
    |> Enum.all?(&(&1 in unchanged))
  end

  defp put_identity(entry, record, identity_key) do
    case identity_tuple(record, identity_key) do
      {:identity, _} = key -> {:ok, put_key(entry, key)}
      :error -> :error
    end
  end

  defp identity_tuple(record, [_ | _] = columns) do
    case pk_tuple(record, columns) do
      {:ok, key} -> {:identity, key}
      :error -> :error
    end
  end

  defp identity_tuple(_record, _identity), do: :error

  defp pk_tuple(record, columns) do
    columns
    |> Enum.reduce_while([], fn column, values ->
      case Map.fetch(record, column) do
        {:ok, value} when not is_nil(value) -> {:cont, [value | values]}
        _missing -> {:halt, :error}
      end
    end)
    |> case do
      :error -> :error
      values -> {:ok, Enum.reverse(values)}
    end
  end

  @doc "Buffer a chunk awaiting closure. `:at_capacity` when max_pending is reached (caller defers the reader)."
  @spec add_chunk(t(), chunk()) :: {t(), :ok | :at_capacity}
  def add_chunk(%__MODULE__{} = w, chunk) do
    if length(w.pending) >= w.max_pending do
      {w, :at_capacity}
    else
      entry = Map.get(w.tracking, chunk.qualified, tracking_entry())

      with {:ok, bound} <- bind_keys(entry, chunk),
           true <- MapSet.size(bound.keys) <= w.drop_cap do
        tracking = Map.put(w.tracking, chunk.qualified, bound)
        {%{w | tracking: tracking, pending: w.pending ++ [chunk]}, :ok}
      else
        _untrackable_or_breached ->
          {taint_table(w, chunk.qualified), :ok}
      end
    end
  end

  defp bind_keys(%{pk_raw: nil} = entry, chunk) do
    bound = %{
      entry
      | pk_raw: chunk.pk_raw,
        identity_key: Map.get(chunk, :identity_key, :primary_key)
    }

    if chunk.pk_raw == [] or MapSet.size(entry.keys) == 0 do
      {:ok, bound}
    else
      put_images(%{bound | keys: MapSet.new()}, MapSet.to_list(entry.keys))
    end
  end

  defp bind_keys(entry, _chunk), do: {:ok, entry}

  @doc "Advance the frontier from an epoch-tagged wal_end (stale epochs ignored — 85672f1 class)."
  @spec set_frontier(t(), non_neg_integer(), Replicant.lsn()) :: t()
  def set_frontier(%__MODULE__{epoch: e} = w, e, lsn), do: %{w | frontier: max(w.frontier, lsn)}
  def set_frontier(%__MODULE__{} = w, _stale_epoch, _lsn), do: w

  @doc "Advance the frontier from an applied/skipped txn commit LSN (same-process, always current epoch)."
  @spec observe_applied(t(), Replicant.lsn()) :: t()
  def observe_applied(%__MODULE__{} = w, lsn), do: %{w | frontier: max(w.frontier, lsn)}

  @doc """
  Pop the first CLOSED pending chunk (frontier >= hw), drop-filtered. Chunks pop in
  delivery order; a not-yet-closed head blocks later chunks of the same table (PK
  order must be preserved per table) — and since the reader is serial, pending
  chunks are already globally ordered.
  """
  @spec pop_ready(t()) :: {:apply, [Change.t()], chunk(), t()} | {:discard, chunk(), t()} | :none
  def pop_ready(%__MODULE__{pending: [chunk | rest]} = w) when chunk.hw <= w.frontier do
    cond do
      Map.has_key?(w.discarded, chunk.qualified) ->
        # The table was discarded (contention) after this chunk was buffered: drop it, never
        # apply a stale chunk (the reader re-reads on its next window call). The discard already
        # removes the table's pending chunks, so this is a fail-closed backstop, never the norm.
        {:discard, chunk, %{w | pending: rest}}

      chunk.pk_raw == [] and keyless_has_writes?(w, chunk.qualified) ->
        # A PK-less chunk whose table saw a tracked write (e.g. a placeholder write BEFORE this
        # chunk bound pk_raw): the read is stale and CANNOT be drop-filtered (no PK) — dropping it
        # to empty would silently lose the batch (the confirmed data-loss bug). Discard it whole
        # and mark the table needs-re-read so the reader redoes it (spec §6.4).
        {:discard, chunk, taint_table(w, chunk.qualified)}

      true ->
        kept = drop_filter(w, chunk)
        {:apply, kept, chunk, %{w | pending: rest}}
    end
  end

  def pop_ready(%__MODULE__{}), do: :none

  defp keyless_has_writes?(w, qualified) do
    case Map.fetch(w.tracking, qualified) do
      {:ok, %{keys: keys}} -> MapSet.size(keys) > 0
      :error -> false
    end
  end

  defp drop_filter(w, chunk) do
    case Map.fetch(w.tracking, chunk.qualified) do
      {:ok, entry} -> apply_drop_set(chunk, entry)
      :error -> chunk.changes
    end
  end

  defp apply_drop_set(chunk, %{keys: keys, identity_key: identity_key}) do
    if MapSet.size(keys) > 0 do
      chunk.changes
      |> Enum.zip(chunk.pk_canon)
      |> Enum.reject(fn {change, canon} ->
        MapSet.member?(keys, canon) or
          MapSet.member?(keys, identity_tuple(change.record, identity_key))
      end)
      |> Enum.map(fn {change, _canon} -> change end)
    else
      chunk.changes
    end
  end

  @doc "True when the PK tuple is in the table's tracking set (test/inspection helper)."
  @spec tracked?(t(), String.t(), [term()]) :: boolean()
  def tracked?(%__MODULE__{} = w, qualified, pk_tuple) do
    case Map.fetch(w.tracking, qualified) do
      {:ok, %{keys: keys}} -> MapSet.member?(keys, pk_tuple)
      :error -> false
    end
  end

  @doc """
  Conservatively DISCARD a table's pending chunks, RESET its tracking entry, AND
  SIGNAL RE-READ (spec §2/§4/§5/§6.4). Used by the applier when a delivered
  transaction's `changes` is a lazy, single-pass spill-backed `Enumerable` (or is
  otherwise unavailable) and so MUST NOT be enumerated to update the drop-set: the
  table's in-flight chunks are dropped and the reader re-reads from durable progress.

  The tainted table is folded into `w.discarded` — the SAME reader-facing signal the
  keyed drop-cap breach / keyless concurrent-write taint use (`apply_contention/3`) —
  so the reader's next `open`/`deliver`/barrier for it returns `{:error,
  :table_discarded}` and re-reads. Without this signal the reader would never learn
  its chunks were dropped: its bound would advance, a later chunk would persist a
  bound PAST the discarded chunks, and the discarded chunks' untouched rows would be
  LOST (the confirmed data-loss hole). Convergence-safe (discard-and-re-read — never
  data loss, never a chunk whose drop-set is now unknowable). A no-op for a table that
  is not being tracked (no chunks to drop, nothing to re-read).
  """
  @spec taint_table(t(), String.t()) :: t()
  def taint_table(%__MODULE__{} = w, qualified) do
    if Map.has_key?(w.tracking, qualified) do
      {w, _discarded} = apply_contention(w, w.tracking, [qualified])
      w
    else
      w
    end
  end

  @doc "Reconnect re-seed (spec §4): discard ALL pending chunks + tracking, adopt the new epoch."
  @spec reset(t(), non_neg_integer()) :: t()
  def reset(%__MODULE__{} = w, new_epoch),
    do: %{w | epoch: new_epoch, tracking: %{}, pending: [], frontier: 0, discarded: %{}}
end
