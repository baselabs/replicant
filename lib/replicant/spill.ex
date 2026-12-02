# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.Spill do
  @moduledoc """
  The single `File.*` boundary for consumer disk spill (spec §5/§6). Owns the per-slot spill
  directory (`0700`), the per-top-xid spill file (`0600`), append of length-prefixed
  `:erlang.term_to_binary({subxid, %Change{}})` frames, file discard, and the per-slot startup
  sweep. Every I/O or serialization fault is scrubbed to a value-free
  `{:error, %Replicant.Error{reason: :spill_io_failed}}` here (Critical Rule 1) — no path, frame,
  or row value ever escapes. Spill files are scratch: never fsync'd, deleted on
  commit/abort/reset/halt, and (for a prior abnormal exit) swept per-slot on that slot's next start.
  """
  alias Replicant.{Change, Error}

  @dir_perm 0o700
  @file_perm 0o600

  @type handle :: %{device: :file.io_device(), path: String.t()}

  @doc "Open (create+truncate) the spill file for `top_xid` under `base_dir`/`slot_name` (0700 dir, 0600 file)."
  @spec open(String.t(), String.t(), non_neg_integer()) :: {:ok, handle()} | {:error, Error.t()}
  def open(base_dir, slot_name, top_xid) do
    slot_dir = Path.join(base_dir, slot_name)
    path = Path.join(slot_dir, "#{top_xid}.spill")

    with :ok <- File.mkdir_p(slot_dir),
         :ok <- File.chmod(slot_dir, @dir_perm),
         {:ok, device} <- :file.open(path, [:write, :binary, :raw]) do
      case File.chmod(path, @file_perm) do
        :ok ->
          {:ok, %{device: device, path: path}}

        _ ->
          _ = discard(%{device: device, path: path})
          {:error, %Error{reason: :spill_io_failed}}
      end
    else
      _ -> {:error, %Error{reason: :spill_io_failed}}
    end
  rescue
    _ -> {:error, %Error{reason: :spill_io_failed}}
  end

  @doc "Append one `{subxid, %Change{}}` frame; returns the frame's byte size."
  @spec append(handle(), non_neg_integer(), Change.t()) ::
          {:ok, pos_integer()} | {:error, Error.t()}
  def append(handle, subxid, change), do: append(handle, subxid, change, :infinity)

  @doc false
  @spec append(handle(), non_neg_integer(), Change.t(), non_neg_integer() | :infinity) ::
          {:ok, pos_integer()} | {:exhausted, pos_integer()} | {:error, Error.t()}
  def append(%{device: device}, subxid, %Change{} = change, remaining) do
    bin = :erlang.term_to_binary({subxid, change})
    size = 4 + byte_size(bin)

    cond do
      remaining != :infinity and size > remaining ->
        {:exhausted, size}

      size - 4 > 0xFFFFFFFF ->
        {:error, %Error{reason: :spill_io_failed}}

      true ->
        case :file.write(device, [<<byte_size(bin)::32>>, bin]) do
          :ok -> {:ok, size}
          {:error, _} -> {:error, %Error{reason: :spill_io_failed}}
        end
    end
  rescue
    _ -> {:error, %Error{reason: :spill_io_failed}}
  end

  @doc "Close the device WITHOUT removing the file (the reader re-opens for a single read pass)."
  @spec close(handle()) :: :ok
  def close(%{device: device}) do
    _ = :file.close(device)
    :ok
  end

  @doc "Close the device AND delete the file (commit-after-delivery / abort / reset / halt)."
  @spec discard(handle()) :: :ok | {:error, Error.t()}
  def discard(%{device: device, path: path}) do
    _ = :file.close(device)
    rm(path)
  rescue
    _ -> {:error, %Error{reason: :spill_io_failed}}
  end

  @doc "Delete a spill file at `path` if it exists. Returns a value-free error if it cannot be removed."
  @spec rm(String.t()) :: :ok | {:error, Error.t()}
  def rm(path) when is_binary(path) do
    case File.rm(path) do
      :ok -> :ok
      {:error, :enoent} -> :ok
      {:error, _} -> {:error, %Error{reason: :spill_io_failed}}
    end
  rescue
    _ -> {:error, %Error{reason: :spill_io_failed}}
  end

  @doc """
  Sweep THIS slot's spill subdir on the slot's pipeline start — removes any file a prior abnormal
  exit left (spec §5). Per-slot, NOT global: a global sweep would delete a concurrently-running
  slot's active files. Returns a value-free error if cleanup fails.
  """
  @spec sweep_slot(String.t(), String.t()) :: :ok | {:error, Error.t()}
  def sweep_slot(base_dir, slot_name) do
    case File.rm_rf(Path.join(base_dir, slot_name)) do
      {:ok, _paths} -> :ok
      {:error, _reason, _path} -> {:error, %Error{reason: :spill_io_failed}}
    end
  rescue
    _ -> {:error, %Error{reason: :spill_io_failed}}
  end
end
