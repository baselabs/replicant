# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.Test.CIProgress do
  @moduledoc false
  use GenServer

  @impl true
  def init(_opts), do: {:ok, nil}

  @impl true
  def handle_cast({:test_started, %ExUnit.Test{state: nil, tags: tags}}, state) do
    IO.puts("\nRunning #{Path.relative_to_cwd(tags.file)}:#{tags.line}")
    {:noreply, state}
  end

  def handle_cast(_event, state), do: {:noreply, state}
end
