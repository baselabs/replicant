# SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC
#
# SPDX-License-Identifier: MIT

defmodule Replicant.Test.SilentProxy do
  @moduledoc false
  use GenServer

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts)
  def port(pid), do: GenServer.call(pid, :port)
  def blackhole(pid), do: GenServer.call(pid, :blackhole)
  def release(pid), do: GenServer.call(pid, :release)

  @impl true
  def init(opts) do
    {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}])
    {:ok, {_, port}} = :inet.sockname(listener)
    owner = self()
    spawn_link(fn -> accept(listener, owner) end)

    {:ok, %{port: port, upstream: {opts[:hostname], opts[:port]}, peers: %{}, held: %{}}}
  end

  @impl true
  def handle_call(:port, _, state), do: {:reply, state.port, state}

  def handle_call(:blackhole, _, %{peers: peers, held: held} = state)
      when map_size(peers) == 2 and map_size(held) == 0 do
    # Keep both halves open while dropping bytes in both directions. Closing the
    # old client socket must leave its server peer holding the replication slot.
    {:reply, :ok, %{state | peers: %{}, held: peers}}
  end

  def handle_call(:release, _, state) do
    held =
      Map.reject(state.held, fn
        {socket, {:server, _client}} ->
          :gen_tcp.close(socket)
          true

        {_socket, {:client, _server}} ->
          false
      end)

    {:reply, :ok, %{state | held: held}}
  end

  @impl true
  def handle_info({:accepted, client, <<_length::32, 1234::16, 5678::16>>}, %{held: held} = state)
      when map_size(held) > 0 do
    # Postgrex sends CancelRequest on a separate TCP connection before closing
    # the old socket. It must disappear with the blackholed stream, or it
    # releases the real slot before the replacement session can observe it.
    :gen_tcp.close(client)
    {:noreply, state}
  end

  def handle_info({:accepted, client, header}, %{upstream: {host, port}} = state) do
    {:ok, server} =
      :gen_tcp.connect(String.to_charlist(host), port, [:binary, active: false], 2_000)

    :ok = :gen_tcp.send(server, header)
    :ok = :inet.setopts(client, active: :once)
    :ok = :inet.setopts(server, active: :once)

    peers =
      state.peers
      |> Map.put(client, {:client, server})
      |> Map.put(server, {:server, client})

    {:noreply, %{state | peers: peers}}
  end

  def handle_info({:tcp, socket, bytes}, state) do
    case Map.fetch(state.peers, socket) do
      {:ok, {_side, peer}} ->
        case :gen_tcp.send(peer, bytes) do
          :ok -> rearm(socket, state)
          {:error, _reason} -> closed(socket, state)
        end

      :error ->
        if Map.has_key?(state.held, socket), do: rearm(socket, state), else: {:noreply, state}
    end
  end

  def handle_info({:tcp_closed, socket}, state), do: closed(socket, state)
  def handle_info({:tcp_error, socket, _reason}, state), do: closed(socket, state)

  defp rearm(socket, state) do
    case :inet.setopts(socket, active: :once) do
      :ok -> {:noreply, state}
      {:error, _reason} -> closed(socket, state)
    end
  end

  defp closed(socket, state) do
    :gen_tcp.close(socket)
    {entry, peers} = Map.pop(state.peers, socket)

    peers =
      case entry do
        {_side, peer} ->
          :gen_tcp.close(peer)
          Map.delete(peers, peer)

        nil ->
          peers
      end

    {:noreply, %{state | peers: peers, held: Map.delete(state.held, socket)}}
  end

  # The acceptor owns each client until handoff. The GenServer then owns both
  # sockets for every connection, including quarantined halves. On shutdown
  # its listener and peers close automatically, unblocking the linked acceptor.
  defp accept(listener, owner) do
    case :gen_tcp.accept(listener) do
      {:ok, client} ->
        handoff(client, owner)
        accept(listener, owner)

      {:error, :closed} ->
        :ok
    end
  end

  defp handoff(client, owner) do
    # Read the startup length and request code even if TCP splits the header.
    with {:ok, header} <- :gen_tcp.recv(client, 8, 2_000),
         :ok <- :gen_tcp.controlling_process(client, owner) do
      send(owner, {:accepted, client, header})
    else
      {:error, _reason} -> :gen_tcp.close(client)
    end
  end
end
