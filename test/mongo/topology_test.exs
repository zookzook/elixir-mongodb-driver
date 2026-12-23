defmodule Mongo.TopologyTest do
  # DO NOT MAKE ASYNCHRONOUS
  use ExUnit.Case

  setup_all do
    assert {:ok, pid} = Mongo.TestConnection.connect()
    %{pid: pid}
  end

  @modes [:secondary, :secondary_preferred, :primary, :primary_preferred]

  ## stands for a connection pool or a monitor that needs time to stop
  defmodule SlowToStop do
    @moduledoc false
    use GenServer

    def init(stop_time), do: {:ok, stop_time}
    def handle_cast(_message, stop_time), do: {:noreply, stop_time}
    def terminate(_reason, stop_time), do: Process.sleep(stop_time)
  end

  ## a topology of its own that is stopped with its monitors and pools when the test ends
  defp start_topology() do
    start_supervised!({Mongo, database: "mongodb_test", seeds: ["127.0.0.1:27017"]})
  end

  ## the two messages of a monitor that make the topology stop the connection pool of the server
  for message <- [:disconnect, :connected] do
    test "the topology answers while the connection pool of a server is stopping (#{message})" do
      top = start_topology()
      assert {:ok, _} = Mongo.ping(top)

      ## the pool of one server is replaced by a process that needs two seconds to stop, like a pool with connections
      ## that wait for a server which does not answer
      {:ok, slow_pool} = GenServer.start(SlowToStop, 2_000)
      ref = Process.monitor(slow_pool)
      %{connection_pools: pools, monitors: monitors} = :sys.get_state(top)
      address = pools |> Map.keys() |> hd()
      :sys.replace_state(top, fn state -> put_in(state.connection_pools[address], slow_pool) end)

      case unquote(message) do
        ## the monitor has lost its connection: the topology closes the pool
        :disconnect -> GenServer.cast(top, {:disconnect, :monitor, address, monitors[address]})
        ## the monitor is connected again: the topology starts a new pool and stops the old one
        :connected -> GenServer.cast(top, {:connected, monitors[address]})
      end

      {time, _topology} = :timer.tc(fn -> Mongo.Topology.topology(top) end)
      assert time < 1_000_000
      assert_receive {:DOWN, ^ref, :process, _pid, :normal}, 5_000
    end
  end

  test "the topology answers while the monitor and the connection pool of a removed server are stopping" do
    top = start_topology()
    assert {:ok, _} = Mongo.ping(top)

    ## a server that is no longer a member: the topology still has its monitor and its pool, and both need two seconds to stop
    {:ok, slow_monitor} = GenServer.start(SlowToStop, 2_000)
    {:ok, slow_pool} = GenServer.start(SlowToStop, 2_000)
    refs = [Process.monitor(slow_monitor), Process.monitor(slow_pool)]

    %{topology: %{servers: servers}} =
      :sys.replace_state(top, fn state ->
        state |> put_in([:monitors, "removed:27017"], slow_monitor) |> put_in([:connection_pools, "removed:27017"], slow_pool)
      end)

    ## with the next server description the topology removes the servers that are not members
    [server_description | _] = Map.values(servers)
    GenServer.cast(top, {:server_description, server_description})

    {time, _topology} = :timer.tc(fn -> Mongo.Topology.topology(top) end)
    assert time < 1_000_000
    assert %{monitors: monitors, connection_pools: pools} = :sys.get_state(top)
    refute Map.has_key?(monitors, "removed:27017")
    refute Map.has_key?(pools, "removed:27017")

    for ref <- refs do
      assert_receive {:DOWN, ^ref, :process, _pid, :normal}, 5_000
    end
  end

  @tag :rs_required
  test "replica set selection", %{pid: mongo_pid} do
    for mode <- @modes do
      assert {:ok, %Mongo.InsertOneResult{inserted_id: new_id}} = Mongo.insert_one(mongo_pid, "test", %{topology_test: 1}, w: 3)

      rp = Mongo.ReadPreference.merge_defaults(%{mode: mode})

      assert [%{"_id" => ^new_id, "topology_test" => 1}] =
               mongo_pid
               |> Mongo.find("test", %{_id: new_id}, read_preference: rp, slave_ok: mode in [:secondary, :secondary_preferred])
               |> Enum.to_list()

      assert {:ok, %Mongo.DeleteResult{deleted_count: 1}} = Mongo.delete_one(mongo_pid, "test", %{_id: new_id})
    end
  end

  test "a forced check of a server does not start another series of heartbeats" do
    top = start_topology()
    assert {:ok, _} = Mongo.ping(top)

    %{monitors: %{"127.0.0.1:27017" => monitor}} = Mongo.Topology.get_state(top)
    Mongo.Monitor.set_heartbeat_frequency_ms(monitor, 100)
    for _ <- 1..5, do: Mongo.Monitor.force_check(monitor)
    assert %{heartbeat_frequency_ms: 100} = Mongo.Monitor.get_state(monitor)

    :erlang.trace(monitor, true, [:receive])
    Process.sleep(1_000)
    :erlang.trace(monitor, false, [:receive])

    ## one series has 10 heartbeats per second
    assert count_heartbeats(monitor, 0) in 1..12
  end

  defp count_heartbeats(monitor, n) do
    receive do
      {:trace, ^monitor, :receive, :update} -> count_heartbeats(monitor, n + 1)
      {:trace, ^monitor, :receive, _other} -> count_heartbeats(monitor, n)
    after
      0 -> n
    end
  end
end
