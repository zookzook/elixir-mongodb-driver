defmodule Mongo.ServerDescriptionTest do
  use ExUnit.Case, async: true

  alias Mongo.ServerDescription
  alias Mongo.TopologyDescription

  @hosts ["DB1.example.com:27017", "DB2.example.com:27017"]

  test "a secondary with an uppercase host name stays in the topology" do
    topology =
      TopologyDescription.defaults(%{servers: %{"db1.example.com:27017" => ServerDescription.defaults(%{address: "db1.example.com:27017"})}})
      |> update("db1.example.com:27017", %{"me" => "DB1.example.com:27017", "isWritablePrimary" => true})
      |> update("db2.example.com:27017", %{"me" => "DB2.example.com:27017", "secondary" => true})

    assert %{type: :rs_primary} = topology.servers["db1.example.com:27017"]
    assert %{type: :rs_secondary, me: "db2.example.com:27017"} = topology.servers["db2.example.com:27017"]
  end

  defp update(topology, address, hello) do
    description =
      %{"ok" => 1.0, "setName" => "rs", "hosts" => @hosts, "minWireVersion" => 0, "maxWireVersion" => 25}
      |> Map.merge(hello)
      |> ServerDescription.parse_hello_response()
      |> Map.put(:address, address)

    {_actions, topology} = TopologyDescription.update(topology, description, 1)
    topology
  end
end
