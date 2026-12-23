defmodule Mongo.TopologyDescriptionTest do
  use ExUnit.Case, async: true
  alias Mongo.{ReadPreference, TopologyDescription}
  import Mongo.TopologyTestData

  test "single server selection" do
    single_server = "localhost:27017"

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :secondary})
    ]

    assert {:ok, {^single_server, _}} = TopologyDescription.select_servers(single(), :read, opts)

    assert {:ok, {^single_server, _}} = TopologyDescription.select_servers(single(), :write)

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :nearest})
    ]

    assert {:ok, {^single_server, _}} = TopologyDescription.select_servers(single(), :read, opts)
  end

  test "shared server selection" do
    sharded_server = "localhost:27017"

    assert {:ok, {^sharded_server, []}} = TopologyDescription.select_servers(sharded(), :write, [])

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :primary})
    ]

    assert {:ok, {^sharded_server, []}} = TopologyDescription.select_servers(sharded(), :read, opts)

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :secondary})
    ]

    assert {:ok, {^sharded_server, [{:read_preference, %{mode: :secondary, maxStalenessSeconds: 0}}]}} = TopologyDescription.select_servers(sharded(), :read, opts)

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :primary_preferred})
    ]

    assert {:ok, {^sharded_server, [{:read_preference, %{mode: :primaryPreferred, maxStalenessSeconds: 0}}]}} = TopologyDescription.select_servers(sharded(), :read, opts)

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :secondary_preferred})
    ]

    assert {:ok, {^sharded_server, [{:read_preference, %{mode: :secondaryPreferred, maxStalenessSeconds: 0}}]}} = TopologyDescription.select_servers(sharded(), :read, opts)

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :nearest})
    ]

    assert {:ok, {^sharded_server, [{:read_preference, %{mode: :nearest, maxStalenessSeconds: 0}}]}} = TopologyDescription.select_servers(sharded(), :read, opts)
  end

  test "replica set server selection" do
    all_hosts = ["localhost:27018", "localhost:27019", "localhost:27020"]
    master = "localhost:27018"
    seconardaries = List.delete(all_hosts, master)

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :secondary})
    ]

    {:ok, {server, _}} = TopologyDescription.select_servers(repl_set_with_master(), :read, opts)

    assert Enum.any?(seconardaries, fn sec -> sec == server end)

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :primary})
    ]

    assert {:ok, {_master, _}} = TopologyDescription.select_servers(repl_set_with_master(), :read, opts)

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :primary_preferred})
    ]

    assert {:ok, {_master, _}} = TopologyDescription.select_servers(repl_set_with_master(), :read, opts)

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :primary_preferred})
    ]

    {:ok, {server, _}} = TopologyDescription.select_servers(repl_set_no_master(), :read, opts)
    assert Enum.any?(seconardaries, fn sec -> sec == server end)

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :nearest})
    ]

    {:ok, {server, _}} = TopologyDescription.select_servers(repl_set_with_master(), :read, opts)
    assert Enum.any?(all_hosts, fn sec -> sec == server end)

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :secondary})
    ]

    {:ok, {server, _}} = TopologyDescription.select_servers(repl_set_no_master(), :read, opts)
    assert Enum.any?(seconardaries, fn sec -> sec == server end)

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :secondary_preferred})
    ]

    {:ok, {server, _}} = TopologyDescription.select_servers(repl_set_with_master(), :read, opts)
    assert Enum.any?(seconardaries, fn sec -> sec == server end)

    assert {:ok, {^master, _}} = TopologyDescription.select_servers(repl_set_only_master(), :read, opts)

    {:ok, {server, _}} = TopologyDescription.select_servers(repl_set_no_master(), :read, opts)
    assert Enum.any?(seconardaries, fn sec -> sec == server end)

    opts = [
      read_preference: ReadPreference.merge_defaults(%{mode: :nearest})
    ]

    {:ok, {server, _}} = TopologyDescription.select_servers(repl_set_no_master(), :read, opts)
    assert Enum.any?(all_hosts, fn sec -> sec == server end)
  end

  test "Set topology type to :single when direct_connection option is true" do
    opts = [
      direct_connection: true
    ]

    assert :single = TopologyDescription.get_type(opts)

    opts = [
      type: :unknown,
      direct_connection: true
    ]

    assert :single = TopologyDescription.get_type(opts)
  end

  test "Set read_preference to :primaryPreferred when topology is single and server is replica set" do
    assert {:ok, {_, opts}} = TopologyDescription.select_servers(single(), :read, [])
    assert nil == Keyword.get(opts, :read_preference)

    assert {:ok, {_, opts}} = TopologyDescription.select_servers(single_with_repl_set(), :read, [])
    assert :primaryPreferred = Keyword.get(opts, :read_preference) |> Map.get(:mode)
  end

  describe "max_staleness_ms" do
    @secondary_a "localhost:27019"
    @secondary_b "localhost:27020"

    test "the lag of the secondary is measured against the primary" do
      ## the clock of the client is 60 seconds ahead, and both secondaries are up to date
      topology =
        repl_set_with_master()
        |> put_dates(%{"localhost:27018" => ~U[2026-01-01 12:00:00Z], @secondary_a => ~U[2026-01-01 12:00:00Z], @secondary_b => ~U[2026-01-01 12:00:00Z]}, ~U[2026-01-01 12:01:00Z])

      assert [@secondary_a, @secondary_b] == selectable(topology, 90_000)

      ## the second one is 80 seconds behind: 80s + 10s heartbeat = 90s
      topology = put_in(topology.servers[@secondary_b].last_write_date, ~U[2026-01-01 11:58:40Z])
      assert [@secondary_a, @secondary_b] == selectable(topology, 90_000)
      assert [@secondary_a] == selectable(topology, 89_999)
    end

    test "without a primary the lag is measured against the newest secondary" do
      ## the newer date has the smaller day: the dates have to be compared as dates
      topology =
        repl_set_no_master()
        |> put_dates(%{@secondary_a => ~U[2026-02-01 00:05:00Z], @secondary_b => ~U[2026-01-31 23:55:00Z]}, ~U[2026-02-01 00:05:01Z])

      assert [@secondary_a] == selectable(topology, 90_000)
    end

    test "secondary_preferred falls back to the primary when the secondaries are stale" do
      topology =
        repl_set_with_master()
        |> put_dates(%{"localhost:27018" => ~U[2026-01-01 12:00:00Z], @secondary_a => ~U[2026-01-01 11:50:00Z], @secondary_b => ~U[2026-01-01 11:50:00Z]}, ~U[2026-01-01 12:00:01Z])

      assert ["localhost:27018"] == selectable(topology, 90_000, :secondary_preferred)
    end

    defp put_dates(topology, last_write_dates, last_update_time) do
      servers =
        Map.new(topology.servers, fn {address, server} ->
          {address, %{server | last_write_date: last_write_dates[address], last_update_time: last_update_time, round_trip_time: 1}}
        end)

      topology |> Map.put(:servers, servers) |> Map.put(:heartbeat_frequency_ms, 10_000)
    end

    defp selectable(topology, max_staleness_ms, mode \\ :secondary) do
      opts = [read_preference: ReadPreference.merge_defaults(%{mode: mode, max_staleness_ms: max_staleness_ms})]

      1..50
      |> Enum.map(fn _ ->
        {:ok, {address, _opts}} = TopologyDescription.select_servers(topology, :read, opts)
        address
      end)
      |> Enum.uniq()
      |> Enum.sort()
    end
  end
end
