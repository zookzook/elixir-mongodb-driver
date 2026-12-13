defmodule Mongo.RetryableReadsTest do
  use CollectionCase

  alias Mongo.Error
  alias Mongo.Session

  @tag :rs_required
  test "find_one", %{pid: top, catcher: catcher} do
    coll = unique_collection()

    Mongo.insert_one(top, coll, %{name: "Greta", age: 10})
    Mongo.insert_one(top, coll, %{name: "Tom", age: 13})
    Mongo.insert_one(top, coll, %{name: "Waldo", age: 5})
    Mongo.insert_one(top, coll, %{name: "Oska", age: 3})

    assert {:ok, 4} == Mongo.count(top, coll, %{})

    cmd = [
      configureFailPoint: "failCommand",
      mode: [times: 1],
      data: [errorCode: 6, failCommands: ["find"]]
    ]

    Mongo.admin_command(top, cmd)
    {:error, %Error{code: 6, retryable_reads: true}} = Mongo.find_one(top, coll, %{"name" => "Waldo"})

    Mongo.admin_command(top, cmd)
    assert %{"_id" => _id, "age" => 5, "name" => "Waldo"} = Mongo.find_one(top, coll, %{"name" => "Waldo"}, retryable_reads: true)

    assert [:find | _] = EventCatcher.retryable_read_events(catcher) |> Enum.map(fn event -> event.command_name end)
  end

  @tag :rs_required
  test "find_one in transaction", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    Mongo.insert_one(top, coll, %{name: "Greta", age: 10})
    Mongo.insert_one(top, coll, %{name: "Tom", age: 13})
    Mongo.insert_one(top, coll, %{name: "Waldo", age: 5})
    Mongo.insert_one(top, coll, %{name: "Oska", age: 3})

    assert {:ok, 4} == Mongo.count(top, coll, %{})

    cmd = [
      configureFailPoint: "failCommand",
      mode: [times: 1],
      data: [errorCode: 6, failCommands: ["find"]]
    ]

    {:ok, session} = Session.start_session(top, :read, [])

    Mongo.admin_command(top, cmd)
    {:error, %Error{code: 6, retryable_reads: true}} = Mongo.find_one(top, coll, %{"name" => "Waldo"}, retryable_reads: true, session: session)

    Session.end_session(top, session)

    assert [] = EventCatcher.retryable_read_events(catcher) |> Enum.map(fn event -> event.command_name end)
  end

  @tag :rs_required
  test "count", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    Mongo.insert_one(top, coll, %{name: "Greta", age: 10})
    Mongo.insert_one(top, coll, %{name: "Tom", age: 13})
    Mongo.insert_one(top, coll, %{name: "Waldo", age: 5})
    Mongo.insert_one(top, coll, %{name: "Oska", age: 3})

    assert {:ok, 4} == Mongo.count(top, coll, %{})

    cmd = [
      configureFailPoint: "failCommand",
      mode: [times: 1],
      data: [errorCode: 6, failCommands: ["count"]]
    ]

    Mongo.admin_command(top, cmd)
    {:error, %Error{code: 6, retryable_reads: true}} = Mongo.count(top, coll, %{})

    Mongo.admin_command(top, cmd)
    assert {:ok, 4} == Mongo.count(top, coll, %{}, retryable_reads: true)

    assert [:count | _] = EventCatcher.retryable_read_events(catcher) |> Enum.map(fn event -> event.command_name end)
  end

  @tag :rs_required
  test "find retries the initial command", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    Mongo.insert_one(top, coll, %{name: "Waldo"})

    cmd = [
      configureFailPoint: "failCommand",
      mode: [times: 1],
      data: [errorCode: 6, failCommands: ["find"]]
    ]

    assert {:ok, _} = Mongo.admin_command(top, cmd)

    assert [%{"name" => "Waldo"}] =
             top
             |> Mongo.find(coll, %{}, retryable_reads: true)
             |> Enum.to_list()

    assert [:find] = EventCatcher.retryable_read_events(catcher) |> Enum.map(& &1.command_name)
  end

  @tag :rs_required
  test "getMore is not retried", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    Mongo.insert_many(top, coll, [%{index: 1}, %{index: 2}])

    cmd = [
      configureFailPoint: "failCommand",
      mode: [times: 1],
      data: [errorCode: 6, failCommands: ["getMore"]]
    ]

    assert {:ok, _} = Mongo.admin_command(top, cmd)

    assert_raise Mongo.Error, fn ->
      top
      |> Mongo.find(coll, %{}, batch_size: 1, retryable_reads: true)
      |> Enum.to_list()
    end

    assert [] = EventCatcher.retryable_read_events(catcher)
  end
end
