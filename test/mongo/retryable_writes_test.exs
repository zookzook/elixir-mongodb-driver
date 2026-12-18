defmodule Mongo.RetryableWritesTest do
  use CollectionCase

  alias Mongo.Error

  @tag :rs_required
  test "retryable writes: insert one", %{pid: top, catcher: catcher} do
    coll = unique_collection()

    assert {:ok, _} = Mongo.insert_one(top, coll, %{"name" => "Waldo"})

    cmd = retry_once("insert")
    assert {:ok, _} = Mongo.admin_command(top, cmd)
    assert {:ok, _} = Mongo.insert_one(top, coll, %{"name" => "Greta"})

    assert [:insert | _] = EventCatcher.retry_write_events(catcher) |> Enum.map(fn event -> event.command_name end)
    assert Mongo.count!(top, coll, %{}) == 2
  end

  @tag :rs_required
  test "retryable writes: delete one", %{pid: top, catcher: catcher} do
    coll = unique_collection()

    Mongo.insert_one(top, coll, %{"name" => "Waldo"})

    cmd = retry_once("delete")
    assert {:ok, _} = Mongo.admin_command(top, cmd)
    assert {:ok, _} = Mongo.delete_one(top, coll, %{"name" => "Waldo"})

    assert [:delete | _] = EventCatcher.retry_write_events(catcher) |> Enum.map(fn event -> event.command_name end)
    assert Mongo.count!(top, coll, %{}) == 0
  end

  test "retryable writes: replace one", %{pid: top} do
    coll = unique_collection()

    assert {:ok, %Mongo.InsertOneResult{acknowledged: true, inserted_id: 42}} = Mongo.insert_one(top, coll, %{"_id" => 42, "name" => "Waldo"}, retryable_writes: true)
    assert %{"_id" => 42, "name" => "Waldo"} = Mongo.find_one(top, coll, %{"_id" => 42})
    assert {:ok, %Mongo.UpdateResult{acknowledged: true, matched_count: 1, modified_count: 1}} = Mongo.replace_one(top, coll, %{"_id" => 42}, %{"_id" => 42, "name" => "Greta"}, retryable_writes: true)
    assert %{"_id" => 42, "name" => "Greta"} = Mongo.find_one(top, coll, %{"_id" => 42})
    assert {:ok, %Mongo.UpdateResult{acknowledged: true, matched_count: 1, modified_count: 1}} = Mongo.replace_one(top, coll, %{"_id" => 42}, %{"_id" => 42, "name" => "Merlin"}, retryable_writes: true)
    assert %{"_id" => 42, "name" => "Merlin"} = Mongo.find_one(top, coll, %{"_id" => 42})
  end

  @tag :rs_required
  test "retryable writes disabled does not retry", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    assert {:ok, _} = Mongo.admin_command(top, retry_once("insert"))

    assert {:error, %Error{code: 6, retryable_writes: true}} =
             Mongo.insert_one(top, coll, %{"name" => "Waldo"}, retryable_writes: false)

    assert [] = EventCatcher.retry_write_events(catcher)
    assert Mongo.count!(top, coll, %{}) == 0
  end

  test "consecutive writes in a session with retryable writes are all applied", %{pid: top} do
    coll = unique_collection()
    assert {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 1, "n" => 0})

    {:ok, session} = Mongo.Session.start_session(top, :write, retryable_writes: true)

    for _ <- 1..3 do
      assert {:ok, %Mongo.UpdateResult{modified_count: 1}} = Mongo.update_one(top, coll, %{"_id" => 1}, %{"$inc" => %{"n" => 1}}, session: session)
    end

    for id <- 2..4 do
      assert {:ok, %Mongo.InsertOneResult{inserted_id: ^id}} = Mongo.insert_one(top, coll, %{"_id" => id}, session: session)
    end

    assert {:ok, %Mongo.FindAndModifyResult{value: %{"n" => 3}}} = Mongo.find_one_and_update(top, coll, %{"_id" => 1}, %{"$inc" => %{"n" => 1}}, session: session)

    ## a write after a transaction in the same session
    assert :ok = Mongo.Session.start_transaction(session)
    assert {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 5}, session: session)
    assert :ok = Mongo.Session.commit_transaction(session)
    assert {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 6}, session: session)

    assert :ok = Mongo.Session.end_session(top, session)
    assert %{"n" => 4} = Mongo.find_one(top, coll, %{"_id" => 1})
    assert {:ok, 6} = Mongo.count_documents(top, coll, %{})
  end

  test "commands that are not retryable writes run in a session with retryable writes", %{pid: top} do
    coll = unique_collection()
    assert {:ok, _} = Mongo.insert_many(top, coll, [%{"n" => 0}, %{"n" => 0}, %{"n" => 0}])

    {:ok, session} = Mongo.Session.start_session(top, :write, retryable_writes: true)

    assert %{"n" => 0} = Mongo.find_one(top, coll, %{}, session: session)
    assert {:ok, %Mongo.UpdateResult{modified_count: 3}} = Mongo.update_many(top, coll, %{}, %{"$inc" => %{"n" => 1}}, session: session)
    assert {:ok, %Mongo.UpdateResult{modified_count: 3}} = Mongo.update_many(top, coll, %{}, %{"$inc" => %{"n" => 1}}, session: session)
    assert {:ok, %Mongo.DeleteResult{deleted_count: 1}} = Mongo.delete_one(top, coll, %{"n" => 2}, session: session)
    assert {:ok, %Mongo.DeleteResult{deleted_count: 2}} = Mongo.delete_many(top, coll, %{"n" => 2}, session: session)

    assert :ok = Mongo.Session.end_session(top, session)
    assert {:ok, 0} = Mongo.count_documents(top, coll, %{})
  end

  test "all commands of a bulk write with retryable writes are applied", %{pid: top} do
    coll = unique_collection()

    bulk =
      coll
      |> Mongo.UnorderedBulk.new()
      |> Mongo.UnorderedBulk.insert_one(%{"_id" => 1, "n" => 0})
      |> Mongo.UnorderedBulk.insert_one(%{"_id" => 2, "n" => 0})
      |> Mongo.UnorderedBulk.update_one(%{"_id" => 1}, %{"$set" => %{"n" => 1}})
      |> Mongo.UnorderedBulk.delete_one(%{"_id" => 2})

    assert %Mongo.BulkWriteResult{inserted_count: 2, modified_count: 1, deleted_count: 1} = Mongo.BulkWrite.write(top, bulk, retryable_writes: true)
    assert [%{"_id" => 1, "n" => 1}] = top |> Mongo.find(coll, %{}) |> Enum.to_list()

    bulk =
      coll
      |> Mongo.OrderedBulk.new()
      |> Mongo.OrderedBulk.insert_one(%{"_id" => 3, "n" => 0})
      |> Mongo.OrderedBulk.update_one(%{"_id" => 3}, %{"$set" => %{"n" => 1}})
      |> Mongo.OrderedBulk.insert_one(%{"_id" => 4, "n" => 0})
      |> Mongo.OrderedBulk.delete_one(%{"_id" => 1})

    assert %Mongo.BulkWriteResult{inserted_count: 2, modified_count: 1, deleted_count: 1} = Mongo.BulkWrite.write(top, bulk, retryable_writes: true)
    assert [%{"_id" => 3, "n" => 1}, %{"_id" => 4, "n" => 0}] = top |> Mongo.find(coll, %{}, sort: %{"_id" => 1}) |> Enum.to_list()
  end

  test "update_many and delete_many with the option retryable_writes", %{pid: top} do
    coll = unique_collection()
    assert {:ok, _} = Mongo.insert_many(top, coll, [%{"n" => 0}, %{"n" => 0}])

    assert {:ok, %Mongo.UpdateResult{modified_count: 2}} = Mongo.update_many(top, coll, %{}, %{"$inc" => %{"n" => 1}}, retryable_writes: true)
    assert {:ok, %Mongo.InsertOneResult{acknowledged: false}} = Mongo.insert_one(top, coll, %{"n" => 1}, w: 0, retryable_writes: true)
    assert {:ok, %Mongo.DeleteResult{deleted_count: 3}} = Mongo.delete_many(top, coll, %{"n" => 1}, w: 1, retryable_writes: true)
  end

  defp retry_once(command) do
    [
      configureFailPoint: "failCommand",
      mode: [times: 1],
      data: [errorCode: 6, failCommands: [command]]
    ]
  end
end
