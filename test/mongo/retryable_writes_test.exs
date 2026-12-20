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

  test "each retryable write has a transaction number of its own", %{pid: top, catcher: catcher} do
    coll = unique_collection()

    assert {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 1, "n" => 0})
    assert {:ok, _} = Mongo.insert_many(top, coll, [%{"_id" => 2}, %{"_id" => 3}])
    assert {:ok, _} = Mongo.update_one(top, coll, %{"_id" => 1}, %{"$inc" => %{"n" => 1}})
    assert {:ok, _} = Mongo.replace_one(top, coll, %{"_id" => 2}, %{"n" => 1})
    assert {:ok, _} = Mongo.find_one_and_update(top, coll, %{"_id" => 1}, %{"$inc" => %{"n" => 1}})
    assert {:ok, _} = Mongo.delete_one(top, coll, %{"_id" => 3})

    ## each of these writes has an implicit session of its own, so a number is compared together with its session
    numbers = catcher |> started_commands(coll) |> Enum.map(fn command -> {command[:lsid], command[:txnNumber]} end)
    assert length(numbers) == 6

    ## a standalone server does not support retryable writes: it is neither a member of a replica set nor a mongos
    hello = Mongo.command!(top, hello: 1)

    case Map.has_key?(hello, "setName") or hello["msg"] == "isdbgrid" do
      true ->
        assert Enum.all?(numbers, fn {_lsid, number} -> match?(%BSON.LongNumber{}, number) end)
        assert Enum.uniq(numbers) == numbers

      false ->
        assert Enum.all?(numbers, fn {_lsid, number} -> number == nil end)
    end
  end

  test "writes that are not retryable have no transaction number", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    assert {:ok, _} = Mongo.insert_many(top, coll, [%{"n" => 0}, %{"n" => 0}], retryable_writes: false)

    assert {:ok, %Mongo.UpdateResult{modified_count: 2}} = Mongo.update_many(top, coll, %{}, %{"$inc" => %{"n" => 1}}, retryable_writes: true)
    assert {:ok, %Mongo.UpdateResult{modified_count: 2}} = Mongo.update(top, coll, [%{"q" => %{}, "u" => %{"$inc" => %{"n" => 1}}, "multi" => true}], [])
    assert {:ok, %Mongo.DeleteResult{deleted_count: 0}} = Mongo.delete_many(top, coll, %{"n" => 7}, retryable_writes: true)
    assert {:ok, %Mongo.InsertOneResult{acknowledged: false}} = Mongo.insert_one(top, coll, %{"n" => 0}, w: 0)

    assert [nil, nil, nil, nil, nil] = catcher |> started_commands(coll) |> Enum.map(fn command -> command[:txnNumber] end)
  end

  test "a command of Mongo.command/3 is sent as it is", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    assert {:ok, %{"n" => 1}} = Mongo.command(top, insert: coll, documents: [%{"n" => 0}])

    assert [nil] = catcher |> started_commands(coll) |> Enum.map(fn command -> command[:txnNumber] end)
  end

  test "retryable writes are switched off with the option of start_link and of the url", %{catcher: catcher} do
    coll = unique_collection()

    for opts <- [[url: "mongodb://127.0.0.1:27017/mongodb_test", retryable_writes: false], [url: "mongodb://127.0.0.1:27017/mongodb_test?retryWrites=false"]] do
      {:ok, top} = Mongo.start_link(opts)
      assert {:ok, _} = Mongo.insert_one(top, coll, %{"n" => 0})
      GenServer.stop(top)
    end

    assert [nil, nil] = catcher |> started_commands(coll) |> Enum.map(fn command -> command[:txnNumber] end)
  end

  @tag :rs_required
  test "a write in a transaction is sent with the number of the transaction", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    assert :ok = Mongo.create(top, coll)

    assert :ok =
             Mongo.transaction(top, fn ->
               {:ok, _} = Mongo.insert_one(top, coll, %{"n" => 1})
               {:ok, _} = Mongo.insert_one(top, coll, %{"n" => 2})
               :ok
             end)

    assert [%{txnNumber: number, autocommit: false}, %{txnNumber: number, autocommit: false}] = catcher |> started_commands(coll) |> Enum.map(&Map.new/1)
    assert {:ok, 2} = Mongo.count_documents(top, coll, %{})
  end

  @tag :rs_required
  test "a retry is sent in the same session with the same transaction number", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    assert {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 1, "n" => 0})

    assert {:ok, _} = Mongo.admin_command(top, retry_once("update"))
    assert {:ok, %Mongo.UpdateResult{modified_count: 1}} = Mongo.update_one(top, coll, %{"_id" => 1}, %{"$inc" => %{"n" => 1}})

    assert [_insert, %{lsid: lsid, txnNumber: %BSON.LongNumber{} = number}, %{lsid: lsid, txnNumber: number}] = catcher |> started_commands(coll) |> Enum.map(&Map.new/1)
    assert [:update] = catcher |> EventCatcher.retry_write_events() |> Enum.map(fn event -> event.command_name end)
    assert %{"n" => 1} = Mongo.find_one(top, coll, %{"_id" => 1})
  end

  @tag :rs_required
  test "a retry in an explicit session is sent with the same transaction number", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    {:ok, session} = Mongo.Session.start_session(top, :write, [])

    assert {:ok, _} = Mongo.admin_command(top, retry_once("insert"))
    assert {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 1}, session: session)
    assert :ok = Mongo.Session.end_session(top, session)

    assert [%{lsid: lsid, txnNumber: %BSON.LongNumber{} = number}, %{lsid: lsid, txnNumber: number}] = catcher |> started_commands(coll) |> Enum.map(&Map.new/1)
  end

  @tag :rs_required
  test "the error of the first attempt is returned if the retry has written nothing", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    fail_retry_of_insert(top, coll, errorCode: 10_107, errorLabels: ["RetryableWriteError", "NoWritesPerformed"])

    assert {:ok, _} = Mongo.admin_command(top, retry_once("insert"))
    assert {:error, %Error{code: 6}} = Mongo.insert_one(top, coll, %{"_id" => 1})

    assert [%{txnNumber: number}, %{txnNumber: number}] = catcher |> started_commands(coll) |> Enum.map(&Map.new/1)
    assert {:ok, 0} = Mongo.count_documents(top, coll, %{})
  end

  @tag :rs_required
  test "the error of the retry is returned if it does not say that nothing was written", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    fail_retry_of_insert(top, coll, errorCode: 10_107, errorLabels: ["RetryableWriteError"])

    assert {:ok, _} = Mongo.admin_command(top, retry_once("insert"))
    assert {:error, %Error{code: 10_107}} = Mongo.insert_one(top, coll, %{"_id" => 1})

    ## a write is sent once more only once
    assert [%{txnNumber: number}, %{txnNumber: number}] = catcher |> started_commands(coll) |> Enum.map(&Map.new/1)
  end

  @tag :rs_required
  test "a write that changes several documents is not sent again", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    assert {:ok, _} = Mongo.insert_many(top, coll, [%{"n" => 0}, %{"n" => 0}])

    assert {:ok, _} = Mongo.admin_command(top, retry_once("update"))
    assert {:error, %Error{code: 6}} = Mongo.update_many(top, coll, %{}, %{"$inc" => %{"n" => 1}})

    assert {:ok, _} = Mongo.admin_command(top, retry_once("delete"))
    assert {:error, %Error{code: 6}} = Mongo.delete_many(top, coll, %{})

    assert [] = EventCatcher.retry_write_events(catcher)
    assert {:ok, 2} = Mongo.count_documents(top, coll, %{"n" => 0})
  end

  @tag :rs_required
  test "a write in a transaction is not sent again", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    assert :ok = Mongo.create(top, coll)
    assert {:ok, _} = Mongo.admin_command(top, retry_once("insert"))

    ## the error has the label TransientTransactionError: the transaction is run again, the write is not retried on its own
    assert {:ok, _} = Mongo.transaction(top, fn -> Mongo.insert_one(top, coll, %{"n" => 1}) end)
    assert [] = EventCatcher.retry_write_events(catcher)
    assert {:ok, 1} = Mongo.count_documents(top, coll, %{})
  end

  ## the write commands of the collection that the driver has sent, oldest first
  defp started_commands(catcher, coll) do
    catcher
    |> EventCatcher.events()
    |> Enum.filter(fn
      %Mongo.Events.CommandStartedEvent{command: [{name, ^coll} | _]} -> name in [:insert, :update, :delete, :findAndModify]
      _other -> false
    end)
    |> Enum.map(fn event -> event.command end)
    |> Enum.reverse()
  end

  ## When the first insert into the collection has failed, the fail point is set again with other data: the retry of the
  ## insert fails with that. The handler runs in the process of the test, between the two attempts.
  defp fail_retry_of_insert(top, coll, data) do
    handler = "retry-#{coll}"

    on_exit(fn ->
      :telemetry.detach(handler)
      Mongo.admin_command(top, configureFailPoint: "failCommand", mode: "off")
    end)

    :telemetry.attach(
      handler,
      [:mongodb_driver, :execution],
      fn _event, _measurements, metadata, _config ->
        if metadata.command == :insert and metadata.collection == coll do
          :telemetry.detach(handler)
          {:ok, _} = Mongo.admin_command(top, configureFailPoint: "failCommand", mode: [times: 1], data: Keyword.put(data, :failCommands, ["insert"]))
        end
      end,
      nil
    )
  end

  defp retry_once(command) do
    [
      configureFailPoint: "failCommand",
      mode: [times: 1],
      data: [errorCode: 6, failCommands: [command]]
    ]
  end
end
