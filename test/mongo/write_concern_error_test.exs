defmodule Mongo.WriteConcernErrorTest do
  use CollectionCase

  alias Mongo.Events.CommandStartedEvent
  alias Mongo.Session
  alias Mongo.WriteConcernError

  ## A write concern with more nodes than the replica set has: the server applies the write and answers with the
  ## writeConcernError 100 (UnsatisfiableWriteConcern). These tests need a replica set, one node is enough.
  @unsatisfiable [w: 9]

  test "insert_one returns the error with the result, the document is stored", %{pid: top} do
    coll = unique_collection()

    assert {:error, %WriteConcernError{code: 100, code_name: "UnsatisfiableWriteConcern", message: message, error_info: error_info, error_labels: [], result: result}} = Mongo.insert_one(top, coll, %{"_id" => 1}, @unsatisfiable)
    assert is_binary(message)
    assert %{"writeConcern" => %{"w" => 9}} = error_info
    assert %Mongo.InsertOneResult{acknowledged: true, inserted_id: 1} = result
    assert %{"_id" => 1} = Mongo.find_one(top, coll, %{"_id" => 1})
  end

  test "insert_many returns the error with the result, the documents are stored", %{pid: top} do
    coll = unique_collection()

    assert {:error, %WriteConcernError{code: 100, result: %Mongo.InsertManyResult{acknowledged: true, inserted_ids: [1, 2]}}} = Mongo.insert_many(top, coll, [%{"_id" => 1}, %{"_id" => 2}], @unsatisfiable)
    assert {:ok, 2} = Mongo.count_documents(top, coll, %{})
  end

  test "the update functions return the error with the result, the documents are updated", %{pid: top} do
    coll = unique_collection()
    assert {:ok, _} = Mongo.insert_many(top, coll, [%{"_id" => 1, "n" => 0}, %{"_id" => 2, "n" => 0}])

    assert {:error, %WriteConcernError{code: 100, result: %Mongo.UpdateResult{acknowledged: true, matched_count: 1, modified_count: 1, upserted_ids: []}}} =
             Mongo.update_one(top, coll, %{"_id" => 1}, %{"$inc" => %{"n" => 1}}, @unsatisfiable)

    assert {:error, %WriteConcernError{code: 100, result: %Mongo.UpdateResult{matched_count: 2, modified_count: 2}}} = Mongo.update_many(top, coll, %{}, %{"$inc" => %{"n" => 1}}, @unsatisfiable)
    assert {:error, %WriteConcernError{code: 100, result: %Mongo.UpdateResult{matched_count: 1, modified_count: 1}}} = Mongo.replace_one(top, coll, %{"_id" => 2}, %{"n" => 7}, @unsatisfiable)

    assert {:error, %WriteConcernError{code: 100, result: %Mongo.UpdateResult{upserted_ids: [3]}}} =
             Mongo.update_one(top, coll, %{"_id" => 3}, %{"$set" => %{"n" => 3}}, [upsert: true] ++ @unsatisfiable)

    assert {:error, %WriteConcernError{code: 100, result: %Mongo.UpdateResult{matched_count: 1, modified_count: 1}}} =
             Mongo.update(top, coll, [%{"q" => %{"_id" => 1}, "u" => %{"$inc" => %{"n" => 1}}}], @unsatisfiable)

    assert [%{"_id" => 1, "n" => 3}, %{"_id" => 2, "n" => 7}, %{"_id" => 3, "n" => 3}] = top |> Mongo.find(coll, %{}, sort: %{"_id" => 1}) |> Enum.to_list()
  end

  test "the delete functions return the error with the result, the documents are deleted", %{pid: top} do
    coll = unique_collection()
    assert {:ok, _} = Mongo.insert_many(top, coll, [%{"_id" => 1}, %{"_id" => 2}, %{"_id" => 3}])

    assert {:error, %WriteConcernError{code: 100, result: %Mongo.DeleteResult{acknowledged: true, deleted_count: 1}}} = Mongo.delete_one(top, coll, %{"_id" => 1}, @unsatisfiable)
    assert {:error, %WriteConcernError{code: 100, result: %Mongo.DeleteResult{acknowledged: true, deleted_count: 2}}} = Mongo.delete_many(top, coll, %{}, @unsatisfiable)
    assert {:ok, 0} = Mongo.count_documents(top, coll, %{})
  end

  test "the find_one_and functions return the error with the result, the document is changed", %{pid: top} do
    coll = unique_collection()
    assert {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 1, "n" => 0})

    assert {:error, %WriteConcernError{code: 100, result: %Mongo.FindAndModifyResult{value: %{"n" => 0}, matched_count: 1, updated_existing: true}}} =
             Mongo.find_one_and_update(top, coll, %{"_id" => 1}, %{"$inc" => %{"n" => 1}}, @unsatisfiable)

    assert {:error, %WriteConcernError{code: 100, result: %Mongo.FindAndModifyResult{value: %{"n" => 1}, matched_count: 1}}} = Mongo.find_one_and_replace(top, coll, %{"_id" => 1}, %{"n" => 5}, @unsatisfiable)
    assert {:error, %WriteConcernError{code: 100, result: %{"_id" => 1, "n" => 5}}} = Mongo.find_one_and_delete(top, coll, %{"_id" => 1}, @unsatisfiable)
    assert {:ok, 0} = Mongo.count_documents(top, coll, %{})
  end

  test "the functions with ! raise the error", %{pid: top} do
    coll = unique_collection()

    error = assert_raise WriteConcernError, fn -> Mongo.insert_one!(top, coll, %{"_id" => 1}, @unsatisfiable) end
    assert %WriteConcernError{code: 100, result: %Mongo.InsertOneResult{inserted_id: 1}} = error
    assert Exception.message(error) =~ "write concern error"

    assert_raise WriteConcernError, fn -> Mongo.insert_many!(top, coll, [%{"_id" => 2}], @unsatisfiable) end
    assert_raise WriteConcernError, fn -> Mongo.update_one!(top, coll, %{"_id" => 1}, %{"$set" => %{"n" => 1}}, @unsatisfiable) end
    assert_raise WriteConcernError, fn -> Mongo.update_many!(top, coll, %{}, %{"$set" => %{"n" => 2}}, @unsatisfiable) end
    assert_raise WriteConcernError, fn -> Mongo.replace_one!(top, coll, %{"_id" => 1}, %{"n" => 3}, @unsatisfiable) end
    assert_raise WriteConcernError, fn -> Mongo.delete_one!(top, coll, %{"_id" => 1}, @unsatisfiable) end
    assert_raise WriteConcernError, fn -> Mongo.delete_many!(top, coll, %{}, @unsatisfiable) end
    assert {:ok, 0} = Mongo.count_documents(top, coll, %{})
  end

  test "a write with a satisfied write concern and an unacknowledged write return the result", %{pid: top} do
    coll = unique_collection()

    assert {:ok, %Mongo.InsertOneResult{acknowledged: true, inserted_id: 1}} = Mongo.insert_one(top, coll, %{"_id" => 1}, w: 1)
    assert {:ok, %Mongo.InsertOneResult{acknowledged: true, inserted_id: 2}} = Mongo.insert_one(top, coll, %{"_id" => 2}, w: "majority")
    assert {:ok, %Mongo.InsertOneResult{acknowledged: false}} = Mongo.insert_one(top, coll, %{"_id" => 3}, w: 0)
  end

  test "a write that changes nothing returns the error with its result", %{pid: top} do
    coll = unique_collection()
    assert {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 1})

    assert {:error, %WriteConcernError{code: 100, result: %Mongo.UpdateResult{matched_count: 0, modified_count: 0}}} = Mongo.update_one(top, coll, %{"_id" => 2}, %{"$set" => %{"n" => 1}}, @unsatisfiable)
    assert {:error, %WriteConcernError{code: 100, result: %Mongo.DeleteResult{deleted_count: 0}}} = Mongo.delete_one(top, coll, %{"_id" => 2}, @unsatisfiable)
    assert {:error, %WriteConcernError{code: 100, result: nil}} = Mongo.find_one_and_delete(top, coll, %{"_id" => 2}, @unsatisfiable)
  end

  test "a write in a transaction has no write concern of its own", %{pid: top} do
    coll = unique_collection()
    assert :ok = Mongo.create(top, coll)

    assert {:ok, %Mongo.InsertOneResult{inserted_id: 1}} = Mongo.transaction(top, fn -> Mongo.insert_one(top, coll, %{"_id" => 1}, @unsatisfiable) end)
    assert {:ok, 1} = Mongo.count_documents(top, coll, %{})
  end

  test "Mongo.Error.has_label/2 knows the labels of the error" do
    error = %WriteConcernError{code: 91, error_labels: ["RetryableWriteError"]}

    assert Mongo.Error.has_label(error, "RetryableWriteError")
    refute Mongo.Error.has_label(error, "TransientTransactionError")
  end

  test "the write error is returned if the server reports both errors", %{pid: top} do
    coll = unique_collection()
    assert {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 1})

    assert {:ok, %{"writeErrors" => [_error], "writeConcernError" => %{"code" => 100}}} = Mongo.command(top, insert: coll, documents: [%{"_id" => 1}], writeConcern: %{w: 9})
    assert {:error, %Mongo.WriteError{write_errors: [%{"code" => 11_000}]}} = Mongo.insert_one(top, coll, %{"_id" => 1}, @unsatisfiable)
  end

  test "an ordered bulk write collects the error of each command and goes on", %{pid: top} do
    coll = unique_collection()

    bulk =
      coll
      |> Mongo.OrderedBulk.new()
      |> Mongo.OrderedBulk.insert_one(%{"_id" => 1, "n" => 0})
      |> Mongo.OrderedBulk.insert_one(%{"_id" => 2, "n" => 0})
      |> Mongo.OrderedBulk.update_one(%{"_id" => 1}, %{"$inc" => %{"n" => 1}})
      |> Mongo.OrderedBulk.delete_one(%{"_id" => 2})
      |> Mongo.OrderedBulk.insert_one(%{"_id" => 3, "n" => 0})

    assert %Mongo.BulkWriteResult{acknowledged: true, errors: [], write_concern_errors: errors, inserted_count: 3, inserted_ids: [1, 2, 3], matched_count: 1, modified_count: 1, deleted_count: 1} = Mongo.BulkWrite.write(top, bulk, @unsatisfiable)
    assert [%WriteConcernError{code: 100, code_name: "UnsatisfiableWriteConcern", error_labels: [], result: nil}, %WriteConcernError{code: 100}, %WriteConcernError{code: 100}, %WriteConcernError{code: 100}] = errors
    assert [%{"_id" => 1, "n" => 1}, %{"_id" => 3, "n" => 0}] = top |> Mongo.find(coll, %{}, sort: %{"_id" => 1}) |> Enum.to_list()
  end

  test "an unordered bulk write collects the error of each command and goes on", %{pid: top} do
    coll = unique_collection()
    assert {:ok, _} = Mongo.insert_many(top, coll, [%{"_id" => 1, "n" => 0}, %{"_id" => 2, "n" => 0}])

    bulk =
      coll
      |> Mongo.UnorderedBulk.new()
      |> Mongo.UnorderedBulk.insert_one(%{"_id" => 3, "n" => 0})
      |> Mongo.UnorderedBulk.update_one(%{"_id" => 1}, %{"$inc" => %{"n" => 1}})
      |> Mongo.UnorderedBulk.update_one(%{"_id" => 4}, %{"$set" => %{"n" => 0}}, upsert: true)
      |> Mongo.UnorderedBulk.delete_one(%{"_id" => 2})

    assert %Mongo.BulkWriteResult{errors: [], write_concern_errors: errors, inserted_count: 1, inserted_ids: [3], matched_count: 1, modified_count: 1, upserted_count: 1, upserted_ids: [4], deleted_count: 1} =
             Mongo.BulkWrite.write(top, bulk, @unsatisfiable)

    assert [%WriteConcernError{code: 100}, %WriteConcernError{code: 100}, %WriteConcernError{code: 100}] = errors
    assert [%{"_id" => 1, "n" => 1}, %{"_id" => 3, "n" => 0}, %{"_id" => 4, "n" => 0}] = top |> Mongo.find(coll, %{}, sort: %{"_id" => 1}) |> Enum.to_list()
  end

  test "a bulk write keeps the write errors apart and stops at them as before", %{pid: top} do
    coll = unique_collection()

    bulk =
      coll
      |> Mongo.OrderedBulk.new()
      |> Mongo.OrderedBulk.insert_one(%{"_id" => 1})
      |> Mongo.OrderedBulk.insert_one(%{"_id" => 1})
      |> Mongo.OrderedBulk.delete_one(%{"_id" => 1})

    assert %Mongo.BulkWriteResult{errors: [%{"code" => 11_000}], write_concern_errors: [%WriteConcernError{code: 100}], inserted_count: 1, inserted_ids: [1], deleted_count: 0} = Mongo.BulkWrite.write(top, bulk, @unsatisfiable)
    assert {:ok, 1} = Mongo.count_documents(top, coll, %{})
  end

  test "a bulk write with a satisfied write concern, an unacknowledged one and one in a transaction have no error", %{pid: top} do
    coll = unique_collection()
    bulk = fn id -> coll |> Mongo.UnorderedBulk.new() |> Mongo.UnorderedBulk.insert_one(%{"_id" => id}) end

    assert %Mongo.BulkWriteResult{errors: [], write_concern_errors: [], inserted_count: 1} = Mongo.BulkWrite.write(top, bulk.(1), w: 1)
    assert %Mongo.BulkWriteResult{acknowledged: false, errors: [], write_concern_errors: []} = Mongo.BulkWrite.write(top, bulk.(2), w: 0)
    assert {:ok, %Mongo.BulkWriteResult{errors: [], write_concern_errors: [], inserted_count: 1}} = Mongo.transaction(top, fn -> {:ok, Mongo.BulkWrite.write(top, bulk.(3), @unsatisfiable)} end)
    assert {:ok, 3} = Mongo.count_documents(top, coll, %{})
  end

  test "a stream of bulk writes has the errors in each result", %{pid: top} do
    coll = unique_collection()

    ops = fn ids -> Stream.map(ids, fn i -> Mongo.BulkOps.get_insert_one(%{"_id" => i}) end) end

    for results <- [ops.(1..5) |> Mongo.UnorderedBulk.write(top, coll, 2, @unsatisfiable) |> Enum.to_list(), ops.(6..10) |> Mongo.OrderedBulk.write(top, coll, 2, @unsatisfiable) |> Enum.to_list()] do
      assert 3 == length(results)
      assert Enum.all?(results, fn result -> match?(%Mongo.BulkWriteResult{errors: [], write_concern_errors: [%WriteConcernError{code: 100}]}, result) end)
      assert 5 == results |> Enum.map(& &1.inserted_count) |> Enum.sum()
    end

    assert {:ok, 10} = Mongo.count_documents(top, coll, %{})
  end

  test "create and rename_collection return the error, the collection is created and renamed", %{pid: top} do
    coll = unique_collection()

    assert {:error, %WriteConcernError{code: 100, code_name: "UnsatisfiableWriteConcern", error_labels: [], result: :ok}} = Mongo.create(top, coll, @unsatisfiable)
    assert {:ok, %{"cursor" => %{"firstBatch" => [%{"name" => ^coll}]}}} = Mongo.command(top, listCollections: 1, filter: %{name: coll}, nameOnly: true)
    assert {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 1})

    assert {:error, %WriteConcernError{code: 100, result: :ok}} = Mongo.rename_collection(top, "mongodb_test." <> coll, "mongodb_test." <> coll <> "_renamed", @unsatisfiable)
    assert %{"_id" => 1} = Mongo.find_one(top, coll <> "_renamed", %{})
    assert nil == Mongo.find_one(top, coll, %{})

    assert :ok = Mongo.create(top, coll, w: 1)
    assert :ok = Mongo.rename_collection(top, "mongodb_test." <> coll, "mongodb_test." <> coll <> "_again", w: 1)

    ## the server answers a create of an existing collection with ok if the options are the same
    assert {:error, %WriteConcernError{code: 100, result: :ok}} = Mongo.create(top, coll <> "_again", @unsatisfiable)
    assert {:error, %Mongo.Error{code: 48}} = Mongo.create(top, coll <> "_again", [capped: true, size: 4096] ++ @unsatisfiable)
    assert {:error, %Mongo.Error{code: 48}} = Mongo.rename_collection(top, "mongodb_test." <> coll <> "_again", "mongodb_test." <> coll <> "_renamed", @unsatisfiable)
  end

  test "Mongo.command/3 returns the reply of the server", %{pid: top} do
    coll = unique_collection()

    assert {:ok, %{"n" => 1, "writeConcernError" => %{"code" => 100, "codeName" => "UnsatisfiableWriteConcern"}}} = Mongo.command(top, insert: coll, documents: [%{"_id" => 1}], writeConcern: %{w: 9})
  end

  test "GridFS stores, renames and deletes a file if the write concern is not satisfied", %{pid: top} do
    bucket = Mongo.GridFs.Bucket.new(top, [name: unique_collection(), chunk_size: 16_384] ++ @unsatisfiable)
    chunks = Mongo.GridFs.Bucket.chunks_collection_name(bucket)
    upload_stream = Mongo.GridFs.Upload.open_upload_stream(bucket, "test.txt")

    "./test/data/test.txt" |> File.stream!([], 512) |> Stream.into(upload_stream) |> Stream.run()
    file_id = upload_stream.id

    assert {:error, %WriteConcernError{code: 100}} = Mongo.insert_one(top, unique_collection(), %{"_id" => 1}, @unsatisfiable)
    assert %{"filename" => "test.txt"} = Mongo.GridFs.Bucket.find_one(bucket, file_id)
    assert {:ok, chunk_count} = Mongo.count_documents(top, chunks, %{files_id: file_id})
    assert chunk_count == 4

    assert {:ok, _} = Mongo.GridFs.Bucket.rename(bucket, file_id, "renamed.txt")
    assert %{"filename" => "renamed.txt"} = Mongo.GridFs.Bucket.find_one(bucket, file_id)

    assert {:ok, %Mongo.DeleteResult{deleted_count: ^chunk_count}} = Mongo.GridFs.Bucket.delete(bucket, file_id)
    assert nil == Mongo.GridFs.Bucket.find_one(bucket, file_id)
    assert {:ok, 0} = Mongo.count_documents(top, chunks, %{files_id: file_id})
  end

  @tag :rs_required
  test "the error has the labels of the reply and the write is sent once", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    assert {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 1, "n" => 0})

    fail_with_write_concern_error(top, "update", 11_602, "InterruptedDueToReplStateChange")

    assert {:error, %WriteConcernError{code: 11_602, code_name: "InterruptedDueToReplStateChange", error_labels: ["RetryableWriteError"], result: %Mongo.UpdateResult{modified_count: 1}}} =
             Mongo.update_one(top, coll, %{"_id" => 1}, %{"$inc" => %{"n" => 1}})

    assert %{"n" => 1} = Mongo.find_one(top, coll, %{"_id" => 1})
    assert [] = EventCatcher.retry_write_events(catcher)
  end

  @tag :rs_required
  test "a bulk write has the error of the one command that got it", %{pid: top} do
    coll = unique_collection()

    bulk =
      coll
      |> Mongo.OrderedBulk.new()
      |> Mongo.OrderedBulk.insert_one(%{"_id" => 1, "n" => 0})
      |> Mongo.OrderedBulk.update_one(%{"_id" => 1}, %{"$inc" => %{"n" => 1}})
      |> Mongo.OrderedBulk.delete_one(%{"_id" => 1})

    fail_with_write_concern_error(top, "update", 64, "WriteConcernFailed")

    assert %Mongo.BulkWriteResult{errors: [], write_concern_errors: errors, inserted_count: 1, modified_count: 1, deleted_count: 1} = Mongo.BulkWrite.write(top, bulk)
    assert [%WriteConcernError{code: 64, code_name: "WriteConcernFailed", error_labels: [], result: nil}] = errors
    assert {:ok, 0} = Mongo.count_documents(top, coll, %{})

    ## the errors are in the order of the commands
    fail_with_write_concern_error(top, "update", 64, "WriteConcernFailed")

    assert %Mongo.BulkWriteResult{errors: [], write_concern_errors: [%WriteConcernError{code: 100}, %WriteConcernError{code: 64}, %WriteConcernError{code: 100}]} = Mongo.BulkWrite.write(top, bulk, @unsatisfiable)
  end

  @tag :rs_required
  test "Mongo.Migration takes and releases the lock if the write concern is not satisfied", %{pid: top} do
    Mongo.drop_collection(top, "migrations")
    opts = [topology: top, collection: "migrations"]

    fail_with_write_concern_error(top, "update", 64, "WriteConcernFailed")
    assert :locked == Mongo.Migration.lock(opts)
    assert {:error, :already_locked} == Mongo.Migration.lock(opts)

    fail_with_write_concern_error(top, "update", 64, "WriteConcernFailed")
    assert :unlocked == Mongo.Migration.unlock(opts)
    assert {:error, :not_locked} == Mongo.Migration.unlock(opts)
  end

  test "the commit of a transaction returns the error with the result, the documents are stored", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    assert :ok = Mongo.create(top, coll)

    assert {:error, %WriteConcernError{code: 100, code_name: "UnsatisfiableWriteConcern", error_labels: [], result: [1, 2]}} =
             Mongo.transaction(
               top,
               fn ->
                 {:ok, %{inserted_id: id1}} = Mongo.insert_one(top, coll, %{"_id" => 1})
                 {:ok, %{inserted_id: id2}} = Mongo.insert_one(top, coll, %{"_id" => 2})
                 {:ok, [id1, id2]}
               end,
               @unsatisfiable
             )

    assert {:error, %WriteConcernError{code: 100, result: :ok}} =
             Mongo.transaction(
               top,
               fn ->
                 {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 3})
                 :ok
               end,
               @unsatisfiable
             )

    assert {:ok, 3} = Mongo.count_documents(top, coll, %{})

    ## no retry, because this write concern can never be satisfied, and nothing to abort
    assert [%{w: 9}, %{w: 9}] = commit_write_concerns(catcher)
    assert [] = commands(catcher, :abortTransaction)
  end

  test "a session goes on after a commit with the error", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    assert :ok = Mongo.create(top, coll)

    {:ok, session} = Session.start_session(top, :write, @unsatisfiable)
    assert :ok = Session.start_transaction(session)
    assert {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 1}, session: session)
    assert {:error, %WriteConcernError{code: 100, result: :ok}} = Session.commit_transaction(session)

    ## the transaction is committed: it cannot be aborted, but the commit can be repeated and then needs the majority
    assert :ok = Session.abort_transaction(session)
    assert :ok = Session.commit_transaction(session)
    assert :ok = Session.commit_transaction(session)
    assert [%{w: 9}, %{w: :majority, wtimeout: 10_000}] = commit_write_concerns(catcher)
    assert [] = commands(catcher, :abortTransaction)

    ## the next transaction and the commands after it do not belong to the committed one
    assert :ok = Session.start_transaction(session)
    assert {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 2}, session: session)
    assert {:error, %WriteConcernError{code: 100}} = Session.commit_transaction(session)
    assert {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => 3}, session: session)
    assert :ok = Session.commit_transaction(session)
    assert [_, _, %{w: 9}] = commit_write_concerns(catcher)

    assert :ok = Session.end_session(top, session)
    assert {:ok, 3} = Mongo.count_documents(top, coll, %{})
  end

  @tag :rs_required
  test "the commit of a transaction is repeated until the write concern is satisfied", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    assert :ok = Mongo.create(top, coll)

    fail_with_write_concern_error(top, "commitTransaction", 64, "WriteConcernFailed", times: 2)
    assert {:ok, 1} = insert_in_transaction(top, coll, 1, w: 1)
    assert [%{w: 1}, %{w: :majority, wtimeout: 10_000}, %{w: :majority, wtimeout: 10_000}] = commit_write_concerns(catcher)

    ## the wtimeout of the caller is kept
    fail_with_write_concern_error(top, "commitTransaction", 64, "WriteConcernFailed")
    assert {:ok, 2} = insert_in_transaction(top, coll, 2, w: 2, wtimeout: 500)
    assert [_, _, _, %{w: 2, wtimeout: 500}, %{w: :majority, wtimeout: 500}] = commit_write_concerns(catcher)

    assert {:ok, 2} = Mongo.count_documents(top, coll, %{})
  end

  @tag :rs_required
  test "the commit of a transaction returns the error with the label after the timeout", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    assert :ok = Mongo.create(top, coll)

    fail_with_write_concern_error(top, "commitTransaction", 64, "WriteConcernFailed")
    assert {:error, %WriteConcernError{code: 64, error_labels: ["UnknownTransactionCommitResult"], result: 1} = error} = insert_in_transaction(top, coll, 1, transaction_retry_timeout_s: 0)
    assert Mongo.Error.has_label(error, "UnknownTransactionCommitResult")

    ## the labels of the reply are kept
    fail_with_write_concern_error(top, "commitTransaction", 11_602, "InterruptedDueToReplStateChange")
    assert {:error, %WriteConcernError{code: 11_602, error_labels: labels}} = insert_in_transaction(top, coll, 2, transaction_retry_timeout_s: 0)
    assert ["RetryableWriteError", "UnknownTransactionCommitResult"] = Enum.sort(labels)

    assert {:ok, 2} = Mongo.count_documents(top, coll, %{})
    assert [] = commands(catcher, :abortTransaction)
  end

  @tag :rs_required
  test "the commit of a transaction is not repeated if that does not help or maxTimeMS has expired", %{pid: top, catcher: catcher} do
    coll = unique_collection()
    assert :ok = Mongo.create(top, coll)

    fail_with_write_concern_error(top, "commitTransaction", 79, "UnknownReplWriteConcern")
    assert {:error, %WriteConcernError{code: 79, error_labels: [], result: 1}} = insert_in_transaction(top, coll, 1, w: 1)

    fail_with_write_concern_error(top, "commitTransaction", 50, "MaxTimeMSExpired")
    assert {:error, %WriteConcernError{code: 50, error_labels: ["UnknownTransactionCommitResult"], result: 2}} = insert_in_transaction(top, coll, 2, w: 1)

    assert [%{w: 1}, %{w: 1}] = commit_write_concerns(catcher)
    assert {:ok, 2} = Mongo.count_documents(top, coll, %{})
  end

  @tag :rs_required
  test "the commit of a transaction returns the first error if a retry fails", %{pid: top} do
    coll = unique_collection()
    assert :ok = Mongo.create(top, coll)

    ## the primary has committed the transaction and is not the primary any more
    task = retry_commit_until_changed(top, coll, 1)
    assert {:ok, _} = Mongo.admin_command(top, configureFailPoint: "failCommand", mode: %{times: 1}, data: %{failCommands: ["commitTransaction"], errorCode: 10_107})
    assert {:error, %WriteConcernError{code: 64, error_labels: ["UnknownTransactionCommitResult"], result: 1}} = Task.await(task)

    ## the error of the retry says nothing about the transaction
    task = retry_commit_until_changed(top, coll, 2)
    fail_with_write_concern_error(top, "commitTransaction", 50, "MaxTimeMSExpired")
    assert {:error, %WriteConcernError{code: 64, result: 2}} = Task.await(task)
    assert {:ok, 2} = Mongo.count_documents(top, coll, %{})

    ## the server tells that the transaction is not committed
    task = retry_commit_until_changed(top, coll, 3)
    data = %{failCommands: ["commitTransaction"], errorCode: 251, errorLabels: ["TransientTransactionError"]}
    assert {:ok, _} = Mongo.admin_command(top, configureFailPoint: "failCommand", mode: %{times: 1}, data: data)
    assert {:error, %Mongo.Error{code: 251, error_labels: ["TransientTransactionError"]}} = Task.await(task)
  end

  ## each commit gets a write concern error until the caller changes the fail point
  defp retry_commit_until_changed(top, coll, id) do
    fail_with_write_concern_error(top, "commitTransaction", 64, "WriteConcernFailed", "alwaysOn")
    test = self()

    task =
      Task.async(fn ->
        Mongo.transaction(top, fn ->
          {:ok, _} = Mongo.insert_one(top, coll, %{"_id" => id})
          send(test, :inserted)
          {:ok, id}
        end)
      end)

    assert_receive :inserted, 5_000
    Process.sleep(200)
    task
  end

  defp insert_in_transaction(top, coll, id, opts) do
    Mongo.transaction(
      top,
      fn ->
        with {:ok, %{inserted_id: id}} <- Mongo.insert_one(top, coll, %{"_id" => id}), do: {:ok, id}
      end,
      opts
    )
  end

  defp commit_write_concerns(catcher) do
    catcher |> commands(:commitTransaction) |> Enum.map(fn command -> command[:writeConcern] end)
  end

  ## the commands with that name, the oldest first
  defp commands(catcher, name) do
    for %CommandStartedEvent{command_name: ^name, command: command} <- catcher |> EventCatcher.events() |> Enum.reverse(), do: command
  end

  ## the server applies the next command with that name and adds the writeConcernError to its reply
  defp fail_with_write_concern_error(top, command, code, code_name, mode \\ [times: 1]) do
    on_exit(fn -> Mongo.admin_command(top, configureFailPoint: "failCommand", mode: "off") end)

    assert {:ok, _} =
             Mongo.admin_command(top,
               configureFailPoint: "failCommand",
               mode: mode,
               data: [failCommands: [command], writeConcernError: [code: code, codeName: code_name, errmsg: "injected"]]
             )
  end
end
