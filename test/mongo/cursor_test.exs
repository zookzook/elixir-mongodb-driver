defmodule Mongo.CursorTest do
  use CollectionCase, async: false

  @stream_coll "stream_sessions"

  test "tailable cursors with awaitData", c do
    coll = "tailable_cursors"
    init_docs = Stream.cycle([%{"foo" => 42}]) |> Enum.take(5)
    tail_docs = Stream.cycle([%{"foo" => 10}]) |> Enum.take(10)

    assert :ok = Mongo.create(c.pid, coll, capped: true, size: 1_000_000)
    assert {:ok, _} = Mongo.insert_many(c.pid, coll, init_docs)

    tailing_task =
      Task.async(fn ->
        Mongo.find(c.pid, coll, %{}, tailable: true, await_data: true)
        |> Enum.take(15)
      end)

    Enum.each(tail_docs, fn doc ->
      Process.sleep(100)
      Mongo.insert_one(c.pid, coll, doc)
    end)

    expected_docs = init_docs ++ tail_docs
    assert ^expected_docs = Task.await(tailing_task) |> Enum.map(fn m -> Map.pop(m, "_id") |> elem(1) end)
  end

  test "checking if killCursor is called properly", c do
    coll = "kill_cursors"
    catcher = c.catcher
    ## forcing to get a cursor id
    docs = Stream.cycle([%{foo: 42}]) |> Enum.take(1000)

    assert {:ok, _} = Mongo.insert_many(c.pid, coll, docs)
    assert [%{"foo" => 42}, %{"foo" => 42}] = Mongo.find(c.pid, coll, %{}) |> Enum.take(2) |> Enum.map(fn m -> Map.pop(m, "_id") |> elem(1) end)
    assert [:killCursors | _] = EventCatcher.succeeded_events(catcher) |> Enum.map(fn event -> event.command_name end)
  end

  test "a stream ends its session when it stops early and the cursor is gone on the server", c do
    %Mongo.Stream{session: {:own, session}} = stream = open_stream(c)
    ref = Process.monitor(session)
    kill_cursor_on_server(c, stream)

    ## killCursors answers with cursorsNotFound
    assert [%{"n" => _}] = Enum.take(stream, 1)
    assert_receive {:DOWN, ^ref, :process, ^session, _reason}
  end

  test "a stream ends its session when a getMore fails", c do
    %Mongo.Stream{session: {:own, session}} = stream = open_stream(c)
    ref = Process.monitor(session)
    kill_cursor_on_server(c, stream)

    assert catch_error(Enum.to_list(stream))
    assert_receive {:DOWN, ^ref, :process, ^session, _reason}
  end

  test "a stream raises the error of a failed getMore", c do
    stream = open_stream(c)
    kill_cursor_on_server(c, stream)

    error = assert_raise Mongo.Error, fn -> Enum.to_list(stream) end
    ## CursorNotFound
    assert error.code == 43
  end

  test "a stream with max_time reads more than one batch", c do
    assert 10 = open_stream(c, max_time: 5_000) |> Enum.count()
    assert 10 = Mongo.aggregate(c.pid, @stream_coll, [], batch_size: 2, max_time: 5_000) |> Enum.count()
  end

  test "a tailable cursor with awaitData sends max_time with a getMore", c do
    coll = "tailable_max_time"

    assert :ok = Mongo.create(c.pid, coll, capped: true, size: 1_000_000)
    assert {:ok, _} = Mongo.insert_many(c.pid, coll, Enum.map(1..4, fn n -> %{n: n} end))
    assert [_, _, _, _] = Mongo.find(c.pid, coll, %{}, tailable: true, await_data: true, batch_size: 2, max_time: 500) |> Enum.take(4)

    max_times = for %Mongo.Events.CommandStartedEvent{command_name: :getMore, command: command} <- EventCatcher.events(c.catcher), do: command[:maxTimeMS]
    assert [500 | _] = max_times
  end

  test "a stream leaves an explicit session to its owner", c do
    {:ok, session} = Mongo.Session.start_session(c.pid, :read, [])
    stream = open_stream(c, session: session)
    kill_cursor_on_server(c, stream)

    assert [%{"n" => _}] = Enum.take(stream, 1)
    assert Mongo.Session.alive?(session)
    assert :ok = Mongo.Session.end_session(c.pid, session)
  end

  # issue #35: Crash executing find function without enough permission
  test "matching errors in the next function of the stream api", c do
    assert {:error,
            %Mongo.Error{
              __exception__: true,
              code: 2,
              error_labels: ~c"",
              fail_command: false,
              host: nil,
              message: "unknown operator: $gth",
              resumable: false,
              retryable_reads: false,
              retryable_writes: false,
              not_writable_primary_or_recovering: false
            }} ==
             Mongo.find(c.pid, "test", _id: ["$gth": 1])
  end

  ## a stream whose cursor is still open on the server after the first batch
  defp open_stream(c, opts \\ []) do
    Mongo.delete_many(c.pid, @stream_coll, %{})
    assert {:ok, _} = Mongo.insert_many(c.pid, @stream_coll, Enum.map(1..10, fn n -> %{n: n} end))
    Mongo.find(c.pid, @stream_coll, %{}, Keyword.put(opts, :batch_size, 2))
  end

  ## the server reports the cursor as not found from now on, as it does after a cursor timeout
  defp kill_cursor_on_server(c, %Mongo.Stream{cursor: cursor}) do
    assert {:ok, %{"cursorsKilled" => [^cursor]}} = Mongo.command(c.pid, killCursors: @stream_coll, cursors: [cursor])
  end
end
