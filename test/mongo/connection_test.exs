defmodule Mongo.ConnectionTest do
  use MongoTest.Case, async: true
  alias Mongo

  import ExUnit.CaptureLog

  setup_all do
    assert {:ok, top} = Mongo.start_link(hostname: "localhost", database: "mongodb_test")

    cmd = [
      dropUser: "mongodb_user"
    ]

    Mongo.issue_command(top, cmd, :write, [])

    cmd = [
      dropUser: "mongodb_user2"
    ]

    Mongo.issue_command(top, cmd, :write, [])

    cmd = [
      dropUser: "mongodb_admin_user"
    ]

    Mongo.issue_command(top, cmd, :write, database: "admin_test")

    cmd = [
      createUser: "mongodb_user",
      pwd: "mongodb_user",
      roles: []
    ]

    assert {:ok, _} = Mongo.issue_command(top, cmd, :write, [])

    cmd = [
      createUser: "mongodb_user2",
      pwd: "mongodb_admin_user",
      roles: []
    ]

    assert {:ok, _} = Mongo.issue_command(top, cmd, :write, [])

    cmd = [
      createUser: "mongodb_admin_user",
      pwd: "mongodb_admin_user",
      roles: [
        %{role: "readWrite", db: "mongodb_test"},
        %{role: "read", db: "mongodb_test2"}
      ]
    ]

    assert {:ok, _} = Mongo.issue_command(top, cmd, :write, database: "admin_test")
  end

  defp connect do
    assert {:ok, pid} = Mongo.start_link(hostname: "localhost", database: "mongodb_test")
    pid
  end

  defp connect_auth do
    assert {:ok, pid} = Mongo.start_link(hostname: "localhost", database: "mongodb_test", username: "mongodb_user", password: "mongodb_user")
    pid
  end

  defp connect_auth_on_db do
    assert {:ok, pid} = Mongo.start_link(hostname: "localhost", database: "mongodb_test", username: "mongodb_admin_user", password: "mongodb_admin_user", auth_source: "admin_test")
    pid
  end

  defp connect_ssl do
    assert {:ok, pid} = Mongo.start_link(hostname: "localhost", database: "mongodb_test", ssl: true, ssl_opts: [ciphers: [~c"AES256-GCM-SHA384"], versions: [:"tlsv1.2"]])
    pid
  end

  defp connect_socket_dir do
    assert {:ok, pid} = Mongo.start_link(socket_dir: "/tmp", database: "mongodb_test")
    pid
  end

  defp connect_socket do
    assert {:ok, pid} = Mongo.start_link(socket: "/tmp/mongodb-27017.sock", database: "mongodb_test")
    pid
  end

  @tag :socket
  test "connect socket_dir" do
    pid = connect_socket_dir()
    assert {:ok, %{"ok" => 1.0}} = Mongo.ping(pid)
  end

  @tag :socket
  test "connect socket" do
    pid = connect_socket()
    assert {:ok, %{"ok" => 1.0}} = Mongo.ping(pid)
  end

  test "connect and ping" do
    pid = connect()
    assert {:ok, %{"ok" => 1.0}} = Mongo.ping(pid)
  end

  @tag :ssl
  test "ssl" do
    pid = connect_ssl()
    assert {:ok, %{"ok" => 1.0}} = Mongo.ping(pid)
  end

  test "auth" do
    pid = connect_auth()
    assert {:ok, %{"ok" => 1.0}} = Mongo.ping(pid)
  end

  test "auth on db" do
    pid = connect_auth_on_db()
    assert {:ok, %{"ok" => 1.0}} = Mongo.ping(pid)
  end

  test "auth wrong" do
    Process.flag(:trap_exit, true)

    opts = [hostname: "localhost", database: "mongodb_test", username: "mongodb_user", password: "wrong", backoff_type: :stop]

    assert capture_log(fn ->
             {:ok, pid} = Mongo.start_link(opts)
             assert_receive {:EXIT, ^pid, :killed}, 5000
           end)
  end

  test "auth wrong on db" do
    Process.flag(:trap_exit, true)

    opts = [hostname: "localhost", database: "mongodb_test", username: "mongodb_admin_user", password: "wrong", backoff_type: :stop, auth_source: "admin_test"]

    assert capture_log(fn ->
             {:ok, pid} = Mongo.start_link(opts)
             assert_receive {:EXIT, ^pid, :killed}, 5000
           end) =~ "(Mongo.Error) auth failed for user mongodb_admin_user"
  end

  test "insert_one flags" do
    pid = connect_auth()
    coll = unique_collection()

    assert {:ok, _} = Mongo.insert_one(pid, coll, %{foo: 42}, continue_on_error: true)
  end

  def find(pid, coll, query, _select, opts) do
    Mongo.find(pid, coll, query, opts) |> Enum.to_list() |> Enum.map(fn m -> Map.pop(m, "_id") |> elem(1) end)
  end

  test "find" do
    pid = connect_auth()
    coll = unique_collection()
    Mongo.delete_many(pid, coll, %{})

    assert {:ok, _} = Mongo.insert_one(pid, coll, %{foo: 42}, [])
    assert {:ok, _} = Mongo.insert_one(pid, coll, %{foo: 43}, [])

    assert [%{"foo" => 42}, %{"foo" => 43}] = find(pid, coll, %{}, nil, [])
    assert [%{"foo" => 43}] = find(pid, coll, %{}, nil, skip: 1)
  end

  test "big response" do
    pid = connect_auth()
    coll = unique_collection()
    size = 1024 * 1024
    binary = <<0::size(size)>>

    Mongo.delete_many(pid, coll, %{})

    Enum.each(1..10, fn _ ->
      Mongo.insert_one(pid, coll, %{data: binary}, w: 0)
    end)

    assert 10 = find(pid, coll, %{}, nil, batch_size: 100) |> Enum.count()
  end

  test "a failed command does not change the database of its connection" do
    assert {:ok, pid} = Mongo.start_link(hostname: "localhost", database: "mongodb_test", pool_size: 1)
    coll = unique_collection()
    Mongo.delete_many(pid, coll, %{})
    Mongo.delete_many(pid, coll, %{}, database: "mongodb_test2")

    assert capture_log(fn ->
             assert {:error, %Mongo.Error{message: "invalid document: {1, 2}"}} = Mongo.insert_one(pid, coll, %{foo: {1, 2}}, database: "mongodb_test2")
           end) =~ "invalid document"

    assert {:ok, _} = Mongo.insert_one(pid, coll, %{foo: 42})
    assert {:ok, %{"db" => "mongodb_test"}} = Mongo.command(pid, dbStats: 1)

    assert [%{"foo" => 42}] = find(pid, coll, %{}, nil, [])
    assert [] = find(pid, coll, %{}, nil, database: "mongodb_test2")
  end

  test "a failed command does not change the timeout of its connection" do
    assert {:ok, pid} = Mongo.start_link(hostname: "localhost", database: "mongodb_test", pool_size: 1)
    coll = unique_collection()
    Mongo.delete_many(pid, coll, %{})
    assert {:ok, _} = Mongo.insert_one(pid, coll, %{foo: 42})

    assert capture_log(fn ->
             assert {:error, %Mongo.Error{message: "invalid document: {1, 2}"}} = Mongo.find_one(pid, coll, %{foo: {1, 2}}, timeout: 100)
           end) =~ "invalid document"

    assert %{"foo" => 42} = Mongo.find_one(pid, coll, %{"$where" => "sleep(500) || true"})
  end

  test "the server knows the name of the application" do
    long_name = String.duplicate("ä", 100)

    for {opts, name} <- [
          {[appname: "my-app"], "my-app"},
          ## the server accepts up to 128 bytes
          {[appname: long_name], String.duplicate("ä", 64)}
        ] do
      assert {:ok, top} = Mongo.start_link(Keyword.merge([hostname: "localhost", database: "mongodb_test"], opts))
      pipeline = [%{"$currentOp" => %{allUsers: true, idleConnections: true}}, %{"$match" => %{"appName" => name}}]
      assert {:ok, %{"cursor" => %{"firstBatch" => [_ | _]}}} = Mongo.admin_command(top, aggregate: 1, pipeline: pipeline, cursor: %{})
      GenServer.stop(top)
    end
  end
end
