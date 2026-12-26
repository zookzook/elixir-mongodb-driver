defmodule Mongo.Auth.X509Test do
  use ExUnit.Case, async: false
  use Patch

  alias Mongo.Auth
  alias Mongo.MongoDBConnection.Utils

  @username "CN=client,O=MongoDB"
  @success %{"ok" => 1.0, "dbname" => "$external", "user" => @username}
  @failure %{"ok" => 0.0, "errmsg" => "Could not find user", "code" => 11, "codeName" => "UserNotFound"}

  test "sends the username" do
    answer(@success)

    assert :ok == Auth.X509.auth({@username, ""}, state())
    assert_received {:command, [authenticate: 1, user: @username, mechanism: "MONGODB-X509"]}
  end

  test "the username is optional" do
    answer(@success)

    assert :ok == Auth.X509.auth({nil, nil}, state())
    assert_received {:command, [authenticate: 1, mechanism: "MONGODB-X509"]}
  end

  test "returns the error of the server" do
    answer(@failure)

    assert {:error, %Mongo.Error{code: 11, message: "X509 auth failed: Could not find user" <> _}} = Auth.X509.auth({@username, ""}, state())
  end

  test "authMechanism=MONGODB-X509 in the connection string selects the mechanism" do
    answer(@success)
    opts = Mongo.UrlParser.parse_url(url: "mongodb://localhost:27017/?authMechanism=MONGODB-X509&tls=true")
    state = Map.put(state(), :auth_mechanism, opts[:auth_mechanism])

    assert {:ok, ^state} = Auth.run(opts, state)
    assert_received {:command, [authenticate: 1, mechanism: "MONGODB-X509"]}
  end

  defp state(), do: %{database: "admin", wire_version: 25}

  defp answer(reply) do
    me = self()

    patch(Utils, :command, fn
      ## a connection that another test has left open sends a `ping` when it is idle
      _id, [ping: 1], _state ->
        {:ok, 0, %{"ok" => 1.0}}

      _id, command, _state ->
        send(me, {:command, command})
        {:ok, 0, reply}
    end)
  end
end
