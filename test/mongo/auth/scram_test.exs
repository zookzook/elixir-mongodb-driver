defmodule Mongo.Auth.SCRAMTest do
  use ExUnit.Case, async: false
  use Patch

  alias Mongo.Auth.SCRAM
  alias Mongo.MongoDBConnection.Utils

  @username "user"
  @password "pencil"
  @salt "0123456789abcdef"
  @iterations 4096
  @state %{database: "admin"}

  for {mechanism, digest} <- [{"SCRAM-SHA-1", :sha}, {"SCRAM-SHA-256", :sha256}] do
    describe "auth/2 with #{mechanism}" do
      setup do
        {:ok, mechanism: unquote(mechanism), digest: unquote(digest)}
      end

      test "ends the conversation when the server skips the empty exchange", context do
        server = start_server(context, skips_empty_exchange: true)

        assert :ok == SCRAM.auth({@username, @password}, @state)
        assert [[hello: 1, saslSupportedMechs: "admin.user"], start, continue] = commands(server)
        assert [saslStart: 1, mechanism: mechanism, payload: _, options: [skipEmptyExchange: true]] = start
        assert mechanism == context.mechanism
        assert [saslContinue: 1, conversationId: 1, payload: %BSON.Binary{binary: "c=biws," <> _}] = continue
      end

      test "sends an empty message when the server does not skip the empty exchange", context do
        server = start_server(context, skips_empty_exchange: false)

        assert :ok == SCRAM.auth({@username, @password}, @state)
        assert [_hello, _start, _continue, empty] = commands(server)
        assert [saslContinue: 1, conversationId: 1, payload: %BSON.Binary{binary: ""}] == empty
      end

      test "returns an error when the password is wrong", context do
        server = start_server(context, skips_empty_exchange: true)

        assert {:error, %Mongo.Error{code: 18, message: "auth failed for user user" <> _}} = SCRAM.auth({@username, "wrong"}, @state)
        assert [_hello, _start, _continue] = commands(server)
      end
    end
  end

  test "the ping of an idle connection is not part of the conversation", context do
    server = start_server(context, skips_empty_exchange: true)

    assert {:ok, _flags, %{"ok" => 1.0}} = Utils.command(-1, [ping: 1], %{connection: {:gen_tcp, nil}, database: "mongodb_test"})
    assert [] == commands(server)
  end

  # Answers the commands like a MongoDB server does, see RFC 5802 and
  # https://github.com/mongodb/specifications/blob/master/source/auth/auth.md
  defp start_server(context, opts) do
    server = start_supervised!({Agent, fn -> %{commands: [], auth_message: nil} end})

    patch(Utils, :command, fn
      ## Utils.command/3 is replaced for all processes, also for the connections that other tests have left open. Such a
      ## connection sends a `ping` when it is idle: that is not part of the conversation, and the connection only needs an ok.
      ## The state of a connection always has `:connection`, the state of these tests has not.
      _id, [ping: 1], %{connection: _connection} ->
        {:ok, 0, %{"ok" => 1.0}}

      _id, command, _state ->
        Agent.get_and_update(server, fn state ->
          {reply, state} = reply(command, state, context, opts)
          {{:ok, 0, reply}, %{state | commands: [command | state.commands]}}
        end)
    end)

    server
  end

  defp commands(server), do: server |> Agent.get(& &1.commands) |> Enum.reverse()

  defp reply([{:hello, 1} | _], state, context, _opts) do
    {%{"ok" => 1.0, "saslSupportedMechs" => [context.mechanism]}, state}
  end

  defp reply([{:saslStart, 1} | _] = command, state, _context, _opts) do
    "n,," <> client_first = command[:payload].binary
    [_username, "r=" <> client_nonce] = String.split(client_first, ",")
    server_first = "r=#{client_nonce}server,s=#{Base.encode64(@salt)},i=#{@iterations}"

    {sasl_reply(server_first, false), %{state | auth_message: "#{client_first},#{server_first}"}}
  end

  defp reply([saslContinue: 1, conversationId: 1, payload: %BSON.Binary{binary: ""}], state, _context, opts) do
    if opts[:skips_empty_exchange] do
      {%{"ok" => 0.0, "errmsg" => "Sasl payload invalid.", "code" => 18}, state}
    else
      {sasl_reply("", true), state}
    end
  end

  defp reply([saslContinue: 1, conversationId: 1, payload: %BSON.Binary{binary: client_final}], state, context, opts) do
    [without_proof, proof] = String.split(client_final, ",p=")
    auth_message = "#{state.auth_message},#{without_proof}"
    salted_password = salted_password(context.digest)
    client_key = hmac(context.digest, salted_password, "Client Key")
    signature = hmac(context.digest, :crypto.hash(context.digest, client_key), auth_message)

    if Base.decode64!(proof) == :crypto.exor(client_key, signature) do
      server_key = hmac(context.digest, salted_password, "Server Key")
      server_final = "v=#{Base.encode64(hmac(context.digest, server_key, auth_message))}"
      {sasl_reply(server_final, opts[:skips_empty_exchange]), state}
    else
      {%{"ok" => 0.0, "errmsg" => "Authentication failed.", "code" => 18}, state}
    end
  end

  defp sasl_reply(payload, done) do
    %{"ok" => 1.0, "conversationId" => 1, "done" => done, "payload" => %BSON.Binary{binary: payload}}
  end

  defp salted_password(:sha) do
    password = :md5 |> :crypto.hash("#{@username}:mongo:#{@password}") |> Base.encode16(case: :lower)
    :crypto.pbkdf2_hmac(:sha, password, @salt, @iterations, 20)
  end

  defp salted_password(:sha256), do: :crypto.pbkdf2_hmac(:sha256, @password, @salt, @iterations, 32)

  defp hmac(digest, key, data), do: :crypto.mac(:hmac, digest, key, data)
end
