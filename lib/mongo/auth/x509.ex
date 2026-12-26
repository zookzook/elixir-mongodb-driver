defmodule Mongo.Auth.X509 do
  @moduledoc false
  import Keywords
  alias Mongo.MongoDBConnection.Utils

  ## without a username the server takes the subject of the client certificate
  def auth({username, _password}, s) do
    cmd = [authenticate: 1, user: username, mechanism: "MONGODB-X509"] |> filter_nils()

    case Utils.command(-2, cmd, s) do
      {:ok, _flags, %{"ok" => ok}} when ok == 1 ->
        :ok

      {:ok, _flags, %{"ok" => ok, "errmsg" => reason, "code" => code}} when ok == 0 ->
        {:error, Mongo.Error.exception(message: "X509 auth failed: #{reason}", code: code)}

      _other ->
        {:error, Mongo.Error.exception(message: "X509 auth failed")}
    end
  end
end
