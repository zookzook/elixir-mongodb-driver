defmodule Mongo.Session do
  @moduledoc """
  This module implements the details of the transactions api ([see specs](https://github.com/mongodb/specifications/blob/master/source/transactions/transactions.rst#committransaction)).

  In case of MongoDB 3.6 or greater the driver uses sessions for each operation. If no session is created the driver will create a so-called implicit session. A session is a UUID-Number which
  is added to some operations. The sessions are used to manage the transaction state as well. In most situation you need not to create a session instance, so the api of the driver is not changed.

  In case of multiple insert statements you can use transaction (MongoDB 4.x) to be sure that all operations are grouped like a single operation. Prerequisites for transactions are:
  MongoDB 4.x must be used as replica set or cluster deployment. The collection used in the operations must already exist. Some operation are not allowed (For example: create index or call count).

  ## Example

      alias Mongo.Session

      {:ok, session} = Session.start_session(top, :write, [])
      :ok = Session.start_transaction(session)

      Mongo.insert_one(top, "dogs", %{name: "Greta"}, session: session)
      Mongo.insert_one(top, "dogs", %{name: "Waldo"}, session: session)
      Mongo.insert_one(top, "dogs", %{name: "Tom"}, session: session)

      :ok = Session.commit_transaction(session)
      :ok = Session.end_session(top, session)

  First you start a explicit session and a transactions. Use the session for each insert statement as an options with key `:session` otherwise the insert statement won't be
  executed in the transaction. After that you commit the transaction and end the session by calling `end_session`.

  ## Convenient API for Transactions

  This method is responsible for starting a transaction, invoking a callback, and committing a transaction.
  The callback is expected to execute one or more operations with the transaction; however, that is not enforced.
  The callback is allowed to execute other operations not associated with the transaction.

  ## Example

      {:ok, ids} = Mongo.transaction(top, fn ->
        {:ok, %InsertOneResult{:inserted_id => id1}} = Mongo.insert_one(top, "dogs", %{name: "Greta"})
        {:ok, %InsertOneResult{:inserted_id => id2}} = Mongo.insert_one(top, "dogs", %{name: "Waldo"})
        {:ok, %InsertOneResult{:inserted_id => id3}} = Mongo.insert_one(top, "dogs", %{name: "Tom"})
        {:ok, [id1, id2, id3]}
      end, w: 3)

  If the callback is successful then it returns a tuple with the keyword `:ok` and a used defined result like `{:ok, [id1, id2, id3]}`. In this example we use
  the write concern `w: 3`. The write concern used in the insert operation will be removed by the driver. It is applied in the commit transaction command.

  ## Implicit vs explicit sessions

  In most cases the driver will create implicit sessions for you. The session is put in the process' dictionary under the key `:session` and the opts
  is extended by `:session` as well. This behaviour is specified by the mongodb specification for
  [drivers](https://github.com/mongodb/specifications/blob/master/source/sessions/driver-sessions.rst#explicit-vs-implicit-sessions).

  If you use the `:causal_consistency` flag, then you need to create an explicit session:

      alias Mongo.Session

      {:ok, session} = Session.start_session(top, :write, causal_consistency: true)

      Mongo.delete_many(top, "dogs", %{"Greta"}, session: session, w: :majority)
      {:ok, 0} = Mongo.count(top, "dogs", %{name: "Greta"}, session: session, read_concern: %{level: :majority})

      :ok = Session.end_session(top, session)

  For more information about causal consistency see the [officially documentation](https://docs.mongodb.com/manual/core/read-isolation-consistency-recency/#causal-consistency).

  Note that Mongo.Stream implements the Enumerable protocol and the reduce/3 function calls Mongo.Stream.checkin_session/3 after the stream is exhausted.

  If you want to use transaction, then you need to create a session as well:

      alias Mongo.Session

      {:ok, session} = Session.start_session(top, :write, [])
      :ok = Session.start_transaction(session)

      Mongo.insert_one(top, "dogs", %{name: "Greta"}, session: session)
      Mongo.insert_one(top, "dogs", %{name: "Waldo"}, session: session)
      Mongo.insert_one(top, "dogs", %{name: "Tom"}, session: session)

      :ok = Session.commit_transaction(session)
      :ok = Session.end_session(top, session)

  You can shorten this code by using the `with_transaction` function:

      {:ok, ids} = Mongo.transaction(top, fn ->
        {:ok, %InsertOneResult{:inserted_id => id1}} = Mongo.insert_one(top, "dogs", %{name: "Greta"})
        {:ok, %InsertOneResult{:inserted_id => id2}} = Mongo.insert_one(top, "dogs", %{name: "Waldo"})
        {:ok, %InsertOneResult{:inserted_id => id3}} = Mongo.insert_one(top, "dogs", %{name: "Tom"})
        {:ok, [id1, id2, id3]}
      end, w: 1)

  ## Sessions and processes

  A session belongs to the process that started it. The driver watches this process: when it exits without ending the
  session, the driver ends the session itself. It stops the commands of the session that are still running on the
  server, closes its cursors and aborts its transaction.

  For this reason a session should not be handed to another process, and neither should a stream returned by
  `Mongo.find/4`, `Mongo.aggregate/4` or `Mongo.watch_collection/5`, because a stream uses the session of the process
  that created it. A stream that is read in another process stops working as soon as the process that created it exits.
  Create the stream in the process that reads it.

  """

  require Logger
  import Keywords
  import Mongo.WriteConcern

  alias BSON.Timestamp
  alias Mongo.Error
  alias Mongo.ReadPreference
  alias Mongo.Session
  alias Mongo.Session.ServerSession
  alias Mongo.Topology
  alias Mongo.WriteConcernError

  @retry_timeout_seconds 120

  ## the write concern can never be satisfied: UnknownReplWriteConcern and UnsatisfiableWriteConcern
  @invalid_write_concern [79, 100]
  @max_time_ms_expired 50

  @type t :: pid()

  ##
  # The data:
  # * `conn` the used connection to the database
  # * `server_session` the server_session data
  # * `opts` options
  # * `causal_consistency` true or false
  # * `wire_version` current wire version to check if transactions are possible
  # * `recovery_token` tracked recovery token from response in a sharded transaction
  # * `owner_monitor` the monitor of the process that started the session
  defstruct topology: nil,
            conn: nil,
            address: nil,
            recovery_token: nil,
            server_session: nil,
            causal_consistency: false,
            operation_time: nil,
            wire_version: 0,
            state: :no_transaction,
            owner_monitor: nil,
            opts: []

  @doc """
  Start the generic state machine.
  """
  # @spec start_link(GenServer.server, ServerSession.t, atom, integer, keyword()) :: {:ok, Session.t} | :ignore | {:error, term()}
  def start_link(topology, conn, address, server_session, wire_version, opts, owner \\ nil) do
    {:ok, spawn_link(__MODULE__, :init, [topology, conn, address, server_session, wire_version, opts, owner])}
  end

  @doc """
  Start a new session for the `topology_pid`. You need to specify the `type`: `:read` for read and `:write` for write
  operations.

  ## Example
      {:ok, session} = Session.start_session(top, :write, [])

  """
  @spec start_session(GenServer.server(), atom, keyword()) :: {:ok, Session.t()} | {:error, term()}
  def start_session(topology_pid, read_write_type, opts \\ []) do
    case Topology.checkout_session(topology_pid, read_write_type, opts) do
      {:ok, session} ->
        {:ok, session}

      :new_connection ->
        start_session(topology_pid, read_write_type, opts)
    end
  end

  def mark_server_unknown(pid) do
    call(pid, :mark_server_unknown)
  end

  def select_server(pid, opts) do
    call(pid, {:select_server, opts})
  end

  @doc """
  Start a new transaction.
  """
  @spec start_transaction(Session.t()) :: :ok | {:error, term()}
  def start_transaction(pid) do
    call(pid, :start_transaction)
  end

  @doc """
  Commit the current transaction.

  If the server has committed the transaction without satisfying the write concern, the function returns
  `{:error, %Mongo.WriteConcernError{}}` with `:ok` as `:result`. The transaction is not open any more: it cannot be
  aborted, but the commit can be repeated by calling the function again.
  """
  @spec commit_transaction(Session.t(), DateTime.t()) :: :ok | {:error, term()}
  def commit_transaction(pid) do
    call(pid, {:commit_transaction, DateTime.utc_now()})
  end

  def commit_transaction(pid, start_time) do
    call(pid, {:commit_transaction, start_time})
  end

  @doc """
  Abort the current transaction and rollback all changes.
  """
  @spec abort_transaction(Session.t()) :: :ok | {:error, term()}
  def abort_transaction(pid) do
    call(pid, :abort_transaction)
  end

  @doc """
  Merge the session / transaction data into the cmd. There is no need to call this function directly. It is called automatically.
  The global session timeout is merged to the options as well.
  """
  @spec bind_session(Session.t(), BSON.document(), Keyword.t()) :: {:ok, pid, BSON.document(), Keyword.t()} | {:error, term()}
  def bind_session(nil, _cmd, _opts) do
    {:error, Mongo.Error.exception("No session")}
  end

  def bind_session(pid, cmd, opts) do
    call(pid, {:bind_session, cmd, opts})
  end

  @doc """
  Update the `operationTime` for causally consistent read commands. There is no need to call this function directly. It is called automatically.
  """
  def update_session(pid, {doc, _event, _flags, _duration}, opts \\ []) do
    case opts
         |> write_concern()
         |> acknowledged?() do
      true ->
        advance_operation_time(pid, doc["operationTime"])

      false ->
        :noop
    end

    update_recovery_token(pid, doc["recoveryToken"])
    :ok
  end

  @doc """
  Advance the `operationTime` for causally consistent read commands
  """
  @spec advance_operation_time(Session.t(), BSON.Timestamp.t()) :: any()
  def advance_operation_time(_pid, nil) do
  end

  def advance_operation_time(pid, timestamp) do
    cast(pid, {:advance_operation_time, timestamp})
  end

  @doc """
  Update the `recoveryToken` after each response from mongos
  """
  @spec update_recovery_token(Session.t(), BSON.document()) :: any()
  def update_recovery_token(_pid, nil) do
  end

  def update_recovery_token(pid, recovery_token) do
    cast(pid, {:update_recovery_token, recovery_token})
  end

  @doc """
  End explicit session.
  """
  @spec end_session(GenServer.server(), Session.t()) :: :ok | :error
  def end_session(topology_pid, session) do
    with {:ok, session_server} <- call(session, :end_session) do
      Topology.checkin_session(topology_pid, session_server)
    end
  end

  @doc """
  Convenient function for running multiple write commands in a transaction.

  In case of `TransientTransactionError` or `UnknownTransactionCommitResult` the function will retry the whole transaction or
  the commit of the transaction. You can specify a timeout (`:transaction_retry_timeout_s`) to limit the time of repeating.
  The default value is 120 seconds. If you don't wait so long, you call `with_transaction` with the
  option `transaction_retry_timeout_s: 10`. In this case after 10 seconds of retrying, the function will return
  an error.

  ## Example

      alias Mongo.Session

      {:ok, ids} = Session.with_transaction(top, fn opts ->
      {:ok, %InsertOneResult{:inserted_id => id1}} = Mongo.insert_one(top, "dogs", %{name: "Greta"}, opts)
      {:ok, %InsertOneResult{:inserted_id => id2}} = Mongo.insert_one(top, "dogs", %{name: "Waldo"}, opts)
      {:ok, %InsertOneResult{:inserted_id => id3}} = Mongo.insert_one(top, "dogs", %{name: "Tom"}, opts)
      {:ok, [id1, id2, id3]}
      end, transaction_retry_timeout_s: 10)

  From the specs:

  The callback function may be executed multiple times

  The implementation of `with_transaction` is based on the original examples for Retry Transactions and
  Commit Operation from the MongoDB Manual. As such, the callback may be executed any number of times.
  Drivers are free to encourage their users to design idempotent callbacks.

  """
  @deprecated "Use Mongo.transaction/3 instead"
  @spec with_transaction(Session.t(), (keyword() -> {:ok, any()} | :error)) :: {:ok, any()} | :error | {:error, term}
  def with_transaction(topology_pid, fun, opts \\ []) do
    with {:ok, session} <- Session.start_session(topology_pid, :write, opts),
         result <- run_in_transaction(topology_pid, session, fun, DateTime.utc_now(), opts),
         :ok <- end_session(topology_pid, session) do
      result
    end
  end

  def run_in_transaction(topology_pid, session, fun, start_time, opts) do
    start_transaction(session)

    case run_function(fun, Keyword.merge(opts, session: session)) do
      :ok ->
        handle_commit(session, start_time)

      {:ok, result} ->
        handle_commit(session, start_time, result)

      {:error, error} ->
        ## check in case of an error while processing transaction
        abort_transaction(session)
        timeout = opts[:transaction_retry_timeout_s] || @retry_timeout_seconds

        case Error.has_label(error, "TransientTransactionError") && DateTime.diff(DateTime.utc_now(), start_time, :second) < timeout do
          true ->
            run_in_transaction(topology_pid, session, fun, start_time, opts)

          false ->
            {:error, error}
        end

      other ->
        ## everything else is an error
        abort_transaction(session)
        {:error, other}
    end
  end

  defp handle_commit(session, start_time) do
    case commit_transaction(session, start_time) do
      ## everything is okay
      :ok ->
        :ok

      error ->
        ## the rest is an error
        abort_transaction(session)
        error
    end
  end

  defp handle_commit(session, start_time, result) do
    case commit_transaction(session, start_time) do
      ## everything is okay
      :ok ->
        {:ok, result}

      ## the server has committed the transaction, so there is nothing to abort
      {:error, %WriteConcernError{} = error} ->
        {:error, %WriteConcernError{error | result: result}}

      error ->
        ## the rest is an error
        abort_transaction(session)
        error
    end
  end

  ##
  # calling the function and wrapping it to catch exceptions
  #
  defp run_function(fun, opts) do
    try do
      fun.(opts)
    rescue
      reason -> {:error, reason}
    end
  end

  @doc """
  Return the wire_version used in the session.
  """
  @spec wire_version(Session.t()) :: integer
  def wire_version(pid) do
    call(pid, :wire_version)
  end

  @doc """
  Return the connection used in the session.
  """
  @spec connection(Session.t()) :: pid
  def connection(pid) do
    call(pid, :connection)
  end

  @doc """
  Check if the session is alive.
  """
  @spec alive?(Session.t()) :: boolean()
  def alive?(nil), do: false
  def alive?(pid), do: Process.alive?(pid)

  # The session process stops after `end_session` or a crash, and would then
  # never answer, so a call to a stopped session returns an error.
  defp call(pid, arguments) do
    monitor = Process.monitor(pid)
    send(pid, {:call, self(), arguments})

    receive do
      {:session_result, result} ->
        Process.demonitor(monitor, [:flush])
        result

      {:DOWN, ^monitor, :process, ^pid, reason} ->
        {:error, Mongo.Error.exception("the session has ended: #{inspect(reason)}")}
    end
  end

  @compile {:inline, cast: 2}
  def cast(pid, arguments) do
    send(pid, {:cast, arguments})
  end

  def init(topology, conn, address, server_session, wire_version, opts, owner) do
    data = %Session{
      topology: topology,
      conn: conn,
      address: address,
      server_session: server_session,
      wire_version: wire_version,
      recovery_token: nil,
      causal_consistency: Keyword.get(opts, :causal_consistency, false),
      state: :no_transaction,
      owner_monitor: owner && Process.monitor(owner),
      opts: opts
    }

    loop(data)
  end

  defp loop(nil) do
  end

  defp loop(%Session{state: state, owner_monitor: owner_monitor} = data) do
    receive do
      {:call, from, cmd} ->
        handle_call_event(cmd, state, data)
        |> handle_call_result(data, from)
        |> loop()

      {:cast, cmd} ->
        loop(handle_cast_event(cmd, state, data))

      {:DOWN, ^owner_monitor, :process, _pid, _reason} ->
        end_abandoned_session(state, data)

      _other ->
        loop(nil)
    end
  end

  ##
  # The process that started the session has exited without ending it. What it started may still be running on the
  # server, so the session is killed there first: that stops its commands and closes its cursors. A transaction is
  # aborted afterwards, because mongos keeps a killed transaction open until it is told to abort it.
  #
  # The server session is reused only if it was killed, otherwise a command of the old owner could still be running in it.
  #
  defp end_abandoned_session(state, %Session{topology: topology, server_session: server_session} = data) do
    result = run_kill_command(data)

    if state == :transaction_in_progress do
      run_abort_command(data)
    end

    with {:ok, _doc} <- result do
      Topology.checkin_session(topology, server_session)
    end
  catch
    ## the connection pool has stopped: the session ends, but it must not take the topology down with it
    :exit, _reason -> :ok
  end

  defp handle_call_result({:keep_state_and_data, result}, data, from) do
    send(from, {:session_result, result})
    data
  end

  defp handle_call_result({:keep_state, session}, _data, from) do
    send(from, {:session_result, :ok})
    session
  end

  defp handle_call_result({:next_state, new_state, result}, %Session{} = data, from) do
    send(from, {:session_result, result})
    %Session{data | state: new_state}
  end

  defp handle_call_result({:next_state, new_state, %Session{} = data, result}, _old_data, from) do
    send(from, {:session_result, result})
    %Session{data | state: new_state}
  end

  defp handle_call_result({:stop_and_reply, result}, _data, from) do
    send(from, {:session_result, result})
    nil
  end

  ##
  # The server has committed the transaction, but the write concern is not satisfied: the commit can be repeated. For
  # everything else the transaction is committed. The next command in the session or the next transaction ends this
  # state, because the server can repeat only the commit of the latest transaction number.
  #
  def handle_call_event({:commit_transaction, start_time}, :commit_unconfirmed, data) do
    data
    |> run_commit_command(start_time, :retry)
    |> handle_commit_result()
  end

  def handle_call_event(event, :commit_unconfirmed, data) do
    handle_call_event(event, :transaction_committed, data)
  end

  def handle_call_event(:start_transaction, transaction, %Session{server_session: session} = data) when transaction in [:no_transaction, :transaction_aborted, :transaction_committed] do
    {:next_state, :starting_transaction, %Session{data | recovery_token: nil, server_session: ServerSession.next_txn_num(session)}, :ok}
  end

  ##
  # bind session: only if wire_version >= 6, MongoDB 3.6.x and no transaction is running: only lsid is added, and the
  # transaction-id for a retryable write
  #
  def handle_call_event({:bind_session, cmd, client_opts}, transaction, %Session{conn: conn, opts: opts, wire_version: wire_version, server_session: %ServerSession{session_id: id} = server_session} = data)
      when wire_version >= 6 and transaction in [:no_transaction, :transaction_aborted, :transaction_committed] do
    ## a retryable write gets a transaction number of its own: with the number of an earlier command the server would
    ## take it for a retry of that command and not apply it. `Mongo` asks for the number with `txn_number: :new` and sends
    ## the same command once more if the write fails with a retryable error. A caller that does not ask gets a number
    ## if the session was started with `retryable_writes: true`.
    {txn_number, client_opts} = Keyword.pop(client_opts, :txn_number)

    numbered? =
      (txn_number == :new or opts[:retryable_writes] == true) and
        opts[:supports_retryable_writes] == true and
        opts[:retryable_writes] != false and
        client_opts[:retryable_writes] != false and
        retryable_write?(cmd)

    {server_session, options} =
      case numbered? do
        true ->
          server_session = ServerSession.next_txn_num(server_session)
          {server_session, [lsid: %{id: id}, txnNumber: %BSON.LongNumber{value: server_session.txn_num}, readConcern: read_concern(data, Keyword.get(cmd, :readConcern))]}

        false ->
          {server_session, [lsid: %{id: id}, readConcern: read_concern(data, Keyword.get(cmd, :readConcern))]}
      end

    cmd =
      cmd
      |> Keyword.merge(options)
      |> ReadPreference.add_read_preference(opts)
      |> filter_nils()

    client_opts =
      client_opts
      |> merge_timeout(opts)
      |> merge_compression(opts)

    {:next_state, transaction, %Session{data | server_session: server_session}, {:ok, conn, cmd, client_opts}}
  end

  def handle_call_event({:bind_session, cmd, client_opts}, :starting_transaction, %Session{conn: conn, opts: opts, server_session: %ServerSession{session_id: id, txn_num: txn_num}, wire_version: wire_version} = data) when wire_version >= 6 do
    cmd =
      Keyword.merge(cmd,
        readConcern: read_concern(data, Keyword.get(cmd, :readConcern)),
        lsid: %{id: id},
        txnNumber: %BSON.LongNumber{value: txn_num},
        startTransaction: true,
        autocommit: false
      )
      |> filter_nils()
      |> Keyword.drop(~w(writeConcern)a)

    client_opts =
      client_opts
      |> merge_timeout(opts)
      |> merge_compression(opts)

    {:next_state, :transaction_in_progress, {:ok, conn, cmd, client_opts}}
  end

  def handle_call_event({:bind_session, cmd, client_opts}, :transaction_in_progress, %Session{conn: conn, opts: opts, wire_version: wire_version, server_session: %ServerSession{session_id: id, txn_num: txn_num}}) when wire_version >= 6 do
    result =
      Keyword.merge(cmd,
        lsid: %{id: id},
        txnNumber: %BSON.LongNumber{value: txn_num},
        autocommit: false
      )
      |> Keyword.drop(~w(writeConcern readConcern)a)

    client_opts =
      client_opts
      |> merge_timeout(opts)
      |> merge_compression(opts)

    {:keep_state_and_data, {:ok, conn, result, client_opts}}
  end

  # In case of wire_version < 6 we do nothing
  def handle_call_event({:bind_session, cmd, client_opts}, _transaction, %Session{conn: conn}) do
    {:keep_state_and_data, {:ok, conn, cmd, client_opts}}
  end

  def handle_call_event({:commit_transaction, _start_time}, :starting_transaction, _data) do
    {:next_state, :transaction_committed, :ok}
  end

  def handle_call_event({:commit_transaction, start_time}, :transaction_in_progress, data) do
    data
    |> run_commit_command(start_time, :first)
    |> handle_commit_result()
  end

  ## in other cases we will ignore the commit command
  def handle_call_event({:commit_transaction, _start_time}, _state, _data) do
    {:keep_state_and_data, :ok}
  end

  def handle_call_event(:abort_transaction, :starting_transaction, _data) do
    {:next_state, :transaction_aborted, :ok}
  end

  def handle_call_event(:abort_transaction, :transaction_in_progress, data) do
    {:next_state, :transaction_aborted, run_abort_command(data)}
  end

  def handle_call_event(:abort_transaction, _state, _data) do
    {:keep_state_and_data, :ok}
  end

  def handle_call_event(:wire_version, _state, %{wire_version: wire_version}) do
    {:keep_state_and_data, wire_version}
  end

  def handle_call_event(:connection, _state, %{conn: conn}) do
    {:keep_state_and_data, conn}
  end

  def handle_call_event(:end_session, _state, %Session{server_session: session_server}) do
    {:stop_and_reply, {:ok, session_server}}
  end

  def handle_call_event({:select_server, opts}, _state, %Session{topology: topology} = data) do
    case Topology.select_server(topology, :write, opts) do
      {:ok, conn} ->
        {:keep_state, %Session{data | conn: conn}}

      _ ->
        {:keep_state_and_data, :noop}
    end
  end

  def handle_call_event(:mark_server_unknown, _state, %Session{topology: topology, address: address}) do
    Topology.mark_server_unknown(topology, address)
    {:keep_state_and_data, :ok}
  end

  def handle_cast_event({:update_recovery_token, recovery_token}, _state, %Session{} = data) do
    %Session{data | recovery_token: recovery_token}
  end

  def handle_cast_event({:advance_operation_time, timestamp}, _state, %Session{operation_time: nil} = data) do
    %Session{data | operation_time: timestamp}
  end

  def handle_cast_event({:advance_operation_time, timestamp}, _state, %Session{operation_time: time} = data) do
    case Timestamp.is_after(timestamp, time) do
      true -> %Session{data | operation_time: timestamp}
      false -> data
    end
  end

  defp handle_commit_result(:ok), do: {:next_state, :transaction_committed, :ok}
  defp handle_commit_result({:error, %WriteConcernError{}} = error), do: {:next_state, :commit_unconfirmed, error}
  defp handle_commit_result(error), do: {:keep_state_and_data, error}

  ##
  # Run the commit transaction command. `unconfirmed` is the first write concern error of the earlier attempts.
  #
  defp run_commit_command(session, time, n, unconfirmed \\ nil)

  defp run_commit_command(%Session{conn: conn, recovery_token: recovery_token, server_session: %ServerSession{session_id: id, txn_num: txn_num}, opts: opts} = session, time, n, unconfirmed) do
    ##
    # Drivers should apply a majority write concern when retrying commitTransaction to guard against a transaction being applied twice.
    # Without a wtimeout of the caller the retry waits 10 seconds for the majority, as the specification asks for.
    write_concern =
      case n do
        :first -> write_concern(opts)
        _ -> (write_concern(opts) || %{}) |> Map.put(:w, :majority) |> Map.put_new(:wtimeout, 10_000)
      end

    cmd =
      [
        commitTransaction: 1,
        lsid: %{id: id},
        txnNumber: %BSON.LongNumber{value: txn_num},
        autocommit: false,
        writeConcern: write_concern,
        maxTimeMS: max_time_ms(opts),
        recoveryToken: recovery_token
      ]
      |> filter_nils()

    with {:ok, {_flags, doc}} <- Mongo.exec_command(conn, cmd, database: "admin"),
         :ok <- check_write_concern(doc) do
      :ok
    else
      {:error, error} ->
        timeout = opts[:transaction_retry_timeout_s] || @retry_timeout_seconds
        try_again = retry_commit?(error) && DateTime.diff(DateTime.utc_now(), time, :second) < timeout
        unconfirmed = unconfirmed_commit(error, unconfirmed)

        case try_again do
          true -> run_commit_command(session, time, :retry, unconfirmed)
          false -> {:error, unconfirmed || error}
        end
    end
  end

  ##
  # The server has committed the transaction, but the write concern is not satisfied. The driver has to add the label
  # `UnknownTransactionCommitResult`, unless the write concern is not valid and a retry would fail in the same way.
  #
  defp check_write_concern(%{"writeConcernError" => _error} = doc) do
    case WriteConcernError.new(doc, :ok) do
      %WriteConcernError{code: code} = error when code in @invalid_write_concern -> {:error, error}
      %WriteConcernError{error_labels: labels} = error -> {:error, %WriteConcernError{error | error_labels: Enum.uniq(["UnknownTransactionCommitResult" | labels])}}
    end
  end

  defp check_write_concern(_doc), do: :ok

  ## `maxTimeMS` is the limit of the caller for the commit, so the commit is not repeated after it has expired
  defp retry_commit?(%{code: @max_time_ms_expired}), do: false
  defp retry_commit?(error), do: Error.has_label(error, "UnknownTransactionCommitResult")

  ##
  # If a retry fails, for example because the primary stepped down, then the first write concern error still counts: the
  # server has committed the transaction. Only `TransientTransactionError` tells that it has not. The errors of the
  # retries can have the label `NoWritesPerformed`, which is true for the retry, but not for the transaction.
  #
  defp unconfirmed_commit(%WriteConcernError{} = error, unconfirmed), do: unconfirmed || error

  defp unconfirmed_commit(error, unconfirmed) do
    case Error.has_label(error, "TransientTransactionError") do
      true -> nil
      false -> unconfirmed
    end
  end

  defp max_time_ms(opts) do
    opts |> Keyword.get(:max_commit_time_ms) |> optional_int64()
  end

  defp optional_int64(nil), do: nil
  defp optional_int64(value), do: %BSON.LongNumber{value: value}

  ##
  # Run the abort transaction command.
  #
  defp run_abort_command(%Session{conn: conn, server_session: %ServerSession{session_id: id, txn_num: txn_num}, opts: opts}) do
    cmd =
      [
        abortTransaction: 1,
        lsid: %{id: id},
        txnNumber: %BSON.LongNumber{value: txn_num},
        autocommit: false,
        writeConcern: write_concern(opts)
      ]
      |> filter_nils()

    _doc = Mongo.exec_command(conn, cmd, database: "admin")

    :ok
  end

  ##
  # Run the kill sessions command.
  #
  defp run_kill_command(%Session{conn: conn, server_session: %ServerSession{session_id: id}}) do
    Mongo.exec_command(conn, [killSessions: [%{id: id}]], database: "admin")
  end

  ##
  # create the readConcern options
  #
  defp read_concern(%Session{causal_consistency: false}, read_concern) do
    read_concern
  end

  defp read_concern(%Session{causal_consistency: true, operation_time: nil}, read_concern) do
    read_concern
  end

  defp read_concern(%Session{causal_consistency: true, operation_time: time}, nil) do
    [afterClusterTime: time]
  end

  defp read_concern(%Session{causal_consistency: true, operation_time: time}, read_concern) when is_map(read_concern) do
    Map.put(read_concern, :afterClusterTime, time)
  end

  defp read_concern(%Session{causal_consistency: true, operation_time: time}, read_concern) when is_list(read_concern) do
    read_concern ++ [afterClusterTime: time]
  end

  @doc """
  This function allows nested `in_session` calls and provides a session if no session exists so far. A provided
  session lives in the Process dictionary `:session` or is specified in the `opts` dictionary.
  """
  def in_write_session(topology_pid, fun, opts) do
    opts
    |> Mongo.get_session()
    |> in_session(topology_pid, :write, fun, opts)
  end

  def in_read_session(topology_pid, fun, opts) do
    opts
    |> Mongo.get_session()
    |> in_session(topology_pid, :read, fun, opts)
  end

  def in_session(nil, topology_pid, read_write_type, fun, opts) do
    with {:ok, session} <- start_session(topology_pid, read_write_type, opts) do
      Process.put(:session, session)
      opts = Keyword.put(opts, :session, session)

      try do
        fun.(session, opts)
      rescue
        error ->
          {:error, error}
      after
        end_session(topology_pid, session)
        Process.delete(:session)
      end
    end
  end

  def in_session(session, _topology_pid, _read_write_type, fun, opts) do
    fun.(session, opts)
  end

  ##
  # The server accepts a transaction number outside of a transaction only for an acknowledged insert, findAndModify,
  # and for an update or delete of a single document.
  #
  defp retryable_write?([{name, _coll} | _] = cmd) when name in [:insert, :update, :delete, :findAndModify] do
    acknowledged_write?(cmd[:writeConcern]) and
      single_document_writes?(cmd[:updates], :multi, true) and
      single_document_writes?(cmd[:deletes], :limit, 0)
  end

  defp retryable_write?(_cmd) do
    false
  end

  defp acknowledged_write?(nil), do: true
  defp acknowledged_write?(%{} = write_concern), do: Map.get(write_concern, :w) != 0 and Map.get(write_concern, "w") != 0
  defp acknowledged_write?(write_concern), do: Keyword.keyword?(write_concern) and Keyword.get(write_concern, :w) != 0

  defp single_document_writes?(nil, _key, _value) do
    true
  end

  defp single_document_writes?(statements, key, value) when is_list(statements) do
    Enum.all?(statements, fn
      %{} = statement -> Map.get(statement, key) != value and Map.get(statement, Atom.to_string(key)) != value
      statement -> Keyword.keyword?(statement) and Keyword.get(statement, key) != value
    end)
  end

  ## statements that the driver cannot read get no transaction number
  defp single_document_writes?(_statements, _key, _value) do
    false
  end

  defp merge_timeout(opts, default_ops) do
    case Keyword.get(default_ops, :timeout) do
      nil ->
        opts

      timeout ->
        Keyword.put_new(opts, :timeout, timeout)
    end
  end

  defp merge_compression(opts, default_ops) do
    case Keyword.get(default_ops, :compressor) do
      nil ->
        opts

      compressor ->
        Keyword.put(opts, :compressor, compressor)
    end
  end
end
