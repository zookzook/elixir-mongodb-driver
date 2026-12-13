defmodule Mongo.RetryablePolicyTest do
  use ExUnit.Case, async: true

  alias Mongo.Error

  describe "retryable read policy" do
    test "enables a single retry when requested" do
      assert Mongo.retryable_reads(retryable_reads: true) == [retryable_reads: true, read_counter: 1]
    end

    test "does not add a retry counter when disabled, in a session, or already retried" do
      assert Mongo.retryable_reads(retryable_reads: false) == [retryable_reads: false]
      assert Mongo.retryable_reads(retryable_reads: true, session: self()) == [retryable_reads: true, session: self()]
      assert Mongo.retryable_reads(retryable_reads: true, read_counter: 2) == [retryable_reads: true, read_counter: 2]
    end

    test "retries a retryable command only on its first attempt" do
      error = %Error{retryable_reads: true}

      assert Error.should_retry_read(error, [find: "collection"], read_counter: 1)
      refute Error.should_retry_read(error, [find: "collection"], read_counter: 2)
      refute Error.should_retry_read(error, [getMore: 1], read_counter: 1)
      refute Error.should_retry_read(%Error{}, [find: "collection"], read_counter: 1)
    end
  end

  describe "retryable write policy" do
    test "enables a single retry for acknowledged writes by default" do
      assert Mongo.retryable_writes([], true) == [write_counter: 1]
    end

    test "does not retry unacknowledged, disabled, session-bound, or already retried writes" do
      assert Mongo.retryable_writes([], false) == [retryable_writes: false]
      assert Mongo.retryable_writes([retryable_writes: false], true) == [retryable_writes: false]
      assert Mongo.retryable_writes([session: self()], true) == [session: self()]
      assert Mongo.retryable_writes([write_counter: 2], true) == [write_counter: 2]
    end

    test "retries retryable write errors only on the first attempt" do
      error = %Error{retryable_writes: true}

      assert Error.should_retry_write(error, [insert: "collection"], write_counter: 1)
      refute Error.should_retry_write(error, [insert: "collection"], write_counter: 2)
      refute Error.should_retry_write(%Error{}, [insert: "collection"], write_counter: 1)
    end
  end
end
