defmodule BSON.ProseTest do
  use ExUnit.Case, async: true

  describe "null bytes in null-terminated BSON strings" do
    test "rejects a null byte in a root document field name" do
      assert_raise Mongo.Error, fn -> BSON.encode(%{"before\0after" => 1}) end
    end

    test "rejects a null byte in a nested document field name" do
      assert_raise Mongo.Error, fn -> BSON.encode(%{"nested" => %{"before\0after" => 1}}) end
    end

    test "rejects a null byte in a regular expression pattern" do
      assert_raise Mongo.Error, fn -> BSON.encode(%{"regex" => %BSON.Regex{pattern: "before\0after"}}) end
    end

    test "rejects a null byte in regular expression options" do
      assert_raise Mongo.Error, fn -> BSON.encode(%{"regex" => %BSON.Regex{pattern: "pattern", options: "i\0m"}}) end
    end
  end

  describe "duplicate BSON keys" do
    @duplicate_document Base.decode16!("1700000010666f6f000100000010666f6f000200000000", case: :mixed)
    @first_value_document Base.decode16!("0e00000010666f6f000100000000", case: :mixed)

    test "encoding an ordered document preserves duplicate keys in order" do
      assert [{"foo", 1}, {"foo", 2}]
             |> BSON.encode()
             |> IO.iodata_to_binary() == @duplicate_document
    end

    test "decoding to a map uses the first duplicate value" do
      assert BSON.decode(@duplicate_document) == %{"foo" => 1}
    end

    test "decoding and re-encoding keeps the first duplicate value" do
      assert @duplicate_document
             |> BSON.decode()
             |> BSON.encode()
             |> IO.iodata_to_binary() == @first_value_document
    end
  end
end
