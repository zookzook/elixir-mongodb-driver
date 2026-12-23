defmodule BSON.EncoderTest do
  use ExUnit.Case, async: true

  test "return error in the case of encoder issues" do
    assert_raise Mongo.Error, fn -> %{message: "invalid document: {:error, \"some error\"}"} = BSON.encode(%{"field" => {:error, "some error"}}) end
  end

  test "while decoding use max unix time range for invalid time ranges" do
    assert %{"ts" => ~U[9999-12-31 23:59:59.999Z]} == BSON.decode([<<17, 0, 0, 0>>, ["", 9, ["ts", 0], <<6_312_846_085_200_000::signed-little-64>>], 0])
    assert %{"ts" => ~U[-9999-01-01 00:00:00.000Z]} == BSON.decode([<<17, 0, 0, 0>>, ["", 9, ["ts", 0], <<-6_312_846_085_200_000::signed-little-64>>], 0])
  end

  test "a binary keeps its subtype" do
    for subtype <- [0x06, 0x07, 0x08, 0x09, 0x7F, 0x80, 0x81, 0xFF] do
      doc = %{"value" => %BSON.Binary{binary: <<1, 2, 3>>, subtype: subtype}}
      bson = doc |> BSON.encode() |> IO.iodata_to_binary()

      assert <<20::little-32, 0x05, "value", 0, 3::little-32, ^subtype, 1, 2, 3, 0>> = bson
      assert doc == BSON.decode(bson)
    end
  end
end
