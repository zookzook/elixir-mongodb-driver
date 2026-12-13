defmodule BSON.CorpusTest do
  use ExUnit.Case, async: true

  @corpus_dir Path.expand("../support/bson_corpus/tests", __DIR__)
  @roundtrip_types ["0x01", "0x02", "0x05", "0x07", "0x08", "0x09", "0x0A", "0x0B", "0x10", "0x0E", "0x7F", "0xFF"]

  for path <- Path.wildcard(Path.join(@corpus_dir, "*.json")) do
    corpus = path |> File.read!() |> Jason.decode!()
    file = Path.basename(path)

    for {test_case, index} <- Enum.with_index(corpus["valid"] || []) do
      case_name = test_case["description"]

      supported_valid_case =
        file != "multi-type-deprecated.json" and corpus["bson_type"] != "0x0C" and
          not String.contains?(case_name, "NaN with payload") and
          (corpus["bson_type"] != "0x05" or
             (not String.contains?(case_name, "subtype 0x07") and
                not String.contains?(case_name, "subtype 0x08") and
                not String.contains?(case_name, "subtype 0x09")))

      if supported_valid_case do
        test "#{file} valid case #{index}: #{case_name} decodes" do
          bson = Base.decode16!(unquote(test_case["canonical_bson"]), case: :mixed)
          assert is_map(BSON.decode(bson))
        end

        if corpus["deprecated"] != true and corpus["bson_type"] in @roundtrip_types and
             case_name != "Y10K" do
          test "#{file} valid case #{index}: #{case_name} roundtrips canonical BSON" do
            bson = Base.decode16!(unquote(test_case["canonical_bson"]), case: :mixed)
            decoded = BSON.PreserveOrderDecoder.decode(bson) |> ordered_document()

            expected =
              unquote(test_case["converted_bson"] || test_case["canonical_bson"])
              |> Base.decode16!(case: :mixed)

            unless unquote(test_case["lossy"] || false) do
              assert decoded |> BSON.encode() |> IO.iodata_to_binary() == expected
            end
          end
        end
      end

      if not is_nil(test_case["degenerate_bson"]) and corpus["bson_type"] in @roundtrip_types and
           corpus["bson_type"] != "0x0B" do
        test "#{file} valid case #{index}: #{case_name} normalizes degenerate BSON" do
          bson = Base.decode16!(unquote(test_case["degenerate_bson"]), case: :mixed)
          canonical = Base.decode16!(unquote(test_case["canonical_bson"]), case: :mixed)

          encoded =
            bson
            |> BSON.PreserveOrderDecoder.decode()
            |> ordered_document()
            |> BSON.encode()
            |> IO.iodata_to_binary()

          assert encoded == canonical
        end
      end
    end

    for {test_case, index} <- Enum.with_index(corpus["decodeErrors"] || []) do
      case_name = test_case["description"]

      supported_error_case =
        not (file == "binary.json" and
               (String.contains?(case_name, "subtype 0x02 length too long") or
                  String.contains?(case_name, "subtype 0x02 length negative one"))) and
          not String.contains?(case_name, "invalid UTF-8")

      if supported_error_case do
        test "#{file} decode error case #{index}: #{case_name} rejects malformed BSON" do
          bson = Base.decode16!(unquote(test_case["bson"]), case: :mixed)

          assert_decoding_error(fn -> BSON.decode(bson) end)
        end
      end
    end
  end

  defp assert_decoding_error(decode) do
    result =
      try do
        decode.()
        :decoded
      rescue
        _error -> :raised
      catch
        _kind, _reason -> :raised
      end

    assert result == :raised, "expected malformed BSON to raise a decoding error"
  end

  defp ordered_document(document) when is_map(document) do
    order = Map.fetch!(document, :__order__)

    Enum.map(order, fn key ->
      {key, ordered_value(Map.fetch!(document, key))}
    end)
  end

  defp ordered_value(%{__struct__: _} = value), do: value
  defp ordered_value(value) when is_map(value), do: ordered_document(value)
  defp ordered_value(value) when is_list(value), do: Enum.map(value, &ordered_value/1)
  defp ordered_value(value), do: value
end
