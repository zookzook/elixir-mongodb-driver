defmodule BSON.Encoder do
  @moduledoc false
  use BSON.Utils

  # Precomputed array index keys "0".."1023".
  @index_keys 0..1023 |> Enum.map(&Integer.to_string/1) |> List.to_tuple()
  @index_count tuple_size(@index_keys)

  @unix_epoch_days 719_528

  # A field of up to 64 bytes is built as one heap binary. A longer binary would
  # be reference-counted (off-heap), and one per document fills the binary
  # virtual heap of a large batch, which triggers garbage collections, full ones
  # included. So a string or binary that would make its field longer stays a
  # separate iodata part, and a small top-level document stays a list of small
  # heap binaries. A larger one is flattened into a few binaries (leaves of more
  # than 512 bytes stay references), so a batch of them, held until it is sent,
  # has few terms for the garbage collector to copy.
  @heap_binary 64
  @flatten 1024

  def document(doc), do: finish(body(doc))

  def encode([]), do: document([])
  def encode([{_, _} | _] = value), do: document(value)
  def encode(value) when is_list(value), do: finish(array(value))
  def encode(value) when is_map(value), do: document(value)

  defp finish({iodata, size}) when size >= @flatten, do: :erlang.iolist_to_iovec([<<size + 4::int32()>> | iodata])
  defp finish({iodata, size}), do: [<<size + 4::int32()>> | iodata]

  # {iodata, size}: a document's fields and trailing null byte, without its size prefix.
  defp body(doc) when is_list(doc), do: fields(doc, :unknown, [], 0, doc)
  defp body(doc) when is_map(doc) and not is_struct(doc), do: fields(map_fields(doc), :unknown, [], 0, doc)
  # Anything else is read through Enumerable, so a struct that isn't Enumerable raises Protocol.UndefinedError.
  defp body(doc), do: fields(Enum.to_list(doc), :unknown, [], 0, doc)

  # Fields in the order Enum.reduce/3 visits them, as before. A map of up to 32 keys
  # is stored sorted, so :maps.to_list/1 gives that order; for a larger map it can
  # differ from :maps.fold/3, which is what Enum.reduce/3 uses (e.g. on OTP 27).
  defp map_fields(doc) when map_size(doc) <= 32, do: :maps.to_list(doc)
  defp map_fields(doc), do: :lists.reverse(:maps.fold(fn key, value, acc -> [{key, value} | acc] end, [], doc))

  defp fields([], _state, acc, size, _doc), do: {[acc | <<0x00>>], size + 1}
  defp fields([{:__struct__, _} | _], :binary, _acc, _size, doc), do: invalid_doc(doc)
  defp fields([{:__struct__, _} | rest], _state, acc, size, doc), do: fields(rest, :atom, acc, size, doc)
  defp fields([{key, _} | _], :binary, _acc, _size, doc) when is_atom(key), do: invalid_doc(doc)
  defp fields([{key, _} | _], :atom, _acc, _size, doc) when is_binary(key), do: invalid_doc(doc)

  defp fields([{key, value} | rest], _state, acc, size, doc) when is_atom(key), do: fields(rest, :atom, acc, size, doc, field(Atom.to_string(key), value))
  defp fields([{key, value} | rest], _state, acc, size, doc) when is_binary(key), do: fields(rest, :binary, acc, size, doc, field(key, value))

  # Adds a field, as field/2 returns it, and goes on. Merging these clauses into
  # the ones above measured 8-15% slower; the same holds for items/5.
  defp fields(rest, state, acc, size, doc, bin) when is_binary(bin), do: fields(rest, state, [acc | bin], size + byte_size(bin), doc)
  defp fields(rest, state, acc, size, doc, {iodata, n}), do: fields(rest, state, [acc | iodata], size + n, doc)

  # Like upstream, a list holding a tuple, or an improper list, raises
  # FunctionClauseError before any element is encoded.
  defp array(list), do: items(no_tuples(list, list), 0, [], 0)

  defp no_tuples([], list), do: list
  defp no_tuples([hd | tl], list) when not is_tuple(hd), do: no_tuples(tl, list)

  defp items([], _ix, acc, size), do: {[acc | <<0x00>>], size + 1}

  defp items([hd | tl], ix, acc, size), do: items(tl, ix + 1, acc, size, field(index_key(ix), hd))
  defp items(rest, ix, acc, size, bin) when is_binary(bin), do: items(rest, ix, [acc | bin], size + byte_size(bin))
  defp items(rest, ix, acc, size, {iodata, n}), do: items(rest, ix, [acc | iodata], size + n)

  defp index_key(ix) when ix < @index_count, do: elem(@index_keys, ix)
  defp index_key(ix), do: Integer.to_string(ix)

  # One field: its type byte, key and value. A binary, or {iodata, size} when
  # the field holds a large leaf or an embedded document.
  defp field(key, value) do
    case Mongo.Encoder.impl_for(value) do
      nil -> put(key, value)
      _ -> put(key, Mongo.Encoder.encode(value))
    end
  end

  defp put(key, value) when is_binary(value), do: leaf(@type_string, key, byte_size(value) + 1, <<>>, value, <<0x00>>)
  defp put(key, value) when is_int32(value), do: <<@type_int32, key::binary, 0x00, value::int32()>>
  defp put(key, value) when is_float(value), do: <<@type_float, key::binary, 0x00, value::little-float64()>>
  defp put(key, true), do: <<@type_bool, key::binary, 0x00, 0x01>>
  defp put(key, false), do: <<@type_bool, key::binary, 0x00, 0x00>>
  defp put(key, nil), do: <<@type_null, key::binary, 0x00>>
  defp put(key, %BSON.ObjectId{value: <<_::binary-size(12)>> = value}), do: <<@type_objectid, key::binary, 0x00, value::binary>>
  defp put(key, %DateTime{} = dt), do: <<@type_datetime, key::binary, 0x00, datetime_ms(dt)::int64()>>
  defp put(key, value) when is_int64(value), do: <<@type_int64, key::binary, 0x00, value::int64()>>
  defp put(key, value) when is_map(value) and not is_struct(value), do: embed(@type_document, key, body(value))
  defp put(key, []), do: <<@type_array, key::binary, 0x00, 5::int32(), 0x00>>
  defp put(key, [{_, _} | _] = value), do: embed(@type_document, key, body(value))
  defp put(key, value) when is_list(value), do: embed(@type_array, key, array(value))
  defp put(key, %NaiveDateTime{} = dt), do: <<@type_datetime, key::binary, 0x00, naive_ms(dt)::int64()>>
  defp put(key, %Date{} = date), do: <<@type_datetime, key::binary, 0x00, date_ms(date)::int64()>>
  defp put(key, %BSON.LongNumber{value: value}), do: <<@type_int64, key::binary, 0x00, value::int64()>>
  defp put(key, %Decimal{} = value), do: <<@type_decimal128, key::binary, 0x00, BSON.Decimal128.encode(value)::binary>>

  defp put(key, %BSON.Binary{binary: binary, subtype: :binary_old}) do
    binary = IO.iodata_to_binary(binary)
    size = byte_size(binary)
    leaf(@type_binary, key, size + 4, <<0x02, size::int32()>>, binary, <<>>)
  end

  defp put(key, %BSON.Binary{binary: binary, subtype: subtype}) do
    subtype = subtype(subtype)
    binary = IO.iodata_to_binary(binary)
    leaf(@type_binary, key, byte_size(binary), <<subtype>>, binary, <<>>)
  end

  defp put(key, %BSON.Regex{pattern: pattern, options: options}),
    do: <<@type_regex, key::binary, 0x00, IO.iodata_to_binary([pattern, 0x00, options, 0x00])::binary>>

  defp put(key, %BSON.JavaScript{code: code, scope: nil}), do: <<@type_js, key::binary, 0x00, js_code(code)::binary>>

  defp put(key, %BSON.JavaScript{code: code, scope: scope}) do
    code = js_code(code)
    {scope, n} = body(scope)
    size = byte_size(code) + n + 8
    {[<<@type_js_scope, key::binary, 0x00, size::int32(), code::binary, n + 4::int32()>> | scope], byte_size(key) + size + 2}
  end

  defp put(key, %BSON.Timestamp{value: epoch, ordinal: ordinal}), do: <<@type_timestamp, key::binary, 0x00, ordinal::int32(), epoch::int32()>>

  # Any other map, such as a struct, is read as an embedded document; one that
  # isn't Enumerable raises Protocol.UndefinedError, as before.
  defp put(key, value) when is_map(value), do: embed(@type_document, key, body(value))

  defp put(key, :BSON_min), do: <<@type_min, key::binary, 0x00>>
  defp put(key, :BSON_max), do: <<@type_max, key::binary, 0x00>>
  defp put(key, :inf), do: <<@type_float, key::binary, 0x00, 0, 0, 0, 0, 0, 0, 240, 127>>
  defp put(key, :"-inf"), do: <<@type_float, key::binary, 0x00, 0, 0, 0, 0, 0, 0, 240, 255>>
  defp put(key, :NaN), do: <<@type_float, key::binary, 0x00, 0, 0, 0, 0, 0, 0, 248, 127>>
  defp put(key, value) when is_atom(value), do: put(key, Atom.to_string(value))
  defp put(_key, value), do: raise(Mongo.Error.exception("invalid document: #{inspect(value)}"))

  # A field holding a string or binary: its type byte, key, a length, `extra`
  # bytes, the string or binary (`part`) and `trailer`. One binary if it is at
  # most @heap_binary bytes, otherwise {iodata, size} with `part` kept apart.
  @compile {:inline, leaf: 6}
  defp leaf(type, key, length, extra, part, trailer) do
    case byte_size(key) + byte_size(extra) + byte_size(part) + byte_size(trailer) + 6 do
      size when size > @heap_binary -> {[<<type, key::binary, 0x00, length::int32(), extra::binary>>, part | trailer], size}
      _ -> <<type, key::binary, 0x00, length::int32(), extra::binary, part::binary, trailer::binary>>
    end
  end

  defp js_code(code) when is_binary(code), do: <<byte_size(code) + 1::int32(), code::binary, 0x00>>
  defp js_code(true), do: <<0x01>>
  defp js_code(false), do: <<0x00>>
  defp js_code(code) when code in [nil, :BSON_min, :BSON_max], do: <<>>
  defp js_code(code) when is_list(code) or is_map(code), do: IO.iodata_to_binary(encode(code))
  defp js_code(:inf), do: <<0, 0, 0, 0, 0, 0, 240, 127>>
  defp js_code(:"-inf"), do: <<0, 0, 0, 0, 0, 0, 240, 255>>
  defp js_code(:NaN), do: <<0, 0, 0, 0, 0, 0, 248, 127>>
  defp js_code(code) when is_atom(code), do: js_code(Atom.to_string(code))
  defp js_code(code) when is_float(code), do: <<code::little-float64()>>
  defp js_code(code) when is_int32(code), do: <<code::int32()>>
  defp js_code(code) when is_int64(code), do: <<code::int64()>>
  defp js_code(code), do: raise(Mongo.Error.exception("invalid document: #{inspect(code)}"))

  defp embed(type, key, {iodata, size}), do: {[<<type, key::binary, 0x00, size + 4::int32()>> | iodata], byte_size(key) + size + 6}

  defp datetime_ms(%DateTime{calendar: Calendar.ISO, year: y, month: mo, day: d, hour: h, minute: mi, second: s, microsecond: {us, _}, utc_offset: uo, std_offset: so})
       when is_integer(y) and y >= 0 and mo in 1..12 and d in 1..28 and is_integer(us) and us >= 0 do
    days = :calendar.date_to_gregorian_days(y, mo, d) - @unix_epoch_days
    (days * 86_400 + h * 3600 + mi * 60 + s - uo - so) * 1000 + div(us, 1000)
  end

  # Days 29-31, negative years, other calendars and invalid microseconds take
  # the slower path, which also validates the date.
  defp datetime_ms(dt), do: DateTime.to_unix(dt, :millisecond)

  defp naive_ms(%NaiveDateTime{calendar: Calendar.ISO, year: y, month: mo, day: d, hour: h, minute: mi, second: s, microsecond: {us, _}})
       when is_integer(y) and y >= 0 and mo in 1..12 and d in 1..28 and is_integer(us) and us >= 0 do
    days = :calendar.date_to_gregorian_days(y, mo, d) - @unix_epoch_days
    (days * 86_400 + h * 3600 + mi * 60 + s) * 1000 + div(us, 1000)
  end

  defp naive_ms(dt), do: dt |> DateTime.from_naive!("Etc/UTC") |> DateTime.to_unix(:millisecond)

  defp date_ms(%Date{calendar: Calendar.ISO, year: y, month: mo, day: d}) when is_integer(y) and y >= 0 and mo in 1..12 and d in 1..28,
    do: (:calendar.date_to_gregorian_days(y, mo, d) - @unix_epoch_days) * 86_400_000

  defp date_ms(date) do
    NaiveDateTime.from_erl!({Date.to_erl(date), {0, 0, 0}}, 0, Calendar.ISO)
    |> DateTime.from_naive!("Etc/UTC")
    |> DateTime.to_unix(:millisecond)
  end

  defp invalid_doc(doc) do
    raise Mongo.Error.exception("invalid document containing atom and string keys: #{inspect(doc)}")
  end

  defp subtype(:generic), do: 0x00
  defp subtype(:function), do: 0x01
  defp subtype(:uuid_old), do: 0x03
  defp subtype(:uuid), do: 0x04
  defp subtype(:md5), do: 0x05
  defp subtype(int) when is_integer(int) and int in 0x80..0xFF, do: 0x80
end
