# Encoder benchmark for BSON.Encoder and Mongo.insert_many/4.
#
#   mix run bench/encoder.exs <label> <shape> <runs> <out.tsv>
#
# shape: one_string | typical | many_fields | card_stack. Needs a MongoDB
# replica set at MONGO_URL (default: a local 3-node set rs0 on 27017-27019).
# bench/compare.sh runs it for two commits in turns and prints medians.

defmodule EncBench.Fixtures do
  @moduledoc """
  Deterministic document shapes. Every document encodes to exactly 512 BSON
  bytes once the driver adds its `_id`.

    * `:one_string` - an integer and one padding string (2 fields + _id)
    * `:typical`    - 16 mixed fields: strings, ints, float, bool, datetime,
                      a nested map and a short array, like an app record
    * `:many_fields`- 40 small integer and short string fields
    * `:card_stack` - modelled on a real lesson-plan document (median about
                      3.3 KB): ~20 top-level fields, 2-6 cards each with a
                      nested attributes map and an HTML string, a nested
                      rich-text tree 5 levels deep, ObjectIds and datetimes.
                      Sizes vary by document; it is not padded to 512 bytes.
  """
  @target 512

  def docs(shape, n), do: Enum.map(1..n, &doc(shape, &1))

  def doc(:card_stack, i), do: card_stack(i)

  def doc(shape, i) do
    base = base(shape, i)
    pad_to(base, @target)
  end

  defp base(:one_string, i), do: %{"i" => i, "pad" => ""}

  defp base(:typical, i) do
    %{
      "user_id" => i,
      "org_id" => rem(i, 97),
      "name" => "User #{i}",
      "email" => "user#{i}@example.com",
      "active" => rem(i, 2) == 0,
      "score" => i * 1.5,
      "created_at" => DateTime.from_unix!(1_700_000_000 + i),
      "updated_at" => DateTime.from_unix!(1_700_100_000 + i),
      "tags" => ["a", "b", "c", "d"],
      "counts" => [1, 2, 3, 4, 5],
      "address" => %{"street" => "#{i} Main St", "city" => "Springfield", "zip" => "12345"},
      "settings" => %{"theme" => "dark", "lang" => "en", "tz" => "UTC"},
      "role" => "member",
      "plan" => "pro",
      "version" => 3,
      "pad" => ""
    }
  end

  defp base(:many_fields, i) do
    Map.new(1..39, fn k ->
      if rem(k, 2) == 0, do: {"f#{k}", i + k}, else: {"s#{k}", "v#{k}"}
    end)
    |> Map.put("pad", "")
  end

  @words ~w(students will read the text and discuss main idea with a partner then write two paragraphs about sea turtles using details from notes review vocabulary sequence first next last)

  defp words(i, n), do: Enum.map_join(0..(n - 1), " ", fn k -> Enum.at(@words, rem(i * 7 + k * 3, length(@words))) end)
  defp hex24(i, salt), do: :crypto.hash(:md5, <<i::32, salt::32>>) |> Base.encode16(case: :lower) |> binary_part(0, 24)
  defp oid(i, salt), do: %BSON.ObjectId{value: :crypto.hash(:md5, <<i::32, salt::32>>) |> binary_part(0, 12)}
  defp at(i, s), do: DateTime.from_unix!(1_765_000_000 + i * 13 + s, :second) |> DateTime.truncate(:millisecond) |> then(&%{&1 | microsecond: {0, 3}})

  defp html(i, k) do
    paras = :erlang.phash2({i, k, :p}, 4) + 1
    body = Enum.map_join(1..paras, "", fn p -> "<p>" <> words(i + p + k, 6 + :erlang.phash2({i, p, k}, 16)) <> "</p>" end)
    ~s(<div data-cc-tiptap-html style="white-space: pre-wrap; white-space: break-spaces;">) <> body <> "</div>"
  end

  defp attachment(i, k) do
    %{"icon" => nil, "id" => hex24(i, 900 + k), "isWriteable" => nil, "mimetype" => nil, "size" => nil,
      "title" => words(i + k, 5), "type" => "link", "url" => "https://docs.example.com/d/" <> hex24(i, 950 + k) <> "/edit"}
  end

  defp card(i, k) do
    %{
      "attributes" => %{
        "attachments" => if(rem(i + k, 4) == 0, do: Enum.map(0..rem(i, 3), &attachment(i, k * 10 + &1)), else: []),
        "color" => Enum.at(~w(red orange yellow purple magenta navy), rem(i + k, 6)),
        "commentIds" => [],
        "comments" => [],
        "isPublic" => false,
        "parentCardId" => hex24(i, 100 + k),
        "position" => k * 1000,
        "rationale" => nil,
        "title" => words(i + k, 2 + rem(k, 3)),
        "value" => html(i, k)
      },
      "id" => hex24(i, 200 + k),
      "type" => "card-title-value-html"
    }
  end

  defp prose(i, k) do
    %{
      "attrs" => %{"commentIds" => [], "id" => hex24(i, 200 + k), "isPublic" => false, "parentCardId" => hex24(i, 100 + k)},
      "content" => [
        %{"attrs" => %{"color" => "red"}, "content" => [%{"text" => words(i + k, 2), "type" => "text"}], "type" => "cardTitle"}
        | Enum.map(1..(rem(i + k, 3) + 1), fn p -> %{"content" => [%{"text" => words(i + p, 6 + rem(p * i, 9)), "type" => "text"}], "type" => "paragraph"} end)
      ],
      "type" => "titledCard"
    }
  end

  defp card_stack(i) do
    n = :erlang.phash2({i, :n}, 6) + 1 + div(:erlang.phash2({i, :m}, 100), 85) * 6
    %{
      "_revisedBySessionId" => hex24(i, 1),
      "_revisedByUserId" => hex24(i, 2),
      "_revision" => rem(i, 120),
      "cachedDates" => ["2026-12-" <> String.pad_leading(Integer.to_string(rem(i, 28) + 1), 2, "0")],
      "cards" => Enum.map(0..(n - 1), &card(i, &1)),
      "courseId" => hex24(i, 3),
      "extracted" => %{"cardCommentIds" => [], "standards" => []},
      "insertedAt" => at(i, 0),
      "parentCardStack" => %{"courseId" => nil, "id" => hex24(i, 4), "ownerIds" => [hex24(i, 5)], "planbookId" => nil, "source" => "template", "version" => 7},
      "planbookId" => hex24(i, 6),
      "proseMirror" => %{
        "articulatedState" => ~s({"bunchIds":[") <> hex24(i, 7) <> ~s("],"signedCounts":[) <> Integer.to_string(rem(i, 90)) <> "]}",
        "json" => %{"content" => Enum.map(0..(rem(n, 3)), &prose(i, &1)), "type" => "doc"}
      },
      "schemaVersion" => 2,
      "title" => words(i, 4),
      "titleMeta" => nil,
      "updatedAt" => at(i, 60),
      "updatedByUserIds" => [hex24(i, 2)],
      "usedAs" => "lesson",
      "version" => rem(i, 9),
      "versionNarrative" => %{
        "actionId" => hex24(i, 8), "actionName" => "LESSON_UNIFIED_UPDATE", "description" => "Edited 1 card, adding 11 words.",
        "title" => "Edited Lesson", "titleForAnalytics" => "Lesson - Edit Cards", "updatedAt" => at(i, 59), "userId" => hex24(i, 2)
      }
    }
  end

  def card_stack_sizes(n), do: Enum.map(1..n, &(card_stack(&1) |> Map.put("_id", oid(&1, 0)) |> BSON.encode() |> IO.iodata_length()))

  defp size(doc), do: doc |> Map.put("_id", BSON.ObjectId.new(1, 1, 1, 1)) |> BSON.encode() |> IO.iodata_length()

  defp pad_to(doc, target) do
    missing = target - size(doc)
    if missing < 0, do: raise("#{inspect(doc)} is larger than #{target} bytes")
    doc = Map.put(doc, "pad", String.duplicate("x", missing))
    ^target = size(doc)
    doc
  end
end

[variant, shape, runs, out] = System.argv()
shape = String.to_atom(shape)
runs = String.to_integer(runs)
# Card stacks average about 5 KB, so fewer of them, and batches that stay under
# MongoDB's 48 MB message limit.
{total, batch_sizes} = if shape == :card_stack, do: {30_000, [1_000, 5_000]}, else: {100_000, [1_000, 10_000, 50_000]}
url = System.get_env("MONGO_URL", "mongodb://127.0.0.1:27017,127.0.0.1:27018,127.0.0.1:27019/bench?replicaSet=rs0")

{:ok, conn} = Mongo.start_link(url: url, pool_size: 1)
Process.sleep(2000)
file = File.open!(out, [:append])

# The benchmark drops and refills this collection, so it uses a name of its own.
coll = "encoder_bench"
# Code 26 is "collection not found", which older servers return when dropping one that doesn't exist.
reset = fn ->
  case Mongo.drop_collection(conn, coll, w: 1) do
    :ok -> :ok
    {:error, %Mongo.Error{code: 26}} -> :ok
  end
end

# One tab-separated line per run: label, shape, kind, batch, run, ms.
record = fn kind, batch, run, us ->
  line = Enum.join([variant, shape, kind, batch, run, Float.round(us / 1000, 1)], "\t")
  IO.puts(file, line)
  IO.puts(line)
end

measure = fn prepare, work ->
  Task.async(fn ->
    input = prepare.()
    :erlang.garbage_collect()
    {us, _} = :timer.tc(fn -> work.(input) end)
    us
  end)
  |> Task.await(:infinity)
end

# Encoder only: the insert command for each chunk, encoded and measured exactly
# as Mongo.Messages.encode/2 does before it is written to the socket.
encode_prepare = fn batch ->
  fn -> EncBench.Fixtures.docs(shape, total) |> Enum.map(&Map.put(&1, "_id", Mongo.object_id())) |> Enum.chunk_every(batch) end
end
encode_work = fn chunks ->
  Enum.each(chunks, fn c -> [insert: coll, documents: c, writeConcern: %{w: 1}] |> BSON.Encoder.document() |> IO.iodata_length() end)
end

# End to end: Mongo.insert_many/4 per chunk, w: 1.
insert_prepare = fn batch -> fn -> EncBench.Fixtures.docs(shape, total) |> Enum.chunk_every(batch) end end
insert_work = fn chunks -> Enum.each(chunks, &Mongo.insert_many!(conn, coll, &1, w: 1)) end

for batch <- batch_sizes do
  measure.(encode_prepare.(batch), encode_work)
  for run <- 1..runs, do: record.("encode", batch, run, measure.(encode_prepare.(batch), encode_work))

  reset.()
  measure.(insert_prepare.(batch), insert_work)
  for run <- 1..runs do
    reset.()
    record.("insert_many", batch, run, measure.(insert_prepare.(batch), insert_work))
  end
end
