# Encoder benchmark for BSON.Encoder and Mongo.insert_many/4.
#
#   mix run bench/encoder.exs <label> <runs> <out.tsv> [case ...]
#
# Runs every case in EncBench.Cases (or only the named ones) and appends one
# tab-separated row per run to out.tsv:
#
#   label  case  doc_bytes  docs  per_call  kind  run  ms
#
# kind is "encode" (BSON.Encoder.encode/1 on each document, as Mongo.Messages
# encodes the documents of an insert_many call; the command document and the
# message around them are not encoded) or "insert_many" (Mongo.insert_many/4,
# w: 1). Each run starts in a fresh process that builds its own documents,
# without running the encoder, so no run inherits another's heap.
# Needs a replica set at MONGO_URL (default: a local 3-node set rs0 on
# 27017-27019); drops and refills the collection encoder_bench.
# bench/compare.sh runs it for two commits in turns and prints medians.

defmodule EncBench.Docs do
  @moduledoc """
  Deterministic documents of a given shape and approximate encoded size.

    * `:flat`   - one integer and one padding string
    * `:fields` - 16 mixed fields (strings, ints, float, bool, datetimes, a
                  small map and arrays) plus padding, like an app record
    * `:wide`   - 40 small integer and string fields plus padding
    * `:nested` - modelled on a lesson plan: about 20 top-level fields and
                  cards, each with nested attributes, an HTML string and a
                  rich-text tree several levels deep. It grows by adding cards.

  The padded shapes are exactly `bytes` long once the driver adds `_id`; a
  nested document is the smallest number of cards that reaches `bytes`.

  generator/3 measures sizes with BSON.encode/1 when it is called, so the
  function it returns, which builds document `i` (1 to `docs`), runs no
  encoder code.
  """

  def generator(:nested, bytes, _docs) do
    cards = Enum.find(1..1000, &(size(nested(1, &1)) >= bytes))
    &nested(&1, cards)
  end

  def generator(shape, bytes, docs) do
    pads = 1..docs |> Enum.map(&pad_length(base(shape, &1), bytes)) |> List.to_tuple()
    &Map.put(base(shape, &1), "pad", String.duplicate("x", elem(pads, &1 - 1)))
  end

  def size(doc), do: doc |> Map.put("_id", BSON.ObjectId.new(1, 1, 1, 1)) |> BSON.encode() |> IO.iodata_length()

  defp pad_length(doc, bytes) do
    missing = bytes - size(doc)
    if missing < 0, do: raise(ArgumentError, "#{inspect(doc)} is larger than #{bytes} bytes")
    missing
  end

  defp base(:flat, i), do: %{"i" => i, "pad" => ""}

  defp base(:fields, i) do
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

  defp base(:wide, i) do
    Map.new(1..39, fn k -> if rem(k, 2) == 0, do: {"f#{k}", i + k}, else: {"s#{k}", "v#{k}"} end)
    |> Map.put("pad", "")
  end

  @words ~w(students will read the text and discuss main idea with a partner then write two paragraphs about sea turtles using details from notes review vocabulary sequence first next last)

  defp words(i, n), do: Enum.map_join(0..(n - 1), " ", fn k -> Enum.at(@words, rem(i * 7 + k * 3, length(@words))) end)
  defp hex24(i, salt), do: :crypto.hash(:md5, <<i::32, salt::32>>) |> Base.encode16(case: :lower) |> binary_part(0, 24)
  defp at(i, s), do: DateTime.from_unix!(1_765_000_000 + i * 13 + s, :second) |> DateTime.truncate(:millisecond) |> then(&%{&1 | microsecond: {0, 3}})

  defp html(i, k) do
    paras = :erlang.phash2({i, k, :p}, 4) + 1
    body = Enum.map_join(1..paras, "", fn p -> "<p>" <> words(i + p + k, 6 + :erlang.phash2({i, p, k}, 16)) <> "</p>" end)
    ~s(<div data-cc-tiptap-html style="white-space: pre-wrap; white-space: break-spaces;">) <> body <> "</div>"
  end

  defp attachment(i, k) do
    %{"icon" => nil, "id" => hex24(i, 900 + k), "isWriteable" => nil, "mimetype" => nil, "size" => nil, "title" => words(i + k, 5), "type" => "link", "url" => "https://docs.example.com/d/" <> hex24(i, 950 + k) <> "/edit"}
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

  defp nested(i, n) do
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
        "json" => %{"content" => Enum.map(0..rem(n, 3), &prose(i, &1)), "type" => "doc"}
      },
      "schemaVersion" => 2,
      "title" => words(i, 4),
      "titleMeta" => nil,
      "updatedAt" => at(i, 60),
      "updatedByUserIds" => [hex24(i, 2)],
      "usedAs" => "lesson",
      "version" => rem(i, 9),
      "versionNarrative" => %{
        "actionId" => hex24(i, 8),
        "actionName" => "LESSON_UNIFIED_UPDATE",
        "description" => "Edited 1 card, adding 11 words.",
        "title" => "Edited Lesson",
        "titleForAnalytics" => "Lesson - Edit Cards",
        "updatedAt" => at(i, 59),
        "userId" => hex24(i, 2)
      }
    }
  end
end

defmodule EncBench.Cases do
  @moduledoc """
  {name, shape, doc bytes, docs, docs per insert_many call}. Batches stay
  under MongoDB's 48 MB message limit.
  """
  def all do
    [
      # 512-byte documents: the size in the original report.
      {"flat_512", :flat, 512, 100_000, [1_000, 10_000]},
      {"fields_512", :fields, 512, 100_000, [1_000, 10_000]},
      {"wide_512", :wide, 512, 100_000, [1_000, 10_000]},
      # Same 6 KB, flat or nested, at growing docs per call.
      {"flat_6k", :flat, 6_000, 16_000, [100, 1_000, 4_000]},
      {"nested_6k", :nested, 6_000, 16_000, [100, 1_000, 4_000]},
      # Nested documents of growing size, about 40 MB of documents each.
      {"nested_2k", :nested, 2_000, 20_000, [1_000]},
      {"nested_12k", :nested, 12_000, 3_300, [1_000]},
      {"nested_25k", :nested, 25_000, 1_600, [600]}
    ]
  end
end

[label, runs, out | names] = System.argv()
runs = String.to_integer(runs)
cases = if names == [], do: EncBench.Cases.all(), else: Enum.filter(EncBench.Cases.all(), &(elem(&1, 0) in names))
url = System.get_env("MONGO_URL", "mongodb://127.0.0.1:27017,127.0.0.1:27018,127.0.0.1:27019/bench?replicaSet=rs0")
coll = "encoder_bench"

# This repo's config/config.exs turns command logging on, and the driver builds
# each log line, inspecting every document, in the calling process: that would
# be timed as part of insert_many. Use the driver's default (off) instead.
Application.put_env(:mongodb_driver, :log, false)

{:ok, conn} = Mongo.start_link(url: url, pool_size: 1)
%{"version" => mongodb} = Mongo.command!(conn, buildInfo: 1)
file = File.open!(out, [:append])
header = "# #{label}: OTP #{System.otp_release()}, Elixir #{System.version()}, MongoDB #{mongodb}, #{System.schedulers_online()} schedulers"
IO.puts(file, header)
IO.puts(header)

# Code 26 is "namespace not found", which servers before 7.0 return for a missing collection.
reset = fn ->
  case Mongo.drop_collection(conn, coll, w: 1) do
    :ok -> :ok
    {:error, %Mongo.Error{code: 26}} -> :ok
  end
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

kinds = [
  {"encode", fn chunks -> Enum.each(chunks, fn chunk -> Enum.each(chunk, &(&1 |> BSON.Encoder.encode() |> IO.iodata_length())) end) end},
  {"insert_many", fn chunks -> Enum.each(chunks, &Mongo.insert_many!(conn, coll, &1, w: 1)) end}
]

for {name, shape, bytes, docs, per_calls} <- cases, per_call <- per_calls, {kind, work} <- kinds do
  gen = EncBench.Docs.generator(shape, bytes, docs)
  doc_bytes = div(Enum.sum(Enum.map(1..100, &EncBench.Docs.size(gen.(&1)))), 100)
  # insert_many adds the _id itself; the encode kind adds it as insert_many would.
  add_id = if kind == "encode", do: &Map.put(&1, "_id", Mongo.object_id()), else: & &1
  prepare = fn -> 1..docs |> Enum.map(&add_id.(gen.(&1))) |> Enum.chunk_every(per_call) end

  # One unrecorded warm-up run, then the measured ones, each on an empty collection.
  for run <- 0..runs do
    reset.()
    ms = Float.round(measure.(prepare, work) / 1000, 1)

    if run > 0 do
      line = Enum.join([label, name, doc_bytes, docs, per_call, kind, run, ms], "\t")
      IO.puts(file, line)
      IO.puts(line)
    end
  end
end
