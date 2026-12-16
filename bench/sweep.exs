# How encoding cost depends on document shape, document size and documents per insert.
#
#   mix run bench/sweep.exs <label> <runs> <out.tsv>
#
# Writes tab-separated rows. Part 1 (docs per insert): label, shape, doc bytes,
# docs, docs per insert, run, encode ms, insert_many ms, for a 6 KB nested
# lesson-like document and a 6 KB flat one. Part 2 (doc size): label, "size",
# doc bytes, docs, docs per insert, run, encode ms, insert_many ms, for nested
# documents from 0.5 KB to 25 KB, about 40 MB of documents each.
# Needs a replica set at MONGO_URL; drops and refills the collection encoder_sweep.
[variant, runs, out] = System.argv()
runs = String.to_integer(runs)
url = System.get_env("MONGO_URL", "mongodb://127.0.0.1:27017,127.0.0.1:27018,127.0.0.1:27019/bench?replicaSet=rs0")
{:ok, conn} = Mongo.start_link(url: url, pool_size: 1)
Process.sleep(2000)
file = File.open!(out, [:append])

card = fn i, j ->
  %{
    "_id" => "c#{i}-#{j}",
    "type" => "card",
    "position" => j,
    "title" => "Card #{j} of #{i}",
    "updatedAt" => DateTime.from_unix!(1_700_000_000 + i * 60 + j),
    "attributes" => %{"color" => "blue", "collapsed" => false, "width" => 12, "tags" => ["a", "b#{j}"]},
    "value" => %{
      "type" => "doc",
      "content" => [
        %{"type" => "paragraph", "content" => [%{"type" => "text", "text" => String.duplicate("lesson text #{j} ", 6)}]},
        %{"type" => "bulletList", "content" => [%{"type" => "listItem", "content" => [%{"type" => "text", "text" => "item #{i}"}]}]}
      ]
    }
  }
end

doc = fn cards, i ->
  %{"lessonId" => "l#{i}", "ownerId" => "o#{rem(i, 97)}", "version" => i, "createdAt" => DateTime.from_unix!(1_700_000_000 + i),
    "cards" => Enum.map(1..cards, &card.(i, &1))}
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

flat = fn i -> %{"lessonId" => "l#{i}", "version" => i, "body" => String.duplicate("x", 6000)} end
for {shape, gen} <- [{"nested", &doc.(12, &1)}, {"flat", flat}], batch <- [100, 1000, 4000] do
  bytes = gen.(1) |> BSON.encode() |> IO.iodata_length()
  n = 16_000
  prep = fn -> Enum.map(1..n, gen) |> Enum.chunk_every(batch) end
  enc = fn chunks -> Enum.each(chunks, fn c -> [insert: "encoder_sweep", documents: c, writeConcern: %{w: 1}] |> BSON.Encoder.document() |> IO.iodata_length() end) end
  ins = fn chunks -> Enum.each(chunks, &Mongo.insert_many!(conn, "encoder_sweep", &1, w: 1)) end
  measure.(prep, enc)
  for run <- 1..runs do
    e = measure.(prep, enc)
    Mongo.drop_collection(conn, "encoder_sweep", w: 1)
    i = measure.(prep, ins)
    line = Enum.join([variant, shape, bytes, n, batch, run, Float.round(e / 1000, 1), Float.round(i / 1000, 1)], "\t")
    IO.puts(file, line)
    IO.puts(line)
  end
end

for cards <- [1, 4, 12, 25, 50] do
  bytes = doc.(cards, 1) |> BSON.encode() |> IO.iodata_length()
  n = div(40_000_000, bytes)
  batch = min(1000, div(16_000_000, bytes))
  prep = fn -> Enum.map(1..n, &doc.(cards, &1)) |> Enum.chunk_every(batch) end
  enc = fn chunks -> Enum.each(chunks, fn c -> [insert: "encoder_sweep", documents: c, writeConcern: %{w: 1}] |> BSON.Encoder.document() |> IO.iodata_length() end) end
  ins = fn chunks -> Enum.each(chunks, &Mongo.insert_many!(conn, "encoder_sweep", &1, w: 1)) end
  measure.(prep, enc)
  for run <- 1..runs do
    e = measure.(prep, enc)
    Mongo.drop_collection(conn, "encoder_sweep", w: 1)
    i = measure.(prep, ins)
    line = Enum.join([variant, "size", bytes, n, batch, run, Float.round(e / 1000, 1), Float.round(i / 1000, 1)], "\t")
    IO.puts(file, line)
    IO.puts(line)
  end
end
