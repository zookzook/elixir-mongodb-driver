#!/usr/bin/env bash
# Benchmarks two commits of this repo in turns and prints medians.
# Usage: bench/compare.sh <base-commit> <pr-commit> [rounds] [runs per round]
# Needs MongoDB at MONGO_URL (see bench/encoder.exs). Writes bench/results.jsonl.
set -eu
base=$1; pr=$2; rounds=${3:-2}; runs=${4:-3}
root=$(git rev-parse --show-toplevel); out=$root/bench/results.jsonl; work=$(mktemp -d)
for label in base pr; do
  ref=$([ "$label" = base ] && echo "$base" || echo "$pr")
  git -C "$root" worktree add -q "$work/$label" "$ref"
  cp "$root/bench/encoder.exs" "$work/$label/encoder_bench.exs"
  (cd "$work/$label" && MIX_ENV=prod mix do deps.get, compile >/dev/null)
done
for round in $(seq 1 "$rounds"); do
  for shape in ${SHAPES:-one_string typical many_fields card_stack}; do
    for label in base pr; do
      (cd "$work/$label" && MIX_ENV=prod mix run encoder_bench.exs "$label" "$shape" "$runs" "$out" </dev/null >/dev/null)
    done
  done
done
elixir -e '
rows = File.stream!(hd(System.argv())) |> Enum.map(&Regex.named_captures(~r/"variant":"(?<v>\w+)","shape":"(?<s>\w+)","kind":"(?<k>\w+)","batch":(?<b>\d+),"run":\d+,"ms":(?<ms>[\d.]+)/, &1))
median = fn l -> l = Enum.sort(l); n = length(l); if rem(n, 2) == 1, do: Enum.at(l, div(n, 2)), else: (Enum.at(l, div(n, 2) - 1) + Enum.at(l, div(n, 2))) / 2 end
rows |> Enum.group_by(&{&1["s"], &1["k"], String.to_integer(&1["b"])}) |> Enum.sort() |> Enum.each(fn {{s, k, b}, rs} ->
  m = fn v -> rs |> Enum.filter(&(&1["v"] == v)) |> Enum.map(&String.to_float(&1["ms"])) |> median.() end
  IO.puts("#{s} #{k} #{b}: base #{round(m.("base"))} ms, pr #{round(m.("pr"))} ms, #{Float.round(m.("base") / m.("pr"), 2)}x")
end)' "$out"
for label in base pr; do git -C "$root" worktree remove --force "$work/$label"; done
