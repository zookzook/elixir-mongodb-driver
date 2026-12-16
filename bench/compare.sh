#!/usr/bin/env bash
# Benchmarks two commits of this repo in turns and prints medians.
# Usage: bench/compare.sh <base-commit> <pr-commit> [rounds] [runs per round]
# Needs MongoDB at MONGO_URL (see bench/encoder.exs). Writes bench/results.tsv, replacing any earlier results.
set -eu
base=$1; pr=$2; rounds=${3:-2}; runs=${4:-3}
root=$(git rev-parse --show-toplevel); out=$root/bench/results.tsv; work=$(mktemp -d)
: >"$out"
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
median = fn l -> l = Enum.sort(l); n = length(l); (Enum.at(l, div(n - 1, 2)) + Enum.at(l, div(n, 2))) / 2 end
File.stream!(hd(System.argv()))
|> Enum.map(&(&1 |> String.trim() |> String.split("\t")))
|> Enum.group_by(fn [_label, shape, kind, batch, _run, _ms] -> {shape, kind, String.to_integer(batch)} end)
|> Enum.sort()
|> Enum.each(fn {{shape, kind, batch}, rows} ->
  m = fn label -> for([^label, _, _, _, _, ms] <- rows, do: String.to_float(ms)) |> median.() end
  IO.puts("#{shape} #{kind} #{batch}: base #{round(m.("base"))} ms, pr #{round(m.("pr"))} ms, #{Float.round(m.("base") / m.("pr"), 2)}x")
end)' "$out"
for label in base pr; do git -C "$root" worktree remove --force "$work/$label"; done
