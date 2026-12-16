#!/usr/bin/env bash
# Benchmarks two commits of this repo in turns and prints medians.
#
#   bench/compare.sh <base-commit> <pr-commit> [rounds] [runs per round] [case ...]
#
# Each round runs every case (see EncBench.Cases in bench/encoder.exs) for both
# commits, alternating which goes first, so drift on the machine hits both alike.
# Needs a replica set at MONGO_URL (see bench/encoder.exs). Every run goes to
# bench/results.tsv, which is replaced on each invocation.
set -eu
base=$1; pr=$2; rounds=${3:-2}; runs=${4:-3}; shift $(( $# < 4 ? $# : 4 ))
root=$(git rev-parse --show-toplevel); out=$root/bench/results.tsv; work=$(mktemp -d)
trap 'for l in base pr; do git -C "$root" worktree remove --force "$work/$l" 2>/dev/null || true; done' EXIT
: >"$out"
for label in base pr; do
  ref=$([ "$label" = base ] && echo "$base" || echo "$pr")
  echo "# $label = $(git -C "$root" rev-parse --short "$ref")" | tee -a "$out"
  git -C "$root" worktree add -q --detach "$work/$label" "$ref"
  cp "$root/bench/encoder.exs" "$work/$label/encoder_bench.exs"
  (cd "$work/$label" && MIX_ENV=prod mix do deps.get + compile >/dev/null)
done
# The side that runs second in a round measured about 5% faster, so each
# round swaps which side goes first.
for round in $(seq 1 "$rounds"); do
  order=$([ $((round % 2)) = 1 ] && echo "base pr" || echo "pr base")
  for label in $order; do
    (cd "$work/$label" && MIX_ENV=prod mix run encoder_bench.exs "$label" "$runs" "$out" "$@" </dev/null)
  done
done
elixir -e '
median = fn l -> l = Enum.sort(l); n = length(l); (Enum.at(l, div(n - 1, 2)) + Enum.at(l, div(n, 2))) / 2 end
File.stream!(hd(System.argv()))
|> Stream.reject(&String.starts_with?(&1, "#"))
|> Enum.map(&(&1 |> String.trim() |> String.split("\t")))
|> Enum.group_by(fn [_label, name, bytes, docs, per_call, kind, _run, _ms] -> {name, bytes, docs, String.to_integer(per_call), kind} end)
|> Enum.sort_by(fn {{name, _, _, per_call, kind}, _} -> {name, per_call, kind} end)
|> Enum.each(fn {{name, bytes, docs, per_call, kind}, rows} ->
  m = fn label -> for([^label, _, _, _, _, _, _, ms] <- rows, do: String.to_float(ms)) |> median.() end
  IO.puts("#{name} (#{docs} docs of #{bytes} B, #{per_call} per call) #{kind}: base #{round(m.("base"))} ms, pr #{round(m.("pr"))} ms, #{Float.round(m.("base") / m.("pr"), 2)}x")
end)' "$out"
