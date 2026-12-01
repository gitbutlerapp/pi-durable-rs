#!/usr/bin/env bash
# Upstream activity per package: commits and changed lines (excluding tests) per month, last 6 months.
# Run from the pi clone. Writes plain text tables to stdout.
set -euo pipefail
packages=(chord durable ai codemode schema telemetry mcp agent coding-agent)
months=()
for i in 5 4 3 2 1 0; do months+=("$(date -d "$(date +%Y-%m-15) -$i month" +%Y-%m)"); done

printf "%-14s" "commits"
for m in "${months[@]}"; do printf "%9s" "$m"; done
printf "%9s\n" "total"
for p in "${packages[@]}"; do
	printf "%-14s" "$p"
	total=0
	for m in "${months[@]}"; do
		n=$(git log --no-merges --since="$m-01 00:00" --until="$(date -d "$m-01 +1 month" +%Y-%m-%d) 00:00" --format=%h -- "packages/$p" | wc -l | tr -d ' ')
		total=$((total + n))
		printf "%9s" "$n"
	done
	printf "%9s\n" "$total"
done

echo
printf "%-14s" "src lines +/-"
for m in "${months[@]}"; do printf "%14s" "$m"; done
printf "\n"
for p in "${packages[@]}"; do
	printf "%-14s" "$p"
	for m in "${months[@]}"; do
		stat=$(git log --no-merges --since="$m-01 00:00" --until="$(date -d "$m-01 +1 month" +%Y-%m-%d) 00:00" --numstat --format= -- "packages/$p/src" \
			| { grep -v '\.test\.' || true; } | awk '{a+=$1; d+=$2} END {printf "%d/%d", a, d}')
		printf "%14s" "$stat"
	done
	printf "\n"
done
