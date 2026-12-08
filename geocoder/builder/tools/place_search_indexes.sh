#!/usr/bin/env bash
# Usage: place_search_indexes.sh <output dir> <place-search> <its build's status file> <seconds> [<option>...]
#
# The nightly's place search indexes (build_search_indexes.py), built in the
# background from build-index's exit, beside compression and the patches.
# Waits for place-search's build (its status file, the exit status written
# last; at most 30 minutes), then builds the indexes, stopped past <seconds>.
# Compression waits for this script's own status before it takes their files
# (compress_index.py --late-search), so a build that hangs must end; one
# stopped, or ended by a signal, may have left an index half-written, so every
# index goes with it (their clients build theirs on the device). Whatever ends
# the build, what it started ends first, and is gone (a zombie aside): timeout
# signals its process group only when <seconds> pass, and a
# build_search_indexes.py that ended by itself (a signal, an OOM kill) leaves
# its place-search builds running, which could write an index after the
# removal. Their scratch (the selections' file sets and place-search's spills)
# goes in a dir of this script's own under $TMPDIR, removed however the build
# ends: a stopped build_search_indexes.py removes none of its own. The exit
# status is build_search_indexes.py's, 124 past <seconds>, 128 + the signal
# that ended it, or 1 when place-search was not built or the scratch dir could
# not be made. Options after <seconds> go to build_search_indexes.py (a host
# build's --full).
# --device-budgets <result.json> runs the device measurements under the same tool wait,
# process-group timeout and scratch cleanup. Its input is read-only, including shipped cores.
# A <seconds> of 0 sets no limit (timeout's own rule): the nightly's device measurements, whose
# builds have deadlines of their own and whose session the compress step ends.
set -uo pipefail

out=$1
binary=$2
build_status=$3
limit=$4
start=$(date +%s)
shift 4
script=build_search_indexes.py
label="place search indexes"
scratch_prefix=place-search-indexes
if [ "${1:-}" = --device-budgets ]; then
  script=search_budgets.py
  label="device search measurements"
  scratch_prefix=device-search-indexes
  shift
fi

waited=0
until [ -s "$build_status" ]; do
  if [ "$waited" -ge 1800 ]; then
    echo "::error::place-search was not built within 30 minutes; no $label"
    exit 1
  fi
  sleep 1
  waited=$((waited + 1))
done
if [ "$(cat "$build_status")" != 0 ]; then
  echo "::error::Building place-search failed; no $label"
  exit 1
fi

if ! scratch=$(mktemp -d "${TMPDIR:-/tmp}/$scratch_prefix-XXXXXX"); then
  echo "::error::No scratch dir for the $label; none is built"
  exit 1
fi
status=0
# timeout leads a process group of its own: its pid.
TMPDIR=$scratch timeout -k 60 "$limit" python3 "$(dirname "$0")/$script" "$out" "$binary" "$@" &
group=$!
wait "$group" || status=$?
kill -KILL -- "-$group" 2> /dev/null || true
for _ in $(seq 600); do
  ps -e -o pgid= -o stat= | awk -v g="$group" '$1 == g && $2 !~ /^Z/ { found = 1 } END { exit !found }' || break
  sleep 0.1
done
rm -rf "$scratch"
if [ "$status" = 124 ] || [ "$status" = 137 ]; then
  status=124
  if [ "$script" = build_search_indexes.py ]; then rm -rf "$out"/*/search; fi
  echo "::error::The $label took over ${limit}s and were stopped; none is published"
elif [ "$status" -gt 128 ]; then
  if [ "$script" = build_search_indexes.py ]; then rm -rf "$out"/*/search; fi
  echo "::error::The $label build was ended by signal $((status - 128)); none is published"
fi
echo "${label^} done in $(($(date +%s) - start))s (exit status $status)"
exit "$status"
