#!/usr/bin/env bash

PATCH_WINDOW_KEY='^(configurations[.]json|checksums[.]sha256)$|[.]gcpatch$'

retention_cutoff() {
  date -u -d "$1 -$2 days +1 day" +%Y-%m-%d
}

prunable_patch_window_keys() {
  awk -v key="$PATCH_WINDOW_KEY" '$0 !~ key'
}

# Compare the wire checksum inventory with the dated listing. A hop needs
# every patch published for that build, including those for other selections.
patch_hop_complete() {
  local keys=$1 checksums=$2 patches
  patches=$(awk '$2 ~ /^\.\/.*\.gcpatch$/ {print substr($2, 3)}' <<< "$checksums")
  [ -n "$patches" ] || return 1

  cmp -s \
    <(printf '%s\n' configurations.json checksums.sha256 "$patches" | LC_ALL=C sort -u) \
    <(awk -v key="$PATCH_WINDOW_KEY" '$0 ~ key' <<< "$keys" | LC_ALL=C sort -u)
}
