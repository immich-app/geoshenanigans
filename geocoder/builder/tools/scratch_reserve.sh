#!/usr/bin/env bash
# Usage: scratch_reserve.sh [--place-search <its status file>] [--compression <output dir>]
#
# The KiB the night's other writers may still add to the scratch volume, for
# the schedulers that share it (generate_patches.sh's reserve, the device
# search measurements' --scratch-reserve-kib). Until its status is written the
# place search may still write its indexes, their scratch and (through the
# compressor) their .zst: ~16 GB on a planet night. The compressor writes at
# most the bytes of the files it compresses (every .bin, the JSON files, the
# search indexes). The status is read before the files are counted: one
# written during the count would leave files it missed.
set -u

# What the place search may still write on a planet night, in KiB.
place_search_kib=$((16 * 1024 * 1024))
reserve=0
while [ $# -gt 0 ]; do
  case $1 in
    --place-search) [ -s "$2" ] || reserve=$((reserve + place_search_kib)) ;;
    --compression)
      reserve=$((reserve + $(find "$2" -type f \
        \( -name '*.bin' -o -name strings_layout.json -o -name poi_meta.json -o -name water_meta.json \
        -o -name attribution.json -o -name poi_attribution.json -o -path '*/search/*' \) \
        ! -name '*.zst' -printf '%s\n' | awk '{s += $1} END {printf "%d", (s + 1023) / 1024}'))) ;;
    *) echo "scratch_reserve.sh: unknown option $1" >&2; exit 2 ;;
  esac
  shift 2
done
echo "$reserve"
