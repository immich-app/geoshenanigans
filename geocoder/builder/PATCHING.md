# Geocoder Incremental Patch System

## Goal

Produce small patch files nightly so users can update their geocoder index without
re-downloading the full dataset. A user starting from any build can apply patches
in sequence and arrive at output **byte-identical** to a fresh build.

## Current Status

### What Works
- **Deterministic builds**: Same PBF always produces byte-identical output (verified on Germany, Europe, and Planet)
- **Single-patch application**: Verified on both Europe and Planet — every file byte-identical
- **Sequential patching**: Verified on planet with 3 distinct weekly snapshots (Mar 9 → Mar 16 → Mar 23) — **PASS**; with the v5 tools on three daily planets (Oct 4 → 5 → 6), every variant applied stacked in a client-shaped tree — **PASS** (126/126)
- **Custom patch format**: Merge sequences, string-level diffs, parent-aware coordinate merges, secondary ID matching, cell corrections — fully custom diff/apply logic (only zstd for transport compression)

## Tested Patch Sizes

### One day on planet (2026-10-05 → 10-06)

Compressed `.gcpatch` bytes a client downloads for one day of OSM edits, per
selection (sum of its variant dirs). Every patch rebuilds the new day
byte-identically, alone and stacked on the previous day's patch. "Before"
is the v4 tools on the same data; v6 is GCPATCH v6 with the builder of that
time (admin-minimal keeps stable slots, unshipped POI names stay out of the
pool); v7 is GCPATCH v7 (every variant dir patches alone) with POI
tombstones kept to the tiers that held the record.

| Selection | Before | v5 | v6 | v7 |
|-----------|--------|----|----|----|
| planet full + q2.5 + poi/all | 173.5 MiB | 4.76 MiB | 4.52 MiB | **4.49 MiB** |
| planet full + uncapped + poi/all | 253.8 MiB | 5.56 MiB | 5.32 MiB | **5.28 MiB** |
| planet admin + q2.5 + poi/major | 65.6 MiB | 0.45 MiB | 0.45 MiB | **0.35 MiB** |
| planet admin-minimal | 48.2 MiB | 0.61 MiB | 0.14 MiB | **0.12 MiB** |
| europe full + q2.5 + poi/all | 74.5 MiB | 2.16 MiB | 2.05 MiB | **2.04 MiB** |
| europe admin + q2.5 + poi/major | 28.8 MiB | 0.15 MiB | 0.15 MiB | **0.13 MiB** |
| north-america no-addresses + q2.5 | 9.6 MiB | 0.47 MiB | 0.43 MiB | **0.43 MiB** |
| all 126 variant dirs (what CI uploads) | 1094 MiB | 20.9 MiB | 18.8 MiB | **18.3 MiB** |

Most of the old bytes were bookkeeping the patcher can derive:
- offset fixups travel as runs of one shift (one edit shifts every later
  node_offset / vertex_offset by the same amount)
- place nodes and postal polygons merge instead of being re-sent whole
- the postcode centroid cell index, the admin / POI / place corrections and
  (v6) the street / addr / interp entry corrections travel as per-cell lost /
  gained ids (since v13 no place cell index travels: the reader derives it;
  since v19 no postcode centroid one: the patcher writes it beside the
  centroids)
- a replaced record keeps its unchanged geometry, an edited one keeps its
  unchanged head and tail
- far merge jumps need a run of matches behind them (duplicates no longer
  re-send thousands of records); POI entries remap their interior flag

### GCPATCH v8 on planet (2026-10-11 → 12 and 10-12 → 13)

v8 matches street / interp / addr records across days by one stable entity
key per record instead of by content. On the published stable-slot days the
key is the slot: `geocoder-diff --identity-slots` takes it from the records,
a live record's index and none for a tombstone (`tools/identity_sidecar.h`).
`geocoder-diff --identity` reads the keys from sidecar files instead, one u32
per record. Measured 2026-10-14 on planet/full of the
published days against the nightly's v7 patches (cold cache, `geocoder-patch`
on 1 core, every apply byte-identical to the new day):

| planet/full | v7 patch | v8 patch | v7 apply CPU | v8 apply CPU | v7 diff CPU / RSS | v8 diff CPU / RSS |
|-------------|----------|----------|--------------|--------------|-------------------|-------------------|
| 10-12 → 13 | 3.73 MiB | **3.29 MiB** (−11.8%) | 212 s | **167 s** (−21%) | 388 s / 39.5 GiB | 221 s / 24.9 GiB |
| 10-11 → 12 | 2.78 MiB | **2.46 MiB** (−11.6%) | 209 s | **165 s** (−21%) | 390 s / 36.7 GiB | 211 s / 24.9 GiB |

planet/quality/uncapped and planet/poi/all patch to within a few bytes of v7
(no street / interp / addr records). Without either option the families merge
by content as in v7, with the rest of the v8 format. The nightly diffs every
variant by slot: `tools/generate_patches.sh` passes `--identity-slots` (each
day is built with `--prev-output` from the last). A family one of the days
has no record of merges by content, and so does one whose `--identity`
sidecar the diff rejects, with a warning that names it.

The tables below predate all of these changes.

### GCPATCH v19 on planet (2026-10-18 → 10-19)

v19 merges the postcode centroids as the packed files' logical rows, in cell
order, where v18 sent a sparse delta of their slots and a cell list delta of
their index. Measured 2026-11-17 over the 90 variant dirs of the two days,
each side's own `generate_patches.sh` and tools (every variant PASS on both):

| Variant | v18 | v19 |
|---------|-----|-----|
| planet/admin | 87,780 B | **53,902 B** |
| planet/no-addresses | 1,291,723 B | **1,256,391 B** |
| planet/full | 2,486,309 B | **2,452,899 B** |
| asia/admin | 30,675 B | **12,587 B** |
| europe/admin | 22,379 B | 23,845 B |
| north-america/admin | 5,695 B | 6,386 B |
| all 90 variant dirs | 11,699,955 B | **11,517,479 B** |

The second day has 26,791 fewer planet centroids, which the slots sent as
tombstones (a sparse delta of 28,747 changed slots, 574,972 B raw, and a
cell list delta of 3,966 B) and the merge sends as DELETE runs (a merge
sequence of 63,260 B: 2,792,435 rows matched, 1,891 inserted, 28,682
deleted): 515,710 B less raw in each planet mode dir. A centroid whose
point moves, or whose row a moved string reorders within its cell, goes as
a DELETE and an INSERT: europe/admin's merge deletes 1,372 rows and inserts
1,381, which cost 17,657 B raw (1,466 B compressed) more than the slots'
sparse delta did. A dir without centroids carries the empty merge section,
44 B raw.

### The presets on planet (2026-10-18 → 10-19)

The nightly's way on planet-b and planet-c (2026-12-03): what each preset
downloads, holds on disk and patches in a day. A download counts the
published core of addresses and max at the time of this replay (667.8 MiB).
The disk figures include that core (1,420.7 MiB) or the format 2 index
the device builds (57.9 MiB for cities, 169.0 for standard and 170.0 for
streets). A day's patch sums the patches of
every dir the preset takes a file of, its island and Antarctic dirs among
them. Every variant dir's patch verified (324 of 324).

| Preset | Audience | Download MiB | On disk MiB | b→c patch bytes |
|--------|----------|--------------|-------------|-----------------|
| cities | host, immich | 94.25 | 201.38 | 99,579 |
| standard | immich | 314.14 | 770.54 | 486,972 |
| streets | immich | 2,316.58 | 3,751.90 | 1,693,744 |
| addresses | immich | 7,046.44 | 11,425.89 | 3,872,375 |
| max | immich | 7,640.46 | 12,028.14 | 4,310,854 |

The nightly publishes no everything preset: it builds no everything tier,
no host files and no full index. Against the build before admin-minimal
took no POI tier, every file is byte-identical (2,606 of 2,606), and the 27
admin-minimal-poi dirs (181 files, three a region) are gone.

### Europe (7 GiB dataset)

| Gap | Patch Size | Per Day | All Match? |
|-----|-----------|---------|------------|
| 6 days (Mar 21→27) | **32 MiB** | **~5.3 MiB** | YES — all optimizations + secondary matching, all 14 MATCH |
| 6 days (Mar 21→27) | 34 MiB | ~5.7 MiB | YES — before secondary matching |

### Planet (17 GiB dataset)

| Gap | Patch Size | Per Day | All Match? |
|-----|-----------|---------|------------|
| 7 days (Mar 16→23) | **73 MiB** | **~10.4 MiB** | YES — all optimizations + secondary matching, all 14 MATCH |
| 7 days (Mar 16→23) | 77 MiB | ~11 MiB | YES — delta fixups, before secondary matching |
| 7 days (Mar 9→16) | 160 MiB | ~23 MiB | YES — without delta fixups |
| Sequential (Mar 9→16→23) | **74+73 MiB** | N/A | **PASS** — both steps byte-identical, all optimizations |
| Sequential (Mar 9→16→23) | 160+159 MiB | N/A | PASS — both steps byte-identical (old diff, without delta fixups) |

### Per-File Breakdown (Planet 7-day gap, Mar 16→23, with secondary matching)

| Component | Raw Size | Notes |
|-----------|---------|-------|
| **street_nodes merge** | **264 MiB** | **Parent-aware, 6.65% of file** |
| Way fixups (47.7M, delta-encoded) | 39 MiB | node_offset fixes, varint delta |
| street_entries corrections (1.59M cells) | 25.7 MiB | Down from 2.03M (22% fewer with secondary matching) |
| admin_vertices merge | 16 MiB | Parent-aware, 2.34% of file |
| admin_polygons merge + fixups | 7.4 MiB | 0.93% + vertex_offset fixes |
| addr_points merge | 5.9 MiB | 0.25% of file |
| street_ways merge | 5.1 MiB | 0.92% of file |
| addr_entries corrections (95K cells) | 2.5 MiB | Down from 116K (18% fewer) |
| Flag corrections (224K cells) | 1.9 MiB | |
| Cell changes (184K added, 46K removed) | 1.8 MiB | |
| Secondary remap (119K pairs) | 949 KB | 55K ways + 59K addrs + 4.6K admin |
| admin_entries corrections (4.6K cells) | 245 KB | Down from 193K (**97% fewer** — country_code hash fix) |
| String diff (+10.7K, -4.5K) | ~200 KB | |
| interp + other | ~8 KB | |
| **Total uncompressed** | **404 MiB** | |
| **Compressed (zstd transport)** | **73 MiB** | All 14 files verified MATCH |

### Per-File Breakdown (Europe 6-day gap, Mar 21→27, latest approach)

| Component | Raw Size | Notes |
|-----------|---------|-------|
| street_nodes.bin merge | 108 MiB | Parent-aware, 7.49% of file |
| admin_vertices.bin merge | 7.1 MiB | Parent-aware, 2.44% of file |
| Way fixups (19.4M, delta-encoded) | 19 MiB | node_offset fixes |
| street_entries corrections (549K cells) | 9.1 MiB | After secondary matching (was ~700K+ before) |
| addr_points.bin merge | 4.4 MiB | 0.32% of file |
| street_ways.bin merge | 2.7 MiB | 1.16% of file |
| addr_entries corrections (64K cells) | 1.7 MiB | After secondary matching |
| Cell flag corrections (83K cells) | 749 KB | has_street/has_addr/has_interp |
| Secondary remap (87K pairs) | 696 KB | Recovers IDs for geometry-changed records |
| Cell changes (59K added, 13K removed) | 571 KB | |
| admin_polygons.bin merge + fixups | 544 KB | 0.88% + vertex_offset fixes |
| String diff (+4152, -2396) | ~60 KB | |
| admin_entries corrections (1.8K cells) | 55 KB | |
| interp merge + fixups | ~14 KB | |
| **Total uncompressed** | **~167 MiB** | |
| **Compressed (zstd transport)** | **32 MiB** | |

## Architecture

```
build-index (deterministic) → geocoder-diff old/ new/ → patch.gcpatch
geocoder-patch old/ patch.gcpatch → new/  (must be byte-identical to fresh build)
```

### Tools
- **build-index** (`src/build_index.cpp`): Builder with deterministic ordering. It builds into a
  new or empty output dir and refuses any other, since every file there is diffed and published
  as the build's. A fresh build puts street ways, address points and interpolations in cell
  order (`src/reorder.h`): by the least street cell that lists a record, then by its content.
  A chained build keeps each record's slot, so new records go to free slots or the end, and
  the order is restored by the next fresh build (every `build.version` change is one)
- **geocoder-diff** (`tools/geocoder_diff.cpp`): Compares two builds, produces `.gcpatch`. The
  POI files are R2 records and V2 polygon blocks on disk (`src/poi_files.h`); the diff decodes both
  days' into their logical form (today's 36-byte records and vertex stream) and merges those.
  The street and the interpolation ways are way files on disk (`src/way_files.h`), a rows file and
  a file of node blocks a kind; the diff decodes each pair a dir holds into its logical form
  (today's 12- and 24-byte records and their nodes, 8 bytes each) and merges those. A dir without
  street files of its own merges no streets: no other dir's are read for it.
  The address points and their footprints are the address files on disk (`src/addr_files.h`):
  blocks of 16 records in `addr_points.bin`, a blob a footprint in `addr_vertices.bin`, and
  `addr_index.bin`, which places both; the diff decodes the three into their logical form
  (today's 28-byte records and their footprints' vertex blocks back to back) and merges those,
  and the patch lists `addr_index.bin` with no section of its own. Address files of no address
  are three footers, which merge as a dir without the files does; a dir that gets its first
  address point or loses its last is patched like any other day: its points go as one INSERT
  or one DELETE, and their footprints as the child stream of that merge.
  The string tiers are FCC4 files, front-coded buckets cut by content, each string a one-byte
  header of its shared prefix and suffix lengths and each bucket's table entry the count of its
  strings (`src/string_files.h`); a string's id is its tier's base plus its rank among the tier's
  strings. The diff decodes each tier it reads into its pool and diffs the pools.
  The five per-record side files (`way_parents.bin`, `way_postcodes.bin`, `interp_postcodes.bin`,
  `addr_postcodes.bin`, `addr_cities.bin`) are side blocks on disk (`src/side_blocks.h`); the diff decodes each into
  its u32 values, and a side file's section carries those: its sizes are 4 bytes a value, and a
  file the old day lacks goes as a full replacement of its values.
  The postcode centroids are the PCC1 files on disk (`src/postcode_files.h`): the centroids in
  cell order, Rice-coded in blocks of 32 rows with a table of the blocks, in
  `postcode_centroids.bin`, and a ranges index of each admin cell's rows in
  `postcode_centroid_cells.bin`; the diff decodes the two into their logical form (20-byte rows
  in cell order, each with its cell's key, the strict decoder refusing any block the encoder
  would not write) and merges those, and the patch lists the cells file with no section of its
  own. A dir without the files merges no centroids, and one of no centroid holds the footer
  alone and an empty cells file.
  `geocoder-diff --decode-logical DIR OUT` writes the logical files it would read of DIR's way,
  address, POI, place, postcode centroid and side files into OUT, a new or empty dir, and no
  patch. The diff
  decodes the address files and the way pairs on threads, a range of superblocks or of groups at
  a time, each range written at its place in the logical files (`tools/logical_decode.h`): the
  bytes and the refusals are the one decoder's, whatever the threads. It removes the logical
  files on threads of their own once it has read them, beside its last sections, and ends once
  they are gone.
  `geocoder-diff --logical-size DIR` prints the bytes a diff maps for DIR's record files and the
  bytes it writes to scratch for DIR, from file sizes and footers alone;
  `tools/generate_patches.sh` starts its diffs and verifies by them, within a memory budget and
  the free space of the scratch volume (see its header)
- **geocoder-patch** (`tools/geocoder_patch.cpp`): Applies patch, produces new build. It links
  the static libzstd (`libzstd.a`) and decompresses the patch in process;
  `cmake -DGEOCODER_PATCH_LIBZSTD=OFF` builds it on the `zstd` command on PATH instead, for a host
  without libzstd. Nightly verification runs `--measure-scratch NEW_DIR` against the fresh
  variant. For every passing directory, `configurations.json` records `patch_scratch_sizes`
  in bytes by patch path. This includes the decompressed patch, live remap and block tables,
  unshipped outputs and any output bytes beyond the final file sizes. The planner takes the
  largest selected value across the hops. `patch_raw_sizes` records just the uncompressed delta.
- **patch_format.h** (`tools/patch_format.h`): Shared format definitions + rebuild functions
- **gcs_\*.h** (`tools/gcs_patch.h`, `gcs_codec.h`, `gcs_io.h`, `gcs_async.h`): geocoder-patch's
  in-process codecs. The POI files are decoded and their new ones encoded in every dir (one record
  and one polygon in flight; a polygon past 256 KiB a piece at a time), and so are the way files
  (one way and its nodes in flight, 512 KiB of them at most), the address files (a block of 16
  records, an index row and one footprint in flight, 256 KiB of it at most; an escaped footprint,
  of any size, a piece at a time), the side files (a block of 64 values in flight, the new
  file's block table in a scratch file beside it until the file is closed), the postcode
  centroid files (a block of 32 rows and a parent record of the cells index in flight, the new
  table in a scratch file until the blocks are written) and the admin geometry's slot files
  (`arc_index.bin` and `admin_polygons.bin`, 16 KiB in flight). An encoded family's
  records and their child stream replay together; a family whose every section a patch sends as
  unchanged goes through no codec: its files are copied from the old dir as they sit, those no
  section names with them. A way pair a patch changes replays on its two files as they sit: the
  node blocks of the groups a day leaves whole are copied, the others decoded and encoded a way
  at a time (see the old file hash below). `--threads` gives each codec a thread

### Patcher memory and speed

The default patcher decompresses the transport with `ZSTD_decompressStream`. It
reads compressed bytes with `pread` and writes the raw patch with `pwrite`, in
pieces of at most 64 KiB. The zstd history window is capped at 8 MiB. Its
workspace is released before replay. The external-zstd build enforces the
same window limit and feeds the command through a socket pair. Both paths
finish the last frame and close the raw file before opening dataset outputs.

- **Patch sections.** Each cursor holds a checked byte offset. A raw patch
  reader caches up to six 8 KiB windows for fixed fields, varints and
  lookups. Long literals go through a 64 KiB positional reader. Ascending
  lists are validated as they are read. Key lookups use a directory of at
  most 4,096 sampled keys, at most 4,096 buckets and a 4 KiB key filter.
  A single 512 KiB cache retains complete lookup tables that fit. Once
  that budget is used, further tables use the positional windows. Each
  string field remembers its current range of old ids and the shift
  for that range. Explicit string pairs still take precedence.
- **Old files and strings.** Old records and their geometry advance in
  bounded windows. Long unchanged spans use `copy_file_range` where
  supported, then start writeback of the range they copied. Without it,
  the chain dictionary's copies at 32 MiB left enough dirty pages that
  later writes waited in dirty page throttling. FCC4 has independent
  table, body and lookahead positions so peeking at the following bucket
  preserves the current bucket. Only bounded strings and buckets are
  decoded. The new FCC4 table is written to scratch and appended after the
  body. On Linux, the writer starts asynchronous writeback of completed
  512 KiB regions as it emits later buckets. This limits stalls on dirty
  output pages at 32 MiB.
- **POI replay.** The positional readers hash old record and vertex bytes
  once per read. Peeking at a block header and copying its payload use
  the same window. Point rows go straight to the row encoder. The records
  and vertices writers submit completed 512 KiB regions for writeback as
  each file advances.
- **Remaps and search chains.** String and record remap runs spill in 64 KiB
  batches and are searched with cached positional reads. Chain replay also
  spills one old byte offset per 128 tuples and one patch offset per recipe.
  Retired slots are bits in a sparse file with one writable page and bounded
  read windows. A recipe counts the surviving old slots, then streams them
  with its additions directly to the output. Literal tuples retain their
  original bytes. The number of tuples, recipes, retired slots and slots in
  one tuple can all grow independently of the replay heap.
- **Scratch and limits.** Place `$TMPDIR` on disk. The raw patch, tables and
  indexes grow on disk, and tmpfs pages count toward a device memory limit.
  Every counted read is checked against the bytes remaining in its section
  before it narrows to the host's address size. Record and file counts also
  have format limits. Encoder pieces are at most 64 KiB, with 1 MiB encoder
  skew and 4 MiB decoder skew between coupled streams.

The tenfold-growth tests in `tests/test_patch_lowmem.cpp` compare output
bytes in serial and threaded replay and allow at most 256 KiB of heap
growth. The heap shim records decompression and replay peaks separately.
On the b→c acceptance build, the four new fixtures measured the following
serial replay peaks. Both modes passed the same growth bound.

| Structure scaled | Small input | Large input | Small peak (bytes) | Large peak (bytes) |
|---|---:|---:|---:|---:|
| Old tuples indexed every 128 rows | 500,000 | 5,000,000 | 737,064 | 737,080 |
| Recipes and retired slots | 5,000 | 50,000 | 741,944 | 782,960 |
| Slots in one old tuple and additions in its recipe | 20,000 each | 200,000 each | 778,440 | 778,440 |
| One replaced arc | 256 KiB | 2.5 MiB | 773,664 | 773,664 |

The largest decoder peak across these cases was 9,030,144 bytes, including
the zstd workspace and input window.

#### GCPATCH v32 on the archived b and c days

The Oceania build produced 291 variant directories with 2,065 client files.
The planet build produced 351 directories with 2,473 files. Every patched
directory matched fresh c by file set, byte length and SHA-256, and passed
`verify_patch.sh`. All 351 compressed planet patch sizes matched the
archived run. The format and producer command were the same for both
patcher binaries.

Untimed `strace -f -yy -e trace=mmap` runs covered full, no-addresses,
poi/all, quality/simplified, full/names-all and chains/simplified/all on
each dataset. Each trace contained 17 file-backed loader mappings and zero
patch, dataset or scratch mappings. On Oceania/full, tracing the external
zstd child and tracing threaded replay also found zero mappings of those
files. Both traces recorded `pread64`, `pwrite64` and `copy_file_range`.

The device runs compared this patcher with the mapped one it replaced, on
the same planet patches. Each run used one core and `$TMPDIR` on the same
disk, after evicting the old directory and the patch from the page cache.
Swap was disabled. The 32 MiB runs had an unthrottled disk. The 1 GiB
runs held the disk to 100 MB/s and 150 operations a second, each for
reads and writes. Each case ran three alternating pairs. Every run
matched fresh c and recorded zero OOM events. Wall time is the median of
three runs. Peak RSS is the largest of three.

| planet | Limit | Wall, mapped | Wall, streamed | Ratio | Peak RSS, mapped | Peak RSS, streamed |
|---|---|---:|---:|---:|---:|---:|
| full | 32 MiB | 140.77 s | 149.04 s | 1.06 | 13,824 KiB | 11,264 KiB |
| | 1 GiB | 646.66 s | 635.62 s | 0.98 | 13,824 KiB | 11,264 KiB |
| no-addresses | 32 MiB | 61.23 s | 66.99 s | 1.09 | 9,216 KiB | 7,680 KiB |
| | 1 GiB | 243.29 s | 240.57 s | 0.99 | 9,216 KiB | 7,680 KiB |
| poi/all | 32 MiB | 10.83 s | 9.57 s | 0.88 | 8,076 KiB | 6,504 KiB |
| | 1 GiB | 104.64 s | 74.90 s | 0.72 | 8,008 KiB | 6,504 KiB |
| quality/simplified | 32 MiB | 1.16 s | 0.73 s | 0.63 | 5,120 KiB | 5,632 KiB |
| | 1 GiB | 7.48 s | 7.48 s | 1.00 | 5,120 KiB | 5,632 KiB |
| full/names-all | 32 MiB | 1.18 s | 0.86 s | 0.73 | 5,600 KiB | 5,484 KiB |
| | 1 GiB | 14.13 s | 10.10 s | 0.71 | 5,612 KiB | 5,480 KiB |
| chains/simplified/all | 32 MiB | 1.78 s | 1.28 s | 0.72 | 18,432 KiB | 5,632 KiB |
| | 1 GiB | 4.32 s | 4.32 s | 1.00 | 18,432 KiB | 5,632 KiB |

The slowest single pair was no-addresses in 1 GiB at 1.12 times the
mapped wall time. The highest single RSS ratio was quality/simplified in
32 MiB, 5,632 KiB against 4,608 KiB.

#### Historical measurements

Measured on planet from 2026-10-18 to 10-19 with GCPATCH v17 (2026-11-15), where the street,
interpolation and address files are the packed ones and the patcher has one mode: over every
one of the 90 variant dirs, with the codecs in the patcher's thread and with `--threads`, no
run's heap peaks above 2.09 MiB or its anonymous memory above 2.08 MiB. One run at a time, one
core, cold cache: planet/full 122.4 s (137.7 s in a 32 MiB limit), planet/no-addresses 54.2 s,
planet/poi/all 8.2 s, planet/admin 1.3 s. On the same days the v16 tools take 103.4 s for
planet/full on the fixed-width files (310.0 s in 32 MiB) and 156.3 s on the encoded set.
With GCPATCH v19 (2026-11-17), where the postcode centroids are the packed files, one core,
cold, the median of 3 runs a side: planet/admin 1.79 s (v18: 1.29 s), planet/no-addresses
50.6 s (51.0 s), planet/full 118.3 s (118.5 s); the heap peaks at 0.40 MiB in each of the
three (v18: 0.51 to 0.55 MiB). The geo index walk is 39 s of planet/no-addresses, and its
time moves with where its code lands: v18's patcher built with -falign-functions=64 takes
54.0 s there.

The figures below are GCPATCH v12's, when the patcher had two modes: plain, on the files as the
builder wrote them, and low-memory, on a set `geocoder-gc` had encoded. They were measured on
the same days, for a normal day and for the
transition (the first patch after POI names went into record order, which moves 12.8M of
planet/poi/all's strings), every one of the 126 variant dirs in both modes: no run's heap peaks
above 2.11 MiB or its anonymous memory (sampled every 20 ms) above 2.12 MiB, and no transition
run's heap is more than 31 KiB above the same dir's normal day. The v9 tools before this work
(2026-10-28) took 532.5 MiB of heap for the transition of planet/poi/all. The planet maximum
set, one run at a time, one core, cold cache, no memory limit (the peaks are from the 126-dir
runs):

| planet | Day | Patch | Mode | Heap peak, v9 → v12 | Anon peak | Time | Read |
|---|---|---|---|---|---|---|---|
| full | normal¹ | 3.30 MiB | plain | 2.83 → 0.51 MiB | 0.66 MiB | 137 s | 29.1 GiB |
| | | | low-memory | 4.08 → 1.77 MiB | 1.84 MiB | 215 s | 12.4 GiB |
| poi/all | normal | 0.88 MiB | plain | 0.99 → 0.58 MiB | 1.00 MiB | 8.0 s | 1.95 GiB |
| | | | low-memory | 2.33 → 2.10 MiB | 2.08 MiB | 12.7 s | 1.82 GiB |
| poi/all | transition | 112.1 MiB | plain | 532.5 → 0.58 MiB | 1.00 MiB | 10.4 s | 2.06 GiB |
| | | | low-memory | 532.5 → 2.10 MiB | 2.08 MiB | 14.9 s | 1.93 GiB |
| quality/uncapped | normal¹ | 2.29 MiB | plain | 0.16 → 0.16 MiB | 0.33 MiB | 2.7 s | 1.66 GiB |
| | | | low-memory | 1.79 → 1.78 MiB | 2.02 MiB | 8.7 s | 1.66 GiB |

¹ planet/full and the quality dirs hold no POI names: the transition sends them the normal day's
patch, byte for byte.

The v12 default build used its mapped output as zstd history. The v12 build
with `-DGEOCODER_PATCH_LIBZSTD=OFF` ran a child that allocated 11.3 MiB,
including its 8 MiB history window.

The following v12 runs used a 32 MiB memory limit including page cache, with
swap disabled. Under pressure the kernel evicted mapped input pages, which
the patcher then read again.

| Variant | Day | Mode | No limit | 32 MiB | Read in 32 MiB | Major faults |
|---|---|---|---|---|---|---|
| planet/full | normal | plain | 137 s | 243 s | 30.9 GiB | 14,984 |
| | | low-memory | 215 s | 240 s | 19.0 GiB | 35,328 |
| planet/poi/all | transition | plain | 10.4 s | 19.2 s | 2.97 GiB | 14,253 |
| | | low-memory | 14.9 s | 25.3 s | 2.90 GiB | 14,596 |
| europe/full | normal | plain | 47.6 s | 83.9 s | 10.5 GiB | 22 |
| | | low-memory | 77.6 s | 88.5 s | 8.81 GiB | 22 |

On a disk held to 100 MB/s read and write and 150 reads a second, planet/poi/all's transition
takes 238 s plain and 242 s in low-memory mode in 32 MiB. planet/full's normal day in
low-memory mode takes 693 s in 1 GiB, where it reads no more than without a limit (12.4 GiB),
and 1450 s in 32 MiB (19.2 GiB).

### How Patching Works

**Diff tool:**
1. Build string-level diff (per tier, keep the longest run of common strings in the same order, every one of them in a sorted tier; emit the other old strings as deleted and the other new ones as added, with their new index unless the new tier is sorted)
2. Build string remap (old string ids → new, derived from string diff); the surviving strings no tier's edit keeps go as pairs, at most 65,536 of them (v12: with more, none does, and step 3 sends their values)
3. For each data file: apply string remap to old, match records by content hash (for ways: also fix node_offset/vertex_offset fields), build merge sequence (MATCH/INSERT/DELETE at record stride); past the pairs' cap, the MATCH records' fields that hold a moved string go as string fixups, and the side files' values that hold one as changes. (v14) The admin geometry merges by slot: `arc_index.bin` and `admin_polygons.bin` record j against old record j, tombstones included (no content match), their byte streams a block per record along them, ahead of the admin cells
4. For coordinate files (nodes/vertices): derive merge from parent way/polygon merge — verify node blocks match before COPY, INSERT if nodes changed
5. Derive ID remaps from merge sequences (MATCH ops define old→new record correspondence)
6. **Secondary matching**: For DELETE/INSERT records in merge sequences, match by relaxed key (name + node_count for ways, street + housenumber for addrs, etc.) to recover ID mappings for modified-but-same-entity records
7. Derive each cell's entry list from the old one (IDs remapped) and the cell changes, and compare it with the new one: street / addr / interp cells that differ go out as per-cell lost / gained ids (Geo Entry Deltas; both days' geo indexes walked block by block on every core, and a new one the patcher's Writer wouldn't write byte for byte refused), the admin / POI cell indexes as a Cell Index Delta (v10: the diff refuses a new index whose layout the patcher can't rebuild byte for byte). The place nodes have no cell index to send (v13: the reader derives theirs at load)
8. Package everything, compress whole patch with zstd for transport

**Patch tool:**
1. Decompress zstd
2. Read the strings section → rebuild each shipped tier from the dir's own old tier + additions/deletions in one walk, which copies the old buckets the edit leaves whole as they are, decodes the others, derives its remap runs, and hashes the old tier file as it passes it and the new one as it writes it (a stale old tier is named as such even when the edit doesn't fit it); take the sent runs of unshipped tiers and the moved-string pairs as they come (v12: past 65,536 moved strings the patch sends no pair, and the merge sections carry the moved strings' new values for the fields that hold them, read in record order)
3. For each data file: apply string remap (or a string fixup) + offset fixups to old, replay merge sequence → output file, track ID mapping from MATCH ops
4. Read secondary ID remaps → each replayed file's moved pairs, read where they sit, beside its derived ID mappings
5. Read cell changes (added/removed cell IDs) and the per-cell entry deltas
6. Rebuild the geo index in one pass over the old one: each cell's lists with their IDs remapped, corrected by the cell's delta, the old index decoded and the new one encoded block by block (`src/geo_index.h`), so the files hash as the build's
7. Rebuild the admin / POI cell indexes from their ID remaps + cell changes (v14: the admin index's ids as they are, since admin polygons keep their slots), corrected by the Cell Index Delta: the old index decoded and the new one encoded block by block (`src/cell_pairs.h`), so the files hash as the build's

## Known Issues

### 1. Cell correction overhead (FIXED)

**Impact**: ~29 MiB for planet (down from ~42 MiB), ~11 MiB for Europe (down from ~15 MiB).

**Status**: Two improvements applied:
- **Secondary ID matching** recovers 119K additional ID mappings on planet (55K ways, 59K addrs, 4.6K admin). Reduced street corrections 2.03M → 1.59M (22%), addr corrections 116K → 95K (18%).
- **Admin hash bug fix** (was reading padding byte instead of country_code). Admin corrections 193K → 4.6K cells (**97% reduction**).

**Remaining cause**: 1.59M street cells (25.7 MiB) still needed corrections. These are from records that genuinely differ (geometry changes where name + node_count also changed, truly new/removed entities). Further reduction needed OSM-level entity tracking, which strategy-2 stable IDs now provide: a record keeps its id from one build to the next (`<file>.osm_ids` sidecars, read through `build-index --prev-output`), and v6 sends what is left as per-cell lost / gained ids.

### 2. Way fixup table size (FIXED)

**Impact**: 19-39 MiB of delta-encoded fixup data per patch.

**Status**: Delta encoding with varint compression reduces raw fixup size 3-4x (e.g., 148 MiB → 39 MiB for Europe).

### 3. street_nodes.bin still 6-7%

**Impact**: 108-264 MiB of merge data.

**Problem**: Parent-aware merge reduced this from 33% to 7%, but it's still the largest single component. The remaining 7% is from ways whose header matches (byte-identical) but whose actual node coordinates changed (geometry edits in OSM).

**Potential fix**: None needed — this represents actual data changes, not algorithm inefficiency.

### 4. Struct padding non-determinism (FIXED)

**Status**: Fixed by adding explicit padding fields to `AdminPolygon` and `InterpWay` structs.

### Each variant dir patches alone

A client holds some variant dirs (a mode dir, maybe a quality and a poi dir)
and patches each one from its own files only: the patcher never reads
outside the dir it is given, and CI applies every patch to an isolated copy
of the old dir (`tools/link_client_files.sh`) to prove it. Every dir of a
build shares one global string layout, so each tier's ids start at the sum
of the string counts of the tiers before it, which the patch carries.

- **Shipped tier**: a `strings_<tier>.bin` the old and new dir both hold
  (empty pools count). The patch sends its pool's string diff and size and
  its files' hash stamps; the patcher rebuilds it and derives its remap runs
  from the same walk. The walk passes the old FCC4 file a bucket at a time
  (`string_files::Decoder`), giving back the pages of its body and of its
  bucket table behind it, and encodes the new pool as it writes it, one
  bucket in memory, its bucket table set aside in the scratch dir until the
  body ends (`string_files::SpillWriter`); the encoding is canonical, so the
  new file is the builder's byte for byte. A bucket cut ends where the bucket
  so far and the next string say, and nothing passes a cut, so an old bucket
  whose strings the edit keeps, with nothing added among or right after them
  and its next string kept, is the bucket the encoder would make wherever it
  starts one: the walk copies it as it is, undecoded (its bytes checked by
  the old file's hash), and decodes only the buckets around the edits (a
  planet day: a few thousand of a tier's buckets). The tiers are
  sorted alphabetically except the POI tier, which is in POI record order
  (the names of POI tier 0, 1, 2, 3 in turn, each at its first record of
  that tier, so a reader walking the records reads the names front to
  back). A string a tier's order moves past others is deleted and added,
  and its id travels as a pair. A tier
  only the new dir holds is newly shipped: it counts as unshipped in the
  strings section, and its file comes whole in a full-replacement section.
- **Referenced tier**: a tier that some string field of the dir's own old
  files points into (the fields the patcher remaps, `string_field_offsets`
  and the sparse files of remap kind 2).
- **Sent runs**: for a referenced tier the dir doesn't ship, the diff walks
  the tier itself and sends the shift runs.
- A tier neither shipped nor referenced sends nothing.

Every run, derived or sent, shifts each id it covers: every stored reference
is a string id or NO_DATA (`partition_strings_into_tiers`), and the daily
byte-identity check proves it.

Dirs patched on different days don't fit together: the server combines a
mode dir with a quality or poi dir by global string ids, so the selected
dirs must all be patched to the same date and swapped in together.

### The water dirs

With `--multi-output`, the water layer (`src/water_layer.h`) writes three
dirs under each region: `water/all/simplified/`, `water/all/exact/` and
`water/major/simplified/`. A build without it writes one, `water/` beside
the region's mode files: the `all` set's exact tier, its polygons in their
own order as slots, with none of the sidecars (`*.osm_ids`) the patches'
slots come from. Each is made of file names the patch format has a section
for, the admin geometry's and one of its own (file id 39, GCPATCH v24):

- `admin_polygons.bin`, `admin_ring_index.bin` and `admin_rings.bin`: one record per polygon
  (an outer ring of an OSM object, with the holes inside it), its name in the
  dir's own `strings_core.bin`, its type code in the `country_code` field
  (`water_meta.json` gives each code's class, type and Nominatim rank), the
  object's area, its polygons' exact areas less their holes, summed, in the
  `area` field, and its flags in byte 14's place type: `kWeakName` where a
  river area's name is a waterway's that runs under half the side of a square
  of its area inside it and is under 64 sides long all told (`weak_name`,
  `src/water_names.h`), a creek's or tributary's.
  Merged by slot (`ADMIN_SLOT_FAMILIES`), as the boundary tiers are.
- `arc_index.bin` and `arc_vertices.bin`: the tier's arcs, merged by slot.
- `water_cut_arcs.bin`: a bit per arc slot, in u32 words (bit `s % 32` of
  word `s / 32`), set where the arc is a cut: one only one object's polygons
  use, and use twice or more (two pieces of a lake the split cut, two tiles
  of a marine area), so that its water lies on both sides. The server takes
  it for no shore. A sparse delta of its words (`SPARSE_DELTA_FILES`), raw:
  its words follow the slots, so a day changes the words of the slots it
  changes.
- `admin_cells.bin` and `admin_entries.bin`: the cell index at
  `--admin-level` (L10 by default), interior where both tiers' rings hold
  the whole cell; the admin cell-index delta.
- `strings_core.bin` and a `strings_layout.json` of that core alone, as
  `admin-minimal/` has: the dir resolves no other dir's strings and no other
  dir resolves its (`admin-minimal/`'s landmarks alone, in
  `admin-minimal/poi/`, resolve its core). The diff looks for the other tiers beside the dir, then
  in `../full` and `../../full`; three levels down there are none, so they
  are empty pools.
- `water_meta.json` and `attribution.json`: small JSON, carried inline.

The two `all` dirs hold the same records, rings, cut arcs, cells and strings,
byte for byte; only their arcs differ. `major/simplified/` is a subset with
slots of its own: every marine area, objects of 100 km² or more, coastal water
(bays, straits, fjords, sounds, lagoons and harbours, `is_coastal`) of 10 km²
or more, so that a harbour answers there by its own name and not its sea's,
and whole rivers (`src/water_classify.h`).

What keeps a day's patch small:

- **Polygon slots** come from strategy 2 (`IdAllocator`), keyed by OSM
  identity, not by name: a closed way by its way id, a relation's outer ring
  by the relation and the smallest vertex of the ring. A ring whose smallest
  vertex moves keeps its slot by its fallback key, the relation and the
  ring's place among the relation's outer rings
  (`admin_polygons.fallback.osm_ids`). A renamed lake changes one record and
  the strings.
- **Arcs are cut at OSM way ends** as well as at junctions
  (`ArcCuts::JunctionsAndWayEnds`): an arc lies within one way, so an edit to
  a way changes the arcs along it, and those of any other ring through a
  shared vertex where it adds or removes a way end or junction (every ring is
  cut at every way end and junction it passes); every other arc keeps its
  slot (`arc_index.osm_ids`, with the way-set and ends fallbacks of
  `arc_index.fallback.osm_ids`). One arc per ring would resend a whole lake
  shore for a one-node edit.
- **Ring blocks** are still a polygon's whole: an edit that adds or splits a
  way of a lake with many islands resends the stretch of its ring block
  between the first and the last ref that changed. Polygons of more than
  `kSplitMaxHoles` holes are cut into pieces along a fixed grid
  (`src/water_split.h`), each of at most that many holes or as small as the
  grid goes; each piece carries the object's name, type and area, and keeps
  its slot by the relation, the outer ring's place and the piece's cut. A
  polygon the grid can't cut cleanly (its way runs don't cover its rings, a
  ring's crossings of a line don't pair up, no cut leaves more than one
  piece, or the pieces disagree with it at a sample point) stays whole, all
  its holes in one block, and the build logs it as `Water split: <object>
  (<name>, <n> holes) kept whole: <reason>`.
- **Type codes** of `water=*` values outside the fixed table
  (`src/water_types.h`) are allocated against the previous build's
  `water_meta.json`, so a new rare value never renumbers another. A build on
  top of one that wrote water dirs stops when that file can't be read or is
  none the builder writes. The file lists as many values as fit in 768 KiB
  (`kMetaVerbatimBytes`), the previous build's first and then those of most
  objects, so that a patch always carries it inline; a value past that is
  `natural/water`.

The simplified tier's crossing repair counts only crossings between rings of
one polygon (`ArcTier::crossings_within_polygons`): water areas overlap
legitimately (a lake in a wetland, a river in a bay), and repairing their
crossings would give back vertices that buy nothing and tie one area's
simplified arcs to its neighbours' edits. A ring its 1.1 m grid would
collapse with every vertex kept, a pond within a step or two of it, keeps its
arcs and their junctions on the e7 grid (`ArcTier::collapsing_rings_on_e7`),
so the tier answers there too.

The sidecars (`*.osm_ids`) sit in `water/all/exact/` for the all set and in
`water/major/simplified/` for the major tier. They are not client files. The
nightly fetches yesterday's with every other sidecar before the build, and
yesterday's `planet/water/all/exact/water_meta.json` beside them: the build
reads the type codes from it before the fetch of yesterday's client files has
brought it down. When yesterday's sidecars hold the water dirs' and that
file doesn't come down, the step fails rather than let the codes start
afresh; only a day before the water layer starts them so.

#### The seas and oceans

The marine areas (`src/marine.h`, `build-index --marine`) are objects of the
water layer of their own: each IHO sea area of Marine Regions' EEZ-IHO
intersect (v5, CC BY 4.0), a `place/sea` or, for the seven named "… Ocean",
a `place/ocean`, cut to the water off a snapshot of osmdata.openstreetmap.de's
land polygons (OpenStreetMap's coastline, ODbL) and along a 1-degree grid by
`tools/marine_import.py`. They go into the same store, records, arcs, cells
and dirs as OSM's water, and win nowhere a smaller area holds the point: a
bay, harbour or lake inside a sea answers there, the sea out in open water.
OSM's own `place=sea` areas stay out of the layer: the marine areas hold the
seas, and Nominatim answers no `place=sea`. So does an OSM `natural=bay` or
`strait` of a marine area's name (its `name` or `name:en`, ASCII case,
spaces and punctuation aside) all of whose water the marine areas of that
name hold (a shared shore or point aside), such as the Gulf of Oman
(`drop_marine_namesakes`); every other OSM bay and strait stays, one that
reaches past them or only overlaps them among them.
An area shows the name its sea goes by where the IHO's reads awkwardly in a
line (`marine::kShownNames`: "Mediterranean Sea" for either basin, "Barents
Sea" for "Barentsz Sea"), a name in dispute as the source has it; its
namesakes are those of either name.

- **They don't change from day to day.** The nightly never runs the tool: it
  downloads the version `data/marine.json` pins (a run of Update Marine
  Areas, `geocoder-marine.yml`, under `geocoder/marine/<version>/` in the
  bucket) and checks its sha256, so the same file goes into every build until
  the pin moves. A pin whose `version`, `path` and `sha256` are all null
  builds without them; any other that names no file fails the step. A day's water patch carries no marine bytes but where an OSM
  water area sharing a stretch of coast with them was edited.
- **Their own id space.** A marine object is the sea area's MRGID, typed
  `SYNTHETIC` in the build, apart from OSM's ways and relations and from the
  builder's way-id cap. A polygon's slot identity hashes the MRGID and the
  smallest vertex of its outer ring, its fallback key the MRGID and the
  polygon's place among the area's, as a relation's outer ring does.
- **Arcs cut at the clip's own vertices.** A marine ring has no member ways,
  so one vertex in `kMarineCutEvery` (256), chosen by a hash of its
  coordinates, starts a stretch, and each stretch is a way of its own to the
  arc stage, its id a negative hash of its end vertices. A cut so drawn falls
  on the same vertex in every ring through it either way round, so the sea
  either side of a shared border and an OSM bay along the same coast share
  their arcs; and a coast is cut into arcs of a few hundred vertices, which a
  lookup decodes only where its ray crosses. A new land snapshot moves the
  cuts only where the coast moved.
- **Tiles keep them local.** No marine polygon spans more than a 1-degree
  tile, so the open ocean is cells listing one polygon each and a coast tile
  is one polygon of its own with its islands as holes (the water split cuts
  those of more than `kSplitMaxHoles`).
- **Where a dataset answers them.** A continent's dataset holds the marine
  polygons its cells reach (the Geofabrik polygons, which take in the coastal
  sea); only the planet's covers the open ocean.
- **Credit.** A water dir holding a marine area lists Marine Regions in its
  `attribution.json` beside OpenStreetMap, with the changes made: as cut to
  OpenStreetMap's land the areas are part of the dataset's ODbL derivative,
  with the CC BY credit kept.

#### Publishing

`tools/compress_index.py` publishes the water dirs as any other: the `arcs`
and `polygons` transport units (every dir holding all of a unit's files
publishes it), the other `.bin` files as `.zst`, and `water_meta.json` and
`attribution.json` among the JSON files (compressed and kept raw). The
template's `water` axis takes `none`, `major`, `all` or `all-exact`: `none`
selects no files, and each of the other three is a component of one dir's
twelve client files with `"dir": "water"` and that dir's own patch. A client
puts them in `<dataset>/water/` and patches that dir with it
(`generate_patches.sh` diffs every dir holding `.bin` files, these among
them). `component_sizes` in configurations.json gives each region's
components' raw and wire bytes.

## Place search index

Each engine ships only where it is used. A mode dir beside every POI (full,
no-addresses or admin with POI all) searches with the immich-profile core,
format 14. Its eleven files are `core.ent`, `core.chn`, `core.area`,
`core.fst`, `core.post`, `core.pfx.fst`, `core.pfx`, `core.bounds`,
`core.members`, `core.member_ids` and `search_meta.json`. These modes also
take the chain and importance files the device build reads. The selections in
`search_index.shipped` (the full mode beside every POI: addresses and max)
also download the core; the others build it on the device, and again after
each patch, as the shipped ones do. Every other selection (cities, standard,
streets) builds the format 3 index described below on the device and takes no
chain files. The binding (`openPlaceSearch`) searches a dataset holding
`search_chains.bin` with the core, and any other with the format 3 index.

### Device disk figures

`configurations.json.search_budgets` keys each pair of byte counts by
`region/mode/quality/poi_tier/names`. Water uses a separate reverse-geocoding
directory and never enters the device index or its fingerprint. The binding's
`searchBudget(manifest, selection)` returns the planner's `searchBytes` and
`searchScratch`, or `null` when the mirror lacks a usable row.

`search_bytes` counts the logical file lengths of the installed portable index,
including its metadata. `search_scratch` counts the maximum simultaneous logical
length of its temporary files, including unlinked open files. Staged output
files become the installed index and count toward `search_bytes` only.
Filesystem allocation units and directory overhead depend on the device.

On a fresh or patch night, the device job starts at raw build exit beside the
shipped search job. It measures every region's selections and atomically writes
a private result keyed by the SHA-256 signature of each distinct input. The
compressor reads the result after the job reports success and checks it against
the raw file hashes it is publishing: every aggregate input measured, no key
outside the build's selections. Each row takes its measurement; a regional row
without one keeps a projection (below), logged. After a failed or timed-out
device job the compressor writes the catalog without `search_budgets` and
exits 4: the nightly uploads the dated build whole, so the next night patches
from it, but holds it as the admin boundary gate does (`latest.json` keeps the
build before, the cleanup keeps every build) and fails the run at its end,
which the watchdog retries. Standalone compression can measure synchronously.

The device job runs on the budget's CPUs (`cpu_budget.sh --cpus`: the first in
the job's affinity, as many as its CPU quota allows), one build per four of
them at once until compression has ended (the compressor writes
`device-budgets.waiting`), then one per CPU. One queue holds every region's
builds, the longest first: a core takes about three times a format 3 build's
CPU time per input byte. Each step that starts while it runs is pinned to the
same CPUs. Its builds and the hashing of their inputs run at idle priority
(`SCHED_IDLE`). Each build is the first process the kernel ends should memory
run out (`oom_score_adj` 1000): a runaway build fails, not a patch job. With no more CPUs than its quota the job is never throttled,
so the device builds take only the CPU time that compression, the place search
and the patches leave, and add none of theirs to it. The process that schedules
the builds keeps its priority: it takes the scratch ledger's lock (below),
which the patch scheduler waits for, and at idle priority it could hold the
lock while the CPUs serve everything else first.

Each build has a deadline: the compressor's child deadline for the bytes the
search reads, counted in the time the build ran or was blocked, never the time
it waited for a CPU (sampled from `/proc` as it runs). A build past it is
killed and reaped. A regional build that fails, cannot start or cannot get its
scratch is logged and its selection keeps the projection; the others run on.
The first failure of an aggregate build kills and reaps the running builds and
leaves the queued ones unstarted, so the job's status comes at once. The job
itself has no time limit: the compressor waits for it at most
`--late-search-timeout` seconds (an hour) once everything else is compressed,
and the compress step then ends its session. So that hung regional builds,
however many, never use up that wait, the regional builds stop half an hour
after compression has ended (the mtime of `device-budgets.waiting`): those
still running are killed and reaped, those queued never start, and each is
logged and keeps the projection. The aggregate's builds run on. A build is admitted by its
installed index plus peak scratch: the previous night's published figure for
its selection with a quarter added, or 6 GiB without one (planet Max measured
5.28 GB). The device builds share the scratch volume with the patch jobs
through a ledger of claims (`scratch_ledger.py`, `generate_patches.sh`
`GEOCODER_SCRATCH_LEDGER`): each scheduler records what its running jobs
hold, and a job starts while the volume's free space, less what compression and
the place search may still write (`scratch_reserve.sh`), covers every live
claim and its own need. A job that fits once the other scheduler's jobs end
waits for them; one that cannot fit even then fails.

The publisher runs `place-search measure-device SET NEW_INDEX` on Linux. It
opens a fresh index through the binding's regional engine choice with portable
metadata, one thread and the default 16 MiB sort. It measures every distinct
search input in every region, comparing file names and SHA-256 hashes
for the complete flat dataset of a core. Its string-directory footprint affects
the available sort memory even for an address tier whose strings are never
searched. Format 3 can omit reverse-only street and address data from this
comparison. It stores separate
places and POI output groups with one shared metadata file. Their installed
payload lengths add. Their scratch lifetimes overlap because `build::build`
retains both groups' sort runs before merging either. Format 14 interleaves
places and POIs in shared entity, dictionary, posting and membership tables.
The publisher measures Custom combinations with the same engine as the device.

Under a memory cap of 64 MiB or less a device gives format 3 a quarter of the
cap for its sort runs and reads place names in smaller batches. It never sizes
the runs below 8 MiB, the budget at the 32 MiB cap the binding is validated
under. Smaller runs can cross the posting merge's fan-in of 64 and add a merge
pass while the runs are still on disk. The publisher therefore measures each
format 3 input again with `measure-device --memory-cap 33554432` and publishes
the larger of each figure; a core sizes its runs without the cap. While no sort
spills more than twice its fan-in at 32 MiB, a larger budget rewrites a smaller
share of fewer runs, so the two measurements bound every budget. Past that the
publisher also measures each budget between, at caps of 36 to 64 MiB.
`measure-device` reports each sort's runs, fan-in, passes and rewritten bytes,
which the nightly's log keeps. On planet-c (2026-10-19) all 26 distinct format 3
inputs installed the same bytes at every budget from 8 to 16 MiB and peaked at
8 MiB, 0.86 to 1.33% above the 16 MiB figure. None took an extra merge pass.
The notable selections with all names spilled 64 places runs at 8 MiB, exactly
the fan-in.

A regional selection whose builds failed or timed out keeps a projection: the
publisher scales the aggregate's figure for it by the largest regional share of
the place rows, hidden place rows, admin polygons, polygon names retained
alongside their English labels, POI rows, primary-name pools and localized
name bundles. For a regional input of length
`r` and its aggregate length `p`, the contribution is
`ceil(aggregate_bytes * 5 * r / (4 * (p + 256 KiB)))`. It takes the largest
contribution and adds 1 MiB. The denominator offset keeps a shared empty
dictionary from assigning a whole-planet budget to every region. The margin
and fixed allowance cover the measured differences in name density, fixed
tables and sort runs. This is an empirical regional bound: on 2026-10-20 it
was never below a device build, a median 1.98 times one. A shipped
regional core provides its exact installed size from the payload files and the
portable form of `search_meta.json`, when the dataset fingerprint there matches
the selection's files; a core built from other files keeps the row's own
figure. Its scratch is the row's own figure, measured as any other's.

On planet-b, the eleven format 14 files for Addresses (full mode, all
POIs) total 680.20 MiB to download with zstd 1.5.7 at level 18 and
1,477.81 MiB on disk. The two polygon membership files account for
12.68 MiB of the download and 36.42 MiB on disk.

The format 14 device build took 24m 57.37s and 25m 34.05s on
planet-b admin with all POIs, and 27m 54.18s on full with all POIs.
Each used one thread on core 43, a 16 MiB sorter setting, a 32 MiB
cgroup, and no swap. All ten binary payloads matched their host builds.

The core build reports chain construction in `search_meta.json` under
`core.chain_s`. It merges the names before building the polygon membership
files and records that final pass in `core.members_s`.

With an earlier core format, cold one-core builds of planet-b admin with
all POIs under 32 MiB and no swap took 17m 08.31s before the settlement
changes and 19m 46.28s after (+15.4%). User and system CPU together rose
from 526.09s to 539.04s. A separate build timed the label pass in place, from the scan
of hidden nodes through sorting and deduplication. It took 77.97s for
447,364 labelled polygons, about half the 157.97s wall-time difference.
The measurements do not isolate the remaining difference.

A paired planet-b run compared the admin core with all POIs at
`87d0f4be` and `9f68ce3b`. Each run held the timing lock on core 43
with swap disabled and evicted its private dataset and index copies.
The 256 MiB query run warmed up on 300 names, then timed all 28,325
names in order. The 32 MiB device build used one thread and a 16 MiB
sort budget.

| Measurement | `87d0f4be` | `9f68ce3b` |
|---|---:|---:|
| Full gate user / system CPU, seconds | 779.85 / 231.75 | 210.76 / 232.13 |
| Full gate CPU per query, ms | 35.71 | 15.64 |
| Full gate wall-clock p99, ms | 709.85 | 391.71 |
| Device build wall time | 22m 04.37s | 21m 43.15s |

Both device builds peaked at 32 MiB. Each produced eight core payloads
byte-identical to its revision's host build.

The everything preset searches with the full profile instead
(`search_index.full`). That index has the `core` and `addr` sub-indexes,
`CORE_FILES` and `ADDR_FILES` with `search_meta.json`, and is published
under `search_index.dir` for the selection in its `shipped`. A host build
makes it with `build_search_indexes.py --full`. That step builds it from the
selection's files, including the host files that `compress_index.py
--host-files` publishes, and drops the build's `dataset_hashes_full.json`.
Clients download it as the component `full-search.everything` into
`<dataset>/full-search/`. The binding's `openPlaceSearch({ profile: 'full' })`
and the portal open it as it is. The nightly passes neither flag, so its
outputs stay as they were.

The place search index (`geocoder/search`) points into a selection's own
files by record index and string id, so it answers right only beside the
exact files it was built from. Its `search_meta.json` records the sha256 of
each of them (`dataset`: admin_polygons, admin_rings, arc_index, arc_vertices,
place_cells, place_hidden, place_nodes, poi_records, strings_core,
strings_layout.json, strings_poi), so an
index built beside one boundary tier is built again beside the other, whose
arcs its label points would not lie on, and the layout of its files
(`format`, 3); the binding (`openPlaceSearch`) uses an index only while the
files beside it hash the same and it has the binding's layout. Any other
index, or none, is built there from the files first, on one thread, within
32 MiB.

The builder reserves `<index>/.scratch` for temporary runs and removes stale
runs there under the index lock. With an explicit `--tmp DIR`, it creates
a private workspace inside `DIR` and leaves the supplied directory in place.

Each sub-index (`places`, `poi`) maps folded names to key ordinals in its fst.
In `<sub>.post`, a ranked bitmap separates plain single postings from lists.
The single postings pack the entity id and trailing-word flag. The lists
preserve ranking and name metadata, with an offset sample every eight lists.
The builder stages one importance value per entity with positioned writes to scratch
and packs the values in entity order into `<sub>.imp`. With a cgroup limit of
64 MiB or less it also reduces the name batch size and limits the sort runs
to a quarter of the cap, subject to the minimum budget per worker. Short prefixes
use `<sub>.pfx.fst` and `<sub>.pfx`. In `places.bnd`, two polygon bitmaps
index label nodes and points on surface. A labelled polygon takes its point
from its hidden node.

- **Shipped**: the selections in `search_index.shipped` of
  `configurations.template.json` publish their immich-profile core in every
  region under `{region}/search/{mode}/{quality}/{poi_tier}/`, with size and
  sha256 like every other file; a client downloads it into
  `<dataset>/search/`.
- **Built on the device**: every other selection, the first time place search
  opens: the core where the selection takes the chain files, else the format
  3 index. An installed generation is stamped and immutable: the binding
  builds its index only into an `indexDir` outside it, from the stamp's
  hashes, and refuses to build one inside it.
- **Never patched**: the index sits outside the variant dirs (the patcher
  never lists a dir, and `generate_patches.sh` only diffs dirs holding `.bin`
  files), and a patched dataset no longer matches the hashes, so the next
  open rebuilds it beside the patched files. The patcher writes into an
  empty dir, so `search/` stays with the old files: moved beside the new
  ones or not, the next open builds the index.

Shipping each engine only where it is used, measured on the planet-b
nightly replay (2026-12-01) against main (eafe1b7b) and the branch before
it (every selection took chains and importance, the full presets the
format 2 index):

| Preset | Download MiB, main / before / after | On disk MiB, main / before / after | b→c patch bytes, main / before / after |
|--------|------|------|------|
| cities | 87.87 / 92.28 / 88.21 | 188.17 / 201.41 / 191.27 | 68,467 / 76,319 / 71,071 |
| standard | 250.41 / 289.20 / 278.19 | 466.34 / 534.39 / 509.03 | 258,006 / 301,559 / 288,245 |
| addresses | 6,476.71 / 6,812.04 / 7,023.04 | 9,959.06 / 10,781.33 / 11,388.14 | 3,504,644 / 3,855,077 / 3,855,077 |
| max | 6,925.55 / 7,260.87 / 7,471.78 | 10,413.46 / 11,235.72 / 11,842.35 | 3,902,110 / 4,252,306 / 4,252,306 |

A download counts the published index: 364.5 MiB (main) and 456.6 MiB
(before) of format 2, then the core, 667.6 MiB (1,420.6 MiB on disk). On
disk counts the device's format 2 index of cities and standard (main's
from the table below). Every other file is byte-identical to the build
before; 90 chain dirs and their patches are gone (369 patched dirs to
279). The nightly's index step builds the 18 cores in 166 s, the planet's
two in 164 and 166 s on four threads with 1 GiB of sort each (3.3 GB peak
RSS).

The admin dir leaves out the visible localities, isolated dwellings, farms,
squares and boroughs that the full and no-addresses dirs hold
(`mode_keeps_place`); a hidden one, a boundary's label, stays. Measured on
the same replay against main and the branch before it:

| Preset | Download MiB, main / before / after | On disk MiB, main / before / after |
|--------|------|------|
| standard | 250.41 / 278.19 / 259.27 | 466.34 / 509.03 / 485.54 |

The admin dir's place files hold 4,149,760 rows (6,932,636 before), and its
places unit downloads 30,960,687 B (50,789,269 before, 30,462,904 on main).
Every other file is byte-identical, so the other presets download and take
what they did. Three of the 7,115 photo-like points and one of the 421
loc-to-city points (the same point in Libreville) lose the borough Nominatim
names; the format 2 index gives the 32,152 Immich queries the same results.
strings_core.bin still holds the five types' names: 17,519,267 B as `.zst`,
11,681,413 on main. The build has one core tier, whose ids the boundary
tiers and the POI tiers name, so admin carries it whole.

The index meets the shipping size target when it adds at most 5% (zstd) to
the selection's planet pack. The nightly publishes the two full-mode
selections in `search_index.shipped`. The planet-b measurements compare
the v2 index built from stored names with the v2 index built from the
installed name bundles. The pack column uses the transport data sizes
below plus the corresponding name files, excluding the index. The index
download is the sum of zstd -18 bytes for its files. Device builds use
`place-search build --threads 1` on a single core with the source files
evicted from the page cache first. The capped runs use 32 MiB without swap.
The cities row is from the published 2026-11-16 pack.

| Selection | Names indexed | Pack | Index | On disk | Adds | Ships | Device build | In 32 MiB |
|-----------|---------------|------|-------|---------|------|-------|--------------|-----------|
| cities (historical) | stored | 95.8 MiB | 36.1 MiB | 56.3 MiB | +37.7% | no | 11 s | 26 s |
| standard | stored (before) | 293.43 MiB | 57.50 MiB | 91.89 MiB | +19.60% | no | 18.22 s | 50.51 s |
| standard | en | 246.57 MiB | 58.44 MiB | 93.91 MiB | +23.70% | no | 19.08 s | 51.82 s |
| standard | all | 293.08 MiB | 95.50 MiB | 168.51 MiB | +32.58% | no | 38.29 s | 93.01 s |
| addresses | stored (before) | 6,208.22 MiB | 364.49 MiB | 634.80 MiB | +5.87% | yes | — | — |
| addresses | all | 6,205.46 MiB | 455.83 MiB | 812.29 MiB | +7.35% | yes | — | — |
| max | stored (before) | 6,652.48 MiB | 364.50 MiB | 634.80 MiB | +5.48% | yes | — | — |
| max | all | 6,649.72 MiB | 455.83 MiB | 812.29 MiB | +6.85% | yes | — | — |

The four-thread planet-only run built the two shipped selections
sequentially. It took 178.58 s at 1,584,556 KiB peak RSS before and
235.17 s at 2,021,072 KiB peak RSS with the name bundles. The nightly run
across all regions used four threads per build with the normal job
scheduler. It took 90.71 s at 1,583,832 KiB peak RSS before and
125.35 s at 2,016,184 KiB peak RSS after.

The earlier stored-name device runs of addresses and max
took 132 and 134 s on one core, and 296 and 330 s under the 32 MiB cap.

The earlier stored-name build used 15.4 MiB of peak anonymous memory for
cities and up to 24.6 MiB for the full selections. Its sort runs beside
the index used 151 MiB to 1,988 MiB of peak disk space.

A shipped selection publishes an index in every region. In the earlier
stored-name run, the addresses index added from +2.1% (north-america, 47.0 MiB) to +16.5% (africa, 19.9 MiB) to its
regional pack, and +19.2% to antarctica's 0.55 MiB (the same build, its
regional packs measured on it at zstd -18).

Why the index is rebuilt rather than patched, measured from 2026-10-18 to
10-19 on planet addresses: 17.7% of the place keys and 98% of the POI
keys change postings (POI record indexes shift every day), so every index
file changes. A zstd -18 `--patch-from` delta of the files is 382.4 MiB,
against 412.0 MiB to download the new index and 4.5 MiB for the selection's
v8 data patch that day; applying the delta also needs memory for the whole
old file (1.0 GB for poi.fst). Rebuilding costs no download and two to three
and a half minutes of one core.

## Transport units

A transport unit is the download-only form of some of a dir's files
(`geocoder/server/src/transport.rs`): the nightly publishes it in place of
their `.zst` (`tools/compress_index.py`), and a client decodes it into the
same files, byte for byte. The on-disk formats, the patches, the patcher and
the readers don't change: patches are made from the files and applied to
them, whichever way a client got them.

- **Kinds**: `places` (`place_cells.bin`, `place_nodes.bin`, `place_hidden.bin` and
  `strings_core.bin`, with a shared name stream for visible and hidden rows), `pois` (R2's rows, poi_vertices with its V2 blocks
  unpacked), `arcs` (the arc blocks unpacked, arc_index computed, and
  admin_rings' chunks of refs, their boxes and lengths computed) and
  `polygons` (admin_polygons as rows of today's fields, its code table and
  admin_ring_index computed) and `cols` (one of street_ways, interp_ways and addr_index,
  its rows split into their fields). The template's `transport` block names
  each unit and its files. postcode_centroids.bin is no unit: its PCC1
  blocks go as its `.zst`, within 0.14 MiB on the planet of what a unit of
  the old fixed-width rows downloaded (below). Dropping that unit changed no
  other unit's stream, so the transport version stayed 1. Version 2 decodes
  the places unit to PNL4, whose type field holds a promoted node's bit.
  Version 3 decodes PNL5. Its five-bit visible field holds a four-bit
  place type and the promotion bit. A hidden row uses four bits for the
  type and its parent polygon identifies a label. Version 4 (build 34)
  decodes compact arc heads: k indexes the grid steps 1, 100, 1000 and 2000
  e7, the first vertex is one field of its step's bytes, and a box is the
  vertices' extent rounded outward from the first vertex in steps of 16 grid
  units, in the fewest bytes (`builder/src/arc_blocks.h`). The stream still
  carries the first vertex as grid-unit deltas. Version 5 (build 34) puts
  admin_rings.bin in the arcs unit: a ring chunk's box is the extent of its
  arcs' vertices as the dir's tier stores them rounded outward to 1024 e7
  units (no reader slack), stored as deltas from the box of the chunk before
  it in its ring block, and its first ref is coded against that chunk's, so
  the decoder computes the box from the arcs it just wrote (each slot's
  extent spilled to its scratch dir, 12 bytes a slot, and read back a page
  at a time) and the stream sends only each chunk's head and refs, its first
  ref as a difference from the chunk before it's, and with the head a bit
  that marks a ring block's first chunk, which the encoder takes from the
  dir's ring offsets beside the unit's members. PNL6 and PCL1: the nodes
  section sends each block's k (0 for float order keys, 14 for the Cities
  grid or 16 for the fine grid) after its widths and each row's type field, and
  the decoder writes the block's mask of its rows' fields and each row's
  rank among it; the cells section sends each cell's key and first row and
  the visible rows as its tail, and the decoder writes the keys' Elias-Fano
  blocks as they come and their directory, the rows' gamma codes and the
  samples to scratch files, appended with the footer after the last cell.
  The hidden section sends place_hidden.bin's widths ahead of its rows
  (lat, lng, parent + 1, type, name: NO_DATA for a label of its polygon's
  name), and the decoder packs each row at them, its name to a scratch file
  appended with the footer after the last row. Version 7 includes strings_core.bin
  in the places unit. The visible and hidden geometry sections take their name ranks
  from the prefix.
  The client partitions names by leading byte and sorts each range to rebuild FCC4.
  It restores first-use rank order from the ranges, then reads new ranks sequentially
  and looks up older references in the scratch rank table. During verification the
  publisher measures the lifetimes of the append-only scratch tables. It charges
  each table's final length, rounded up to 64 KiB, for its full lifetime and
  publishes the largest simultaneous charge as `decode_scratch`.
- **The stream**: `GTT1`, the transport version, the kind and the members'
  names and sizes. For places, the next two little-endian u32s give the number
  of distinct first-use names and the total number of visible and hidden rows.
  A byte-length-prefixed pool gives the NUL-terminated first-use names. Each group
  of up to 8,192 rows has a packed first-use flag per row (low bit first) and four
  little-endian byte planes of distances for the other rows. Distance zero selects
  the most recent first use. All ones means the row inherits its polygon's name.
  Another byte-length-prefixed pool gives the sorted unused names. The cells,
  visible blocks and hidden rows follow in that order.
  Geometry sections contain chunks of byte-aligned columns (at most 1 MiB, or one polygon or arc larger than that alone), each
  decoding alone, then the bytes no column holds (dictionaries, footers,
  pads, a part row) verbatim. Each column has the one encoding the encoder
  always writes (raw, byte planes, zigzag deltas, steps from the last
  value, deltas restarting at each polygon), so the publisher chooses
  nothing either. The whole stream goes through zstd -18.
- **The device packs and never chooses**: every encoder choice travels in
  the stream (a place block's bases and widths, a polygon's tag, varints and
  widths, an arc's flags, base width and group headers), so the decoder packs
  each value at the width it is given. What it computes is a field's
  definition, never a choice: where a block starts (where the ones before it
  end), an arc's box (the extent of its own vertices, rounded outward by
  the format's rule) and a ring chunk's box and length (its arcs' extent,
  its refs' bytes). There is no second
  implementation of the builder's encoders, only of the bit layout the
  server's readers already read. The arcs unit bends this in one place
  (transport version 4): an arc group's header byte is the one the
  builder's rule gives its deltas (`put_arc_groups`, the short group's
  padding to 8 bits included), which the device works out itself instead of
  reading it, and a header the rule doesn't give travels in the chunk's
  exception list, by the group's place in the chunk. The device applies a
  fixed rule and takes the exceptions from the host, so it still chooses
  nothing; a canonical build sends no exception. An arc's first vertex goes
  as a ref to an endpoint of one of the last 4,096 arcs of its chunk where
  one is the same point (the encoder takes the least ref, a choice the
  stream carries), else as before; the window starts empty with each chunk
  and holds 64 KiB of decode's heap.
- **What keeps the two in step**: the shared vectors (`geocoder/testdata`:
  `place_files.tsv`, `arc_blocks.tsv` and `poi_files.tsv`, which the builder's
  tests hold its encoders to and the transport tests its decoder), the golden
  units (`transport_units.tsv`, which pin the stream: changing them is a
  `TRANSPORT_VERSION` bump), and the nightly's verify of every unit against
  the files it was made from, in every region and variant, before upload. A
  format change the transport doesn't follow fails that verify: the unit's
  files go as `.zst` that night and the run fails at its end, leaving
  latest.json on the build before (the test portal fetches those files only
  as the unit) and pruning no build.
- **Versioned**: the stream and configurations.json's `units` carry the
  transport version, 8 (the template's `transport.version`, held to the
  library's `TRANSPORT_VERSION`). Setup builds fresh when yesterday's units
  are of another version, since the fetch of yesterday's index decodes them
  with tonight's `geocoder-transport`; a client refuses a version it doesn't
  read.
- **Decoding**: the query-server library's `transport::decode_into_dir` (the
  server's downloader), the node binding's `createTransportDecoder` and the
  `geocoder-transport` CLI, a bin of `geocoder/search` that the nightly's
  place search build makes (`encode`, `decode`, `verify`). Decoding holds the
  zstd window (8 MiB), one chunk and a small buffer per file.

Measured on the planet of 2026-10-18 (tip-b, every unit encoded, compressed,
verified and decoded back byte for byte, 2026-11-17), the presets' data files
download 85.22, 245.78, 6,097.08 and 6,541.34 MiB (cities,
standard, addresses, max) against 95.61, 295.06,
6,345.99 and 6,794.44 as plain `.zst`: 10.4, 49.3, 248.9 and 253.1 MiB less
(the full presets' shipped place search index is no unit: it goes as `.zst`
either way, 364.4 MiB in the layout of format 2). Planet `poi/all` saves the
most, 814.5 to 681.9 MiB.

Those are build 23's files. Build 24's packed postcode centroids go as their
`.zst`: on the same planet (measured 2026-11-18) postcode_centroids.bin and
postcode_centroid_cells.bin download 12,308,773 B, against 12,166,908 B for
build 23's unit of the old rows with their cells and entries files, and take
13,869,529 B on disk against 49,005,849. So standard downloads
257,858,727 B (245.91 MiB), and addresses and max, whose full
dir holds the same two files, 0.14 MiB more than above too.

## Patch Format (.gcpatch, version 35)

Tag row files (`place_tags.bin`, `admin_tags.bin` and `poi_tags.bin`, ids 44–46)
use STG1 in the dataset and the existing u32 logical rows in the patch.
An absent row has no stored value. Its ids are ranks in the corresponding tag
pool (ids 41–42), and the patch remaps those ids within that pool.

Whole file is zstd-compressed for transport, at level 19 with its 8 MiB window
pinned (`--zstd=wlog=23`, PATCH_ZSTD_WINDOW_LOG); a patcher built on the zstd
command runs it with `--memory=8388608`, so a frame needing a larger window is
refused. Internal structure (all integers little-endian; the header, client
files, old file sizes and strings sections are read by position, everything
after them by marker):

```
Header: "GCPATCH\0" (8) + version=35 (u32) + flags (u32)
  (bit 0 selects the 2^-14 degree grid when replay writes the place files;
  a v35 patcher accepts only v35 patches; the v8 to v35 changes are marked
  below)

Client Files: marker 0xFFFFFFF2 (u32) + n (u32)
  + n × {name_len:u16, name, size:u64, inline:u8, [bytes] if inline}
  Every file the new variant dir holds except *.host, *.osm_ids, *.gcpatch, *.zst and
  dotfiles, sorted by name, each once: at most 1024 files (MAX_CLIENT_FILES)
  of names at most 255 bytes long; the diff refuses a new dir it cannot list
  so. JSON files (strings_layout.json, poi_meta.json, attribution.json,
  poi_attribution.json) are inline and written verbatim. The patcher builds
  anything not listed in its scratch dir, and every listed file must exist
  at its listed size.

Old file sizes: n (u32) + n × {file_id:u32, old_size:u64}
  (the old files no section names, UNSECTIONED_OLD_FILES: the entry
  pipeline's cell indexes (v19: no longer the postcode centroid entries
  file, which no build writes); 0 = absent. The patcher checks them first.)

Strings: marker 0xFFFFFFF6 (u32)
  + 8 × {old_strings:u32, new_strings:u32, old_gap:u32, new_gap:u32}
  (core, street, addr, postcode, poi, tags_core, tags_poi, poi_everything).
  Strings counts the strings present (v34; were the decoded bytes, string
  ids being byte offsets then). Strings plus gap gives the extent in
  strings_layout.json, including the unshipped tail of a POI tier.
  + shipped (u32, bit per tier the dir rebuilds; each must be a listed
  client file, and a listed tier without its bit comes in a per-file section)
  + sent (u32, bit per unshipped tier the dir's old files reference)
  + per tier in order:
    shipped: old_hash:u64, new_hash:u64 (the FCC4 files' lane_hash: each
      bucket's bytes then its table entry, then the footer, seeded with the
      pool's strings), n_added:u32, n_deleted:u32,
      order:u32 (v9; 0 sorted: both tiers sort and an added string
      goes where it sorts; 1 indexed: the new indices follow the strings),
      [string\0] × n_added, indexed only [new index:u32] × n_added,
      [old index:u32] × n_deleted (indices and a sorted tier's added
      strings ascending; the patcher reads them where they sit, refuses an
      old tier of another count of strings or hash and checks the one it
      rebuilds)
    sent: n_runs:u32, runs_size:u32, runs of varint (start - previous end,
      end - start, zigzag change of the shift) over string ids, from the
      tier's old base
  + n_pairs (u32) + [(old_id:u32, new_id:u32)] × n_pairs (surviving
  strings no tier's edit keeps: they changed tier, or (v9) the POI tier's
  order moved them; out of a shipped or referenced tier; ascending by
  old_id, each string once. The patcher reads them where they sit and
  refuses one out of order) (v12) At most 65,536 (STRING_PAIRS_MAX), which
  the patcher looks up at random; it refuses more. A patch that moves more
  strings sends n_pairs 0, and the patcher's remap leaves their old ids
  as they were: the merge sections' string fixups give the MATCH records'
  fields that hold them their new values, and the sparse and parallel deltas
  send the side-file values that hold them as changes.

Parent-id remap: marker 0xFFFFFFF3 (u32)
  + n_street (u32) + [(old:u32, new:u32)] × n_street
  (v14: the street leg alone, sent only by a dir with address points. Admin
  polygons keep their slots, so no admin leg or reserved postcode leg follows
  it; the patcher refuses a section for file 0, which no patch sends, so the
  words of a v13 three-leg remap are refused)
  (v8: the street pairs are only the ways no MATCH / REPLACE run maps, the
  moved and secondary-matched ones; the patcher derives the rest of the
  street remap from the street_ways replay)
  Ascending by old, each id once. The patcher reads the leg where it sits
  and refuses one out of order. (v11) The street leg is the street
  remap's pairs as it sits, and a patch whose secondary remap gives
  street_ways pairs as well is refused. At most one such section: the
  patcher refuses a second ("Malformed POI parent-id remap: a second one").

Old file hash: marker 0xFFFFFFF8 (u32) + file_id (u32) + lane_hash of the
  old file as the dir holds it (u64; `tools/patch_format.h`), before the
  section of the file's parent records. (v17: the section names its file;
  before, it was the old poi_vertices.bin's alone and had no file id.) One
  for each file a replay copies from without decoding it, or takes the
  values such bytes are copied under from, when the old dir holds the file
  and its family has a section: `poi_records.bin` (14) and
  `poi_vertices.bin` (15), in that order right before the POI records'
  section of a dir with POI files, and `addr_points.bin` (3) and
  `addr_vertices.bin` (28), in that order right before the address points'
  section of a dir with address points, and (v20) `postcode_grid.bin` (36)
  right before the postcode grid's section where the old grid has rows. The patcher
  refuses a second hash of a file, a hash of any other file, and a replay
  without the hashes it checks by. A family both of whose sections are
  unchanged is copied as its files sit, and POI records sent unchanged over
  blocks that change go through the codecs: the patcher holds each hashed
  file of such a family to its hash before it reads it ("Old poi_records.bin
  is not the one the patch was made from"). The hash of an old file without
  records is read and checks nothing. The patcher replays the POI records and their blocks on R2
  and V2 as they sit (`tools/poi_replay.h`): a new record whose polygon is
  the old record's, one MATCH of its block's logical bytes, at the same lat
  and lng, gets that block as it is (a V2 block is a function of its polygon
  and its record's lat and lng alone); every other polygon is decoded from
  the old file (the blocks asked for alone) and encoded again, and every row
  decoded and encoded again (its string ids move). The copied blocks are
  never decoded, and the rows they are copied under are rows like any other
  whatever their lat and lng: the replay hashes both old files as it passes
  them and refuses one of another hash ("Old poi_records.bin is not the one
  the patch was made from", "Old poi_vertices.bin is not the one the patch
  was made from"), and a POI records section without both hashes before it.
  The two files of each way pair are hashed too (`street_ways.bin` (1) and
  `street_nodes.bin` (2), `interp_ways.bin` (4) and `interp_nodes.bin` (5)),
  their two hashes right before the ways' section of a dir with such ways.
  The patcher replays a pair on its files as they sit
  (`tools/way_replay.h`): a new group of 16 ways whose ways have, way for
  way, the node counts of the old group the replay is at, and whose nodes
  are one MATCH of that group's, gets that group's node blocks as they are
  (a group's blocks are a function of its ways' nodes alone), its row
  written with the old anchor, counts and codes and the new names and
  numbers; every other group is encoded again, the old nodes it keeps
  decoded from their blocks alone. Neither the copied blocks nor the rows
  they go with are checked by a decoder: the replay hashes both old files
  as it passes them and refuses one of another hash ("Old street_nodes.bin
  is not the one the patch was made from"), and a pair it would replay
  without both hashes.
  The address points and their footprints replay the same way on the address
  files as they sit (`tools/addr_replay.h`), whenever one of their two
  sections changes (the other then reads as one MATCH of all of it): a new
  record that is the old record at its place (a MATCH or a REPLACE of it)
  with its lat, lng and vertex count, whose footprint is one MATCH of the old
  blob's logical bytes, gets that blob as it is (a blob is a function of its
  footprint and its record's lat and lng alone), an escape in pieces; every
  other footprint is encoded again, its old bytes decoded from the old blob
  the replay is at, from one it passed last, or by a second decoder of the
  old files; and every block is decoded and encoded again (its ids move).
  A copied blob goes under its old record's point as the old
  `addr_points.bin` gives it, and a block that decodes to other records is
  still a block the encoder writes, so the replay hashes both old files as
  it passes them, `addr_points.bin` a block at a time as it decodes it, and
  refuses one of another hash ("Old addr_points.bin is not the one the patch
  was made from", "Old addr_vertices.bin is not the one the patch was made
  from"), and address points without both hashes before them.

Per-file section: file_id (u32) + stride (u32) + old_size (u64) + new_size (u64) + ...
  (the patcher refuses an old file of another size, 0 meaning absent)
  stride=0: full replacement (n_fixups=0 u32, size u64, data)
  stride=0xFD: unchanged, copy from cur_dir (a file of an encoded family is unchanged in its
    logical form: the patcher copies the family's files when each of its sections is 0xFD, and
    else replays this one as a MATCH of every record). new_size is old_size, and the patcher
    refuses any other ("Malformed copy-old section")
  stride=0xFC: sparse delta (value_stride, remap_kind, n, [(pos, value)] × n;
    remap_kind 0 raw, 2 a string id, as its file's row of
    SPARSE_DELTA_FILES gives it, and the patcher refuses any other.
    v14: no kind 1, an admin id the patch remapped; v19: no kind 3, a
    16-byte postcode centroid, whose file merges instead; v24: file id 39,
    a water dir's water_cut_arcs.bin, raw)
  stride=0xFA (v8): parallel delta for a per-record side file (way_parents,
    way_postcodes, addr_postcodes, interp_postcodes, and from v22
    addr_cities, after the others), rebuilt along its
    parent's merge: parent_file_id u32, value_stride u32 = 4, remap_kind u32,
    n_inserted u32 + [value u32], n_changes u32 + [(pos u32, value u32)].
    MATCH / REPLACE copy the old value (remapped as the patcher remaps:
    without the moved strings past the pairs' cap, v12), INSERT takes the next
    inserted value, DELETE skips one; then the changes overwrite positions
    of the new file. A parent sent unchanged counts as one MATCH. The parent
    is any record file whose merge the diff keeps for the side files
    (`PARALLEL_DELTA_PARENTS`): street_ways, addr_points, interp_ways,
    poi_records, and place_nodes a value per logical row (the visible nodes
    in cell order, then the hidden ones). A side file goes as a sparse delta
    instead when its parent has no record on the old day, or when it does
    not hold one value per parent record on both days.
  stride=0xFE (v28): parallel delta for place_tags or a compact poi_tags
    column in a separate name directory. Between remap_kind and n_inserted
    it carries n_runs (u32) followed by that many (op u8, count u32) runs
    from the parent's merge. MATCH also covers parent REPLACE runs since
    both reuse the old side value. No parent rows are needed to apply it.
    The slot-ordered admin_tags, poi/all and poi/everything name columns
    use positional sparse deltas.
  stride=0x100 (v29): a search chain dictionary or one of its row columns,
    as the chain section below describes.
  stride=0xFB: none since v19 (to v18 a cell list delta of the postcode
    centroid index): the patcher refuses it as a record stride ("Malformed
    record stride: <file>"), with 0xFF
  otherwise (a record stride, at most 0xF9, MAX_RECORD_STRIDE): n_runs (u32)
    + n_values (u32) + runs_size (u32) + values_size (u32) + runs + values
    + n_string_fixups (u32, v12) + string_fixups_size (u32) + string fixups
    + seq_size (u64) + merge ops
    The old and new files each hold at most 0xFFFFFFFE records of the stride
    (FILE_RECORDS_MAX; a byte stream's records are its bytes), so every record
    index is a u32 below NO_DATA: the diff refuses a record file with more
    before it diffs it, and the patcher a merge section that gives one ("Old
    <file> holds <n> records, more than the 4294967294 a patch can index").
    (v18) The address footprints' logical stream is counted in units of 2
    bytes, which every footprint's block is a whole number of (10 bytes and
    4 or 8 a vertex): addr_vertices merges at stride 2, and a logical address
    record's vertex_offset is the units of the blocks before its own. The
    stream holds at most 8,589,934,588 bytes; the builder, the diff, the
    patcher and the server refuse address files whose footer gives more ("a
    logical addr_vertices.bin of <n> bytes is more than the 8589934588 a
    patch can index").
    The records of an encoded family that has a child stream (street_ways,
    interp_ways, addr_points, poi_records) merge at their own stride (the
    table below) with records or without, an empty merge too: the patcher
    refuses one at any other ("Malformed record stride: <file>").
  Ops: MATCH(count:u32) | INSERT(count:u32, data) | DELETE(count:u32)
    | REPLACE(count:u32, data) (v8: the same entities with new bytes, written
    like an INSERT, mapped old → new like a MATCH)
  Order (v8): street ways and nodes, interp ways and nodes, then addr
  points, whose parent_way_id the patcher moves through the street replay's
  remap.
  (v19) The postcode centroids merge as their logical rows (20 bytes:
  lat, lng, postcode_id, country code, 0, the cell's key, as
  `src/postcode_files.h` lays a LogicalCentroid out) under
  `postcode_centroids.bin`'s id, right after the place nodes' section,
  postcode_id a string field the string remap and string fixups move. Every
  patch carries the section, an empty merge where neither day has the
  files; a dir that gets its first centroid or loses its last merges as any
  other day (one INSERT or one DELETE), and one of no centroid is the
  footer alone and an empty cells file on its side. The patcher decodes
  the old files strictly, refusing a block the encoder would not write, and
  encodes the new rows as `postcode_centroids.bin` and
  `postcode_centroid_cells.bin`, whose sizes the client list gives; a
  family sent unchanged is copied as its files sit. The differ looks up each
  old row by (cell key, remapped postcode_id, country code) in the sorted new
  rows and copies byte-identical matches in order. A centroid whose point
  moved goes as a DELETE and an INSERT.
  (v20) The postcode grid merges as its logical rows (24 bytes: the run's
  first cell, its country and its code, as `src/postcode_grid.h` lays a
  LogicalRow out) under `postcode_grid.bin`'s id, right after the postcode
  centroids' section, in every patch (an empty merge where neither day has
  the file). It has no string field: the grid holds its postcodes as text.
  The patch gives the old file's hash (`HASHED_OLD_FILES`) before the
  section where the old grid has rows, and the patcher holds the old file to
  it first. When it replays a merge of the grid, the patcher then decodes
  the old file strictly and encodes the new rows as `postcode_grid.bin`,
  whose size the client list gives; a grid sent unchanged is copied as it
  sits, without decoding it. A dir that gets its first grid or loses its
  last merges as any other day. The diff walks both days' runs by their
  first cells, which ascend on each: a run both hold at the same cell with
  the same postcode is a MATCH however many new runs come before it, and a
  run whose postcode or first cell moved goes as a DELETE and an INSERT.
  (v23) The postal cities merge as their logical rows (64 bytes: the
  postcode's country, its code and its name, as `src/postal_cities.h` lays
  a LogicalRow out) under `postal_cities.bin`'s id, right after the postcode
  grid's section, in every patch (an empty merge where neither day has the
  file). It has no string field: the table holds its names as text. As for
  the grid, the patch gives the old file's hash (`HASHED_OLD_FILES`) before
  the section where the old table has rows, and the patcher holds the old
  file to it first. It then decodes the old file strictly and encodes the
  new rows as `postal_cities.bin`, whose size the client list gives; a table
  sent unchanged is copied as it sits. A dir that gets its first table or loses
  its last merges as any other day. A postcode whose name changed goes as a
  DELETE and an INSERT.
  A child stream (street_nodes, interp_nodes, addr_vertices, poi_vertices,
  in the section right after its parent's) replays along its parent by
  position: its MATCH bytes are the old bytes of the parent records at the
  same places, a MATCH or REPLACE record's own or, where a DELETE run is
  followed by an INSERT run, the deleted record's for the inserted one at the
  same place in the run. Its merge section is at its file's stride (the
  table below): the patcher refuses one at any other ("Encoded family:
  unexpected section kind for a child stream").
  An encoded family replayed through its codecs (the
  POI files when only their blocks change) decodes both files from one stream,
  and the patcher refuses a replay that reads one of them 4 MiB
  (MAX_DECODER_SKEW) ahead of the other ("Malformed merge sequence: <file>
  runs ahead of <file>"); the way pairs, the address files and the POI files,
  replayed on their files as they sit, read each file on its own. Its encoder takes a record
  once its child bytes are in, and refuses bytes of one file that wait for
  the other's once that file is closed ("<family>: N bytes left over on input
  k") or once they pass 1 MiB (MAX_ENCODER_SKEW; "<family>: input k runs N
  bytes ahead of input j"): the bytes of a child section without its records.
  Offset fixups (node_offset / vertex_offset of MATCH records, see
  OffsetFixups in tools/patch_format.h): runs of varint (records skipped since
  the previous run, run length, zigzag change of the shift); the patcher adds
  the run's shift to every old offset in it except NO_DATA ones. values lists
  the NO_DATA records given an offset as varint (index delta, offset), the
  first delta from record 0. A run holds at least one record, value indices
  ascend (only the first delta may be 0), a value's record has no offset of
  its own (NO_DATA; checked as the replay reaches it), and every record index
  a run or value gives lies below 0xFFFFFFFF (NO_DATA). Once the replay is
  over, the runs and values it didn't reach (a deleted or replaced record's)
  lie within the old file's records, and no byte follows the last of either.
  The patcher refuses anything else ("Malformed offset fixups"). A child
  stream carries none: the patcher refuses a count or a byte of them there
  ("Encoded family: a child stream with offset fixups"). The diff refuses
  a merge whose offset fixups would pass the header's u32s, or move a record
  past the last u32 record index ("Offset fixups of <file>: ..."), so the
  patcher leaves the offset of a record at or past 0xFFFFFFFF as it is.
  String fixups (v12, StringFixupReader in tools/patch_format.h): each MATCH
  record's string field (string_field_offsets) that holds a moved string the
  strings section sends no pair for gets its new value here, in record
  order. A field's slot is its record's old index × the file's string fields
  + its index among them; a fixup is varints of (slots skipped since the
  previous fixup, zigzag change of the value), from slot 0 and value 0. The
  patcher takes a slot's fixup instead of remapping the field, and refuses a
  fixup for a slot the replay passes without matching (a deleted or replaced
  record's), one left over at the end, and bytes past the last ("Malformed
  string fixups"). A file without string fields carries 0 and 0; the
  patcher refuses anything else in a child stream ("Encoded family: a child
  stream with string fixups"). The diff refuses a merge whose fixups
  would pass the header's u32s, or skip more slots between two than a varint
  holds ("String fixups of <file>: more than ...").

Cell Changes: marker 0xFFFFFFFB/FA/F5 (geo/admin/poi) + n_added (u32)
  + n_removed (u32) + [cell_id:u64] × n_added + [cell_id:u64] × n_removed
  Each list ascending, equal ids allowed. The patcher reads the lists where
  they sit in the patch and refuses one that steps back. (v13) No place
  cell changes: 0xFFFFFFF4, their marker before, is refused as an unknown
  file.

Secondary ID Remap: marker 0xFFFFFFF6 (u32) + n_files (u32)
  per file: file_id (u32) + n_pairs (u32) + [(old_id:u32, new_id:u32)] × n_pairs
  Recovers old→new mappings for modified records (matched by relaxed key)
  (v8: the street_ways list is empty when its pairs went in the parent-id
  remap)
  (v11) Each file's pairs ascending by old_id, each id once. The patcher
  reads them where they sit as the file's remap pairs and refuses a list out
  of order, a second list with pairs for a file (replayed or sent unchanged),
  and street_ways pairs when the parent-id remap's street leg has some.
  The files are those whose record remap the patcher keeps
  (REMAPPED_RECORD_FILES: street_ways, addr_points, interp_ways, poi_records;
  v13: no longer place_nodes, whose ids only the place cell index held); it
  refuses pairs for any other ("Malformed secondary remap: pairs for <file>,
  which has none") and passes over an empty list.

Geo Entry Deltas (street / addr / interp lists): marker 0xFFFFFFF0 (u32)
  + file_id (u32, 9 to 11: the table) + count (u32), then per cell in cell
  order: cell_id (u64) + n_lost (u16) + n_gained (u16) + [id:u32] × n_lost
  + [id:u32] × n_gained, turning the list the patcher derives (old list,
  ids remapped) into the new one. n_lost 0xFFFF: the gained ids are the
  whole new list. v8: an old id the remap doesn't map is a deleted record
  and drops out of the derived list. At most one per table; the patcher
  refuses another file or a second one. The patcher reads the old geo index
  and writes the new one through the builder's own codec (`src/geo_index.h`:
  a Reader and a Writer, each front to back, holding a group's footer and
  a row's lists and each table's list before them in the block). The deltas
  name cells and ids, not where the files keep them, so they are the same
  whatever the layout.

Cell List Delta (v15; the payload of a Cell Index Delta, and to v18 of
stride=0xFB):
  runs over the ranks of the cells, every number a varint (LEB128, a u64; an
  id's a u32). The source is the index the delta corrects (the old one, or
  the rebuilt admin / POI index); a cell's rank is its place among its
  index's cells.
    n_gone + the rank of each source cell the new index doesn't hold, as the
      gap from the rank after the previous one (the first from 0)
    n_new + the id of each cell new to the index, as the gap from the id
      after the previous one (the first from 0); its source list is empty
    n_lost + runs of consecutive new-index ranks whose cells lose an id
    n_gained + runs whose cells gain one
  each run (start gap, length - 1, bare id << 1 | interior), sorted by
  (start, id as the lists hold it): the start gap is the start rank less the
  previous run's (the first from 0). A cell's new list is its source list
  less its lost ids, merged with its gained ids; an id a cell loses or gains
  twice (a POI index rebuilt through a remap can list an id twice) is in two
  runs over it. The patcher walks the cells by rank, holding the ids of the
  runs over its cell sorted by id, and refuses a lost id missing from its
  cell, more than 0xFFFF ids lost or gained at a cell ("an active set above
  65535 ids"), a step back (a run's (start, id) below the previous one's, or
  a new cell the source holds), a run past the last rank, a gone rank past
  the last source cell, and bytes after the gained runs. Before v15 each
  changed cell travelled with its lost and gained ids (12 bytes, then 4 an
  id), so a polygon whose boundary moved cost an id in every cell it left.

Cell Index Delta: marker 0xFFFFFFF7 (u32) + file_id (u32, the entries file)
  + payload_size (u64) + the cell list delta from the rebuilt admin / POI
  index to the new one. At most one per
  entries file; the patcher refuses another file or a second one. (v10) One
  for every index the old or new dir holds: the patcher refuses a patch
  without the delta of an index its dir holds or the patch lists ("Patch has
  no cell index delta for <prefix>"). The patcher reads the old index and
  writes the new one through the builder's own codec (`src/cell_pairs.h`:
  a Reader and a Writer, each front to back, holding a parent record, a
  block of lists and the parent bitmap and directory), and the diff refuses
  a new index that Writer doesn't reproduce byte for byte ("Cell index
  <prefix> has a layout write_cell_lists can't reproduce"); Entry
  Corrections (marker 0xFFFFFFF8, whole lists for such an index) are gone.
  The runs' ranks and the cells' ids don't depend on how the files lay the
  lists out, so the delta is the same whatever the layout. Cities' admin
  index (`admin-minimal/`, build 37) has parent dictionaries, a GCP1 header
  flag: the patcher writes the new index in the old one's format, as its
  header says (an index of none with dictionaries is that header alone),
  holding a parent's rows and dictionary while it writes them (at most the
  parent's 1,024 lists; planet Cities' largest parent holds 24,735 ids), and
  the diff refuses a day pair whose indexes have dictionaries on one day only
  ("Cell index admin has parent dictionaries on one day only").

End marker: 0xFFFFFFFF (u32)
```

The `admin-minimal/` boundary arcs use a 2 × 10⁻⁴ degree grid with a
10⁻⁵ degree fallback for rings that would collapse. Both steps use the
same arc block format and patch sections.

### Island and Antarctic land directories (v26)

Each region publishes `islands/{simplified,exact,admin-minimal,admin}/`
and `antarctic-land/{simplified,exact}/`. Each patches independently with
the existing slot and arc merges (ids 6, 7, 26, 27), cell deltas (12, 13)
and core strings (29). The client files list includes the string layout
and attribution. The exact tier retains each layer's polygon and arc
identity and fallback sidecars for tomorrow's build; `islands/admin-minimal/`
and `islands/admin/`, the small presets' outlines (island_presets.h), hold
their own. An outline's polygon keeps the island's identity, so it keeps its
slot while the island does.

An island record stores the whole object's area and its kind in the
country-code word (1 island, 2 islet, 3 archipelago). Antarctic land
records carry admin level 2 and the packed country code AQ. Neither
directory has pointers into an address tier.

### File ids (v14)

Every section names its file by id (`PatchFileId`, `tools/patch_format.h`). v14
gives ids 7, 26 and 27 to the admin arc files: they named `admin_vertices.bin`
and the postal files, which no build writes any more. The geo index's GXT2
layout (build 19) keeps v15's sections: id 35 names its blocks file, and ids
9 to 11 its three lists, which the geo entry deltas name. v19 merges the
postcode centroids under id 23, and ids 24 and 25 name no file: the patcher
writes the cells file beside the centroids, and the entries file is gone.
v20 gives id 36 to the postcode grid. v22 gives id 38 to the address points'
`addr:city`, and id 37 names no file; v23 gives id 37 to the postal cities.
v24 gives id 39 to a water dir's cut arcs. v25 gives id 40 to the polygons'
own names beside the admin polygons.

| Id | File | How it travels |
|----|------|----------------|
| 0 | `strings.bin` | never: a section for it is refused ("Unknown file 0") |
| 1 | `street_ways.bin` | merge at stride 12, string field `name_id` |
| 2 | `street_nodes.bin` | child stream of street_ways, at stride 8 |
| 3 | `addr_points.bin` | merge at stride 28, with or without records (v18; a dir without any sent 16), string fields `housenumber_id` and `street_id` |
| 4 | `interp_ways.bin` | merge at stride 24, string field `street_id` |
| 5 | `interp_nodes.bin` | child stream of interp_ways, at stride 8 |
| 6 | `admin_polygons.bin` | merge by slot at stride 16 (v16; v14–v15: 24), string field `name_id`, offset field `ring_offset` (v14); its last byte is the polygon's rank_address (v25; was a place area's own place type) |
| 7 | `admin_rings.bin` | child stream of admin_polygons, at stride 1 (v14; v13: `admin_vertices.bin`) |
| 8 | `geo_cells.bin` | geo cell changes (0xFFFFFFFB), rebuilt with `geo_entries.bin` (35) beside the geo entry deltas |
| 9-11 | the geo index's street, address and interpolation lists (no files of their own since GXT2: a file section naming one is refused) | geo entry deltas (0xFFFFFFF0) |
| 12, 13 | `admin_cells.bin`, `admin_entries.bin` | admin cell changes (0xFFFFFFFA) and a cell index delta (0xFFFFFFF7), over the old index's ids as they are (v14); rebuilt in the old index's format, with parent dictionaries in `admin-minimal/` (build 37) |
| 14 | `poi_records.bin` | merge of the logical records (R2 decoded) at stride 36, string fields `name_id`, `parent_street_id` and `parent_postcode_id`; the client list gives the R2 file's size |
| 15 | `poi_vertices.bin` | child stream of poi_records, V2 decoded. In v31 both days use stride 2 when either logical stream reaches 4 GiB, otherwise stride 1 |
| 16, 17 | `poi_cells.bin`, `poi_entries.bin` | POI cell changes (0xFFFFFFF5) and a cell index delta |
| 18 | `place_nodes.bin` | merge of the place files' logical rows (`builder/src/place_files.h`, decoded) at stride 24 (v16; was 20), string field `name_id`, byte 14 the node's rank_address (v25, PNL4 and v30, PNL5; build 36's PNL6 and PCL1 leave the rows as they were, and its PHD1 gives a label of its polygon's name name_id NO_DATA, so a polygon's rename no longer changes its label's row); the patcher encodes `place_cells.bin`, `place_nodes.bin` and `place_hidden.bin` from them, whose sizes the client list gives |
| 19 | `addr_postcodes.bin` | parallel delta along addr_points, remap kind 2 |
| 20 | `admin_parents.bin` | sparse delta, remap kind 0 (v14; was 1) |
| 21 | `way_parents.bin` | parallel delta along street_ways, remap kind 0 (v14; was 1) |
| 22 | `way_postcodes.bin` | parallel delta along street_ways, remap kind 2 |
| 23 | `postcode_centroids.bin` | merge of the postcode centroid files' logical rows (`builder/src/postcode_files.h`, decoded) at stride 20 (v19; was a sparse delta, remap kind 3), string field `postcode_id`; the patcher encodes `postcode_centroids.bin` and `postcode_centroid_cells.bin` from them, whose sizes the client list gives |
| 24, 25 | none (v19; were `postcode_centroid_cells.bin` and `postcode_centroid_entries.bin`, a cell list delta) | never: a section naming either is refused ("Unknown file 24") |
| 26 | `arc_index.bin` | merge by slot at stride 4, the record its block's offset (v14; v13: `postal_polygons.bin`), of the file's logical form: the file is a fixed index of the offsets and the end (build 33, `builder/src/fixed_index.h`), which the patcher decodes and encodes ("arc_index" family) and whose size and hash the client list gives |
| 27 | `arc_vertices.bin` | child stream of arc_index, at stride 1 (v14; v13: `postal_vertices.bin`) |
| 28 | `addr_vertices.bin` | child stream of addr_points, of the footprints' logical stream, at stride 2 (v18; was 1); whole in a dir whose address family has no record on either day |
| 29-33 | `strings_core.bin` … `strings_poi.bin` | the strings section, of the decoded pools; a tier the old dir lacks, whole (its FCC4 file) |
| 34 | `interp_postcodes.bin` | parallel delta along interp_ways, remap kind 2 |
| 35 | `geo_entries.bin` | the geo index's blocks, rebuilt with `geo_cells.bin` (8) |
| 36 | `postcode_grid.bin` | merge of the postcode grid's logical rows (`builder/src/postcode_grid.h`, decoded) at stride 24 (v20), no string field; the patcher encodes `postcode_grid.bin` from them |
| 37 | `postal_cities.bin` | merge of the postal cities' logical rows (`builder/src/postal_cities.h`, decoded) at stride 64 (v23; no file in v22), no string field; the patcher encodes `postal_cities.bin` from them |
| 38 | `addr_cities.bin` | parallel delta along addr_points, remap kind 2 (v22), after `interp_postcodes.bin`'s |
| 39 | `water_cut_arcs.bin` | a water dir's cut arcs: sparse delta of its u32 words, remap kind 0 (v24) |
| 40 | `admin_own_names.bin` | merge at stride 8 (v25), string field `name_id` at byte 4 (the slot at 0 a polygon keeps), after the admin geometry |
| 41, 42 | `strings_tags_core.bin`, `strings_tags_poi.bin` | FCC4 bundle tiers, edited in record order |
| 43 | `strings_poi_everything.bin` | the planet everything tier’s FCC4 name pool, edited in slot order (v31) |
| 44, 46 | `place_tags.bin`, `poi_tags.bin` | STG1 ids (ranks) remapped into the names dir's own tier. Place rows and compact POI tiers carry the parent's merge runs inline (stride 0xFE, v28). The all and everything POI tiers use sparse deltas by slot. |
| 45 | `admin_tags.bin` | STG1 ids (ranks) into the names dir's own tier, sparse delta by polygon slot, string remap |
| 47–49 | `place_imp.bin`, `admin_imp.bin`, `poi_imp.bin` | SDB1 importance values and fallback overrides, no remap |
| 50 | `search_chains.bin` | tuple source runs, inserted tuples and polygon slot edits |
| 51–53 | `place_chains.bin`, `admin_chains.bin`, `poi_chains.bin` | SDB1 chain ids, remapped row merges |
| 54 | `poi_radius.bin` | a Cities landmark's radius byte (`admin-minimal/poi/`): SDB1, parallel delta along poi_records, carrying its merge runs inline, remap kind 0 (v33) |
| 55 | `admin_kept_parts.bin` | beside the admin polygons: SDB1 admin slots, the kept part of each part place search leaves out, sparse delta by polygon slot, remap kind 0 (v35) |

Only the immich-profile core's device build reads chains, so only the
selections that build that core take them: a mode dir beside every POI. The
full and no-addresses modes, which hold the same place rows, take their
dictionary and columns from `chains/{simplified,exact}/all` under their
region, by their boundary precision. The admin dir holds fewer place rows, so
it takes `chains/admin-{simplified,exact}/all`: the same dictionary, admin
and POI columns, and a place column of its own rows, whose diff aligns on the
admin dir's points. Every other selection takes none. The builder writes
those four dirs alone. With `--host-data` it keeps
`chains/{simplified,exact,admin-simplified,admin-exact}/{none,major,notable,all}`
and `chains/minimal/none`, for the host's indexes of every selection. The
geometry determines membership. Admin-minimal has its own polygon slots and
takes no POI tier. Each chain directory patches independently. POI tiers on
the same geometry share identical dictionary, place and admin bytes, so `all`
written alone holds the bytes it holds beside the other tiers. A standalone
build keeps one dictionary in the base directory and each POI tier's column
beside its records. With `--poi-everything`, the planet also has
`chains/exact/everything`, with its own dictionary and columns: the
everything tier takes exact boundaries alone.

Dictionary rows follow lexicographic level-tuple order. Each is an unsigned
varint count followed by that many absolute varint polygon slots. Columns
store dictionary row numbers in record order, with NO_DATA for excluded
records. The device sorts on the ids and reads the dictionary in one forward
pass.

GCPATCH v29 uses stride 0x100 for chain edits. The dictionary section starts
with the old and new tuple counts, a list of retired polygon slots, and a list
of edit recipes. Counts, slots, positions and recipe ids are unsigned varints.
Each recipe lists newly included slots with their positions in the output tuple.
The diff matches tuples by their full bytes first and then by the polygon
slots that occur in both dictionaries. A boundary retiring from thousands
of tuples is sent once.

Runs follow in target dictionary order. Each gives its recipe id and row
count. Id 0 carries literal tuples. Id 1 copies a span of old tuples. Higher
ids copy a span, remove its retired slots, and apply the indexed additions.
Source spans start at a zigzag delta from the preceding source span's end.
Old tuples without a target drop out. A separate stream maps old ids to the
new ids used by the columns, including multiple old ids that now name the
same tuple. Each run gives the count of unmapped old ids to skip, a count
of consecutive mapped ids, and a zigzag delta from the previous target end.
A skip that reaches the end of the old dictionary terminates the stream.

A column carries MATCH, DELETE, INSERT and REPLACE runs. MATCH copies old
ids through the dictionary remap, preserving NO_DATA. INSERT and REPLACE
carry new ids as varints. Place and POI columns carry their own row alignment
from the parent points: the full dir's place rows (only the full mode takes
the chains, and the admin dir holds fewer) and the tier's POI records. An
isolated diff can align on neighbouring chain ids.
Admin columns follow polygon slots. The device needs only the old chain dir.

The four admin geometry files (`ADMIN_SLOT_FAMILIES`) follow the place nodes
as arc_index, arc_vertices, admin_polygons, admin_rings, ahead of the admin
cells. A slot file's record j is slot j on both days (a dead slot keeps a
tombstone, no slot is reused the day it dies), so the diff merges it by
position: a slot both days hold is a MATCH (its block offset an offset fixup)
or, for an admin polygon whose other fields changed, a REPLACE; slots past the
old end are INSERTs. Its block is kept, edited with its unchanged head and
tail kept, or replaced; a birth or a recycled slot's block is an INSERT, a
death's a DELETE. The patcher replays them as any merge section. A file the
new dir lacks gets no section, so a dir without admin geometry carries none;
an empty one (Antarctica's dirs) goes as a full replacement of nothing, as
COPY_OLD never stands for an empty file.

The two slot files, `arc_index.bin` and `admin_polygons.bin`, are encoded
families ("arc_index" and "polygons" in `gcs_patch.h` and in the diff's
logical families). Their logical forms are what the patch has always merged:
a u32 offset per arc slot and a 16-byte record per polygon slot. On disk
`admin_polygons.bin` (build 34, `builder/src/admin_polygon_files.h`) is a
10-byte record a slot (name_id, area and a u16 code of its country code,
level byte and rank) and the table of those triples, in the order the slots
first give them, with its count (at most 65,535, the format's cap); its ring
offsets and the end of admin_rings.bin are `admin_ring_index.bin`, written
beside it (a fixed index, as `arc_index.bin` is: the Elias-Fano offset
index was 0.73 bytes a record against 1.17 on Cities, but slowed Cities'
warm find_admin median by 10.6% over the C7 tree on the city points where
the fixed index costs 2.9%).
The codes follow from the rows alone, so the decoder (which reads the table
by pread before it streams, at most 256 KiB) and the encoder (which holds
the code map, at most 512 KiB) agree with no builder state, and a day that
renumbers them changes no patch byte. Like arc_index, the family holds more
than its logical stream (the ring index's end), so the patcher never copies
it as its files sit. On disk
`arc_index.bin` is a fixed index (build 33, `builder/src/fixed_index.h`:
blocks of 256 values, each value's residual from its block's line at a fixed
width, the blocks' origins, spans, offsets and widths in a directory; the
Elias-Fano offset index, `offset_index.h`, is a third smaller but its
lookups slowed an admin lookup, which reads an arc's span per ref, past its
budget, and its bits pack no tighter to a general-purpose compressor): the
offsets and then the end,
arc_vertices.bin's size, which the decoder holds to the old dir's file and
the encoder takes from the client list; the encoder spills the index's
directory to a scratch file and appends it after the last block. The file
holds more than the logical stream: a day that changes only the last arc's
block keeps every slot's offset, so arc_index goes as COPY_OLD while its end
moves. The patcher therefore never copies the family as its file sits; it
decodes the offsets and encodes them again with the new end. The diff's
group 7 reads both through `merge_path`, the old one mapped private for its
string remap; the blocks (`arc_vertices.bin`, `admin_rings.bin`) are read
where they sit. The patcher reads each old slot file once, front to back,
through its family's decoder, and writes the new one through its encoder.
The GCPATCH bytes and the patcher's memory bound do not change, so the
on-disk forms can: the "derived section" of the disk size work (arc_index
written while arc_vertices streams) is built this way, with no new section
kind. A true derived section, with arc_index absent from the patch, was
rejected: it saves only the offset fixup runs, a few KB a day, and needs a
merge of arc_vertices structured by slot.

`admin_own_names.bin` follows them the same way (v25): a record of 8 bytes
(`types.h` AdminOwnName) for each polygon that goes by the English name of
the place node it links, its slot and its own name (a core string), ascending
by slot. It merges by content as any record file of a string field: a polygon
whose own name only moved in the strings MATCHes, a polygon newly named so is
an INSERT, and one no longer named so a DELETE. The planet's boundary tiers hold
about 26,000 of them.

### Search tags and host files

Each bundle holds bytewise-sorted key/value pairs separated by U+001E.
U+001F separates each key from its value. A row holding only its existing
name has id NO_DATA. Places and admin slots share tier 5. POIs use
tier 6 and each POI directory ships a prefix ordered by the first tier
that needs each bundle. The seven entries in `strings_layout.json` give
the global ids even for selections that omit tiers. The planet's
`poi/everything` layout alone lists an eighth, its own name tier. Admin-minimal
compacts its rows, slots and bundles.

With `--host-data`, street, address, interpolation and POI address tags
are row-indexed in `street_tags.host`, `addr_tags.host`, `interp_tags.host`
and `poi_addr.host`. The search crate writes them (`search/src/tags/blob.rs`,
called through `src/tag_columns.h`): each block of 16 rows is one zstd frame,
compressed at level 9 with a dictionary trained on blocks of about 131,072
sampled rows (none when the samples hold under 1 MiB). A frame decodes to its rows' byte
lengths as LEB128 varints, then their UTF-8 bytes. The file holds the
dictionary, the frames, one u64 file offset per group of 1,024 frames, each
frame's u32 end relative to its group's offset, and a footer of three u32s:
the dictionary's length, the row count and the magic `GCTB`. Each POI
directory has an SDB1 `poi_classes.host` of ids into its local
`poi_class_names.host` dictionary in the same column format. A dictionary entry starts with the
displayed `class=type`. When the searchable categories differ from that
single pair, U+001F introduces their complete list, sorted and separated
by U+001E. The list may be empty. Place and
POI row maps are `place_nodes.osm_ids` and `poi_rows.osm_ids`. The
simplified admin tier gets its polygon slot map beside its geometry.
These host files are excluded from client selections, patches and
compression.

`build-index --wikimedia-importance FILE` accepts Nominatim's
`wikimedia-importance.csv.gz` or its decompressed TSV, and refuses a file it
cannot open or that lacks the table's header before it reads the PBF. The
nightly passes the copy that Update Importance Inputs
(`geocoder-importance.yml`) mirrors from nominatim.org and names in
`geocoder/importance/latest.json`, and fails without it. The builder uses the
file's first Wikidata row for each item and matches Wikipedia titles in
Nominatim's language order. It writes the importance columns beside their
records in the dirs of the selections that build the immich-profile core,
the only reader: each mode dir's `place_imp.bin` and `admin_imp.bin` (full,
no-addresses and admin) and `poi/all/poi_imp.bin`; with `--host-data`, in
every mode and POI dir (and the standalone layout always). A wiki score uses units of 1/655,350,000.
Zero means the record uses the default rank formula. Bit 30 alone
represents an actual zero wiki score. Bit 31 marks a fallback rank
override in the low byte, or a one-rank capital promotion when bit 29
is also set. When the import matches Wikimedia records, `--host-data`
also writes `street_imp.host` and, in full mode, `addr_imp.host`. These
SDB1 columns follow the street and address row order and use the same
units and zero convention.

`--host-data --secondary-importance FILE` accepts the published
`wikimedia-secondary-importance.sql.gz` or its decompressed SQL dump, which
the same workflow mirrors beside the table.
It writes SDB1 `place_raster.host`, `admin_raster.host`,
`poi_raster.host`, `street_raster.host` and `addr_raster.host`.
Values are unsigned raster pixels. The admin column also stores the
fallback rank plus one above the low 16 bits. For a linked area this
describes the higher-scoring default from the area and its linked node.
Full-profile search compares it with the shipped wiki score when both
are available.

## Performance

| Operation | Europe | Planet |
|-----------|--------|--------|
| Patch application, 1 core, cold cache (`full`, one day; plain / low-memory) | **48 s / 78 s** | **137 s / 215 s** |
| The same in a 32 MiB memory limit (page cache included) | 84 s / 88 s | 243 s / 240 s |
| Patch peak anonymous memory (plain / low-memory) | **0.83 / 1.61 MiB** | **0.66 / 1.84 MiB** |

Measured from 2026-10-18 to 10-19 with GCPATCH v12; see "Patcher memory and speed" above.
With GCPATCH v17 and the packed street, interpolation and address files (2026-11-15, the same
days): planet `full` takes 122 s, 138 s in a 32 MiB limit, and no variant's patch more than
2.08 MiB of anonymous memory.

One deterministic `build-index` run writes the planet and every continent in
about 5 minutes on 64 cores, and `geocoder-diff` makes the patches of all the
variant dirs (126 then) in about 6 minutes on the same box (see `OPTIMIZATION_LOG.md`).

## TODO (Priority Order)

### Completed
1. ~~Sequential planet test~~ — **PASS** (3 distinct weekly snapshots, old diff tool)
2. ~~Parent-aware coordinate merge~~ — **DONE** (street_nodes 33%→7%, admin_vertices 210%→2.4%)
3. ~~String-level merge~~ — **DONE** (83 MiB → ~100 KB)
4. ~~Planet test with optimizations~~ — **DONE** (852 MiB → 186 MiB)
5. ~~Build determinism~~ — **PASS** (Germany, Europe, Planet — all verified)
6. ~~Eliminate explicit string remap~~ — **DONE** (derived from string diff)
7. ~~Struct padding fix~~ — **DONE** (explicit padding in AdminPolygon/InterpWay)
8. ~~Addr_points dedup~~ — **DONE** (4.4M duplicates on planet, fixed non-determinism)
9. ~~Delta-encode fixup tables~~ — **DONE** (148 MiB → 39 MiB for Europe, Europe patch 68→34 MiB)
10. ~~Run planet with delta fixups~~ — **DONE** (160 MiB → 77 MiB, all 14 MATCH)
11. ~~Secondary ID matching~~ — **DONE** (recovers ~87K additional ID mappings on Europe, reduces corrections)
12. ~~Fix admin polygon country_code hash~~ — **DONE** (was reading padding byte instead of country_code)

### Must Do
- ~~Sequential test with optimized diff on planet~~ — **PASS** (160 MiB + 159 MiB, both steps byte-identical)
- ~~Sequential test with all optimizations on planet~~ — **PASS** (74 + 73 MiB, both steps all 14 MATCH)
- **Verify patched planet still serves correct data** — Spot-check geocoding results against fresh build

### Should Do (Patch Size)
- ~~Run planet with secondary matching~~ — **DONE** (77→73 MiB, street corrections 2.03M→1.59M, admin corrections 193K→4.6K)
- ~~Further reduce cell corrections~~ — **DONE** (strategy-2 stable IDs; per-cell lost / gained ids since v6)

### Nice to Have (Performance)
- ~~Parallel merge building~~ — **DONE** (geocoder-diff builds each file family on its own thread)
- ~~Streaming patch application~~ — **DONE** (patch, dataset and scratch reads use bounded positional windows)
- ~~Code cleanup~~ — **DONE** (legacy patch paths and prototype tools removed)

### Future Consideration (Format Changes)
- **Inline node storage** — Store way nodes inline instead of separate flat array. Eliminates coordinate cascade entirely. Requires server format change.
- ~~Content-addressed record IDs~~ — superseded by strategy-2 stable IDs, which keep record IDs, and so entry files, stable across builds with no server format change
- **Fixed-size cell slots** — Pre-allocate per cell. Analysis showed 2-6x space waste due to skewed distribution.

## File Inventory

### Core files (committed)
- `src/build_index.cpp` — Deterministic ordering
- `src/types.h` — Explicit struct padding
- `src/s2_helpers.cpp` — Zero padding in AdminPolygon creation
- `tools/geocoder_diff.cpp` — Diff tool
- `tools/geocoder_patch.cpp` — Patch tool
- `tools/patch_format.h` — Shared format definitions + rebuild functions
- `tools/merge_sequence.h` — Positional merge of record files
- `tools/sequential_file_reader.h` — The patcher's forward reads of old files (pread)
- `tools/generate_patches.sh` — CI: diff, isolated apply and verify for every variant
- `tools/link_client_files.sh` — An isolated copy of a variant dir (its client files only)
- `tools/verify_patch.sh` — Whole client file set comparison
- `CMakeLists.txt` — Build targets
