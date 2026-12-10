# Geocoder Index Updates — Client Guide

## S3 Structure

```
builds/
  latest.json                              # entry point for all clients
  2026-04-07/
    configurations.json                    # build metadata + axes/components/files/units + sha256s
    checksums.sha256                       # on-wire hashes (*.zst, *.gcpatch, *.json)
    carried.json                           # admin boundaries carried / lost (monitoring, not a client file)
    planet/
      full/            *.bin.zst + places.tt.zst + street_ways.tt.zst
                       + interp_ways.tt.zst + addr_index.tt.zst
                       + strings_layout.json(.zst) + attribution.json(.zst)
                       + patch.gcpatch
      no-addresses/    ... (places, street_ways units)
      admin/           ... (places unit)
      admin-minimal/   ... (places, arcs, polygons units)
        poi/           poi_cells.bin.zst + poi_entries.bin.zst + poi_radius.bin.zst
                       + strings_poi.bin.zst + pois.tt.zst + strings_layout.json(.zst)
                       + poi_meta.json(.zst) + poi_attribution.json(.zst) + patch.gcpatch
                       (Cities' landmarks, in admin-minimal's strings)
      quality/
        simplified/    arcs.tt.zst + polygons.tt.zst + patch.gcpatch
        exact/         ...
      poi/
        major/         poi_cells.bin.zst + poi_entries.bin.zst + strings_poi.bin.zst
                       + pois.tt.zst + strings_layout.json(.zst) + poi_meta.json(.zst)
                       + poi_attribution.json(.zst) + patch.gcpatch
          exact/       the same files, its own (with every outline as OSM has it)
        notable/       ...
        all/           ...
      water/
        all/
          simplified/  admin_cells.bin.zst + admin_entries.bin.zst
                       + strings_core.bin.zst + water_cut_arcs.bin.zst + arcs.tt.zst
                       + polygons.tt.zst + strings_layout.json(.zst)
                       + water_meta.json(.zst) + attribution.json(.zst) + patch.gcpatch
          exact/       ...
        major/
          simplified/  ...
    europe/
      full/            ...
      no-addresses/    ...
      admin/           ...
      quality/         ...
      poi/             ...
    africa/            ...
```

A file is published either as its own `<path>.zst` or inside a transport unit
(`*.tt.zst`, below), never both.

## Files Overview

A complete geocoder index for a given region and configuration takes the following components:

### Mode directory (pick one)

| Mode | Files | Description |
|------|-------|-------------|
| `full/` | 24 files (+6 optional) | Streets + addresses + interpolation + admin + postcodes |
| `no-addresses/` | 17 files (+4 optional) | Streets + admin + postcodes (no address points) |
| `admin/` | 9 files (+4 optional) | Admin cell indexes + place nodes + postcodes |
| `admin-minimal/` | 15 files | The admin polygons of an answer's country, state, county and city, none below a city (countries, levels 3-8 and the settlements of levels 9-12 that answer as cities) + place nodes, with its own polygons over the minimal arc set, simplified to within 37.5 m on an 11 m grid (a ring that grid would collapse keeps the 1.1 m one; takes the place of the quality dir, so pick simplified), and only the core strings its records and its landmarks name. With POI tier `landmarks` alone |

Optional files are written only when the data has them; see `optional_files`
under configurations.json below. `admin-minimal/`'s strings and polygon ids
are its own, so no other dir's offsets or ids can be read against it: the
admin-minimal mode takes no shared POI tier, whose parent polygons and names
point into the shared ones, but its own, `landmarks` (`admin-minimal/poi/`,
which no other mode takes): the 250,000 landmarks of the major tier with the
most Wikidata sitelinks (a continent's, those of the planet's in it; one in
yesterday's set stays while it ranks within 275,000), each whole, as points
(a multipolygon one for each of its outer rings), each point with a
radius byte in `poi_radius.bin` (0 a point, 1 no circle, 2-255 a circle of
0.5 m × 2^((byte − 2)/12)), its parent in admin-minimal's slots and its name
in admin-minimal's core or in the dir's own `strings_poi.bin`, the POI tier
of admin-minimal's layout. Both dirs write the same `strings_layout.json`;
the download takes admin-minimal's.

The place nodes come as three files: `place_cells.bin` (the admin cells'
keys and each one's rows), `place_nodes.bin` (the visible nodes in cell
order, bit-packed)
and `place_hidden.bin` (the ones a boundary hides), which the server reads
as they are.

Every mode dir holds `attribution.json`, the credit of the data it holds
(Attribution, below). A selection takes one mode dir, so every dataset holds
its credit at `<dataset>/attribution.json`, and a dataset with a POI tier
the tier's `poi_attribution.json` beside it where the build has one.

### Quality directory (pick one)

| Quality | Files | Description |
|---------|-------|-------------|
| `quality/simplified/` | 7 files | Admin boundaries simplified to within 37.5 m (less for small areas), on a 1.1 m grid |
| `quality/exact/` | 7 files | Every OSM point of every admin boundary, with nothing simplified, snapped or capped |

Both hold the admin polygons (postcode areas among them, at level 13) as
`admin_polygons.bin`, the same bytes in both, and their rings as
`admin_rings.bin`, each ring block at the offset `admin_ring_index.bin` gives
its slot. Each ring is a list of refs to the arcs of `arc_index.bin` and
`arc_vertices.bin`, the borders the polygons on either side of them share, each
stored once; those two files are what the tiers differ in, and the boxes in
`admin_rings.bin` (each chunk of refs is boxed by its arcs' vertices as the
tier stores them), so each tier's rings and ring index are its own.
`admin_own_names.bin` beside them (and in the admin-minimal dir) holds the
own name of each polygon that goes by the English name of the place node it
links, which the addr:city crosscheck and place search read too, and
`admin_kept_parts.bin` the part place search keeps of each multi-part
boundary, for each part it leaves out, which place search alone reads.

### POI directory (optional, pick one)

| Tier | Files | Description |
|------|-------|-------------|
| `poi/major/` | 7 files | Major POIs only (airports, national parks, cathedrals, volcanoes, etc.) |
| `poi/notable/` | 7 files | Major + notable POIs (museums, castles, stadiums, beaches, etc.) |
| `poi/all/` | 7 files | All POIs including minor ones (picnic sites, small galleries, etc.) |
| `admin-minimal/poi/` | 7 files | Cities' landmarks, admin-minimal's alone: points with a radius byte (`poi_radius.bin` in place of `strings_layout.json`, which admin-minimal's serves), no outlines |

POI files: `poi_records.bin`, `poi_vertices.bin`, `poi_cells.bin`, `poi_entries.bin`, `strings_poi.bin`, `strings_layout.json`, `poi_meta.json`, and `poi_attribution.json` (optional: Wikidata's credit, where its sitelinks ranked a POI of the tier, and the Wikipedia importance's, where it scored one; Attribution, below). POIs with Wikipedia/Wikidata tags are promoted one tier.

The POI outlines follow the boundary precision. Each tier dir holds them as
the simplified boundaries take them: a POI relation's rings, and the closed
ways of more than 500 vertices, simplified with a tolerance of 50 m without
an edge crossing or touching another where OSM's outline has none, or the
ring turning the other way (where it would, the outline stays as OSM has
it); every other outline as OSM has it; each on the grid its size takes.
Its `exact/` dir is a whole POI dir with every outline as OSM has it, each
vertex as the builder reads it (its f32 value, as the server reads every
coordinate: on the grid its size takes where that keeps every vertex, else
the 1e-7 degree grid where that does, else the f32s themselves, which near
the equator and the prime meridian are finer than that grid):
its `poi_records.bin`, `poi_vertices.bin`, `poi_cells.bin` and
`poi_entries.bin` hold the same records in the same order but for their
outlines, and its other files are the tier dir's, byte for byte. Exact
boundaries take the exact dir in place of the tier dir (component
`poi-exact.<tier>`, which `replaces` all of the tier dir's files), and patch
it with its own patch: a client patches each dir it holds files of, and a
patch needs every file of its dir.

### Search names (pick one)

The `names` axis offers `en` (the stored name, a distinct English name,
`ISO3166-2`, and `ref` only where it is the subdivision part of that code,
AZ beside US-AZ) and `all` (all available search name keys). Cities
selects `en`. Standard, streets, addresses and max select `all`: a place
search over `en` finds no place by its native name (München, 東京).

Take `strings_tags_core.bin`, `place_tags.bin` and `admin_tags.bin` from
`names-<value>/` under the selected mode directory. With a POI tier, take
`strings_tags_poi.bin` and `poi_tags.bin` from `names-<value>/` under that tier.
Install these files in the flat dataset by basename. Each names directory has
its own patch and its columns use offsets into its own string tier. Search
indexes derive their names from the installed files. The mode and POI tier
select the `name-files.<value>-<variant>` components whose sizes appear in
`component_sizes`.

### Everything tier, host files and full search (the everything preset)

The `everything` preset selects the planet in full mode with exact
boundaries, all names, water `all-exact` and the POI tier `everything`.
That tier exists only for the planet, beside full coverage, exact boundaries and
all names: the full place search is built of them alone. A build makes
it with `build-index --host-data --poi-everything` and
`build_search_indexes.py --full`. The nightly builds neither, so its
configurations.json lists none of the tier's files, nor the everything
preset: `compress_index.py` keeps only the presets whose selection's files
the build holds. The tier takes:

- `poi/everything/`: its records, cells, entries, `strings_poi_everything.bin`
  (the names of the rows no other tier holds), `poi_meta.json`, its
  importance and its `strings_layout.json`, which lists that eighth string
  tier in place of the full mode's layout. Its curated rows keep their names
  in `poi/all/strings_poi.bin`, which the tier takes with `poi/all`'s
  `poi_attribution.json`.
- `chains/exact/everything/` and the names of `poi/everything/names-all/`.
- The host files the full place search reads (`host.full`,
  `host.everything`): the `*.host` files and row maps (`*.osm_ids`) of `full/`
  and `poi/everything/`, and `quality/exact/admin_polygons.osm_ids`.
  Install them by basename like the other files.
- The full place search index (`full-search.everything`,
  `search_index.full`). Install it in
  `<dataset>/full-search/`. It is optional, like the immich-profile core: a
  build whose index step failed publishes none. Clients open it with the
  `full` profile and never build it on a device.

No patch covers the host files or the index. A daily update fetches each of
them whose sha256 changed.

### Island and Antarctic land directories

Every selection includes one island dir and `{region}/antarctic-land/{quality}/`.
The island dir is `{region}/islands/exact/` with exact boundaries; with
simplified ones, `{region}/islands/admin-minimal/` in admin-minimal mode,
`{region}/islands/admin/` in admin mode with a POI tier, and
`{region}/islands/simplified/` in admin mode without POIs and in the other
modes. Install their files under `islands/` and `antarctic-land/`
respectively. Apply the patch for each selected dir inside that directory.
Each has its own admin polygons, rings, arcs, cell index, core strings,
string layout and OSM attribution.

### Water directory (optional, pick one)

| Water | Files | Description |
|-------|-------|-------------|
| `water/major/simplified/` | 12 files | The seas and oceans, in builds that pin the marine areas; every named water area of 100 km² or more, whatever its kind (lakes, reservoirs, wetlands, glaciers and the rest), and bays, straits, fjords, sounds, lagoons and harbours of 10 km² or more; whole rivers and canals whose areas sum to 100 km² (5 km² with a Wikidata item). Those are the thresholds to enter: one in the previous build's tier stays down to 90 km² (9 km² for coastal water, 4.5 km² for a river). Shores simplified with a tolerance of 37.5 m |
| `water/all/simplified/` | 12 files | Every named water area, every river or canal area its waterway names, and the seas and oceans in builds that pin the marine areas. Shores simplified with a tolerance of 37.5 m |
| `water/all/exact/` | 12 files | The same with every OSM point of every shore |

Water files: `admin_polygons.bin`, `admin_ring_index.bin`, `admin_rings.bin`, `arc_index.bin`,
`arc_vertices.bin`, `admin_cells.bin`, `admin_entries.bin`,
`strings_core.bin`, `strings_layout.json`, `water_cut_arcs.bin` (a bit per
arc slot, set for a cut between two pieces of one water, which the server's
`water.landmark` takes for no shore), `water_meta.json` (each type code's
class, type and Nominatim rank) and `attribution.json`. The names of
the admin geometry, but a set of their own: their records, slots, arcs,
cells and strings point into nothing else, and nothing points into them. A
client puts them in `<dataset>/water/` (their component's `dir`, below), not
beside the other dirs' files, and patches that dir on its own. Exact
shores (`all-exact`) go with exact boundaries alone, as they add no answer
over `all`; either boundary precision takes the other water values. The
seas and oceans (Marine Regions'
sea areas, cut to OpenStreetMap's land) are in a continent's dirs where its
region takes in the coastal sea; only the planet's reach the open ocean.

The query server and the node binding load `<dataset>/water/` with the
dataset, a dir of all its files but `attribution.json` or of none (some
without the rest fail the load), and answer the water holding a point in a
`water` field beside the address, which it never changes (README.md,
NOMINATIM_REFERENCE.md). Place search's build loads the dataset, its water dir
with it (one some of whose files are missing fails that load too), but does
not derive its index from the water files, so adding, switching or patching
just that layer does not invalidate a shipped search index.

## Transport units

Some files download as a transport unit: a download-only form of them, their
values in byte-aligned columns, which compress better than the packed files
do (`server/src/transport.rs`; [builder/PATCHING.md](builder/PATCHING.md#transport-units)
has the format). Every dir holding all of a unit's files publishes the unit as
`<dir>/<unit>`, and that is the only form those files are published in:

| Unit | Files | Dirs |
|------|-------|------|
| `places.tt.zst` | `place_cells.bin`, `place_nodes.bin`, `place_hidden.bin`, `strings_core.bin` | `full/`, `no-addresses/`, `admin/`, `admin-minimal/` |
| `pois.tt.zst` | `poi_records.bin`, `poi_vertices.bin` | `poi/*/`, `admin-minimal/poi/` |
| `arcs.tt.zst` | `arc_index.bin`, `arc_vertices.bin`, `admin_rings.bin` | `quality/*/`, `admin-minimal/`, `water/*/*/`, `islands/*/`, `antarctic-land/*/` |
| `polygons.tt.zst` | `admin_polygons.bin`, `admin_ring_index.bin` | `quality/*/`, `admin-minimal/`, `water/*/*/`, `islands/*/`, `antarctic-land/*/` |
| `street_ways.tt.zst` | `street_ways.bin` | `full/`, `no-addresses/` |
| `interp_ways.tt.zst` | `interp_ways.bin` | `full/` |
| `addr_index.tt.zst` | `addr_index.bin` | `full/` |

The places stream starts with the core names in first-use order, references from
visible and hidden rows, and the sorted unused names. The client rebuilds
`strings_core.bin` and uses its ranks when it writes the place rows.

A unit decodes into exactly the files it holds, byte for byte, each checked
against its `sha256` in `files`; the client then holds what a plain download
gives, so patches apply to it as to any other copy. Only the geocoder's code
decodes a unit: the query-server library (`query_server::transport::decode_into_dir`,
which the server's downloader runs), the node binding
(`createTransportDecoder(dir, files)`: `write(chunk)` each chunk of the unit
as it downloads, then `finish()`) or the CLI
(`geocoder-transport decode <unit.tt.zst | -> <dir>`, a bin of
`geocoder/search`). zstd alone does not give the files.

Each decoder writes a unit's files in a hidden dir of its own in the
dataset dir (`.transport.<pid>.<n>`) and moves them into place once the whole
unit has decoded and, but for the CLI's `decode`, which checks no hash, every
file's sha256 is the one `files` gives; the files they replace go into that
dir first and are removed once all are in. On any error the dataset dir is
as it was once the decode finished what killed decodes left there (below):
the files moved in so far are taken out again and the ones they replaced put
back. Two decodes of one unit into a dir at once on one machine each put
complete files in place, the later install's standing. So a download needs
the largest unit's files' size free beside the dataset (planet `poi/all`:
1.16 GB), and a unit that fails is fetched again whole. Decoding holds the
zstd window (8 MiB) and one chunk of the unit's columns (1 MiB, more only for
a single polygon or arc larger than that).

A decode that stops before it can clean up (its process killed, say) leaves
its dir behind, perhaps part way through moving files into place. What follows
holds for a process that stops, not for a machine that does: a decode syncs
nothing to disk, so after a power cut a file it moved in may hold bytes that
never reached the disk, and the file it replaced be gone. Check the dataset's
files against their `sha256` then.

On unix decodes take two locks, both exclusive flock(2) locks: the install
lock, on the dataset dir, and each decode's own lock, on its own dir. A
decode:

1. takes the install lock, waiting while another decode holds it;
2. finishes the leftovers: it tries the lock of each `.transport.<pid>.<n>`
   dir there; one held is a running decode's, decoding into it, and stays;
   one it takes is a dead decode's, and is finished (below), unless it is
   gone by then: its decode removed it, empty, before it let go of the lock;
3. makes its own dir and takes its lock, held until after the dir is
   removed, then lets go of the install lock;
4. decodes the unit's files, as other decodes do theirs at the same time;
5. takes the install lock again and finishes the leftovers again (decodes
   that died meanwhile; its own dir is locked, so it stays): a lock that
   fails here fails the decode before it moves a file in, whatever the
   error, ENOLCK too (which flock(2) gives also when the kernel is out of
   lock records), as only the lock of step 1 tells a file system without
   locks;
6. moves its files into place, removes its dir and only then lets go of the
   install lock (on an error, once it put back what it replaced).

So installs go one at a time, and an install killed part way is finished
before any later install goes in, never after it.

A decode puts an empty `.installed` in its dir once all its files are in
place, before it removes the ones they replaced: a leftover holding it is
removed, with those files, and the decode's files stay. A leftover without it
is undone: each file the decode replaced (`.earlier.<name>` in the dir) goes
back to `<name>` in the dataset dir, over the decode's file or where there is
none, then the dir is removed. A file the decode moved in that replaced none
stays, complete and checked as any decoded file is. A dir that can't be read,
or holding a file that can't go back (a directory in its place, say), stays
with what is still in it, for a later decode to try again; so does the dir of
a decode that failed and couldn't put back a file it replaced (its error names
the file). While such a dir would put a file back over one a decode is to put
in place, or can't be read, opened or locked, so that no decode can tell, that
decode fails before it moves a file in, naming the dir: finished after the
install, the dir would undo it. A decode it holds no file for goes ahead. The
server's downloader finishes the leftovers in a dir, as step 2 does, before it
reads the dir, and fails while one stays that would put a file back: else a
later decode would put back a file once the download had listed the files to
remove. On a
file system without locks, or on platforms other than unix, decodes take no
locks at all: none finishes leftovers, which stay until removed by hand, and
installs are not serialised (the last to move a file in wins, and one that
fails while another installs may undo some of that one's files).

The locks are flock(2) locks, and on a network file system (NFS, SMB) a lock
on a dir is seen only by the machine that takes it. A decode on one machine,
into a dataset dir another machine shares, takes the install lock while a
decode on the other machine holds it, and finds that decode's dir unlocked:
it may finish that dir while the decode runs, leaving older files in place of
its files or failing it. Decode into such a dir from one machine at a time.

## latest.json

The entry point for all clients:

```json
{
  "build_version": 19,
  "patch_version": 18,
  "latest": "2026-04-10",
  "previous": "2026-04-09",
  "oldest_indexes": "2026-04-08",
  "oldest_patches": "2026-03-27",
  "updated_at": "2026-04-10T02:30:00Z"
}
```

| Field | Description |
|-------|-------------|
| `build_version` | Incremented when file structure changes. If this doesn't match your local version, download fresh. |
| `patch_version` | Incremented when patch format changes. If this doesn't match your local version, download fresh. |
| `latest` | Most recent build date. |
| `previous` | The date `latest` patches from, or `null` when `latest` has no patches (a fresh build). |
| `oldest_indexes` | Oldest date that still has full `.bin` index files of this `build_version` available for download. `latest` when no older one does. |
| `oldest_patches` | Oldest local date that can patch to `latest`. Each later build on the `build.previous` chain has its manifest, patches and wire checksums. The local date's manifest may already have expired. |

## configurations.json (per-build)

Each build date has a `configurations.json` covering both the per-build
metadata (formerly in `manifest.json`) and the schema that drives the
client UI — the credit of the data (`attribution`, below), axes
(region/mode/quality/poi_tier), components (which files belong to each
axis value), constraints, presets, the flat `files` map keyed by relative
path with `size_raw`/`sha256` and either `size_zst` (the file's own `.zst`)
or `unit` (the transport unit that holds it), and the `units` map of the
build's transport units:

```json
{
  "schema_version": 1,
  "build": {
    "version": 19,
    "patch_version": 18,
    "date": "2026-04-10",
    "previous": "2026-04-09",
    "built_at": "2026-04-10T09:00:14Z",
    "wikidata_date": "2026-04-08",
    "postal_cities_previous": "2026-04-09"
  },
  "attribution": [ { "id": "osm", "text": "© OpenStreetMap contributors", "licence": "ODbL 1.0", ... }, ... ],
  "axes":        { "region": { ... }, "mode": { ... }, ... },
  "components":  { "mode.full": { "files": ["{region}/full/...", ... ] }, ... },
  "constraints": [ { "when": { "mode": "admin-minimal" }, "requires": { "quality": "simplified" } } ],
  "presets":     [ { "id": "cities", "selections": { ... } }, ... ],
  "transport":   { "version": 7, "units": [ { "unit": "places.tt.zst", "kind": "places", "files": [ ... ] }, ... ] },
  "files": {
    "planet/full/admin_cells.bin": { "size_zst": 6393328, "size_raw": 24807168, "sha256": "..." },
    "planet/full/place_nodes.bin": { "size_raw": 30573231, "sha256": "...", "unit": "planet/full/places.tt.zst" },
    "...": "..."
  },
  "units": {
    "planet/full/places.tt.zst": {
      "kind": "places", "transport_version": 8, "size": 30427178, "decode_scratch": 67108864,
      "files": ["planet/full/place_cells.bin", "planet/full/place_nodes.bin", "planet/full/place_hidden.bin", "planet/full/strings_core.bin"]
    },
    "...": "..."
  }
}
```

The static portions (attribution/axes/components/constraints/presets/
transport) come from `geocoder/builder/configurations.template.json` and are
stable across builds. CI splices in `build.*` and the `files` and `units`
tables during the build's compress step. `build.postal_cities_previous` is the
build whose `postal_cities.bin` gave this one yesterday's names (null for
none): a rerun of the same date takes that table again, whatever
`latest.json` names by then. `transport` lists the units a dir publishes when
it holds all of their files; `units` the ones this build has, each with its
kind, the transport version it was written in, its bytes on the wire and its
files. For places, `decode_scratch` gives an upper bound in bytes for the temporary
tables beside the staged members. A fresh install reserves the largest sum of
a selected object's download and its decode scratch. A client refuses a unit of a `transport_version` it doesn't read.

Each preset names one selection (`selections`) and its intended `audience`,
either a string or a list. Cities serves both `host` and `immich`. It ships
in Immich's base image and carries `"default": true`. Standard, streets,
addresses and max are for Immich. Everything is for hosted search.

A component's `optional_files` are written only when the data has them
(`addr_cities.bin` where a region has address points, `interp_postcodes.bin`
where a region has an OSM section postcode or a TIGER ZIP, the postcode
centroids where a region has postcodes,
`postcode_grid.bin` and `postal_cities.bin` in the mode dirs of a region
holding the United States, but admin-minimal's, which holds no postcodes); a
client skips any that are absent from `files`.

A component's `variants` add one more component, picked by the whole
selection: the first variant whose `when` names the selection's value on
every axis it lists (a variant without `when` takes any selection). Its
`component` is resolved like an axis component, `files`, `optional_files`,
`replaces` and all.
`strings_layout.json`, `poi_meta.json`, `water_meta.json`,
`attribution.json` and `poi_attribution.json` are listed and compressed like
the `.bin` files: the server can't load a region without the first two,
`water_meta.json` gives a water dir's kinds, and the last two are the credit
the data is owed.

A component's `dir` names the sub-dir of the dataset its files go in: the
`water.*` components' `"dir": "water"` puts their files in
`<dataset>/water/<name>`. A component without one puts its files in the
dataset dir by their names, as before.

`component_sizes` gives, per region, each component's bytes: `raw` its files
on disk, `wire` what downloading them costs (a unit's size once, or its share
by its files' raw bytes when the component holds only some of them; every
other file as its `.zst`). A component counts its own files, not its
variants', and only those the region has.

## Attribution

The data is owed credit, and the dataset carries it in two places:

- **`attribution`** in configurations.json: a list of every source, each with
  an `id`, the `text` to show, the source's `url`, its `licence` (and
  `licence_url`, but for public domain), the `notices` it must travel with,
  verbatim, and the components whose files can hold its data
  (`applies_to`, shell patterns over the component names):

  | `id` | Source | Licence | In |
  |---|---|---|---|
  | `osm` | OpenStreetMap: the dataset is a derivative database of it | ODbL 1.0 | every dir |
  | `geonames` | GeoNames: postcode centroids where OSM has none (`--external-postcodes`; GB_full, which the nightly loads), and the US place names the postal cities name a ZIP with where its votes take them (`--postal-places`; US.zip, which the nightly loads), with the notices of its readme (the Royal Mail one GB_full's, where a GB centroid is there) and the changes the dataset made to each (CC BY 4.0 section 3(a)(1)(B)) | CC BY 4.0 | the dirs of `full`, `no-addresses` and `admin`, the ones holding postcode centroids and the postal cities |
  | `codepoint-open` | Ordnance Survey Code-Point Open, which GB_full is derived from, with the Ordnance Survey, Royal Mail and National Statistics statements of its licence | OGL v3.0 | the dirs of `full`, `no-addresses` and `admin`, beside `geonames` where a GB centroid is there |
  | `tiger` | US Census Bureau TIGER/Line: US address ranges and ZIPs, postcode centroids where OSM has none, and the postcode grid's votes of the ranges' ZIPs | Public domain, credited as a courtesy | the dirs of `full`, `no-addresses` and `admin`, which hold the postcode grid |
  | `wikidata` | Wikidata: the sitelink counts of the POIs' items, which their importance takes (`--wikidata-sitelinks`, which the nightly passes) | CC0 1.0 | the POI tier dirs (and their `exact/` dirs) holding a POI whose importance took one |
  | `wikipedia-importance` | Nominatim's Wikipedia importance (`wikimedia-importance.csv.gz`, made by osm-search/wikipedia-wikidata from Wikimedia's dumps): the importance of the places, boundaries and POIs that link a Wikipedia article or Wikidata item (`--wikimedia-importance`, which the nightly passes), with the licences of the Wikipedia and Wikidata data it was made of and the changes the dataset made (CC BY-SA 4.0 section 3(a)(1)(B)). A notice names the secondary importance raster (`wikimedia-secondary-importance.sql.gz`, made by osm-search/secondary-importance from the Wikipedia importance of OpenStreetMap's areas), which a host build samples into its host files. Neither nominatim.org nor those projects state a licence for either file | CC BY-SA 4.0 | the dirs whose shipped importance files took a score from it, `full/`, `no-addresses/`, `admin/`, `poi/all/` and `poi/all/exact/`, in a host build too; and in the template the everything tier, the host files and the full place search index |
  | `marine-regions` | Marine Regions (Flanders Marine Institute): the seas and oceans, its intersect of the EEZs and IHO sea areas, with the changes the dataset made (cut to OpenStreetMap's land, which makes them part of its ODbL derivative database) | CC BY 4.0 | the water dirs holding a sea or ocean (`--marine`, in builds that pin the marine areas) |

- **`attribution.json`** in every mode dir (`full/`, `no-addresses/`,
  `admin/`, `admin-minimal/`) and every water dir
  (`water/<value>/<tier>/`): a JSON array of the entries above, without
  `applies_to`, of the sources of the data that dir holds, in the list's
  order. OSM's is always there; GeoNames's where the
  dir holds a postcode centroid that came from GeoNames, with the notice of
  its centroids, or the postal cities of a build given GeoNames's US places
  or yesterday's table, whose names they chose, with the notice of its
  names; Code-Point Open's and GeoNames's notice of GB_full where a centroid
  is a GB postcode's; TIGER's where it holds an interpolation or a centroid
  that did, or a postcode grid of a build whose TIGER ranges voted in it
  (so `europe/admin/` credits GeoNames and Code-Point Open,
  `north-america/full/` TIGER and GeoNames, and the admin-minimal dirs,
  which hold no postcodes, OSM alone); the Wikipedia
  importance's where the mode dir's `place_imp.bin` or `admin_imp.bin` took
  a score from it (a host build's extra importance files, the admin-minimal
  dirs', leave their credit files as they are); Marine Regions' where
  a water dir holds a sea or ocean (OpenStreetMap's alone in a build without
  the marine areas). The quality dirs hold OpenStreetMap data only, which the
  mode dir's OSM entry covers.
- **`poi_attribution.json`** in each POI tier dir (`poi/major/`,
  `poi/notable/`, `poi/all/`) holding a POI whose importance took the
  sitelink count of its Wikidata item, or whose shipped `poi_imp.bin`
  (`poi/all/`'s) took a score from the Wikipedia importance: Wikidata's
  entry, the Wikipedia importance's, or both, in the same form. Their other data is
  OpenStreetMap's, which the mode dir's OSM entry covers, so a dataset with a
  POI tier credits the union of the two files. It has a name of its own as a
  dataset's files land in one dir by name. The template lists it among the
  tier's `optional_files`.

A client shows the entries of the `attribution.json` and
`poi_attribution.json` it holds wherever it credits map data, a water dir's
beside its dataset's; the test portal's page shows the build's `attribution`
list but the sources of the water alone, as the portal serves no water,
which query-portal's `/datasets` passes on, and query-server's
`/test/credits` gives those of the datasets it loaded. Every reverse answer
also carries Nominatim's `licence` string (README.md).

## Client Decision Tree

### Fresh Install

```
1. GET builds/latest.json
2. Choose a date >= oldest_indexes (typically use latest)
3. GET builds/{date}/configurations.json
4. Choose region (e.g. europe), mode (e.g. full), quality (e.g. simplified), POI tier (e.g. notable)
   water (e.g. none), and names (e.g. en)
5. Download every file the selected components and the variants they pick
   list (their `files`, the `optional_files` that appear in `files`, minus
   any `replaces`):
   - a file with a `unit`: through that unit, once for all the files it
     holds (builds/{date}/{unit}), decoded into them (Transport units,
     above) and each checked against its sha256; a selection takes every
     file of each unit it needs
   - any other: as <path>.zst, decompressed and checked against its sha256
   - builds/{date}/europe/full/…                (24 files + 3 optional:
     addr_cities.bin and the postcode centroids; the TIGER, grid and postal
     city files are only in a region holding the United States)
   - builds/{date}/europe/quality/simplified/…  (7 files)
   - builds/{date}/europe/poi/notable/…         (7 files + 1 optional, with a POI tier;
     poi/notable/exact/… in its place with exact boundaries)
   - builds/{date}/europe/full/names-en/…       (core names and their row columns)
   - builds/{date}/europe/poi/notable/names-en/… (POI names and their row column)
   - builds/{date}/europe/water/all/simplified/… (12 files, optional), into <dataset>/water/
   The JSON files (strings_layout.json, poi_meta.json, water_meta.json,
   attribution.json, poi_attribution.json) are part of the set: the server
   can't load a region without the first two, water_meta.json gives a water
   dir's kinds, and the last two are the dataset's credit (Attribution,
   above).
6. Store build_version, patch_version, and date locally
```

### Daily Update (patching)

```
1. GET builds/latest.json
2. Compare build_version and patch_version with local values
   - If either changed → go to "Version Mismatch" below
3. If local_date == latest → already up to date, done
4. If local_date < oldest_patches → patches too old, go to "Fresh Install"
5. Walk the patch chain:
   a. GET builds/{latest}/configurations.json → build.previous = date_n-1
   b. GET builds/{date_n-1}/configurations.json → build.previous = date_n-2
   c. Continue until previous == local_date
6. Apply patches in order (oldest first):
   For each date in the chain:
   - Download builds/{date}/checksums.sha256 and verify each patch before applying it.
   - Download builds/{date}/europe/full/patch.gcpatch → apply to mode files
   - Download builds/{date}/europe/quality/simplified/patch.gcpatch → apply to quality files
   - Download builds/{date}/europe/poi/notable/patch.gcpatch → apply to POI files (if using POIs; with exact boundaries, poi/notable/exact/patch.gcpatch in its place)
   - Download builds/{date}/europe/full/names-en/patch.gcpatch → apply to core name files
   - Download builds/{date}/europe/poi/notable/names-en/patch.gcpatch → apply to POI name files (if using POIs)
   - Download builds/{date}/europe/water/all/simplified/patch.gcpatch → apply to <dataset>/water/ (if using water)
   The water patch applies only to a water dir the client holds. A client
   with no water dir for its selection (it switched to water after its local
   date, or no water patch exists for that date) downloads the value's files
   fresh at the target date, as Switching Water does, and patches the other
   dirs as usual.
7. Update local date to latest
```

Apply every patch out of place (`geocoder-patch <old-dir> <patch> -o <new-dir>`;
the tool refuses `-o` equal to the current dir or a non-empty one) and keep
the build's directory layout. The new dir ends up holding exactly the
variant's files, JSON included. Each variant dir patches from its own files
alone, in any order: the tool reads nothing outside the dir it is given. The
patch records the size of every old file it reads and the hash of every
string tier it rebuilds (of its FCC4 file), and the tool fails when one differs. A size check
only catches a file from another build when its size changed; the string
tiers' hashes are the content check. The server combines a mode dir with a
quality or poi dir by global string ids, so patch every selected dir to
the same date and swap the whole set in together.

### Version Mismatch

```
1. build_version changed → file structure is different, must fresh install
2. patch_version changed → patch format is different, must fresh install
3. Follow "Fresh Install" steps above; a unit of a transport_version the
   client doesn't read takes a client that does
```

### Switching Quality

Quality changes don't require patching — just download the new quality files:

```
1. Download the files the quality.{new_quality} component lists for
   {current_date} (its `files` and the `optional_files` that appear in
   `files`), each through its unit (arcs.tt.zst, polygons.tt.zst) or
   as <path>.zst, as a fresh install does, and check it against its sha256
2. Replace the local quality dir with them: admin_polygons.bin,
   admin_ring_index.bin, admin_rings.bin, arc_index.bin and arc_vertices.bin
```

### Switching Search Names

Resolve the components again with the new `names` value. Download the newly
selected name files and install them by basename as a set. The next search
open rebuilds its index from the selected names if the file hashes changed.

### Switching Water

The water dir is a set of its own, so a switch downloads the new value's
files into `<dataset>/water/` (or removes the water layer's files, for
`none`), as a fresh install does, with no patch. On the server, a
`PUT /admin/configuration` downloads each loaded region again whose dir the
downloader filled (it holds `.file_sha256` or `.build_date`; one laid out by
hand stays as it is) unless the `.build_date` its dir held as its files loaded
names the PUT's bucket and selection, as it doesn't where `water` (or another
axis) changes: the download removes the files of `water/` the new value
doesn't take and fetches the ones it does, its ledger naming each
`water/<name>`, and the region loads again once that is in. Until then, or if
the download or load fails, the running process keeps serving the old index
and retries the switch on the next PUT, of whichever selection; if the failed
download removed `.build_date`, a restart leaves that region unloaded until a
download succeeds. A server restarted before a PUT's downloads went through
runs them as it starts, from the configuration the PUT kept. Other names in
`water/` stay, and a dir holding none of the water files has no water.

### Switching Region

Regions are independent. Download the new region's mode + quality directories,
and the selected POI, names and water directories. Its water dir goes into `<dataset>/water/`, replacing the old region's.

## Retention Policy

| Data | Retention | Notes |
|------|-----------|-------|
| Index files (`.bin.zst`, `.tt.zst`) | 3 days | Full index available for fresh downloads |
| `carried.json` | 3 days | Kept with the full index; the nightly's publish gate reads the last published build's (cleanup is skipped while the gate holds) |
| Patch files (`.gcpatch`), `configurations.json` and `checksums.sha256` | 14 days | Retain the manifest for the chain walk and the wire checksums for patch verification |
| Cached PBFs | 2 days | Build server cache only, not client-facing: today's and yesterday's, the only ones a run reads |
| Incomplete multipart uploads | 1 day | Both buckets; left by a killed upload, invisible to listings |

## Patch Application

Each `patch.gcpatch` file transforms the files in its directory from the previous day's version to the current day's version. Apply with `geocoder-patch`:

```bash
geocoder-patch <current-dir> <patch-file> -o <output-dir>
```

The patch tool:
- Reads old files front to back through `pread` (sequential readahead) and
  writes each new file in one streaming pass; only the patch and its
  decompressed copy, each old string tier while it decodes it, and the remap
  runs it spills to its scratch dir are mmapped. Long unchanged runs and
  unchanged files are copied in the kernel (`copy_file_range`), or through
  `pread` where the kernel, the filesystem or a seccomp profile refuses that
- Peak anonymous memory: about 2 MiB for every variant and whatever the
  patch; everything else is reclaimable page cache. That is the
  default build, which decompresses the patch with libzstd; one built with
  `-DGEOCODER_PATCH_LIBZSTD=OFF` also runs a `zstd` child that allocates
  about 11.3 MiB beside it.
  Its scratch dir, which holds the decompressed patch, is under `$TMPDIR`:
  keep that on disk, since a RAM-backed one counts against memory
- Runs on one core inside a 32 MiB memory limit (page cache included): one
  day of `planet/full` takes a little over 2 minutes on an SSD. On a slow
  disk it is disk-bound: it reads the old variant and writes the new one,
  two to three times the variant's size in IO
- Needs free space for the new copy of the variant (it never patches in place)
- Produces byte-identical output to a fresh build
