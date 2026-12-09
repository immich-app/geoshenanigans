# Immich geocoder fixture

The geoshenanigans geocoder maintainers own the fixture, its pins, and its
release assets. Immich's test maintainers own the release tag and SHA-256
pinned in their test setup. Update those pins together when the dataset or
search formats change.

## Consume

Verify `immich-geocoder-fixture.tar.gz` against the SHA-256 pinned in the
consumer before extracting it. The archive has two top-level directories.

- Serve `mirror/` as the HTTP root. Use region `test` with the Cities,
  Standard, Streets, and Maximum quality (`max`) presets from
  `builds/2026-12-03/configurations.json`.
  `builds/latest.json` points to December 3. Both build dates remain available
  for full installs. The December 3 build has patches from December 2.
- Copy `seed/cities/` to `/build/geocoder/cities/` for offline startup.
  It contains December 2's flat Cities selection with `names=en` and the
  `islands/` and `antarctic-land/` layers, and no place index. Its
  read-only file and directory modes are in the archive.
  `seed-manifest.json` records the selection, versions, date, source
  manifest digest, credits, and hashes for the seed files.
  The binding reads `.generation.json` to identify the seed and recover
  each file’s publisher path for patching after the first date expires.
  It never writes into the stamped seed: Immich builds the seed's format-3
  index on first start into a directory outside it, with
  `openPlaceSearch({build: 'ifStale', indexDir})`.

Use `(39, -108)` to check that an update actually swapped generations.
The December 2 answer is **Fixture Crossing, Colorado, United States**.
The December 3 answer is **Fixture Junction, Colorado, United States**.
The same point is the archived map photo's EXIF location. Use a new
writable generation for each test that changes datasets.

`reverse.tsv` holds the verified Cities answers. The Palisade photo is also
a preset-switch case. Streets gives **Fixture Lane** and Maximum quality
gives **17 Fixture Lane**. Lundy is an island landmark in all four presets.
Cities holds its landmarks tier: with no sitelinks on this extract, every
landmark of its region, Gamla stan (a point) and Alcatraz Island (a circle
of 96 m). At Gamla stan Cities answers **Gamla stan, Stockholm, Sweden**, and
the format-3 index built from the seed holds the POI sub-index, which
finds it by name.
The Serpentine is a named water case with Maximum quality and an explicit
`water=all` or `water=all-exact` selection.
The four presets use the template's `water=none`. The open-ocean point
`(0, 0)` gives an empty address with those presets.

`cities.tsv` keeps the 48 city-ranking queries on this limited extract.
The intended hit is first for 47 queries. Sydney, Australia is second
behind Sydney, Nova Scotia. `names.tsv` tests ten native spellings and three
alternate names with Standard and Streets, which use `names=all`.

Maximum quality ships its place search index, as the nightly does: the
immich-profile core under `test/search/full/exact/all/`, which the binding
resolves with the preset's files and opens as the `v3` engine without a
build. Only that engine takes Immich's language and location options.
`Tokyo` gives **東京都** with `lang: 'ja'`, **Tokio** with `lang: 'de'`,
and **Tokyo** with `lang: 'en'`.
`Rome` gives Rome, Italy first, and Rome, New York first with the bias
`lat: 43.21, lon: -75.46, zoom: 10`. A nightly whose search build failed
still advertises the pack, without its files: the binding then builds the
same core on the device and opens it as `v3` with the same answers. The
check takes that path by dropping the pack's files from the manifest.
Standard and Streets build the format 3 index (`v2`) on the device. Immich
sends it the query alone, and it finds Tokyo, Japan and Rome, Italy. The
binding refuses a `v2` search with any option, naming the first it checks:
`langs`, then `bias`, so `lang` with a bias fails on `langs`.

## Regenerate and publish

Use the geocoder revision under test. Put the nightly's release
`build-index`, `pbf-apply`, `geocoder-diff`, `geocoder-patch`,
`geocoder-transport`, `place-search`, and zstd 1.5.7 on `PATH`.
For verification also build the server's `grid_query` example and the
node binding, and put `node` on `PATH`: the check runs Immich's steps
through the binding (`GEOCODER_NODE`). `test_seed` builds the seed's
index. `test_preset_search` decodes December 3, then assembles Maximum
quality (with its pack and without it), Standard and Streets, opens their
place search and searches each. The fixture
workflow has the build commands and pins for S2, zstd, Rust and Node. The
build is offline once the tools and this directory are available.

```sh
fixture=geocoder/testdata/immich-e2e
scratch=/path/to/existing/scratch
python3 -I "$fixture/build.py" "$scratch/fixture" "$scratch"
GEOCODER_NODE=/path/to/libgeocoder_node.so python3 -I "$fixture/check.py" "$scratch/fixture" "$scratch"
```

Each run needs a new output directory. The generator checks the input pins,
applies the checked-in OSM change, and calls the nightly's patch, search
build, compression, and checksum scripts. Each patch is applied to isolated
December 2 client files and compared with December 3. The generator also
compares December 3 with a separate rebuild from its PBF without a previous
generation. The mirror carries client objects and omits the nightly's
builder-only identity sidecars.

The **Immich Geocoder Fixture** workflow checks two builds and compares their
trees and tarballs byte-for-byte. Pull requests get a downloadable workflow
artifact. A maintainer creates a new `immich-e2e-v*` tag at the reviewed
geocoder commit to publish a release containing the archive and its digest.
Use a new tag for any change so consumers can retain an earlier pin.

## Input provenance

`day-one.osm.pbf` is the pinned, reference-complete small input. It carries
the named OSM place nodes from the boxes in `bboxes.tsv`, plus selected
geometry and its references. The map capture used the regional Overpass
extracts at `ovp.dresel.systems`, whose OSM base timestamp was
`2026-12-01T20:58:13Z`. Capture the `city`, `town`, `village`, `hamlet`,
`suburb`, and `island` place nodes. Include named highways, numbered
addresses and named attractions from the box
`39.110,-108.411,39.120,-108.397` in south, west, north, east order.
Retain the Alcatraz coastline and named island, named water geometry in
the Serpentine box, and named island and coastline geometry in the Lundy
box. Keep way nodes and relation members and remove editor metadata.
OSM data is © OpenStreetMap contributors and the fixture database is
distributed under the [ODbL 1.0](ODbL-1.0.txt).

The fixture uses small rectangular admin boundaries with the country and
state labels needed for the test points. It also supplies local boundaries
for the Palisade and Ralston marker cases and the three Australian map
lookups. Tokyo map and Vancouver west are context boxes. These shapes keep
real place nodes and street data searchable without importing entire state
or country outlines. Fixture Lane, its address, Fixture Museum, and the
renamed settlement are test features.

The coordinates and asset names come from Immich main `1bcde409f614`,
particularly the map, search and asset API specs in `e2e/src/specs/server/api/`,
and the EXIF, duplicate and workflow specs in `server/test/medium/specs/`.
The GPS tags were read from test-assets `4eec414c98bb`. `empty_gps.jpg` has
no coordinate pair. The photo named `thompson-springs.jpg` is at the
Palisade marker. The search spec separately uses actual Thompson Springs
coordinates.

When refreshing the PBF, adjust the boxes with the test coordinates.
Inspect the result with `osmium check-refs -r`, keep the fixture-only
features and stable IDs, and update `inputs.sha256` together with the PBF
and the edit if its ID or date changes. A normal regeneration takes its
inputs from the committed PBF and edit.
