# Geocoder POI (Points of Interest) System

## Overview

The geocoder now includes a POI layer that tells you what notable places are near a given coordinate. When you reverse geocode a location, the response includes not just the street address and admin boundaries, but also nearby landmarks, parks, museums, airports, natural features, and more.

```json
{
  "licence": "Data © OpenStreetMap contributors, ODbL 1.0. http://osm.org/copyright",
  "display_name": "Avenue Anatole France 5, 75007 Paris, France",
  "address": {
    "house_number": "5",
    "road": "Avenue Anatole France",
    "city": "Paris",
    "country": "France"
  },
  "places": [
    {"name": "Champ de Mars", "category": "attraction", "distance_m": 0.0},
    {"name": "Tour Eiffel", "category": "attraction", "distance_m": 0.0},
    {"name": "Paris, rives de la Seine", "category": "protected_area", "distance_m": 0.0},
    {"name": "Pavillon Eiffel", "category": "attraction", "distance_m": 7.6},
    {"name": "Bureau de Gustave Eiffel", "category": "attraction", "distance_m": 15.8}
  ]
}
```

## Data Stats

Sizes and counts here are from the planet build of 2026-10-12.

- **24.5 million** POI records in the `all` tier, from OSM nodes, closed ways and multipolygon relations
- **205 categories** across tourism, historic, amenity, shop, leisure, natural, transport, and more

## Categories

POIs are extracted from these OSM tag families:

| Group | Categories | Examples |
|---|---|---|
| Tourism | museum, attraction, viewpoint, theme_park, zoo, gallery, artwork, aquarium, camp_site, resort | Musée du Louvre, Stonehenge, Grand Canyon viewpoint |
| Historic | castle, monument, ruins, archaeological_site, memorial, battlefield, fort, ship | Edinburgh Castle, Colosseum, Machu Picchu |
| Amenity | place_of_worship, university, hospital, theatre, cinema, library, marketplace, embassy, casino | Notre-Dame, Harvard, British Museum |
| Leisure | park, nature_reserve, stadium, garden, water_park, golf_course, marina, swimming_area | Central Park, Serengeti, Wembley |
| Natural | peak, volcano, beach, cave_entrance, waterfall, glacier, geyser, bay, cape, island, water, wetland | Mount Fuji, Niagara Falls, Iceland glaciers |
| Emergency | fire_water_pond | Löschweiher |
| Transport | aerodrome, station, ferry_terminal | Heathrow, Gare du Nord |
| Man-made | tower, lighthouse, windmill, bridge, pier, dam, observatory | Eiffel Tower, Golden Gate Bridge |
| Building | cathedral, palace | St. Peter's Basilica, Versailles |
| Boundary | national_park, protected_area | Yellowstone, Great Barrier Reef |
| Other | winery, brewery, power_plant | Napa Valley wineries |

## POIs and the address

The POI nearest the point can be the answer's primary feature, as Nominatim's
rank-30 POIs are: it then gives the address its `road` (its parent street)
and its `postcode`. Water never does, as Nominatim ranks every water kind
below 30: lakes, ponds and other `natural=water`, wetlands, bays and
glaciers, and reservoirs and basins mapped as areas. They still show in
`places`, and all but bays as the `landmark`, from an outline holding the
point or a point of the major or notable tier within 25 m. Where no boundary or street
gives the point an address, they do so where the water would have been its
primary feature: a bay or glacier, as an island, only where no other POI is
near. A water object that is also a POI of another main tag (a fountain, a
swimming area, a fire pond, a pier, a shop, ...) is classified as that POI,
as Nominatim ranks it 30 by that tag; it takes the primary slot like any
POI. It stays water where a place, an admin landuse or a highway tag ranks
it lower, as Nominatim's does, where that POI would be a generic one no tier
ships, and where it is a reservoir whose class Nominatim's POI lane takes
none of (a building or a place). A water area a highway tag ranks is a
street there, and answers its own name as the `road` inside it, as a street
does.
[NOMINATIM_REFERENCE.md](NOMINATIM_REFERENCE.md#the-primary-poi-nominatims-rank-30-lane)
traces both to Nominatim's source.

## Three Tier Levels

Users choose how much POI data they want:

| Tier | Records | Download Size | What's included |
|---|---|---|---|
| **Major** | 0.9M | 124 MiB | Airports, national parks, volcanoes, glaciers, islands, cathedrals, palaces, train stations, UNESCO sites |
| **Notable** | 3.8M | 304 MiB | + museums, castles, stadiums, beaches, waterfalls, universities, viewpoints, lighthouses |
| **All** | 24.5M | 1.04 GiB | + every named POI: places of worship, peaks, memorials, artwork, libraries, gardens, springs |

Tiers are cumulative — Notable includes all Major POIs, All includes everything.

Cities (admin minimal) takes a tier of its own, **Landmarks**, in
`admin-minimal/poi/`: the planet's 250,000 major-tier POIs of a landmark
category with the most Wikidata sitelinks (a newcomer enters within the first
250,000, yesterday's stay while within the first 275,000), each whole (a
multipolygon counts once and brings every outer ring), stored as points, one
for each outline, with a radius byte (`poi_radius.bin`), never as outlines. Its names
are in admin-minimal's own string tiers (one `strings_layout.json` for both
dirs), and Cities' place search indexes them.
A water object that is a POI of a less important category than its water
kind is that kind in the tiers between, of that kind's importance: a bay
(notable) that is also a pier (all) is the bay in Notable and the pier in
All, and a glacier (major) that is also an attraction (notable) the glacier
in Major, of a glacier's importance.

## Importance Scoring

Each POI gets an importance score (0-255) computed at build time from:

1. **Category base weight** — volcanoes (40) > airports (30) > museums (20) > parks (15) > peaks (10) > fountains (2)
2. **Wikipedia/Wikidata multiplier** — `1 + log2(1 + sitelinks) / 3` from the Wikidata item's sitelinks count; a POI without one falls back to its tags: both get 3x, Wikipedia only 2.5x, Wikidata only 1.5x
3. **Elevation scaling** (peaks/volcanoes) — Mount Everest ~130, random 200m hill ~5
4. **Polygon area scaling** — Central Park > neighborhood garden

The server scores each candidate POI as:

```
score = importance × 1 / (1 + (distance / reference_distance)²)
```

This means:
- **Close things win** — a fountain 10m away beats a national park 500m away
- **Famous things reach further** — Mount Fuji shows from 3km, a minor hillock from 300m
- **Hard max distance** — peaks can't show up in cities 10km away regardless of importance

## Download Sizes

A client picks: **region** + **mode** + **quality** + **POI tier** (all independent choices).

### By Mode (planet)

Measured on planet-261018b; sizes are zstd downloads (`compress_index.py`).

| Mode | Size | Description |
|---|---|---|
| Full | 9.2 GiB | Streets + addresses + interpolation + admin cells + place nodes + postcodes |
| No-addresses | 4.0 GiB | Streets + admin cells + place nodes + postcodes (no address points or interpolation) |
| Admin | 84 MiB | Admin boundary cell index + place nodes + postcodes |
| Admin-minimal | 133 MiB | Admin polygons down to the city, none below it, + place nodes, with its own simplified boundaries (no quality dir needed); its POIs are the landmarks tier alone (`admin-minimal/poi/`) |

Except for admin-minimal, a mode dir holds no boundary polygons: those come
from the quality dir.

### By Quality (planet, admin boundary resolution)

A quality dir holds the admin polygons (`admin_polygons.bin`, postcode areas
among them) and their rings (`admin_rings.bin`), the same in both tiers, and
the arcs the rings are made of (`arc_index.bin`, `arc_vertices.bin`): each
border once, shared by the boundaries on either side of it. The arcs are what
the tiers differ in. The admin mode dir (place_nodes, postcode_centroids,
string tiers, cell index, etc.) adds **264 MiB raw / 84 MiB zstd** whatever
the tier.

| Quality | Arcs (raw) | Quality dir (raw / zstd) | Admin mode + quality dir (zstd download) | Boundary precision |
|---|---|---|---|---|
| **Simplified** | **124 MiB** | **166 / 118 MiB** | **202 MiB** | **within 37.5 m (less for small areas), on a 1.1 m grid — default** |
| Exact | 650 MiB | 691 / 611 MiB | 695 MiB | every OSM point |

### By POI Tier (planet)

| Tier | Size | Records |
|---|---|---|
| Major | 124 MiB | 0.9M |
| Notable | 304 MiB | 3.8M |
| All | 1.04 GiB | 24.5M |
| Landmarks (Cities' own) | 9.3 MiB (5.8 MiB with English names alone) | 0.33M (0.25M landmarks) |

### Total Download Examples

The presets of `builder/configurations.template.json`:

| Configuration | Total Size | Use case |
|---|---|---|
| Admin-minimal (cities) | 133 MiB | Smallest useful configuration |
| Admin + simplified + major POIs (standard) | 326 MiB | Best balance for photo apps |
| Full + simplified + all POIs (addresses) | 10.4 GiB | House-number resolution where tagged |
| Full + exact + all POIs (max) | 10.9 GiB | Maximum quality, all data |

### Regional Extracts

Available for: planet, europe, asia, north-america, south-america, africa, oceania, central-america, antarctica.

Regional downloads are smaller: each region's dirs hold only its own data.

## Incremental Updates

The system supports daily incremental patching:

1. Each day a new build is produced from the latest OpenStreetMap data
2. Patches (`.gcpatch` files) are generated against the previous day's build
3. Clients download and apply patches instead of re-downloading the full index
4. Patches are verified byte-identical to a fresh build before upload
5. Patches are well under 0.1% of the index: one day of planet full + q2.5 + all POIs (the boundary tier before simplified) was about 4.5 MiB with the GCPATCH v7 tools (see `builder/PATCHING.md`)

POI data is patched independently — each tier directory gets its own patch file.

## Architecture

### Builder (C++)
- Parses OpenStreetMap PBF files in parallel
- Extracts POIs from nodes (points), closed ways (polygons), and relations (multipolygons)
- Keeps each outline as OSM has it for exact boundaries (`poi/<tier>/exact/`), and for simplified ones a relation's rings and the closed ways of more than 500 vertices simplified within 50 m, with no crossing or touch OSM's outline lacks and no ring turning over (`builder/src/poi_outlines.h`)
- Indexes using S2 geometry cells at level 10 (~10km resolution)
- Computes importance scores from category, Wikidata sitelinks (or wiki tags), elevation, area
- Outputs deterministic binary files for efficient diff/patch

### Server (Rust)
- Memory-maps all index files for zero-copy access
- Sub-millisecond query latency
- Loads category names and scoring parameters from `poi_meta.json`; the OSM class a landmark is reported under (tourism, historic, ...) is mapped from the category number in code
- Scoring-based POI lookup with distance decay and max distance cutoffs
- The answer's `landmark`: the smallest POI outline of a landmark class holding the point, or circle standing for one (`poi_radius.bin`), by area; without one, the nearest named POI point of a landmark class of the major or notable tier within 25 m, before the max distance cutoffs (so a stadium node names it too). A shop, cafe or small amenity of the all tier names it only by its outline ([README.md](README.md))

### Files (7 per POI tier)

Cities' landmarks dir (`admin-minimal/poi/`) holds the same files and
`poi_radius.bin`, and no `strings_layout.json` of its own in a download:
admin-minimal's places its strings.

| File | Record Size | Description |
|---|---|---|
| `poi_records.bin` | 27 bytes, then two dictionaries | Coordinates, polygon block offset, name, parent street, admin polygon (24 bits), and the indexes of the postcode and of the (category, tier, flags, importance, polygon) combo in the dictionaries after the records (R2, `builder/src/poi_files.h`) |
| `poi_vertices.bin` | variable | Polygon outlines (V2): per polygon its encoding, vertex count and bounding box against the record's coordinates, then each vertex's two offsets bit-packed at the polygon's widths, a closed ring's closing vertex left out |
| `poi_cells.bin` | variable | S2 cell spatial index: per parent cell (5 levels up) a 1,024-bit leaf of its cells and each cell's list offset, then the bitmap of the parents (`builder/src/cell_pairs.h`) |
| `poi_entries.bin` | variable | Per-cell POI ID lists, gaps in group varints; a cell listing what the cell before lists shares its list |
| `strings_poi.bin` | variable | POI names: the names of the dir's POI tiers, the head of the build's POI string tier |
| `strings_layout.json` | — | String tier layout |
| `poi_meta.json` | — | Category names, scoring parameters |
| `poi_radius.bin` | a value per record (SDB1 side column) | Optional: each record's radius byte, 0 a true point, 1 an outline no circle fits, 2 to 255 a circle of 0.5 m × 2^((byte − 2) / 12) round the point that stands for its outline. Only a dir whose POIs are all points holds it (Cities' landmarks) |

The mode dir beside a POI tier credits the data in its `attribution.json`.
A POI tier dir holding a POI whose importance took its Wikidata item's
sitelink count (in the nightly's builds, ranked by them) holds
`poi_attribution.json`, crediting Wikidata (CC0) for that importance; the rest of the POI data is OpenStreetMap's, which the mode dir's
covers.

## Test Portal

A web-based test tool is included for validating results:

- Compare up to 4 datasets side by side (a preset, or a pick of POI tier, mode and boundary precision), the fields they disagree on marked
- Click anywhere on the map to reverse geocode
- Upload photos (EXIF GPS extracted in browser)
- Paste coordinates (single or batch)
- See full JSON response with address + POI data
- Dark theme with Immich vector tile map

Run with Docker:
```bash
cd geocoder/test-portal
docker compose up --build --remove-orphans
# Open http://localhost:3002/test (with street addresses beside the smallest
# dataset; ?d=<dataset> per column picks others, e.g. ?d=addresses&d=standard)
```
