// Cities' landmarks (admin-minimal/poi/): the planet's major-tier landmark
// POIs with the most Wikidata sitelinks, each whole (every outer ring of a
// relation), which the planet picks once and every continent keeps the rows
// of that it holds.
#pragma once

#include <cstddef>
#include <array>
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

#include "parsed_data.h"
#include "string_subset.h"
#include "tag_bundles.h"

// The sidecar of a Cities landmarks dir: its rows' packed osm ids, which
// the next build's pick reads to keep yesterday's rows (select_cities_landmarks).
// Not poi_rows.osm_ids, a host file the nightly leaves out.
inline constexpr char kCitiesLandmarksSidecar[] = "cities_landmarks.osm_ids";

// What one pick found, for its log line and the tests: landmarks (OSM
// objects) but `records`.
struct CitiesLandmarksPick {
    size_t candidates = 0;
    size_t selected = 0;
    size_t records = 0;  // the rows of the landmarks picked, a ring of a relation each
    // The sitelink count of the candidate at rank `limit` (the last one a
    // newcomer can enter at), 0 with fewer candidates.
    uint32_t sitelinks_at_cut = 0;
    size_t yesterday = 0;  // landmarks of yesterday's sidecar
    size_t kept = 0;       // of them picked again
    size_t entered = 0;    // picked, not yesterday's
    size_t left = 0;       // yesterday's, not picked (gone from the data too)
};

// Every live, named record whose lowest tier is the major one and whose
// category names a landmark (names_a_landmark, as the major tier writes it)
// is a candidate row; the landmark it is part of, its OSM object, is a
// candidate landmark, which every outer ring of a relation, a row each,
// shares. A row ranks by its sitelinks (data.poi_sitelinks) descending, then
// yesterday's landmarks (`previous`, packed osm ids, sorted or not, a ring
// standing for its relation) first, then the major tier's importance
// descending, then packed osm id ascending, then slot ascending; a landmark
// ranks as its best row. A landmark is picked at a rank below `limit`, and
// one of yesterday's also below `stay`: the cut floats between the two, so
// that a landmark near it neither leaves nor comes back every day. A
// landmark picked brings every row it has, so that none is ever split. Sets
// data.poi_cities (1 for a picked row, parallel to the records) and frees
// data.poi_sitelinks. Without sitelinks every count is 0 and importance
// ranks. The same result at every thread count.
CitiesLandmarksPick pick_cities_landmarks(ParsedData& data, std::vector<uint64_t> previous, size_t limit,
                                          size_t stay, unsigned threads = 0);

// The planet's pick: yesterday's rows from planet_prev's admin-minimal/poi
// sidecar (none on a first build), kCitiesLandmarks and kCitiesLandmarksStay;
// logs what it found.
void select_cities_landmarks(ParsedData& data, const std::string& planet_prev, unsigned threads = 0);

// A region's Cities landmarks (the records of data.poi_cities, in slot
// order) and what admin-minimal's strings take in for them: the names of
// theirs in the POI tier (in record order, as order_poi_strings_by_record
// left the tier) and their tags, all names and English. The names of theirs
// in the shared core go into admin-minimal's own core (write_admin_minimal).
struct CitiesLandmarks {
    std::vector<uint32_t> rows;
    StringSubset poi_names;
    tag_bundles::LaidOutTier tags, en;
};
CitiesLandmarks cities_landmarks(const ParsedData& data);

// Writes the Cities landmarks dir `dir` (admin-minimal/poi/): every row as a
// point, the pole of its outline (landmark_circles) or its own point, with
// its radius byte (poi_radius.bin) and the cells its circle holds, a ring of
// a multipolygon but its largest here flagged POI_FLAG_SECONDARY_RING
// (object_parts.h secondary_poi_rings); named
// through `core_name` (a shared core id to admin-minimal's) or at
// bases[STR_TIER_POI] on in strings_poi.bin; its parent the first polygon up
// its chain admin-minimal keeps, in admin-minimal's slots (`admin_slot_of`
// a shared id's, NO_DATA for one it leaves out); its tags in names-en/ and
// names-all/; `bases` admin-minimal's layout, which it writes beside them;
// poi_meta.json, the Wikidata credit and the rows' sidecar
// (kCitiesLandmarksSidecar). Returns the summary line it logs.
std::string write_cities_landmarks_dir(const ParsedData& data, const std::string& dir, const CitiesLandmarks& landmarks,
                                       const std::vector<uint32_t>& admin_slot_of,
                                       const std::function<uint32_t(uint32_t)>& core_name,
                                       const std::array<uint32_t, STR_TIER_COUNT + 1>& bases);
