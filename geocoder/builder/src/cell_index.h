#pragma once

#include <array>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "admin_links.h"
#include "types.h"
#include "parsed_data.h"
#include "cell_index_io.h"
#include "memory_limit.h"

// `sources`: the credit owed for the files the caller writes beside the
// index (attribution.h), which its attribution.json gives with its own.
void write_index(const ParsedData& data, const std::string& output_dir, IndexMode mode,
                 const std::array<uint32_t, STR_TIER_COUNT + 1>* layout = nullptr, uint8_t sources = 0);

// Tier t's covering of its set's polygons (the stage's tier t, of `arcs` over
// the store), per arc: each arc's boundary cells once (admin_arc_cells over the
// vertices the tier stores of it), each polygon's the merge of its rings'
// arcs' (merge_cell_lists), classified over its rings as the tier stores
// them, the store's own for the exact tier (admin_polygon_cells, at
// kAdminCellLevel and ADMIN_COVER_REACH_RAD). `phase_done` is told as each
// step ends ("arcs", "polygons").
struct AdminTierCells {
    // (cell, polygon id flagged INTERIOR_FLAG where its rings hold the whole
    // cell), in no order.
    std::vector<CellItemPair> cells;
    size_t arc_cells = 0;       // over the set's arcs, each arc's once
    size_t boundary_cells = 0;  // over its polygons, each one's arcs' merged
};
AdminTierCells admin_tier_cells(const AdminArcs& arcs, const AdminExactRings& store, size_t t, unsigned threads = 0,
                                const std::function<void(const char*)>& phase_done = {});
AdminTierCells admin_tier_cells(const AdminArcs& arcs, const AdminExactRings& store, const ArcTier& tier,
                                const ArcTierState& state, unsigned threads,
                                const std::function<void(const char*)>& phase_done = {});

// Fills the admin cell indexes the reader reads (data.admin_index_cells,
// data.admin_minimal_index_cells) from the arc stage's tiers (`arcs` of
// data.admin_exact_rings, its polygons numbered as the store numbers them
// then), each tier's covering admin_tier_cells': the full set's gets each
// polygon's cells over every tier of the set, interior only where interior
// in every one; the minimal set's the cells of its tier. Each tier's interior is its exact ray cast at
// the cell centre. The admin permutes, strategy-2 and the continent split
// carry the tables on from there. data.admin_country_cells gets the country
// polygons' share of the exact tier's, which the builder's links read too.
void compute_admin_index_cells(ParsedData& data, const AdminArcs& arcs, unsigned threads = 0);
// Its two halves, as the arc stage's (build_full_admin_arcs,
// build_minimal_admin_arcs): the full set's index and the country cells,
// from the full set's tiers alone, then admin-minimal's, which the build
// computes once the polygons are sorted, linked and ranked.
void compute_full_admin_index_cells(ParsedData& data, const AdminArcs& arcs, unsigned threads = 0);
void compute_minimal_admin_index_cells(ParsedData& data, const AdminArcs& arcs, unsigned threads = 0);

// The water layer's cell index (water_layer.h) from its arc stage's tiers
// (`arcs` of `store`, kWaterArcStage): each polygon's cells over both tiers,
// interior only where interior in both, in canonical order.
std::vector<CellItemPair> compute_water_index_cells(const AdminArcs& arcs, const AdminExactRings& store,
                                                    unsigned threads = 0);

// strings_layout.json: each tier's [start, end) in the dir's string id
// space, tier t at [bases[t], bases[t + 1]), its strings wide: the build's
// (data.strings_tier_bases) in every dir that resolves the shared strings.
void write_strings_layout(const std::string& dir, const std::array<uint32_t, STR_TIER_COUNT + 1>& bases,
                          size_t count = STR_TIER_POI_EVERYTHING);

// The rings of the country polygons for country_code_at_point: those that
// border cells (cells listing two countries) test, edge-indexed.
AdminRings border_country_rings(const ParsedData& data, unsigned int threads = 0);

// Country of the point via its own cell's entries of the country polygons'
// exact rings (data.admin_country_cells); border cells (multiple candidate
// countries) resolve by the exact point-in-polygon test of `countries`
// (border_country_rings). 0 if unknown.
uint16_t country_code_at_point(const ParsedData& data, const AdminRings& countries, double lat, double lng);

// Each house's addr:postcode in data.addr_postcode_ids becomes the postcode
// the clean-postcodes sanitizer makes of it in the house's country
// (match_postcode, the sanitizer's default for a country without a pattern),
// interned, or none where the pattern rejects it: the house then takes its
// street's (placex_update). A house of no country known keeps its tag. One
// whose tag makes a centroid of another postcode, update_postcodes matching
// it by PostcodeFormatter's default, goes to data.house_centroids. Runs while
// the pool interns, before the addr points are ordered.
void normalise_addr_postcodes(ParsedData& data, unsigned threads = 0);

// Fold the OSM addr:postcode points into data.postcode_accum per
// (country, postcode), each house by the postcode update_postcodes makes of
// its tag: the one it keeps (normalise_addr_postcodes), or its
// data.house_centroids entry's, which this frees. External centroids fill
// only the pairs OSM lacks, of a postcode their country's pattern takes. Run
// once on the full data before the continent split, so every region writes
// the same centroids (Nominatim's location_postcode is one table) instead of
// recomputing them from its own subset of addr points. With
// collect_postcode_grid, the last reader of data.admin_exact_rings.
void collect_postcode_centroids(ParsedData& data);

// The postcode grid's runs (postcode_grid_build.h) of the full data's
// address points and TIGER lines, each point's country found as the
// centroids find it, and the planet's postcode_grid.bin, into
// data.postcode_grid_*; and the postal cities (postal_cities_build.h) of
// the ZIPs an answer can give, the grid's and its postal areas', from the
// votes of its addresses with a city, the planet's postal_cities.bin, into
// data.postal_city*, which frees the addresses' cities. Run once before the
// continent split, which keeps the runs a query routed to each continent
// reads (region_rows), and the rows of the postcodes its data answers with
// (postal_cities::region_rows).
void collect_postcode_grid(ParsedData& data);

// Strategy-2 persistent dense IDs. Loads the previous build's
// <prev_dir>/full/<file>.osm_ids sidecars (if present), allocates
// stable indices for each record by osm_id matching, reorders the
// in-memory record arrays, applies remap to every reference site,
// and stores the per-record sidecar slot vector on ParsedData so
// write_index can emit the new sidecar.
//
// Idempotent on the same input + same prev_dir. No-op if prev_dir is
// empty or its sidecars don't exist (first build / fresh start). The record
// kinds' passes run at once unless `order` is Serial. With a `budget`, each
// pass holds its estimated cost of it while it runs (strategy2_pass_costs),
// so a pass that doesn't fit beside the running ones waits for them.
void apply_strategy2_remaps(ParsedData& data, const std::string& prev_dir,
                            RunOrder order = RunOrder::Concurrent, MemoryBudget* budget = nullptr);

// Emit a strategy-2 *.osm_ids sidecar to disk. If `blob` is non-empty
// (apply_strategy2_remaps already ran), uses that pre-built table.
// Otherwise falls back to deriving slots from `osm_ids_fallback` so a
// first build (no prev sidecar) still emits a sidecar that subsequent
// builds can stabilize against.
void emit_strategy2_sidecar(const std::string& path,
                            const std::vector<gc::id_alloc::SidecarSlot>& blob,
                            const std::vector<uint64_t>& osm_ids_fallback);

// Where a region's admin_polygons.osm_ids sidecar, the full set's slots,
// sits under its dir: with the exact tier.
std::string admin_sidecar_path(const std::string& region_dir);

// Writes a region's boundary tiers (kArcTiers of the full set) under
// region_dir: quality/simplified/ and quality/exact/ each hold
// admin_polygons.bin and the kept parts beside it (kAdminKeptPartsFile), the
// same bytes in both (every polygon at its own slot, a tombstone at a
// strategy-2 one), and the tier's admin_rings.bin (each
// polygon's ring block in the full set, boxed by the tier's arcs),
// admin_ring_index.bin, arc_index.bin and arc_vertices.bin.
// quality/exact/ holds the full set's sidecars too: admin_polygons.osm_ids
// (admin_sidecar_path), arc_index.osm_ids (arc_sidecar_path) and
// arc_index.fallback.osm_ids (arc_fallback_sidecar_path).
void write_admin_tiers(const ParsedData& data, const std::string& region_dir);

// Writes the full set's admin geometry at the exact tier into dir: the bytes
// of quality/exact/'s admin_polygons.bin, its kept parts, admin_ring_index.bin,
// admin_rings.bin, arc_index.bin and arc_vertices.bin (write_admin_tiers), no
// sidecar. A region's dir of a
// single-output build holds them beside its mode's files, which makes it a
// whole index: the admin cell index (compute_admin_index_cells) lists every
// polygon wherever any tier of the full set has it, so it serves the exact
// tier's rings.
void write_exact_admin_geometry(const ParsedData& data, const std::string& dir);

// Writes the place files of mode's dir into dir (place_files.h): the visible
// nodes of the types it keeps (mode_keeps_place) stably sorted by their admin
// cell (at kAdminCellLevel), then every hidden one in their order. A label
// whose name is polygon_name(its parent), the name of its polygon's record in
// the dir's ids (NO_DATA for none), carries NO_DATA, which readers take from
// the record.
std::vector<uint32_t> place_file_order(const std::vector<PlaceNode>& nodes, std::vector<uint32_t>& keys,
                                       IndexMode mode = IndexMode::Full);
void write_place_files(const std::string& dir, const std::vector<PlaceNode>& nodes,
                       const std::function<uint32_t(uint32_t)>& polygon_name, IndexMode mode = IndexMode::Full);

// The name of polygon `id`'s record in the boundary tiers' and the exact
// geometry's shared slots, which the mode dirs' place parents name: its own
// where a full-set tier holds its rings, else NO_DATA (a tombstone's).
uint32_t shared_record_name(const ParsedData& data, uint32_t id);

// Writes admin-minimal, the smallest useful set, in admin-minimal/ under
// region_dir. It holds the minimal arc set (admin_minimal_keeps' polygons:
// its ring blocks, arc_index.bin and arc_vertices.bin) and drops:
//   - place_nodes of other types than admin_minimal_keeps_place's (suburbs,
//     neighbourhoods, quarters)
//   - the admin polygons admin_minimal_keeps leaves out: those of rank 0 or
//     past land::kAddressAreaRankMax, those whose field lies below a city
//     (suburb, neighbourhood, quarter, borough, city_district, city_block) at
//     any level, the boundaries of levels 9 to 12 but the settlements of rank
//     16 or coarser, the postal areas, and the place areas whose label type
//     is outside the set admin_minimal_keeps keeps.
//   - those polygons' claims on place nodes: a node one of them claims
//     answers here as a place, since nothing here stands for it (a boundary
//     of level 9 to 12 finer than rank 16 that links a town node).
// so it needs no boundary tier. Its polygons are in its own stable slots
// (region_prev's admin-minimal sidecar), the kept parts beside them in those
// slots, and its core is its own, only the
// strings its records and its landmarks name, in the shared core's order.
// No shared POI tier, whose parent_poly_ids and names point into the shared
// slots and strings, is read beside it: its own, Cities' landmarks
// (poi_cities, cities_landmarks.h), is in admin-minimal/poi/ as points with
// a radius byte, their parents in its slots and their names in its core or
// in a POI string tier of their own after it, in one layout both dirs
// write. It holds the minimal set's arc sidecars and the landmarks'
// (cities_landmarks.osm_ids). Returns the distinct landmark feature count.
size_t write_admin_minimal(const ParsedData& data, const std::string& region_dir, const std::string& region_prev);

// Count the distinct live source features represented by these POI slots.
size_t count_poi_features(const ParsedData& data, const std::vector<uint32_t>& rows);
