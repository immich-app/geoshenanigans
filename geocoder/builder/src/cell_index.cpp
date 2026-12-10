#include "cell_index.h"
#include "search_files.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstring>
#include <fstream>
#include <future>
#include <iostream>
#include <mutex>
#include <numeric>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <unordered_set>

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include "admin_cover.h"
#include "admin_rank_config.h"
#include "cities_landmarks.h"
#include "attribution.h"
#include "geometry.h"
#include "id_allocator.h"
#include "object_parts.h"
#include "parallel.h"
#include "place_claims.h"
#include "place_files.h"
#include "polygon_rings.h"
#include "postal_cities.h"
#include "postcode_files.h"
#include "postcode_grid.h"
#include "postcode_validation.h"
#include "ranked_bits.h"
#include "record_files_io.h"
#include "s2_helpers.h"
#include "strategy2_remap.h"
#include "string_files.h"
#include "string_subset.h"
#include "write_schedule.h"

#include <s2/s2latlng.h>
#include <functional>
#include <limits>
#include <memory>

// Write strings_layout.json — records each tier's [start, end) in the
// string id space (each tier its strings' count wide) so the server can
// route a string id to the right tier file. Same content in every dir of
// the shared strings, whichever of the tier files it holds.
void write_strings_layout(const std::string& dir, const std::array<uint32_t, STR_TIER_COUNT + 1>& bases, size_t count) {
    std::ofstream f(dir + "/strings_layout.json");
    f << "{\n  \"tiers\": [\n";
    for (size_t t = 0; t < count; t++) {
        f << "    {\"name\": \"" << STR_TIER_NAMES[t]
          << "\", \"file\": \"" << STR_TIER_FILENAMES[t]
          << "\", \"start\": " << bases[t]
          << ", \"end\": " << bases[t + 1] << "}";
        if (t + 1 < count) f << ",";
        f << "\n";
    }
    f << "  ]\n}\n";
    f.flush();
    if (!f) throw std::runtime_error("failed to write " + dir + "/strings_layout.json");
}

// The layout of a dir whose strings are a core of its own, of core_strings
// strings: every other tier empty at the core's end, so no id of another
// dir's strings resolves against it.
static std::array<uint32_t, STR_TIER_COUNT + 1> core_only_strings_layout(uint32_t core_strings) {
    std::array<uint32_t, STR_TIER_COUNT + 1> bases;
    bases.fill(core_strings);
    bases[0] = 0;
    return bases;
}

// "<region>/<mode>" of an output dir, to tell apart the phase lines of
// regions and modes written at once.
static std::string dir_label(const std::string& dir) {
    size_t last = dir.find_last_of('/');
    if (last == std::string::npos || last == 0) return dir;
    size_t prev = dir.find_last_of('/', last - 1);
    return prev == std::string::npos ? dir : dir.substr(prev + 1);
}

// Strategy-2 persistent dense IDs for street_ways.
//
// Loads <prev_dir>/full/street_ways.osm_ids (if it exists), allocates
// a new idx for each current way preferring the previous build's slot,
// reorders data.ways + parallel arrays, applies the resulting old→new
// remap to every reference site (sorted_way_cells,
// addr_points.parent_way_id, poi_records.parent_street_id), and stores
// the new sidecar bytes on data.way_sidecar_blob for write_index to emit.
//
// On miss (no prev sidecar / first build), each way gets a fresh
// sequential idx — equivalent to today's behavior, with a sidecar
// emitted so the NEXT build can stabilize against this one.
// Finalize an IdAllocator pass: log the slot summary and move the slot table
// into the sidecar blob. Shared by all six apply_strategy2_* passes (both the
// identity fast-path and the post-reorder finalize).
static void finalize_strategy2(gc::id_alloc::IdAllocator& alloc, uint32_t n_new, size_t n_old,
                               std::vector<gc::id_alloc::SidecarSlot>& sidecar_blob, const char* label,
                               bool no_shifts) {
    (void)n_old;
    alloc.finalize();
    std::cerr << "  strategy2 " << label << ": " << alloc.live_count() << " live, "
              << alloc.tombstone_count() << " tombstones, "
              << n_new << " total slots ("
              << (no_shifts ? "no shifts" : "remap applied")
              << ")" << std::endl;
    sidecar_blob = alloc.take_slots();
}

// A record identity packed as (ObjectType << 56 | 56-bit id).
static gc::id_alloc::SlotIdentity unpack_identity(uint64_t packed, uint8_t tier = 0) {
    return {static_cast<gc::id_alloc::ObjectType>(packed >> 56), packed & 0x00FFFFFFFFFFFFFFull, tier};
}

// admin_osm_ids are packed like the others: OSM_RELATION for relation
// rings, OSM_WAY for closed-way polygons (stable id = way id). A bare 0 is
// the legacy "no stable id" sentinel — SYNTHETIC, so it never reuses a slot.
static gc::id_alloc::SlotIdentity admin_identity(uint64_t packed) {
    if (packed == 0) return {gc::id_alloc::ObjectType::SYNTHETIC, 0};

    return unpack_identity(packed);
}

// Whether every record keeps its index.
static bool is_identity(const std::vector<uint32_t>& remap) {
    for (size_t i = 0; i < remap.size(); i++)
        if (remap[i] != static_cast<uint32_t>(i)) return false;
    return true;
}

// Returns the old -> new way id remap when the ways moved (empty when not):
// the addr points' parent ways still need it.
static std::vector<uint32_t> apply_strategy2_streets(ParsedData& data, const std::string& prev_dir) {
    using namespace gc::id_alloc;
    if (data.ways.empty()) return {};
    // Belt-and-braces: continent_filter.cpp does preserve way_osm_ids
    // for subsets these days, but if any path ever produces a desynced
    // sidecar, skip strategy-2 cleanly rather than mis-keying slots.
    if (data.way_osm_ids.size() != data.ways.size()) return {};

    IdAllocator alloc;
    if (!prev_dir.empty()) {
        // Streets live in /full/ for non-admin-only builds. Try the
        // canonical path; missing-file is fine (first build).
        alloc.load_previous(prev_dir + "/full/street_ways.osm_ids");
    }

    const size_t n_old = data.ways.size();
    std::vector<uint32_t> remap = alloc.allocate_all(n_old, [&](size_t i) {
        return SlotIdentity{ObjectType::OSM_WAY, static_cast<uint64_t>(data.way_osm_ids[i])};
    });
    const bool identity = is_identity(remap);

    const uint32_t n_new = alloc.total_slots();

    // Fast path: no actual reorder needed (first build / fresh allocation
    // / coincidentally-stable). Skip allocating shadow vectors entirely —
    // saves ~3 GiB peak RSS on planet for the way arrays alone, which
    // was running the self-hosted runner OOM during step 9.
    if (identity && n_new == n_old) {
        finalize_strategy2(alloc, n_new, n_old, data.way_sidecar_blob, "streets", /*no_shifts=*/true);
        return {};
    }

    // Reorder data.ways into a tombstoned dense layout indexed by remap[i].
    reorder_by_remap(data.ways, remap, n_new, street_way_tombstone());
    reorder_by_remap(data.way_osm_ids, remap, n_new, int64_t(0));
    // Build-time only, and already dropped by the string-tier pass.
    if (!data.way_orig_name_ids.empty()) reorder_by_remap(data.way_orig_name_ids, remap, n_new, NO_DATA);
    if (!data.way_parent_ids.empty())    reorder_by_remap(data.way_parent_ids, remap, n_new, NO_DATA);
    if (!data.way_postcode_ids.empty())  reorder_by_remap(data.way_postcode_ids, remap, n_new, NO_DATA);

    // Rebuild street_nodes in way order with sequential offsets. Before
    // this pass, each new_ways[k].node_offset still points at the OLD
    // parse-order position in data.street_nodes (we only reshuffled
    // the WayHeader array, not the node array). The patch tool replays
    // node merge ops sequentially — it cannot follow out-of-order
    // node_offsets — so without this rebuild verify reads from the
    // wrong byte positions and the patched street_nodes.bin diverges
    // from the build's at byte 0 (cf. africa/full first_diff=1).
    repack_nodes(data.ways, data.street_nodes);

    // Apply remap to every reference site that points into ways[].
    remap_cell_pairs(data.sorted_way_cells, [&](uint32_t& v) { remap_index(v, remap); });
    // NOTE: PoiRecord::parent_street_id is NOT a way index — it holds the
    // string id of the nearest street's name (w.name_id, set at
    // build_index.cpp's POI parent-street linking). String ids are
    // assigned by the deterministic-ordering/string-partition pass that
    // runs BEFORE strategy-2, and are not perturbed by the way reorder
    // here. Remapping it through the way-index `remap[]` (as this code
    // previously did) corrupted it whenever name_id happened to be < n_ways.
    // The day-over-day string-offset shift is handled by str_remap in the
    // diff/patch tools, exactly like PoiRecord::name_id.

    finalize_strategy2(alloc, n_new, n_old, data.way_sidecar_blob, "streets", /*no_shifts=*/false);
    return remap;
}

// Strategy-2 stable IDs for admin_polygons.
// Stable identity: (relation_id<<16 | ring_index) packed into uint64_t, or
// OSM_WAY + way id for a closed-way polygon.
//
// Reference sites updated:
//   - data.admin_index_cells, data.admin_minimal_index_cells (item ids)
//   - data.admin_parent_ids (parallel array — both reorder AND value remap)
//   - data.way_parent_ids (values point to admin polys — value remap)
//   - data.poi_records[*].parent_poly_id
//   - data.place_nodes[*].parent_poly_id
//
// The previous slots are the previous build's admin_polygons.osm_ids beside
// its exact tier (admin_sidecar_path): without it every slot is allocated
// cold, which a log line and an o11y count (ARC_CHECK
// previous_sidecar_missing) show.
static void apply_strategy2_admins(ParsedData& data, const std::string& prev_dir) {
    using namespace gc::id_alloc;
    if (data.admin_polygons.empty()) return;
    if (data.admin_osm_ids.size() != data.admin_polygons.size()) return;

    IdAllocator alloc;
    if (!prev_dir.empty()) {
        const std::string sidecar = admin_sidecar_path(prev_dir);
        const bool loaded = alloc.load_previous(sidecar);
        if (!loaded) std::cerr << "  strategy2 : admins: no previous slots at " << sidecar << ", every slot cold" << std::endl;
        std::cerr << "ARC_CHECK slots=admin_polygons region=" << prev_dir.substr(prev_dir.find_last_of('/') + 1)
                  << " previous_sidecar_missing=" << (loaded ? 0 : 1) << "\n";
    }

    const size_t n_old = data.admin_polygons.size();
    const std::vector<uint32_t> remap = alloc.allocate_all(n_old, [&](size_t i) {
        return admin_identity(data.admin_osm_ids[i]);
    });
    const bool identity = is_identity(remap);

    const uint32_t n_new = alloc.total_slots();

    if (identity && n_new == n_old) {
        finalize_strategy2(alloc, n_new, n_old, data.admin_sidecar_blob, "admins", /*no_shifts=*/true);
        return;
    }

    auto& arc_polygons = data.admin_arcs.polygons;
    if (!arc_polygons.empty() && arc_polygons.size() != n_old)
        throw std::logic_error("admin arc polygons out of step with the polygons");
    reorder_by_remap(data.admin_polygons, remap, n_new, admin_polygon_tombstone());
    reorder_by_remap(data.admin_osm_ids, remap, n_new, uint64_t(0));
    if (!data.admin_planet_ids.empty()) reorder_by_remap(data.admin_planet_ids, remap, n_new, NO_DATA);
    // A tombstone has no rings.
    if (!arc_polygons.empty()) reorder_by_remap(arc_polygons, remap, n_new, AdminArcPolygon{});
    if (!data.admin_parent_ids.empty()) reorder_by_remap(data.admin_parent_ids, remap, n_new, NO_DATA);

    // Apply remap to every reference site that points into admin_polygons[].
    // Admin cell entries carry the high-bit INTERIOR_FLAG (set for cells
    // fully inside a polygon). A flagged value is ≥ 2^31, so the plain
    // remap_index's `v < remap.size()` guard would skip it and leave a stale
    // polygon index after reorder, so use remap_index_flagged which masks the
    // flag, remaps, then re-ORs.
    remap_cell_pairs(data.admin_index_cells, [&](uint32_t& v) { remap_index_flagged(v, remap); });
    remap_cell_pairs(data.admin_minimal_index_cells, [&](uint32_t& v) { remap_index_flagged(v, remap); });
    // admin_parent_ids and way_parent_ids hold admin polygon IDs (parent chain).
    // admin_parent_ids was reordered above; now value-remap each entry.
    // These are plain indices (no INTERIOR_FLAG), so plain remap_index is correct.
    parallel_each(data.admin_parent_ids, [&](uint32_t& v) { remap_index(v, remap); });
    parallel_each(data.way_parent_ids, [&](uint32_t& v) { remap_index(v, remap); });
    parallel_each(data.poi_records, [&](PoiRecord& pr) { remap_index(pr.parent_poly_id, remap); });
    parallel_each(data.place_nodes, [&](PlaceNode& pn) { remap_index(pn.parent_poly_id, remap); });

    finalize_strategy2(alloc, n_new, n_old, data.admin_sidecar_blob, "admins", /*no_shifts=*/false);
}

// Strategy-2 stable IDs for addr_points.
// Stable identity comes pre-packed in data.addr_osm_ids: top 8 bits
// = ObjectType (NODE / WAY / SYNTHETIC), bottom 56 bits = the id.
// Reference sites updated:
//   - data.sorted_addr_cells (item_id)
//   - data.addr_postcode_ids, data.addr_city_ids (parallel arrays — reorder)
// addr_vertices.bin is keyed by byte offset, not idx, so no remap.
static void apply_strategy2_addrs(ParsedData& data, const std::string& prev_dir) {
    using namespace gc::id_alloc;
    if (data.addr_points.empty()) return;
    if (data.addr_osm_ids.size() != data.addr_points.size()) return;

    IdAllocator alloc;
    if (!prev_dir.empty()) {
        alloc.load_previous(prev_dir + "/full/addr_points.osm_ids");
    }

    const size_t n_old = data.addr_points.size();
    const std::vector<uint32_t> remap = alloc.allocate_all(n_old, [&](size_t i) {
        return unpack_identity(data.addr_osm_ids[i]);
    });
    const bool identity = is_identity(remap);
    const uint32_t n_new = alloc.total_slots();

    if (identity && n_new == n_old) {
        finalize_strategy2(alloc, n_new, n_old, data.addr_sidecar_blob, "addrs", /*no_shifts=*/true);
        return;
    }

    reorder_by_remap(data.addr_points, remap, n_new, addr_point_tombstone());
    reorder_by_remap(data.addr_osm_ids, remap, n_new, uint64_t(0));
    if (!data.addr_postcode_ids.empty()) reorder_by_remap(data.addr_postcode_ids, remap, n_new, NO_DATA);
    if (!data.addr_city_ids.empty()) reorder_by_remap(data.addr_city_ids, remap, n_new, NO_DATA);

    remap_cell_pairs(data.sorted_addr_cells, [&](uint32_t& v) { remap_index(v, remap); });

    finalize_strategy2(alloc, n_new, n_old, data.addr_sidecar_blob, "addrs", /*no_shifts=*/false);
}

// Strategy-2 stable IDs for poi_records.
// Reference sites updated:
//   - data.sorted_poi_cells, data.sorted_poi_simplified_cells (item_id)
// poi_vertices.bin is byte-offset keyed (no remap needed); the simplified
// outlines' counts, sitelink counts and Cities flags move with their records
// (a tombstone gets none).
static void apply_strategy2_pois(ParsedData& data, const std::string& prev_dir) {
    using namespace gc::id_alloc;
    if (data.poi_records.empty()) return;
    if (data.poi_osm_ids.size() != data.poi_records.size()) return;

    IdAllocator alloc;
    if (!prev_dir.empty()) {
        // POIs are in /poi/all/ canonically (always has the full set).
        alloc.load_previous(prev_dir + "/poi/all/poi_records.osm_ids");
    }

    // A slot remembers the lowest tier that ships its record, which a
    // tombstone of it then reaches (select_poi_tier).
    const size_t n_old = data.poi_records.size();
    const std::vector<uint32_t> remap = alloc.allocate_all(n_old, [&](size_t i) {
        return unpack_identity(data.poi_osm_ids[i], poi_lowest_tier(data.poi_records[i]));
    });
    const bool identity = is_identity(remap);
    const uint32_t n_new = alloc.total_slots();

    if (identity && n_new == n_old) {
        finalize_strategy2(alloc, n_new, n_old, data.poi_sidecar_blob, "pois", /*no_shifts=*/true);
        return;
    }

    PoiRecord tomb_pr{};
    std::memset(&tomb_pr, 0, sizeof(tomb_pr));
    tomb_pr.name_id = NO_DATA;
    tomb_pr.vertex_offset = NO_DATA;
    tomb_pr.parent_street_id = NO_DATA;
    tomb_pr.parent_postcode_id = NO_DATA;
    tomb_pr.parent_poly_id = NO_DATA;
    reorder_by_remap(data.poi_records, remap, n_new, tomb_pr);
    reorder_by_remap(data.poi_osm_ids, remap, n_new, uint64_t(0));
    if (!data.poi_water_importance.empty()) reorder_by_remap(data.poi_water_importance, remap, n_new, uint8_t(0));
    if (!data.poi_sitelinks.empty()) reorder_by_remap(data.poi_sitelinks, remap, n_new, uint16_t(0));
    if (!data.poi_cities.empty()) reorder_by_remap(data.poi_cities, remap, n_new, uint8_t(0));
    if (!data.poi_simplified_counts.empty()) reorder_by_remap(data.poi_simplified_counts, remap, n_new, uint32_t(0));

    // sorted_poi_cells item_ids carry the high-bit
    // INTERIOR_FLAG (set during POI cell covering at build_index.cpp). A
    // flagged value is ≥ 2^31, so a plain `v < remap.size()` guard would
    // skip it and leave a stale POI index after reorder. remap_index_flagged
    // masks, remaps, re-ORs — mirroring the deterministic-sort pass.
    remap_cell_pairs(data.sorted_poi_cells, [&](uint32_t& v) { remap_index_flagged(v, remap); });
    remap_cell_pairs(data.sorted_poi_simplified_cells, [&](uint32_t& v) { remap_index_flagged(v, remap); });

    finalize_strategy2(alloc, n_new, n_old, data.poi_sidecar_blob, "pois", /*no_shifts=*/false);
}

// Strategy-2 stable IDs for interp_ways.
// References: data.sorted_interp_cells.
static void apply_strategy2_interps(ParsedData& data, const std::string& prev_dir) {
    using namespace gc::id_alloc;
    if (data.interp_ways.empty()) return;
    if (data.interp_osm_ids.size() != data.interp_ways.size()) return;

    IdAllocator alloc;
    if (!prev_dir.empty()) {
        alloc.load_previous(prev_dir + "/full/interp_ways.osm_ids");
    }

    const size_t n_old = data.interp_ways.size();
    const std::vector<uint32_t> remap = alloc.allocate_all(n_old, [&](size_t i) {
        return unpack_identity(data.interp_osm_ids[i]);
    });
    const bool identity = is_identity(remap);
    const uint32_t n_new = alloc.total_slots();

    if (identity && n_new == n_old) {
        finalize_strategy2(alloc, n_new, n_old, data.interp_sidecar_blob, "interps", /*no_shifts=*/true);
        return;
    }

    // Strict parallel-array gate, matching reorder_deterministically: a
    // desynced sidecar is skipped whole rather than partially copied.
    const bool have_pc = (data.interp_postcode_ids.size() == n_old);
    reorder_by_remap(data.interp_ways, remap, n_new, interp_way_tombstone());
    reorder_by_remap(data.interp_osm_ids, remap, n_new, uint64_t(0));
    if (have_pc) reorder_by_remap(data.interp_postcode_ids, remap, n_new, NO_DATA);

    // Rebuild interp_nodes in interp_way order with sequential offsets —
    // same reason as the street_nodes rebuild above. The patch tool
    // replays child node merges sequentially; if node_offsets are
    // shuffled (which is what we get after reordering interp_ways
    // without touching interp_nodes), the patch reads from the wrong
    // bytes and verify diverges from the build's interp_nodes.bin at
    // byte 0.
    repack_nodes(data.interp_ways, data.interp_nodes);

    remap_cell_pairs(data.sorted_interp_cells, [&](uint32_t& v) { remap_index(v, remap); });

    finalize_strategy2(alloc, n_new, n_old, data.interp_sidecar_blob, "interps", /*no_shifts=*/false);
}

// Helper: emit a strategy-2 sidecar from a sidecar_blob (post-remap)
// or from a parallel osm_ids vector (fallback when strategy-2 wasn't
// applied). Wraps the count + magic header. No-op if both are empty.
void emit_strategy2_sidecar(const std::string& path,
                            const std::vector<gc::id_alloc::SidecarSlot>& blob,
                            const std::vector<uint64_t>& osm_ids_fallback) {
    using namespace gc::id_alloc;
    if (!blob.empty()) {
        IdAllocator::write_sidecar(path, blob);
        return;
    }
    if (osm_ids_fallback.empty()) return;
    std::vector<SidecarSlot> slots(osm_ids_fallback.size());
    for (size_t i = 0; i < osm_ids_fallback.size(); i++) {
        uint64_t packed = osm_ids_fallback[i];
        slots[i].object_type = static_cast<uint8_t>(packed >> 56);
        slots[i].flags = 0;
        slots[i].reserved = 0;
        slots[i].stable_id = packed & 0x00FFFFFFFFFFFFFFull;
    }
    IdAllocator::write_sidecar(path, slots);
}

void apply_strategy2_remaps(ParsedData& data, const std::string& prev_dir, RunOrder order, MemoryBudget* budget) {
    const std::string label = "      strategy2 " + prev_dir.substr(prev_dir.find_last_of('/') + 1) + ": ";
    // Admins first: their remap reaches into the way, POI and place arrays
    // the other passes reorder. The other passes touch
    // disjoint arrays and run at once; the addr points' parent ways follow
    // the streets afterwards, which commutes with the addrs' reorder (an
    // addr tombstone's parent way is NO_DATA).
    timed_phase(label + "admins", [&] { apply_strategy2_admins(data, prev_dir); });
    const KindValues costs = strategy2_pass_costs(data);
    std::vector<uint32_t> way_remap;
    std::vector<std::future<void>> passes;
    auto start = [&](RecordKind kind, const char* name, std::function<void()> pass) {
        auto run = [&, kind, name, pass] {
            std::optional<BudgetLease> lease;
            if (budget) lease.emplace(*budget, at(costs, kind));
            timed_phase(label + name, pass);
        };
        if (order == RunOrder::Serial) return run();
        passes.push_back(std::async(std::launch::async, run));
    };
    start(RecordKind::Ways, "streets", [&] { way_remap = apply_strategy2_streets(data, prev_dir); });
    start(RecordKind::Addrs, "addrs", [&] { apply_strategy2_addrs(data, prev_dir); });
    start(RecordKind::Pois, "pois", [&] { apply_strategy2_pois(data, prev_dir); });
    start(RecordKind::Interps, "interps", [&] { apply_strategy2_interps(data, prev_dir); });
    for (auto& f : passes) f.get();
    if (!way_remap.empty())
        parallel_each(data.addr_points, [&](AddrPoint& ap) { remap_index(ap.parent_way_id, way_remap); });
}

// Find the level-2 (country) admin polygon covering (lat, lng) and return
// its country_code, or 0 if none is found. Rounds the point to e7 and walks
// its own cell's admin entries. Single-country cells return immediately;
// border cells (multiple countries in the entry list) resolve by the exact
// point-in-polygon test of `countries`.
static uint16_t country_at(const ParsedData& data, const AdminRings& countries, double lat, double lng) {
    const PackedLocation p = point_e7(lat, lng);
    const auto [first, last] = admin_cell_entries(data.admin_country_cells, admin_link_cell(p).id());
    if (first == last) return 0;

    // Selection must be independent of the entries' order, which follows
    // the polygons' slots: "first candidate wins" here made a few hundred
    // borderline/offshore postcode centroids flip country between
    // otherwise-identical builds (same-PBF chain patch blew up from 251 B
    // to 6 MB via strategy-2 identity churn).
    //
    // Rules, all order-independent:
    //  - exactly one distinct candidate country: return it (fast path)
    //  - several: point-in-polygon; among CONTAINING candidates pick the
    //    smallest area (most specific claim), ties by lowest country code
    //  - none containing (offshore aggregates): lowest country code among
    //    the candidates — arbitrary but deterministic; these are garbage
    //    multi-country string aggregates that pattern validation mostly
    //    rejects downstream anyway.
    uint16_t single_cc = 0;
    bool multiple = false;
    for (const CellItemPair* e = first; e != last; ++e) {
        uint32_t pid = e->item_id & ID_MASK;
        if (pid >= data.admin_polygons.size()) continue;
        const auto& poly = data.admin_polygons[pid];
        if (poly.admin_level != 2 || poly.country_code == 0) continue;
        if (single_cc == 0) {
            single_cc = poly.country_code;
        } else if (poly.country_code != single_cc) {
            multiple = true;
            break;
        }
    }
    if (single_cc == 0) return 0;
    if (!multiple) return single_cc;

    float best_area = std::numeric_limits<float>::max();
    uint16_t best_cc = 0;        // smallest containing polygon's country
    uint16_t fallback_cc = 0;    // lowest cc among all candidates
    for (const CellItemPair* e = first; e != last; ++e) {
        uint32_t pid = e->item_id & ID_MASK;
        if (pid >= data.admin_polygons.size()) continue;
        const auto& poly = data.admin_polygons[pid];
        if (poly.admin_level != 2 || poly.country_code == 0) continue;
        if (fallback_cc == 0 || poly.country_code < fallback_cc)
            fallback_cc = poly.country_code;
        if ((e->item_id & INTERIOR_FLAG) || countries.contains(pid, p)) {
            if (poly.area < best_area ||
                (poly.area == best_area && poly.country_code < best_cc)) {
                best_area = poly.area;
                best_cc = poly.country_code;
            }
        }
    }
    return best_cc != 0 ? best_cc : fallback_cc;
}

uint16_t country_code_at_point(const ParsedData& data, const AdminRings& countries, double lat, double lng) {
    return country_at(data, countries, lat, lng);
}

AdminRings border_country_rings(const ParsedData& data, unsigned int threads) {
    auto country_ring = [&](uint32_t raw_id) {
        uint32_t pid = raw_id & ID_MASK;
        return pid < data.admin_polygons.size() && data.admin_polygons[pid].admin_level == 2
            && data.admin_polygons[pid].country_code != 0;
    };
    const size_t polygons = data.admin_polygons.size();
    std::vector<std::atomic<uint64_t>> tested(polygons / 64 + 1);
    const auto& cells = data.admin_country_cells;
    parallel_for_runs(cells.size(), same_cell(cells), [&](size_t begin, size_t end, unsigned) {
        for (size_t run = begin; run < end;) {
            size_t run_end = run + 1;
            while (run_end < end && cells[run_end].cell_id == cells[run].cell_id) run_end++;
            uint16_t first_cc = 0;
            bool border = false;
            for (size_t i = run; i < run_end; i++) {
                if (!country_ring(cells[i].item_id)) continue;
                uint16_t cc = data.admin_polygons[cells[i].item_id & ID_MASK].country_code;
                if (first_cc == 0) first_cc = cc;
                else if (cc != first_cc) border = true;
            }
            if (border)
                for (size_t i = run; i < run_end; i++)
                    if (country_ring(cells[i].item_id)) mark_bit(tested, cells[i].item_id & ID_MASK);
            run = run_end;
        }
    }, threads);
    const RankedBits marked(polygons, tested);
    return AdminRings(data.admin_exact_rings, threads,
                      [&](uint32_t pid) { return marked.index(pid) != RankedBits::npos; });
}

void normalise_addr_postcodes(ParsedData& data, unsigned threads) {
    if (threads == 0) threads = parallel_threads();
    const size_t n = std::min(data.addr_points.size(), data.addr_postcode_ids.size());
    if (n == 0 && data.postcode_nodes.empty()) return;
    const AdminRings countries = border_country_rings(data, threads);
    auto& nodes = data.postcode_nodes;
    auto key = [](const auto& n) { return std::tie(n.code, n.point); };
    parallel_sort(nodes.begin(), nodes.end(), [&](const auto& a, const auto& b) { return key(a) < key(b); }, threads);
    nodes.erase(std::unique(nodes.begin(), nodes.end(), [&](const auto& a, const auto& b) { return key(a) == key(b); }),
                nodes.end());
    std::unordered_map<uint64_t, uint32_t> formatted;
    for (const auto& node : nodes) {
        const auto cc = country_at(data, countries, node.point.lat(), node.point.lon());
        if (!cc) continue;
        auto [it, added] = formatted.try_emplace(postcode_key(cc, node.code), NO_DATA);
        if (added) {
            const auto pc = match_postcode(cc, data.string_pool.data().data() + node.code, PostcodeDefault::Any);
            if (pc) it->second = data.string_pool.intern(*pc);
        }
        if (it->second != NO_DATA) {
            auto& acc = data.postcode_accum[postcode_key(cc, it->second)];
            if (acc.source != ATTRIBUTION_OSM) acc = {};
            acc.add(node.point.lat(), node.point.lon());
        }
    }
    std::vector<ParsedData::PostcodeNode>().swap(nodes);
    if (n == 0) return;
    // A house's country, as collect_postcode_centroids takes it.
    auto country = [&](size_t i) {
        const AddrPoint& ap = data.addr_points[i];
        return country_at(data, countries, ap.lat, ap.lng);
    };
    // The (country, tag) pairs of the houses of a country known, each once,
    // ascending: the workers hand theirs to sets of a share of the pairs
    // each, a batch at a time, so a pair is held once whichever worker
    // meets it.
    constexpr size_t kShards = 64, kBatch = 1024;
    struct Shard {
        std::mutex lock;
        std::unordered_set<uint64_t> keys;
    };
    std::vector<Shard> shards(kShards);
    parallel_for_dynamic(n, 1 << 14, [&](size_t begin, size_t end, unsigned) {
        std::vector<std::vector<uint64_t>> batches(kShards);
        auto hand_over = [&](size_t s) {
            std::lock_guard<std::mutex> held(shards[s].lock);
            shards[s].keys.insert(batches[s].begin(), batches[s].end());
            batches[s].clear();
        };
        uint64_t last = 0;
        for (size_t i = begin; i < end; i++) {
            const uint32_t pc_id = data.addr_postcode_ids[i];
            if (pc_id == NO_DATA) continue;
            const uint16_t cc = country(i);
            const uint64_t key = postcode_key(cc, pc_id);
            if (cc == 0 || key == last) continue;
            last = key;
            const size_t s = key % kShards;
            batches[s].push_back(key);
            if (batches[s].size() == kBatch) hand_over(s);
        }
        for (size_t s = 0; s < kShards; s++)
            if (!batches[s].empty()) hand_over(s);
    }, threads);
    std::vector<uint64_t> keys;
    for (Shard& shard : shards) {
        keys.insert(keys.end(), shard.keys.begin(), shard.keys.end());
        std::unordered_set<uint64_t>().swap(shard.keys);
    }
    parallel_sort(keys.begin(), keys.end(), std::less<uint64_t>(), threads);
    // Each pair's postcode, matched on every core and interned in pair order,
    // and the one update_postcodes sums the house's centroid by where that is
    // another: in a country of no pattern of its own, where each has its
    // default.
    std::vector<std::optional<std::string>> norms(keys.size()), centroids(keys.size());
    std::vector<uint8_t> apart(keys.size());
    {
        const char* pool = data.string_pool.data().data();
        parallel_for_dynamic(keys.size(), 1 << 8, [&](size_t begin, size_t end, unsigned) {
            for (size_t k = begin; k < end; k++) {
                const uint16_t cc = postcode_key_cc(keys[k]);
                const char* tag = pool + postcode_key_pc(keys[k]);
                norms[k] = match_postcode(cc, tag, PostcodeDefault::Sanitizer);
                if (postcode_pattern_of_its_own(cc)) continue;
                centroids[k] = match_postcode(cc, tag, PostcodeDefault::Any);
                apart[k] = centroids[k] != norms[k];
            }
        }, threads);
    }
    std::vector<std::string_view> matched;
    std::vector<std::pair<size_t, bool>> matched_key;  // (pair, of its centroid)
    for (size_t k = 0; k < keys.size(); k++) {
        if (norms[k]) {
            matched.push_back(*norms[k]);
            matched_key.push_back({k, false});
        }
        if (apart[k] && centroids[k]) {
            matched.push_back(*centroids[k]);
            matched_key.push_back({k, true});
        }
    }
    const std::vector<uint32_t> ids = data.string_pool.intern_all(matched, threads);
    std::vector<uint32_t> postcode_of(keys.size(), NO_DATA), centroid_of(keys.size(), NO_DATA);
    for (size_t m = 0; m < matched.size(); m++)
        (matched_key[m].second ? centroid_of : postcode_of)[matched_key[m].first] = ids[m];
    for (size_t k = 0; k < keys.size(); k++)
        if (!apart[k]) centroid_of[k] = postcode_of[k];
    // A house whose centroid's postcode is another than its own goes to
    // data.house_centroids by its osm id, which rides the ordering with it.
    const bool by_id = data.addr_osm_ids.size() >= n;
    std::vector<uint64_t> renamed(threads), rejected(threads);
    std::vector<std::vector<ParsedData::HouseCentroid>> apart_houses(threads);
    parallel_for_dynamic(n, 1 << 14, [&](size_t begin, size_t end, unsigned w) {
        for (size_t i = begin; i < end; i++) {
            uint32_t& pc_id = data.addr_postcode_ids[i];
            if (pc_id == NO_DATA) continue;
            const uint16_t cc = country(i);
            if (cc == 0) continue;
            const size_t k = std::lower_bound(keys.begin(), keys.end(), postcode_key(cc, pc_id)) - keys.begin();
            const uint32_t postcode = postcode_of[k];
            if (centroid_of[k] != postcode && by_id)
                apart_houses[w].push_back({data.addr_osm_ids[i], postcode,
                                           centroid_of[k] == NO_DATA ? ParsedData::kNoCentroid
                                                                     : postcode_key(cc, centroid_of[k])});
            rejected[w] += postcode == NO_DATA;
            renamed[w] += postcode != NO_DATA && postcode != pc_id;
            pc_id = postcode;
        }
    }, threads);
    std::vector<ParsedData::HouseCentroid>& houses = data.house_centroids;
    houses.clear();
    for (auto& part : apart_houses) houses.insert(houses.end(), part.begin(), part.end());
    std::sort(houses.begin(), houses.end());
    houses.erase(std::unique(houses.begin(), houses.end()), houses.end());
    std::cerr << "House postcodes: " << keys.size() << " (country, tag) pairs; "
              << std::accumulate(renamed.begin(), renamed.end(), uint64_t(0)) << " tags renamed to their postcode, "
              << std::accumulate(rejected.begin(), rejected.end(), uint64_t(0))
              << " rejected by their country's pattern; " << houses.size()
              << " houses of another centroid's postcode" << std::endl;
}

void collect_postcode_centroids(ParsedData& data) {
    using Accums = std::unordered_map<uint64_t, ParsedData::PostcodeAccum>;
    size_t n = std::min(data.addr_points.size(), data.addr_postcode_ids.size());
    const AdminRings countries = border_country_rings(data);
    // A house of data.house_centroids sums by its tag's centroid postcode
    // (normalise_addr_postcodes), found by its osm id, the postcode it keeps
    // and its country.
    const auto& apart = data.house_centroids;
    const bool by_id = !apart.empty() && data.addr_osm_ids.size() >= n;
    // Border cells cost a point-in-polygon each, so workers take small
    // ranges as they free up. The sums are integers: merging the workers'
    // maps in any order gives the same totals.
    std::vector<Accums> parts(parallel_threads());
    parallel_for_dynamic(n, 1 << 14, [&](size_t begin, size_t end, unsigned w) {
        for (size_t i = begin; i < end; i++) {
            const uint32_t pc_id = data.addr_postcode_ids[i];
            auto first = apart.end(), last = apart.end();
            if (by_id) {
                const uint64_t id = data.addr_osm_ids[i];
                first = std::lower_bound(apart.begin(), apart.end(), id,
                                         [](const ParsedData::HouseCentroid& h, uint64_t v) { return h.osm_id < v; });
                last = first;
                while (last != apart.end() && last->osm_id == id) ++last;
            }
            if (pc_id == NO_DATA && first == last) continue;
            const auto& ap = data.addr_points[i];
            uint16_t cc = country_at(data, countries, ap.lat, ap.lng);
            if (cc == 0) continue;
            uint64_t key = pc_id == NO_DATA ? ParsedData::kNoCentroid : postcode_key(cc, pc_id);
            for (auto h = first; h != last; ++h)
                if (h->house == pc_id && (h->key == ParsedData::kNoCentroid || postcode_key_cc(h->key) == cc)) {
                    key = h->key;
                    break;
                }
            if (key != ParsedData::kNoCentroid) parts[w][key].add(ap.lat, ap.lng);
        }
    });
    std::vector<ParsedData::HouseCentroid>().swap(data.house_centroids);
    // The workers' maps summed a shard of the keys per thread.
    constexpr size_t kShards = 64;
    std::vector<Accums> shards(kShards);
    parallel_for_each(kShards, [&](size_t s, unsigned) {
        for (const auto& part : parts)
            for (const auto& [key, acc] : part) {
                if (key % kShards != s) continue;
                auto& sum = shards[s][key];
                sum.sum_lat_e7 += acc.sum_lat_e7;
                sum.sum_lng_e7 += acc.sum_lng_e7;
                sum.count += acc.count;
            }
    });
    parallel_for_each(parts.size(), [&](size_t w, unsigned) { Accums().swap(parts[w]); });
    Accums osm;
    for (auto& shard : shards) osm.merge(shard);
    // External centroids (TIGER, GeoNames) fill only the (country,
    // postcode) pairs OSM has none for, as Nominatim's
    // _update_from_external does, and only of a postcode their country's
    // pattern takes.
    std::vector<uint64_t> keys;
    keys.reserve(data.postcode_accum.size());
    for (const auto& [key, acc] : data.postcode_accum) keys.push_back(key);
    std::vector<uint8_t> takes(keys.size());
    parallel_for_dynamic(keys.size(), 1 << 8, [&](size_t begin, size_t end, unsigned) {
        for (size_t k = begin; k < end; k++)
            takes[k] = match_postcode(postcode_key_cc(keys[k]), data.get_string(postcode_key_pc(keys[k])),
                                      PostcodeDefault::Any)
                           .has_value();
    });
    size_t external = 0, rejected = 0;
    for (size_t k = 0; k < keys.size(); k++) {
        if (!takes[k]) rejected++;
        else {
            const auto& acc = data.postcode_accum.at(keys[k]);
            auto [it, added] = osm.emplace(keys[k], acc);
            if (acc.source != ATTRIBUTION_OSM) external += added;
            else if (!added) {
                it->second.sum_lat_e7 += acc.sum_lat_e7;
                it->second.sum_lng_e7 += acc.sum_lng_e7;
                it->second.count += acc.count;
            }
        }
    }
    std::cerr << "Postcode centroids: " << osm.size() - external << " from OSM addresses, "
              << external << " external, " << rejected << " external rejected by their country's pattern" << std::endl;
    data.postcode_accum = std::move(osm);
}

// The ZIPs contributed by the TIGER input, each once.
static std::vector<uint32_t> tiger_postcodes(const ParsedData& data) {
    const auto& ids = data.interp_postcode_ids;
    const unsigned workers = parallel_threads();
    std::vector<std::vector<uint32_t>> parts(workers);
    parallel_for(ids.size(), [&](size_t begin, size_t end, unsigned w) {
        std::vector<uint32_t>& part = parts[w];
        for (size_t i = begin; i < end; i++)
            if (ids[i] != NO_DATA && !(data.interp_ways[i].interpolation & OSM_INTERPOLATION_FLAG)) part.push_back(ids[i]);
        std::sort(part.begin(), part.end());
        part.erase(std::unique(part.begin(), part.end()), part.end());
    }, workers);
    std::vector<uint32_t> out;
    for (auto& part : parts) out.insert(out.end(), part.begin(), part.end()), std::vector<uint32_t>().swap(part);
    std::sort(out.begin(), out.end());
    out.erase(std::unique(out.begin(), out.end()), out.end());
    return out;
}

void collect_postcode_grid(ParsedData& data) {
    using namespace postcode_grid;
    const AdminRings countries = border_country_rings(data);
    auto pos_at = [](double lat, double lng) {
        return S2CellId(S2LatLng::FromDegrees(lat, lng)).parent(GRID_LEVEL).id() >> cell_shift(GRID_LEVEL);
    };
    GridCells grid = grid_cells(
        data.addr_points, data.addr_postcode_ids, data.addr_vote_city_ids, data.interp_ways, data.interp_nodes,
        data.interp_postcode_ids, [&](uint32_t id) { return std::string_view(data.get_string(id)); },
        [&](double lat, double lng) { return country_at(data, countries, lat, lng); }, pos_at);
    data.postcode_grid_rows = grid_rows(grid.cells, grid.codes, GRID_LEVEL);
    if (!data.postcode_grid_rows.empty()) data.postcode_grid_file = encode_file(data.postcode_grid_rows);
    data.postcode_grid_sources = (grid.address_votes ? ATTRIBUTION_OSM : 0) | (grid.tiger_votes ? ATTRIBUTION_TIGER : 0);
    std::cerr << "Postcode grid: " << grid.address_votes << " address votes, " << grid.tiger_votes << " TIGER line votes, "
              << grid.codes.size() << " postcodes, " << grid.cells.size() << " cells, " << data.postcode_grid_rows.size() << " runs, "
              << data.postcode_grid_file.size() << " bytes" << std::endl;

    // The postal cities, of the codes an answer in a grid country can give
    // (the grid's, its postal areas', which assign_postal_area_countries
    // gave their centroid's country, and its TIGER lines' own ZIPs, which a
    // US street's answer takes wherever the line runs, its middle in the
    // country or not) and the votes of its addresses with a city; then the
    // votes' cities go, before the strategy-2 remap (addr_cities.bin's
    // stay).
    std::vector<GridCode> answered;
    const auto& rings = data.admin_exact_rings;
    for (size_t i = 0; i < data.admin_polygons.size() && i < rings.polygons.size(); i++) {
        const AdminPolygon& area = data.admin_polygons[i];
        if (area.admin_level != POSTAL_AREA_LEVEL || area.place_type_override == POSTAL_AREA_INVALID || area.name_id == NO_DATA ||
            !grid_country(area.country_code) || rings.polygons[i].ring_count == 0)
            continue;
        std::optional<std::string> code = grid_postcode(area.country_code, data.get_string(area.name_id));
        if (code) answered.push_back(GridCode{area.country_code, std::move(*code)});
    }
    const size_t postal_areas = answered.size();
    for (uint32_t id : tiger_postcodes(data))
        if (auto code = grid_postcode(pack_country_code('U', 'S'), data.get_string(id)))
            answered.push_back(GridCode{pack_country_code('U', 'S'), std::move(*code)});
    postal_cities::TableCodes codes =
        postal_cities::table_codes(grid.codes, grid.cells, grid.other_votes, std::move(answered));
    std::vector<uint64_t>().swap(grid.other_votes);
    // The city votes of the table's codes: the merge keeps their order.
    if (codes.codes.size() != grid.codes.size())
        parallel_for(grid.city_votes.size(), [&](size_t b, size_t e, unsigned) {
            for (size_t i = b; i < e; i++)
                grid.city_votes[i] = city_vote(codes.of_grid[city_vote_code(grid.city_votes[i])], city_vote_city(grid.city_votes[i]));
        });
    const char* pool = data.postal_vote_pool.data().data();
    const size_t pool_size = data.postal_vote_pool.data().size();
    postal_cities::Table table = postal_cities::choose_all(
        codes.codes, grid.city_votes,
        [&](uint32_t id) { return id < pool_size ? std::string_view(pool + id) : std::string_view(); },
        data.postal_places, data.prev_postal_names, &codes.reachable);
    if (!data.postal_votes_dump.empty()) {
        std::ofstream dump(data.postal_votes_dump, std::ios::binary);
        postal_cities::write_votes(dump, codes.codes, table, data.postal_places, data.prev_postal_names);
        dump.flush();
        if (!dump) throw std::runtime_error("failed to write " + data.postal_votes_dump);
    }
    data.postal_city_rows = std::move(table.rows);
    if (!data.postal_city_rows.empty()) data.postal_cities_file = postal_cities::encode_file(data.postal_city_rows);
    data.postal_cities_sources =
        data.postal_places.empty() && data.prev_postal_names.empty() ? 0 : ATTRIBUTION_POSTAL_CITIES;
    std::cerr << "Postal cities: " << table.votes << " votes over " << table.zips << " ZIPs, " << data.postal_city_rows.size()
              << " rows (" << table.by_votes << " from votes, " << table.by_geonames << " from GeoNames, "
              << table.by_majority << " by a majority without GeoNames, " << table.by_previous
              << " yesterday's without GeoNames), " << table.names << " names, "
              << table.kept << " kept / " << table.switched << " switched / " << table.held
              << " held by the margin versus yesterday's " << data.prev_postal_names.size() << ", "
              << postal_areas << " postal areas, " << data.postal_cities_file.size() << " bytes" << std::endl;
    if (data.postal_places.empty() && table.zips > 0)
        std::cerr << "Warning: no --postal-places: a ZIP of fewer than " << postal_cities::MIN_VOTES
                  << " votes keeps yesterday's name, having no GeoNames name" << std::endl;
    std::vector<uint64_t>().swap(grid.city_votes);
    free_storage(data.addr_vote_city_ids);
    data.postal_vote_pool = StringPool();
}

// Writes centroids' postcode files into dir (postcode_files.h), the
// centroids in their logical order; returns the cells they are in.
static size_t write_postcode_files(const std::string& dir, const std::vector<postcode_files::LogicalCentroid>& centroids) {
    std::vector<uint8_t> blocks, cells;
    auto into = [](std::vector<uint8_t>& v) { return [&v](const uint8_t* p, size_t n) { v.insert(v.end(), p, p + n); }; };
    postcode_files::Encoder enc(into(blocks), into(cells));
    size_t cell_count = 0;
    for (size_t i = 0; i < centroids.size(); i++) {
        cell_count += i == 0 || centroids[i].cell_key != centroids[i - 1].cell_key;
        enc.add(centroids[i]);
    }
    enc.finish();
    for (const auto& entry : enc.table()) blocks.insert(blocks.end(), entry.begin(), entry.end());
    const auto footer = enc.footer();
    blocks.insert(blocks.end(), footer.begin(), footer.end());
    write_binary_file(dir + "/" + postcode_files::CENTROIDS_FILE, reinterpret_cast<const char*>(blocks.data()), blocks.size());
    write_binary_file(dir + "/" + postcode_files::CELLS_FILE, reinterpret_cast<const char*>(cells.data()), cells.size());
    return cell_count;
}

void write_index(const ParsedData& data, const std::string& output_dir, IndexMode mode,
                 const search_files::Layout* layout, uint8_t sources) {
    ensure_dir(output_dir);
    const std::string label = "      " + dir_label(output_dir) + ": ";
    auto _wt = std::chrono::steady_clock::now();
    auto _wc = CpuTicks::now();
    auto _total_t = _wt;
    auto _total_c = _wc;

    bool write_streets = (mode != IndexMode::AdminOnly);
    bool write_addresses = (mode == IndexMode::Full);

    auto admin_future = std::async(std::launch::async, [&] {
        timed_phase(label + "admin cells", [&] {
            write_cell_index_sorted(output_dir + "/admin_cells.bin", output_dir + "/admin_entries.bin",
                                    cell_pairs::ADMIN, data.admin_index_cells);
        });
        std::cerr << "admin index: " << count_cells(data.admin_index_cells) << " cells, " << data.admin_polygons.size() << " polygons" << std::endl;
    });

    std::vector<std::future<void>> write_futures;
    if (write_streets) {
        // street_ways.bin and street_nodes.bin (way_files.h).
        write_futures.push_back(std::async(std::launch::async, [&] {
            write_way_files(output_dir, data.ways, data.street_nodes);
        }));
        // Strategy-2 sidecar (cached only — workflow excludes *.osm_ids
        // from user-facing upload). If apply_strategy2_remaps ran,
        // data.way_sidecar_blob holds the post-remap slot table. Else
        // fall back to deriving slots from data.way_osm_ids.
        write_futures.push_back(std::async(std::launch::async, [&] {
            // way_osm_ids is int64_t but pack-as-OSM_WAY happens implicitly
            // when blob is empty; build a uint64_t fallback view.
            std::vector<uint64_t> packed_fallback;
            if (data.way_sidecar_blob.empty() && !data.way_osm_ids.empty()) {
                packed_fallback.resize(data.way_osm_ids.size());
                for (size_t i = 0; i < data.way_osm_ids.size(); i++) {
                    packed_fallback[i] = (static_cast<uint64_t>(gc::id_alloc::ObjectType::OSM_WAY) << 56) |
                                         (static_cast<uint64_t>(data.way_osm_ids[i]) & 0x00FFFFFFFFFFFFFFull);
                }
            }
            emit_strategy2_sidecar(output_dir + "/street_ways.osm_ids",
                                    data.way_sidecar_blob, packed_fallback);
        }));
        // Way parent chain (parallel array indexed by way_id)
        if (!data.way_parent_ids.empty()) {
            write_futures.push_back(std::async(std::launch::async, [&] {
                write_side_file(output_dir, "way_parents.bin", data.way_parent_ids, "street_ways.bin", data.ways.size());
            }));
        }
        // Admin parent chain (parallel array indexed by polygon_id), empty
        // for a region without admin polygons: the full and no-addresses
        // configurations list it for every region.
        write_futures.push_back(std::async(std::launch::async, [&] {
            write_binary_file(output_dir + "/admin_parents.bin",
                              reinterpret_cast<const char*>(data.admin_parent_ids.data()),
                              data.admin_parent_ids.size() * sizeof(uint32_t));
        }));
        // Per-way postcode (parallel array indexed by way_id)
        if (!data.way_postcode_ids.empty()) {
            write_futures.push_back(std::async(std::launch::async, [&] {
                write_side_file(output_dir, "way_postcodes.bin", data.way_postcode_ids, "street_ways.bin", data.ways.size());
            }));
        }
        if (write_addresses) {
            // addr_points.bin, addr_vertices.bin and addr_index.bin
            // (addr_files.h): the three footers in a region without
            // addresses.
            write_futures.push_back(std::async(std::launch::async, [&] {
                auto _at = std::chrono::steady_clock::now();
                auto _ac = CpuTicks::now();
                const uint64_t footprint_bytes = write_addr_files(output_dir, data.addr_points, data.addr_vertices);
                // How near the footprints' logical stream is to the most a
                // patch indexes, which the writer refuses past.
                if (!data.addr_points.empty())
                    std::cerr << stream_bytes_line(dir_label(output_dir), "addr_vertices", footprint_bytes,
                                                   addr_files::MAX_LOGICAL_VERTEX_BYTES);
                emit_strategy2_sidecar(output_dir + "/addr_points.osm_ids",
                                        data.addr_sidecar_blob, data.addr_osm_ids);
                log_phase((label + "addr points").c_str(), _at, _ac);
            }));
            // Per-addr postcode (optional separate file, parallel to addr_points)
            if (!data.addr_postcode_ids.empty()) {
                write_futures.push_back(std::async(std::launch::async, [&] {
                    write_side_file(output_dir, "addr_postcodes.bin", data.addr_postcode_ids, "addr_points.bin",
                                    data.addr_points.size());
                }));
            }
            // Per-addr addr:city, a core string (parallel to addr_points)
            if (!data.addr_city_ids.empty()) {
                write_futures.push_back(std::async(std::launch::async, [&] {
                    write_side_file(output_dir, "addr_cities.bin", data.addr_city_ids, "addr_points.bin",
                                    data.addr_points.size());
                }));
            }
            // interp_ways.bin and interp_nodes.bin (way_files.h): the two
            // footers in a region without interpolations.
            write_futures.push_back(std::async(std::launch::async, [&] {
                write_way_files(output_dir, data.interp_ways, data.interp_nodes);
                emit_strategy2_sidecar(output_dir + "/interp_ways.osm_ids",
                                        data.interp_sidecar_blob, data.interp_osm_ids);
            }));
            if (!data.interp_postcode_ids.empty()) {
                write_futures.push_back(std::async(std::launch::async, [&] {
                    write_side_file(output_dir, "interp_postcodes.bin", data.interp_postcode_ids, "interp_ways.bin",
                                    data.interp_ways.size());
                }));
            }
        }
    }
    // Per-tier strings files, FCC4 (string_files.h). Each mode writes the tiers its records can
    // reference (see string_home_tier): admin → CORE+POSTCODE, no-addresses
    // → +STREET, full → +ADDR. The postcode tier also holds house numbers
    // and street names that double as postcodes, so it ships even in a
    // region without postcode centroids. The POI tier (4) is written with
    // the POI variants.
    auto write_tier = [&](size_t tier_idx) {
        const auto& buf = data.strings_tiers[tier_idx];
        write_futures.push_back(std::async(std::launch::async, [&, tier_idx] {
            string_files::write_file(output_dir + "/" + STR_TIER_FILENAMES[tier_idx], buf.data(), buf.size());
        }));
    };
    write_tier(0);  // core — always
    write_tier(3);  // postcode — always (may be empty)
    if (write_streets) write_tier(1);   // street
    if (write_addresses) write_tier(2); // addr

    // strings_layout.json records each tier's start/end in the global
    // string-id space so the server can translate a record's name_id into
    // the correct tier file and the rank in it. Written unconditionally into
    // every directory that contains a strings_*.bin so the server can
    // load from any mode/opt-in dir without cross-dir discovery.
    write_strings_layout(output_dir, layout ? *layout : data.strings_tier_bases);
    search_files::write_host_mode(data, output_dir, mode);

    // The postcode centroids (postcode_files.h), optional files: every
    // (country, postcode), in cell order. They were summed once on the full
    // data (collect_postcode_centroids), of the postcodes their countries'
    // patterns make; continents carry the ones whose centroid lies inside
    // them, and a region of none gets no files. The task gives the sources
    // of the centroids it writes (attribution.h).
    std::future<uint8_t> postcode_sources;
    if (!data.postcode_accum.empty()) {
        postcode_sources = std::async(std::launch::async, [&] {
            auto _pt = std::chrono::steady_clock::now();
            auto _pc = CpuTicks::now();
            uint8_t sources = 0;
            std::vector<postcode_files::LogicalCentroid> centroids;
            centroids.reserve(data.postcode_accum.size());
            for (const auto& [pk, acc] : data.postcode_accum) {
                if (acc.count == 0) continue;
                const uint16_t cc = postcode_key_cc(pk);
                const uint32_t pc_id = postcode_key_pc(pk);
                sources |= acc.source;
                postcode_files::LogicalCentroid c;
                c.lat = static_cast<float>(acc.lat());
                c.lng = static_cast<float>(acc.lng());
                c.postcode_id = pc_id;
                c.country_code = cc;
                c.cell_key = postcode_files::cell_key(
                    S2CellId(S2LatLng::FromDegrees(c.lat, c.lng)).parent(kAdminCellLevel).id());
                centroids.push_back(c);
            }
            // postcode_accum is an unordered_map, iterated in no fixed
            // order; (country, postcode) is its key, so a cell holds one
            // centroid of each and the order is total.
            std::sort(centroids.begin(), centroids.end(),
                      [](const postcode_files::LogicalCentroid& a, const postcode_files::LogicalCentroid& b) {
                          return std::tie(a.cell_key, a.postcode_id, a.country_code) <
                                 std::tie(b.cell_key, b.postcode_id, b.country_code);
                      });
            const size_t cells = write_postcode_files(output_dir, centroids);
            std::cerr << "postcode centroids: " << centroids.size() << " in " << cells << " cells" << std::endl;
            log_phase((label + "postcode centroids").c_str(), _pt, _pc);
            return sources;
        });
    }

    // The postcode grid (postcode_grid.h) and the postal cities
    // (postal_cities.h), optional files: the same bytes in every mode dir of
    // a region.
    if (!data.postcode_grid_file.empty()) {
        write_futures.push_back(std::async(std::launch::async, [&] {
            write_binary_file(output_dir + "/" + postcode_grid::FILE_NAME, reinterpret_cast<const char*>(data.postcode_grid_file.data()),
                              data.postcode_grid_file.size());
        }));
    }
    if (!data.postal_cities_file.empty()) {
        write_futures.push_back(std::async(std::launch::async, [&] {
            write_binary_file(output_dir + "/" + postal_cities::FILE_NAME, reinterpret_cast<const char*>(data.postal_cities_file.data()),
                              data.postal_cities_file.size());
        }));
    }

    // The geo index goes last, beside the files above.
    if (write_streets) {
        GeoTables tables{&data.sorted_way_cells, nullptr, nullptr};
        if (write_addresses) {
            tables[1] = &data.sorted_addr_cells;
            tables[2] = &data.sorted_interp_cells;
        }
        size_t cells = write_geo_index(output_dir, tables);
        std::cerr << "geo index: " << cells << " cells ("
                  << data.ways.size() << " ways, " << data.addr_points.size() << " addrs, "
                  << data.interp_ways.size() << " interps)" << std::endl;
    }

    log_phase((label + "geo index").c_str(), _wt, _wc);

    admin_future.get();
    for (auto& f : write_futures) f.get();
    const uint8_t centroid_sources = postcode_sources.valid() ? postcode_sources.get() : 0;

    // The credit of the data written here: OpenStreetMap's, its postcode
    // centroids' sources, TIGER's where an interpolation written came from it
    // (a SYNTHETIC identity, tiger.h), its postcode grid's votes' sources and
    // its postal cities' names', and the caller's files'.
    const bool tiger_interps = write_addresses &&
        std::any_of(data.interp_osm_ids.begin(), data.interp_osm_ids.end(), [](uint64_t id) {
            return id >> 56 == static_cast<uint64_t>(gc::id_alloc::ObjectType::SYNTHETIC);
        });
    const uint8_t grid_sources = data.postcode_grid_file.empty() ? 0 : data.postcode_grid_sources;
    const uint8_t postal_sources = data.postal_cities_file.empty() ? 0 : data.postal_cities_sources;
    write_attribution(output_dir, ATTRIBUTION_OSM | centroid_sources | (tiger_interps ? ATTRIBUTION_TIGER : 0) |
                                      grid_sources | postal_sources | sources);
    log_phase((label + "total").c_str(), _total_t, _total_c);
}

// --- The admin cell indexes ---

namespace {

// Each arc of a tier's set by its boundary cells (admin_arc_cells over the
// vertices the tier stores of it, at kAdminCellLevel and
// ADMIN_COVER_REACH_RAD): arc a's are cells[at[a], at[a + 1]).
struct ArcCells {
    std::vector<size_t> at;
    std::vector<uint64_t> cells;

    CellList of(uint32_t a) const { return {cells.data() + at[a], cells.data() + at[a + 1]}; }
};

ArcCells tier_arc_cells(const AdminArcs& arcs, const AdminExactRings& store, const ArcTier& tier,
                        const ArcTierState& state, unsigned threads) {
    const size_t n = tier.set == ArcSet::Full ? arcs.arcs.size() : arcs.minimal.arcs.size();
    // Longest first, a few at a time: started last, a long arc would leave
    // one core working alone.
    const std::vector<uint32_t> longest_first = costliest_first(n, [&](size_t a) {
        return tier.set == ArcSet::Full ? arcs.arcs[a].view.count : arcs.minimal.arcs[a].count;
    }, threads);
    // Where arc a's cells landed among its worker's.
    struct Found {
        uint32_t worker;
        uint32_t count;
        size_t at;
    };
    std::vector<Found> found;
    parallel_resize(found, n);
    struct Scratch {
        std::vector<PackedLocation> raw, vertices;
        std::vector<StoredVertex> stored;
        std::vector<uint64_t> cells;
    };
    std::vector<Scratch> scratch(threads);
    constexpr size_t kArcsPerGrab = 16;
    parallel_for_dynamic(n, kArcsPerGrab, [&](size_t from, size_t to, unsigned worker) {
        Scratch& s = scratch[worker];
        for (size_t k = from; k < to; k++) {
            const uint32_t a = longest_first[k];
            tier_vertices(arcs, store, tier, state, a, s.raw, s.stored);
            s.vertices.resize(s.stored.size());
            for (size_t i = 0; i < s.stored.size(); i++) s.vertices[i] = s.stored[i].at;
            const size_t before = s.cells.size();
            admin_arc_cells(s.vertices.data(), static_cast<uint32_t>(s.vertices.size()), kAdminCellLevel,
                            ADMIN_COVER_REACH_RAD, s.cells);
            found[a] = {worker, static_cast<uint32_t>(s.cells.size() - before), before};
        }
    }, threads);
    ArcCells out;
    out.at = parallel_offsets<size_t>(n, [&](size_t a) { return found[a].count; }, threads);
    parallel_resize(out.cells, out.at[n]);
    parallel_for(n, [&](size_t begin, size_t end, unsigned) {
        for (size_t a = begin; a < end; a++) {
            const auto from = scratch[found[a].worker].cells.begin() + static_cast<std::ptrdiff_t>(found[a].at);
            std::copy(from, from + found[a].count, out.cells.begin() + static_cast<std::ptrdiff_t>(out.at[a]));
        }
    }, threads);
    return out;
}

}  // namespace

AdminTierCells admin_tier_cells(const AdminArcs& arcs, const AdminExactRings& store, size_t t, unsigned threads,
                                const std::function<void(const char*)>& phase_done) {
    return admin_tier_cells(arcs, store, arcs.stage->tiers[t], arcs.tiers[t], threads, phase_done);
}

AdminTierCells admin_tier_cells(const AdminArcs& arcs, const AdminExactRings& store, const ArcTier& tier,
                               const ArcTierState& state, unsigned threads, const std::function<void(const char*)>& phase_done) {
    if (threads == 0) threads = parallel_threads();
    // The exact tier's rings are the store's own: the same cycles its arcs chain.
    const bool exact = tier.set == ArcSet::Full && !tier.simplifies();
    const std::vector<uint32_t>& ring_refs = tier.set == ArcSet::Full ? arcs.ring_refs : arcs.minimal.ring_refs;
    const std::vector<ArcRef>& refs = tier.set == ArcSet::Full ? arcs.refs : arcs.minimal.refs;
    const ArcCells arc_cells = tier_arc_cells(arcs, store, tier, state, threads);
    if (phase_done) phase_done("arcs");

    auto in_set = [&](uint32_t p) {
        const auto& poly = store.polygons[p];
        return poly.ring_count > 0 && ring_refs[poly.first_ring + 1] > ring_refs[poly.first_ring];
    };
    // Largest first, one at a time: a country takes seconds, and started last
    // it would leave one core working alone.
    const std::vector<uint32_t> largest_first = costliest_first(store.polygons.size(), [&](size_t p) {
        return in_set(static_cast<uint32_t>(p)) ? store.occurrences(static_cast<uint32_t>(p)) : 0;
    }, threads);
    struct Scratch {
        std::vector<PackedLocation> vertices, ring, raw;
        std::vector<StoredVertex> stored;
        std::vector<RingSpan> spans;
        std::vector<CellList> lists;
        std::vector<uint64_t> boundary;
        std::vector<CellItemPair> found;
        size_t boundary_cells = 0;
    };
    std::vector<Scratch> scratch(threads);
    parallel_for_dynamic(largest_first.size(), 1, [&](size_t from, size_t to, unsigned worker) {
        Scratch& s = scratch[worker];
        for (size_t k = from; k < to; k++) {
            const uint32_t p = largest_first[k];
            if (!in_set(p)) continue;
            const auto& poly = store.polygons[p];
            s.lists.clear();
            for (uint32_t ref = ring_refs[poly.first_ring]; ref < ring_refs[poly.first_ring + poly.ring_count]; ref++)
                s.lists.push_back(arc_cells.of(refs[ref].arc));
            merge_cell_lists(s.lists, s.boundary);
            s.boundary_cells += s.boundary.size();
            AdminRingCells cells;
            if (exact) {
                cells = admin_polygon_cells(s.boundary, store.vertices.data(), store.rings_of(p), poly.ring_count,
                                            kAdminCellLevel);
            } else {
                s.vertices.clear();
                s.spans.clear();
                for (uint32_t r = poly.first_ring; r < poly.first_ring + poly.ring_count; r++) {
                    tier_ring(arcs, store, tier, state, r, s.ring, s.raw, s.stored);
                    s.spans.push_back({static_cast<uint32_t>(s.vertices.size()), static_cast<uint32_t>(s.ring.size())});
                    s.vertices.insert(s.vertices.end(), s.ring.begin(), s.ring.end());
                }
                cells = admin_polygon_cells(s.boundary, s.vertices.data(), s.spans.data(), poly.ring_count,
                                            kAdminCellLevel);
            }
            for (const auto& [cell, interior] : cells) s.found.push_back({cell, interior ? p | INTERIOR_FLAG : p});
        }
    }, threads);
    AdminTierCells out;
    out.arc_cells = arc_cells.cells.size();
    std::vector<size_t> at(threads + 1, 0);
    for (unsigned w = 0; w < threads; w++) {
        at[w + 1] = at[w] + scratch[w].found.size();
        out.boundary_cells += scratch[w].boundary_cells;
    }
    parallel_resize(out.cells, at[threads]);
    parallel_for_each(threads, [&](size_t w, unsigned) {
        std::copy(scratch[w].found.begin(), scratch[w].found.end(),
                  out.cells.begin() + static_cast<std::ptrdiff_t>(at[w]));
        scratch[w] = {};
    }, threads);
    if (phase_done) phase_done("polygons");
    return out;
}

namespace {

// The cell index over `tiers` coverings of one set (each a polygon's cells
// at most once): every (cell, polygon) any of them lists, once, flagged
// INTERIOR_FLAG where each one flags it, in canonical order.
std::vector<CellItemPair> union_of_tiers(std::vector<std::vector<CellItemPair>> tiers, unsigned threads) {
    std::vector<CellItemPair> all;
    size_t total = 0;
    for (const auto& cells : tiers) total += cells.size();
    parallel_resize(all, total);
    size_t at = 0;
    for (auto& cells : tiers) {
        std::copy(cells.begin(), cells.end(), all.begin() + at);
        at += cells.size();
        free_storage(cells);
    }
    parallel_sort(all.begin(), all.end(), [](const CellItemPair& a, const CellItemPair& b) {
        if (a.cell_id != b.cell_id) return a.cell_id < b.cell_id;
        return (a.item_id & ID_MASK) < (b.item_id & ID_MASK);
    }, threads);
    auto same_entry = [&](size_t i) {
        return all[i].cell_id == all[i - 1].cell_id && (all[i].item_id & ID_MASK) == (all[i - 1].item_id & ID_MASK);
    };
    std::vector<CellItemPair> out = parallel_collect<CellItemPair>(all.size(), [&](size_t i, std::vector<CellItemPair>& found) {
        if (i > 0 && same_entry(i)) return;
        size_t end = i + 1;
        bool interior = (all[i].item_id & INTERIOR_FLAG) != 0;
        for (; end < all.size() && same_entry(end); end++) interior = interior && (all[end].item_id & INTERIOR_FLAG);
        const bool everywhere = end - i == tiers.size();
        found.push_back({all[i].cell_id, (all[i].item_id & ID_MASK) | (interior && everywhere ? INTERIOR_FLAG : 0)});
    });
    free_storage(all);
    parallel_sort(out.begin(), out.end(), cell_item_less, threads);
    return out;
}

}  // namespace

namespace {

// The cell index over the tiers of `set` (union_of_tiers), logged; the full set's exact tier's
// country polygons' share into data.admin_country_cells.
std::vector<CellItemPair> set_index_cells(ParsedData& data, const AdminArcs& arcs, ArcSet set, unsigned threads) {
    if (threads == 0) threads = parallel_threads();
    const AdminExactRings& store = data.admin_exact_rings;
    auto clock = std::chrono::steady_clock::now();
    auto cpu = CpuTicks::now();
    std::ostringstream counts;
    std::vector<std::vector<CellItemPair>> tiers;
    for (size_t t = 0; t < kArcTierCount; t++) {
        const ArcTier& tier = kArcTiers[t];
        if (tier.set != set) continue;
        AdminTierCells covered = admin_tier_cells(arcs, store, t, threads, [&](const char* step) {
            log_phase((std::string("      Admin cells: ") + tier.dir + " " + step).c_str(), clock, cpu);
        });
        counts << "  Admin cells " << tier.dir << ": "
               << (tier.set == ArcSet::Full ? arcs.arcs.size() : arcs.minimal.arcs.size()) << " arcs with "
               << covered.arc_cells << " boundary cells, merged into " << covered.boundary_cells
               << " over the polygons' boundaries; " << covered.cells.size() << " entries\n";
        if (tier.set == ArcSet::Full && !tier.simplifies()) {
            const std::vector<CellItemPair>& exact = covered.cells;
            data.admin_country_cells = parallel_collect<CellItemPair>(
                exact.size(),
                [&](size_t k, std::vector<CellItemPair>& out) {
                    const uint32_t p = exact[k].item_id & ID_MASK;
                    if (p < data.admin_polygons.size() && data.admin_polygons[p].admin_level == 2 &&
                        data.admin_polygons[p].country_code != 0)
                        out.push_back(exact[k]);
                },
                threads);
            parallel_sort(data.admin_country_cells.begin(), data.admin_country_cells.end(), cell_item_less, threads);
        }
        tiers.push_back(std::move(covered.cells));
    }
    std::vector<CellItemPair> cells = union_of_tiers(std::move(tiers), threads);
    log_phase("      Admin cells: unions", clock, cpu);
    std::cerr << counts.str();
    const size_t interior =
        parallel_count(cells.size(), [&](size_t k) { return (cells[k].item_id & INTERIOR_FLAG) != 0; }, threads);
    std::cerr << "Admin index cells " << (set == ArcSet::Full ? "over the full set's tiers" : "of admin-minimal") << ": "
              << count_cells(cells) << " cells, " << cells.size() << " entries (" << interior << " interior)"
              << std::endl;
    return cells;
}

}  // namespace

void compute_full_admin_index_cells(ParsedData& data, const AdminArcs& arcs, unsigned threads) {
    data.admin_index_cells = set_index_cells(data, arcs, ArcSet::Full, threads);
}

void compute_minimal_admin_index_cells(ParsedData& data, const AdminArcs& arcs, unsigned threads) {
    data.admin_minimal_index_cells = set_index_cells(data, arcs, ArcSet::Minimal, threads);
}

void compute_admin_index_cells(ParsedData& data, const AdminArcs& arcs, unsigned threads) {
    compute_full_admin_index_cells(data, arcs, threads);
    compute_minimal_admin_index_cells(data, arcs, threads);
}

std::vector<CellItemPair> compute_water_index_cells(const AdminArcs& arcs, const AdminExactRings& store,
                                                    unsigned threads) {
    if (threads == 0) threads = parallel_threads();
    auto clock = std::chrono::steady_clock::now();
    auto cpu = CpuTicks::now();
    std::ostringstream counts;
    std::vector<std::vector<CellItemPair>> tiers;
    for (size_t t = 0; t < arcs.stage->tier_count; t++) {
        const ArcTier& tier = arcs.stage->tiers[t];
        AdminTierCells covered = admin_tier_cells(arcs, store, t, threads, [&](const char* step) {
            log_phase((std::string("      Water cells: ") + tier.dir + " " + step).c_str(), clock, cpu);
        });
        counts << "  Water cells " << tier.dir << ": " << arcs.arcs.size() << " arcs with " << covered.arc_cells
               << " boundary cells, merged into " << covered.boundary_cells << " over the polygons' boundaries; "
               << covered.cells.size() << " entries\n";
        tiers.push_back(std::move(covered.cells));
    }
    std::vector<CellItemPair> cells = union_of_tiers(std::move(tiers), threads);
    log_phase("      Water cells: union", clock, cpu);
    const size_t interior =
        parallel_count(cells.size(), [&](size_t k) { return (cells[k].item_id & INTERIOR_FLAG) != 0; }, threads);
    std::cerr << counts.str() << "Water index cells: " << count_cells(cells) << " cells, " << cells.size()
              << " entries (" << interior << " interior) over both tiers" << std::endl;
    return cells;
}

// --- The admin dirs ---

namespace {

// A dir's records: the polygon of each slot (NO_DATA for a tombstone) and
// its record, named as the dir names it.
struct SlotRecords {
    std::vector<AdminPolygon> at_slot;
    std::vector<uint32_t> polygon_of;
};

// The live polygons (no strategy-2 tombstone) whose rings `set` holds,
// ascending.
std::vector<uint32_t> polygons_holding(const ParsedData& data, ArcSet set) {
    std::vector<uint32_t> ids;
    for (size_t i = 0; i < data.admin_polygons.size(); i++)
        if (data.admin_polygons[i].ring_offset != NO_DATA && data.admin_arcs.holds(i, set))
            ids.push_back(static_cast<uint32_t>(i));
    return ids;
}

}  // namespace

uint32_t shared_record_name(const ParsedData& data, uint32_t id) {
    if (id >= data.admin_polygons.size()) return NO_DATA;
    const AdminPolygon& p = data.admin_polygons[id];
    return p.ring_offset != NO_DATA && data.admin_arcs.holds(id, ArcSet::Full) ? p.name_id : NO_DATA;
}

namespace {

void require_arcs_in_step(const ParsedData& data) {
    if (data.admin_arcs.polygons.size() != data.admin_polygons.size())
        throw std::logic_error("admin arc polygons out of step with the polygons");
}

// The full set's exact tier, its place in kArcTiers.
size_t exact_tier_index() {
    for (size_t t = 0; t < kArcTierCount; t++)
        if (kArcTiers[t].set == ArcSet::Full && !kArcTiers[t].simplifies()) return t;
    throw std::logic_error("no exact tier of the full set");
}

const char* exact_tier_dir() { return kArcTiers[exact_tier_index()].dir; }

}  // namespace

std::string admin_sidecar_path(const std::string& region_dir) {
    return region_dir + "/" + exact_tier_dir() + "/admin_polygons.osm_ids";
}

// --- admin-minimal ---

// Where a dir puts admin-minimal's polygons: slot_of[shared id] (NO_DATA for
// one it leaves out) among `count` slots.
struct AdminMinimalSlots {
    std::vector<uint32_t> slot_of;
    size_t count = 0;
};

// admin-minimal/'s own stable slots, carried through its own sidecar like the
// full set's (apply_strategy2_admins). A dense renumbering shifted every later
// id whenever one kept polygon came or went, re-sending ~459K parent ids
// (3.5 MiB raw) every planet day.
// `kept` holds the shared ids of the polygons it keeps, ascending.
static AdminMinimalSlots own_admin_minimal_slots(const ParsedData& data, const std::vector<uint32_t>& kept,
                                                 const std::string& region_prev, const std::string& dir) {
    using namespace gc::id_alloc;
    IdAllocator alloc;
    if (!region_prev.empty()) alloc.load_previous(region_prev + "/admin-minimal/admin_polygons.osm_ids");
    const std::vector<uint32_t> slots = alloc.allocate_all(kept.size(), [&](size_t k) {
        const uint32_t id = kept[k];
        return admin_identity(id < data.admin_osm_ids.size() ? data.admin_osm_ids[id] : 0);
    });
    alloc.finalize();
    IdAllocator::write_sidecar(dir + "/admin_polygons.osm_ids", alloc.slots());

    AdminMinimalSlots out{std::vector<uint32_t>(data.admin_polygons.size(), NO_DATA), alloc.total_slots()};
    for (size_t k = 0; k < kept.size(); k++) out.slot_of[kept[k]] = slots[k];
    return out;
}

// The shared slots of the boundary tiers, which POI parent_poly_ids name:
// each polygon at its own id.
static AdminMinimalSlots shared_admin_minimal_slots(const ParsedData& data, const std::vector<uint32_t>& kept) {
    AdminMinimalSlots out{std::vector<uint32_t>(data.admin_polygons.size(), NO_DATA), data.admin_polygons.size()};
    for (uint32_t id : kept) out.slot_of[id] = id;
    return out;
}

// The core strings a dir ships, their layout, and the subset its records'
// names move into.
struct AdminMinimalStrings {
    const std::vector<char>& core;
    std::array<uint32_t, STR_TIER_COUNT + 1> bases;
    const StringSubset& subset;

    uint32_t name(uint32_t shared) const { return subset.rank_of(shared); }
};

// The core strings admin-minimal's records name: its polygons' (their own
// names among them), its place nodes' and its landmarks' (`landmarks`, POI
// records) of the shared core, in the order of the shared core.
static StringSubset admin_minimal_names(const ParsedData& data, const std::vector<uint32_t>& kept,
                                        const std::vector<uint32_t>& landmarks) {
    const std::vector<char>& core = data.strings_tiers[STR_TIER_CORE];
    const std::vector<uint32_t>& starts = data.strings_tier_starts[STR_TIER_CORE];
    std::vector<std::atomic<uint64_t>> used(starts.size() / 64 + 1);
    auto use = [&](uint32_t name) {
        if (name == NO_DATA) return;
        if (name >= starts.size())
            throw std::logic_error("admin-minimal names string " + std::to_string(name) + " outside the core strings (" +
                                   std::to_string(starts.size()) + " strings)");
        mark_bit(used, name);
    };
    parallel_for(kept.size(), [&](size_t b, size_t e, unsigned) {
        for (size_t k = b; k < e; k++) {
            use(data.admin_polygons[kept[k]].name_id);
            use(data.admin_polygons[kept[k]].own_name_id);
        }
    });
    parallel_for(data.place_nodes.size(), [&](size_t b, size_t e, unsigned) {
        for (size_t i = b; i < e; i++)
            if (admin_minimal_keeps_place(data.place_nodes[i].place_type)) use(data.place_nodes[i].name_id);
    });
    parallel_for(landmarks.size(), [&](size_t b, size_t e, unsigned) {
        for (size_t k = b; k < e; k++) {
            const uint32_t name = data.poi_records[landmarks[k]].name_id;
            if (name != NO_DATA && name < starts.size()) use(name);
        }
    });
    return StringSubset(starts.size(), used, [&](uint32_t rank) { return core.data() + starts[rank]; });
}

// Holds the nodes' keys and order and the three files until they are written:
// write_schedule.h's kPlaceWriterTimes counts them.
std::vector<uint32_t> place_file_order(const std::vector<PlaceNode>& nodes, std::vector<uint32_t>& keys, IndexMode mode) {
    keys.assign(nodes.size(), NO_DATA);
    std::vector<uint32_t> order;
    order.reserve(nodes.size());
    for (size_t i = 0; i < nodes.size(); i++) {
        if (!place_files::is_visible(nodes[i]) || !mode_keeps_place(mode, nodes[i].place_type)) continue;
        keys[i] = place_files::cell_key(
            S2CellId(S2LatLng::FromDegrees(nodes[i].lat, nodes[i].lng)).parent(kAdminCellLevel).id());
        order.push_back(static_cast<uint32_t>(i));
    }
    std::stable_sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) { return keys[a] < keys[b]; });
    for (size_t i = 0; i < nodes.size(); i++)
        if (!place_files::is_visible(nodes[i])) order.push_back(static_cast<uint32_t>(i));
    return order;
}

static void write_place_files(const std::string& dir, const std::vector<PlaceNode>& nodes,
                              const std::function<uint32_t(uint32_t)>& polygon_name, uint8_t grid_k,
                              const std::vector<uint32_t>& order, const std::vector<uint32_t>& keys) {
    place_files::MemoryEncoder enc(grid_k);
    for (const uint32_t i : order) {
        // A hidden node's row holds no rank, and a label of its polygon's name takes it from the
        // polygon's record.
        PlaceNode node = nodes[i];
        if (!place_files::is_visible(node)) {
            node.rank_address = 0;
            if (node.parent_poly_id != NO_DATA && node.name_id == polygon_name(node.parent_poly_id)) node.name_id = NO_DATA;
        }
        enc.add({node, keys[i]});
    }
    const place_files::Files files = enc.finish();
    auto write = [&](const char* name, const std::vector<uint8_t>& v) {
        write_binary_file(dir + "/" + name, reinterpret_cast<const char*>(v.data()), v.size());
    };
    write(place_files::CELLS_FILE, files.cells);
    write(place_files::NODES_FILE, files.nodes);
    write(place_files::HIDDEN_FILE, files.hidden);
}

void write_place_files(const std::string& dir, const std::vector<PlaceNode>& nodes,
                       const std::function<uint32_t(uint32_t)>& polygon_name, IndexMode mode) {
    std::vector<uint32_t> keys;
    const auto order = place_file_order(nodes, keys, mode);
    write_place_files(dir, nodes, polygon_name, place_files::GRID_K, order, keys);
}

namespace {

// A dir's records over `slots`: polygon i at slot slots.slot_of[i] (none at
// NO_DATA), named name(its shared name) and of the own name name(its shared
// own name), and a tombstone at every other slot.
template <class Name>
SlotRecords records_at(const ParsedData& data, const AdminMinimalSlots& slots, Name name) {
    SlotRecords out{std::vector<AdminPolygon>(slots.count, admin_polygon_tombstone()),
                    std::vector<uint32_t>(slots.count, NO_DATA)};
    for (size_t i = 0; i < data.admin_polygons.size(); i++) {
        const uint32_t slot = slots.slot_of[i];
        if (slot == NO_DATA) continue;
        out.at_slot[slot] = data.admin_polygons[i];
        out.at_slot[slot].name_id = name(data.admin_polygons[i].name_id);
        if (data.admin_polygons[i].own_name_id != NO_DATA)
            out.at_slot[slot].own_name_id = name(data.admin_polygons[i].own_name_id);
        out.polygon_of[slot] = static_cast<uint32_t>(i);
    }
    return out;
}

uint32_t shared_name(uint32_t name) { return name; }

// Writes the kept part of each part left out beside a dir's records (kAdminKeptPartsFile), in its
// slots: the parts of a boundary share its admin_boundary_id, 0 for a polygon of no stable id.
void write_kept_parts(const std::string& dir, const ParsedData& data, const SlotRecords& records) {
    const bool ids = data.admin_osm_ids.size() == data.admin_polygons.size();
    const std::vector<uint32_t> kept = kept_parts(
        records.at_slot.size(),
        [&](uint32_t slot) {
            const uint32_t p = records.polygon_of[slot];
            return ids && p != NO_DATA ? admin_boundary_id(data.admin_osm_ids[p]) : uint64_t(0);
        },
        [&](uint32_t slot) { return (records.at_slot[slot].flags & ADMIN_FLAG_SECONDARY_PART) != 0; });
    write_side_file(dir, kAdminKeptPartsFile, kept, "admin_polygons.bin", kept.size());
}

// The minimal set's tier, which admin-minimal holds.
size_t minimal_tier() {
    for (size_t t = 0; t < kArcTierCount; t++)
        if (kArcTiers[t].set == ArcSet::Minimal) return t;
    throw std::logic_error("no tier of the minimal set");
}

// One admin-minimal dir: the minimal set's polygons at their slots with
// their ring blocks and its arcs, the place nodes it keeps with parents in
// those slots, the admin cell index over them, and its core strings. Its
// layout is `strings.bases` with its tag tiers after them, the POI one
// `poi_tags` strings long (its landmarks', admin-minimal/poi/): returned.
std::array<uint32_t, STR_TIER_COUNT + 1> write_admin_minimal_dir(const ParsedData& data, const std::string& dir,
                                                                 const AdminMinimalSlots& slots,
                                                                 const AdminMinimalStrings& strings, size_t poi_tags) {
    const AdminArcBlocks& arcs = data.admin_arcs;
    const size_t t = minimal_tier();
    const SlotRecords records = records_at(data, slots, [&](uint32_t name) { return strings.name(name); });
    const size_t ring_bytes = write_ring_files(dir, arcs, t, records.at_slot, records.polygon_of);
    write_kept_parts(dir, data, records);
    write_arc_files(dir, arcs.set(ArcSet::Minimal), arcs.tiers[t]);

    // Parents in this dir's slots (NO_DATA when the parent polygon isn't
    // kept), like every other id here; a node whose claimant isn't kept is
    // shown.
    std::vector<PlaceNode> places;
    places.reserve(data.place_nodes.size());
    std::vector<uint32_t> source;
    for (uint32_t i = 0; i < data.place_nodes.size(); ++i) {
        const PlaceNode& node = data.place_nodes[i];
        if (!admin_minimal_keeps_place(node.place_type)) continue;
        PlaceNode pn = node;
        remap_place_parent_unhiding_orphans(pn, slots.slot_of);
        pn.name_id = strings.name(pn.name_id);
        places.push_back(pn);
        source.push_back(i);
    }
    // Admins and places share a first-use tag dictionary. Keep its order across a
    // cell crossing and permute only the place references to follow the encoded rows.
    std::vector<uint32_t> keys;
    const auto dictionary_order = place_file_order(places, keys);
    for (auto& pn : places) {
        if (!place_files::is_visible(pn)) continue;
        pn.lat = place_files::snap_cities_coordinate(pn.lat);
        pn.lng = place_files::snap_cities_coordinate(pn.lng);
    }
    const auto order = place_file_order(places, keys);
    write_place_files(dir, places,
                      [&](uint32_t slot) { return slot < records.at_slot.size() ? records.at_slot[slot].name_id : NO_DATA; },
                      place_files::CITIES_GRID_K, order, keys);

    // Its admin cell index (compute_admin_index_cells), in its slots, each
    // id's INTERIOR_FLAG kept.
    std::vector<CellItemPair> cells = parallel_collect<CellItemPair>(data.admin_minimal_index_cells.size(),
        [&](size_t k, std::vector<CellItemPair>& out) {
            const CellItemPair& p = data.admin_minimal_index_cells[k];
            const uint32_t id = p.item_id & ID_MASK;
            const uint32_t slot = id < slots.slot_of.size() ? slots.slot_of[id] : NO_DATA;
            if (slot != NO_DATA) out.push_back({p.cell_id, slot | (p.item_id & INTERIOR_FLAG)});
        });
    // Own slots renumber the ids: each cell's back in canonical order (the
    // shared slots keep it). Its lists name each parent's polygons by their
    // place in its dictionary (cell_pairs::ADMIN_DICT); the island and
    // Antarctic copies' don't, which it would grow.
    parallel_sort(cells.begin(), cells.end(), cell_item_less);
    write_cell_index_sorted(dir + "/admin_cells.bin", dir + "/admin_entries.bin", cell_pairs::ADMIN_DICT, cells);

    string_files::write_file(dir + "/" + STR_TIER_FILENAMES[0], strings.core.data(), strings.core.size());
    auto place = [&](size_t i) { return source[order[i]]; };
    const auto dictionary_place = [&](size_t i) { return source[dictionary_order[i]]; };
    const auto admin = [&](size_t i) { return records.polygon_of[i]; };
    auto tags = search_files::core(data, places.size(), dictionary_place, slots.count, admin);
    auto en = search_files::core<tag_bundles::Use::CoreEn>(data, places.size(), dictionary_place, slots.count, admin);
    std::vector<uint32_t> ranks(places.size());
    for (auto* tier : {&tags, &en}) {
        for (size_t i = 0; i < places.size(); ++i) ranks[dictionary_order[i]] = tier->ranks[i];
        for (size_t i = 0; i < places.size(); ++i) tier->ranks[i] = ranks[order[i]];
    }
    auto bases = strings.bases;
    bases[STR_TIER_TAGS_POI] = search_files::tier_end(bases[STR_TIER_TAGS_CORE], tags.count());
    bases[STR_TIER_POI_EVERYTHING] = bases.back() = search_files::tier_end(bases[STR_TIER_TAGS_POI], poi_tags);
    search_files::write_core(search_files::names_dir(dir, ALL_NAMES_DIR), tags, places.size());
    search_files::write_core(search_files::names_dir(dir, EN_NAMES_DIR), en, places.size());
    if (data.search_tags->host) search_files::write_core_importance(data, dir, places.size(), place, slots.count, admin);
    if (data.search_tags->host) {
        std::vector<uint64_t> ids;
        for (size_t i = 0; i < order.size(); ++i) ids.push_back(search_files::object(data.place_osm_ids, place(i)));
        emit_strategy2_sidecar(dir + "/place_nodes.osm_ids", {}, ids);
    }
    write_strings_layout(dir, bases);
    // OpenStreetMap's data alone: admin-minimal holds no postcodes, neither
    // centroids nor the postcode grid and its postal cities.
    write_attribution(dir, ATTRIBUTION_OSM);

    size_t kept = 0;
    for (uint32_t p : records.polygon_of) kept += p != NO_DATA;
    std::cerr << "  " << dir_label(dir) << ": " << kept << " polygons in " << slots.count << " slots (of "
              << data.admin_polygons.size() << "), " << ring_bytes << " ring bytes, "
              << arcs.tiers[t].bytes.size() << " arc bytes, " << places.size() << " place nodes (of "
              << data.place_nodes.size() << "), " << count_cells(cells) << " cells (of "
              << count_cells(data.admin_index_cells) << "), " << strings.core.size() << " bytes of core strings"
              << std::endl;
    return bases;
}

}  // namespace

size_t count_poi_features(const ParsedData& data, const std::vector<uint32_t>& rows) {
    std::vector<uint64_t> objects;
    objects.reserve(rows.size());
    for (const uint32_t row : rows) {
        if (!data.poi_sidecar_blob.empty() && gc::id_alloc::is_tombstone(data.poi_sidecar_blob[row])) continue;
        // All outer rings of a relation have the same object key. Node and way IDs keep their type.
        objects.push_back(tag_bundles::key_of(data.poi_osm_ids.at(row)));
    }
    std::sort(objects.begin(), objects.end());
    return std::unique(objects.begin(), objects.end()) - objects.begin();
}

size_t write_admin_minimal(const ParsedData& data, const std::string& region_dir, const std::string& region_prev) {
    require_arcs_in_step(data);
    const std::vector<uint32_t> kept = polygons_holding(data, ArcSet::Minimal);

    const std::string own_dir = region_dir + "/admin-minimal";
    ensure_dir(own_dir);
    // Its landmarks (admin-minimal/poi/) name strings of its own core and of
    // a POI tier right after it, both in one layout, which the two dirs
    // write alike: a client holds both dirs' files in one dataset.
    const CitiesLandmarks landmarks = cities_landmarks(data);
    const StringSubset names = admin_minimal_names(data, kept, landmarks.rows);
    auto layout = core_only_strings_layout(names.count());
    for (size_t t = STR_TIER_POI + 1; t <= STR_TIER_COUNT; t++)
        layout[t] = search_files::tier_end(layout[STR_TIER_POI], landmarks.poi_names.count());
    const AdminMinimalSlots slots = own_admin_minimal_slots(data, kept, region_prev, own_dir);
    layout = write_admin_minimal_dir(data, own_dir, slots, {names.bytes(), layout, names}, landmarks.tags.count());
    std::cerr << write_cities_landmarks_dir(data, own_dir + "/poi", landmarks, slots.slot_of,
                                            [&](uint32_t name) { return names.rank_of(name); }, layout)
              << std::endl;
    gc::id_alloc::IdAllocator::write_sidecar(arc_sidecar_path(region_dir, ArcSet::Minimal),
                                             data.admin_arcs.set(ArcSet::Minimal).sidecar);
    write_arc_fallback_sidecar(arc_fallback_sidecar_path(region_dir, ArcSet::Minimal), data.admin_arcs.set(ArcSet::Minimal));
    return count_poi_features(data, landmarks.rows);
}

void write_admin_tiers(const ParsedData& data, const std::string& region_dir) {
    require_arcs_in_step(data);
    const AdminArcBlocks& arcs = data.admin_arcs;
    std::ostringstream summary;
    // The records in the shared slots, a copy of every polygon, gone once
    // the tiers' records and rings are written. Each tier's ring blocks box
    // its own vertices, so each dir has its own rings and ring offsets.
    {
        const SlotRecords shared =
            records_at(data, shared_admin_minimal_slots(data, polygons_holding(data, ArcSet::Full)), shared_name);
        summary << "  Boundary tiers of " << region_dir << ": " << shared.at_slot.size() << " slots;";
        for (size_t t = 0; t < kArcTierCount; t++) {
            if (kArcTiers[t].set != ArcSet::Full) continue;
            const std::string dir = region_dir + "/" + kArcTiers[t].dir;
            ensure_dir(dir);
            const size_t ring_bytes = write_ring_files(dir, arcs, t, shared.at_slot, shared.polygon_of);
            write_kept_parts(dir, data, shared);
            write_arc_files(dir, arcs.set(ArcSet::Full), arcs.tiers[t]);
            summary << " " << kArcTiers[t].dir << " " << ring_bytes << " ring bytes, " << arcs.tiers[t].bytes.size()
                    << " arc bytes;";
        }
    }

    // The next build's slots (apply_strategy2_admins, the arc stage) beside
    // the exact tier. data.admin_osm_ids is already packed (ObjectType<<56 |
    // stable56) — OSM_RELATION for relation rings, OSM_WAY for closed ways —
    // so the fallback passes it straight through. A bare 0 is the legacy "no
    // stable id" sentinel → emit as a SYNTHETIC slot.
    std::vector<uint64_t> packed_fallback;
    if (data.admin_sidecar_blob.empty() && !data.admin_osm_ids.empty()) {
        packed_fallback.resize(data.admin_osm_ids.size());
        for (size_t i = 0; i < data.admin_osm_ids.size(); i++)
            packed_fallback[i] = data.admin_osm_ids[i] != 0
                ? data.admin_osm_ids[i]
                : (static_cast<uint64_t>(gc::id_alloc::ObjectType::SYNTHETIC) << 56);
    }
    if (data.search_tags->host)
        emit_strategy2_sidecar(region_dir + "/quality/simplified/admin_polygons.osm_ids", data.admin_sidecar_blob, packed_fallback);
    emit_strategy2_sidecar(admin_sidecar_path(region_dir), data.admin_sidecar_blob, packed_fallback);
    gc::id_alloc::IdAllocator::write_sidecar(arc_sidecar_path(region_dir, ArcSet::Full), arcs.set(ArcSet::Full).sidecar);
    write_arc_fallback_sidecar(arc_fallback_sidecar_path(region_dir, ArcSet::Full), arcs.set(ArcSet::Full));
    std::cerr << summary.str() << std::endl;
}

void write_exact_admin_geometry(const ParsedData& data, const std::string& dir) {
    require_arcs_in_step(data);
    const AdminArcBlocks& arcs = data.admin_arcs;
    const size_t t = exact_tier_index();
    ensure_dir(dir);
    // The records in the shared slots, as write_admin_tiers lays them out.
    const SlotRecords shared =
        records_at(data, shared_admin_minimal_slots(data, polygons_holding(data, ArcSet::Full)), shared_name);
    const size_t ring_bytes = write_ring_files(dir, arcs, t, shared.at_slot, shared.polygon_of);
    write_kept_parts(dir, data, shared);
    write_arc_files(dir, arcs.set(ArcSet::Full), arcs.tiers[t]);
    std::cerr << "  Exact admin geometry in " << dir << ": " << shared.at_slot.size() << " slots, " << ring_bytes
              << " ring bytes, " << arcs.tiers[t].bytes.size() << " arc bytes" << std::endl;
}
