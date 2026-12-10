#include "continent_filter.h"
#include "admin_cover.h"
#include "continent_boundaries.h"
#include "object_parts.h"
#include "parsed_data.h"
#include "parallel.h"
#include "ranked_bits.h"
#include "s2_helpers.h"
#include "string_subset.h"
#include "subset_copy.h"
#include "water_layer.h"

#include <algorithm>
#include <atomic>
#include <cstring>
#include <functional>
#include <iterator>
#include <future>
#include <optional>
#include <stdexcept>
#include <unordered_map>

#include <s2/s2cell_id.h>
#include <s2/s2latlng.h>

// Workers per sorted-pair pass: the record classes' passes run at once.
static unsigned pair_pass_threads() {
    return std::max(1u, parallel_threads() / 4);
}

const ContinentBBox kContinents[] = {
    {"africa",            -35.0,  37.5,  -25.0,  55.0},
    {"asia",              -12.0,  82.0,   25.0, 180.0},
    {"europe",             35.0,  72.0,  -25.0,  45.0},
    {"north-america",       7.0,  84.0, -170.0, -50.0},
    {"south-america",     -56.0,  13.0,  -82.0, -34.0},
    {"oceania",           -50.0,   0.0,  110.0, 180.0},
    {"central-america",     7.0,  23.5, -120.0, -57.0},
    {"antarctica",        -90.0, -60.0, -180.0, 180.0},
};

const size_t kContinentCount = sizeof(kContinents) / sizeof(kContinents[0]);

static bool cell_in_bbox(uint64_t cell_id, const ContinentBBox& bbox) {
    S2CellId cell(cell_id);
    S2LatLng center = cell.ToLatLng();
    double lat = center.lat().degrees();
    double lng = center.lng().degrees();
    return lat >= bbox.min_lat && lat <= bbox.max_lat &&
           lng >= bbox.min_lng && lng <= bbox.max_lng;
}

// Cell membership test used for the admin cell maps: polygon-based when a
// boundary polygon is available (same semantics as precompute_masks for the
// record classes), hand-written bbox fallback otherwise. The bbox-only test
// dropped admin data for zones the bboxes miss but the Geofabrik polygons
// cover (Guam, Adak, the Azores, island territories).
bool cell_in_continent(uint64_t cell_id, const ContinentBBox& bbox, const PolygonIndex* polygon) {
    if (!polygon) return cell_in_bbox(cell_id, bbox);
    S2CellId cell(cell_id);
    S2LatLng center = cell.ToLatLng();
    return polygon->contains(center.lat().degrees(), center.lng().degrees());
}

// Frees planet arrays a consuming split is done with.
template <class T>
static void release(std::vector<T>& v) {
    free_beside(std::move(v));
    v = {};
}

template <class K, class V>
static void release(std::unordered_map<K, V>& m) {
    std::unordered_map<K, V>().swap(m);
}

ParsedData filter_by_bbox_masked(ParsedData& full, const ContinentBBox& bbox,
    uint8_t continent_bit,
    const std::vector<uint8_t>& way_masks,
    const std::vector<uint8_t>& addr_masks,
    const std::vector<uint8_t>& interp_masks,
    const std::vector<uint8_t>& poi_masks,
    const std::vector<uint8_t>& poi_simplified_masks,
    const std::vector<uint8_t>& place_masks,
    const std::vector<uint8_t>& water_masks,
    const std::vector<std::pair<double,double>>* boundary,
    PlanetRecords records) {

    ParsedData out;
    out.search_tags = full.search_tags;
    out.search_importance = full.search_importance;
    auto _ft = std::chrono::steady_clock::now();
    auto _fc = CpuTicks::now();
    const bool consume = records == PlanetRecords::Consume;
    auto drop = [&](auto&... planet_arrays) {
        if (consume) (release(planet_arrays), ...);
    };
    // The sidecars stay with the planet's own files, written by now.
    drop(full.way_sidecar_blob, full.admin_sidecar_blob, full.addr_sidecar_blob, full.poi_sidecar_blob,
         full.interp_sidecar_blob);
    std::optional<PolygonIndex> boundary_index;
    if (boundary) boundary_index.emplace(*boundary);
    const PolygonIndex* polygon = boundary ? &*boundary_index : nullptr;

    // Ids of the records with a cell pair in the continent, ascending.
    // INTERIOR_FLAG is stripped so flagged items (e.g. POIs) are captured —
    // the flag is re-applied during sorted-pair remap below.
    auto filter_sorted_masked = [&](const std::vector<CellItemPair>& sorted,
                                     const std::vector<uint8_t>& masks,
                                     uint32_t max_id) {
        if (sorted.empty() || max_id == 0) return std::vector<uint32_t>();

        const unsigned threads = pair_pass_threads();
        std::vector<std::atomic<uint64_t>> used(max_id / 64 + 1);
        parallel_for(sorted.size(), [&](size_t begin, size_t end, unsigned) {
            for (size_t i = begin; i < end; i++) {
                if (!(masks[i] & continent_bit)) continue;
                uint32_t id = sorted[i].item_id & ID_MASK;
                if (id < max_id) mark_bit(used, id);
            }
        }, threads);
        return RankedBits(max_id, used, threads).ones(threads);
    };

    // The cells of a reader's admin cell index (admin_index_cells) the
    // continent keeps: every cell a query routed here reads
    // (admin_cell_routed), its own cells and the ring of cells around them.
    // kept[c] is 0, or 1 for a cell of the continent, 2 for one around it.
    struct IndexCells {
        std::vector<size_t> starts;  // each cell's first pair
        std::vector<uint8_t> kept;
        size_t end(const std::vector<CellItemPair>& pairs, size_t c) const {
            return c + 1 < starts.size() ? starts[c + 1] : pairs.size();
        }
    };
    const std::function<bool(uint64_t)> holds = [&](uint64_t c) { return cell_in_continent(c, bbox, polygon); };
    auto routed_cells = [&](const std::vector<CellItemPair>& pairs) {
        IndexCells r;
        r.starts = parallel_filter<size_t>(pairs.size(), [&](size_t i) {
            return i == 0 || pairs[i].cell_id != pairs[i - 1].cell_id;
        });
        r.kept.assign(r.starts.size(), 0);
        parallel_for(r.starts.size(), [&](size_t begin, size_t end, unsigned) {
            for (size_t c = begin; c < end; c++) {
                const uint64_t cell = pairs[r.starts[c]].cell_id;
                r.kept[c] = holds(cell) ? 1 : admin_cell_routed(cell, holds) ? 2 : 0;
            }
        });
        return r;
    };

    // The ids of the polygons the continent's cells of the admin cell
    // indexes list, ascending: the full set's index is the builder's own too,
    // so these hold every polygon a link in the continent names.
    IndexCells index_cells, minimal_index_cells;
    auto filter_admin_cells = [&] {
        const size_t polygons = full.admin_polygons.size();
        std::vector<std::atomic<uint64_t>> used(polygons / 64 + 1);
        index_cells = routed_cells(full.admin_index_cells);
        minimal_index_cells = routed_cells(full.admin_minimal_index_cells);
        auto mark_index = [&](const std::vector<CellItemPair>& pairs, const IndexCells& cells) {
            parallel_for(cells.starts.size(), [&](size_t begin, size_t end, unsigned) {
                for (size_t c = begin; c < end; c++) {
                    if (!cells.kept[c]) continue;
                    for (size_t i = cells.starts[c]; i < cells.end(pairs, c); i++) {
                        if ((pairs[i].item_id & ID_MASK) >= polygons) throw std::out_of_range("admin index entry past the polygons");
                        mark_bit(used, pairs[i].item_id & ID_MASK);
                    }
                }
            });
        };
        mark_index(full.admin_index_cells, index_cells);
        mark_index(full.admin_minimal_index_cells, minimal_index_cells);
        return RankedBits(polygons, used).ones();
    };

    const uint32_t max_way_id = static_cast<uint32_t>(full.ways.size());
    const uint32_t max_addr_id = static_cast<uint32_t>(full.addr_points.size());
    const uint32_t max_interp_id = static_cast<uint32_t>(full.interp_ways.size());
    const uint32_t max_poi_id = static_cast<uint32_t>(full.poi_records.size());
    const uint32_t max_place_id = static_cast<uint32_t>(full.place_nodes.size());

    auto f_ways    = std::async(std::launch::async, [&]{ return filter_sorted_masked(full.sorted_way_cells,    way_masks,    max_way_id); });
    auto f_addrs   = std::async(std::launch::async, [&]{ return filter_sorted_masked(full.sorted_addr_cells,   addr_masks,   max_addr_id); });
    auto f_interps = std::async(std::launch::async, [&]{ return filter_sorted_masked(full.sorted_interp_cells, interp_masks, max_interp_id); });
    // A POI is the continent's when either of its outlines has a cell here:
    // a simplified outline can reach cells its exact one does not.
    auto f_pois    = std::async(std::launch::async, [&]{
        auto exact = filter_sorted_masked(full.sorted_poi_cells, poi_masks, max_poi_id);
        auto simplified = filter_sorted_masked(full.sorted_poi_simplified_cells, poi_simplified_masks, max_poi_id);
        std::vector<uint32_t> ids;
        ids.reserve(exact.size() + simplified.size());
        std::set_union(exact.begin(), exact.end(), simplified.begin(), simplified.end(), std::back_inserter(ids));
        return ids;
    });
    auto f_places  = std::async(std::launch::async, [&]{ return filter_sorted_masked(full.sorted_place_cells,  place_masks,  max_place_id); });
    auto f_admin   = std::async(std::launch::async, filter_admin_cells);

    auto used_way_ids    = f_ways.get();
    auto used_addr_ids   = f_addrs.get();
    auto used_interp_ids = f_interps.get();
    auto used_poi_ids    = f_pois.get();
    auto used_place_ids  = f_places.get();
    auto used_admin_ids  = f_admin.get();
    log_phase(("      " + std::string(bbox.name) + " filter: ID collection (masked)").c_str(), _ft, _fc);

    // Planet id -> continent id, NO_DATA for records the continent drops.
    std::vector<uint32_t> way_remap, addr_remap, interp_remap, admin_remap, poi_remap, place_remap;
    auto remap_id = [](const std::vector<uint32_t>& remap, uint32_t id) {
        return id < remap.size() ? remap[id] : NO_DATA;
    };

    // Ways — with coordinate-level polygon refinement if provided.
    // Strategy-2: also forward osm_ids (parallel to ways) so the
    // continent's IdAllocator pass can run with stable identity.
    auto copy_ways = [&]() {
        way_remap = copy_subset(used_way_ids, full.ways, full.street_nodes,
            [&](uint32_t id) {
                const auto& w = full.ways[id];
                if (!polygon || w.node_count == 0) return true;
                for (uint16_t n = 0; n < w.node_count; n++) {
                    const auto& nd = full.street_nodes[w.node_offset + n];
                    if (polygon->contains(nd.lat, nd.lng)) return true;
                }
                return false;
            },
            [&](uint32_t id) { return CoordRun{full.ways[id].node_offset, full.ways[id].node_count}; },
            [](WayHeader& w, uint32_t offset, uint32_t) { w.node_offset = offset; },
            out.ways, out.street_nodes);
        out.way_osm_ids = subset_osm_ids(used_way_ids, way_remap, out.ways.size(), full.way_osm_ids);
        drop(full.ways, full.street_nodes, full.way_osm_ids);
    };

    // Addrs — coord polygon refinement.  Also carries through the
    // addr_vertices buffer for addr_points with building footprints,
    // remapping vertex_offset to the new buffer.  Without this, the
    // continent's data.addr_vertices stays empty and any polygon-aware
    // downstream consumer (e.g. record_files_io.h's address writer)
    // crashes on out-of-bounds access.
    auto copy_addrs = [&]() {
        addr_remap = copy_subset(used_addr_ids, full.addr_points, full.addr_vertices,
            [&](uint32_t id) {
                const auto& a = full.addr_points[id];
                return !polygon || polygon->contains(a.lat, a.lng);
            },
            [&](uint32_t id) {
                const auto& a = full.addr_points[id];
                bool footprint = a.vertex_count > 0 && a.vertex_offset != NO_DATA
                    && (size_t)a.vertex_offset + a.vertex_count <= full.addr_vertices.size();
                return footprint ? CoordRun{a.vertex_offset, a.vertex_count} : CoordRun{0, 0};
            },
            [](AddrPoint& a, uint32_t offset, uint32_t count) {
                a.vertex_offset = count > 0 ? offset : NO_DATA;
                a.vertex_count = count;
            },
            out.addr_points, out.addr_vertices);
        out.addr_osm_ids = subset_osm_ids(used_addr_ids, addr_remap, out.addr_points.size(), full.addr_osm_ids);
        drop(full.addr_points, full.addr_vertices, full.addr_osm_ids);
    };

    // Interps
    auto copy_interps = [&]() {
        interp_remap = copy_subset(used_interp_ids, full.interp_ways, full.interp_nodes,
            [](uint32_t) { return true; },
            [&](uint32_t id) { return CoordRun{full.interp_ways[id].node_offset, full.interp_ways[id].node_count}; },
            [](InterpWay& iw, uint32_t offset, uint32_t) { iw.node_offset = offset; },
            out.interp_ways, out.interp_nodes);
        out.interp_osm_ids = subset_osm_ids(used_interp_ids, interp_remap, out.interp_ways.size(), full.interp_osm_ids);
        drop(full.interp_ways, full.interp_nodes, full.interp_osm_ids);
    };

    // Admin: the records, with their arcs (the planet's are gone once it is
    // split).
    auto copy_admins = [&]() {
        const std::vector<NodeCoord> no_coords;
        std::vector<NodeCoord> unused;
        admin_remap = copy_subset(used_admin_ids, full.admin_polygons, no_coords, [](uint32_t) { return true; },
            [](uint32_t) { return CoordRun{0, 0}; }, [](AdminPolygon&, uint32_t, uint32_t) {}, out.admin_polygons,
            unused);
        out.admin_osm_ids = subset_osm_ids(used_admin_ids, admin_remap, out.admin_polygons.size(), full.admin_osm_ids);
        keep_one_part_of_each(out.admin_polygons, out.admin_osm_ids);
        out.admin_planet_ids = used_admin_ids;  // every one is kept
        if (!full.admin_arcs.polygons.empty()) out.admin_arcs = subset_admin_arcs(full.admin_arcs, used_admin_ids, 0);
        if (consume) full.admin_arcs = {};
        drop(full.admin_polygons, full.admin_osm_ids);
    };

    // Water: the polygons the continent's cells of the water cell index list,
    // or the ring of cells around them (its bit of water_masks), whole, with
    // their arcs.
    auto copy_water = [&]() {
        if (water_masks.size() != full.water.cells.size())
            throw std::logic_error("water continent masks out of step with the water cells");
        out.water = water::subset_layer(full.water, water_masks, continent_bit);
        if (consume) full.water = water::Layer();
    };

    // POIs — coord polygon refinement, preserve vertex arrays for polygon POIs
    // (each record's exact outline and its simplified one after it). A point
    // POI's vertex_offset also moves to the current end of the vertex array,
    // as it always has.
    auto copy_pois = [&]() {
        poi_remap = copy_subset(used_poi_ids, full.poi_records, full.poi_vertices,
            [&](uint32_t id) {
                const auto& p = full.poi_records[id];
                return !polygon || polygon->contains(p.lat, p.lng);
            },
            [&](uint32_t id) {
                const auto& p = full.poi_records[id];
                return p.vertex_count > 0 && p.vertex_offset != NO_DATA
                           ? CoordRun{p.vertex_offset, p.vertex_count + full.poi_simplified_count(id)}
                           : CoordRun{0, 0};
            },
            [](PoiRecord& p, uint32_t offset, uint32_t) { p.vertex_offset = offset; },
            out.poi_records, out.poi_vertices);
        out.poi_osm_ids = subset_osm_ids(used_poi_ids, poi_remap, out.poi_records.size(), full.poi_osm_ids);
        if (!full.poi_water_importance.empty())
            out.poi_water_importance =
                subset_osm_ids(used_poi_ids, poi_remap, out.poi_records.size(), full.poi_water_importance);
        if (!full.poi_simplified_counts.empty())
            out.poi_simplified_counts =
                subset_osm_ids(used_poi_ids, poi_remap, out.poi_records.size(), full.poi_simplified_counts);
        // The planet's Cities landmarks the continent holds (the planet's top
        // ones inside it, not a pick of its own).
        if (!full.poi_cities.empty())
            out.poi_cities = subset_osm_ids(used_poi_ids, poi_remap, out.poi_records.size(), full.poi_cities);
        drop(full.poi_records, full.poi_vertices, full.poi_osm_ids, full.poi_water_importance,
             full.poi_simplified_counts, full.poi_cities);
    };

    // Place nodes — parent_poly_id remapped in a second pass below, after
    // admin_remap is ready. Keeps the async pipeline free of dependencies.
    auto copy_places = [&]() {
        const std::vector<NodeCoord> no_coords;
        std::vector<NodeCoord> unused;
        place_remap = copy_subset(used_place_ids, full.place_nodes, no_coords,
            [&](uint32_t id) {
                const auto& pn = full.place_nodes[id];
                return !polygon || polygon->contains(pn.lat, pn.lng);
            },
            [](uint32_t) { return CoordRun{0, 0}; },
            [](PlaceNode&, uint32_t, uint32_t) {},
            out.place_nodes, unused);
        out.place_osm_ids = subset_osm_ids(used_place_ids, place_remap, out.place_nodes.size(), full.place_osm_ids);
        drop(full.place_nodes, full.place_osm_ids);
    };

    if (consume) {
        // One kind at a time, each freed as soon as copied, the ones the
        // continent keeps most of last: the planet shrinks before the big
        // copies grow.
        copy_interps();
        copy_admins();
        copy_water();
        copy_places();
        copy_ways();
        copy_pois();
        copy_addrs();
    } else {
        std::future<void> copies[] = {
            std::async(std::launch::async, copy_ways), std::async(std::launch::async, copy_addrs),
            std::async(std::launch::async, copy_interps), std::async(std::launch::async, copy_admins),
            std::async(std::launch::async, copy_pois), std::async(std::launch::async, copy_places),
            std::async(std::launch::async, copy_water)};
        for (auto& f : copies) f.get();
    }
    log_phase(("      " + std::string(bbox.name) + " filter: data remap (masked)").c_str(), _ft, _fc);

    // --- Project parent chains through admin_remap ---
    // way_parent_ids: parallel to full.ways, values are old admin_poly_ids
    if (!full.way_parent_ids.empty()) {
        out.way_parent_ids.assign(out.ways.size(), NO_DATA);
        parallel_each(used_way_ids, [&](uint32_t old_wid) {
            uint32_t new_wid = way_remap[old_wid];
            if (new_wid == NO_DATA || old_wid >= full.way_parent_ids.size()) return;
            uint32_t old_parent = full.way_parent_ids[old_wid];
            if (old_parent == NO_DATA) return;
            out.way_parent_ids[new_wid] = remap_id(admin_remap, old_parent);
        });
    }

    // admin_parent_ids: parallel to full.admin_polygons, values are old admin_poly_ids
    if (!full.admin_parent_ids.empty()) {
        out.admin_parent_ids.assign(out.admin_polygons.size(), NO_DATA);
        for (uint32_t old_pid : used_admin_ids) {
            uint32_t new_pid = admin_remap[old_pid];
            if (old_pid >= full.admin_parent_ids.size()) continue;
            uint32_t old_parent = full.admin_parent_ids[old_pid];
            if (old_parent == NO_DATA) continue;
            out.admin_parent_ids[new_pid] = remap_id(admin_remap, old_parent);
        }
    }

    // Foreign ids copied from the planet records still point into the
    // planet's id space. Project them into this continent's; a target
    // the continent split filtered out becomes NO_DATA (the server
    // treats a missing parent as unknown; a place node whose claiming
    // boundary is filtered out names none).
    auto project = [&](uint32_t& id, const std::vector<uint32_t>& remap) { id = remap_id(remap, id); };
    parallel_each(out.place_nodes, [&](PlaceNode& pn) { remap_place_parent(pn, admin_remap); });
    parallel_each(out.poi_records, [&](PoiRecord& pr) { project(pr.parent_poly_id, admin_remap); });
    // Street-won housenumber refinement matches addr points to the
    // winning way by this id.
    parallel_each(out.addr_points, [&](AddrPoint& ap) { project(ap.parent_way_id, way_remap); });

    // --- Project postcode-id parallel arrays ---
    // Values are string ids of the planet's tiers — remapped during string
    // compaction below.
    if (!full.way_postcode_ids.empty()) {
        out.way_postcode_ids.assign(out.ways.size(), NO_DATA);
        parallel_each(used_way_ids, [&](uint32_t old_wid) {
            uint32_t new_wid = way_remap[old_wid];
            if (new_wid == NO_DATA || old_wid >= full.way_postcode_ids.size()) return;
            out.way_postcode_ids[new_wid] = full.way_postcode_ids[old_wid];
        });
    }
    if (!full.interp_postcode_ids.empty()) {
        out.interp_postcode_ids.assign(out.interp_ways.size(), NO_DATA);
        bool any_zip = false;
        for (uint32_t old_iid : used_interp_ids) {
            uint32_t new_iid = interp_remap[old_iid];
            if (old_iid >= full.interp_postcode_ids.size()) continue;
            out.interp_postcode_ids[new_iid] = full.interp_postcode_ids[old_iid];
            if (out.interp_postcode_ids[new_iid] != NO_DATA) any_zip = true;
        }
        // Continents outside TIGER coverage would otherwise ship (and patch,
        // forever) a pure-NO_DATA file that can never produce a postcode.
        if (!any_zip) out.interp_postcode_ids.clear();
    }
    if (!full.addr_postcode_ids.empty()) {
        out.addr_postcode_ids.assign(out.addr_points.size(), NO_DATA);
        parallel_each(used_addr_ids, [&](uint32_t old_aid) {
            uint32_t new_aid = addr_remap[old_aid];
            if (new_aid == NO_DATA || old_aid >= full.addr_postcode_ids.size()) return;
            out.addr_postcode_ids[new_aid] = full.addr_postcode_ids[old_aid];
        });
    }
    if (!full.addr_city_ids.empty()) {
        out.addr_city_ids.assign(out.addr_points.size(), NO_DATA);
        parallel_each(used_addr_ids, [&](uint32_t old_aid) {
            uint32_t new_aid = addr_remap[old_aid];
            if (new_aid == NO_DATA || old_aid >= full.addr_city_ids.size()) return;
            out.addr_city_ids[new_aid] = full.addr_city_ids[old_aid];
        });
    }

    // --- Copy postcode_accum (spatially filtered) ---
    // External entries carry their country in the key, so without a spatial
    // filter every continent would ship the full global centroid set (~4.5M
    // entries). Filter by centroid; the string part of each key is an offset
    // in the FULL pool — remapped via string_remap below.
    {
        using Postcode = std::unordered_map<uint64_t, ParsedData::PostcodeAccum>::value_type;
        const auto& accum = full.postcode_accum;
        const auto inside = parallel_collect<const Postcode*>(accum.bucket_count(),
            [&](size_t b, std::vector<const Postcode*>& found) {
                for (auto it = accum.begin(b); it != accum.end(b); ++it) {
                    const auto& acc = it->second;
                    if (acc.count == 0) continue;
                    double alat = acc.lat(), alng = acc.lng();
                    bool in = polygon
                        ? polygon->contains(alat, alng)
                        : (alat >= bbox.min_lat && alat <= bbox.max_lat &&
                           alng >= bbox.min_lng && alng <= bbox.max_lng);
                    if (in) found.push_back(&*it);
                }
            });
        out.postcode_accum.reserve(inside.size());
        for (const Postcode* p : inside) out.postcode_accum.emplace(p->first, p->second);
    }

    // --- The postcode grid's file: the planet's runs a query routed here reads ---
    // (region_rows), at the admin cells the server routes queries by
    // (admin_cell_routed), so the continent answers as the planet does at
    // every point routed to it; none in place of the other runs.
    size_t grid_runs = 0;
    {
        std::unordered_map<uint64_t, bool> routed;
        const std::vector<postcode_grid::LogicalRow> rows = postcode_grid::region_rows(
            full.postcode_grid_rows, postcode_grid::GRID_LEVEL, kAdminCellLevel, [&](uint64_t cell) {
                const auto [at, fresh] = routed.try_emplace(cell, false);
                if (fresh) at->second = admin_cell_routed(cell, holds);
                return at->second;
            });
        grid_runs = rows.size();
        if (!rows.empty()) {
            out.postcode_grid_file = postcode_grid::encode_file(rows);
            out.postcode_grid_sources = full.postcode_grid_sources;
        }
        // The postal cities of the postcodes the continent's data answers
        // with, each the planet's row of it (region_rows): its runs', its
        // postal areas', the own postcode of each of its houses in a run of a
        // grid country, whose answers give that country's postcodes, and the
        // ZIP of each of its TIGER lines, the United States' wherever the line
        // runs (a line it keeps by a cell at its end may have its middle
        // outside). Its runs hold every cell a query routed here reads, so
        // each of its houses lies in one.
        if (!full.postal_city_rows.empty()) {
            using postcode_grid::GridCode;
            std::vector<GridCode> codes;
            for (const postcode_grid::LogicalRow& run : rows)
                if (run.country_code) codes.push_back({run.country_code, std::string(postcode_grid::code_of(run))});
            for (const AdminPolygon& area : out.admin_polygons) {
                if (area.admin_level != POSTAL_AREA_LEVEL || area.place_type_override == POSTAL_AREA_INVALID || area.name_id == NO_DATA ||
                    !postcode_grid::grid_country(area.country_code))
                    continue;
                if (auto code = postcode_grid::grid_postcode(area.country_code, full.get_string(area.name_id)))
                    codes.push_back({area.country_code, std::move(*code)});
            }
            // The country of the run whose cells hold the point, 0 for none.
            auto run_country = [&](double lat, double lng) -> uint16_t {
                const uint64_t cell = S2CellId(S2LatLng::FromDegrees(lat, lng)).parent(postcode_grid::GRID_LEVEL).id();
                const auto it = std::upper_bound(rows.begin(), rows.end(), cell,
                                                 [](uint64_t c, const postcode_grid::LogicalRow& r) { return c < r.cell; });
                return it == rows.begin() ? 0 : std::prev(it)->country_code;
            };
            const size_t n_addrs = std::min(out.addr_points.size(), out.addr_postcode_ids.size());
            const size_t n_lines = std::min(out.interp_ways.size(), out.interp_postcode_ids.size());
            const unsigned workers = parallel_threads();
            // country << 32 | postcode string, each once.
            std::vector<std::vector<uint64_t>> parts(workers);
            parallel_for(n_addrs + n_lines, [&](size_t begin, size_t end, unsigned w) {
                std::vector<uint64_t>& part = parts[w];
                for (size_t i = begin; i < end; i++) {
                    uint16_t country = 0;
                    uint32_t id = NO_DATA;
                    if (i < n_addrs) {
                        id = out.addr_postcode_ids[i];
                        if (id != NO_DATA) country = run_country(out.addr_points[i].lat, out.addr_points[i].lng);
                    } else {
                        if (out.interp_ways[i - n_addrs].interpolation & OSM_INTERPOLATION_FLAG) continue;
                        id = out.interp_postcode_ids[i - n_addrs];
                        country = pack_country_code('U', 'S');
                    }
                    if (country && id != NO_DATA) part.push_back(uint64_t(country) << 32 | id);
                }
                std::sort(part.begin(), part.end());
                part.erase(std::unique(part.begin(), part.end()), part.end());
            }, workers);
            std::vector<uint64_t> named;
            for (auto& part : parts) named.insert(named.end(), part.begin(), part.end()), std::vector<uint64_t>().swap(part);
            std::sort(named.begin(), named.end());
            named.erase(std::unique(named.begin(), named.end()), named.end());
            for (uint64_t v : named)
                if (auto code = postcode_grid::grid_postcode(uint16_t(v >> 32), full.get_string(uint32_t(v))))
                    codes.push_back({uint16_t(v >> 32), std::move(*code)});
            out.postal_city_rows = postal_cities::region_rows(full.postal_city_rows, codes);
            if (!out.postal_city_rows.empty()) {
                out.postal_cities_file = postal_cities::encode_file(out.postal_city_rows);
                out.postal_cities_sources = full.postal_cities_sources;
            }
        }
    }

    drop(full.way_parent_ids, full.admin_parent_ids, full.way_postcode_ids, full.interp_postcode_ids,
         full.addr_postcode_ids, full.addr_city_ids, full.postcode_accum, full.postcode_grid_rows,
         full.postal_city_rows);
    log_phase(("      " + std::string(bbox.name) + " filter: parent + postcode projection").c_str(), _ft, _fc);

    // --- Remap sorted cell arrays for all 5 types (preserving INTERIOR_FLAG) ---
    auto remap_sorted_masked = [&](const std::vector<CellItemPair>& sorted,
                                    const std::vector<uint8_t>& masks,
                                    const std::vector<uint32_t>& remap,
                                    std::vector<CellItemPair>& dst) {
        if (sorted.empty()) return;
        dst = parallel_collect<CellItemPair>(sorted.size(), [&](size_t i, std::vector<CellItemPair>& kept) {
            if (!(masks[i] & continent_bit)) return;
            uint32_t raw   = sorted[i].item_id & ID_MASK;
            uint32_t flags = sorted[i].item_id & INTERIOR_FLAG;
            uint32_t id = remap_id(remap, raw);
            if (id != NO_DATA) kept.push_back({sorted[i].cell_id, id | flags});
        }, pair_pass_threads());
    };

    // The reader's admin cell indexes cut to the cells they keep, with their
    // polygons' continent ids (the continent keeps every polygon they list).
    auto remap_index_cells = [&](const std::vector<CellItemPair>& planet, const IndexCells& cells,
                                 std::vector<CellItemPair>& kept, const char* name) {
        std::atomic<size_t> missing{0};
        kept = parallel_collect<CellItemPair>(cells.starts.size(), [&](size_t c, std::vector<CellItemPair>& found) {
            if (!cells.kept[c]) return;
            for (size_t i = cells.starts[c]; i < cells.end(planet, c); i++) {
                const uint32_t id = remap_id(admin_remap, planet[i].item_id & ID_MASK);
                if (id != NO_DATA) found.push_back({planet[i].cell_id, id | (planet[i].item_id & INTERIOR_FLAG)});
                else missing.fetch_add(1, std::memory_order_relaxed);
            }
        });
        if (missing.load()) throw std::logic_error(std::string(bbox.name) + " " + name + ": a kept cell lists a dropped polygon");
        const size_t around = static_cast<size_t>(std::count(cells.kept.begin(), cells.kept.end(), 2));
        std::cerr << "      " << bbox.name << " " << name << ": " << kept.size() << " entries, "
                  << around << " cells around the continent" << std::endl;
    };

    {
        auto f1 = std::async(std::launch::async, [&]{ remap_sorted_masked(full.sorted_way_cells,    way_masks,    way_remap,    out.sorted_way_cells); });
        auto f2 = std::async(std::launch::async, [&]{ remap_sorted_masked(full.sorted_addr_cells,   addr_masks,   addr_remap,   out.sorted_addr_cells); });
        auto f3 = std::async(std::launch::async, [&]{ remap_sorted_masked(full.sorted_interp_cells, interp_masks, interp_remap, out.sorted_interp_cells); });
        auto f4 = std::async(std::launch::async, [&]{ remap_sorted_masked(full.sorted_poi_cells,    poi_masks,    poi_remap,    out.sorted_poi_cells); });
        auto f6 = std::async(std::launch::async, [&]{
            remap_sorted_masked(full.sorted_poi_simplified_cells, poi_simplified_masks, poi_remap,
                                out.sorted_poi_simplified_cells);
        });
        auto f5 = std::async(std::launch::async, [&]{ remap_sorted_masked(full.sorted_place_cells,  place_masks,  place_remap,  out.sorted_place_cells); });
        auto f7 = std::async(std::launch::async, [&]{
            remap_index_cells(full.admin_index_cells, index_cells, out.admin_index_cells, "admin index");
        });
        auto f8 = std::async(std::launch::async, [&]{
            remap_index_cells(full.admin_minimal_index_cells, minimal_index_cells, out.admin_minimal_index_cells,
                              "admin-minimal index");
        });
        f1.get(); f2.get(); f3.get(); f4.get(); f5.get(); f6.get(); f7.get(); f8.get();
    }
    drop(full.sorted_way_cells, full.sorted_addr_cells, full.sorted_interp_cells, full.sorted_poi_cells,
         full.sorted_poi_simplified_cells, full.sorted_place_cells, full.admin_index_cells,
         full.admin_minimal_index_cells);
    log_phase(("      " + std::string(bbox.name) + " filter: cell map remap (masked)").c_str(), _ft, _fc);

    // --- String pool compaction ---
    // Collect every surviving id from ways, addrs, interps, admin polygons,
    // place nodes, POI records, way/addr postcode arrays, and postcode_accum keys,
    // as bits over the planet's ids: ascending set bits are the kept strings.
    const uint32_t planet_ids = full.strings_tier_bases[STR_TIER_COUNT];
    std::vector<std::atomic<uint64_t>> used_bits(planet_ids / 64 + 1);
    auto add_used = [&](uint32_t id) {
        if (id < planet_ids) mark_bit(used_bits, id);
    };
    parallel_each(out.ways, [&](WayHeader& w) { add_used(w.name_id); });
    parallel_each(out.addr_points, [&](AddrPoint& a) { add_used(a.housenumber_id); add_used(a.street_id); });
    parallel_each(out.interp_ways, [&](InterpWay& iw) { add_used(iw.street_id); });
    parallel_each(out.admin_polygons, [&](AdminPolygon& ap) {
        add_used(ap.name_id);
        add_used(ap.own_name_id);
    });
    parallel_each(out.place_nodes, [&](PlaceNode& pn) { add_used(pn.name_id); });
    parallel_each(out.poi_records, [&](PoiRecord& pr) {
        add_used(pr.name_id);
        add_used(pr.parent_street_id);
        add_used(pr.parent_postcode_id);
    });
    parallel_each(out.way_postcode_ids, add_used);
    parallel_each(out.interp_postcode_ids, add_used);
    parallel_each(out.addr_postcode_ids, add_used);
    for (const auto& [key, _acc] : out.postcode_accum) add_used(postcode_key_pc(key));
    // An addr:city keeps a string only another record of the region keeps,
    // which the partition below then holds to a place's or a boundary's.

    // The kept strings, ascending by planet id, back to back: a flat pool
    // whose ids are their offsets, as the partition below takes it.
    StringSubset kept(planet_ids, used_bits, [&](uint32_t id) { return full.get_string(id); });
    std::vector<std::atomic<uint64_t>>().swap(used_bits);
    out.string_pool.mutable_data() = kept.take_bytes();
    auto remap_or_sentinel = [&](uint32_t off) { return kept.offset_of(off); };
    parallel_each(out.ways, [&](WayHeader& w) { w.name_id = remap_or_sentinel(w.name_id); });
    parallel_each(out.addr_points, [&](AddrPoint& a) {
        a.housenumber_id = remap_or_sentinel(a.housenumber_id);
        a.street_id = remap_or_sentinel(a.street_id);
    });
    parallel_each(out.interp_ways, [&](InterpWay& iw) { iw.street_id = remap_or_sentinel(iw.street_id); });
    parallel_each(out.admin_polygons, [&](AdminPolygon& ap) {
        ap.name_id = remap_or_sentinel(ap.name_id);
        ap.own_name_id = remap_or_sentinel(ap.own_name_id);
    });
    parallel_each(out.place_nodes, [&](PlaceNode& pn) { pn.name_id = remap_or_sentinel(pn.name_id); });
    parallel_each(out.poi_records, [&](PoiRecord& pr) {
        pr.name_id = remap_or_sentinel(pr.name_id);
        pr.parent_street_id = remap_or_sentinel(pr.parent_street_id);
        pr.parent_postcode_id = remap_or_sentinel(pr.parent_postcode_id);
    });
    auto remap_offset = [&](uint32_t& off) { off = remap_or_sentinel(off); };
    parallel_each(out.way_postcode_ids, remap_offset);
    parallel_each(out.interp_postcode_ids, remap_offset);
    parallel_each(out.addr_postcode_ids, remap_offset);
    parallel_each(out.addr_city_ids, remap_offset);

    // Rebuild postcode_accum with remapped keys (drop entries whose string didn't survive)
    {
        std::unordered_map<uint64_t, ParsedData::PostcodeAccum> remapped;
        remapped.reserve(out.postcode_accum.size());
        for (auto& [key, acc] : out.postcode_accum) {
            uint32_t new_pc_id = remap_or_sentinel(postcode_key_pc(key));
            if (new_pc_id == NO_DATA) continue;
            remapped[postcode_key(postcode_key_cc(key), new_pc_id)] = acc;
        }
        out.postcode_accum = std::move(remapped);
    }

    drop(full.string_pool.mutable_data());
    for (auto& tier : full.strings_tiers) drop(tier);
    for (auto& starts : full.strings_tier_starts) drop(starts);
    log_phase(("      " + std::string(bbox.name) + " filter: string pool rebuild (masked)").c_str(), _ft, _fc);

    // Partition the continent's flat pool into the same 5 tier files
    // the full planet produces, so write_index can emit them per-mode.
    // Records get remapped a second time (flat-continent offsets →
    // tiered-continent offsets) which is correct.
    partition_strings_into_tiers(out);

    std::cerr << "    subset: ways=" << out.ways.size()
              << " addrs=" << out.addr_points.size()
              << " interps=" << out.interp_ways.size()
              << " pois=" << out.poi_records.size()
              << " places=" << out.place_nodes.size()
              << " admins=" << out.admin_polygons.size()
              << " waters=" << out.water.size()
              << " postcodes=" << out.postcode_accum.size()
              << " postcode_grid_runs=" << grid_runs
              << " postal_cities=" << out.postal_city_rows.size()
              << std::endl;

    return out;
}
