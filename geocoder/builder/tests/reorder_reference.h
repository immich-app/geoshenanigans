// The serial deterministic-ordering steps as of d77ab8e, verbatim save four
// changes: the addr and way steps list each survivor once per cell, as the
// interp step did, the string partition writes only the strings a shipped
// record uses, it takes every POI record as shipped (no POI has a tier no
// dir ships), and the addr, way and interp steps end by moving their
// survivors into cell order (the blocks marked "Cell order"). They give the
// byte layout the parallel steps in reorder.h and parsed_data.h must
// reproduce for any input and thread count (test_reorder.cpp).
#pragma once

#include <numeric>

#include "reorder.h"

namespace reorder_ref {

// Dedup now-identical (cell_id, item_id) pairs: when two duplicate records
// in the same cell collapse to one survivor their cell entries become
// identical, which would otherwise list the survivor twice per cell.
inline void erase_repeated_pairs(std::vector<CellItemPair>& pairs) {
    pairs.erase(std::unique(pairs.begin(), pairs.end(),
                            [](const CellItemPair& a, const CellItemPair& b) {
                                return a.cell_id == b.cell_id && a.item_id == b.item_id;
                            }),
                pairs.end());
}

// --- Cell order ---
// A step's survivors go by the least cell that lists them, those no cell
// lists last, and ones that share a least cell (or have none) stay in the
// order the step's sort and dedup left them in.

// The records [0, n) in that order, from the cells that list them.
inline std::vector<uint32_t> cell_order(const std::vector<CellItemPair>& cells, size_t n) {
    std::vector<uint64_t> least(n, UINT64_MAX);
    for (const auto& p : cells) least[p.item_id] = std::min(least[p.item_id], p.cell_id);
    std::vector<uint32_t> order(n);
    std::iota(order.begin(), order.end(), 0);
    std::stable_sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) { return least[a] < least[b]; });
    return order;
}

// values[order[j]] for every j, in place.
template <class T>
void move_to(std::vector<T>& values, const std::vector<uint32_t>& order) {
    std::vector<T> out;
    out.reserve(order.size());
    for (uint32_t k : order) out.push_back(values[k]);
    values = std::move(out);
}

// Ways or interps moved to `order`, their nodes packed in it.
template <class Record>
void move_with_nodes(std::vector<Record>& records, std::vector<NodeCoord>& nodes,
                     const std::vector<uint32_t>& order) {
    std::vector<Record> out;
    std::vector<NodeCoord> out_nodes;
    for (uint32_t k : order) {
        Record r = records[k];
        const uint32_t from = r.node_offset;
        r.node_offset = static_cast<uint32_t>(out_nodes.size());
        for (uint32_t j = 0; j < r.node_count; j++) out_nodes.push_back(nodes[from + j]);
        out.push_back(r);
    }
    records = std::move(out);
    nodes = std::move(out_nodes);
}

// The cells' item ids once record order[j] is record j; returns each
// record's new id.
inline std::vector<uint32_t> renumber_cells(std::vector<CellItemPair>& cells, const std::vector<uint32_t>& order) {
    std::vector<uint32_t> new_id(order.size());
    for (uint32_t j = 0; j < order.size(); j++) new_id[order[j]] = j;
    for (auto& p : cells) p.item_id = new_id[p.item_id];
    std::sort(cells.begin(), cells.end(), cell_item_less);
    return new_id;
}

// Partition the string pool in `data` into 5 per-consumer tiers, sorting
// alphabetically within each, and remap all record name_id fields to the
// new globally-contiguous offset space. Used by both the canonical sort
// step (applied to the full planet pool) and continent filter (applied
// per-continent subset after a flat pool is rebuilt).  Each string goes
// to string_home_tier of its consumer mask.  On
// return, `data.strings_tiers` + `data.strings_tier_bases` are populated
// and `data.string_pool.mutable_data()` is replaced with a concat view
// of the tier buffers (so legacy `string_pool.data().data() + off` reads
// continue to work for global offsets).
inline void partition_strings_into_tiers(ParsedData& data) {
    auto& pool_data = data.string_pool.mutable_data();
    if (pool_data.empty()) {
        data.strings_tiers = {};
        data.strings_tier_bases = {};
        return;
    }
    std::vector<std::pair<uint32_t, const char*>> strings;
    size_t pos = 0;
    while (pos < pool_data.size()) {
        strings.emplace_back(static_cast<uint32_t>(pos), pool_data.data() + pos);
        pos += strlen(pool_data.data() + pos) + 1;
    }

    std::unordered_map<uint32_t, uint8_t> tier_mask;
    tier_mask.reserve(strings.size());
    auto mark = [&](uint32_t off, uint8_t bit) {
        if (off == NO_DATA) return;
        tier_mask[off] |= bit;
    };

    for (const auto& ap : data.admin_polygons) mark(ap.name_id, STR_TIER_BIT_CORE);
    for (const auto& pn : data.place_nodes)    mark(pn.name_id, STR_TIER_BIT_CORE);

    for (const auto& w : data.ways)            mark(w.name_id, STR_TIER_BIT_STREET);
    for (uint32_t id : data.way_orig_name_ids) mark(id, STR_TIER_BIT_WAY_ORIG_NAME);
    for (const auto& a : data.addr_points)     mark(a.street_id, STR_TIER_BIT_STREET);
    for (const auto& iw : data.interp_ways)    mark(iw.street_id, STR_TIER_BIT_STREET);
    for (const auto& pr : data.poi_records)    mark(pr.parent_street_id, STR_TIER_BIT_STREET);

    for (const auto& a : data.addr_points) mark(a.housenumber_id, STR_TIER_BIT_ADDR);

    for (uint32_t pc : data.way_postcode_ids)  mark(pc, STR_TIER_BIT_POSTCODE);
    for (uint32_t pc : data.interp_postcode_ids) mark(pc, STR_TIER_BIT_POSTCODE);
    for (uint32_t pc : data.addr_postcode_ids) mark(pc, STR_TIER_BIT_POSTCODE);
    for (const auto& [key, _acc] : data.postcode_accum) mark(postcode_key_pc(key), STR_TIER_BIT_POSTCODE);
    for (const auto& pr : data.poi_records)    mark(pr.parent_postcode_id, STR_TIER_BIT_POSTCODE);

    for (const auto& pr : data.poi_records)    mark(pr.name_id, STR_TIER_BIT_POI);

    auto home_tier = [&](uint32_t old_off) -> uint8_t {
        auto it = tier_mask.find(old_off);
        return string_home_tier(it != tier_mask.end() ? it->second : 0);
    };

    // Strings no shipped record uses aren't written (an offset missing from
    // the layout becomes NO_DATA below).
    strings.erase(std::remove_if(strings.begin(), strings.end(),
                                 [&](const auto& s) { return home_tier(s.first) == STR_TIER_NONE; }),
                  strings.end());
    std::sort(strings.begin(), strings.end(),
        [&](const auto& a, const auto& b) {
            uint8_t ta = home_tier(a.first), tb = home_tier(b.first);
            if (ta != tb) return ta < tb;
            return strcmp(a.second, b.second) < 0;
        });

    std::array<std::vector<char>, STR_TIER_COUNT> tier_bufs;
    for (auto& b : tier_bufs) b.clear();
    std::unordered_map<uint32_t, uint32_t> remap;
    remap.reserve(strings.size());

    uint32_t global_off = 0;
    std::array<uint32_t, STR_TIER_COUNT + 1> bases{};
    size_t cur_tier = 0;
    for (auto& [old_off, str] : strings) {
        uint8_t t = home_tier(old_off);
        while (cur_tier < t) {
            bases[cur_tier + 1] = global_off;
            cur_tier++;
        }
        remap[old_off] = global_off;
        size_t len = strlen(str);
        tier_bufs[t].insert(tier_bufs[t].end(), str, str + len + 1);
        global_off += static_cast<uint32_t>(len + 1);
    }
    while (cur_tier < STR_TIER_COUNT) {
        bases[cur_tier + 1] = global_off;
        cur_tier++;
    }

    data.strings_tiers = std::move(tier_bufs);
    data.strings_tier_bases = bases;

    // Rebuild pool_data as concat-of-tiers so legacy reads (pool_data.data()
    // + global_offset) still resolve correctly. Cheap vs. updating every
    // call site.
    pool_data.clear();
    pool_data.reserve(global_off);
    for (size_t t = 0; t < STR_TIER_COUNT; t++) {
        pool_data.insert(pool_data.end(),
            data.strings_tiers[t].begin(), data.strings_tiers[t].end());
    }

    const auto& rm = remap;
    auto remap_one = [&](uint32_t& off) {
        if (off == NO_DATA) return;
        auto it = rm.find(off);
        if (it != rm.end()) off = it->second;
        else off = NO_DATA;
    };
    for (auto& w : data.ways) remap_one(w.name_id);
    data.way_orig_name_ids = {};
    for (auto& a : data.addr_points) {
        remap_one(a.housenumber_id);
        remap_one(a.street_id);
    }
    for (auto& iw : data.interp_ways) remap_one(iw.street_id);
    for (auto& ap : data.admin_polygons) remap_one(ap.name_id);
    for (auto& pr : data.poi_records) {
        remap_one(pr.name_id);
        remap_one(pr.parent_street_id);
        remap_one(pr.parent_postcode_id);
    }
    for (auto& pn : data.place_nodes) remap_one(pn.name_id);
    auto remap_pc_vec = [&](std::vector<uint32_t>& v) {
        for (auto& pc : v) {
            if (pc != NO_DATA) {
                auto it = rm.find(pc);
                if (it != rm.end()) pc = it->second;
                else pc = NO_DATA;
            }
        }
    };
    remap_pc_vec(data.way_postcode_ids);
    remap_pc_vec(data.addr_postcode_ids);
    remap_pc_vec(data.interp_postcode_ids);
    // An addr:city keeps its string where a place node or a boundary has it.
    for (auto& city : data.addr_city_ids) {
        auto it = city == NO_DATA ? rm.end() : rm.find(city);
        auto bits = city == NO_DATA ? tier_mask.end() : tier_mask.find(city);
        const bool named = bits != tier_mask.end() && (bits->second & STR_TIER_BIT_CORE);
        city = it != rm.end() && named ? it->second : NO_DATA;
    }
    {
        std::unordered_map<uint64_t, ParsedData::PostcodeAccum> remapped;
        remapped.reserve(data.postcode_accum.size());
        for (auto& [key, acc] : data.postcode_accum) {
            auto it = rm.find(postcode_key_pc(key));
            if (it != rm.end()) remapped[postcode_key(postcode_key_cc(key), it->second)] = acc;
        }
        data.postcode_accum = std::move(remapped);
    }
}

// Sorts addr_points by (street_id, housenumber_id, lat_bits, lng_bits, ...).
// String offsets are already remapped to the sorted pool, so they order
// deterministically; raw float bits break the remaining ties.
inline void reorder_addr_points(ParsedData& data) {
    if (!data.sorted_addr_cells.empty()) {
        size_t n = data.addr_points.size();
        std::vector<uint32_t> order(n);
        std::iota(order.begin(), order.end(), 0);
        std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
            const auto& pa = data.addr_points[a];
            const auto& pb = data.addr_points[b];
            if (pa.street_id != pb.street_id) return pa.street_id < pb.street_id;
            if (pa.housenumber_id != pb.housenumber_id) return pa.housenumber_id < pb.housenumber_id;
            uint32_t la = float_bits(pa.lat), lb = float_bits(pb.lat);
            if (la != lb) return la < lb;
            uint32_t ga = float_bits(pa.lng), gb = float_bits(pb.lng);
            if (ga != gb) return ga < gb;
            // Final tiebreaker: osm_id. Using the original index `a < b`
            // here resolved ties non-deterministically because the
            // index reflected build-encounter order from multi-threaded
            // PBF parsing. osm_id is invariant per record and gives a
            // truly canonical order, so dedup picks the same record
            // every run.
            if (data.addr_osm_ids.size() == data.addr_points.size()
                && data.addr_osm_ids[a] != data.addr_osm_ids[b])
                return data.addr_osm_ids[a] < data.addr_osm_ids[b];
            // osm_id can still COLLIDE: synthetic TIGER ids are a 56-bit
            // FNV hash of (lat,lng,housenumber,street), so two distinct
            // records with the same addressing keys share an id. Without a
            // further tiebreak std::sort leaves their relative order to
            // build-encounter order (non-deterministic); when a polygon/node
            // pair swaps, the vertex_count sequence shifts addr_vertices
            // packing and cascades vertex_offset for every later record
            // (~98.9 MiB planet churn) plus a strategy-2 tombstone. Extend
            // to a total order: vertex_count, parent_way_id, then the
            // polygon vertex bytes (pre-sort offsets are still valid here —
            // addr_vertices is repacked only after this sort).
            if (pa.vertex_count != pb.vertex_count)
                return pa.vertex_count < pb.vertex_count;
            if (pa.parent_way_id != pb.parent_way_id)
                return pa.parent_way_id < pb.parent_way_id;
            if (pa.vertex_count > 0 &&
                pa.vertex_offset != NO_DATA && pb.vertex_offset != NO_DATA &&
                (size_t)pa.vertex_offset + pa.vertex_count <= data.addr_vertices.size() &&
                (size_t)pb.vertex_offset + pb.vertex_count <= data.addr_vertices.size()) {
                int c = std::memcmp(&data.addr_vertices[pa.vertex_offset],
                                    &data.addr_vertices[pb.vertex_offset],
                                    (size_t)pa.vertex_count * sizeof(NodeCoord));
                if (c != 0) return c < 0;
            }
            return a < b;
        });
        // Cell order: where the packing below puts each sorted record's
        // vertices, duplicates' included, and which arrays move with the
        // points.
        std::vector<size_t> packed_at(n + 1, 0);
        for (size_t i = 0; i < n; i++) {
            const AddrPoint& a = data.addr_points[order[i]];
            packed_at[i + 1] = packed_at[i] + (a.vertex_count > 0 && a.vertex_offset != NO_DATA ? a.vertex_count : 0);
        }
        const bool cell_order_osm = data.addr_osm_ids.size() == n;
        const bool cell_order_postcodes = data.addr_postcode_ids.size() == n;
        const bool cell_order_cities = data.addr_city_ids.size() == n;
        const bool cell_order_vote_cities = data.addr_vote_city_ids.size() == n;
        std::vector<uint32_t> old_to_new(n);
        for (uint32_t i = 0; i < n; i++) old_to_new[order[i]] = i;
        std::vector<AddrPoint> sorted(n);
        // Reorder data.addr_osm_ids in lockstep so slot[i] keeps the
        // matching osm_id. Without this, strategy-2 reads garbage
        // osm_ids (whatever survived in build-encounter order at
        // index i), assigns slots from those, and the resulting
        // addr_points.bin / sidecar are non-deterministic across
        // same-PBF rebuilds. This was the dominant noise source.
        std::vector<uint64_t> sorted_osm;
        if (data.addr_osm_ids.size() == n) sorted_osm.resize(n);
        for (uint32_t i = 0; i < n; i++) {
            sorted[i] = data.addr_points[order[i]];
            if (!sorted_osm.empty()) sorted_osm[i] = data.addr_osm_ids[order[i]];
        }
        // Reorder vertex buffer alongside addr_points. Copy each
        // record's polygon vertices into a new buffer and update
        // vertex_offset in the sorted array.
        std::vector<NodeCoord> new_addr_vertices;
        new_addr_vertices.reserve(data.addr_vertices.size());
        for (auto& a : sorted) {
            if (a.vertex_count > 0 && a.vertex_offset != NO_DATA) {
                uint32_t old_off = a.vertex_offset;
                a.vertex_offset = static_cast<uint32_t>(new_addr_vertices.size());
                for (uint32_t j = 0; j < a.vertex_count; j++)
                    new_addr_vertices.push_back(data.addr_vertices[old_off + j]);
            }
        }
        data.addr_vertices = std::move(new_addr_vertices);
        // Dedup consecutive identical records (planet has ~4M duplicates).
        // Compare everything except vertex_offset — same polygon content
        // stored at different offsets should still dedup.
        auto addr_equal = [](const AddrPoint& a, const AddrPoint& b) {
            return a.lat == b.lat && a.lng == b.lng &&
                   a.housenumber_id == b.housenumber_id &&
                   a.street_id == b.street_id &&
                   a.parent_way_id == b.parent_way_id &&
                   a.vertex_count == b.vertex_count;
        };
        std::vector<uint32_t> dedup_remap(n);
        size_t write_pos = 0;
        for (size_t i = 0; i < n; i++) {
            if (write_pos == 0 || !addr_equal(sorted[i], sorted[write_pos - 1])) {
                sorted[write_pos] = sorted[i];
                dedup_remap[i] = static_cast<uint32_t>(write_pos);
                write_pos++;
            } else {
                dedup_remap[i] = static_cast<uint32_t>(write_pos - 1);
            }
        }
        sorted.resize(write_pos);
        data.addr_points = std::move(sorted);
        // Dedup addr_osm_ids in lockstep: keep the first occurrence's
        // osm_id, mirroring how addr_points dedup keeps the first
        // record. Without this, addr_osm_ids stays at the pre-dedup
        // size, the size-equality check in apply_strategy2_addrs
        // fails, and strategy-2 silently early-returns.
        if (!sorted_osm.empty()) {
            std::vector<uint64_t> deduped_osm(write_pos, 0);
            for (size_t i = 0; i < n; i++) {
                uint32_t new_idx = dedup_remap[i];
                if (deduped_osm[new_idx] == 0) deduped_osm[new_idx] = sorted_osm[i];
            }
            data.addr_osm_ids = std::move(deduped_osm);
        }
        // Reorder + dedup addr_postcode_ids in parallel
        const std::vector<uint32_t> pc_before = data.addr_postcode_ids;
        if (data.addr_postcode_ids.size() == n) {
            std::vector<uint32_t> sorted_pc(n);
            for (uint32_t i = 0; i < n; i++) sorted_pc[i] = data.addr_postcode_ids[order[i]];
            // Dedup: keep the first occurrence's postcode
            std::vector<uint32_t> deduped_pc(write_pos, NO_DATA);
            for (size_t i = 0; i < n; i++) {
                uint32_t new_idx = dedup_remap[i];
                if (deduped_pc[new_idx] == NO_DATA) deduped_pc[new_idx] = sorted_pc[i];
            }
            data.addr_postcode_ids = std::move(deduped_pc);
        }
        // addr_city_ids alike: the first copy's addr:city that is set.
        if (cell_order_cities) {
            std::vector<uint32_t> deduped_city(write_pos, NO_DATA);
            for (size_t i = 0; i < n; i++) {
                uint32_t& kept = deduped_city[dedup_remap[i]];
                if (kept == NO_DATA) kept = data.addr_city_ids[order[i]];
            }
            data.addr_city_ids = std::move(deduped_city);
        }
        // And addr_vote_city_ids: the first city of an occurrence of the
        // kept postcode.
        if (cell_order_vote_cities) {
            std::vector<uint32_t> deduped_city(write_pos, NO_DATA);
            for (size_t i = 0; i < n; i++) {
                uint32_t new_idx = dedup_remap[i];
                const uint32_t pc = cell_order_postcodes ? data.addr_postcode_ids[new_idx] : NO_DATA;
                if (deduped_city[new_idx] == NO_DATA && pc != NO_DATA && pc == pc_before[order[i]])
                    deduped_city[new_idx] = data.addr_vote_city_ids[order[i]];
            }
            data.addr_vote_city_ids = std::move(deduped_city);
        }
        if (write_pos < n)
            std::cerr << "  Deduped addr_points: " << n << " → " << write_pos
                      << " (-" << (n - write_pos) << ")" << std::endl;
        // Remap IDs through both old→new and dedup
        for (auto& p : data.sorted_addr_cells)
            p.item_id = dedup_remap[old_to_new[p.item_id]];
        auto cmp = cell_item_less;
        std::sort(data.sorted_addr_cells.begin(), data.sorted_addr_cells.end(), cmp);
        erase_repeated_pairs(data.sorted_addr_cells);
        // Cell order: each survivor moves with the vertices of its run of
        // duplicates, which start with its own.
        {
            std::vector<size_t> run_at(write_pos + 1, packed_at[n]);
            for (size_t i = n; i-- > 0;) run_at[dedup_remap[i]] = packed_at[i];
            const std::vector<uint32_t> by_cell = cell_order(data.sorted_addr_cells, write_pos);
            std::vector<AddrPoint> points;
            std::vector<NodeCoord> vertices;
            for (uint32_t k : by_cell) {
                AddrPoint p = data.addr_points[k];
                if (p.vertex_count > 0 && p.vertex_offset != NO_DATA)
                    p.vertex_offset = static_cast<uint32_t>(vertices.size());
                for (size_t v = run_at[k]; v < run_at[k + 1]; v++) vertices.push_back(data.addr_vertices[v]);
                points.push_back(p);
            }
            data.addr_points = std::move(points);
            data.addr_vertices = std::move(vertices);
            if (cell_order_osm) move_to(data.addr_osm_ids, by_cell);
            if (cell_order_postcodes) move_to(data.addr_postcode_ids, by_cell);
            if (cell_order_cities) move_to(data.addr_city_ids, by_cell);
            if (cell_order_vote_cities) move_to(data.addr_vote_city_ids, by_cell);
            renumber_cells(data.sorted_addr_cells, by_cell);
        }
        std::cerr << "  Addr points sorted: " << n << std::endl;
    }
}

// Sorts ways by (name, node_count, nodes) and reorders their nodes.
inline void reorder_ways(ParsedData& data) {
    if (!data.ways.empty()) {
        size_t n = data.ways.size();
        std::vector<uint32_t> order(n);
        std::iota(order.begin(), order.end(), 0);
        const auto& sp = data.string_pool.data();
        std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
            const auto& wa = data.ways[a];
            const auto& wb = data.ways[b];
            if (wa.name_id != wb.name_id) return wa.name_id < wb.name_id;
            if (wa.node_count != wb.node_count) return wa.node_count < wb.node_count;
            // Compare all nodes for total order
            uint16_t nc = std::min(wa.node_count, wb.node_count);
            for (uint16_t j = 0; j < nc; j++) {
                uint32_t la = float_bits(data.street_nodes[wa.node_offset + j].lat);
                uint32_t lb = float_bits(data.street_nodes[wb.node_offset + j].lat);
                if (la != lb) return la < lb;
                uint32_t ga = float_bits(data.street_nodes[wa.node_offset + j].lng);
                uint32_t gb = float_bits(data.street_nodes[wb.node_offset + j].lng);
                if (ga != gb) return ga < gb;
            }
            // osm_id tiebreaker for full determinism — without it,
            // duplicate-content ways resolve to whichever index was
            // first in the build-encounter order (non-deterministic).
            if (data.way_osm_ids.size() == data.ways.size())
                return data.way_osm_ids[a] < data.way_osm_ids[b];
            return false;
        });
        // Cell order: which arrays move with the ways.
        const bool cell_order_osm = data.way_osm_ids.size() == n;
        const bool cell_order_parents = data.way_parent_ids.size() == n;
        const bool cell_order_postcodes = data.way_postcode_ids.size() == n;
        // Reorder ways + nodes by sort order, dedup identical consecutive ways
        std::vector<WayHeader> new_ways;
        std::vector<NodeCoord> new_nodes;
        new_ways.reserve(n);
        new_nodes.reserve(data.street_nodes.size());
        std::vector<uint32_t> old_to_new(n);

        for (uint32_t i = 0; i < n; i++) {
            auto w = data.ways[order[i]];
            uint32_t old_off = w.node_offset;
            uint16_t nc = w.node_count;

            // Check if this way is identical to the previous one (dedup)
            bool is_dup = false;
            if (!new_ways.empty()) {
                auto& prev = new_ways.back();
                if (prev.name_id == w.name_id && prev.node_count == nc) {
                    is_dup = true;
                    for (uint16_t j = 0; j < nc && is_dup; j++) {
                        auto& pn = data.street_nodes[old_off + j];
                        auto& qn = new_nodes[prev.node_offset + j];
                        if (memcmp(&pn, &qn, sizeof(NodeCoord)) != 0) is_dup = false;
                    }
                }
            }

            if (is_dup) {
                // Map to the previous (kept) way
                old_to_new[order[i]] = static_cast<uint32_t>(new_ways.size() - 1);
            } else {
                old_to_new[order[i]] = static_cast<uint32_t>(new_ways.size());
                w.node_offset = static_cast<uint32_t>(new_nodes.size());
                for (uint16_t j = 0; j < nc; j++)
                    new_nodes.push_back(data.street_nodes[old_off + j]);
                new_ways.push_back(w);
            }
        }
        size_t deduped = n - new_ways.size();
        // Reorder + dedup way_osm_ids in lockstep. Must iterate in
        // SORT order (not original order) so the FIRST sort-position
        // mapping to each new_idx wins — matching how data.ways picks
        // its dedup survivor above. Iterating in original order picks
        // a different winner per build (build-encounter order is
        // non-deterministic) and the resulting way_osm_ids[k]
        // wouldn't match the osm_id of data.ways[k].
        if (data.way_osm_ids.size() == n) {
            std::vector<int64_t> new_osm(new_ways.size(), 0);
            for (uint32_t si = 0; si < n; si++) {
                uint32_t orig_i = order[si];
                uint32_t new_idx = old_to_new[orig_i];
                if (new_idx < new_osm.size() && new_osm[new_idx] == 0)
                    new_osm[new_idx] = data.way_osm_ids[orig_i];
            }
            data.way_osm_ids = std::move(new_osm);
        }
        data.ways = std::move(new_ways);
        data.street_nodes = std::move(new_nodes);
        for (auto& p : data.sorted_way_cells) p.item_id = old_to_new[p.item_id];
        auto cmp = cell_item_less;
        std::sort(data.sorted_way_cells.begin(), data.sorted_way_cells.end(), cmp);
        erase_repeated_pairs(data.sorted_way_cells);
        // Remap way_parent_ids + way_postcode_ids: reorder + dedup
        auto remap_way_vec = [&](std::vector<uint32_t>& vec) {
            if (vec.size() != n) return;
            std::vector<uint32_t> nv(data.ways.size(), NO_DATA);
            for (uint32_t i = 0; i < n; i++) {
                uint32_t new_idx = old_to_new[i];
                if (new_idx < nv.size()) {
                    uint32_t val = vec[i];
                    if (nv[new_idx] == NO_DATA || val != NO_DATA)
                        nv[new_idx] = val;
                }
            }
            vec = std::move(nv);
        };
        remap_way_vec(data.way_parent_ids);
        remap_way_vec(data.way_postcode_ids);
        // Remap addr_point parent_way_id references through way old_to_new
        for (auto& a : data.addr_points) {
            if (a.parent_way_id != NO_DATA && a.parent_way_id < n) {
                a.parent_way_id = old_to_new[a.parent_way_id];
            }
        }
        // Cell order. The parents remapped above are below the survivor
        // count; the ones left alone are at or past n.
        {
            const size_t kept = data.ways.size();
            const std::vector<uint32_t> by_cell = cell_order(data.sorted_way_cells, kept);
            move_with_nodes(data.ways, data.street_nodes, by_cell);
            if (cell_order_osm) move_to(data.way_osm_ids, by_cell);
            if (cell_order_parents) move_to(data.way_parent_ids, by_cell);
            if (cell_order_postcodes) move_to(data.way_postcode_ids, by_cell);
            const std::vector<uint32_t> new_id = renumber_cells(data.sorted_way_cells, by_cell);
            for (auto& a : data.addr_points)
                if (a.parent_way_id < kept) a.parent_way_id = new_id[a.parent_way_id];
        }
        std::cerr << "  Ways sorted: " << n << " (" << deduped << " duplicates removed)" << std::endl;
    }
}

// Sorts interps by (street, start, end, type, nodes) and reorders their nodes.
inline void reorder_interps(ParsedData& data) {
    if (!data.interp_ways.empty()) {
        size_t n = data.interp_ways.size();
        std::vector<uint32_t> order(n);
        std::iota(order.begin(), order.end(), 0);
        const auto& sp = data.string_pool.data();
        std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
            const auto& ia = data.interp_ways[a];
            const auto& ib = data.interp_ways[b];
            if (ia.street_id != ib.street_id) return ia.street_id < ib.street_id;
            if (ia.start_number != ib.start_number) return ia.start_number < ib.start_number;
            if (ia.end_number != ib.end_number) return ia.end_number < ib.end_number;
            if (ia.interpolation != ib.interpolation) return ia.interpolation < ib.interpolation;
            uint16_t nc = std::min(ia.node_count, ib.node_count);
            for (uint16_t j = 0; j < nc; j++) {
                uint32_t la = float_bits(data.interp_nodes[ia.node_offset + j].lat);
                uint32_t lb = float_bits(data.interp_nodes[ib.node_offset + j].lat);
                if (la != lb) return la < lb;
                uint32_t ga = float_bits(data.interp_nodes[ia.node_offset + j].lng);
                uint32_t gb = float_bits(data.interp_nodes[ib.node_offset + j].lng);
                if (ga != gb) return ga < gb;
            }
            if (ia.node_count != ib.node_count) return ia.node_count < ib.node_count;
            if (data.interp_osm_ids.size() == data.interp_ways.size())
                return data.interp_osm_ids[a] < data.interp_osm_ids[b];
            return false;
        });
        // Reorder + DEDUP. TIGER frequently emits the exact same
        // interpolation way twice (identical street/range/type/geometry —
        // e.g. overlapping county extracts). Those duplicates share a
        // synthetic osm_id, which the strategy-2 allocator can't
        // disambiguate: it tombstones + reslots one of each pair non-
        // deterministically (~97k tombstones on the planet), churning
        // interp_ways/nodes/entries between same-PBF builds. They are
        // genuine duplicates (a redundant interpolation segment), so drop
        // consecutive identical entries — mirroring the street-way dedup —
        // and map both old indices to the surviving one. (Compared on
        // street/range/type/node_count + node geometry; node_offset is
        // position-dependent and excluded.)
        std::vector<uint32_t> old_to_new(n);
        std::vector<InterpWay> new_interps;
        std::vector<NodeCoord> new_nodes;
        new_interps.reserve(n);
        new_nodes.reserve(data.interp_nodes.size());
        const bool have_interp_osm = (data.interp_osm_ids.size() == n);
        std::vector<uint64_t> new_osm;
        if (have_interp_osm) new_osm.reserve(n);
        const bool have_interp_pc = (data.interp_postcode_ids.size() == n);
        std::vector<uint32_t> new_pc;
        if (have_interp_pc) new_pc.reserve(n);
        for (uint32_t i = 0; i < n; i++) {
            uint32_t oi = order[i];
            const InterpWay& cur = data.interp_ways[oi];
            uint32_t old_off = cur.node_offset;
            bool is_dup = false;
            if (!new_interps.empty()) {
                const InterpWay& prev = new_interps.back();
                if (prev.street_id == cur.street_id &&
                    prev.start_number == cur.start_number &&
                    prev.end_number == cur.end_number &&
                    prev.interpolation == cur.interpolation &&
                    prev.node_count == cur.node_count) {
                    is_dup = true;
                    for (uint16_t j = 0; j < cur.node_count; j++) {
                        if (memcmp(&new_nodes[prev.node_offset + j],
                                   &data.interp_nodes[old_off + j],
                                   sizeof(NodeCoord)) != 0) { is_dup = false; break; }
                    }
                }
            }
            if (is_dup) {
                old_to_new[oi] = static_cast<uint32_t>(new_interps.size() - 1);
            } else {
                old_to_new[oi] = static_cast<uint32_t>(new_interps.size());
                InterpWay iw = cur;
                iw.node_offset = static_cast<uint32_t>(new_nodes.size());
                for (uint16_t j = 0; j < iw.node_count; j++)
                    new_nodes.push_back(data.interp_nodes[old_off + j]);
                if (have_interp_osm) new_osm.push_back(data.interp_osm_ids[oi]);
                if (have_interp_pc) new_pc.push_back(data.interp_postcode_ids[oi]);
                new_interps.push_back(iw);
            }
        }
        size_t interp_deduped = n - new_interps.size();
        if (have_interp_osm) data.interp_osm_ids = std::move(new_osm);
        if (have_interp_pc) data.interp_postcode_ids = std::move(new_pc);
        data.interp_ways = std::move(new_interps);
        data.interp_nodes = std::move(new_nodes);
        for (auto& p : data.sorted_interp_cells) p.item_id = old_to_new[p.item_id];
        auto cmp = cell_item_less;
        std::sort(data.sorted_interp_cells.begin(), data.sorted_interp_cells.end(), cmp);
        erase_repeated_pairs(data.sorted_interp_cells);
        // Cell order.
        {
            const std::vector<uint32_t> by_cell = cell_order(data.sorted_interp_cells, data.interp_ways.size());
            move_with_nodes(data.interp_ways, data.interp_nodes, by_cell);
            if (have_interp_osm) move_to(data.interp_osm_ids, by_cell);
            if (have_interp_pc) move_to(data.interp_postcode_ids, by_cell);
            renumber_cells(data.sorted_interp_cells, by_cell);
        }
        std::cerr << "  Interps sorted: " << data.interp_ways.size()
                  << " (" << interp_deduped << " duplicates removed)" << std::endl;
    }
}

// Sorts admin polygons by (name, level, country, their exact rings' vertex
// occurrences, their exact outer ring's smallest vertex, osm id), their exact
// and arc rings and admin cell entries in lockstep.
inline void reorder_admin_polygons(ParsedData& data) {
    if (!data.admin_polygons.empty()) {
        size_t n = data.admin_polygons.size();
        const AdminExactRings& exact = data.admin_exact_rings;
        auto occurrences = [&](uint32_t p) {
            uint64_t count = 0;
            for (uint32_t r = 0; r < exact.polygons[p].ring_count; r++) count += exact.rings_of(p)[r].count;
            return count;
        };
        auto least = [&](uint32_t p) {
            uint64_t k = UINT64_MAX;
            const RingSpan& outer = exact.rings_of(p)[0];
            for (uint32_t v = 0; v < outer.count; v++) k = std::min(k, vertex_key(exact.vertices[outer.begin + v]));
            return k;
        };
        std::vector<uint32_t> order(n);
        std::iota(order.begin(), order.end(), 0);
        std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
            const auto& pa = data.admin_polygons[a];
            const auto& pb = data.admin_polygons[b];
            if (pa.name_id != pb.name_id) return pa.name_id < pb.name_id;
            if (pa.admin_level != pb.admin_level) return pa.admin_level < pb.admin_level;
            if (pa.country_code != pb.country_code) return pa.country_code < pb.country_code;
            if (occurrences(a) != occurrences(b)) return occurrences(a) < occurrences(b);
            if (least(a) != least(b)) return least(a) < least(b);
            if (data.admin_osm_ids.size() == data.admin_polygons.size())
                return data.admin_osm_ids[a] < data.admin_osm_ids[b];
            return false;
        });
        std::vector<uint32_t> old_to_new(n);
        for (uint32_t i = 0; i < n; i++) old_to_new[order[i]] = i;
        std::vector<AdminPolygon> new_polys(n);
        std::vector<AdminExactRings::Polygon> new_exact(n);
        for (uint32_t i = 0; i < n; i++) {
            new_polys[i] = data.admin_polygons[order[i]];
            new_exact[i] = exact.polygons[order[i]];
        }
        // Reorder admin_osm_ids in lockstep (no dedup happens in
        // this sort — just a permutation — so the size stays the
        // same).
        if (data.admin_osm_ids.size() == n) {
            std::vector<uint64_t> new_osm(n);
            for (uint32_t i = 0; i < n; i++)
                new_osm[i] = data.admin_osm_ids[order[i]];
            data.admin_osm_ids = std::move(new_osm);
        }
        data.admin_polygons = std::move(new_polys);
        data.admin_exact_rings.polygons = std::move(new_exact);
        // And their arc rings, once the arc stage has run.
        if (!data.admin_arcs.polygons.empty()) {
            std::vector<AdminArcPolygon> new_arcs(n);
            for (uint32_t i = 0; i < n; i++) new_arcs[i] = data.admin_arcs.polygons[order[i]];
            data.admin_arcs.polygons = std::move(new_arcs);
        }
        // Remap place-node parent_poly_id references
        for (auto& pn : data.place_nodes) {
            if (pn.parent_poly_id != 0xFFFFFFFFu &&
                pn.parent_poly_id < old_to_new.size()) {
                pn.parent_poly_id = old_to_new[pn.parent_poly_id];
            }
        }
        // Remap poi parent_poly_id references
        for (auto& pr : data.poi_records) {
            if (pr.parent_poly_id != 0xFFFFFFFFu &&
                pr.parent_poly_id < old_to_new.size()) {
                pr.parent_poly_id = old_to_new[pr.parent_poly_id];
            }
        }
        // Remap admin_parent_ids (both indices and values)
        if (data.admin_parent_ids.size() == n) {
            std::vector<uint32_t> new_ap(n);
            for (uint32_t i = 0; i < n; i++) {
                uint32_t old_parent = data.admin_parent_ids[order[i]];
                new_ap[i] = (old_parent != NO_DATA && old_parent < n)
                    ? old_to_new[old_parent] : NO_DATA;
            }
            data.admin_parent_ids = std::move(new_ap);
        }
        // Remap way_parent_ids (values only — way order hasn't changed yet)
        for (auto& pid : data.way_parent_ids) {
            if (pid != NO_DATA && pid < n) pid = old_to_new[pid];
        }
        // Remap admin cell entries, each cell's back in canonical order
        for (std::vector<CellItemPair>* cells :
             {&data.admin_index_cells, &data.admin_minimal_index_cells, &data.admin_country_cells}) {
            for (auto& e : *cells) {
                uint32_t flags = e.item_id & INTERIOR_FLAG;
                uint32_t masked = e.item_id & ID_MASK;
                if (masked < old_to_new.size()) e.item_id = old_to_new[masked] | flags;
            }
            std::stable_sort(cells->begin(), cells->end(), cell_item_less);
        }
        std::cerr << "  Admin polygons sorted: " << n << std::endl;
    }
}

// Sorts POI records by (category, tier, name_id, lat_bits, lng_bits), reorders
// their vertices and computes their importance.
inline void reorder_pois(ParsedData& data, std::vector<float>& poi_elevations,
                         std::vector<uint32_t>& poi_qids,
                         const std::vector<QidSitelinks>& sitelinks_data) {
    auto lookup_sitelinks = [&sitelinks_data](uint32_t qid) -> uint16_t {
        auto it = std::lower_bound(sitelinks_data.begin(), sitelinks_data.end(), qid,
            [](const QidSitelinks& entry, uint32_t q) { return entry.qid < q; });
        if (it != sitelinks_data.end() && it->qid == qid) return it->count;
        return 0;
    };

    if (!data.poi_records.empty()) {
        size_t n = data.poi_records.size();
        std::vector<uint32_t> order(n);
        std::iota(order.begin(), order.end(), 0);
        std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
            const auto& pa = data.poi_records[a];
            const auto& pb = data.poi_records[b];
            if (pa.category != pb.category) return pa.category < pb.category;
            if (pa.tier != pb.tier) return pa.tier < pb.tier;
            if (pa.name_id != pb.name_id) return pa.name_id < pb.name_id;
            uint32_t la = float_bits(pa.lat), lb = float_bits(pb.lat);
            if (la != lb) return la < lb;
            uint32_t ga = float_bits(pa.lng), gb = float_bits(pb.lng);
            if (ga != gb) return ga < gb;
            if (data.poi_osm_ids.size() == data.poi_records.size())
                return data.poi_osm_ids[a] < data.poi_osm_ids[b];
            return a < b;
        });

        // Build old→new mapping
        std::vector<uint32_t> old_to_new(n);
        for (uint32_t i = 0; i < n; i++) old_to_new[order[i]] = i;

        // Reorder records + vertices + elevations + qids, dedup
        bool have_elevations = (poi_elevations.size() == n);
        bool have_qids = (poi_qids.size() == n);
        bool have_simplified = (data.poi_simplified_counts.size() == n);
        std::vector<PoiRecord> new_pois;
        std::vector<NodeCoord> new_poi_verts;
        std::vector<float> new_poi_elevations;
        std::vector<uint32_t> new_poi_qids, new_simplified;
        new_pois.reserve(n);
        new_poi_verts.reserve(data.poi_vertices.size());
        if (have_elevations) new_poi_elevations.reserve(n);
        if (have_qids) new_poi_qids.reserve(n);
        std::vector<uint32_t> dedup_remap(n);
        size_t write_pos = 0;

        for (uint32_t i = 0; i < n; i++) {
            auto p = data.poi_records[order[i]];
            uint32_t old_voff = p.vertex_offset;
            uint32_t vc = p.vertex_count;

            // Check for duplicate vs previous
            bool is_dup = false;
            if (write_pos > 0) {
                auto& prev = new_pois[write_pos - 1];
                if (prev.category == p.category && prev.tier == p.tier &&
                    prev.name_id == p.name_id &&
                    prev.lat == p.lat && prev.lng == p.lng &&
                    prev.vertex_count == p.vertex_count && prev.flags == p.flags) {
                    is_dup = true;
                }
            }

            if (is_dup) {
                dedup_remap[i] = static_cast<uint32_t>(write_pos - 1);
            } else {
                dedup_remap[i] = static_cast<uint32_t>(write_pos);
                p.vertex_offset = static_cast<uint32_t>(new_poi_verts.size());
                if (vc > 0 && old_voff != NO_DATA) {
                    // The exact outline and the simplified one after it.
                    const uint32_t all = vc + (have_simplified ? data.poi_simplified_counts[order[i]] : 0);
                    for (uint32_t j = 0; j < all; j++)
                        new_poi_verts.push_back(data.poi_vertices[old_voff + j]);
                }
                new_pois.push_back(p);
                if (have_elevations) new_poi_elevations.push_back(poi_elevations[order[i]]);
                if (have_qids) new_poi_qids.push_back(poi_qids[order[i]]);
                if (have_simplified) new_simplified.push_back(data.poi_simplified_counts[order[i]]);
                write_pos++;
            }
        }

        size_t deduped = n - new_pois.size();
        // Reorder + dedup poi_osm_ids in lockstep. The POI dedup loop
        // above iterates SORT order (for (uint32_t i = 0; i < n; i++)
        // using order[i]), so dedup_remap[i] is sort-indexed and the
        // FIRST sort-position to map to each new_idx wins. Match
        // that here too.
        if (data.poi_osm_ids.size() == n) {
            std::vector<uint64_t> new_osm(new_pois.size(), 0);
            for (uint32_t si = 0; si < n; si++) {
                uint32_t new_idx = dedup_remap[si];
                if (new_idx < new_osm.size() && new_osm[new_idx] == 0)
                    new_osm[new_idx] = data.poi_osm_ids[order[si]];
            }
            data.poi_osm_ids = std::move(new_osm);
        }
        data.poi_records = std::move(new_pois);
        data.poi_vertices = std::move(new_poi_verts);
        if (have_elevations) poi_elevations = std::move(new_poi_elevations);
        if (have_qids) poi_qids = std::move(new_poi_qids);
        data.poi_simplified_counts = std::move(new_simplified);

        // Remap both qualities' cell pairs' IDs (preserving INTERIOR_FLAG)
        for (auto* cells : {&data.sorted_poi_cells, &data.sorted_poi_simplified_cells}) {
            for (auto& p : *cells) {
                uint32_t flags = p.item_id & INTERIOR_FLAG;
                uint32_t old_id = p.item_id & ID_MASK;
                p.item_id = dedup_remap[old_to_new[old_id]] | flags;
            }
            std::sort(cells->begin(), cells->end(), cell_item_less);
        }
        std::cerr << "  POI records sorted: " << n << " (" << deduped << " duplicates removed)" << std::endl;

        // Compute importance
        {
            data.poi_water_importance.clear();
            for (const auto& pr : data.poi_records)
                if (poi_water_of(pr.flags) != PoiCategory::UNKNOWN) {
                    data.poi_water_importance.assign(data.poi_records.size(), 0);
                    break;
                }
            for (size_t i = 0; i < data.poi_records.size(); i++) {
                auto& pr = data.poi_records[i];
                PoiCategory cat = static_cast<PoiCategory>(pr.category);
                double base = category_base_importance(cat);
                const PoiCategory water = poi_water_of(pr.flags);

                // Wiki multiplier
                bool has_wp = (pr.flags & POI_FLAG_WIKIPEDIA) != 0;
                bool has_wd = (pr.flags & POI_FLAG_WIKIDATA) != 0;
                double wiki_mult = 1.0;
                if (!sitelinks_data.empty() && i < poi_qids.size() && poi_qids[i] > 0) {
                    uint16_t sl = lookup_sitelinks(poi_qids[i]);
                    if (sl > 0) {
                        // Smooth curve: 1 sitelink=1.2x, 10=1.8x, 50=2.9x, 200=3.6x
                        wiki_mult = 1.0 + std::log2(1.0 + sl) / 3.0;
                        pr.flags |= POI_FLAG_SITELINKS;
                    } else if (has_wp && has_wd) {
                        wiki_mult = 3.0;  // fallback to binary flags
                    } else if (has_wp) {
                        wiki_mult = 2.5;
                    } else if (has_wd) {
                        wiki_mult = 1.5;
                    }
                } else {
                    // No sitelinks data — use binary flags
                    if (has_wp && has_wd) wiki_mult = 3.0;
                    else if (has_wp) wiki_mult = 2.5;
                    else if (has_wd) wiki_mult = 1.5;
                }

                double raw = base * wiki_mult;
                double water_raw = category_base_importance(water) * wiki_mult;

                // Peak/volcano elevation scaling
                if ((cat == PoiCategory::PEAK || cat == PoiCategory::VOLCANO) && i < poi_elevations.size()) {
                    float ele = poi_elevations[i];
                    if (ele > 0) raw *= std::min((double)ele / 2000.0, 3.0);
                    else raw *= 0.5;
                }

                // Polygon area scaling, of the simplified quality's outline
                if (pr.vertex_count > 0 && pr.vertex_offset != NO_DATA) {
                    const uint32_t simplified = i < data.poi_simplified_counts.size() ? data.poi_simplified_counts[i] : 0;
                    const uint32_t at = pr.vertex_offset + (simplified ? pr.vertex_count : 0);
                    const uint32_t count = simplified ? simplified : pr.vertex_count;
                    // Approximate area in km² using shoelace formula
                    double area_deg2 = 0;
                    for (uint32_t j = 0; j < count; j++) {
                        uint32_t k = (j + 1) % count;
                        const auto& a = data.poi_vertices[at + j];
                        const auto& b = data.poi_vertices[at + k];
                        area_deg2 += (double)a.lng * b.lat - (double)b.lng * a.lat;
                    }
                    area_deg2 = std::abs(area_deg2) / 2.0;
                    double lat_mid = std::abs((double)pr.lat);
                    double deg_to_km = 111.32 * std::cos(lat_mid * M_PI / 180.0);
                    double area_km2 = area_deg2 * 111.32 * deg_to_km;
                    if (area_km2 > 0) {
                        raw *= std::min(1.0 + std::log2(1.0 + area_km2) / 4.0, 2.0);
                        water_raw *= std::min(1.0 + std::log2(1.0 + area_km2) / 4.0, 2.0);
                    }
                }

                pr.importance = static_cast<uint8_t>(std::max(1.0, std::min(255.0, raw)));
                if (water != PoiCategory::UNKNOWN)
                    data.poi_water_importance[i] = static_cast<uint8_t>(std::max(1.0, std::min(255.0, water_raw)));
            }
            std::cerr << "  POI importance computed" << std::endl;
        }
    }
}

// Sorts place nodes by (place_type, name_id, lat_bits, lng_bits).
inline void reorder_place_nodes(ParsedData& data) {
    if (!data.place_nodes.empty()) {
        size_t n = data.place_nodes.size();
        std::vector<uint32_t> order(n);
        std::iota(order.begin(), order.end(), 0);
        std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
            const auto& pa = data.place_nodes[a];
            const auto& pb = data.place_nodes[b];
            if (pa.place_type != pb.place_type) return pa.place_type < pb.place_type;
            if (pa.name_id != pb.name_id) return pa.name_id < pb.name_id;
            uint32_t la = float_bits(pa.lat), lb = float_bits(pb.lat);
            if (la != lb) return la < lb;
            uint32_t ga = float_bits(pa.lng), gb = float_bits(pb.lng);
            if (ga != gb) return ga < gb;
            if (data.place_osm_ids.size() == data.place_nodes.size())
                return data.place_osm_ids[a] < data.place_osm_ids[b];
            return false;
        });
        std::vector<uint32_t> old_to_new(n);
        for (uint32_t i = 0; i < n; i++) old_to_new[order[i]] = i;
        std::vector<PlaceNode> sorted(n);
        for (uint32_t i = 0; i < n; i++) sorted[i] = data.place_nodes[order[i]];
        // Reorder place_osm_ids in lockstep
        if (data.place_osm_ids.size() == n) {
            std::vector<uint64_t> new_osm(n);
            for (uint32_t i = 0; i < n; i++) new_osm[i] = data.place_osm_ids[order[i]];
            data.place_osm_ids = std::move(new_osm);
        }
        data.place_nodes = std::move(sorted);
        for (auto& p : data.sorted_place_cells) p.item_id = old_to_new[p.item_id];
        auto cmp = cell_item_less;
        std::sort(data.sorted_place_cells.begin(), data.sorted_place_cells.end(), cmp);
        std::cerr << "  Place nodes sorted: " << n << std::endl;
    }
}

}  // namespace reorder_ref
