#include "s2_helpers.h"
#include "admin_cover.h"
#include "geometry.h"
#include "country_code.h"
#include "exact_pip.h"
#include "parallel.h"
#include "segment_rect.h"
#include "vertex_pack.h"

#include <algorithm>
#include <cmath>
#include <iostream>
#include <memory>

#include <s2/s2cell.h>
#include <s2/s2coords.h>
#include <s2/s2latlng.h>
#include <s2/s2region_coverer.h>
#include <s2/s2polyline.h>
#include <s2/s2polygon.h>
#include <s2/s2loop.h>

// --- S2 cell level globals ---

int kStreetCellLevel = 17;
int kAdminCellLevel = 10;
int kMaxAdminLevel = 0;  // 0 means no filtering

// --- cover_edge ---

// The cells a fixed-level S2RegionCoverer covers the edge p1-p2 with: its
// descent, from the same starting cells, into each child the edge
// MayIntersect()s down to the street level. The coverer spends most of an
// edge's time in MayIntersect, so here the cell's face (u,v), where the edge
// is a straight segment, answers it (segment_meets_rect), and the S2 test
// runs only where rounding could flip the answer.
static void cover_long_edge(const S2Point& p1, const S2Point& p2, std::vector<S2CellId>& out) {
    thread_local S2RegionCoverer start_coverer = []() {
        // What S2RegionCoverer::GetInitialCandidates starts from.
        S2RegionCoverer::Options options;
        options.set_max_cells(4);
        options.set_max_level(kStreetCellLevel);
        return S2RegionCoverer(options);
    }();
    // A face's (u,v) is a central projection, well conditioned only for
    // points well inside the face's hemisphere.
    static constexpr double kMinFaceCosine = 0.1;

    std::vector<S2Point> points = {p1, p2};
    S2Polyline polyline(points);
    thread_local std::vector<S2CellId> start;
    start_coverer.GetFastCovering(polyline, &start);

    struct Cell { int i, j, level; };
    thread_local std::vector<Cell> pending;
    for (S2CellId id : start) {
        int i, j;
        const int face = id.ToFaceIJOrientation(&i, &j, nullptr);
        const S2Point norm = S2::GetNorm(face);
        const bool planar = p1.DotProd(norm) > kMinFaceCosine && p2.DotProd(norm) > kMinFaceCosine;
        R2Point a, b;
        if (planar) {
            S2::ValidFaceXYZtoUV(face, p1, &a);
            S2::ValidFaceXYZtoUV(face, p2, &b);
        }
        const int size = S2CellId::GetSizeIJ(id.level());
        pending.assign(1, Cell{i & -size, j & -size, id.level()});
        while (!pending.empty()) {
            const Cell c = pending.back();
            pending.pop_back();
            const int cell_size = S2CellId::GetSizeIJ(c.level);
            SegmentRect meets = SegmentRect::Unsure;
            if (planar) {
                meets = segment_meets_rect(a[0], a[1], b[0], b[1],
                    S2::STtoUV(S2::IJtoSTMin(c.i)), S2::STtoUV(S2::IJtoSTMin(c.i + cell_size)),
                    S2::STtoUV(S2::IJtoSTMin(c.j)), S2::STtoUV(S2::IJtoSTMin(c.j + cell_size)));
            }
            if (meets == SegmentRect::Disjoint) continue;
            auto cell_id = [&] { return S2CellId::FromFaceIJ(face, c.i, c.j).parent(c.level); };
            if (meets == SegmentRect::Unsure && !polyline.MayIntersect(S2Cell(cell_id()))) continue;
            if (c.level >= kStreetCellLevel) {
                out.push_back(cell_id());
                continue;
            }
            const int half = cell_size >> 1;
            for (int k = 0; k < 4; k++)
                pending.push_back({c.i + (k & 1) * half, c.j + (k >> 1) * half, c.level + 1});
        }
    }
    // The coverer's answer is a normalized cell union: sorted, each cell once.
    std::sort(out.begin(), out.end());
    out.erase(std::unique(out.begin(), out.end()), out.end());
}

void cover_edge(S2CellId c1, S2CellId c2, double lat1, double lng1, double lat2, double lng2,
                std::vector<S2CellId>& out) {
    out.clear();

    // Same cell — most common case for short edges
    if (c1 == c2) {
        out.push_back(c1);
        return;
    }

    // Adjacent cells — check midpoint
    S2CellId cm = S2CellId(S2LatLng::FromDegrees((lat1+lat2)/2, (lng1+lng2)/2)).parent(kStreetCellLevel);
    if (cm == c1 || cm == c2) {
        out.push_back(c1);
        out.push_back(c2);
        return;
    }

    // Longer edge — cover the geodesic as S2RegionCoverer does
    S2Point p1 = S2LatLng::FromDegrees(lat1, lng1).ToPoint();
    S2Point p2 = S2LatLng::FromDegrees(lat2, lng2).ToPoint();
    if (p1 == p2) { out.push_back(c1); return; }
    cover_long_edge(p1, p2, out);
}


S2CellId point_to_cell(double lat, double lng) {
    return S2CellId(S2LatLng::FromDegrees(lat, lng)).parent(kStreetCellLevel);
}

// --- cover_polygon ---

// A closed ring's S2 loop, normalized to enclose less than half the sphere;
// null below 3 distinct vertices.
static std::unique_ptr<S2Loop> ring_loop(const std::pair<double,double>* ring, size_t count) {
    std::vector<S2Point> points;
    points.reserve(count);
    for (size_t k = 0; k < count; k++) {
        S2Point p = S2LatLng::FromDegrees(ring[k].first, ring[k].second).ToPoint();
        if (!points.empty() && points.back() == p) continue;
        points.push_back(p);
    }
    if (points.size() > 1 && points.front() == points.back()) {
        points.pop_back();
    }
    if (points.size() < 3) return nullptr;
    auto loop = std::make_unique<S2Loop>(points, S2Debug::DISABLE);
    loop->Normalize();
    return loop;
}

// The cells of the ring as the server's ray cast takes it (lib.rs
// point_in_polygon: straight lat/lng edges, even-odd), for a ring S2 refuses:
// one that crosses or touches itself, or has under 3 distinct vertices. The
// admin index's covering (admin_cover.h) of the vertices as the POI files
// store them (vertex_pack.h): every cell within reach of an edge, and every
// cell the ray cast holds whole, flagged. The stored outline is unchanged.
// The vertices on the grid their span takes (plan_polygon), or with
// `exact_grid` on the exact dirs' grid, which keeps each as it is
// (plan_polygon_exact).
static std::vector<std::pair<S2CellId, bool>> straight_edge_cells(const std::vector<std::pair<double,double>>& vertices,
                                                                  int level, bool exact_grid = false) {
    if (vertices.empty()) return {};
    const PolygonPacking packing = exact_grid ? plan_polygon_exact(vertices.data(), vertices.size())
                                              : plan_polygon(vertices.data(), vertices.size());
    std::vector<uint8_t> packed(packing.bytes);
    pack_polygon(packed.data(), packing, vertices.data(), vertices.size());
    std::vector<PackedLocation> ring;
    ring.reserve(vertices.size() + 1);
    for (const NodeCoord& v : unpack_polygon(packed.data(), vertices.size())) ring.push_back(point_e7(v.lat, v.lng));
    if (ring.back() != ring.front()) ring.push_back(ring.front());
    std::vector<uint64_t> boundary;
    admin_arc_cells(ring.data(), static_cast<uint32_t>(ring.size()), level, ADMIN_COVER_REACH_RAD, boundary);
    const RingSpan span{0, static_cast<uint32_t>(ring.size())};
    std::vector<std::pair<S2CellId, bool>> out;
    for (const auto& [cell, interior] : admin_polygon_cells(boundary, ring.data(), &span, 1, level))
        out.emplace_back(S2CellId(cell), interior);
    // Every vertex one point on the files' grid: the point's cell, as a point POI's.
    if (out.empty()) out.emplace_back(S2CellId(S2LatLng::FromE7(ring[0].lat_e7, ring[0].lon_e7)).parent(level), false);
    return out;
}

std::vector<std::pair<S2CellId, bool>> cover_polygon(const std::vector<std::pair<double,double>>& vertices, int level,
                                                     bool* by_edges) {
    if (by_edges) *by_edges = false;
    const auto refused = [&] {
        if (by_edges) *by_edges = true;
        return straight_edge_cells(vertices, level);
    };
    auto outer = ring_loop(vertices.data(), vertices.size());
    if (!outer) return refused();

    S2Error error;
    // Validate through the polygon: for one loop of 3+ vertices
    // S2Polygon::FindValidationError runs exactly S2Loop's checks (the
    // empty-loop, orientation and nesting checks cannot fire), on the shape
    // index the coverer reuses instead of a second index for the loop alone.
    const S2Polygon polygon(std::move(outer), S2Debug::DISABLE);
    if (polygon.FindValidationError(&error)) return refused();

    S2RegionCoverer::Options options;
    options.set_max_level(level);
    options.set_max_cells(MAX_S2_CELLS_PER_POLY);

    S2RegionCoverer coverer(options);
    S2CellUnion covering = coverer.GetCovering(polygon);
    S2CellUnion interior = coverer.GetInteriorCovering(polygon);

    std::unordered_set<uint64_t> interior_set;
    for (const auto& cell : interior.cell_ids()) {
        if (cell.level() <= level) {
            auto begin = cell.range_min().parent(level);
            auto end = cell.range_max().parent(level);
            for (auto c = begin; c != end; c = c.next()) {
                interior_set.insert(c.id());
            }
            interior_set.insert(end.id());
        } else {
            interior_set.insert(cell.parent(level).id());
        }
    }

    std::vector<std::pair<S2CellId, bool>> result;
    for (const auto& cell : covering.cell_ids()) {
        if (cell.level() <= level) {
            auto begin = cell.range_min().parent(level);
            auto end = cell.range_max().parent(level);
            for (auto c = begin; c != end; c = c.next()) {
                result.emplace_back(c, interior_set.count(c.id()) > 0);
            }
            result.emplace_back(end, interior_set.count(end.id()) > 0);
        } else {
            auto parent = cell.parent(level);
            result.emplace_back(parent, interior_set.count(parent.id()) > 0);
        }
    }

    std::sort(result.begin(), result.end(), [](const auto& a, const auto& b) {
        return a.first < b.first;
    });
    auto it = result.begin();
    for (auto curr = result.begin(); curr != result.end(); ) {
        auto next = curr + 1;
        bool is_interior = curr->second;
        while (next != result.end() && next->first == curr->first) {
            is_interior = is_interior || next->second;
            ++next;
        }
        *it = {curr->first, is_interior};
        ++it;
        curr = next;
    }
    result.erase(it, result.end());
    return result;
}

std::vector<std::pair<S2CellId, bool>> cover_exact_outline(const std::vector<std::pair<double,double>>& vertices,
                                                           int level, bool* by_edges) {
    bool refused = false;
    const auto cells = cover_polygon(vertices, level, &refused);
    if (by_edges) *by_edges = refused;
    if (!refused) return cells;
    // Both forms' straight-edge cells, each ascending and once: every cell
    // either lists, flagged where both flag it.
    const auto exact = straight_edge_cells(vertices, level, true);
    std::vector<std::pair<S2CellId, bool>> out;
    out.reserve(cells.size() + exact.size());
    size_t a = 0, b = 0;
    while (a < cells.size() || b < exact.size()) {
        if (b == exact.size() || (a < cells.size() && cells[a].first < exact[b].first)) {
            out.emplace_back(cells[a++].first, false);
        } else if (a == cells.size() || exact[b].first < cells[a].first) {
            out.emplace_back(exact[b++].first, false);
        } else {
            out.emplace_back(cells[a].first, cells[a].second && exact[b].second);
            a++, b++;
        }
    }
    return out;
}

// --- add_addr_point ---

void add_addr_point(ParsedData& data, double lat, double lng,
                    const char* housenumber, const char* street,
                    const char* postcode, const char* city,
                    uint64_t& addr_count_total,
                    uint64_t osm_id_packed,
                    const NodeCoord* polygon_vertices,
                    uint32_t polygon_vertex_count) {
    uint32_t street_id = (street && street[0])
        ? data.string_pool.intern(street)
        : NO_DATA;
    uint32_t housenumber_id = data.string_pool.intern(housenumber);
    uint32_t pc_id = (postcode && postcode[0])
        ? data.string_pool.intern(postcode) : NO_DATA;
    uint32_t city_id = (city && city[0]) ? data.string_pool.intern(city) : NO_DATA;
    // addr:city goes to the postal cities' pool too, which no file holds.
    uint32_t vote_city_id = (city && city[0]) ? data.postal_vote_pool.intern(city) : NO_DATA;
    append_addr_point(data, lat, lng, housenumber_id, street_id, pc_id, city_id,
                      point_to_cell(lat, lng), osm_id_packed,
                      polygon_vertices, polygon_vertex_count, vote_city_id);

    addr_count_total++;
    if (addr_count_total % 1000000 == 0) {
        std::cerr << "Collected " << addr_count_total / 1000000 << "M addresses..." << std::endl;
    }
}

void append_addr_point(ParsedData& data, double lat, double lng,
                       uint32_t housenumber_id, uint32_t street_id, uint32_t postcode_id,
                       uint32_t city_id, S2CellId cell, uint64_t osm_id_packed,
                       const NodeCoord* polygon_vertices,
                       uint32_t polygon_vertex_count,
                       uint32_t vote_city_id) {
    uint32_t vertex_offset = NO_DATA;
    uint32_t vertex_count = 0;
    if (polygon_vertices && polygon_vertex_count > 0) {
        vertex_offset = static_cast<uint32_t>(data.addr_vertices.size());
        vertex_count = polygon_vertex_count;
        data.addr_vertices.insert(data.addr_vertices.end(),
            polygon_vertices, polygon_vertices + polygon_vertex_count);
    }
    put_addr_point(data, grow_addr_points(data, 1), static_cast<float>(lat), static_cast<float>(lng),
                   housenumber_id, street_id, postcode_id, city_id, cell.id(), osm_id_packed,
                   vertex_offset, vertex_count, vote_city_id);
}

// --- add_admin_polygon ---

void add_admin_polygon(ParsedData& data,
                       const std::vector<PackedLocation>& ring,
                       const char* name, uint8_t admin_level,
                       const char* country_code,
                       uint8_t place_type_override,
                       int64_t osm_way_id) {
    auto vertices = ring;
    canonicalize_ring_rotation(vertices);

    uint32_t poly_id = static_cast<uint32_t>(data.admin_polygons.size());
    AdminPolygon poly;
    memset(&poly, 0, sizeof(poly)); // zero ALL bytes including padding
    poly.name_id = data.string_pool.intern(name);
    poly.own_name_id = NO_DATA;
    poly.admin_level = admin_level;
    poly.place_type_override = place_type_override;
    // Its one member way runs along the whole ring, however it is rotated.
    std::vector<std::vector<WayRun>> runs;
    if (osm_way_id != 0 && vertices.size() >= 2)
        runs.push_back({{osm_way_id, static_cast<uint32_t>(vertices.size() - 1)}});
    data.admin_exact_rings.append(vertices, {}, runs);
    poly.area = data.admin_exact_rings.area(poly_id);
    poly.country_code = (country_code && country_code[0] && country_code[1])
        ? pack_tag_country_code(country_code[0], country_code[1])
        : 0;
    data.admin_polygons.push_back(poly);
    // Strategy-2 stable identity, packed like addr/poi: top 8 bits =
    // ObjectType, bottom 56 bits = stable id. A closed-way admin's
    // stable identity is its OSM way id (OSM_WAY). Without a unique id
    // every closed-way admin previously collided on (SYNTHETIC, 0) in
    // the IdAllocator, so only one could ever reuse a prev slot and the
    // rest tombstoned + re-allocated on every build — the dominant
    // source of admin_entries / way_parents churn at planet scale
    // (~84k spurious tombstones). A way id (OSM_WAY type) makes each
    // unique and stable. Fall back to 0 (treated as SYNTHETIC) only
    // if no way id was supplied.
    if (osm_way_id != 0) {
        data.admin_osm_ids.push_back(
            (static_cast<uint64_t>(gc::id_alloc::ObjectType::OSM_WAY) << 56) |
            (static_cast<uint64_t>(osm_way_id) & 0x00FFFFFFFFFFFFFFull));
    } else {
        data.admin_osm_ids.push_back(0);
    }

}
