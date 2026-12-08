#include "island_outlines.h"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <memory>
#include <mutex>
#include <utility>

#include <s2/s1angle.h>
#include <s2/s2buffer_operation.h>
#include <s2/s2cell.h>
#include <s2/s2cell_id.h>
#include <s2/s2cell_union.h>
#include <s2/s2closest_edge_query.h>
#include <s2/s2convex_hull_query.h>
#include <s2/s2edge_distances.h>
#include <s2/s2builder.h>
#include <s2/s2builderutil_s2polygon_layer.h>
#include <s2/s2builderutil_snap_functions.h>
#include <s2/s2error.h>
#include <s2/s2latlng.h>
#include <s2/s2latlng_rect.h>
#include <s2/s2loop.h>
#include <s2/s2polygon.h>
#include <s2/s2region_coverer.h>

#include "exact_pip.h"
#include "parallel.h"

namespace land {
namespace {

using Ring = std::vector<PackedLocation>;
using Rings = std::vector<Ring>;

S1Angle metres(double m) { return S1Angle::Radians(m / kEarthRadiusM); }
double square_metres(const S2Polygon& p) { return p.GetArea() * kEarthRadiusM * kEarthRadiusM; }

// The ring's vertices but its closing one, each once in a row.
Ring open_ring(const PackedLocation* v, uint32_t n) {
    Ring out;
    for (uint32_t i = 0; i < n; i++)
        if (out.empty() || out.back() != v[i]) out.push_back(v[i]);
    while (out.size() > 1 && out.back() == out.front()) out.pop_back();
    return out;
}

// Twice the ring's signed area in (lng, lat): positive counterclockwise.
double lnglat_area2(const Ring& r) {
    double a = 0;
    for (size_t i = 0, j = r.size() - 1; i < r.size(); j = i++)
        a += double(r[j].lon_e7) * r[i].lat_e7 - double(r[i].lon_e7) * r[j].lat_e7;
    return a;
}

// Polygon p of the store as an S2 polygon, each ring a loop counterclockwise
// (InitNested makes the inner ones holes); none where S2 won't take it.
std::unique_ptr<S2Polygon> island_polygon(const AdminExactRings& islands, uint32_t p) {
    std::vector<std::unique_ptr<S2Loop>> loops;
    const RingSpan* rings = islands.rings_of(p);
    for (uint32_t r = 0; r < islands.polygons[p].ring_count; r++) {
        Ring ring = open_ring(islands.vertices.data() + rings[r].begin, rings[r].count);
        if (ring.size() < 3) return nullptr;
        const double area2 = lnglat_area2(ring);
        if (area2 == 0) return nullptr;
        if (area2 < 0) std::reverse(ring.begin(), ring.end());
        std::vector<S2Point> points;
        points.reserve(ring.size());
        for (PackedLocation v : ring) points.push_back(S2LatLng::FromE7(v.lat_e7, v.lon_e7).ToPoint());
        auto loop = std::make_unique<S2Loop>(points, S2Debug::DISABLE);
        if (!loop->IsValid()) return nullptr;
        loops.push_back(std::move(loop));
    }
    if (loops.empty()) return nullptr;
    auto polygon = std::make_unique<S2Polygon>();
    polygon->set_s2debug_override(S2Debug::DISABLE);
    polygon->InitNested(std::move(loops));
    if (!polygon->IsValid()) return nullptr;
    return polygon;
}

// The polygon with its edges split into pieces of kOutlineMaxEdgeM at most:
// the reader's straight lines between e7 points then run along its geodesic
// edges, within a few metres.
std::unique_ptr<S2Polygon> densified(const S2Polygon& in) {
    std::vector<std::unique_ptr<S2Loop>> loops;
    for (int i = 0; i < in.num_loops(); i++) {
        const S2Loop& loop = *in.loop(i);
        std::vector<S2Point> points;
        for (int k = 0; k < loop.num_vertices(); k++) {
            const S2Point& a = loop.vertex(k);
            const S2Point& b = loop.vertex(k + 1);
            points.push_back(a);
            const int pieces = static_cast<int>(std::ceil(S1Angle(a, b).radians() * kEarthRadiusM / kOutlineMaxEdgeM));
            for (int j = 1; j < pieces; j++) points.push_back(S2::Interpolate(a, b, double(j) / pieces));
        }
        auto out = std::make_unique<S2Loop>(points, S2Debug::DISABLE);
        out->Normalize();
        loops.push_back(std::move(out));
    }
    auto polygon = std::make_unique<S2Polygon>();
    polygon->set_s2debug_override(S2Debug::DISABLE);
    polygon->InitNested(std::move(loops));
    if (!polygon->IsValid()) return nullptr;
    return polygon;
}

// The island buffered by `distance` metres and simplified onto the grid
// with the snap radius at kOutlineSnapFraction of it.
std::unique_ptr<S2Polygon> outline_at(const S2Polygon& island, double distance) {
    S2Polygon buffer;
    buffer.set_s2debug_override(S2Debug::DISABLE);
    {
        S2BufferOperation::Options options(metres(distance));
        options.set_circle_segments(kOutlineCircleSegments);
        S2BufferOperation op(std::make_unique<s2builderutil::S2PolygonLayer>(&buffer), options);
        S2Polygon::Shape shape(&island);
        op.AddShape(shape);
        S2Error error;
        if (!op.Build(&error)) return nullptr;
    }
    s2builderutil::IntLatLngSnapFunction snap(kOutlineGridExponent);
    const S1Angle radius = metres(distance * kOutlineSnapFraction);
    if (radius > snap.snap_radius()) snap.set_snap_radius(radius);
    S2Builder::Options options(snap);
    options.set_simplify_edge_chains(true);
    S2Builder builder(options);
    auto out = std::make_unique<S2Polygon>();
    out->set_s2debug_override(S2Debug::DISABLE);
    builder.StartLayer(std::make_unique<s2builderutil::S2PolygonLayer>(out.get()));
    builder.AddPolygon(buffer);
    S2Error error;
    if (!builder.Build(&error) || !out->IsValid() || out->is_empty()) return nullptr;
    return densified(*out);
}

bool near_an_edge_of_the_map(const S2Polygon& p) {
    const S2LatLngRect bound = p.GetRectBound();
    const double margin = kOutlineEdgeMarginDeg;
    return bound.lng().is_inverted() || bound.lng().is_full() || bound.lng_hi().degrees() > 180 - margin ||
           bound.lng_lo().degrees() < -180 + margin || bound.lat_hi().degrees() > 90 - margin ||
           bound.lat_lo().degrees() < -90 + margin;
}

PackedLocation e7_of(const S2Point& p) {
    const S2LatLng ll(p);
    // Snapped to whole 1e-5 degrees: rounded there, then given in e7.
    const int64_t step = kSimplifiedGridE7;
    return {static_cast<int32_t>(std::llround(ll.lat().degrees() * 1e7 / step) * step),
            static_cast<int32_t>(std::llround(ll.lng().degrees() * 1e7 / step) * step)};
}

// The loops of `polygon` that hold `inside` (the deepest shell holding it and
// its holes), as closed e7 rings, the shell first. Empty when none holds it.
Rings part_holding(const S2Polygon& polygon, const S2Point& inside, size_t& others) {
    int best = -1;
    for (int i = 0; i < polygon.num_loops(); i++) {
        const S2Loop& loop = *polygon.loop(i);
        if (loop.depth() % 2 == 0 && loop.Contains(inside) && (best < 0 || loop.depth() > polygon.loop(best)->depth()))
            best = i;
    }
    others = 0;
    for (int i = 0; i < polygon.num_loops(); i++) others += polygon.loop(i)->depth() == 0;
    if (best < 0) return {};
    others -= 1;
    Rings out;
    auto add = [&](const S2Loop& loop) {
        Ring ring;
        for (int k = 0; k < loop.num_vertices(); k++) {
            const PackedLocation v = e7_of(loop.vertex(k));
            if (ring.empty() || ring.back() != v) ring.push_back(v);
        }
        while (ring.size() > 1 && ring.back() == ring.front()) ring.pop_back();
        if (ring.size() < 3) return;
        ring.push_back(ring.front());
        out.push_back(std::move(ring));
    };
    const int depth = polygon.loop(best)->depth();
    add(*polygon.loop(best));
    if (out.empty()) return {};
    for (int i = best + 1; i <= polygon.GetLastDescendant(best); i++)
        if (polygon.loop(i)->depth() == depth + 1) add(*polygon.loop(i));
    return out;
}

// A point inside polygon p of the store, off its edges: the middle of the
// widest stretch inside it along the parallel through the middle of its
// outer ring's box; its first vertex where none is found.
PackedLocation inner_point(const AdminExactRings& islands, uint32_t p) {
    const RingSpan* rings = islands.rings_of(p);
    const PackedLocation* v = islands.vertices.data();
    const ExactRingBox box = exact_ring_box(v + rings[0].begin, rings[0].count);
    const double lat = (double(box.lat_lo) + box.lat_hi) / 2 + 0.5;
    std::vector<double> xs;
    for (uint32_t r = 0; r < islands.polygons[p].ring_count; r++)
        for (uint32_t k = 1; k < rings[r].count; k++) {
            const PackedLocation a = v[rings[r].begin + k - 1], b = v[rings[r].begin + k];
            if ((a.lat_e7 > lat) == (b.lat_e7 > lat)) continue;
            xs.push_back(a.lon_e7 + (lat - a.lat_e7) * (double(b.lon_e7) - a.lon_e7) / (double(b.lat_e7) - a.lat_e7));
        }
    std::sort(xs.begin(), xs.end());
    double best = -1, at = 0;
    for (size_t k = 0; k + 1 < xs.size(); k += 2)
        if (xs[k + 1] - xs[k] > best) {
            best = xs[k + 1] - xs[k];
            at = (xs[k] + xs[k + 1]) / 2;
        }
    if (best <= 0) return v[rings[0].begin];
    return {static_cast<int32_t>(std::lround(lat)), static_cast<int32_t>(std::lround(at))};
}

// Whether the outline covers every vertex of polygon p's rings, as the
// reader's straight e7 lines have it.
bool covers_island(const Rings& outline, const AdminExactRings& islands, uint32_t p) {
    std::vector<NestedPolygon<PackedLocation>> polygons(1);
    polygons[0].outer = outline[0];
    polygons[0].holes.assign(outline.begin() + 1, outline.end());
    const RingSpan* rings = islands.rings_of(p);
    for (uint32_t r = 0; r < islands.polygons[p].ring_count; r++)
        for (uint32_t k = 0; k < rings[r].count; k++)
            if (!exact_polygons_cover(polygons, islands.vertices[rings[r].begin + k])) return false;
    return true;
}

Rings snap_outline(const Rings& rings, const s2builderutil::IntLatLngSnapFunction& grid) {
    Rings out;
    out.reserve(rings.size());
    for (const Ring& ring : rings) {
        Ring snapped;
        snapped.reserve(ring.size());
        for (const PackedLocation v : ring) {
            const auto p = e7_of(grid.SnapPoint(S2LatLng::FromE7(v.lat_e7, v.lon_e7).ToPoint()));
            if (snapped.empty() || snapped.back() != p) snapped.push_back(p);
        }
        if (snapped.size() < 4) return {};
        const auto before = exact_ring_area2(ring.data(), ring.size());
        const auto after = exact_ring_area2(snapped.data(), snapped.size());
        if (!after || (before < 0) != (after < 0)) return {};
        out.push_back(std::move(snapped));
    }
    return out;
}

std::unique_ptr<S2Polygon> outline_shape(const Rings& rings) {
    std::vector<std::unique_ptr<S2Loop>> loops;
    for (const Ring& ring : rings) {
        std::vector<S2Point> points;
        for (size_t i = 0; i + 1 < ring.size(); i++)
            points.push_back(S2LatLng::FromE7(ring[i].lat_e7, ring[i].lon_e7).ToPoint());
        auto loop = std::make_unique<S2Loop>(points, S2Debug::DISABLE);
        loop->Normalize();
        loops.push_back(std::move(loop));
    }
    auto shape = std::make_unique<S2Polygon>();
    shape->set_s2debug_override(S2Debug::DISABLE);
    shape->InitNested(std::move(loops));
    if (!shape->IsValid()) return nullptr;
    return shape;
}

Rings rings_of(const AdminExactRings& islands, uint32_t p) {
    Rings out;
    const RingSpan* rings = islands.rings_of(p);
    for (uint32_t r = 0; r < islands.polygons[p].ring_count; r++)
        out.emplace_back(islands.vertices.begin() + rings[r].begin,
                         islands.vertices.begin() + rings[r].begin + rings[r].count);
    return out;
}

// The polygons whose bounds meet, filed by whole degree.
class Buckets {
public:
    void add(uint32_t id, const S2LatLngRect& r) {
        for_cells(r, [&](uint32_t cell) { cells_.emplace_back(cell, id); });
    }
    void seal() {
        std::sort(cells_.begin(), cells_.end());
        cells_.erase(std::unique(cells_.begin(), cells_.end()), cells_.end());
    }
    template <class Fn>
    void near(const S2LatLngRect& r, std::vector<uint32_t>& scratch, Fn fn) const {
        scratch.clear();
        for_cells(r, [&](uint32_t cell) {
            auto it = std::lower_bound(cells_.begin(), cells_.end(), std::make_pair(cell, uint32_t(0)));
            for (; it != cells_.end() && it->first == cell; ++it) scratch.push_back(it->second);
        });
        std::sort(scratch.begin(), scratch.end());
        scratch.erase(std::unique(scratch.begin(), scratch.end()), scratch.end());
        for (uint32_t id : scratch) fn(id);
    }

private:
    template <class Fn>
    static void for_cells(const S2LatLngRect& r, Fn fn) {
        if (r.is_empty()) return;
        const int lat0 = std::max(static_cast<int>(std::floor(r.lat_lo().degrees())) + 90, 0);
        const int lat1 = std::min(static_cast<int>(std::floor(r.lat_hi().degrees())) + 90, 179);
        auto span = [&](double lo, double hi) {
            const int lng0 = std::max(static_cast<int>(std::floor(lo)) + 180, 0);
            const int lng1 = std::min(static_cast<int>(std::floor(hi)) + 180, 359);
            for (int a = lat0; a <= lat1; a++)
                for (int g = lng0; g <= lng1; g++) fn(static_cast<uint32_t>(a * 360 + g));
        };
        // A box across the antimeridian, or one S2 starts at its 180.
        if (r.lng().is_inverted()) {
            span(r.lng_lo().degrees(), 180);
            span(-180, r.lng_hi().degrees());
        } else {
            span(r.lng_lo().degrees(), r.lng_hi().degrees());
        }
    }
    std::vector<std::pair<uint32_t, uint32_t>> cells_;
};

// Polygon p's outer ring's box, grown by kIslandBoxMarginDeg, within the map.
S2LatLngRect box_of(const AdminExactRings& islands, uint32_t p) {
    const RingSpan& outer = islands.rings_of(p)[0];
    const ExactRingBox b = exact_ring_box(islands.vertices.data() + outer.begin, outer.count);
    const double m = kIslandBoxMarginDeg;
    return S2LatLngRect(S2LatLng::FromDegrees(std::max(b.lat_lo / 1e7 - m, -90.0), std::max(b.lng_lo / 1e7 - m, -180.0)),
                        S2LatLng::FromDegrees(std::min(b.lat_hi / 1e7 + m, 90.0), std::min(b.lng_hi / 1e7 + m, 180.0)));
}

// Polygon p built by S2Builder from its rings' edges, the outer one
// counterclockwise and the holes clockwise, which splits a ring into loops
// where it touches itself; none where that isn't valid either.
std::unique_ptr<S2Polygon> rebuilt_polygon(const AdminExactRings& islands, uint32_t p) {
    S2Builder builder{S2Builder::Options()};
    auto out = std::make_unique<S2Polygon>();
    out->set_s2debug_override(S2Debug::DISABLE);
    builder.StartLayer(std::make_unique<s2builderutil::S2PolygonLayer>(out.get()));
    const RingSpan* rings = islands.rings_of(p);
    for (uint32_t r = 0; r < islands.polygons[p].ring_count; r++) {
        Ring ring = open_ring(islands.vertices.data() + rings[r].begin, rings[r].count);
        const double area2 = ring.size() < 3 ? 0 : lnglat_area2(ring);
        if (area2 == 0) continue;
        if ((area2 < 0) == (r == 0)) std::reverse(ring.begin(), ring.end());
        for (size_t i = 0; i < ring.size(); i++)
            builder.AddEdge(S2LatLng::FromE7(ring[i].lat_e7, ring[i].lon_e7).ToPoint(),
                            S2LatLng::FromE7(ring[(i + 1) % ring.size()].lat_e7, ring[(i + 1) % ring.size()].lon_e7).ToPoint());
    }
    S2Error error;
    if (!builder.Build(&error) || out->is_empty() || !out->IsValid() || out->GetArea() > 2 * M_PI) return nullptr;
    return out;
}

// A polygon round every vertex of polygon p: their convex hull, or for a
// hull of under three distinct points, `box`.
std::unique_ptr<S2Polygon> hull_polygon(const AdminExactRings& islands, uint32_t p, const S2LatLngRect& box) {
    S2ConvexHullQuery query;
    const RingSpan* rings = islands.rings_of(p);
    for (uint32_t r = 0; r < islands.polygons[p].ring_count; r++)
        for (uint32_t k = 0; k < rings[r].count; k++) {
            const PackedLocation v = islands.vertices[rings[r].begin + k];
            query.AddPoint(S2LatLng::FromE7(v.lat_e7, v.lon_e7).ToPoint());
        }
    std::unique_ptr<S2Loop> loop = query.GetConvexHull();
    if (!loop || loop->is_empty() || loop->is_full() || !loop->IsValid()) {
        const std::vector<S2Point> corners = {box.GetVertex(0).ToPoint(), box.GetVertex(1).ToPoint(),
                                              box.GetVertex(2).ToPoint(), box.GetVertex(3).ToPoint()};
        loop = std::make_unique<S2Loop>(corners, S2Debug::DISABLE);
        loop->Normalize();
    }
    auto out = std::make_unique<S2Polygon>(std::move(loop), S2Debug::DISABLE);
    return out;
}

// `part`, which lies in `cell`, cut by the cell's children in turn until a
// piece has kIslandPieceVertices vertices at most or its cell is at
// kIslandPieceMaxLevel.
void cut_pieces(std::unique_ptr<S2Polygon> part, S2CellId cell, std::vector<ShapePiece>& out) {
    if (part->num_vertices() <= kIslandPieceVertices || cell.level() >= kIslandPieceMaxLevel) {
        const S2LatLngRect bound = part->GetRectBound();
        out.push_back({bound, std::move(part)});
        return;
    }
    for (S2CellId child = cell.child_begin(); child != cell.child_end(); child = child.next()) {
        const S2Polygon square{S2Cell(child)};
        auto piece = std::make_unique<S2Polygon>();
        piece->set_s2debug_override(S2Debug::DISABLE);
        piece->InitToIntersection(*part, square);
        if (!piece->is_empty()) cut_pieces(std::move(piece), child, out);
    }
}

// The pieces of a polygon of more than kIslandPieceVertices vertices; none
// for a smaller one.
std::vector<ShapePiece> pieces_of(const S2Polygon& shape) {
    std::vector<ShapePiece> out;
    if (shape.num_vertices() <= kIslandPieceVertices) return out;
    S2RegionCoverer coverer;
    coverer.mutable_options()->set_max_cells(kIslandPieceCoverCells);
    for (S2CellId cell : coverer.GetCovering(shape.GetRectBound())) {
        const S2Polygon square{S2Cell(cell)};
        auto part = std::make_unique<S2Polygon>();
        part->set_s2debug_override(S2Debug::DISABLE);
        part->InitToIntersection(shape, square);
        if (!part->is_empty()) cut_pieces(std::move(part), cell, out);
    }
    return out;
}

// Calls fn on `whole`, or where it has pieces, on those whose bounds meet
// `reach`.
template <class Fn>
void parts_near(const S2Polygon& whole, const std::vector<ShapePiece>& pieces, const S2LatLngRect& reach, Fn fn) {
    if (pieces.empty()) {
        if (whole.GetRectBound().Intersects(reach)) fn(whole);
        return;
    }
    for (const ShapePiece& piece : pieces)
        if (piece.bound.Intersects(reach)) fn(*piece.polygon);
}

}  // namespace

IslandShapes::IslandShapes(const AdminExactRings& islands)
    : islands_(islands), box_(islands.polygons.size(), S2LatLngRect::Empty()),
      once_(new std::once_flag[islands.polygons.size()]), pieces_once_(new std::once_flag[islands.polygons.size()]),
      islands_of_(islands.polygons.size()), hulls_of_(islands.polygons.size()), pieces_(islands.polygons.size()) {
    for (uint32_t p = 0; p < islands.polygons.size(); p++)
        if (islands.polygons[p].ring_count) box_[p] = box_of(islands, p);
}

IslandShapes::~IslandShapes() = default;

const S2Polygon* IslandShapes::island(uint32_t p) const {
    make(p);
    return islands_of_[p].get();
}

const S2Polygon* IslandShapes::cover(uint32_t p) const {
    make(p);
    return islands_of_[p] ? islands_of_[p].get() : hulls_of_[p].get();
}

const std::vector<ShapePiece>& IslandShapes::pieces(uint32_t p) const {
    const S2Polygon* whole = cover(p);
    std::call_once(pieces_once_[p], [&] { pieces_[p] = pieces_of(*whole); });
    return pieces_[p];
}

void IslandShapes::make(uint32_t p) const {
    std::call_once(once_[p], [&] {
        islands_of_[p] = island_polygon(islands_, p);
        if (!islands_of_[p]) islands_of_[p] = rebuilt_polygon(islands_, p);
        if (islands_of_[p]) return;
        hulls_of_[p] = hull_polygon(islands_, p, box_[p]);
        hulls_++;
    });
}

OutlinePolygons outward_outlines(const AdminExactRings& islands, const IslandShapes& shapes,
                                 const std::vector<uint32_t>& object_of, const std::vector<uint32_t>& object_rank,
                                 std::vector<uint8_t>& keep, unsigned threads, OutlineCounts& counts,
                                 int output_grid_exponent) {
    const uint32_t n = static_cast<uint32_t>(islands.polygons.size());
    auto rank_of = [&](uint32_t p) { return object_rank[object_of[p]]; };
    auto box = [&](uint32_t p) -> const S2LatLngRect& { return shapes.box(p); };
    std::vector<uint32_t> kept;
    for (uint32_t p = 0; p < n; p++) {
        if (!islands.polygons[p].ring_count) {
            keep[p] = kLeftOut;
            continue;
        }
        if (keep[p] != kLeftOut) {
            keep[p] = kOutlined;
            kept.push_back(p);
        }
    }

    // Blockers, in rounds: the polygons left out that meet one shipped in
    // the round before, after them in the server's order.
    for (std::vector<uint32_t> shipped = kept; !shipped.empty();) {
        Buckets near;
        for (uint32_t q : shipped) near.add(q, box(q));
        near.seal();
        std::vector<uint8_t> meets(n, 0);
        parallel_for_dynamic(n, 256, [&](size_t begin, size_t end, unsigned) {
            std::vector<uint32_t> scratch;
            for (uint32_t p = static_cast<uint32_t>(begin); p < end; p++) {
                if (keep[p] != kLeftOut || !islands.polygons[p].ring_count) continue;
                near.near(box(p), scratch, [&](uint32_t q) {
                    if (meets[p] || rank_of(q) <= rank_of(p) || !box(q).Intersects(box(p))) return;
                    // Through the pieces of a big one near the other.
                    parts_near(*shapes.cover(q), shapes.pieces(q), box(p), [&](const S2Polygon& a) {
                        parts_near(*shapes.cover(p), shapes.pieces(p), a.GetRectBound(), [&](const S2Polygon& b) {
                            meets[p] = meets[p] || (a.GetRectBound().Intersects(b.GetRectBound()) && a.Intersects(b));
                        });
                    });
                });
            }
        }, threads);
        shipped.clear();
        for (uint32_t p = 0; p < n; p++)
            if (meets[p]) {
                keep[p] = kBlocker;
                shipped.push_back(p);
            }
        counts.blockers += shipped.size();
    }

    const size_t m = kept.size();
    counts.polygons = m;
    // Each kept polygon's outline, apart.
    struct Plan {
        // guard: a simple polygon round the island, which a smaller
        // neighbour's outline stops at, and its pieces.
        std::unique_ptr<S2Polygon> outline, guard;
        std::vector<ShapePiece> guard_pieces;
        int halving = -1;
        double island_m2 = 0;
    };
    std::vector<Plan> plans(m);
    std::vector<uint32_t> plan_of(n, UINT32_MAX);
    for (uint32_t k = 0; k < m; k++) plan_of[kept[k]] = k;
    std::atomic<size_t> over_cap{0}, refused{0}, at_edge{0};
    parallel_for_dynamic(m, 16, [&](size_t begin, size_t end, unsigned) {
        for (size_t k = begin; k < end; k++) {
            Plan& plan = plans[k];
            const S2Polygon* island = shapes.island(kept[k]);
            if (!island) {
                refused++;
                continue;
            }
            plan.island_m2 = square_metres(*island);
            plan.guard = outline_at(*island, kOutlineGuardM);
            if (plan.guard && near_an_edge_of_the_map(*plan.guard)) plan.guard.reset();
            if (plan.guard) plan.guard_pieces = pieces_of(*plan.guard);
            const double cap = std::max(kOutlineAreaCapFraction * plan.island_m2, kOutlineAreaCapFloorM2);
            double distance = kOutlineDistanceM;
            bool edge = false;
            for (int h = 0; h <= kOutlineHalvings; h++, distance /= 2) {
                auto outline = outline_at(*island, distance);
                if (!outline) continue;
                if (near_an_edge_of_the_map(*outline)) {
                    edge = true;
                    break;
                }
                if (square_metres(*outline) - plan.island_m2 > cap) continue;
                plan.outline = std::move(outline);
                plan.halving = h;
                break;
            }
            if (plan.outline) continue;
            if (edge) at_edge++;
            else over_cap++;
        }
    }, threads);
    counts.over_cap = over_cap;
    counts.refused = refused;
    counts.at_edge = at_edge;

    const bool snap_output = output_grid_exponent != kOutlineGridExponent;
    const s2builderutil::IntLatLngSnapFunction grid(kOutlineGridExponent);
    const s2builderutil::IntLatLngSnapFunction output_grid(output_grid_exponent);
    std::vector<S2LatLngRect> reach_of(n, S2LatLngRect::Empty());
    Buckets buckets;
    Buckets outlines;
    for (uint32_t p = 0; p < n; p++) {
        if (!islands.polygons[p].ring_count) continue;
        const Plan* plan = plan_of[p] != UINT32_MAX ? &plans[plan_of[p]] : nullptr;
        reach_of[p] = plan && plan->outline ? plan->outline->GetRectBound() : box(p);
        buckets.add(p, reach_of[p]);
        if (plan && plan->outline) outlines.add(p, reach_of[p]);
    }
    buckets.seal();
    outlines.seal();
    // The islands an outline may give up, made on every core first.
    parallel_for_dynamic(n, 256, [&](size_t begin, size_t end, unsigned) {
        std::vector<uint32_t> scratch;
        for (uint32_t p = static_cast<uint32_t>(begin); p < end; p++) {
            if (!islands.polygons[p].ring_count) continue;
            bool reached = false;
            outlines.near(box(p), scratch, [&](uint32_t q) {
                reached |= object_of[q] != object_of[p] && reach_of[q].Intersects(box(p));
            });
            if (reached) shapes.pieces(p);
        }
    }, threads);

    // Smallest object first, as the server orders them; then by polygon. A
    // kept polygon reads the final outlines of the smaller kept ones of
    // other objects that its outline reaches, so it goes in the wave after
    // theirs, and each wave runs on every core: the same outlines as one
    // after another in this order.
    std::vector<uint32_t> order = kept;
    std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
        return rank_of(a) != rank_of(b) ? rank_of(a) < rank_of(b) : a < b;
    });
    auto reads = [&](uint32_t p, uint32_t q) {
        return keep[q] == kOutlined && object_of[q] != object_of[p] && rank_of(q) < rank_of(p) &&
               reach_of[q].Intersects(reach_of[p]);
    };
    std::vector<uint32_t> wave_of(n, 0);
    std::vector<std::vector<uint32_t>> waves;
    {
        std::vector<uint32_t> scratch;
        for (uint32_t p : order) {
            uint32_t wave = 0;
            if (plans[plan_of[p]].outline)
                buckets.near(reach_of[p], scratch, [&](uint32_t q) {
                    if (reads(p, q)) wave = std::max(wave, wave_of[q] + 1);
                });
            wave_of[p] = wave;
            if (waves.size() <= wave) waves.resize(wave + 1);
            waves[wave].push_back(p);
        }
    }
    counts.waves = waves.size();

    std::vector<Rings> out(n);
    // What each polygon holds once done: its final outline, or its island.
    std::vector<const S2Polygon*> final_of(n, nullptr);
    std::vector<std::unique_ptr<S2Polygon>> final_outline(n);
    // What each kept polygon adds to the counts, summed in polygon order.
    struct Done {
        bool kept_rings = false, clipped = false, uncontained = false, snap_fallback = false;
        size_t parts_dropped = 0;
        double added_m2 = 0;
    };
    std::vector<Done> done(n);
    const std::vector<ShapePiece> no_pieces;
    auto outline_one = [&](uint32_t p, std::vector<uint32_t>& scratch) {
        Plan& plan = plans[plan_of[p]];
        Done& d = done[p];
        const S2Polygon* island = shapes.island(p);
        auto keep_rings = [&] {
            out[p] = rings_of(islands, p);
            d.kept_rings = true;
            final_of[p] = shapes.cover(p);
        };
        if (!plan.outline) {
            keep_rings();
            return;
        }
        // Every other object's land the outline meets, and the outlines of
        // the smaller ones done.
        std::vector<std::unique_ptr<S2Polygon>> taken;
        const S2LatLngRect& reach = reach_of[p];
        // A big neighbour gives up only its pieces near the outline: S2Builder
        // works over every vertex it is given, and a thousand islets off
        // Greenland's coast meet Greenland.
        auto take = [&](const S2Polygon& other) {
            if (!other.Intersects(*plan.outline)) return;
            auto copy = std::make_unique<S2Polygon>();
            copy->set_s2debug_override(S2Debug::DISABLE);
            copy->Copy(other);
            taken.push_back(std::move(copy));
        };
        buckets.near(reach, scratch, [&](uint32_t q) {
            if (q == p || object_of[q] == object_of[p]) return;
            if (keep[q] == kOutlined && rank_of(q) < rank_of(p)) {
                if (reads(p, q)) parts_near(*final_of[q], no_pieces, reach, take);
            } else if (keep[q] == kOutlined && plans[plan_of[q]].guard) {
                parts_near(*plans[plan_of[q]].guard, plans[plan_of[q]].guard_pieces, reach, take);
            } else if (box(q).Intersects(reach)) {
                parts_near(*shapes.cover(q), shapes.pieces(q), reach, take);
            }
        });
        std::unique_ptr<S2Polygon> outline = std::move(plan.outline);
        bool ok = true;
        d.clipped = !taken.empty();
        if (d.clipped) {
            auto others = S2Polygon::DestructiveUnion(std::move(taken), grid);
            S2Polygon left, whole;
            left.set_s2debug_override(S2Debug::DISABLE);
            whole.set_s2debug_override(S2Debug::DISABLE);
            S2Error error;
            ok = left.InitToDifference(*outline, *others, grid, &error) &&
                 whole.InitToUnion(left, *island, grid, &error) && whole.IsValid();
            if (ok) outline->Copy(whole);
        }
        const PackedLocation inside = inner_point(islands, p);
        Rings rings = ok ? part_holding(*outline, S2LatLng::FromE7(inside.lat_e7, inside.lon_e7).ToPoint(),
                                        d.parts_dropped)
                         : Rings();
        if (rings.empty() || !covers_island(rings, islands, p)) {
            d.uncontained = true;
            d.parts_dropped = 0;
            keep_rings();
            return;
        }
        auto kept_outline = outline_shape(rings);
        if (kept_outline) d.added_m2 = square_metres(*kept_outline) - plan.island_m2;
        final_outline[p] = kept_outline ? std::move(kept_outline) : std::move(outline);
        final_of[p] = final_outline[p].get();
        out[p] = std::move(rings);
    };
    for (const std::vector<uint32_t>& wave : waves)
        parallel_for_dynamic(wave.size(), 1, [&](size_t begin, size_t end, unsigned) {
            std::vector<uint32_t> scratch;
            for (size_t i = begin; i < end; i++) outline_one(wave[i], scratch);
        }, threads);
    if (snap_output) {
        // Clip on the fine grid first. Feeding a rounded outline back into a later difference
        // can detach an entire peninsula when the cut crosses a narrow neck.
        Buckets neighbours;
        auto published = [&](uint32_t p) {
            return keep[p] == kOutlined ? final_of[p] : shapes.cover(p);
        };
        for (uint32_t p = 0; p < n; ++p) {
            if (!islands.polygons[p].ring_count) continue;
            auto bounds = box(p);
            if (keep[p] == kOutlined) bounds = bounds.Union(final_of[p]->GetRectBound());
            neighbours.add(p, bounds);
        }
        neighbours.seal();
        // Two independently rounded edges can each move by the snap radius. Leave the
        // protected shoreline band between them even at their closest approach.
        constexpr double kShoreClearanceM = 12;
        const auto clearance = metres(kShoreClearanceM) + 2 * output_grid.snap_radius();
        parallel_for_dynamic(kept.size(), 16, [&](size_t first, size_t last, unsigned) {
            std::vector<uint32_t> scratch;
            for (size_t i = first; i < last; ++i) {
                const uint32_t p = kept[i];
                if (done[p].kept_rings) continue;
                done[p].snap_fallback = true;
                auto snapped = snap_outline(out[p], output_grid);
                if (snapped.empty() || !covers_island(snapped, islands, p) || !outline_shape(snapped)) continue;
                S2ClosestEdgeQuery edge(&final_of[p]->index());
                edge.mutable_options()->set_include_interiors(false);
                const auto bounds = final_of[p]->GetRectBound().ExpandedByDistance(clearance);
                bool near = false;
                auto check = [&](const S2Polygon& other) {
                    if (near || !other.GetRectBound().Intersects(bounds)) return;
                    S2ClosestEdgeQuery::ShapeIndexTarget target(&other.index());
                    near = edge.IsDistanceLessOrEqual(&target, S1ChordAngle(clearance));
                };
                neighbours.near(bounds, scratch, [&](uint32_t q) {
                    if (p == q || near) return;
                    check(*published(q));
                    if (keep[q] == kOutlined && !near) check(*shapes.cover(q));
                });
                if (near) continue;
                out[p] = std::move(snapped);
                done[p].snap_fallback = false;
            }
        }, threads);
    }
    for (uint32_t p : kept) {
        const Done& d = done[p];
        for (uint32_t r = 0; r < islands.polygons[p].ring_count; r++) counts.vertices_in += islands.rings_of(p)[r].count;
        size_t vertices = 0;
        for (const Ring& ring : out[p]) vertices += ring.size();
        counts.clipped += d.clipped;
        counts.snap_fallbacks += d.snap_fallback;
        if (d.uncontained) counts.uncontained++;
        if (d.kept_rings) {
            counts.vertices_kept += vertices;
            continue;
        }
        counts.parts_dropped += d.parts_dropped;
        counts.at_halving[plans[plan_of[p]].halving]++;
        counts.island_m2 += plans[plan_of[p]].island_m2;
        counts.added_m2 += d.added_m2;
        if (d.clipped) counts.vertices_clipped += vertices;
    }
    counts.hulls = shapes.hulls();
    // In polygon order: the kept polygons' outlines, the blockers' rings.
    OutlinePolygons shipped;
    for (uint32_t p = 0; p < n; p++) {
        if (keep[p] == kLeftOut) continue;
        if (keep[p] == kBlocker) {
            out[p] = rings_of(islands, p);
            for (const Ring& ring : out[p]) counts.vertices_blockers += ring.size();
        }
        for (const Ring& ring : out[p]) counts.vertices_out += ring.size();
        shipped.polygons.push_back(std::move(out[p]));
        shipped.keep_fine.push_back(keep[p] == kBlocker || done[p].kept_rings || done[p].snap_fallback);
    }
    return shipped;
}

}  // namespace land
