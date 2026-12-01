#include "island_outlines.h"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <memory>
#include <numeric>
#include <utility>

#include <s2/s1angle.h>
#include <s2/s2buffer_operation.h>
#include <s2/s2edge_distances.h>
#include <s2/s2builder.h>
#include <s2/s2builderutil_s2polygon_layer.h>
#include <s2/s2builderutil_snap_functions.h>
#include <s2/s2error.h>
#include <s2/s2latlng.h>
#include <s2/s2latlng_rect.h>
#include <s2/s2loop.h>
#include <s2/s2polygon.h>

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
        const int lat0 = static_cast<int>(std::floor(r.lat_lo().degrees())) + 90;
        const int lat1 = static_cast<int>(std::floor(r.lat_hi().degrees())) + 90;
        const int lng0 = static_cast<int>(std::floor(r.lng_lo().degrees())) + 180;
        const int lng1 = static_cast<int>(std::floor(r.lng_hi().degrees())) + 180;
        for (int a = std::max(lat0, 0); a <= std::min(lat1, 179); a++)
            for (int g = std::max(lng0, 0); g <= std::min(lng1, 359); g++) fn(static_cast<uint32_t>(a * 360 + g));
    }
    std::vector<std::pair<uint32_t, uint32_t>> cells_;
};

}  // namespace

std::vector<Rings> outward_outlines(const AdminExactRings& islands, const std::vector<uint32_t>& object_of,
                                    const std::vector<double>& object_area, const std::vector<uint8_t>& keep,
                                    unsigned threads, OutlineCounts& counts) {
    std::vector<uint32_t> kept;
    for (uint32_t p = 0; p < keep.size(); p++)
        if (keep[p] && islands.polygons[p].ring_count) kept.push_back(p);
    const size_t n = kept.size();
    counts.polygons = n;

    // Each polygon's island and outline, apart.
    struct Plan {
        // guard: a simple polygon round the island, which a smaller
        // neighbour's outline stops at.
        std::unique_ptr<S2Polygon> island, outline, guard;
        int halving = -1;
        double island_m2 = 0;
    };
    std::vector<Plan> plans(n);
    std::atomic<size_t> over_cap{0}, refused{0}, at_edge{0};
    parallel_for_dynamic(n, 16, [&](size_t begin, size_t end, unsigned) {
        for (size_t k = begin; k < end; k++) {
            Plan& plan = plans[k];
            plan.island = island_polygon(islands, kept[k]);
            if (!plan.island) {
                refused++;
                continue;
            }
            plan.island_m2 = square_metres(*plan.island);
            plan.guard = outline_at(*plan.island, kOutlineGuardM);
            if (plan.guard && near_an_edge_of_the_map(*plan.guard)) plan.guard.reset();
            const double cap = std::max(kOutlineAreaCapFraction * plan.island_m2, kOutlineAreaCapFloorM2);
            double distance = kOutlineDistanceM;
            bool edge = false;
            for (int h = 0; h <= kOutlineHalvings; h++, distance /= 2) {
                auto outline = outline_at(*plan.island, distance);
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

    // Smallest object first; then by object, then polygon.
    std::vector<uint32_t> order(n);
    std::iota(order.begin(), order.end(), 0u);
    std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
        const uint32_t oa = object_of[kept[a]], ob = object_of[kept[b]];
        if (object_area[oa] != object_area[ob]) return object_area[oa] < object_area[ob];
        return oa != ob ? oa < ob : kept[a] < kept[b];
    });
    std::vector<uint32_t> rank(n);
    for (uint32_t i = 0; i < n; i++) rank[order[i]] = i;

    Buckets buckets;
    for (uint32_t k = 0; k < n; k++) {
        const S2Polygon* reach = plans[k].outline ? plans[k].outline.get() : plans[k].island.get();
        if (reach) buckets.add(k, reach->GetRectBound());
    }
    buckets.seal();

    std::vector<Rings> out(n);
    // What each polygon holds once done: its final outline, or its island.
    std::vector<std::unique_ptr<S2Polygon>> final_of(n);
    const s2builderutil::IntLatLngSnapFunction grid(kOutlineGridExponent);
    std::vector<uint32_t> scratch;
    for (uint32_t k : order) {
        const uint32_t p = kept[k];
        Plan& plan = plans[k];
        for (uint32_t r = 0; r < islands.polygons[p].ring_count; r++) counts.vertices_in += islands.rings_of(p)[r].count;
        auto keep_rings = [&] {
            out[k] = rings_of(islands, p);
            for (const Ring& ring : out[k]) counts.vertices_kept += ring.size();
            if (plan.island) final_of[k] = std::move(plan.island);
        };
        if (!plan.outline) {
            keep_rings();
            continue;
        }
        std::vector<std::unique_ptr<S2Polygon>> taken;
        buckets.near(plan.outline->GetRectBound(), scratch, [&](uint32_t q) {
            if (q == k || object_of[kept[q]] == object_of[p]) return;
            const S2Polygon* other = rank[q] < rank[k] ? final_of[q].get()
                                     : plans[q].guard     ? plans[q].guard.get()
                                                          : plans[q].island.get();
            if (!other || !other->GetRectBound().Intersects(plan.outline->GetRectBound())) return;
            if (!other->Intersects(*plan.outline)) return;
            auto copy = std::make_unique<S2Polygon>();
            copy->set_s2debug_override(S2Debug::DISABLE);
            copy->Copy(*other);
            taken.push_back(std::move(copy));
        });
        std::unique_ptr<S2Polygon> outline = std::move(plan.outline);
        bool ok = true;
        const bool clipped = !taken.empty();
        if (clipped) {
            counts.clipped++;
            auto others = S2Polygon::DestructiveUnion(std::move(taken), grid);
            S2Polygon left, whole;
            left.set_s2debug_override(S2Debug::DISABLE);
            whole.set_s2debug_override(S2Debug::DISABLE);
            S2Error error;
            ok = left.InitToDifference(*outline, *others, grid, &error) &&
                 whole.InitToUnion(left, *plan.island, grid, &error) && whole.IsValid();
            if (ok) outline->Copy(whole);
        }
        const PackedLocation inside = inner_point(islands, p);
        size_t others = 0;
        Rings rings = ok ? part_holding(*outline, S2LatLng::FromE7(inside.lat_e7, inside.lon_e7).ToPoint(), others)
                         : Rings();
        if (rings.empty() || !covers_island(rings, islands, p)) {
            counts.uncontained++;
            keep_rings();
            continue;
        }
        counts.parts_dropped += others;
        counts.at_halving[plan.halving]++;
        counts.island_m2 += plan.island_m2;
        // The outline as kept, for the area it adds and for its neighbours.
        std::vector<std::unique_ptr<S2Loop>> loops;
        for (const Ring& ring : rings) {
            std::vector<S2Point> points;
            for (size_t i = 0; i + 1 < ring.size(); i++)
                points.push_back(S2LatLng::FromE7(ring[i].lat_e7, ring[i].lon_e7).ToPoint());
            auto loop = std::make_unique<S2Loop>(points, S2Debug::DISABLE);
            loop->Normalize();
            loops.push_back(std::move(loop));
        }
        auto kept_outline = std::make_unique<S2Polygon>();
        kept_outline->set_s2debug_override(S2Debug::DISABLE);
        kept_outline->InitNested(std::move(loops));
        if (kept_outline->IsValid()) {
            counts.added_m2 += square_metres(*kept_outline) - plan.island_m2;
            final_of[k] = std::move(kept_outline);
        } else {
            final_of[k] = std::move(outline);
        }
        if (clipped)
            for (const Ring& ring : rings) counts.vertices_clipped += ring.size();
        out[k] = std::move(rings);
    }
    for (const Rings& rings : out)
        for (const Ring& ring : rings) counts.vertices_out += ring.size();
    // Back in polygon order: `kept` is.
    return out;
}

}  // namespace land
