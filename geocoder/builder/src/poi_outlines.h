// The two forms of a POI outline the POI tiers ship. The exact quality's
// dirs (poi/<tier>/exact) store every outline as OSM has it, each vertex on a
// grid that keeps its f32 value (plan_polygon_exact). The simplified
// quality's (poi/<tier>) store a POI relation's rings, and the closed ways of
// more than MAX_POLYGON_VERTICES vertices, simplified (simplified_outline);
// every other outline as OSM has it; each on the grid its span takes
// (plan_polygon). An exact dir is a whole POI dir: beside its own records,
// vertices, cells and entries it holds the tier dir's other client files
// (POI_TIER_SHARED_FILES), so a client with exact boundaries holds it in
// place of the tier dir and patches it with its own patch.
//
// The simplification is the Douglas-Peucker pass the outlines always had,
// at kToleranceM, made to keep the ring's topology: where an edge of the
// result, as the POI files store it (stored), crosses or touches another
// edge, or folds back onto the one before it (conflicting_edges), the vertex
// of that edge's span farthest from it comes back, as Douglas-Peucker with a
// finer tolerance there would keep it, round after round, until no edge is in
// conflict or only edges of the ring itself are (a crossing OSM or the
// store's rounding has, which the exact form has too). Past kRefineRounds a
// conflicting edge's span comes back whole, which bounds the rounds. A ring
// that would come out wound the other way or with no area is stored as it
// is. So the simplified form has no conflict the exact one lacks, and the
// exact one's orientation.
#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <utility>
#include <vector>

#include "geometry.h"
#include "types.h"
#include "vertex_pack.h"

namespace poi_outlines {

// The client files of a POI tier dir other than its records, vertices,
// cells and entries, which its exact dir holds too, byte for byte: those of
// them the tier writes (poi_imp.bin and poi_attribution.json are optional).
inline constexpr const char* POI_TIER_SHARED_FILES[] = {"strings_poi.bin", "poi_imp.bin", "strings_layout.json",
                                                       "poi_attribution.json", "poi_meta.json"};

// Douglas-Peucker's tolerance, at the ring's first latitude
// (meters_to_degrees), as the outlines have always had it.
constexpr double kToleranceM = 50.0;
// The rounds that give one vertex back to each conflicting edge before the
// rest give its whole span back.
constexpr int kRefineRounds = 64;

// Whether the simplified quality simplifies a closed ring of `vertices`
// (its closing vertex counted): every ring of a POI relation, and a closed
// way's of more than MAX_POLYGON_VERTICES.
inline bool simplifies(bool relation_ring, size_t vertices) {
    return relation_ring || vertices > MAX_POLYGON_VERTICES;
}

// The closed ring `ring` as a reader decodes it from the POI files: packed
// on the grid its span takes (plan_polygon) and unpacked, f32.
inline std::vector<NodeCoord> stored(const std::vector<NodeCoord>& ring) {
    if (ring.empty()) return {};
    std::vector<uint8_t> packed(plan_polygon(ring.data(), ring.size()).bytes);
    pack_polygon_at(packed.data(), ring.data(), ring.size());
    return unpack_polygon(packed.data(), ring.size());
}

namespace detail {

// A stored coordinate in 2^-53 degrees: a whole number of them for any f32
// of at least 2^-30 degrees in size (smaller ones, within 0.1 mm of the
// equator or the prime meridian, round to the nearest), so the predicates
// below are exact on what a reader decodes.
struct Point {
    int64_t x, y;  // longitude, latitude
    bool operator==(const Point& o) const { return x == o.x && y == o.y; }
};

inline Point point(const NodeCoord& v) {
    return {std::llround(std::ldexp(static_cast<double>(v.lng), 53)),
            std::llround(std::ldexp(static_cast<double>(v.lat), 53))};
}

// Twice the signed area of a, b, c: positive when they turn left. The
// differences fit 63 bits (360 degrees is under 2^62 units), their products
// 126.
inline int orientation(const Point& a, const Point& b, const Point& c) {
    const __int128 v = static_cast<__int128>(b.x - a.x) * (c.y - a.y) - static_cast<__int128>(b.y - a.y) * (c.x - a.x);
    return (v > 0) - (v < 0);
}

// Whether p, in line with a-b, lies on the closed segment.
inline bool within(const Point& a, const Point& b, const Point& p) {
    return std::min(a.x, b.x) <= p.x && p.x <= std::max(a.x, b.x) && std::min(a.y, b.y) <= p.y &&
           p.y <= std::max(a.y, b.y);
}

// Whether the closed segments a-b and c-d have a point in common.
inline bool meet(const Point& a, const Point& b, const Point& c, const Point& d) {
    const int o1 = orientation(a, b, c), o2 = orientation(a, b, d);
    const int o3 = orientation(c, d, a), o4 = orientation(c, d, b);
    if (o1 * o2 < 0 && o3 * o4 < 0) return true;
    return (o1 == 0 && within(a, b, c)) || (o2 == 0 && within(a, b, d)) || (o3 == 0 && within(c, d, a)) ||
           (o4 == 0 && within(c, d, b));
}

// Whether b -> c goes back along a -> b, over some of its length.
inline bool folds_back(const Point& a, const Point& b, const Point& c) {
    if (orientation(a, b, c) != 0) return false;
    return static_cast<__int128>(b.x - a.x) * (c.x - b.x) + static_cast<__int128>(b.y - a.y) * (c.y - b.y) < 0;
}

}  // namespace detail

// For each edge k of the closed ring (vertex k to vertex k + 1; the last
// vertex is the first), whether it is in conflict: it meets an edge that
// doesn't follow it or come before it anywhere (a crossing, a touch, a
// vertex passed twice, edges overlapping in line), or folds back onto the
// edge next to it. Edges of no length (a vertex repeated in a row) are in
// none, and the edges either side of them follow each other. A ring of fewer
// than three edges of some length has every edge in conflict. Edges are
// paired as the sweep of rings_cross pairs them (geometry.h): each with
// those that start within its longitude span.
inline std::vector<bool> conflicting_edges(const std::vector<NodeCoord>& ring) {
    using detail::Point;
    const size_t edges = ring.size() < 2 ? 0 : ring.size() - 1;
    std::vector<bool> bad(edges, false);
    std::vector<Point> p(ring.size());
    for (size_t k = 0; k < ring.size(); k++) p[k] = detail::point(ring[k]);
    // The edges of some length, in ring order.
    std::vector<uint32_t> live;
    for (size_t k = 0; k < edges; k++)
        if (!(p[k] == p[k + 1])) live.push_back(static_cast<uint32_t>(k));
    const size_t m = live.size();
    if (m < 3) {
        bad.assign(edges, true);
        return bad;
    }
    struct Item {
        int64_t x_lo, x_hi, y_lo, y_hi;
        uint32_t at;  // in live
    };
    std::vector<Item> items(m);
    for (uint32_t j = 0; j < m; j++) {
        const Point& a = p[live[j]];
        const Point& b = p[live[j] + 1];
        items[j] = {std::min(a.x, b.x), std::max(a.x, b.x), std::min(a.y, b.y), std::max(a.y, b.y), j};
    }
    std::sort(items.begin(), items.end(), [](const Item& s, const Item& t) {
        return s.x_lo != t.x_lo ? s.x_lo < t.x_lo : s.at < t.at;
    });
    for (size_t i = 0; i < m; i++) {
        const Item& s = items[i];
        for (size_t j = i + 1; j < m && items[j].x_lo <= s.x_hi; j++) {
            const Item& t = items[j];
            if (t.y_lo > s.y_hi || t.y_hi < s.y_lo) continue;
            const uint32_t es = live[s.at], et = live[t.at];
            bool conflict;
            if ((s.at + 1) % m == t.at) {
                conflict = detail::folds_back(p[es], p[es + 1], p[et + 1]);
            } else if ((t.at + 1) % m == s.at) {
                conflict = detail::folds_back(p[et], p[et + 1], p[es + 1]);
            } else {
                conflict = detail::meet(p[es], p[es + 1], p[et], p[et + 1]);
            }
            if (conflict) bad[es] = bad[et] = true;
        }
    }
    return bad;
}

// What simplified_outline did beyond Douglas-Peucker to a ring it
// simplifies: the vertices it gave back, whether conflicts between the ring's
// own edges are left, which no vertex can mend, and whether it stored the
// ring as it is for its winding.
struct Repair {
    uint32_t restored = 0;
    bool unmendable = false, turned = false;
};

// Twice the signed shoelace area of a closed ring, in degrees squared.
template <class Vertex>
double signed_area2(const Vertex* ring, size_t n) {
    double area = 0;
    for (size_t k = 0; k + 1 < n; k++)
        area += vertex_lng(ring[k]) * vertex_lat(ring[k + 1]) - vertex_lng(ring[k + 1]) * vertex_lat(ring[k]);
    return area;
}

// The outline the simplified quality stores for the closed ring `ring`
// ((lat, lng) degrees as OSM has them, its last vertex its first) of a POI
// relation (relation_ring) or a closed way, as the ring's vertices it keeps:
// Douglas-Peucker's at kToleranceM (dp_keep_epsilon, as
// simplify_polygon_epsilon keeps them), with the farthest vertex of each span
// whose stored edge is in conflict (conflicting_edges) given back, round
// after round (its whole span past kRefineRounds), until none is, or only
// edges of the ring itself are. Empty where it stores the ring
// itself: a ring simplifies() leaves, one Douglas-Peucker keeps whole or that
// gets every vertex back, and one the simplification would wind the other
// way or leave without area. What the repair did goes in `repair`.
inline std::vector<std::pair<double, double>> simplified_outline(const std::vector<std::pair<double, double>>& ring,
                                                                 bool relation_ring, Repair* repair = nullptr) {
    Repair unused;
    Repair& done = repair ? *repair : unused;
    done = Repair{};
    const size_t n = ring.size();
    if (n < 5 || !simplifies(relation_ring, n)) return {};
    std::vector<bool> keep = dp_keep_epsilon(ring, meters_to_degrees(kToleranceM, ring[0].first));
    const double exact_area = signed_area2(ring.data(), n);
    std::vector<uint32_t> at;
    std::vector<NodeCoord> outline;
    for (int round = 0;; round++) {
        at.clear();
        outline.clear();
        for (size_t k = 0; k < n; k++)
            if (keep[k]) {
                at.push_back(static_cast<uint32_t>(k));
                outline.push_back({static_cast<float>(ring[k].first), static_cast<float>(ring[k].second)});
            }
        if (outline.size() == n) return {};
        const std::vector<NodeCoord> kept = stored(outline);
        const std::vector<bool> bad = conflicting_edges(kept);
        bool conflict = false, restored = false;
        for (size_t e = 0; e < bad.size(); e++) {
            if (!bad[e]) continue;
            conflict = true;
            const uint32_t a = at[e], b = at[e + 1];
            if (b - a < 2) continue;  // an edge of the ring itself
            if (round < kRefineRounds) {
                uint32_t far = a + 1;
                double most = -1;
                for (uint32_t k = a + 1; k < b; k++) {
                    const double d = segment_distance(ring[a], ring[b], ring[k]);
                    if (d > most) {
                        most = d;
                        far = k;
                    }
                }
                keep[far] = restored = true;
                done.restored++;
                continue;
            }
            for (uint32_t k = a + 1; k < b; k++) {
                keep[k] = restored = true;
                done.restored++;
            }
        }
        if (restored) continue;
        // No conflict, or only ones between edges of the ring itself.
        done.unmendable = conflict;
        const double area = signed_area2(kept.data(), kept.size());
        if (area == 0 || exact_area == 0 || (area > 0) != (exact_area > 0)) {
            done.turned = true;
            return {};
        }
        std::vector<std::pair<double, double>> out;
        out.reserve(at.size());
        for (uint32_t k : at) out.push_back(ring[k]);
        return out;
    }
}

}  // namespace poi_outlines
