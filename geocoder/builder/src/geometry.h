#pragma once

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <functional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "packed_location.h"

// Coordinate key matching osmium's Location (int32_t nanodegrees).
// Two points at the same geographic location always produce the same key,
// regardless of their OSM node IDs (handles split/replaced nodes).
inline int64_t coord_key(double lat, double lng) {
    int32_t ilat = static_cast<int32_t>(lat * 1e7 + (lat >= 0 ? 0.5 : -0.5));
    int32_t ilng = static_cast<int32_t>(lng * 1e7 + (lng >= 0 ? 0.5 : -0.5));
    // Shift the unsigned bit pattern: a negative int64 left shift is UB.
    return static_cast<int64_t>((uint64_t(static_cast<uint32_t>(ilat)) << 32) | static_cast<uint32_t>(ilng));
}

// coord_key(p.lat(), p.lon()): rounding lat_e7 / 1e7 * 1e7 gives lat_e7 back.
inline int64_t coord_key(PackedLocation p) {
    return static_cast<int64_t>((uint64_t(static_cast<uint32_t>(p.lat_e7)) << 32) | static_cast<uint32_t>(p.lon_e7));
}

// A packed ring's vertices as (lat, lng) doubles, for the passes that
// compute in degrees (simplification, area, covering).
inline std::vector<std::pair<double,double>> unpack_ring(const std::vector<PackedLocation>& ring) {
    std::vector<std::pair<double,double>> out;
    out.reserve(ring.size());
    for (const PackedLocation& p : ring) out.emplace_back(p.lat(), p.lon());
    return out;
}

// Approximate polygon area in square degrees (shoelace formula)
inline float polygon_area(const std::vector<std::pair<double,double>>& vertices) {
    double area = 0;
    size_t n = vertices.size();
    for (size_t i = 0; i < n; i++) {
        size_t j = (i + 1) % n;
        area += vertices[i].first * vertices[j].second;
        area -= vertices[j].first * vertices[i].second;
    }
    return static_cast<float>(std::fabs(area) / 2.0);
}

// Check if segment (a1,a2) crosses segment (b1,b2) using cross product orientation
inline bool segments_intersect(double ax1, double ay1, double ax2, double ay2,
                               double bx1, double by1, double bx2, double by2) {
    auto cross = [](double ox, double oy, double ax, double ay, double bx, double by) -> double {
        return (ax - ox) * (by - oy) - (ay - oy) * (bx - ox);
    };
    double d1 = cross(bx1, by1, bx2, by2, ax1, ay1);
    double d2 = cross(bx1, by1, bx2, by2, ax2, ay2);
    double d3 = cross(ax1, ay1, ax2, ay2, bx1, by1);
    double d4 = cross(ax1, ay1, ax2, ay2, bx2, by2);
    if (((d1 > 0 && d2 < 0) || (d1 < 0 && d2 > 0)) &&
        ((d3 > 0 && d4 < 0) || (d3 < 0 && d4 > 0))) {
        return true;
    }
    return false;
}

// Sweep-line inspired self-intersection check for rings.
// Brute force for small rings (<=32 segments), sweep-line pruning for large ones.
inline bool ring_has_self_intersection(const std::vector<PackedLocation>& ring) {
    static constexpr size_t BRUTE_FORCE_THRESHOLD = 32;
    size_t n = ring.size();
    if (n < 4) return false;
    auto segments_cross = [&](size_t i, size_t j) {
        return segments_intersect(ring[i].lat(), ring[i].lon(), ring[i+1].lat(), ring[i+1].lon(),
                                  ring[j].lat(), ring[j].lon(), ring[j+1].lat(), ring[j+1].lon());
    };

    if (n <= BRUTE_FORCE_THRESHOLD) {
        for (size_t i = 0; i + 1 < n; i++) {
            for (size_t j = i + 2; j + 1 < n; j++) {
                if (j == i + 1 || (i == 0 && j == n - 2)) continue;
                if (segments_cross(i, j)) return true;
            }
        }
        return false;
    }

    // For larger rings, sort segments by min-x and prune non-overlapping
    struct Seg { double min_x, max_x; size_t idx; };
    std::vector<Seg> segs(n - 1);
    for (size_t i = 0; i + 1 < n; i++) {
        double x1 = ring[i].lon(), x2 = ring[i+1].lon(); // use lng as x
        segs[i] = {std::min(x1,x2), std::max(x1,x2), i};
    }
    std::sort(segs.begin(), segs.end(), [](const Seg& a, const Seg& b) {
        return a.min_x < b.min_x;
    });

    for (size_t a = 0; a + 1 < segs.size(); a++) {
        for (size_t b = a + 1; b < segs.size(); b++) {
            if (segs[b].min_x > segs[a].max_x) break;
            size_t i = segs[a].idx, j = segs[b].idx;
            if (j == i + 1 || i == j + 1) continue;
            if ((i == 0 && j == n - 2) || (j == 0 && i == n - 2)) continue;
            if (segments_cross(i, j)) return true;
        }
    }
    return false;
}

// A point in 1e-7 degrees, as osmium's Location: x the longitude, y the
// latitude.
struct E7Point {
    int64_t x = 0, y = 0;
    bool operator==(const E7Point& o) const { return x == o.x && y == o.y; }
    bool operator<(const E7Point& o) const { return x != o.x ? x < o.x : y < o.y; }
};

inline E7Point e7_point(PackedLocation p) { return {p.lon_e7, p.lat_e7}; }

// Whether segments p0-p1 and q0-q1 intersect as osmium's area assembler has
// it (calculate_intersection, area/detail/node_ref_segment.hpp): wherever
// they meet but at an end both have. An end on the other segment's inside
// counts, and so do segments in line that overlap; the same segment twice,
// and segments in line meeting end to end, don't.
inline bool area_segments_intersect(E7Point p0, E7Point p1, E7Point q0, E7Point q1) {
    if ((p0 == q0 && p1 == q1) || (p0 == q1 && p1 == q0)) return false;
    const auto minus = [](E7Point a, E7Point b) { return E7Point{a.x - b.x, a.y - b.y}; };
    const auto cross = [](E7Point a, E7Point b) {
        return static_cast<__int128>(a.x) * b.y - static_cast<__int128>(a.y) * b.x;
    };
    const E7Point pd = minus(p1, p0);
    const __int128 d = cross(pd, minus(q1, q0));
    if (d != 0) {
        if (p0 == q0 || p0 == q1 || p1 == q0 || p1 == q1) return false;
        const __int128 na = cross(minus(q1, q0), minus(p0, q0));
        const __int128 nb = cross(pd, minus(p0, q0));
        return d > 0 ? na >= 0 && na <= d && nb >= 0 && nb <= d
                     : na <= 0 && na >= d && nb <= 0 && nb >= d;
    }
    if (cross(pd, minus(q0, p0)) != 0) return false;  // parallel, on two lines
    // In line: they overlap where the two least ends are of different
    // segments, unless the middle two ends are one point.
    std::array<std::pair<E7Point, int>, 4> ends{{{p0, 0}, {p1, 0}, {q0, 1}, {q1, 1}}};
    std::sort(ends.begin(), ends.end(), [](const auto& a, const auto& b) { return a.first < b.first; });
    if (ends[1].first == ends[2].first) return false;
    return ends[0].second != ends[1].second;
}

// Whether any two segments of the rings intersect (area_segments_intersect),
// checked as osmium's SegmentList::find_intersections does before it builds
// an area: segments sorted by their least longitude, each against those that
// start within its longitude span.
inline bool rings_cross(const std::vector<std::vector<PackedLocation>>& rings) {
    struct Seg { E7Point lo, hi; };  // hi.x >= lo.x
    std::vector<Seg> segs;
    for (const auto& r : rings)
        for (size_t i = 0; i + 1 < r.size(); i++) {
            E7Point a = e7_point(r[i]), b = e7_point(r[i + 1]);
            if (b < a) std::swap(a, b);
            segs.push_back({a, b});
        }
    std::sort(segs.begin(), segs.end(), [](const Seg& s, const Seg& t) { return s.lo.x < t.lo.x; });
    for (size_t i = 0; i < segs.size(); i++) {
        const Seg& s = segs[i];
        const auto [s_y_lo, s_y_hi] = std::minmax(s.lo.y, s.hi.y);
        for (size_t j = i + 1; j < segs.size() && segs[j].lo.x <= s.hi.x; j++) {
            const Seg& t = segs[j];
            if (std::min(t.lo.y, t.hi.y) > s_y_hi || std::max(t.lo.y, t.hi.y) < s_y_lo) continue;
            if (area_segments_intersect(s.lo, s.hi, t.lo, t.hi)) return true;
        }
    }
    return false;
}

// Check if a ring has duplicate coordinates (spikes/figure-8 from merged holes).
// A valid simple polygon visits each coordinate exactly once (except closing point).
inline bool ring_has_duplicate_coords(const std::vector<PackedLocation>& ring) {
    std::unordered_set<int64_t> seen;
    for (size_t i = 0; i + 1 < ring.size(); i++) {
        int64_t k = coord_key(ring[i]);
        if (!seen.insert(k).second) return true;
    }
    return false;
}

// The distance Douglas-Peucker measures: from p to the segment a-b, in the
// coordinates' own units.
inline double segment_distance(const std::pair<double,double>& a, const std::pair<double,double>& b,
                               const std::pair<double,double>& p) {
    const double dx = b.first - a.first, dy = b.second - a.second;
    const double px = p.first - a.first, py = p.second - a.second;
    const double len_sq = dx * dx + dy * dy;
    if (len_sq == 0) return std::sqrt(px * px + py * py);
    const double t = std::max(0.0, std::min(1.0, (px * dx + py * dy) / len_sq));
    const double proj_x = t * dx - px, proj_y = t * dy - py;
    return std::sqrt(proj_x * proj_x + proj_y * proj_y);
}

// Douglas-Peucker line simplification
inline void dp_simplify(const std::vector<std::pair<double,double>>& pts,
                        size_t start, size_t end, double epsilon,
                        std::vector<bool>& keep) {
    if (end <= start + 1) return;

    double max_dist = 0;
    size_t max_idx = start;

    for (size_t i = start + 1; i < end; i++) {
        const double dist = segment_distance(pts[start], pts[end], pts[i]);
        if (dist > max_dist) {
            max_dist = dist;
            max_idx = i;
        }
    }

    if (max_dist > epsilon) {
        keep[max_idx] = true;
        dp_simplify(pts, start, max_idx, epsilon, keep);
        dp_simplify(pts, max_idx, end, epsilon, keep);
    }
}

static constexpr size_t MAX_POLYGON_VERTICES = 500;

// Simplify to at most max_vertices (binary search for epsilon). Original behavior.
inline std::vector<std::pair<double,double>> simplify_polygon(
    const std::vector<std::pair<double,double>>& pts, size_t max_vertices = MAX_POLYGON_VERTICES) {
    if (pts.size() <= max_vertices) return pts;

    double lo = 0, hi = 1.0;
    std::vector<std::pair<double,double>> result;

    for (int iter = 0; iter < 20; iter++) {
        double epsilon = (lo + hi) / 2;
        std::vector<bool> keep(pts.size(), false);
        keep[0] = true;
        keep[pts.size() - 1] = true;
        dp_simplify(pts, 0, pts.size() - 1, epsilon, keep);

        size_t count = 0;
        for (bool k : keep) if (k) count++;

        if (count > max_vertices) {
            lo = epsilon;
        } else {
            hi = epsilon;
        }
    }

    std::vector<bool> keep(pts.size(), false);
    keep[0] = true;
    keep[pts.size() - 1] = true;
    dp_simplify(pts, 0, pts.size() - 1, hi, keep);

    result.clear();
    for (size_t i = 0; i < pts.size(); i++) {
        if (keep[i]) result.push_back(pts[i]);
    }
    return result;
}

// The vertices simplify_polygon_epsilon keeps, as marks over pts: every one
// when there are at most min_vertices.
inline std::vector<bool> dp_keep_epsilon(const std::vector<std::pair<double,double>>& pts, double epsilon_deg,
                                         size_t min_vertices = 4) {
    if (pts.size() <= min_vertices) return std::vector<bool>(pts.size(), true);

    std::vector<bool> keep(pts.size(), false);
    keep[0] = true;
    keep[pts.size() - 1] = true;
    dp_simplify(pts, 0, pts.size() - 1, epsilon_deg, keep);

    size_t count = 0;
    for (bool k : keep) if (k) count++;

    // If simplification went below min_vertices, reduce epsilon until we have enough
    if (count < min_vertices) {
        double lo = 0, hi = epsilon_deg;
        for (int iter = 0; iter < 20; iter++) {
            double mid = (lo + hi) / 2;
            std::vector<bool> try_keep(pts.size(), false);
            try_keep[0] = true;
            try_keep[pts.size() - 1] = true;
            dp_simplify(pts, 0, pts.size() - 1, mid, try_keep);
            size_t c = 0;
            for (bool k : try_keep) if (k) c++;
            if (c >= min_vertices) {
                lo = mid;
                keep = try_keep;
                count = c;
            } else {
                hi = mid;
            }
        }
    }
    return keep;
}

// Error-bounded simplification: maximum displacement of epsilon_deg (in degrees).
// Epsilon is in the same coordinate units as the vertices (degrees).
// Converts meters to degrees using latitude: epsilon_deg = meters / (111320 * cos(lat))
// Always keeps at least min_vertices (default 4) to preserve basic shape.
inline std::vector<std::pair<double,double>> simplify_polygon_epsilon(
    const std::vector<std::pair<double,double>>& pts, double epsilon_deg,
    size_t min_vertices = 4) {
    if (pts.size() <= min_vertices) return pts;

    const std::vector<bool> keep = dp_keep_epsilon(pts, epsilon_deg, min_vertices);
    std::vector<std::pair<double,double>> result;
    for (size_t i = 0; i < pts.size(); i++) {
        if (keep[i]) result.push_back(pts[i]);
    }
    return result;
}

// Convert meters to degrees at a given latitude
inline double meters_to_degrees(double meters, double latitude_deg) {
    double cos_lat = std::cos(latitude_deg * M_PI / 180.0);
    if (cos_lat < 0.01) cos_lat = 0.01; // clamp near poles
    return meters / (111320.0 * cos_lat);
}

// Validate a postcode string for the centroid index. Mirrors
// Nominatim's clean_postcodes sanitizer — rejects values that
// don't conform to any known postcode pattern. The builder
// doesn't track per-feature country codes at addr extraction
// time, so this is a universal filter rather than per-country.
//
// Accepts: 3-7 digit postcodes (covers ~80% of countries),
// spaced digit patterns (SE/GR "ddd dd", IN "ddd ddd"),
// letter-digit patterns (UK "SW1A 1AA", CA "K1A 0B1",
// NL "1234 AB", AR "B1234ABC"), hyphenated (BR "12345-678",
// JP "123-4567").
//
// Rejects: PO boxes, semicolons, zip+4 ("12345-1234"),
// strings > 10 chars, all-zero placeholders, freeform text.
inline bool is_valid_postcode(const char* pc) {
    if (!pc || !pc[0]) return false;
    size_t len = std::strlen(pc);
    if (len > 10) return false;
    // Reject semicolons (multiple values)
    for (size_t i = 0; i < len; i++) {
        if (pc[i] == ';') return false;
    }
    // Reject "PO" prefix
    if (len >= 2 && pc[0] == 'P' && pc[1] == 'O') return false;
    // Reject US zip+4 (5 digits, dash, 4 digits)
    if (len == 10 && pc[5] == '-') {
        bool all_digits = true;
        for (size_t i = 0; i < 10; i++) {
            if (i == 5) continue;
            if (pc[i] < '0' || pc[i] > '9') { all_digits = false; break; }
        }
        if (all_digits) return false;
    }
    // Reject all-same-char (placeholders like "00000")
    bool all_same = true;
    for (size_t i = 1; i < len; i++) {
        if (pc[i] != pc[0]) { all_same = false; break; }
    }
    if (all_same && len >= 3) return false;
    // Must contain at least one digit (pure-letter strings aren't postcodes)
    bool has_digit = false;
    for (size_t i = 0; i < len; i++) {
        if (pc[i] >= '0' && pc[i] <= '9') { has_digit = true; break; }
    }
    if (!has_digit) return false;
    return true;
}

// Approximate ICU transliteration for street name matching.
// Lowercase, strip common Latin accents, collapse whitespace,
// remove apostrophes/hyphens. Good enough for matching
// "Place de l'Hôtel de Ville" against "Place de l'Hotel de Ville".
// Writes into `out`, reusing its buffer.
inline void normalise_for_matching_into(const char* s, std::string& out) {
    out.clear();
    if (!s) return;
    out.reserve(std::strlen(s));
    bool last_space = true; // trim leading
    const unsigned char* p = reinterpret_cast<const unsigned char*>(s);
    while (*p) {
        unsigned char c = *p;
        // Handle 2-byte UTF-8 sequences for common accented chars
        if (c >= 0xC0 && c < 0xE0 && p[1] >= 0x80) {
            uint16_t cp = ((c & 0x1F) << 6) | (p[1] & 0x3F);
            char replacement = 0;
            // Latin accented → base letter
            if (cp >= 0xC0 && cp <= 0xC5) replacement = 'a';
            else if (cp == 0xC6) replacement = 'a'; // Æ→a
            else if (cp == 0xC7) replacement = 'c'; // Ç
            else if (cp >= 0xC8 && cp <= 0xCB) replacement = 'e';
            else if (cp >= 0xCC && cp <= 0xCF) replacement = 'i';
            else if (cp == 0xD1) replacement = 'n';
            else if (cp >= 0xD2 && cp <= 0xD6) replacement = 'o';
            else if (cp == 0xD8) replacement = 'o';
            else if (cp >= 0xD9 && cp <= 0xDC) replacement = 'u';
            else if (cp == 0xDD) replacement = 'y';
            else if (cp >= 0xE0 && cp <= 0xE5) replacement = 'a';
            else if (cp == 0xE6) replacement = 'a';
            else if (cp == 0xE7) replacement = 'c';
            else if (cp >= 0xE8 && cp <= 0xEB) replacement = 'e';
            else if (cp >= 0xEC && cp <= 0xEF) replacement = 'i';
            else if (cp == 0xF1) replacement = 'n';
            else if (cp >= 0xF2 && cp <= 0xF6) replacement = 'o';
            else if (cp == 0xF8) replacement = 'o';
            else if (cp >= 0xF9 && cp <= 0xFC) replacement = 'u';
            else if (cp == 0xFD || cp == 0xFF) replacement = 'y';
            if (replacement) {
                out += replacement;
                last_space = false;
            }
            p += 2;
            continue;
        }
        // Skip 3+ byte UTF-8 sequences. Advance at most to the NUL: a
        // truncated sequence at end-of-string must not jump past the
        // terminator and read out of bounds (byte-identical for valid
        // input, where all continuation bytes are non-zero).
        if (c >= 0xE0) {
            int skip = (c < 0xF0) ? 3 : 4;
            for (int k = 0; k < skip && *p; k++) p++;
            continue;
        }
        // ASCII range
        if (c == '\'' || c == '\x60' || c == '\xB4') { p++; continue; } // apostrophes
        if (c == '-') { p++; continue; } // hyphens
        if (c == ' ' || c == '\t' || c == '\n') {
            if (!last_space && out.size() > 0) out += ' ';
            last_space = true;
            p++;
            continue;
        }
        if (c >= 'A' && c <= 'Z') c = c + 32; // lowercase
        out += static_cast<char>(c);
        last_space = false;
        p++;
    }
    // Trim trailing space
    if (!out.empty() && out.back() == ' ') out.pop_back();
}

inline std::string normalise_for_matching(const char* s) {
    std::string out;
    normalise_for_matching_into(s, out);
    return out;
}

// Whether any normalised word token of A appears among those of B.
// Matches Nominatim's token_matches_street which uses PostgreSQL's
// array overlap operator (&&) on tokenised name vectors. One A meets
// many Bs: A is normalised once, and the buffers are reused.
class TokenMatcher {
public:
    void reset(const char* a) {
        has_a_ = a && a[0];
        normalise_for_matching_into(has_a_ ? a : nullptr, na_);
        split(na_, a_tokens_);
    }

    bool overlaps(const char* b) {
        if (!has_a_ || !b || !b[0] || na_.empty()) return false;
        normalise_for_matching_into(b, nb_);
        if (nb_.empty()) return false;
        split(nb_, b_tokens_);
        // Street names run to a few words: pairwise beats hashing.
        for (std::string_view ta : a_tokens_)
            for (std::string_view tb : b_tokens_)
                if (ta == tb) return true;
        return false;
    }

private:
    // The words of s between spaces, skipping tiny ones (under 2 bytes).
    static void split(const std::string& s, std::vector<std::string_view>& out) {
        out.clear();
        size_t pos = 0;
        while (pos < s.size()) {
            size_t next = s.find(' ', pos);
            if (next == std::string::npos) next = s.size();
            if (next - pos >= 2) out.emplace_back(s.data() + pos, next - pos);
            pos = next + 1;
        }
    }

    bool has_a_ = false;
    std::string na_, nb_;
    std::vector<std::string_view> a_tokens_, b_tokens_;
};

// Parse leading digits from a house number string
inline uint32_t parse_house_number(const char* s) {
    if (!s) return 0;
    uint32_t n = 0;
    while (*s >= '0' && *s <= '9') {
        n = n * 10 + (*s - '0');
        s++;
    }
    return n;
}

// Allow-list of highway=* values that count as "streets" for reverse
// geocoding. Mirrors Nominatim's `MAIN_TAGS_STREETS.default` from
// lib-lua/themes/nominatim/presets.lua, which is the definitive
// source for the planet-wide import style.
//
// Everything NOT in this list is rejected — critically this excludes
// highway=platform (tram/bus stops with their own name), bus_stop,
// raceway, proposed, razed, construction, services, rest_area, etc.
// A live bug in Dresden had our "highway=platform name=Postplatz"
// tram-stop ways beating the real "highway=service name=Wallstraße"
// road at every query that landed on the platform geometry, because
// the old deny-list let `platform` through.
//
// Named-vs-always distinction (Nominatim: service/cycleway/path/
// steps/bridleway/track/*_link are 'named' — indexed only when they
// carry a name tag) is enforced at the call site by the `&& t_name`
// guard before is_included_highway_full() is ever reached, so it's
// already implicit.
inline bool is_included_highway(const char* value) {
    if (!value) return false;
    // Dispatch on first char to cut strcmp cost. The lists below are
    // kept in sync with Nominatim's presets.lua MAIN_TAGS_STREETS.default.
    switch (value[0]) {
        case 'b':
            return std::strcmp(value, "bridleway") == 0;
        case 'c':
            return std::strcmp(value, "cycleway") == 0;
        case 'f':
            return std::strcmp(value, "footway") == 0;
        case 'l':
            return std::strcmp(value, "living_street") == 0;
        case 'm':
            return std::strcmp(value, "motorway") == 0 ||
                   std::strcmp(value, "motorway_link") == 0;
        case 'p':
            return std::strcmp(value, "primary") == 0 ||
                   std::strcmp(value, "primary_link") == 0 ||
                   std::strcmp(value, "pedestrian") == 0 ||
                   std::strcmp(value, "path") == 0;
        case 'r':
            return std::strcmp(value, "road") == 0 ||
                   std::strcmp(value, "residential") == 0;
        case 's':
            return std::strcmp(value, "secondary") == 0 ||
                   std::strcmp(value, "secondary_link") == 0 ||
                   std::strcmp(value, "service") == 0 ||
                   std::strcmp(value, "steps") == 0;
        case 't':
            return std::strcmp(value, "tertiary") == 0 ||
                   std::strcmp(value, "tertiary_link") == 0 ||
                   std::strcmp(value, "trunk") == 0 ||
                   std::strcmp(value, "trunk_link") == 0 ||
                   std::strcmp(value, "track") == 0;
        case 'u':
            return std::strcmp(value, "unclassified") == 0;
        default:
            return false;
    }
}

// Whether footway=`footway` makes highway=footway no main tag in Nominatim:
// sidewalk, crossing, link and traffic_aisle (presets.lua:23-33
// EXCLUDED_FOOTWAYS, filter_footways), the adjuncts of a road.
inline bool is_excluded_footway(const char* footway) {
    return footway && (std::strcmp(footway, "sidewalk") == 0 || std::strcmp(footway, "crossing") == 0 ||
                       std::strcmp(footway, "link") == 0 || std::strcmp(footway, "traffic_aisle") == 0);
}

// These highway classes are address parents even without a name.
inline bool is_unnamed_address_road(std::string_view highway) {
    return highway == "motorway" || highway == "trunk" || highway == "primary" ||
           highway == "secondary" || highway == "tertiary" || highway == "unclassified" ||
           highway == "residential" || highway == "road" || highway == "living_street";
}

// Full filter including the footway subtype check.
// Excludes highway=footway of an excluded footway=* (is_excluded_footway).
inline bool is_included_highway_full(const char* highway, const char* footway) {
    if (!is_included_highway(highway)) return false;
    if (highway[0] == 'f' && std::strcmp(highway, "footway") == 0 && is_excluded_footway(footway)) return false;
    // No access/tunnel filtering — Nominatim indexes all highways
    // unconditionally. The Treasury Annex Tunnel case is handled by
    // the addr_point area→node preference rule (the 1600 Penn Ave
    // addr_point at ~25m beats the tunnel at ~21m because it's inside
    // the President's Park polygon and the preference rule demotes
    // the enclosing POI).
    return true;
}

// Canonicalize a closed ring's vertex order: drop the duplicate closing
// point, rotate so the lexicographically-smallest vertex leads, then re-close.
// Makes ring serialization independent of the input's starting rotation.
// Closed means both ends are the same e7 location. Every ring the builder
// passes in is closed that way: the ring assemblers close a ring on equal
// coord_key, and a closed way starts and ends at the same node.
// canonical_ring_start is the vertex it starts the ring at: the first
// smallest, 0 for a ring it leaves as it is.
inline size_t canonical_ring_start(const std::vector<PackedLocation>& ring) {
    if (ring.size() < 4 || ring.front() != ring.back()) return 0;
    return static_cast<size_t>(std::min_element(ring.begin(), ring.end() - 1) - ring.begin());
}

inline void canonicalize_ring_rotation(std::vector<PackedLocation>& ring) {
    if (ring.size() >= 4 && ring.front() == ring.back()) {
        const size_t start = canonical_ring_start(ring);
        ring.pop_back();
        std::rotate(ring.begin(), ring.begin() + static_cast<std::ptrdiff_t>(start), ring.end());
        ring.push_back(ring.front());
    }
}
