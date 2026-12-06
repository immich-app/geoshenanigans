#include "landmark_circles.h"

#include <s2/s1interval.h>
#include <s2/r1interval.h>
#include <s2/s2cell.h>
#include <s2/s2cell_id.h>
#include <s2/s2cell_union.h>
#include <s2/s2latlng.h>
#include <s2/s2latlng_rect.h>
#include <s2/s2region_coverer.h>

#include <algorithm>
#include <cmath>
#include <queue>
#include <utility>

#include "polygon_rings.h"

namespace landmark_circles {

namespace {

// 2^(j / 12) for j = 0 to 11, each correctly rounded: lib.rs
// TWELFTH_ROOTS_OF_TWO, digit for digit.
constexpr double kTwelfthRootsOfTwo[12] = {
    1.0,
    1.0594630943592953,
    1.122462048309373,
    1.189207115002721,
    1.2599210498948732,
    1.3348398541700344,
    1.4142135623730951,
    1.4983070768766815,
    1.5874010519681996,
    1.681792830507429,
    1.7817974362806785,
    1.887748625363387,
};

constexpr double kPi = 3.14159265358979323846;
constexpr int kRays = 256;

double wrap180(double d) {
    if (d > 180.0) return d - 360.0;
    if (d < -180.0) return d + 360.0;
    return d;
}

// The outline in a frame: its points and its edges (every one, the closing
// one too, none of no length).
struct Outline {
    std::vector<double> x, y;
    std::vector<std::pair<uint32_t, uint32_t>> edges;
};

Outline outline_in(const std::vector<NodeCoord>& ring, const Frame& f) {
    Outline o;
    const size_t n = ring.size();
    o.x.resize(n);
    o.y.resize(n);
    for (size_t k = 0; k < n; k++) {
        o.x[k] = f.x(ring[k].lng);
        o.y[k] = f.y(ring[k].lat);
    }
    for (uint32_t a = 0; a < n; a++) {
        const uint32_t b = static_cast<uint32_t>((a + 1) % n);
        if (ring[a].lat == ring[b].lat && ring[a].lng == ring[b].lng) continue;
        o.edges.push_back({a, b});
    }
    return o;
}

double segment_distance_sq(double px, double py, double ax, double ay, double bx, double by) {
    const double dx = bx - ax, dy = by - ay, l2 = dx * dx + dy * dy;
    double t = l2 > 0 ? ((px - ax) * dx + (py - ay) * dy) / l2 : 0;
    t = std::clamp(t, 0.0, 1.0);
    const double ex = ax + t * dx - px, ey = ay + t * dy - py;
    return ex * ex + ey * ey;
}

// The distance from (px, py) to the outline, positive inside it (even-odd),
// negative outside.
double signed_distance(const Outline& o, double px, double py) {
    double best = INFINITY;
    bool inside = false;
    for (const auto& [a, b] : o.edges) {
        best = std::min(best, segment_distance_sq(px, py, o.x[a], o.y[a], o.x[b], o.y[b]));
        const double ya = o.y[a], yb = o.y[b];
        if ((ya > py) != (yb > py) && px < o.x[a] + (py - ya) * (o.x[b] - o.x[a]) / (yb - ya)) inside = !inside;
    }
    const double d = std::sqrt(best);
    return inside ? d : -d;
}

// The ring's area (m², of its absolute shoelace sum) and centroid in its frame.
void area_and_centroid(const Outline& o, double& area, double& cx, double& cy) {
    double a = 0, sx = 0, sy = 0;
    const size_t n = o.x.size();
    for (size_t k = 0; k < n; k++) {
        const size_t j = (k + 1) % n;
        const double c = o.x[k] * o.y[j] - o.x[j] * o.y[k];
        a += c;
        sx += (o.x[k] + o.x[j]) * c;
        sy += (o.y[k] + o.y[j]) * c;
    }
    area = a / 2;
    cx = area != 0 ? sx / 6 / area : 0;
    cy = area != 0 ? sy / 6 / area : 0;
    area = std::abs(area);
}

// Mapbox's polylabel in the frame, to `precision` metres, starting from the
// seed: the point inside farthest from the outline.
std::pair<double, double> polylabel(const Outline& o, double precision, double seed_x, double seed_y) {
    double minx = INFINITY, miny = INFINITY, maxx = -INFINITY, maxy = -INFINITY;
    for (size_t k = 0; k < o.x.size(); k++) {
        minx = std::min(minx, o.x[k]);
        maxx = std::max(maxx, o.x[k]);
        miny = std::min(miny, o.y[k]);
        maxy = std::max(maxy, o.y[k]);
    }
    const double w = maxx - minx, h = maxy - miny, cell = std::max(std::min(w, h), std::max(w, h) / 2000);
    if (!(cell > 0)) return {seed_x, seed_y};
    struct Cell {
        double x, y, half, d, max;
    };
    auto make = [&](double x, double y, double half) {
        Cell c{x, y, half, signed_distance(o, x, y), 0};
        c.max = c.d + half * std::sqrt(2.0);
        return c;
    };
    auto less = [](const Cell& a, const Cell& b) { return a.max < b.max; };
    std::priority_queue<Cell, std::vector<Cell>, decltype(less)> queue(less);
    const double half = cell / 2;
    for (double x = minx; x < maxx; x += cell)
        for (double y = miny; y < maxy; y += cell) queue.push(make(x + half, y + half, half));
    Cell best = make(seed_x, seed_y, 0);
    const Cell box = make(minx + w / 2, miny + h / 2, 0);
    if (box.d > best.d) best = box;
    for (int it = 0; !queue.empty() && it < 40000; it++) {
        const Cell c = queue.top();
        queue.pop();
        if (c.d > best.d) best = c;
        if (c.max - best.d <= precision) continue;
        const double h2 = c.half / 2;
        queue.push(make(c.x - h2, c.y - h2, h2));
        queue.push(make(c.x + h2, c.y - h2, h2));
        queue.push(make(c.x - h2, c.y + h2, h2));
        queue.push(make(c.x + h2, c.y + h2, h2));
    }
    return {best.x, best.y};
}

// The outline's area inside the circle of each byte's radius round the
// frame's origin, from kRays rays: each ray's inside stretches by its own
// crossings' parity, so a ray that grazes a vertex spoils itself alone.
std::vector<double> area_inside(const Outline& o) {
    struct Event {
        double t;
        int d;
    };
    std::vector<Event> events;
    int inside_at_origin = 0;
    std::vector<double> ts;
    for (int j = 0; j < kRays; j++) {
        const double th = (j + 0.5) * 2 * kPi / kRays, dx = std::cos(th), dy = std::sin(th);
        ts.clear();
        for (const auto& [a, b] : o.edges) {
            const double px = o.x[a], py = o.y[a], ex = o.x[b] - px, ey = o.y[b] - py;
            const double den = dx * ey - dy * ex;
            if (den == 0) continue;
            const double t = (px * ey - py * ex) / den, u = (px * dy - py * dx) / den;
            if (t > 0 && u >= 0 && u < 1) ts.push_back(t);
        }
        std::sort(ts.begin(), ts.end());
        bool in = ts.size() % 2 == 1;
        if (in) inside_at_origin++;
        for (double t : ts) {
            events.push_back({t, in ? -1 : +1});
            in = !in;
        }
    }
    std::sort(events.begin(), events.end(), [](const Event& a, const Event& b) { return a.t < b.t; });
    const double dth = 2 * kPi / kRays;
    std::vector<double> ain(256, 0);
    int rays_in = inside_at_origin;
    double acc = 0, prev = 0;
    size_t e = 0;
    for (int k = kFirstCircle; k <= 255; k++) {
        const double r = radius_of(k);
        while (e < events.size() && events[e].t <= r) {
            acc += dth / 2 * rays_in * (events[e].t * events[e].t - prev * prev);
            prev = events[e].t;
            rays_in += events[e].d;
            e++;
        }
        ain[k] = acc + dth / 2 * rays_in * (r * r - prev * prev);
    }
    return ain;
}

// The ring with each longitude taken across the antimeridian to within 180
// degrees of lng, as the frame of a centre at lng takes it: the ring itself,
// vertex for vertex, wherever it keeps within 180 degrees of lng.
std::vector<NodeCoord> unwrapped(const std::vector<NodeCoord>& ring, double lng) {
    std::vector<NodeCoord> out = ring;
    for (NodeCoord& v : out) {
        const double d = double(v.lng) - lng;
        if (d > 180.0) v.lng -= 360.0f;
        else if (d < -180.0) v.lng += 360.0f;
    }
    return out;
}

// Whether the ring holds together in the frame of a centre at longitude lng:
// no edge, the closing one included, crosses the meridian opposite it,
// where the frame's x wraps.
bool whole_in_frame(const std::vector<NodeCoord>& ring, double lng) {
    for (size_t a = 0; a < ring.size(); a++) {
        const NodeCoord& p = ring[a];
        const NodeCoord& q = ring[(a + 1) % ring.size()];
        if (std::abs(wrap180(q.lng - lng) - wrap180(p.lng - lng)) > 180.0) return false;
    }
    return true;
}

// lib.rs point_in_ring, in f32 as there, of the ring as the point's frame
// takes it (unwrapped round lng): for a ring that keeps within 180 degrees
// of the point, the server's test of the ring itself.
bool server_contains(float lat, float lng, const std::vector<NodeCoord>& ring) {
    if (ring.empty()) return false;
    const std::vector<NodeCoord> v = unwrapped(ring, lng);
    bool inside = false;
    for (size_t i = 0, j = v.size() - 1; i < v.size(); j = i++) {
        if (((v[i].lng > lng) != (v[j].lng > lng)) &&
            (lat < (v[j].lat - v[i].lat) * (lng - v[i].lng) / (v[j].lng - v[i].lng) + v[i].lat))
            inside = !inside;
    }
    return inside;
}

}  // namespace

double radius_of(int byte) {
    if (byte < kFirstCircle || byte > 255) return 0.0;
    const int step = byte - kFirstCircle;
    return std::ldexp(0.5, step / 12) * kTwelfthRootsOfTwo[step % 12];
}

Frame::Frame(double clat, double clng) : lat(clat), lng(clng), cos_lat(std::cos(clat * kPi / 180.0)) {}
double Frame::x(double point_lng) const { return wrap180(point_lng - lng) * cos_lat * kMetresPerDegree; }
double Frame::y(double point_lat) const { return (point_lat - lat) * kMetresPerDegree; }
double Frame::lat_at(double py) const { return lat + py / kMetresPerDegree; }
double Frame::lng_at(double px) const { return wrap180(lng + px / (cos_lat * kMetresPerDegree)); }

Circle circle_of(const std::vector<NodeCoord>& ring, float lat, float lng) {
    const Circle none{lat, lng, kNoCircle};
    if (ring.size() < 3) return none;
    // The record point's frame, unless the ring crosses the antimeridian
    // half the world from it: the builder's record point is its vertices'
    // mean in raw longitudes, which for a ring across the antimeridian lies
    // far from it. Then the frame of their mean taken across it.
    double centre_lng = lng;
    if (!whole_in_frame(ring, lng)) {
        double sum = 0;
        for (const NodeCoord& v : ring) sum += wrap180(double(v.lng) - ring[0].lng);
        centre_lng = wrap180(ring[0].lng + sum / double(ring.size()));
    }
    const Frame f0(lat, centre_lng);
    const Outline o0 = outline_in(ring, f0);
    if (o0.edges.size() < 3) return none;
    // The area sets the pole's precision alone: lobes wound opposite ways
    // cancel in it, as in crad, and a ring of none has a pole outside it.
    double area, cx, cy;
    area_and_centroid(o0, area, cx, cy);
    const double equal_area_radius = std::sqrt(area / kPi);

    // The seeds: the record point (the frame's origin), the area centroid
    // and the builder's interior point, each as a record would store it.
    double seed_x = 0, seed_y = 0, seed_d = signed_distance(o0, 0, 0);
    auto try_seed = [&](double slat, double slng) {
        const double x = f0.x(static_cast<float>(slng)), y = f0.y(static_cast<float>(slat));
        const double d = signed_distance(o0, x, y);
        if (d > seed_d) {
            seed_d = d;
            seed_x = x;
            seed_y = y;
        }
    };
    try_seed(f0.lat_at(cy), f0.lng_at(cx));
    {
        std::vector<NodeCoord> closed = unwrapped(ring, centre_lng);
        if (!same_vertex(closed.front(), closed.back())) closed.push_back(closed.front());
        const RingSpan span{0, static_cast<uint32_t>(closed.size())};
        const LatLng ip = interior_point(closed.data(), &span, 1);
        try_seed(ip.first, ip.second);
    }
    const auto [px, py] = polylabel(o0, std::max(0.25, 0.002 * equal_area_radius), seed_x, seed_y);
    const float pole_lat = static_cast<float>(f0.lat_at(py)), pole_lng = static_cast<float>(f0.lng_at(px));
    if (!server_contains(pole_lat, pole_lng, ring)) return {pole_lat, pole_lng, kNoCircle};

    const Outline o = outline_in(ring, Frame(pole_lat, pole_lng));
    const std::vector<double> ain = area_inside(o);
    uint8_t best = kNoCircle;
    double best_score = 0;
    for (int k = kFirstCircle; k <= 255; k++) {
        const double r = radius_of(k);
        const double score = ain[k] - 2.0 * (kPi * r * r - ain[k]);
        if (score > best_score) {
            best_score = score;
            best = static_cast<uint8_t>(k);
        }
    }
    return {pole_lat, pole_lng, best};
}

std::vector<uint64_t> circle_cells(double lat, double lng, double r, int level) {
    const S2CellId centre = S2CellId(S2LatLng::FromDegrees(lat, lng)).parent(level);
    std::vector<uint64_t> out;
    if (!(r > 0)) {
        out.push_back(centre.id());
        return out;
    }
    const Frame f(lat, lng);
    const double dlat = r / kMetresPerDegree;
    const double lat_lo = std::max(-90.0, lat - dlat), lat_hi = std::min(90.0, lat + dlat);
    const bool all_longitudes =
        lat - dlat <= -90.0 || lat + dlat >= 90.0 || !(f.cos_lat > 0) || r / (kMetresPerDegree * f.cos_lat) >= 180.0;
    S1Interval lngs = S1Interval::Full();
    if (!all_longitudes) {
        const double dlng = r / (kMetresPerDegree * f.cos_lat);
        lngs = S1Interval(wrap180(lng - dlng) * kPi / 180.0, wrap180(lng + dlng) * kPi / 180.0);
    }
    const S2LatLngRect rect(R1Interval(lat_lo * kPi / 180.0, lat_hi * kPi / 180.0), lngs);
    S2RegionCoverer::Options options;
    options.set_max_level(level);
    options.set_max_cells(MAX_S2_CELLS_PER_POLY);
    S2RegionCoverer coverer(options);
    const S2CellUnion covering = coverer.GetCovering(rect);

    // The nearest the cell's bounding rectangle comes to the centre, in the
    // centre's frame (affine in lat/lng, so a rectangle stays one).
    auto beyond = [&](S2CellId id) {
        const S2LatLngRect b = S2Cell(id).GetRectBound();
        const double lo = b.lat_lo().degrees(), hi = b.lat_hi().degrees();
        const double ny = lat < lo ? lo - lat : (lat > hi ? lat - hi : 0.0);
        double nx = 0;
        if (!b.lng().Contains(lng * kPi / 180.0)) {
            const double west = std::abs(wrap180(lng - b.lng_lo().degrees()));
            const double east = std::abs(wrap180(b.lng_hi().degrees() - lng));
            nx = std::min(west, east);
        }
        return std::hypot(nx * f.cos_lat * kMetresPerDegree, ny * kMetresPerDegree) > r;
    };
    for (const S2CellId& cell : covering.cell_ids()) {
        const S2CellId begin = cell.level() < level ? cell.range_min().parent(level) : cell.parent(level);
        const S2CellId end = cell.level() < level ? cell.range_max().parent(level) : begin;
        for (S2CellId c = begin;; c = c.next()) {
            if (c == centre || !beyond(c)) out.push_back(c.id());
            if (c == end) break;
        }
    }
    out.push_back(centre.id());
    std::sort(out.begin(), out.end());
    out.erase(std::unique(out.begin(), out.end()), out.end());
    return out;
}

}  // namespace landmark_circles
