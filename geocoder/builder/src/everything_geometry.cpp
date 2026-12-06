#include "everything_geometry.h"

#include <geos_c.h>
#include <memory>

namespace everything {
namespace {
using Ring = std::vector<PackedLocation>;

size_t polygon_bytes(size_t rings, size_t points) {
    // GSERIALIZED pads the array of 32-bit ring counts to a double boundary.
    return 2 * sizeof(uint32_t) + ((rings + 1) / 2 + 2 * points) * sizeof(double);
}

struct GeosError : std::runtime_error { using std::runtime_error::runtime_error; };

class Geos {
public:
    Geos() : ctx(GEOS_init_r()) {
        if (!ctx) throw GeosError("cannot initialise GEOS");
    }
    ~Geos() { GEOS_finish_r(ctx); }

    struct Destroy {
        GEOSContextHandle_t ctx;
        void operator()(GEOSGeometry* g) const { GEOSGeom_destroy_r(ctx, g); }
    };
    using Geometry = std::unique_ptr<GEOSGeometry, Destroy>;

    Geometry own(GEOSGeometry* g) const {
        if (!g) throw GeosError("invalid geometry while simplifying a POI polygon");
        return Geometry(g, Destroy{ctx});
    }
    // A ring as a closed line string. It must be one a polygon could take
    // (closed, four points or more), as GEOS checks a polygon's rings.
    Geometry closed_line(const Ring& points) const {
        if (!is_ring(points)) throw GeosError("a POI polygon ring that isn't closed");
        auto* seq = GEOSCoordSeq_create_r(ctx, points.size(), 2);
        if (!seq) throw GeosError("cannot allocate POI polygon coordinate sequence");
        for (size_t i = 0; i < points.size(); ++i) {
            if (!GEOSCoordSeq_setXY_r(ctx, seq, i, points[i].lon(), points[i].lat())) {
                GEOSCoordSeq_destroy_r(ctx, seq);
                throw GeosError("cannot set POI polygon coordinate");
            }
        }
        return own(GEOSGeom_createLineString_r(ctx, seq));
    }
    static bool is_ring(const Ring& points) { return points.size() >= 4 && points.front() == points.back(); }
    static std::vector<GEOSGeometry*> release(std::vector<Geometry>& parts) {
        std::vector<GEOSGeometry*> raw;
        raw.reserve(parts.size());
        for (auto& p : parts) raw.push_back(p.release());
        return raw;
    }
    void read(const GEOSGeometry* g, Ring& ring) const {
        const auto* seq = g ? GEOSGeom_getCoordSeq_r(ctx, g) : nullptr;
        unsigned n;
        if (!seq || !GEOSCoordSeq_getSize_r(ctx, seq, &n)) throw GeosError("missing simplified ring");
        ring.resize(n);
        for (unsigned i = 0; i < n; ++i) {
            double x, y;
            if (!GEOSCoordSeq_getXY_r(ctx, seq, i, &x, &y)) throw GeosError("missing simplified vertex");
            ring[i] = pack_location(y, x);
        }
    }
    GEOSContextHandle_t ctx;
};
}

bool large_polygon(size_t rings, size_t points) {
    return POI_GEOMETRY_HEADER_BYTES + polygon_bytes(rings, points) > POI_SIMPLIFY_BYTES;
}

bool simplify_large_polygons(Polygons& polygons) {
    size_t bytes = POI_GEOMETRY_HEADER_BYTES;
    if (polygons.size() > 1) bytes += 2 * sizeof(uint32_t);
    for (const auto& p : polygons) {
        size_t points = p.outer.size();
        for (const auto& h : p.holes) points += h.size();
        bytes += polygon_bytes(1 + p.holes.size(), points);
    }
    if (bytes <= POI_SIMPLIFY_BYTES) return true;

    // Keep islands and holes together so a replacement edge cannot cross a
    // sibling: every ring in one topology-preserving simplification, in the
    // order a multipolygon would give them (each outer ring, then its
    // holes). They go in as closed line strings, not polygon rings. GEOS
    // simplifies the two alike, but may move a polygon ring's first vertex
    // (TaggedLineStringSimplifier::simplifyRingEndpoint, GEOS 3.12), and
    // before 3.12.3 (GH-1110) that frees a segment its output index still
    // holds: the rings after it were checked against freed memory, so one
    // build's outlines differed from the next's. A line string keeps its
    // ends, so that step never runs.
    try {
        Geos geos;
        std::vector<Geos::Geometry> lines;
        for (const auto& p : polygons) {
            lines.push_back(geos.closed_line(p.outer));
            for (const auto& h : p.holes) lines.push_back(geos.closed_line(h));
        }
        const int count = static_cast<int>(lines.size());
        auto raw = Geos::release(lines);
        auto multi = geos.own(GEOSGeom_createCollection_r(geos.ctx, GEOS_MULTILINESTRING, raw.data(), raw.size()));
        auto simplified = geos.own(GEOSTopologyPreserveSimplify_r(geos.ctx, multi.get(), POI_SIMPLIFY_DEGREES));
        if (GEOSGetNumGeometries_r(geos.ctx, simplified.get()) != count)
            throw GeosError("simplified POI geometry lost a ring");
        Polygons result(polygons.size());
        int line = 0;
        auto next = [&](Ring& ring) {
            geos.read(GEOSGetGeometryN_r(geos.ctx, simplified.get(), line++), ring);
            if (!Geos::is_ring(ring)) throw GeosError("a simplified POI polygon ring that isn't closed");
        };
        for (size_t i = 0; i < polygons.size(); ++i) {
            auto& p = result[i];
            next(p.outer);
            p.holes.resize(polygons[i].holes.size());
            for (auto& hole : p.holes) next(hole);
        }
        polygons.swap(result);
        return true;
    } catch (const GeosError&) {
        return false;
    }
}
}
