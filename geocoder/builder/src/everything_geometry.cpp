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
    Geometry ring(const Ring& points) const {
        auto* seq = GEOSCoordSeq_create_r(ctx, points.size(), 2);
        if (!seq) throw GeosError("cannot allocate POI polygon coordinate sequence");
        for (size_t i = 0; i < points.size(); ++i) {
            if (!GEOSCoordSeq_setXY_r(ctx, seq, i, points[i].lon(), points[i].lat())) {
                GEOSCoordSeq_destroy_r(ctx, seq);
                throw GeosError("cannot set POI polygon coordinate");
            }
        }
        return own(GEOSGeom_createLinearRing_r(ctx, seq));
    }
    Geometry polygon(const NestedPolygon<PackedLocation>& p) const {
        auto shell = ring(p.outer);
        std::vector<Geometry> holes;
        for (const auto& h : p.holes) holes.push_back(ring(h));
        auto raw = release(holes);
        return own(GEOSGeom_createPolygon_r(ctx, shell.release(), raw.data(), raw.size()));
    }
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

    // Keep islands and holes together so a replacement edge cannot cross a sibling.
    try {
        Geos geos;
        std::vector<Geos::Geometry> parts;
        for (const auto& p : polygons) parts.push_back(geos.polygon(p));
        auto raw = Geos::release(parts);
        auto multi = geos.own(GEOSGeom_createCollection_r(geos.ctx, GEOS_MULTIPOLYGON, raw.data(), raw.size()));
        auto simplified = geos.own(GEOSTopologyPreserveSimplify_r(geos.ctx, multi.get(), POI_SIMPLIFY_DEGREES));
        if (GEOSGetNumGeometries_r(geos.ctx, simplified.get()) != static_cast<int>(polygons.size()))
            throw GeosError("simplified POI geometry lost a polygon");
        Polygons result(polygons.size());
        for (size_t i = 0; i < polygons.size(); ++i) {
            auto& p = result[i];
            p.holes.resize(polygons[i].holes.size());
            auto* part = GEOSGetGeometryN_r(geos.ctx, simplified.get(), i);
            if (!part || GEOSGetNumInteriorRings_r(geos.ctx, part) != static_cast<int>(p.holes.size()))
                throw GeosError("simplified POI geometry lost a component");
            geos.read(GEOSGetExteriorRing_r(geos.ctx, part), p.outer);
            for (size_t j = 0; j < p.holes.size(); ++j) geos.read(GEOSGetInteriorRingN_r(geos.ctx, part, j), p.holes[j]);
        }
        polygons.swap(result);
        return true;
    } catch (const GeosError&) {
        return false;
    }
}
}
