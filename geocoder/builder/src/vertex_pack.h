// Polygon vertex packing shared by the POI and addr vertex files: a
// POLY_HEADER_BYTES header (encoding tag, pad, bbox_min lat/lng as f32), then
// every vertex as unsigned deltas from bbox_min on the finest grid the
// polygon's span fits. Layout in types.h (VertexEncoding).
#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <utility>
#include <vector>

#include "types.h"

inline double vertex_lat(const NodeCoord& v) { return v.lat; }
inline double vertex_lng(const NodeCoord& v) { return v.lng; }
inline double vertex_lat(const std::pair<double, double>& v) { return v.first; }
inline double vertex_lng(const std::pair<double, double>& v) { return v.second; }

// An f32's place among the f32s in order, -0 and 0 alike, and the f32 at a
// place: F32_EXACT stores each coordinate as its place less the bbox
// minimum's. A coordinate's place is within 0x43340000 (180's) of 0, so
// the steps between any two fit a u32.
inline int64_t f32_place(float f) {
    uint32_t b;
    std::memcpy(&b, &f, 4);
    return (b & 0x80000000u) ? -int64_t(b & 0x7fffffffu) : int64_t(b);
}
inline float f32_at_place(int64_t place) {
    const uint32_t b = place < 0 ? 0x80000000u | uint32_t(-place) : uint32_t(place);
    float f;
    std::memcpy(&f, &b, 4);
    return f;
}

// How one polygon packs: its encoding, grid, bbox minimum and byte size.
struct PolygonPacking {
    VertexEncoding enc;
    double scale;
    double min_lat, min_lng;
    size_t bytes;
};

// Picks the smallest encoding that fits n >= 1 vertices. u16 max = 65535;
// span thresholds use 65535 * scale to leave no headroom.
template <class Vertex>
PolygonPacking plan_polygon(const Vertex* verts, size_t n) {
    double min_lat = vertex_lat(verts[0]), max_lat = min_lat;
    double min_lng = vertex_lng(verts[0]), max_lng = min_lng;
    for (size_t k = 1; k < n; k++) {
        double lat = vertex_lat(verts[k]), lng = vertex_lng(verts[k]);
        if (lat < min_lat) min_lat = lat;
        if (lat > max_lat) max_lat = lat;
        if (lng < min_lng) min_lng = lng;
        if (lng > max_lng) max_lng = lng;
    }
    double max_span = std::max(max_lat - min_lat, max_lng - min_lng);

    PolygonPacking p{VertexEncoding::U32_1CM, 1e-7, min_lat, min_lng, 0};
    if (max_span < 65535.0 * 1e-6) {
        // 11 cm grid, 7.3 km bbox — POI building footprints
        p.enc = VertexEncoding::U16_011M; p.scale = 1e-6;
    } else if (max_span < 65535.0 * 1e-5) {
        // 1.1 m grid, 73 km bbox — most cities, suburbs, neighbourhoods
        p.enc = VertexEncoding::U16_1M; p.scale = 1e-5;
    } else if (max_span < 65535.0 * 1e-4) {
        // 11 m grid, 730 km bbox — counties, regions, small countries
        p.enc = VertexEncoding::U16_11M; p.scale = 1e-4;
    }
    // else u32 @ 1 cm — fits any polygon (max span ~214 deg)
    p.bytes = POLY_HEADER_BYTES + n * VERTEX_STRIDE[static_cast<uint8_t>(p.enc)];
    return p;
}

// Writes the p.bytes of one polygon at dst.
template <class Vertex>
void pack_polygon(uint8_t* dst, const PolygonPacking& p, const Vertex* verts, size_t n) {
    dst[0] = static_cast<uint8_t>(p.enc);
    dst[1] = 0;  // padding
    float bml = static_cast<float>(p.min_lat);
    float bmg = static_cast<float>(p.min_lng);
    std::memcpy(dst + 2, &bml, 4);
    std::memcpy(dst + 6, &bmg, 4);
    dst += POLY_HEADER_BYTES;
    if (p.enc == VertexEncoding::F32_EXACT) {
        for (size_t k = 0; k < n; k++, dst += 8) {
            const uint32_t qlat = static_cast<uint32_t>(f32_place(static_cast<float>(vertex_lat(verts[k]))) - f32_place(bml));
            const uint32_t qlng = static_cast<uint32_t>(f32_place(static_cast<float>(vertex_lng(verts[k]))) - f32_place(bmg));
            std::memcpy(dst, &qlat, 4);
            std::memcpy(dst + 4, &qlng, 4);
        }
        return;
    }
    for (size_t k = 0; k < n; k++) {
        double dlat = (vertex_lat(verts[k]) - p.min_lat) / p.scale;
        double dlng = (vertex_lng(verts[k]) - p.min_lng) / p.scale;
        if (p.enc == VertexEncoding::U32_1CM) {
            uint32_t qlat = static_cast<uint32_t>(std::lround(dlat));
            uint32_t qlng = static_cast<uint32_t>(std::lround(dlng));
            std::memcpy(dst, &qlat, 4);
            std::memcpy(dst + 4, &qlng, 4);
            dst += 8;
        } else {
            uint16_t qlat = static_cast<uint16_t>(std::lround(dlat));
            uint16_t qlng = static_cast<uint16_t>(std::lround(dlng));
            std::memcpy(dst, &qlat, 2);
            std::memcpy(dst + 2, &qlng, 2);
            dst += 4;
        }
    }
}

// Packs one polygon at dst and returns its byte size.
template <class Vertex>
size_t pack_polygon_at(uint8_t* dst, const Vertex* verts, size_t n) {
    PolygonPacking p = plan_polygon(verts, n);
    pack_polygon(dst, p, verts, n);
    return p.bytes;
}

// Whether a reader decodes the vertex packed by p (pack_polygon) back to the
// f32 value the vertex has, as unpack_polygon decodes it.
template <class Vertex>
bool packs_exactly(const PolygonPacking& p, const Vertex& v) {
    if (p.enc == VertexEncoding::F32_EXACT) {
        auto exact = [&](double value, double min) {
            const float base = static_cast<float>(min), f = static_cast<float>(value);
            const int64_t q = f32_place(f) - f32_place(base);
            return q >= 0 && q <= int64_t(UINT32_MAX) && f32_at_place(f32_place(base) + q) == f;
        };
        return exact(vertex_lat(v), p.min_lat) && exact(vertex_lng(v), p.min_lng);
    }
    auto exact = [&](double value, double min) {
        const double q = static_cast<double>(std::lround((value - min) / p.scale));
        return static_cast<float>(static_cast<float>(min) + q * p.scale) == static_cast<float>(value);
    };
    return exact(vertex_lat(v), p.min_lat) && exact(vertex_lng(v), p.min_lng);
}

// The packing of n >= 1 vertices that keeps them as they are, every one
// decoding back to its f32 value: plan_polygon's where it does, else the
// u32 grid of 1e-7 degrees (OSM's own) where that does, else F32_EXACT,
// which always does. The 1e-7 grid keeps every f32 coordinate of at least
// 1 degree in size (an f32 step there is wider than the grid's) but not
// every one nearer 0. For the dirs that store outlines as OSM has them:
// plan_polygon's coarser grids round every vertex to their own (11 cm to
// 11 m).
template <class Vertex>
PolygonPacking plan_polygon_exact(const Vertex* verts, size_t n) {
    auto keeps_all = [&](const PolygonPacking& p) {
        for (size_t k = 0; k < n; k++)
            if (!packs_exactly(p, verts[k])) return false;
        return true;
    };
    auto as = [&](PolygonPacking p, VertexEncoding enc) {
        p.enc = enc;
        p.scale = VERTEX_SCALE[static_cast<uint8_t>(enc)];
        p.bytes = POLY_HEADER_BYTES + n * VERTEX_STRIDE[static_cast<uint8_t>(enc)];
        return p;
    };
    PolygonPacking p = plan_polygon(verts, n);
    if (keeps_all(p)) return p;
    if (p.enc != VertexEncoding::U32_1CM) {
        p = as(p, VertexEncoding::U32_1CM);
        if (keeps_all(p)) return p;
    }
    return as(p, VertexEncoding::F32_EXACT);
}

// The n vertices a reader decodes from one packed polygon at src: each delta
// on the encoding's grid from the f32 bbox_min, in double, rounded to f32, or
// F32_EXACT's f32 that many places on from it (the server's Grid::decode).
inline std::vector<NodeCoord> unpack_polygon(const uint8_t* src, size_t n) {
    const uint8_t enc = src[0];
    float min_lat, min_lng;
    std::memcpy(&min_lat, src + 2, 4);
    std::memcpy(&min_lng, src + 6, 4);
    const double scale = VERTEX_SCALE[enc];
    const uint8_t* at = src + POLY_HEADER_BYTES;
    std::vector<NodeCoord> out(n);
    if (enc == static_cast<uint8_t>(VertexEncoding::F32_EXACT)) {
        for (size_t k = 0; k < n; k++, at += 8) {
            uint32_t q[2];
            std::memcpy(q, at, 8);
            out[k] = {f32_at_place(f32_place(min_lat) + q[0]), f32_at_place(f32_place(min_lng) + q[1])};
        }
        return out;
    }
    for (size_t k = 0; k < n; k++, at += VERTEX_STRIDE[enc]) {
        double dlat, dlng;
        if (enc == static_cast<uint8_t>(VertexEncoding::U32_1CM)) {
            uint32_t q[2];
            std::memcpy(q, at, 8);
            dlat = q[0], dlng = q[1];
        } else {
            uint16_t q[2];
            std::memcpy(q, at, 4);
            dlat = q[0], dlng = q[1];
        }
        out[k] = {static_cast<float>(min_lat + dlat * scale), static_cast<float>(min_lng + dlng * scale)};
    }
    return out;
}
