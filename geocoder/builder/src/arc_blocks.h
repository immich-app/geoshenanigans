// The blocks of the arc files: arc_vertices.bin holds one arc block per arc
// slot, admin_rings.bin one ring block per polygon slot (arcs-design §4.2,
// §4.4). Integers are little-endian, varints LEB128, and signed values go
// through zigzag.
//
// An arc block is a flags byte (bits 0-1 k, the index of its grid step in
// kGridSteps: coordinates are in units of 1, 100, 1000 or 2000 e7; bit 2
// second-order deltas; bits 3-6 the base width b / 2; bit 7 a box follows),
// the first vertex, the box of its vertices when it has kArcBboxMinVertices
// or more, then its deltas in bit-packed groups of up to kArcGroup vertices.
// The first vertex is lat_u | lng_u << kFirstLatBits[k] in kFirstBytes[k]
// little-endian bytes, with lat_u = lat + 90 degrees and lng_u = lng + 180
// degrees in grid units (31 + 32 bits in 8 bytes at step 1, 25 + 26 in 7 at
// 100, 21 + 22 in 6 at 1000, 20 + 21 in 6 at 2000). The box is a byte W (1 to
// 4, the fewest that hold its sides), then d0 = ceil((lng0 - min lng) / 16),
// d1 = ceil((max lng - lng0) / 16) and d2 = ceil((max lat - lat0) / 16) in
// grid units, W bytes each, from the first vertex (lat0, lng0): a reader's
// box is [lng0 - 16 d0, lng0 + 16 d1, lat0 + 16 d2], which holds every vertex
// (readers only skip work by it, so rounding it outward is exact). A delta is zz(Δ) of the
// vertex's coordinate and the one before it, or with second-order deltas
// zz(Δ - the Δ before it) (0 before the first), whichever block is smaller.
// A group is a header byte dl << 4 | dg, then its kArcGroup (fewer in the
// last group) latitude deltas at b + dl bits each, then its longitude
// deltas at b + dg bits, LSB first, padded to a byte. A short last group's
// two widths sum to at least 8 bits, so its vertex count follows from its
// bytes, and so the arc's from its block's length.
//
// A ring block is a polygon's rings, its outer ring first, back to back. A
// ring is one or more chunks of refs to arc slots: a head varint
// (refs << 2 | has_box << 1 | last_in_ring); with a box, the box; then its
// first ref; with a box, a varint of the bytes of its other refs; then those.
// A box is the extent in e7 units of its arcs' vertices as the dir's arc
// blocks store them (min longitude, max longitude, max latitude), rounded
// outward to steps of kChunkBoxUnit e7 units (the min down, the maxes up), so
// a reader skips a chunk by it with no slack; it is stored as three varints,
// each zz(the side in steps - that side of the box of the boxed chunk before
// it in the ring block, 0 for the first). The first ref is
// varint(zz(slot - the first slot of the chunk before it in the ring block, 0
// for the first) << 1 | reversed), each other ref varint(zz(slot - the slot
// before it in the chunk) << 1 | reversed); a reader that skips a chunk by
// its box still reads its first ref, which the next chunk's is coded
// against. A ring of at most kChunkBoxMinRefs refs is one chunk without a
// box; a longer one is cut where its refs' planet slots say (kRefChunkMin,
// kRefChunkMax, kRefChunkCutMask), so a ref put in or taken out changes only
// the chunk around it (and the deltas of the chunk after it) and the cuts are
// the planet's in every region.
#pragma once

#include <algorithm>
#include <climits>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <vector>

#include "packed_location.h"
#include "types.h"

// splitmix64's finalizer: a bijection of 64-bit values that spreads every bit.
inline uint64_t mix64(uint64_t x) {
    x ^= x >> 30;
    x *= 0xbf58476d1ce4e5b9ull;
    x ^= x >> 27;
    x *= 0x94d049bb133111ebull;
    x ^= x >> 31;
    return x;
}

// An extent in e7 units, the three sides a north ray's skip reads.
struct ArcBox {
    int32_t min_lng = INT32_MAX;
    int32_t max_lng = INT32_MIN;
    int32_t max_lat = INT32_MIN;

    void add(PackedLocation p) {
        if (p.lon_e7 < min_lng) min_lng = p.lon_e7;
        if (p.lon_e7 > max_lng) max_lng = p.lon_e7;
        if (p.lat_e7 > max_lat) max_lat = p.lat_e7;
    }
    void add(const ArcBox& b) {
        if (b.min_lng < min_lng) min_lng = b.min_lng;
        if (b.max_lng > max_lng) max_lng = b.max_lng;
        if (b.max_lat > max_lat) max_lat = b.max_lat;
    }
};
inline bool operator==(const ArcBox& a, const ArcBox& b) {
    return a.min_lng == b.min_lng && a.max_lng == b.max_lng && a.max_lat == b.max_lat;
}

namespace arc_blocks {

inline uint64_t zigzag(int64_t v) { return (static_cast<uint64_t>(v) << 1) ^ static_cast<uint64_t>(v >> 63); }
inline int64_t unzigzag(uint64_t z) { return static_cast<int64_t>(z >> 1) ^ -static_cast<int64_t>(z & 1); }

// The e7 units a ring chunk's box side steps by.
constexpr int64_t kChunkBoxUnit = 1024;
// The steps a box side may take: those whose e7 value fits i32.
constexpr int64_t kChunkBoxMinStep = -(int64_t(1) << 31) / kChunkBoxUnit, kChunkBoxMaxStep = ((int64_t(1) << 31) - 1) / kChunkBoxUnit;

inline int64_t floor_div(int64_t a, int64_t b) { return a >= 0 ? a / b : -((-a + b - 1) / b); }
inline int64_t ceil_div(int64_t a, int64_t b) { return -floor_div(-a, b); }

// A box as a ring chunk stores it: its sides in steps of kChunkBoxUnit,
// rounded outward (the min longitude down, the max longitude and latitude
// up).
struct BoxSteps {
    int64_t west = 0, east = 0, north = 0;
};
inline BoxSteps box_steps(const ArcBox& b) {
    return {floor_div(b.min_lng, kChunkBoxUnit), ceil_div(b.max_lng, kChunkBoxUnit), ceil_div(b.max_lat, kChunkBoxUnit)};
}
// The box a reader rebuilds from the steps, in e7 units: it holds `b`.
inline ArcBox rounded_box(const ArcBox& b) {
    const BoxSteps s = box_steps(b);
    ArcBox out;
    out.min_lng = static_cast<int32_t>(s.west * kChunkBoxUnit);
    out.max_lng = static_cast<int32_t>(s.east * kChunkBoxUnit);
    out.max_lat = static_cast<int32_t>(s.north * kChunkBoxUnit);
    return out;
}

// The encoders write at `out` and return how many bytes they wrote; given a
// null `out` they write nothing and return how many they would.
inline size_t put_varint(uint64_t v, uint8_t* out) {
    size_t n = 0;
    do {
        const uint8_t byte = static_cast<uint8_t>(v & 0x7f) | (v >= 0x80 ? 0x80 : 0);
        if (out) out[n] = byte;
        n++;
        v >>= 7;
    } while (v);
    return n;
}

inline size_t put_i32(int32_t v, uint8_t* out) {
    if (out) {
        const uint32_t u = static_cast<uint32_t>(v);
        for (int i = 0; i < 4; i++) out[i] = static_cast<uint8_t>(u >> (8 * i));
    }
    return 4;
}

// The decoders read from `p` up to `end` and say whether what they read is
// well formed: none reads past `end`.
inline bool get_varint(const uint8_t*& p, const uint8_t* end, uint64_t& v) {
    v = 0;
    for (int shift = 0; shift < 64; shift += 7) {
        if (p == end) return false;
        const uint8_t byte = *p++;
        if (shift == 63 && byte > 1) return false;  // past 64 bits
        v |= static_cast<uint64_t>(byte & 0x7f) << shift;
        if (!(byte & 0x80)) return true;
    }
    return false;
}

inline bool get_i32(const uint8_t*& p, const uint8_t* end, int32_t& v) {
    if (end - p < 4) return false;
    uint32_t u = 0;
    for (int i = 0; i < 4; i++) u |= static_cast<uint32_t>(p[i]) << (8 * i);
    v = static_cast<int32_t>(u);
    p += 4;
    return true;
}

constexpr uint8_t kGridMask = 0x03;
// The grid steps a block's k indexes, in e7 units, ascending: each a multiple
// of the ones before it, so an arc's finest vertex grid holds them all.
constexpr int32_t kGridSteps[4] = {1, 100, 1000, 2000};
// Per k: the bits of the first vertex's latitude, and its bytes.
constexpr int kFirstLatBits[4] = {31, 25, 21, 20};
constexpr size_t kFirstBytes[4] = {8, 7, 6, 6};
// 90 and 180 degrees in e7 units, which the first vertex is offset by.
constexpr int64_t kLatOffsetE7 = 900000000, kLngOffsetE7 = 1800000000;
// The grid units a box side's stored step stands for.
constexpr int64_t kBoxUnit = 16;
constexpr uint8_t kSecondOrder = 0x04;
constexpr int kBaseWidthShift = 3;  // bits 3-6: the base width b / 2
constexpr uint8_t kHasBox = 0x80;
// Vertices (deltas) per bit-packed group.
constexpr size_t kArcGroup = 16;
// The widest delta a group stores: b <= 30 and b + 15.
constexpr int kArcMaxDeltaBits = 45;

inline int bit_width(uint64_t v) { return v ? 64 - __builtin_clzll(v) : 0; }

// The deltas of an arc's vertices `lat`/`lng` (grid units) as zz values,
// first-order (Δ) or second-order (Δ minus the Δ before it).
inline void arc_deltas(const std::vector<int64_t>& lat, const std::vector<int64_t>& lng, bool second_order,
                       std::vector<uint64_t>& zl, std::vector<uint64_t>& zg) {
    const size_t m = lat.size() - 1;
    zl.resize(m);
    zg.resize(m);
    int64_t prev_lat = 0, prev_lng = 0;
    for (size_t i = 0; i < m; i++) {
        const int64_t dl = lat[i + 1] - lat[i], dg = lng[i + 1] - lng[i];
        zl[i] = zigzag(second_order ? dl - prev_lat : dl);
        zg[i] = zigzag(second_order ? dg - prev_lng : dg);
        prev_lat = dl;
        prev_lng = dg;
    }
}

// The base width (even, at most 30) of an arc's zz deltas: the narrowest
// from which every group's widths are at most 15 bits wider.
inline int arc_base_width(const std::vector<uint64_t>& zl, const std::vector<uint64_t>& zg) {
    int widest = 0;
    for (size_t i = 0; i < zl.size(); i++) widest = std::max({widest, bit_width(zl[i]), bit_width(zg[i])});
    if (widest > kArcMaxDeltaBits) throw std::logic_error("an arc delta past 45 bits");
    const int over = std::max(0, widest - 15);
    return 2 * ((over + 1) / 2);
}

// The bytes of an arc's delta groups at base width b; writes them at `out`
// unless it is null.
inline size_t put_arc_groups(const std::vector<uint64_t>& zl, const std::vector<uint64_t>& zg, int b, uint8_t* out) {
    const size_t m = zl.size();
    size_t at = 0;
    for (size_t g = 0; g < m; g += kArcGroup) {
        const size_t c = std::min(kArcGroup, m - g);
        int wl = b, wg = b;
        for (size_t i = g; i < g + c; i++) {
            wl = std::max(wl, bit_width(zl[i]));
            wg = std::max(wg, bit_width(zg[i]));
        }
        // A short group's widths sum to 8 or more, so its count follows from its bytes.
        if (c < kArcGroup)
            while (wl + wg < 8) {
                if (wl - b < 15) wl++;
                else wg++;
            }
        if (out) out[at] = static_cast<uint8_t>((wl - b) << 4 | (wg - b));
        at++;
        const size_t bytes = (c * static_cast<size_t>(wl + wg) + 7) / 8;
        if (out) {
            uint64_t acc = 0;
            int n = 0;
            size_t o = at;
            auto put = [&](uint64_t v, int w) {
                // w <= 45 and n < 8 before, so acc holds every bit: a 45-bit value
                // goes in as two parts.
                while (w > 0) {
                    const int take = std::min(w, 56 - n);
                    acc |= (v & ((uint64_t(1) << take) - 1)) << n;
                    n += take;
                    v >>= take;
                    w -= take;
                    while (n >= 8) {
                        out[o++] = static_cast<uint8_t>(acc);
                        acc >>= 8;
                        n -= 8;
                    }
                }
            };
            for (size_t i = g; i < g + c; i++) put(zl[i], wl);
            for (size_t i = g; i < g + c; i++) put(zg[i], wg);
            if (n) out[o++] = static_cast<uint8_t>(acc);
            if (o != at + bytes) throw std::logic_error("an arc group's bytes don't add up");
        }
        at += bytes;
    }
    return at;
}

// The grid index k of a tier whose grid step is grid_e7 = kGridSteps[k] e7 units.
inline uint8_t grid_exponent(int32_t grid_e7) {
    for (uint8_t k = 0; k <= kGridMask; k++)
        if (kGridSteps[k] == grid_e7) return k;
    throw std::invalid_argument("an arc grid step of " + std::to_string(grid_e7) + " e7 units is not in the step table");
}

inline int32_t grid_step(uint8_t k) { return kGridSteps[k & kGridMask]; }

// The bytes of a box's sides of up to `widest`: the fewest of 1 to 4 that hold it.
inline size_t box_width(uint64_t widest) {
    size_t w = 1;
    while (w < 4 && (widest >> (8 * w)) != 0) w++;
    return w;
}
// A box's three sides from the first vertex (lat0, lng0) and the extent of
// the vertices, all in grid units: d0, d1, d2 (arc_blocks' doc).
inline void box_sides(int64_t lat0, int64_t lng0, int64_t min_lng, int64_t max_lng, int64_t max_lat, uint64_t d[3]) {
    auto up = [](int64_t v) { return uint64_t((v + kBoxUnit - 1) / kBoxUnit); };
    d[0] = up(lng0 - min_lng);
    d[1] = up(max_lng - lng0);
    d[2] = up(max_lat - lat0);
}

// The arc block of the n vertices vertex(0) ... vertex(n - 1) (PackedLocation
// values, each a multiple of kGridSteps[k] e7 units, on the globe), n >= 1.
template <class VertexAt>
size_t encode_arc(size_t n, VertexAt vertex, uint8_t k, uint8_t* out) {
    const int32_t step = grid_step(k);
    auto unit = [&](int32_t c) {
        if (c % step != 0) throw std::logic_error("an arc vertex off its tier's grid");
        return c / step;
    };
    const bool boxed = n >= kArcBboxMinVertices;
    // Per thread, so the builder's workers each reuse theirs.
    thread_local std::vector<int64_t> lat, lng;
    thread_local std::vector<uint64_t> z1l, z1g, z2l, z2g;
    lat.resize(n);
    lng.resize(n);
    int64_t min_lng = INT64_MAX, max_lng = INT64_MIN, max_lat = INT64_MIN;
    for (size_t i = 0; i < n; i++) {
        const PackedLocation v = vertex(i);
        lat[i] = unit(v.lat_e7);
        lng[i] = unit(v.lon_e7);
        min_lng = std::min(min_lng, lng[i]);
        max_lng = std::max(max_lng, lng[i]);
        max_lat = std::max(max_lat, lat[i]);
    }
    const int64_t lat_off = kLatOffsetE7 / step, lng_off = kLngOffsetE7 / step;
    const int64_t lat_u = lat[0] + lat_off, lng_u = lng[0] + lng_off;
    if (lat_u < 0 || lat_u > 2 * lat_off || lng_u < 0 || lng_u > 2 * lng_off) throw std::logic_error("an arc vertex off the globe");
    // First- or second-order deltas, whichever takes fewer bytes (first on a tie).
    arc_deltas(lat, lng, false, z1l, z1g);
    arc_deltas(lat, lng, true, z2l, z2g);
    const int b1 = arc_base_width(z1l, z1g), b2 = arc_base_width(z2l, z2g);
    const size_t bytes1 = put_arc_groups(z1l, z1g, b1, nullptr), bytes2 = put_arc_groups(z2l, z2g, b2, nullptr);
    const bool second = bytes2 < bytes1;
    const int b = second ? b2 : b1;
    size_t at = 0;
    auto put = [&](size_t bytes) { at += bytes; };
    if (out)
        out[0] = static_cast<uint8_t>(k | (second ? kSecondOrder : 0) | (b / 2) << kBaseWidthShift | (boxed ? kHasBox : 0));
    put(1);
    const uint64_t first = uint64_t(lat_u) | uint64_t(lng_u) << kFirstLatBits[k];
    if (out)
        for (size_t i = 0; i < kFirstBytes[k]; i++) out[at + i] = static_cast<uint8_t>(first >> (8 * i));
    put(kFirstBytes[k]);
    if (boxed) {
        uint64_t d[3];
        box_sides(lat[0], lng[0], min_lng, max_lng, max_lat, d);
        const size_t w = box_width(std::max({d[0], d[1], d[2]}));
        if (out) out[at] = static_cast<uint8_t>(w);
        put(1);
        for (const uint64_t side : d) {
            if (out)
                for (size_t i = 0; i < w; i++) out[at + i] = static_cast<uint8_t>(side >> (8 * i));
            put(w);
        }
    }
    put(second ? put_arc_groups(z2l, z2g, b, out ? out + at : nullptr)
               : put_arc_groups(z1l, z1g, b, out ? out + at : nullptr));
    return at;
}

// An arc block's vertices in e7 units, its grid index and its box (an empty
// box when it carries none), as readers rebuild it.
struct DecodedArc {
    uint8_t k = 0;
    bool has_box = false;
    ArcBox box;  // e7 units
    std::vector<PackedLocation> vertices;
};

inline bool decode_arc(const uint8_t* data, size_t size, DecodedArc& out) {
    const uint8_t* p = data;
    const uint8_t* end = data + size;
    out.vertices.clear();
    out.box = {};
    if (p == end) return false;
    const uint8_t flags = *p++;
    out.k = flags & kGridMask;
    out.has_box = (flags & kHasBox) != 0;
    const bool second_order = (flags & kSecondOrder) != 0;
    const int b = 2 * ((flags >> kBaseWidthShift) & 15);
    const int64_t step = grid_step(out.k);
    auto e7 = [&](int64_t units, int32_t& c) {
        const int64_t v = units * step;
        if (v < INT32_MIN || v > INT32_MAX) return false;
        c = static_cast<int32_t>(v);
        return true;
    };
    const size_t fw = kFirstBytes[out.k];
    if (size_t(end - p) < fw) return false;
    uint64_t first = 0;
    for (size_t i = 0; i < fw; i++) first |= uint64_t(p[i]) << (8 * i);
    p += fw;
    const int64_t lat_off = kLatOffsetE7 / step, lng_off = kLngOffsetE7 / step;
    const int64_t lat_u = int64_t(first & ((uint64_t(1) << kFirstLatBits[out.k]) - 1));
    const int64_t lng_u = int64_t(first >> kFirstLatBits[out.k]);
    if (lat_u > 2 * lat_off || lng_u > 2 * lng_off) return false;  // off the globe
    const int64_t lat0 = lat_u - lat_off, lng0 = lng_u - lng_off;
    uint64_t sides[3] = {};
    if (out.has_box) {
        if (p == end) return false;
        const size_t w = *p++;
        if (w < 1 || w > 4 || size_t(end - p) < 3 * w) return false;
        for (uint64_t& d : sides) {
            for (size_t i = 0; i < w; i++) d |= uint64_t(p[i]) << (8 * i);
            p += w;
        }
        if (box_width(std::max({sides[0], sides[1], sides[2]})) != w) return false;  // not the fewest bytes
        if (!e7(lng0 - kBoxUnit * int64_t(sides[0]), out.box.min_lng) || !e7(lng0 + kBoxUnit * int64_t(sides[1]), out.box.max_lng) ||
            !e7(lat0 + kBoxUnit * int64_t(sides[2]), out.box.max_lat))
            return false;
    }
    int64_t lat = lat0, lng = lng0;
    int64_t min_lng = lng, max_lng = lng, max_lat = lat;
    PackedLocation v;
    if (!e7(lat, v.lat_e7) || !e7(lng, v.lon_e7)) return false;
    out.vertices.push_back(v);
    // Each vertex stays in range, so the sums below can't overflow: a delta is
    // at most 45 bits and a first-order one is the difference of two vertices.
    int64_t prev_lat = 0, prev_lng = 0;
    while (p != end) {
        const uint8_t h = *p++;
        const int wl = b + (h >> 4), wg = b + (h & 15), w = wl + wg;
        const size_t rem = static_cast<size_t>(end - p);
        size_t c = kArcGroup;
        if (rem < kArcGroup * static_cast<size_t>(w) / 8) {
            // A short last group: its widths sum to 8 or more.
            if (w < 8) return false;
            c = rem * 8 / static_cast<size_t>(w);
        }
        const size_t bytes = (c * static_cast<size_t>(w) + 7) / 8;
        if (c == 0 || bytes > rem || (c < kArcGroup && bytes != rem)) return false;
        size_t bit = 0;
        auto get = [&](int width) {
            uint64_t z = 0;
            for (int i = 0; i < width; i++, bit++) z |= static_cast<uint64_t>((p[bit >> 3] >> (bit & 7)) & 1) << i;
            return z;
        };
        int64_t dl[kArcGroup], dg[kArcGroup];
        for (size_t i = 0; i < c; i++) dl[i] = unzigzag(get(wl));
        for (size_t i = 0; i < c; i++) dg[i] = unzigzag(get(wg));
        p += bytes;
        for (size_t i = 0; i < c; i++) {
            const int64_t a = second_order ? prev_lat + dl[i] : dl[i];
            const int64_t g = second_order ? prev_lng + dg[i] : dg[i];
            prev_lat = a;
            prev_lng = g;
            lat += a;
            lng += g;
            if (!e7(lat, v.lat_e7) || !e7(lng, v.lon_e7)) return false;
            min_lng = std::min(min_lng, lng);
            max_lng = std::max(max_lng, lng);
            max_lat = std::max(max_lat, lat);
            out.vertices.push_back(v);
        }
    }
    // A box is the one its vertices give.
    if (out.has_box) {
        uint64_t d[3];
        box_sides(lat0, lng0, min_lng, max_lng, max_lat, d);
        if (d[0] != sides[0] || d[1] != sides[1] || d[2] != sides[2]) return false;
    }
    return true;
}

// A ring's ref as its block stores it, and what its chunking reads: the
// planet slot its cuts hash and the extent of its arc's vertices as the
// tier stores them.
struct RingRef {
    uint32_t slot = 0;
    bool reversed = false;
    uint32_t planet_slot = 0;
    ArcBox box;
};

// Whether a chunk of `refs` refs ends after a ref of planet slot
// `planet_slot`, the ring going on past it.
inline bool cuts_after(uint32_t refs, uint32_t planet_slot) {
    return refs == kRefChunkMax || (refs >= kRefChunkMin && (mix64(planet_slot) & kRefChunkCutMask) == kRefChunkCutMask);
}

// The chunks of one ring block as they are written, one after another: what
// the next chunk's box and first ref are coded against.
struct RingBlockWriter {
    BoxSteps box;
    int64_t first = 0;

    // One chunk of `count` refs, ref(0) ... ref(count - 1) (each a SlotRef or
    // RingRef), with the box `box` (e7 units, rounded outward as it is
    // written) when `boxed`, the last of its ring when `last`; written at `out`
    // unless it is null, the writer moved past it either way.
    template <class RefAt>
    size_t chunk(size_t count, RefAt ref, bool boxed, const ArcBox& b, bool last, uint8_t* out) {
        size_t at = 0;
        auto sub = [&]() { return out ? out + at : nullptr; };
        auto value = [](uint32_t slot, int64_t before, bool reversed) {
            return (zigzag(int64_t(slot) - before) << 1) | (reversed ? 1u : 0u);
        };
        at += put_varint((uint64_t(count) << 2) | (boxed ? 2u : 0u) | (last ? 1u : 0u), sub());
        if (boxed) {
            const BoxSteps s = box_steps(b);
            at += put_varint(zigzag(s.west - box.west), sub());
            at += put_varint(zigzag(s.east - box.east), sub());
            at += put_varint(zigzag(s.north - box.north), sub());
            box = s;
        }
        const auto r0 = ref(0);
        at += put_varint(value(r0.slot, first, r0.reversed), sub());
        first = r0.slot;
        if (boxed) {
            size_t body = 0;
            int64_t before = r0.slot;
            for (size_t i = 1; i < count; i++) {
                const auto r = ref(i);
                body += put_varint(value(r.slot, before, r.reversed), nullptr);
                before = r.slot;
            }
            at += put_varint(body, sub());
        }
        int64_t before = r0.slot;
        for (size_t i = 1; i < count; i++) {
            const auto r = ref(i);
            at += put_varint(value(r.slot, before, r.reversed), sub());
            before = r.slot;
        }
        return at;
    }
};

// The chunks of one ring of n refs, ref(0) ... ref(n - 1), n >= 1, after
// those `w` wrote before it in its ring block.
template <class RefAt>
size_t encode_ring(size_t n, RefAt ref, RingBlockWriter& w, uint8_t* out) {
    size_t at = 0;
    auto chunk = [&](size_t first, size_t count, bool boxed, bool last) {
        ArcBox box;
        if (boxed)
            for (size_t i = first; i < first + count; i++) box.add(ref(i).box);
        at += w.chunk(count, [&](size_t i) { return ref(first + i); }, boxed, box, last, out ? out + at : nullptr);
    };
    if (n <= kChunkBoxMinRefs) {
        chunk(0, n, false, true);
        return at;
    }
    size_t first = 0;
    for (size_t i = 0; i < n; i++) {
        const size_t count = i - first + 1;
        if (i + 1 == n || cuts_after(static_cast<uint32_t>(count), ref(i).planet_slot)) {
            chunk(first, count, true, i + 1 == n);
            first = i + 1;
        }
    }
    return at;
}

struct SlotRef {
    uint32_t slot = 0;
    bool reversed = false;
};
inline bool operator==(const SlotRef& a, const SlotRef& b) { return a.slot == b.slot && a.reversed == b.reversed; }

struct RingChunk {
    std::vector<SlotRef> refs;
    bool has_box = false;
    ArcBox box;
    bool last_in_ring = false;
};

// A ring block's chunks in order, each box as a reader rebuilds it (e7
// units); false for one that isn't well formed (a truncated or overlong
// varint, a chunk of 0 or more than kRefChunkMax refs, a box side past i32 in
// e7 units, a body whose byte count disagrees with its refs, a slot outside
// u32, or a block whose last chunk ends no ring).
inline bool decode_ring_block(const uint8_t* data, size_t size, std::vector<RingChunk>& out) {
    out.clear();
    const uint8_t* p = data;
    const uint8_t* end = data + size;
    BoxSteps box;
    int64_t first = 0;
    // The slot `v` gives against `before`: false outside u32.
    auto slot_of = [](uint64_t v, int64_t before, int64_t& slot) {
        const int64_t d = unzigzag(v >> 1);
        if (d < -int64_t(UINT32_MAX) || d > int64_t(UINT32_MAX)) return false;
        slot = before + d;
        return slot >= 0 && slot <= int64_t(UINT32_MAX);
    };
    while (p != end) {
        RingChunk c;
        uint64_t head = 0;
        if (!get_varint(p, end, head)) return false;
        const uint64_t count = head >> 2;
        if (count == 0 || count > kRefChunkMax) return false;
        c.has_box = (head & 2) != 0;
        c.last_in_ring = (head & 1) != 0;
        if (c.has_box) {
            for (int64_t* side : {&box.west, &box.east, &box.north}) {
                uint64_t z = 0;
                if (!get_varint(p, end, z)) return false;
                const int64_t d = unzigzag(z);
                if (d < -(int64_t(1) << 32) || d > (int64_t(1) << 32)) return false;
                *side += d;
                if (*side < kChunkBoxMinStep || *side > kChunkBoxMaxStep) return false;
            }
            c.box.min_lng = static_cast<int32_t>(box.west * kChunkBoxUnit);
            c.box.max_lng = static_cast<int32_t>(box.east * kChunkBoxUnit);
            c.box.max_lat = static_cast<int32_t>(box.north * kChunkBoxUnit);
        }
        uint64_t v = 0;
        int64_t slot = 0;
        if (!get_varint(p, end, v) || !slot_of(v, first, slot)) return false;
        first = slot;
        c.refs.push_back({static_cast<uint32_t>(slot), (v & 1) != 0});
        const uint8_t* body_end = end;
        if (c.has_box) {
            uint64_t body = 0;
            if (!get_varint(p, end, body) || body > uint64_t(end - p)) return false;
            body_end = p + body;
        }
        int64_t before = slot;
        for (uint64_t i = 1; i < count; i++) {
            if (!get_varint(p, body_end, v) || !slot_of(v, before, slot)) return false;
            c.refs.push_back({static_cast<uint32_t>(slot), (v & 1) != 0});
            before = slot;
        }
        if (c.has_box && p != body_end) return false;
        out.push_back(std::move(c));
    }
    return out.empty() || out.back().last_in_ring;
}

// The rings of a ring block, each its refs in order.
inline bool decode_rings(const uint8_t* data, size_t size, std::vector<std::vector<SlotRef>>& rings) {
    std::vector<RingChunk> chunks;
    if (!decode_ring_block(data, size, chunks)) return false;
    rings.clear();
    bool open = false;
    for (const RingChunk& c : chunks) {
        if (!open) rings.emplace_back();
        rings.back().insert(rings.back().end(), c.refs.begin(), c.refs.end());
        open = !c.last_in_ring;
    }
    return true;
}

}  // namespace arc_blocks
