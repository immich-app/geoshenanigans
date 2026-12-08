// The arc stage's encoding (encode_admin_arcs): every tier's arc blocks and
// every polygon's ring blocks (arc_blocks.h), the checks that abort the build,
// a continent's share of them, and the arc files of a dir.
#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdexcept>

#include "admin_arcs.h"
#include "admin_polygon_files.h"
#include "cell_index_io.h"
#include "exact_pip.h"
#include "fixed_index.h"
#include "parallel.h"
#include "parsed_data.h"
#include "ranked_bits.h"

uint64_t AdminArcBlocks::bytes() const {
    auto held = [](const auto& v) { return uint64_t(v.size()) * sizeof(v[0]); };
    uint64_t total = held(polygons);
    for (const ArcSetBlocks& s : sets)
        total += held(s.keys) + held(s.fallback_keys) + held(s.planet_slots) + held(s.slots) + held(s.sidecar) +
                 held(s.ring_refs) + held(s.refs);
    for (const ArcBlocks& t : tiers) total += held(t.bytes) + held(t.at);
    for (const std::vector<uint8_t>& r : rings) total += held(r);
    return total;
}

namespace {

using arc_blocks::DecodedArc;

[[noreturn]] void check_failed(const std::string& what) { throw std::runtime_error("admin arc check failed: " + what); }

constexpr size_t set_index(ArcSet s) { return static_cast<size_t>(s); }
const char* set_name(ArcSet s) { return s == ArcSet::Full ? "full" : "minimal"; }
// What a stage's log lines call one of its sets.
const char* set_word(const ArcStage& stage, ArcSet s) { return s == ArcSet::Full ? stage.set_word : "minimal"; }

// The sets a stage holds: the full set, and the minimal set where a tier is of it.
std::vector<ArcSet> stage_sets(const ArcStage& stage) {
    if (stage.has_minimal()) return {ArcSet::Full, ArcSet::Minimal};
    return {ArcSet::Full};
}

// The tier that stores every raw vertex of the full set's arcs.
size_t exact_tier(const ArcStage& stage) {
    for (size_t t = 0; t < stage.tier_count; t++)
        if (stage.tiers[t].set == ArcSet::Full && !stage.tiers[t].simplifies()) return t;
    throw std::logic_error("no exact tier of the full set");
}

// Blocks of n items back to back on every core: size(i, worker) gives item
// i's size, then place(i, out, worker) writes it at `out` and returns how
// many bytes it wrote, which must be that size. Throws past a 32-bit file
// offset, which the arc files' readers hold.
template <class Size, class Place>
void lay_out_blocks(size_t n, std::vector<uint8_t>& bytes, std::vector<uint32_t>& at, Size size, Place place,
                    const std::string& what, unsigned threads) {
    std::vector<uint64_t> sizes(n);
    parallel_for_dynamic(n, 256, [&](size_t begin, size_t end, unsigned worker) {
        for (size_t i = begin; i < end; i++) sizes[i] = size(i, worker);
    }, threads);
    const std::vector<uint64_t> offsets = parallel_offsets<uint64_t>(n, [&](size_t i) { return sizes[i]; }, threads);
    if (offsets.back() > UINT32_MAX) throw std::length_error(what + " past 4 GiB: its readers hold 32-bit offsets");
    free_storage(sizes);
    parallel_resize(at, n + 1);
    parallel_for(n + 1, [&](size_t b, size_t e, unsigned) {
        for (size_t i = b; i < e; i++) at[i] = static_cast<uint32_t>(offsets[i]);
    }, threads);
    parallel_resize(bytes, offsets.back());
    parallel_for_dynamic(n, 256, [&](size_t begin, size_t end, unsigned worker) {
        for (size_t i = begin; i < end; i++)
            if (place(i, bytes.data() + at[i], worker) != at[i + 1] - at[i])
                throw std::logic_error(what + ": a block's bytes differ from its size");
    }, threads);
}

struct EncodeScratch {
    std::vector<PackedLocation> raw;
    std::vector<StoredVertex> stored;
    DecodedArc decoded;
};

// A tier's arc blocks, each on its own grid (arc_grid_exponent) and checked:
// it decodes to the vertices the tier stores, and those are raw vertices of
// the arc, ascending from its first, each snapped to its own grid
// (vertex_grid_e7, no finer than the block's), ending where the arc does.
ArcBlocks encode_tier(const AdminArcs& arcs, const AdminExactRings& store, const ArcTier& tier,
                      const ArcTierState& state, unsigned threads) {
    const size_t n = tier.set == ArcSet::Full ? arcs.arcs.size() : arcs.minimal.arcs.size();
    std::vector<EncodeScratch> scratch(threads);
    auto stored_of = [&](size_t a, EncodeScratch& s) {
        tier_vertices(arcs, store, tier, state, static_cast<uint32_t>(a), s.raw, s.stored);
        return s.stored.size();
    };
    auto at_of = [](const EncodeScratch& s) { return [&s](size_t i) { return s.stored[i].at; }; };
    ArcBlocks out;
    lay_out_blocks(n, out.bytes, out.at,
        [&](size_t a, unsigned worker) {
            EncodeScratch& s = scratch[worker];
            const uint8_t k = arc_grid_exponent(tier, state.grid_of(static_cast<uint32_t>(a)));
            return arc_blocks::encode_arc(stored_of(a, s), at_of(s), k, nullptr);
        },
        [&](size_t a, uint8_t* to, unsigned worker) {
            EncodeScratch& s = scratch[worker];
            const uint8_t grid = state.grid_of(static_cast<uint32_t>(a));
            const uint8_t k = arc_grid_exponent(tier, grid);
            const size_t count = stored_of(a, s);
            const size_t bytes = arc_blocks::encode_arc(count, at_of(s), k, to);
            auto fail = [&](const std::string& what) {
                check_failed("arc " + std::to_string(a) + " of " + tier.dir + " " + what);
            };
            if (!arc_blocks::decode_arc(to, bytes, s.decoded) || s.decoded.vertices.size() != count ||
                s.decoded.k != k)
                fail("doesn't decode to the " + std::to_string(count) + " vertices it stores");
            const uint32_t raw_count = static_cast<uint32_t>(s.raw.size());
            const int32_t block_grid = arc_blocks::grid_step(k);
            for (size_t i = 0; i < count; i++) {
                const StoredVertex& v = s.stored[i];
                if (s.decoded.vertices[i] != v.at) fail("decodes vertex " + std::to_string(i) + " elsewhere");
                if (v.raw >= raw_count || (i > 0 && v.raw <= s.stored[i - 1].raw) || (i == 0 && v.raw != 0))
                    fail("stores its raw vertices out of order");
                const PackedLocation raw = s.raw[v.raw];
                const int32_t step = vertex_grid_e7(tier, grid, v.raw, raw_count);
                if (step < block_grid || v.at != snapped(raw, step)) fail("stores a vertex no raw one snaps to");
            }
            if (s.stored.back().at != snapped(s.raw.back(), vertex_grid_e7(tier, grid, raw_count - 1, raw_count)))
                fail("doesn't end where its raw vertices do");
            return bytes;
        },
        std::string(tier.dir) + " arc_vertices", threads);
    return out;
}

// Whether each ring's refs chain: every arc starts where the one before it
// ends, the last ending where the first starts.
void check_chains_close(const AdminArcs& arcs, const AdminExactRings& store, ArcSet set, unsigned threads) {
    const bool full = set == ArcSet::Full;
    const std::vector<uint32_t>& ring_refs = full ? arcs.ring_refs : arcs.minimal.ring_refs;
    const std::vector<ArcRef>& refs = full ? arcs.refs : arcs.minimal.refs;
    // The first and last vertex of a ref, as the ring walks it.
    auto ends = [&](const ArcRef& ref) {
        auto of = [&](const auto& v) {
            const PackedLocation a = v[0], b = v[v.size() - 1];
            return ref.reversed ? std::make_pair(b, a) : std::make_pair(a, b);
        };
        if (full) return of(arc_vertices(store, arcs.arcs[ref.arc].view));
        return of(MinimalArcVertices(store, arcs, ref.arc));
    };
    parallel_for(store.rings.size(), [&](size_t begin, size_t end, unsigned) {
        for (size_t r = begin; r < end; r++) {
            const uint32_t first = ring_refs[r], n = ring_refs[r + 1] - first;
            for (uint32_t i = 0; i < n; i++)
                if (ends(refs[first + i]).second != ends(refs[first + (i + 1) % n]).first)
                    check_failed(std::string("ring ") + std::to_string(r) + "'s " + set_name(set) +
                                 " refs don't chain at ref " + std::to_string(i));
        }
    }, threads);
}

// Whether each ring's arcs, as tier t's blocks hold them, chain: the stored
// junction one arc ends at is the one the next starts at, whichever grid
// each arc is on.
void check_stored_chains_close(const AdminArcs& arcs, const AdminExactRings& store, size_t t, const ArcBlocks& blocks,
                               unsigned threads) {
    const ArcTier& tier = arcs.stage->tiers[t];
    const bool full = tier.set == ArcSet::Full;
    const std::vector<uint32_t>& ring_refs = full ? arcs.ring_refs : arcs.minimal.ring_refs;
    const std::vector<ArcRef>& refs = full ? arcs.refs : arcs.minimal.refs;
    // Each arc's first and last stored vertex.
    std::vector<std::pair<PackedLocation, PackedLocation>> ends(blocks.size());
    std::vector<DecodedArc> decoded(threads);
    parallel_for_dynamic(blocks.size(), 256, [&](size_t begin, size_t end, unsigned worker) {
        for (size_t a = begin; a < end; a++) {
            if (!arc_blocks::decode_arc(blocks.data(a), blocks.bytes_of(a), decoded[worker]))
                check_failed(std::string("arc ") + std::to_string(a) + " of " + tier.dir + " doesn't decode");
            ends[a] = {decoded[worker].vertices.front(), decoded[worker].vertices.back()};
        }
    }, threads);
    parallel_for(store.rings.size(), [&](size_t begin, size_t end, unsigned) {
        for (size_t r = begin; r < end; r++) {
            const uint32_t first = ring_refs[r], n = ring_refs[r + 1] - first;
            auto walked = [&](const ArcRef& ref) {
                const auto& e = ends[ref.arc];
                return ref.reversed ? std::make_pair(e.second, e.first) : e;
            };
            for (uint32_t i = 0; i < n; i++)
                if (walked(refs[first + i]).second != walked(refs[first + (i + 1) % n]).first)
                    check_failed(std::string("ring ") + std::to_string(r) + "'s arcs in " + tier.dir +
                                 " don't chain at ref " + std::to_string(i));
        }
    }, threads);
}

}  // namespace

void check_coarsened_tier(const AdminArcs& arcs, const AdminExactRings& store, size_t t, const ArcBlocks& blocks,
                          unsigned threads) {
    if (threads == 0) threads = parallel_threads();
    const ArcTier& tier = arcs.stage->tiers[t];
    const ArcTierState& state = arcs.tiers[t];
    const bool full = tier.set == ArcSet::Full;
    const std::vector<uint32_t>& ring_refs = full ? arcs.ring_refs : arcs.minimal.ring_refs;
    const std::vector<ArcRef>& refs = full ? arcs.refs : arcs.minimal.refs;
    if (state.fine_valid.size() != store.rings.size())
        throw std::logic_error(std::string(tier.dir) + " coarsened without its rings valid on the fine grid");
    if (blocks.size() != (full ? arcs.arcs.size() : arcs.minimal.arcs.size()))
        throw std::logic_error(std::string(tier.dir) + " arc blocks out of step with its set");
    const std::vector<uint64_t>& fine = state.fine_junctions;
    const uint8_t fine_k = arc_blocks::grid_exponent(tier.fine_grid_e7);
    std::vector<DecodedArc> decoded(threads);
    parallel_for_dynamic(blocks.size(), 256, [&](size_t begin, size_t end, unsigned worker) {
        for (size_t a = begin; a < end; a++) {
            bool at_fine = false;
            auto ends_fine = [&](const auto& v) {
                at_fine = std::binary_search(fine.begin(), fine.end(), vertex_key(v[0])) ||
                          std::binary_search(fine.begin(), fine.end(), vertex_key(v[v.size() - 1]));
            };
            if (full) {
                if (arcs.arcs[a].view.closed) continue;
                ends_fine(arc_vertices(store, arcs.arcs[a].view));
            } else {
                if (arcs.minimal.arcs[a].closed) continue;
                ends_fine(MinimalArcVertices(store, arcs, static_cast<uint32_t>(a)));
            }
            if (!at_fine) continue;
            if (!arc_blocks::decode_arc(blocks.data(a), blocks.bytes_of(a), decoded[worker]))
                check_failed("arc " + std::to_string(a) + " of " + tier.dir + " doesn't decode");
            if (decoded[worker].k > fine_k)
                check_failed("arc " + std::to_string(a) + " of " + tier.dir + " ends at a junction kept fine but is stored at k = " +
                             std::to_string(decoded[worker].k));
        }
    }, threads);
    struct Scratch {
        DecodedArc decoded;
        std::vector<PackedLocation> ring;
    };
    std::vector<Scratch> scratch(threads);
    parallel_for_dynamic(store.rings.size(), 64, [&](size_t begin, size_t end, unsigned worker) {
        Scratch& s = scratch[worker];
        for (size_t r = begin; r < end; r++) {
            if (!state.fine_valid[r]) continue;
            s.ring.clear();
            for (uint32_t k = ring_refs[r]; k < ring_refs[r + 1]; k++) {
                const ArcRef ref = refs[k];
                if (!arc_blocks::decode_arc(blocks.data(ref.arc), blocks.bytes_of(ref.arc), s.decoded))
                    check_failed("arc " + std::to_string(ref.arc) + " of " + tier.dir + " doesn't decode");
                const size_t n = s.decoded.vertices.size();
                for (size_t i = 0; i < n; i++) {
                    const PackedLocation p = s.decoded.vertices[ref.reversed ? n - 1 - i : i];
                    if (s.ring.empty() || s.ring.back() != p) s.ring.push_back(p);
                }
            }
            if (s.ring.size() >= 2 && s.ring.front() == s.ring.back()) s.ring.pop_back();
            if (s.ring.size() < 3 || exact_ring_area2(s.ring.data(), static_cast<uint32_t>(s.ring.size())) == 0)
                check_failed("ring " + std::to_string(r) + ", valid on the fine grid, collapses in " + tier.dir);
        }
    }, threads);
}

std::vector<uint32_t> arc_at_slot(const ArcSetBlocks& set) {
    std::vector<uint32_t> out(set.sidecar.size(), UINT32_MAX);
    for (size_t a = 0; a < set.slots.size(); a++) {
        if (set.slots[a] >= out.size() || out[set.slots[a]] != UINT32_MAX)
            throw std::logic_error("arc slots outside their table or shared");
        out[set.slots[a]] = static_cast<uint32_t>(a);
    }
    return out;
}

std::vector<ArcBox> arc_extents(const ArcBlocks& tier, unsigned threads) {
    if (threads == 0) threads = parallel_threads();
    std::vector<ArcBox> out(tier.size());
    std::vector<DecodedArc> decoded(threads);
    parallel_for_dynamic(tier.size(), 256, [&](size_t begin, size_t end, unsigned worker) {
        for (size_t a = begin; a < end; a++) {
            if (!arc_blocks::decode_arc(tier.data(a), tier.bytes_of(a), decoded[worker]))
                check_failed("arc " + std::to_string(a) + "'s block doesn't decode");
            for (const PackedLocation& v : decoded[worker].vertices) out[a].add(v);
        }
    }, threads);
    return out;
}

void encode_ring_blocks(AdminArcBlocks& blocks, ArcSet set, unsigned threads) {
    if (threads == 0) threads = parallel_threads();
    ArcSetBlocks& s = blocks.set(set);
    if (s.slots.size() != s.arcs()) throw std::logic_error("arc slots out of step with the arcs");
    for (size_t a = 0; a < s.arcs(); a++) {
        const uint32_t slot = s.slots[a];
        const bool live = slot < s.sidecar.size() && !gc::id_alloc::is_tombstone(s.sidecar[slot]) &&
                          s.sidecar[slot].object_type == uint8_t(gc::id_alloc::ObjectType::ARC) &&
                          s.sidecar[slot].stable_id == s.keys[a];
        if (!live) check_failed(std::string(set_name(set)) + " arc " + std::to_string(a) + " has no live slot of its key");
    }
    for (const ArcRef& ref : s.refs)
        if (ref.arc >= s.arcs()) check_failed(std::string(set_name(set)) + " ref past the arcs");
    // A polygon's rings are all in the set or none is.
    auto in_set = [&](const AdminArcPolygon& p) {
        if (p.ring_count == 0 || !s.has_ring(p.first_ring)) return false;
        for (uint32_t k = 1; k < p.ring_count; k++)
            if (!s.has_ring(p.first_ring + k)) throw std::logic_error("a polygon partly in an arc set");
        return true;
    };
    const ArcStage& stage = *blocks.stage;
    for (size_t t = 0; t < stage.tier_count; t++) {
        if (stage.tiers[t].set != set) continue;
        std::vector<uint8_t>& rings = blocks.rings[t];
        rings.clear();
        for (AdminArcPolygon& p : blocks.polygons) p.blocks[t] = {};
        // A tier the subset left without its arc blocks.
        if (blocks.tiers[t].size() != s.arcs()) continue;
        const std::vector<ArcBox> extents = arc_extents(blocks.tiers[t], threads);
        // A polygon's ring block: its rings' chunks, each coded against the one
        // before it in the block.
        auto block_size = [&](const AdminArcPolygon& poly, uint8_t* out) {
            size_t bytes = 0;
            if (!in_set(poly)) return bytes;
            arc_blocks::RingBlockWriter w;
            for (uint32_t k = 0; k < poly.ring_count; k++) {
                const uint32_t r = poly.first_ring + k, first = s.ring_refs[r];
                bytes += arc_blocks::encode_ring(s.ring_refs[r + 1] - first, [&](size_t i) {
                    const ArcRef ref = s.refs[first + i];
                    return arc_blocks::RingRef{s.slots[ref.arc], ref.reversed, s.planet_slots[ref.arc], extents[ref.arc]};
                }, w, out ? out + bytes : nullptr);
            }
            return bytes;
        };
        std::vector<uint32_t> at;
        lay_out_blocks(blocks.polygons.size(), rings, at,
            [&](size_t p, unsigned) { return block_size(blocks.polygons[p], nullptr); },
            [&](size_t p, uint8_t* out, unsigned) { return block_size(blocks.polygons[p], out); },
            std::string(stage.tiers[t].dir) + " admin_rings", threads);
        for (size_t p = 0; p < blocks.polygons.size(); p++) {
            const uint32_t size = at[p + 1] - at[p];
            blocks.polygons[p].blocks[t] = size ? BlockSpan{at[p], size} : BlockSpan{};
        }
    }
}

namespace {

// The first tier of set `set` whose ring blocks are encoded (its arc blocks
// held); the stage's tier count when none is.
size_t first_ring_tier(const AdminArcBlocks& blocks, ArcSet set) {
    const ArcStage& stage = *blocks.stage;
    for (size_t t = 0; t < stage.tier_count; t++)
        if (stage.tiers[t].set == set && blocks.tiers[t].size() == blocks.set(set).arcs()) return t;
    return stage.tier_count;
}

}  // namespace

void check_ring_blocks(const AdminArcBlocks& blocks, unsigned threads) {
    if (threads == 0) threads = parallel_threads();
    const ArcStage& stage = *blocks.stage;
    for (ArcSet set : stage_sets(stage)) {
        const ArcSetBlocks& s = blocks.set(set);
        const size_t first = first_ring_tier(blocks, set);
        const std::vector<uint32_t> arc_of = arc_at_slot(s);
        for (size_t t = first; t < stage.tier_count; t++) {
            if (stage.tiers[t].set != set || blocks.tiers[t].size() != s.arcs()) continue;
            const std::vector<ArcBox> extents = arc_extents(blocks.tiers[t], threads);
            struct Scratch {
                std::vector<arc_blocks::RingChunk> chunks, like;
            };
            std::vector<Scratch> scratch(threads);
            parallel_for_dynamic(blocks.polygons.size(), 64, [&](size_t begin, size_t end, unsigned worker) {
                Scratch& w = scratch[worker];
                for (size_t p = begin; p < end; p++) {
                    const BlockSpan span = blocks.polygons[p].blocks[t], like = blocks.polygons[p].blocks[first];
                    auto fail = [&](const std::string& what) {
                        check_failed("polygon " + std::to_string(p) + "'s ring block in " + stage.tiers[t].dir + " " + what);
                    };
                    if ((span.size == 0) != (like.size == 0)) fail("is in another set than its tier " + std::string(stage.tiers[first].dir) + "'s");
                    if (span.size == 0) continue;
                    if (!arc_blocks::decode_ring_block(blocks.ring_block(p, t), span.size, w.chunks)) fail("doesn't decode");
                    if (t != first) {
                        if (!arc_blocks::decode_ring_block(blocks.ring_block(p, first), like.size, w.like)) fail("has a first tier's block that doesn't decode");
                        bool same = w.chunks.size() == w.like.size();
                        for (size_t c = 0; same && c < w.chunks.size(); c++)
                            same = w.chunks[c].refs == w.like[c].refs && w.chunks[c].has_box == w.like[c].has_box &&
                                   w.chunks[c].last_in_ring == w.like[c].last_in_ring;
                        if (!same) fail("holds other chunks of refs than in " + std::string(stage.tiers[first].dir));
                    }
                    for (const arc_blocks::RingChunk& c : w.chunks) {
                        if (!c.has_box) continue;
                        ArcBox box;
                        for (const arc_blocks::SlotRef& r : c.refs) {
                            if (r.slot >= arc_of.size() || arc_of[r.slot] == UINT32_MAX)
                                fail("refers to slot " + std::to_string(r.slot) + ", which holds no arc");
                            box.add(extents[arc_of[r.slot]]);
                        }
                        if (!(c.box == arc_blocks::rounded_box(box))) fail("boxes a chunk other than by its arcs' extent");
                    }
                }
            }, threads);
        }
    }
}

void check_lossless(const AdminArcs& arcs, const AdminArcBlocks& blocks, const AdminExactRings& store, unsigned threads) {
    if (threads == 0) threads = parallel_threads();
    if (blocks.polygons.size() != store.polygons.size()) throw std::logic_error("encoded arcs out of step with the store");
    const ArcBlocks& exact = blocks.tiers[exact_tier(*blocks.stage)];
    struct Scratch {
        DecodedArc decoded;
        std::vector<PackedLocation> arc, part, ring;
        std::vector<std::vector<arc_blocks::SlotRef>> rings;
    };
    // Full arc a's exact vertices, decoded from its block.
    auto full_vertices = [&](uint32_t a, Scratch& s, std::vector<PackedLocation>& out) {
        if (!arc_blocks::decode_arc(exact.data(a), exact.bytes_of(a), s.decoded) || s.decoded.k != 0)
            check_failed("the exact tier's block of arc " + std::to_string(a) + " doesn't decode at e7");
        out.swap(s.decoded.vertices);
    };
    // Appends a walk of v to `into`, the vertex it shares with the walk
    // before it once; false when it doesn't start where that one ends.
    auto chain = [](const std::vector<PackedLocation>& v, bool reversed, std::vector<PackedLocation>& into) {
        const size_t n = v.size();
        for (size_t i = 0; i < n; i++) {
            const PackedLocation p = v[reversed ? n - 1 - i : i];
            if (i == 0 && !into.empty()) {
                if (into.back() != p) return false;
                continue;
            }
            into.push_back(p);
        }
        return true;
    };
    // Minimal arc m's exact vertices: its full arcs' chained, a closed one
    // rotated to start where it does.
    auto minimal_vertices = [&](uint32_t m, Scratch& s, std::vector<PackedLocation>& out) {
        const MinimalArc& arc = arcs.minimal.arcs[m];
        out.clear();
        for (uint32_t j = 0; j < arc.part_count; j++) {
            const ArcRef part = arcs.minimal.parts[arc.first_part + j];
            full_vertices(part.arc, s, s.part);
            if (!chain(s.part, part.reversed, out)) check_failed("minimal arc " + std::to_string(m) + "'s parts don't chain");
        }
        if (!arc.closed) return;
        if (out.size() < 2 || out.front() != out.back()) check_failed("closed minimal arc " + std::to_string(m) + " doesn't close");
        const size_t places = out.size() - 1;
        std::rotate(out.begin(), out.begin() + arc.start % places, out.end() - 1);
        out.back() = out.front();
    };
    const std::vector<uint32_t> by_cost = costliest_first(store.polygons.size(), [&](size_t p) {
        float vertices = 0;
        for (uint32_t k = 0; k < store.polygons[p].ring_count; k++) vertices += float(store.rings_of(uint32_t(p))[k].count);
        return vertices;
    }, threads);
    for (ArcSet set : stage_sets(*blocks.stage)) {
        const ArcSetBlocks& s = blocks.set(set);
        const size_t tier = first_ring_tier(blocks, set);
        if (tier == blocks.stage->tier_count) throw std::logic_error("check_lossless without a set's ring blocks");
        const std::vector<uint32_t> arc_of = arc_at_slot(s);
        std::vector<Scratch> scratch(threads);
        parallel_for_dynamic(by_cost.size(), 16, [&](size_t begin, size_t end, unsigned worker) {
            Scratch& w = scratch[worker];
            for (size_t k = begin; k < end; k++) {
                const uint32_t p = by_cost[k];
                const AdminArcPolygon& poly = blocks.polygons[p];
                const BlockSpan span = poly.blocks[tier];
                auto fail = [&](const std::string& what) {
                    check_failed("polygon " + std::to_string(p) + " in the " + set_word(*blocks.stage, set) + " set " +
                                 what);
                };
                if (poly.first_ring != store.polygons[p].first_ring || poly.ring_count != store.polygons[p].ring_count)
                    fail("numbers other rings than the store");
                if (span.size == 0) {
                    if (set == ArcSet::Full && poly.ring_count > 0) fail("has no ring block");
                    continue;
                }
                if (!arc_blocks::decode_rings(blocks.ring_block(p, tier), span.size, w.rings) ||
                    w.rings.size() != poly.ring_count)
                    fail("has a ring block of other than its " + std::to_string(poly.ring_count) + " rings");
                for (uint32_t r = 0; r < poly.ring_count; r++) {
                    w.ring.clear();
                    for (const arc_blocks::SlotRef& ref : w.rings[r]) {
                        if (ref.slot >= arc_of.size() || arc_of[ref.slot] == UINT32_MAX)
                            fail("refers to slot " + std::to_string(ref.slot) + ", which holds no arc");
                        if (set == ArcSet::Full) full_vertices(arc_of[ref.slot], w, w.arc);
                        else minimal_vertices(arc_of[ref.slot], w, w.arc);
                        if (!chain(w.arc, ref.reversed, w.ring)) fail("ring " + std::to_string(r) + ": its arcs don't chain");
                    }
                    const RingSpan& raw = store.rings_of(p)[r];
                    if (!same_closed_ring(w.ring.data(), static_cast<uint32_t>(w.ring.size()),
                                          store.vertices.data() + raw.begin, raw.count))
                        fail("ring " + std::to_string(r) + " doesn't come back exactly from its exact arcs");
                }
            }
        }, threads);
    }
}

namespace {

std::string slot_line(const AdminArcSlotCounts& c, size_t slots) {
    std::ostringstream line;
    line << c.kept << " kept, " << c.by_way_set << " by way set, " << c.by_ends << " by ends, " << c.recycled
         << " recycled, " << c.appended << " appended, " << c.tombstones << " tombstones (" << slots << " slots)";
    return line.str();
}

}  // namespace

ArcBlocks encode_arc_tier(const AdminArcs& arcs, const AdminExactRings& store, const ArcTier& tier,
                          const ArcTierState& state, unsigned threads) {
    return encode_tier(arcs, store, tier, state, threads ? threads : parallel_threads());
}

AdminArcBlocks encode_admin_arcs(const AdminArcs& arcs, const AdminExactRings& store, unsigned threads) {
    if (threads == 0) threads = parallel_threads();
    const ArcStage& stage = *arcs.stage;
    if (arcs.tiers.size() != stage.tier_count) throw std::logic_error("admin arcs without their tiers");
    const std::string arcs_name = "      " + std::string(stage.name) + " arcs: ";
    auto t = std::chrono::steady_clock::now();
    auto cpu = CpuTicks::now();
    AdminArcBlocks out;
    out.stage = &stage;
    out.polygons.resize(store.polygons.size());
    for (size_t p = 0; p < store.polygons.size(); p++)
        out.polygons[p] = {store.polygons[p].first_ring, store.polygons[p].ring_count, {}};

    ArcSetBlocks& full = out.set(ArcSet::Full);
    for (const Arc& a : arcs.arcs) {
        full.keys.push_back(a.key);
        full.fallback_keys.push_back(a.fallback);
        full.planet_slots.push_back(a.planet_slot);
    }
    full.sidecar = arcs.planet_sidecar;
    full.slot_counts = arcs.slot_counts;
    full.ring_refs = arcs.ring_refs;
    full.refs = arcs.refs;
    ArcSetBlocks& minimal = out.set(ArcSet::Minimal);
    for (const MinimalArc& a : arcs.minimal.arcs) {
        minimal.keys.push_back(a.key);
        minimal.fallback_keys.push_back(a.fallback);
        minimal.planet_slots.push_back(a.planet_slot);
    }
    minimal.sidecar = arcs.minimal.planet_sidecar;
    minimal.slot_counts = arcs.minimal.slot_counts;
    minimal.ring_refs = arcs.minimal.ring_refs;
    minimal.refs = arcs.minimal.refs;
    for (ArcSetBlocks* s : {&full, &minimal}) s->slots = s->planet_slots;

    for (ArcSet set : stage_sets(stage)) check_chains_close(arcs, store, set, threads);
    log_phase((arcs_name + "chains close").c_str(), t, cpu);
    for (size_t k = 0; k < stage.tier_count; k++) {
        out.tiers[k] = encode_arc_tier(arcs, store, stage.tiers[k], arcs.tiers[k], threads);
        check_stored_chains_close(arcs, store, k, out.tiers[k], threads);
        if (stage.tiers[k].coarsens()) check_coarsened_tier(arcs, store, k, out.tiers[k], threads);
        log_phase((arcs_name + "encode " + stage.tiers[k].dir).c_str(), t, cpu);
    }
    for (ArcSet set : stage_sets(stage)) encode_ring_blocks(out, set, threads);
    log_phase((arcs_name + "ring blocks").c_str(), t, cpu);
    check_ring_blocks(out, threads);
    log_phase((arcs_name + "ring boxes").c_str(), t, cpu);
    check_lossless(arcs, out, store, threads);
    log_phase((arcs_name + "lossless").c_str(), t, cpu);

    // The counts, as ARC_CHECK lines (tools/o11y_report.py).
    size_t polygons = 0, minimal_polygons = 0;
    for (size_t p = 0; p < out.polygons.size(); p++) {
        polygons += out.holds(p, ArcSet::Full);
        minimal_polygons += out.holds(p, ArcSet::Minimal);
    }
    const AdminArcCounts& c = arcs.counts;
    const MinimalArcCounts& m = arcs.minimal.counts;
    std::ostringstream line;
    line << "ARC_CHECK set=" << stage.set_word << " junctions=" << c.junctions << " arcs=" << c.arcs
         << " closed_arcs=" << c.closed_arcs << " refs=" << c.refs << " rings=" << store.rings.size()
         << " polygons=" << polygons << " hash_collisions=" << c.hash_collisions << " duplicate_keys=" << c.duplicate_keys
         << " arcs_without_ways=" << c.arcs_without_ways << " shared_way_sets=" << c.shared_way_sets
         << " shared_ends=" << c.shared_ends;
    if (stage.cuts == ArcCuts::JunctionsAndWayEnds) line << " way_ends=" << c.way_ends;
    line << " rings_nest_raw=" << arcs.rings_nest_raw
         << " slots=" << full.sidecar.size() << " ring_block_bytes=" << out.rings[first_ring_tier(out, ArcSet::Full)].size() << "\n";
    if (stage.has_minimal())
        line << "ARC_CHECK set=minimal arcs=" << m.arcs << " closed_arcs=" << m.closed_arcs << " refs=" << m.refs
             << " rings=" << m.rings << " polygons=" << minimal_polygons << " joined_junctions=" << m.joined_junctions
             << " turnback_junctions=" << m.turnback_junctions << " duplicate_keys=" << m.duplicate_keys
             << " shared_way_sets=" << m.shared_way_sets << " shared_ends=" << m.shared_ends
             << " slots=" << minimal.sidecar.size() << " ring_block_bytes=" << out.rings[first_ring_tier(out, ArcSet::Minimal)].size() << "\n";
    for (size_t k = 0; k < stage.tier_count; k++) {
        const ArcTier& tier = stage.tiers[k];
        const ArcTierCounts& tc = arcs.tiers[k].counts;
        line << "ARC_CHECK tier=" << tier.dir << " set=" << set_word(stage, tier.set)
             << " stored_vertices=" << tc.stored_vertices << " single_point_arcs=" << tc.single_point_arcs
             << " block_bytes=" << out.tiers[k].bytes.size() << " ring_bytes=" << out.rings[k].size();
        if (tier.simplifies())
            line << " kept_vertices=" << tc.kept_vertices << " validity_rounds=" << tc.validity_rounds
                 << " validity_restored=" << tc.validity_restored << " degenerate_rings=" << tc.degenerate_rings
                 << " crossings_simplified=" << tc.crossings_simplified << " repair_rounds=" << tc.repair_rounds
                 << " repair_restored=" << tc.repair_restored << " nesting_restored=" << tc.nesting_restored
                 << " e7_grid_rounds=" << tc.e7_grid_rounds << " e7_grid_arcs=" << tc.e7_grid_arcs
                 << " crossings_left=" << tc.crossings_left << " unrepairable_segments=" << tc.unrepairable_segments
                 << " raw_crossings=" << tc.raw_crossings << " rings_nest_introduced=" << tc.rings_nest_introduced;
        if (tier.collapsing_rings_on_e7) line << " e7_collapsing_rings=" << tc.e7_collapsing_rings;
        if (tier.coarsens())
            line << " fine_degenerate_rings=" << tc.fine_degenerate_rings << " fine_crossings_left=" << tc.fine_crossings_left
                 << " crossings_coarse=" << tc.crossings_coarse << " coarse_rounds=" << tc.coarse_rounds
                 << " fine_rings=" << tc.fine_rings << " fine_junctions=" << tc.fine_junctions << " fine_arcs=" << tc.fine_arcs
                 << " put_back_rounds=" << tc.put_back_rounds << " put_back_arcs=" << tc.put_back_arcs
                 << " collapsed_put_back_rounds=" << tc.collapsed_put_back_rounds
                 << " collapsed_put_back_rings=" << tc.collapsed_put_back_rings
                 << " folded_put_back_rings=" << tc.folded_put_back_rings << " folds_left=" << tc.folds_left;
        line << "\n";
    }
    std::cerr << line.str();
    return out;
}

AdminArcBlocks subset_admin_arcs(const AdminArcBlocks& planet, const std::vector<uint32_t>& polygons, unsigned threads,
                                 uint32_t tiers) {
    if (threads == 0) threads = parallel_threads();
    const ArcStage& stage = *planet.stage;
    AdminArcBlocks out;
    out.stage = &stage;
    out.polygons.resize(polygons.size());
    std::vector<uint32_t> planet_ring;  // each of the subset's rings' number in the planet
    for (size_t k = 0; k < polygons.size(); k++) {
        if (polygons[k] >= planet.polygons.size()) throw std::out_of_range("a continent polygon past the planet's");
        const AdminArcPolygon& p = planet.polygons[polygons[k]];
        out.polygons[k] = {static_cast<uint32_t>(planet_ring.size()), p.ring_count, {}};
        for (uint32_t r = 0; r < p.ring_count; r++) planet_ring.push_back(p.first_ring + r);
    }
    std::vector<uint32_t> kept_arcs[2];
    for (ArcSet set : stage_sets(stage)) {
        const ArcSetBlocks& from = planet.set(set);
        ArcSetBlocks& to = out.set(set);
        std::vector<std::atomic<uint64_t>> used(from.arcs() / 64 + 1);
        parallel_for(planet_ring.size(), [&](size_t begin, size_t end, unsigned) {
            for (size_t r = begin; r < end; r++)
                for (uint32_t i = from.ring_refs[planet_ring[r]]; i < from.ring_refs[planet_ring[r] + 1]; i++)
                    mark_bit(used, from.refs[i].arc);
        }, threads);
        const RankedBits kept(from.arcs(), used, threads);
        std::vector<uint32_t>& arcs = kept_arcs[set_index(set)];
        arcs = kept.ones(threads);
        for (uint32_t a : arcs) {
            to.keys.push_back(from.keys[a]);
            to.fallback_keys.push_back(from.fallback_keys[a]);
            to.planet_slots.push_back(from.planet_slots[a]);
        }
        to.ring_refs = parallel_offsets<uint32_t>(planet_ring.size(), [&](size_t r) {
            return from.ring_refs[planet_ring[r] + 1] - from.ring_refs[planet_ring[r]];
        }, threads);
        parallel_resize(to.refs, to.ring_refs.back());
        parallel_for(planet_ring.size(), [&](size_t begin, size_t end, unsigned) {
            for (size_t r = begin; r < end; r++) {
                const uint32_t first = from.ring_refs[planet_ring[r]];
                for (uint32_t i = 0; i < to.ring_refs[r + 1] - to.ring_refs[r]; i++) {
                    const ArcRef ref = from.refs[first + i];
                    to.refs[to.ring_refs[r] + i] = {static_cast<uint32_t>(kept.index(ref.arc)), ref.reversed};
                }
            }
        }, threads);
    }
    for (size_t t = 0; t < stage.tier_count; t++) {
        if (!(tiers >> t & 1)) continue;
        const std::vector<uint32_t>& arcs = kept_arcs[set_index(stage.tiers[t].set)];
        const ArcBlocks& from = planet.tiers[t];
        lay_out_blocks(arcs.size(), out.tiers[t].bytes, out.tiers[t].at,
            [&](size_t i, unsigned) { return from.bytes_of(arcs[i]); },
            [&](size_t i, uint8_t* to, unsigned) {
                std::copy_n(from.data(arcs[i]), from.bytes_of(arcs[i]), to);
                return from.bytes_of(arcs[i]);
            },
            std::string(stage.tiers[t].dir) + " arc_vertices", threads);
    }
    return out;
}

void assign_region_arc_slots(AdminArcBlocks& blocks, const std::string& prev_region_dir, const std::string& region,
                             unsigned threads) {
    const ArcStage& stage = *blocks.stage;
    std::ostringstream line;
    line << "  " << region << (stage.has_minimal() ? "" : std::string(" ") + stage.set_word) << " arcs:";
    for (ArcSet set : stage_sets(stage)) {
        ArcSetBlocks& s = blocks.set(set);
        const std::string prev = prev_region_dir.empty() ? "" : arc_sidecar_path(prev_region_dir, set, stage);
        const std::string prev_fallback =
            prev_region_dir.empty() ? "" : arc_fallback_sidecar_path(prev_region_dir, set, stage);
        ArcSlots slots = allocate_arc_slots(s.keys, prev, s.fallback_keys, prev_fallback);
        std::cerr << arc_slot_start_lines(region, set_word(stage, set), prev, slots.counts);
        s.slots = std::move(slots.slots);
        s.sidecar = std::move(slots.sidecar);
        s.slot_counts = slots.counts;
        encode_ring_blocks(blocks, set, threads);
        line << " " << set_name(set) << " " << s.arcs() << " arcs, slots " << slot_line(s.slot_counts, s.sidecar.size())
             << ";";
    }
    std::cerr << line.str() << "\n";
}

std::string assign_full_set_slots(AdminArcBlocks& blocks, const std::string& prev_sidecar,
                                  const std::string& prev_fallback_sidecar, const std::string& region,
                                  const std::string& labels, unsigned threads) {
    ArcSetBlocks& s = blocks.set(ArcSet::Full);
    ArcSlots slots = allocate_arc_slots(s.keys, prev_sidecar, s.fallback_keys, prev_fallback_sidecar);
    const std::string words = std::string(blocks.stage->set_word) + " " + labels;
    std::string lines = arc_slot_start_lines(region, words.c_str(), prev_sidecar, slots.counts);
    s.slots = std::move(slots.slots);
    s.sidecar = std::move(slots.sidecar);
    s.slot_counts = slots.counts;
    encode_ring_blocks(blocks, ArcSet::Full, threads);
    return lines + "  " + region + " " + words + " arcs: full " + std::to_string(s.arcs()) +
           " arcs, slots " + slot_line(s.slot_counts, s.sidecar.size()) + ";\n";
}

void write_arc_files(const std::string& dir, const ArcSetBlocks& set, const ArcBlocks& tier) {
    if (tier.size() != set.arcs()) throw std::logic_error("arc blocks out of step with their set");
    const std::vector<uint32_t> arc_of = arc_at_slot(set);
    // Each slot's block offset, then where the last block ends.
    std::vector<uint32_t> index(arc_of.size() + 1);
    const std::string path = dir + "/arc_vertices.bin";
    std::ofstream f(path, std::ios::binary);
    uint64_t at = 0;
    for (size_t slot = 0; slot < arc_of.size(); slot++) {
        index[slot] = static_cast<uint32_t>(at);
        if (arc_of[slot] == UINT32_MAX) continue;
        const size_t n = tier.bytes_of(arc_of[slot]);
        f.write(reinterpret_cast<const char*>(tier.data(arc_of[slot])), static_cast<std::streamsize>(n));
        at += n;
        if (at > UINT32_MAX) throw std::length_error(path + " past 4 GiB: arc_index.bin holds 32-bit offsets");
    }
    f.flush();
    if (!f) throw std::runtime_error("failed to write " + path);
    index.back() = static_cast<uint32_t>(at);
    const std::vector<uint8_t> fix = fixed_index::encode(index);
    write_binary_file(dir + "/arc_index.bin", reinterpret_cast<const char*>(fix.data()), fix.size());
}

size_t write_ring_files(const std::string& dir, const AdminArcBlocks& blocks, size_t tier,
                        const std::vector<AdminPolygon>& records, const std::vector<uint32_t>& polygon_of) {
    if (records.size() != polygon_of.size()) throw std::logic_error("admin records out of step with their polygons");
    if (tier >= blocks.stage->tier_count) throw std::logic_error("ring files of a tier past the stage's");
    const std::string path = dir + "/admin_rings.bin";
    std::ofstream f(path, std::ios::binary);
    // Every record at the running offset, a tombstone's included (its block is
    // empty): a ring block runs to the next record's offset.
    std::vector<AdminPolygonRecord> out(records.size());
    uint64_t at = 0;
    for (size_t slot = 0; slot < records.size(); slot++) {
        out[slot] = admin_polygon_record(records[slot], static_cast<uint32_t>(at));
        if (polygon_of[slot] == NO_DATA) continue;
        const BlockSpan span = blocks.polygons[polygon_of[slot]].blocks[tier];
        f.write(reinterpret_cast<const char*>(blocks.ring_block(polygon_of[slot], tier)), span.size);
        at += span.size;
        if (at > UINT32_MAX) throw std::length_error("admin_rings.bin past 4 GiB: admin_ring_index.bin holds 32-bit offsets");
    }
    f.flush();
    if (!f) throw std::runtime_error("failed to write " + path);
    // The records with their code table, and the ring offsets beside them (admin_polygon_files.h).
    const auto [polygons, ring_index] =
        admin_polygon_files::encode(reinterpret_cast<const uint8_t*>(out.data()), out.size(), static_cast<uint32_t>(at));
    write_binary_file(dir + "/" + admin_polygon_files::FILE_NAME, reinterpret_cast<const char*>(polygons.data()), polygons.size());
    write_binary_file(dir + "/" + admin_polygon_files::RING_INDEX, reinterpret_cast<const char*>(ring_index.data()), ring_index.size());
    // The own names beside them (types.h AdminOwnName), a tombstone of none;
    // the water layer's polygons (water_layer.h) go by their own names alone.
    if (blocks.stage == &kAdminArcStage) {
        std::vector<AdminOwnName> own;
        for (size_t slot = 0; slot < records.size(); slot++)
            if (records[slot].own_name_id != NO_DATA) own.push_back({static_cast<uint32_t>(slot), records[slot].own_name_id});
        write_binary_file(dir + "/" + kAdminOwnNamesFile, reinterpret_cast<const char*>(own.data()),
                          own.size() * sizeof(AdminOwnName));
    }
    return at;
}
