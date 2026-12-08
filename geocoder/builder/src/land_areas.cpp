#include "land_areas.h"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <functional>
#include <iostream>
#include <map>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

#include "cell_index.h"
#include "island_outlines.h"
#include "island_presets.h"
#include "continent_boundaries.h"
#include "continent_filter.h"
#include "water_split.h"

namespace land {
namespace {

using Ring = std::vector<PackedLocation>;

struct CoastRing {
    Ring vertices;
    std::vector<WayRun> runs;

    void to(PackedLocation p, int64_t way) {
        if (vertices.empty()) {
            vertices.push_back(p);
        } else if (vertices.back() != p) {
            vertices.push_back(p);
            if (!runs.empty() && runs.back().way == way) ++runs.back().edges;
            else runs.push_back({way, 1});
        }
    }
};

// Whether a ring across the antimeridian turns clockwise in (lng, lat), its
// longitudes carried on across it: sea the land surrounds. A ring round the
// pole crosses an odd number of times and never is.
bool sea_across_the_seam(const Ring& v) {
    int64_t offset = 0;
    __int128 area2 = 0;
    for (size_t i = 1; i < v.size(); ++i) {
        const int64_t x0 = v[i - 1].lon_e7 + offset;
        if (water::segment_wraps(v[i - 1], v[i])) offset += v[i - 1].lon_e7 < 0 ? -kFullTurnE7 : kFullTurnE7;
        const int64_t x1 = v[i].lon_e7 + offset;
        area2 += static_cast<__int128>(x0) * v[i].lat_e7 - static_cast<__int128>(x1) * v[i - 1].lat_e7;
    }
    return offset == 0 && area2 < 0;
}

// The planar rings end at the antimeridian. Follow it with land on the left,
// going through the South Pole where the continent surrounds it.
std::vector<CoastRing> cut_seam(CoastRing ring) {
    const auto& v = ring.vertices;
    size_t first = 1;
    while (first < v.size() && !water::segment_wraps(v[first - 1], v[first])) ++first;
    if (first == v.size()) return {std::move(ring)};
    if (sea_across_the_seam(v)) {
        // Walking the boundary with land on the left would close the sea's
        // pieces over the top of the map: cut it as land, then turn them back.
        std::reverse(ring.vertices.begin(), ring.vertices.end());
        std::reverse(ring.runs.begin(), ring.runs.end());
        auto pieces = cut_seam(std::move(ring));
        for (auto& piece : pieces) {
            std::reverse(piece.vertices.begin(), piece.vertices.end());
            std::reverse(piece.runs.begin(), piece.runs.end());
        }
        return pieces;
    }
    const auto seam = water::kAntimeridianE7;
    std::vector<int64_t> way;
    for (auto r : ring.runs) way.insert(way.end(), r.edges, r.way);
    std::vector<CoastRing> chains;
    CoastRing path;
    const size_t edges = v.size() - 1;
    for (size_t k = 0; k <= edges; ++k) {
        size_t e = (first - 1 + k) % edges;
        auto a = v[e], b = v[e + 1];
        if (water::segment_wraps(a, b)) {
            const auto lat = water::antimeridian_latitude(a, b);
            const int32_t side = a.lon_e7 < 0 ? -seam : seam;
            if (k) {
                path.to({lat, side}, way[e]);
                chains.push_back(std::move(path));
                path = {};
            }
            path.to({lat, -side}, way[e]);
        }
        path.to(b, way[e]);
    }
    // Traversal order on the boundary of the longitude/latitude rectangle:
    // down its western edge, across its bottom and up its eastern edge.
    auto order = [](PackedLocation p) {
        return std::make_pair(p.lon_e7, p.lon_e7 < 0 ? -p.lat_e7 : p.lat_e7);
    };
    std::multimap<std::pair<int32_t,int32_t>, size_t> starts;
    for (size_t i = 0; i < chains.size(); ++i) starts.emplace(order(chains[i].vertices.front()), i);
    std::vector<CoastRing> pieces;
    while (!starts.empty()) {
        const auto start = starts.begin();
        auto at = start;
        CoastRing piece;
        do {
            const auto& c = chains[at->second];
            // Leave the start available until this loop closes.
            if (at != start) starts.erase(at);
            piece.to(c.vertices.front(), 0);
            size_t j = 1;
            for (auto r : c.runs)
                for (uint32_t e = 0; e < r.edges; ++e) piece.to(c.vertices[j++], r.way);
            const auto end = piece.vertices.back();
            at = starts.lower_bound(order(end));
            // A shore running the wrong way can reach the top of the map.
            // Discard the whole source ring, including any earlier pieces.
            if (at == starts.end()) return {};
            const auto dest = chains[at->second].vertices.front();
            if (dest.lon_e7 != end.lon_e7) {
                piece.to({kSouthPoleE7, end.lon_e7}, 0);
                piece.to({kSouthPoleE7, 0}, 0);
                piece.to({kSouthPoleE7, dest.lon_e7}, 0);
            }
            piece.to(dest, 0);
        } while (at != start);
        starts.erase(start);
        if (piece.vertices.size() >= kMinClosedRing) pieces.push_back(std::move(piece));
    }
    return pieces;
}

// p on the map turned `shift` e7 units of longitude west, shift in
// [0, kFullTurnE7).
PackedLocation turned(PackedLocation p, int64_t shift) {
    int64_t lon = p.lon_e7 - shift;
    if (lon < -water::kAntimeridianE7) lon += kFullTurnE7;
    p.lon_e7 = static_cast<int32_t>(lon);
    return p;
}

template <class Coords>
bool wraps(const Coords& v, int64_t shift) {
    for (size_t i = 1; i < v.size(); ++i)
        if (water::segment_wraps(turned(v[i - 1], shift), turned(v[i], shift))) return true;
    return false;
}

// The turn of the map an object's rings assemble on: none where none of them
// crosses its edge, else a half turn, which keeps the inner ways of a
// crossing relation on the right side of its outer ways, else the first
// whole degree that keeps all of them off the edge (an archipelago with an
// island across the prime meridian too). None works for rings round a pole.
template <class EachRing>
std::optional<int64_t> frame_of(const EachRing& each_ring) {
    auto clear = [&](int64_t shift) {
        bool ok = true;
        each_ring([&](const auto& v) { ok = ok && !wraps(v, shift); });
        return ok;
    };
    if (clear(0)) return 0;
    if (clear(water::kAntimeridianE7)) return water::kAntimeridianE7;
    for (int64_t shift = kDegreeE7; shift < kFullTurnE7; shift += kDegreeE7)
        if (clear(shift)) return shift;
    return std::nullopt;
}

// Adds the polygons of `across`, assembled on the map turned `shift`, to
// `out`, cut at the antimeridian and turned back.
void add_turned(water::Build& out, water::Build across, int64_t shift) {
    const size_t base = out.objects.size();
    for (auto& o : across.objects) {
        // Each half needs an independent stable polygon slot.
        if (o.type == gc::id_alloc::ObjectType::OSM_WAY) o.type = gc::id_alloc::ObjectType::SYNTHETIC;
        out.objects.push_back(std::move(o));
    }
    using namespace water::split_detail;
    // The cut's frame runs y = -lon: side 1 lies west of the antimeridian.
    const int64_t seam = water::kAntimeridianE7 - shift;
    std::vector<uint32_t> rank(across.objects.size());
    for (size_t i = 0; i < across.rings.polygons.size(); ++i) {
        std::vector<FrameRing> input_rings, sides[2];
        const auto poly = across.rings.polygons[i];
        for (uint32_t j = poly.first_ring; j < poly.first_ring + poly.ring_count; ++j) {
            const auto span = across.rings.rings[j];
            FrameRing f;
            for (uint32_t k = 0; k + 1 < span.count; ++k)
                f.v.push_back(to_frame(across.rings.vertices[span.begin + k], true));
            const auto [first, last] = across.rings.runs_of_ring(j);
            for (auto run = first; run != last; ++run) {
                const int64_t way = run->way;
                f.way.insert(f.way.end(), run->edges, way);
            }
            input_rings.push_back(std::move(f));
        }
        if (!cut(input_rings, -seam, cut_way_of(0, true), sides)) throw std::runtime_error("island antimeridian cut failed");
        for (int side = 0; side < 2; ++side) {
            std::vector<Ring> rings;
            std::vector<std::vector<WayRun>> runs;
            for (const auto& f : sides[side]) {
                Ring v;
                std::vector<WayRun> ways;
                for (size_t k = 0; k < f.v.size(); ++k) {
                    auto p = from_frame(f.v[k], true);
                    p.lon_e7 = static_cast<int32_t>(p.lon_e7 + shift - (side ? 0 : kFullTurnE7));
                    v.push_back(p);
                    const auto way = f.way[k];
                    if (!ways.empty() && ways.back().way == way) ++ways.back().edges;
                    else ways.push_back({way, 1});
                }
                v.push_back(v.front());
                rings.push_back(std::move(v));
                runs.push_back(std::move(ways));
            }
            const auto around = enclosing_rings(rings), depth = ring_depths(around);
            auto polygons = nest_rings(std::move(rings), around, depth);
            auto ways = nest_rings(std::move(runs), around, depth);
            for (size_t j = 0; j < polygons.size(); ++j) {
                auto& run = ways[j];
                run.holes.insert(run.holes.begin(), std::move(run.outer));
                out.rings.append(polygons[j].outer, polygons[j].holes, run.holes);
                const auto object = across.object_of[i];
                out.object_of.push_back(base + object);
                out.outer_rank.push_back(rank[object]++);
            }
        }
    }
}

}  // namespace

// Assemble each object across the antimeridian on a turned map (frame_of),
// then cut it there.
water::Build assemble_islands(water::Collected& input, unsigned threads) {
    std::map<int64_t, water::Collected> frames;
    size_t round_a_pole = 0;
    std::vector<water::ClosedWayArea> flat_ways;
    for (auto& way : input.closed_ways) {
        const auto shift = frame_of([&](const auto& ring) { ring(way.vertices); });
        if (!shift) { ++round_a_pole; continue; }
        if (!*shift) { flat_ways.push_back(std::move(way)); continue; }
        for (auto& p : way.vertices) p = turned(p, *shift);
        frames[*shift].closed_ways.push_back(std::move(way));
    }
    input.closed_ways = std::move(flat_ways);
    const auto& geoms = input.member_geometries;
    std::vector<water::CollectedArea> flat_relations;
    for (auto& rel : input.relations) {
        const auto shift = frame_of([&](const auto& ring) {
            for (const auto& member : rel.members)
                if (const auto* g = geoms.find(member.first)) ring(geoms.coords_of(*g));
        });
        if (!shift) { ++round_a_pole; continue; }
        if (!*shift) { flat_relations.push_back(std::move(rel)); continue; }
        auto& frame = frames[*shift];
        auto& local = frame.member_geometries;
        for (const auto& member : rel.members) {
            const auto* g = geoms.find(member.first);
            if (!g || local.ways.count(member.first)) continue;
            auto copy = *g;
            copy.offset = local.coords.size();
            local.ways.emplace(member.first, copy);
            for (auto p : geoms.coords_of(*g)) local.coords.push_back(turned(p, *shift));
        }
        frame.relations.push_back(std::move(rel));
    }
    input.relations = std::move(flat_relations);
    auto out = water::assemble(input, threads);
    size_t across = 0;
    for (auto& [shift, frame] : frames) {
        across += frame.closed_ways.size() + frame.relations.size();
        add_turned(out, water::assemble(frame, threads), shift);
    }
    std::cerr << "Islands across the antimeridian: " << across << " in " << frames.size() << " frames, "
              << round_a_pole << " round a pole left out\n";
    return out;
}

water::Build assemble_coast(std::vector<CoastWay> ways) {
    std::stable_sort(ways.begin(), ways.end(), [](const auto& a, const auto& b) { return a.id < b.id; });
    ways.erase(std::unique(ways.begin(), ways.end(), [](const auto& a, const auto& b) { return a.id == b.id; }), ways.end());
    std::unordered_multimap<int64_t, size_t> starts;
    for (size_t i = 0; i < ways.size(); ++i) starts.emplace(ways[i].first, i);
    // Preserve actual node joins. Where OSM stops at opposite map edges,
    // only one unmatched end and one unmatched start can continue a shore.
    auto on_seam = [](PackedLocation p) { return std::abs(p.lon_e7) == water::kAntimeridianE7; };
    std::unordered_set<int64_t> seam_ends;
    for (const auto& w : ways)
        if (on_seam(w.vertices.back())) seam_ends.insert(w.last);
    using SeamPoint = std::pair<int32_t, int32_t>;
    std::map<SeamPoint, std::vector<size_t>> open_starts, open_ends;
    for (size_t i = 0; i < ways.size(); ++i) {
        const auto& w = ways[i];
        const auto a = w.vertices.front(), b = w.vertices.back();
        if (on_seam(a) && !seam_ends.count(w.first)) open_starts[{a.lat_e7, a.lon_e7}].push_back(i);
        if (on_seam(b) && !starts.count(w.last)) open_ends[{b.lat_e7, b.lon_e7}].push_back(i);
    }
    for (const auto& [point, ends] : open_ends) {
        auto next = open_starts.find({point.first, -point.second});
        if (ends.size() == 1 && next != open_starts.end() && next->second.size() == 1)
            ways[ends.front()].last = ways[next->second.front()].first;
    }
    std::vector<Ring> rings;
    std::vector<std::vector<WayRun>> runs;
    std::vector<int64_t> ids;
    std::vector<bool> used(ways.size());
    size_t open = 0, closed = 0, vertices = 0, dropped_at_seam = 0;
    for (size_t i = 0; i < ways.size(); ++i) {
        if (used[i]) continue;
        CoastRing ring;
        const int64_t start = ways[i].first;
        size_t j = i;
        for (;;) {
            used[j] = true;
            const CoastWay& w = ways[j];
            for (auto p : w.vertices) ring.to(p, w.id);
            const auto end = w.last;
            if (end == start) {
                ring.to(ring.vertices.front(), w.id);
                if (ring.vertices.size() < kMinClosedRing) break;
                ++closed;
                vertices += ring.vertices.size();
                auto parts = cut_seam(std::move(ring));
                if (parts.empty()) ++dropped_at_seam;
                for (auto& part : parts) {
                    rings.push_back(std::move(part.vertices));
                    runs.push_back(std::move(part.runs));
                    ids.push_back(ways[i].id);
                }
                break;
            }
            const auto [begin, finish] = starts.equal_range(end);
            auto next = std::find_if(begin, finish, [&](auto e) { return !used[e.second]; });
            if (next == finish) { ++open; break; }
            j = next->second;
        }
    }
    // signed_area2 uses (lat, lng). A land outer is counterclockwise in
    // (lng, lat), a sea hole clockwise.
    const auto around = enclosing_rings(rings);
    std::vector<std::vector<size_t>> holes(rings.size());
    size_t uncontained_holes = 0;
    for (size_t i = 0; i < rings.size(); ++i) {
        if (signed_area2(rings[i]) <= 0) continue;
        if (around[i] < 0) ++uncontained_holes;
        else holes[around[i]].push_back(i);
    }
    water::Build b;
    std::unordered_map<int64_t, uint32_t> next_rank;
    for (size_t i = 0; i < rings.size(); ++i) {
        if (rings[i].empty() || signed_area2(rings[i]) >= 0) continue;
        std::vector<Ring> inner;
        std::vector<std::vector<WayRun>> polygon_runs{std::move(runs[i])};
        for (size_t h : holes[i]) {
            inner.push_back(std::move(rings[h]));
            polygon_runs.push_back(std::move(runs[h]));
        }
        water::Object o;
        o.type = gc::id_alloc::ObjectType::OSM_RELATION;
        o.id = ids[i];
        o.tags.name = "Antarctica";
        o.tags.code = kAntarcticaCode;
        b.object_of.push_back(b.objects.size());
        b.outer_rank.push_back(next_rank[o.id]++);
        b.objects.push_back(std::move(o));
        b.rings.append(rings[i], inner, polygon_runs);
    }
    std::cerr << "Antarctic coastline: " << ways.size() << " ways, " << closed << " closed rings, "
              << vertices << " vertices, " << open << " open chains, " << uncontained_holes << " orphan holes, "
              << dropped_at_seam << " seam rings dropped\n";
    return b;
}

namespace {

// prev(region): the previous build's dir of the layer in region, its exact
// tier's where it has tiers.
std::function<std::string(const std::string&)> previous_dir(const std::string& previous, const std::string& layer) {
    return [previous, layer](const std::string& region) -> std::string {
        if (previous.empty()) return {};
        const auto dir = previous + "/" + region + "/" + layer;
        return std::filesystem::is_directory(dir + "/exact") ? dir + "/exact" : dir;
    };
}

// Writes the planet's layer with write_dirs(layer, dir, previous dir), then
// each continent's share with its own arc slots.
void write_planet_and_continents(const water::Layer& planet, const std::string& layer, const std::string& output,
                                 const std::function<std::string(const std::string&)>& prev, bool continents,
                                 unsigned threads,
                                 const std::function<void(const water::Layer&, const std::string&, const std::string&)>& write_dirs) {
    write_dirs(planet, output + "/planet/" + layer, prev("planet"));
    if (!continents) return;
    const auto boundaries = get_continent_polygons();
    std::vector<std::optional<PolygonIndex>> indexes(boundaries.size());
    for (size_t i = 0; i < boundaries.size(); ++i)
        if (!boundaries[i].vertices.empty()) indexes[i].emplace(boundaries[i].vertices);
    const auto masks = water::routed_cell_masks(planet.cells, kContinentCount, [&](size_t i, uint64_t cell) {
        return cell_in_continent(cell, kContinents[i], i < indexes.size() && indexes[i] ? &*indexes[i] : nullptr);
    }, threads);
    for (size_t i = 0; i < kContinentCount; ++i) {
        const std::string region = kContinents[i].name;
        auto part = water::subset_layer(planet, masks, uint8_t(1u << i), threads);
        assign_region_arc_slots(part.arcs, prev(region), region, threads);
        write_dirs(part, output + "/" + region + "/" + layer, prev(region));
    }
}

}  // namespace

void write_regions(water::Build b, const char* layer, const std::string& output, const std::string& previous,
                   bool continents, bool multi, unsigned threads, IslandSource* source) {
    const auto prev = previous_dir(previous, layer);
    for (size_t i = 0; i < b.object_of.size(); ++i) b.objects[b.object_of[i]].area_deg2 += b.rings.area(i);
    std::cerr << layer << ": " << b.objects.size() << " objects, " << b.rings.polygons.size() << " polygons, "
              << b.rings.rings.size() << " rings, " << b.rings.vertices.size() << " vertices\n";
    auto ids = water::polygon_identities(b);
    auto arcs = build_arc_stage(kStage, b.rings, {}, prev("planet"), threads);
    b.rings.drop_way_runs();
    auto blocks = encode_admin_arcs(arcs, b.rings, threads);
    if (source) {
        source->build.objects = b.objects;
        source->build.object_of = b.object_of;
        source->build.outer_rank = b.outer_rank;
        source->identities = ids;
        for (uint32_t p = 0; p < b.rings.polygons.size(); ++p)
            append_tier_rings(blocks, ArcSet::Full, kSimplified, p, source->build.rings);
    }
    auto cells = compute_water_index_cells(arcs, b.rings, threads);
    std::vector<uint8_t> major(ids.ids.size());
    auto planet = water::planet_layer(b, {}, std::move(major), std::move(ids), std::move(blocks), std::move(cells));
    b = {};
    arcs = {};
    if (std::string_view(layer) == "antarctic-land")
        for (auto& record : planet.records) record.admin_level = kCountryLevel;
    write_planet_and_continents(planet, layer, output, prev, continents, threads,
                                [multi](const water::Layer& part, const std::string& dir, const std::string& before) {
                                    water::write_land_dirs(part, dir, before, multi);
                                });
}

void write_outline_layer(water::Build b, water::PolygonIdentities identities, const std::string& layer,
                         const std::string& output, const std::string& previous, bool continents, unsigned threads,
                         const ArcStage& stage, const std::vector<bool>& keep_fine_rings) {
    const auto prev = previous_dir(previous, layer);
    auto arcs = build_arc_stage(stage, b.rings, {}, prev("planet"), threads, keep_fine_rings);
    auto blocks = encode_admin_arcs(arcs, b.rings, threads);
    auto cells = compute_water_index_cells(arcs, b.rings, threads);
    std::vector<uint8_t> major(identities.ids.size());
    auto planet = water::planet_layer(b, {}, std::move(major), std::move(identities), std::move(blocks), std::move(cells));
    b = {};
    arcs = {};
    write_planet_and_continents(planet, layer, output, prev, continents, threads,
                                [](const water::Layer& part, const std::string& dir, const std::string& before) {
                                    water::write_land_dir(part, dir, before, kOutlineTier);
                                });
}

void write_island_presets(IslandSource source, const ParsedData& data, const std::string& output,
                          const std::string& previous, bool continents, unsigned threads) {
    const water::Build& islands = source.build;
    const std::vector<uint32_t> object_rank = server_ranks(islands.objects);
    const IslandAnswers answers(islands.rings, islands.object_of, object_rank);
    std::vector<std::string> folded(islands.objects.size());
    for (size_t o = 0; o < folded.size(); o++) folded[o] = fold_name(islands.objects[o].tags.name);
    const IslandShapes shapes(islands.rings);
    for (const char* mode : kPresetModes) {
        const bool minimal = std::string_view(mode) == "admin-minimal";
        const auto started = std::chrono::steady_clock::now();
        const auto cover = mode_place_cover(data, mode, source.minimal_selection);
        SelectionCounts selected;
        std::vector<uint8_t> keep = landmark_capable(islands.rings, [&](uint32_t polygon, PackedLocation p) {
            return answers.before(polygon, p) || cover->has_place(p, folded[islands.object_of[polygon]]);
        }, threads, selected);
        OutlineCounts outlined;
        auto outlines = outward_outlines(islands.rings, shapes, islands.object_of, object_rank, keep, threads, outlined,
                                         minimal ? kOutlineMinimalGridExponent : kOutlineGridExponent);
        water::Build b;
        b.objects = islands.objects;
        water::PolygonIdentities ids;
        std::vector<bool> keep_fine_rings;
        size_t next = 0;
        for (uint32_t p = 0; p < keep.size(); p++) {
            if (keep[p] == kLeftOut) continue;
            auto& rings = outlines.polygons[next];
            if (minimal) keep_fine_rings.insert(keep_fine_rings.end(), rings.size(), outlines.keep_fine[next]);
            ++next;
            const Ring outer = std::move(rings[0]);
            rings.erase(rings.begin());
            b.rings.append(outer, rings);
            b.object_of.push_back(islands.object_of[p]);
            b.outer_rank.push_back(islands.outer_rank[p]);
            ids.ids.push_back(source.identities.ids[p]);
            ids.fallbacks.push_back(source.identities.fallbacks[p]);
        }
        // The objects that name the location line somewhere, and the
        // biggest that don't.
        std::vector<uint8_t> objects(islands.objects.size(), 0);
        for (uint32_t p = 0; p < keep.size(); p++)
            if (keep[p] == kOutlined) objects[islands.object_of[p]] = 1;
        std::vector<double> km2(islands.objects.size(), 0);
        for (uint32_t p = 0; p < keep.size(); p++) km2[islands.object_of[p]] += polygon_km2(islands.rings, p);
        std::vector<uint32_t> out;
        for (uint32_t o = 0; o < objects.size(); o++)
            if (!objects[o]) out.push_back(o);
        std::sort(out.begin(), out.end(), [&](uint32_t a, uint32_t b) { return km2[a] != km2[b] ? km2[a] > km2[b] : a < b; });
        std::cerr << "islands/" << mode << ": the biggest that never name the location line:";
        for (size_t k = 0; k < std::min<size_t>(out.size(), kLoggedIslands); k++)
            std::cerr << (k ? ", " : " ") << islands.objects[out[k]].tags.name << " (" << std::lround(km2[out[k]]) << " km2)";
        std::cerr << std::endl;
        std::cerr << "islands/" << mode << ": " << selected.kept << " of " << selected.polygons << " polygons ("
                  << std::count(objects.begin(), objects.end(), 1) << " objects) name the location line somewhere, "
                  << selected.samples << " samples; " << outlined.blockers
                  << " more polygons kept as blockers; outlined at d, d/2, d/4, d/8:";
        for (size_t h : outlined.at_halving) std::cerr << " " << h;
        std::cerr << "; rings kept over the cap " << outlined.over_cap << ", refused " << outlined.refused
                  << ", at an edge " << outlined.at_edge << ", uncontained " << outlined.uncontained
                  << "; islands taken as hulls " << outlined.hulls << "; " << outlined.waves << " waves; clipped "
                  << outlined.clipped
                  << ", parts dropped " << outlined.parts_dropped << "; island " << outlined.island_m2 / 1e6
                  << " km2, added " << outlined.added_m2 / 1e6 << " km2; vertices " << outlined.vertices_in
                  << " -> " << outlined.vertices_out << " (" << outlined.vertices_kept << " in kept rings, "
                  << outlined.vertices_clipped << " in clipped outlines, " << outlined.vertices_blockers
                  << " in blockers); "
                  << std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count() << " s" << std::endl;
        if (minimal) std::cerr << "islands/" << mode << ": " << outlined.snap_fallbacks << " outlines kept fine after snapping\n";
        write_outline_layer(std::move(b), std::move(ids), std::string("islands/") + mode, output, previous, continents,
                            threads, minimal ? kOutlineStageMinimal : kOutlineStage, keep_fine_rings);
    }
}

}  // namespace land
