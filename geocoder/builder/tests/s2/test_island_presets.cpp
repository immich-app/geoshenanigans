// The small presets' island layers: which islands can name the location line
// (island_presets.h) and their outward outlines (island_outlines.h).
#include "island_outlines.h"
#include "island_presets.h"

#include <cmath>
#include <string>
#include <vector>

#include <s2/s2latlng.h>
#include <s2/s2loop.h>
#include <s2/s2polygon.h>

#include "admin_arcs.h"
#include "exact_pip.h"
#include "test_framework.h"

namespace {

using Ring = std::vector<PackedLocation>;

PackedLocation at(double lat, double lng) { return point_e7(lat, lng); }

Ring box(double s, double w, double n, double e) { return {at(s, w), at(s, e), at(n, e), at(n, w), at(s, w)}; }

// A store of polygons, each its outer ring and holes.
AdminExactRings store_of(const std::vector<std::vector<Ring>>& polygons) {
    AdminExactRings store;
    for (const auto& rings : polygons) store.append(rings[0], std::vector<Ring>(rings.begin() + 1, rings.end()));
    return store;
}

// A cover of areas (each its rings, rank and whether its field is a place of
// its own) and nodes, every area a candidate everywhere.
std::unique_ptr<land::PlaceCover> cover_of(const std::vector<std::vector<Ring>>& rings,
                                           std::vector<land::PlaceCover::Area> areas,
                                           std::vector<land::PlaceCover::Node> nodes = {}, std::vector<Ring> landmarks = {}) {
    std::vector<std::vector<NodeCoord>> polygons;
    for (const Ring& ring : landmarks) {
        polygons.emplace_back();
        for (PackedLocation v : ring) polygons.back().push_back({static_cast<float>(v.lat()), static_cast<float>(v.lon())});
    }
    return std::make_unique<land::PlaceCover>(std::move(areas), nullptr, [rings](uint32_t id, AdminExactRings& store) {
        store.append(rings[id][0], std::vector<Ring>(rings[id].begin() + 1, rings[id].end()));
    }, std::move(nodes), std::move(polygons));
}

// An area of rank `rank` filling a field: a place of its own (`local`), or
// the country, a state or a city (`anchors`).
land::PlaceCover::Area area(uint8_t rank, bool local, bool anchors) {
    land::PlaceCover::Area a;
    a.rank = rank;
    a.row = true;
    a.local = local;
    a.anchors = anchors;
    return a;
}

const land::PlaceCover::Area kCountry = area(4, false, true), kCity = area(16, true, true), kCounty = area(12, false, false);

std::vector<uint8_t> selection(const AdminExactRings& islands, const land::PlaceCover& cover) {
    land::SelectionCounts counts;
    return land::landmark_capable(islands, [&](uint32_t, PackedLocation p) { return cover.has_place(p); }, 2, counts);
}

double km2(const Ring& ring) {
    std::vector<S2Point> points;
    for (size_t i = 0; i + 1 < ring.size(); i++) points.push_back(S2LatLng::FromE7(ring[i].lat_e7, ring[i].lon_e7).ToPoint());
    S2Loop loop(points, S2Debug::DISABLE);
    loop.Normalize();
    return loop.GetArea() * land::kEarthRadiusM * land::kEarthRadiusM / 1e6;
}

double km2(const std::vector<Ring>& rings) {
    double a = km2(rings[0]);
    for (size_t k = 1; k < rings.size(); k++) a -= km2(rings[k]);
    return a;
}

std::vector<std::vector<Ring>> outlines_of(const AdminExactRings& islands, const std::vector<uint32_t>& object_of,
                                           const std::vector<uint32_t>& object_rank, std::vector<uint8_t>& keep,
                                           unsigned threads, land::OutlineCounts& counts) {
    const land::IslandShapes shapes(islands);
    return land::outward_outlines(islands, shapes, object_of, object_rank, keep, threads, counts,
                                  land::kOutlineGridExponent).polygons;
}

bool covers(const std::vector<Ring>& rings, PackedLocation p) {
    std::vector<NestedPolygon<PackedLocation>> polygons(1);
    polygons[0].outer = rings[0];
    polygons[0].holes.assign(rings.begin() + 1, rings.end());
    return exact_polygons_cover(polygons, p);
}

bool inside(const std::vector<Ring>& rings, PackedLocation p) {
    bool in = false;
    for (const Ring& r : rings) in ^= exact_ring_contains(r.data(), static_cast<uint32_t>(r.size()), p);
    return in;
}

}  // namespace

TEST(a_big_island_is_sampled_all_over_and_a_small_one_densely) {
    // 2 degrees square at the equator, about 49,000 km²: a point a km².
    const AdminExactRings big = store_of({{box(0, 0, 2, 2)}});
    size_t n = land::for_each_sample(big.vertices.data(), big.rings_of(0), 1, [](PackedLocation) { return true; });
    CHECK(n > 45000 && n < 52000);
    const AdminExactRings small = store_of({{box(0, 0, 0.001, 0.001)}});
    n = land::for_each_sample(small.vertices.data(), small.rings_of(0), 1, [](PackedLocation) { return true; });
    CHECK(n >= land::kSampleMinCount);
    // Every sample on the island's land, none in its hole.
    const AdminExactRings holed = store_of({{box(0, 0, 0.1, 0.1), box(0.04, 0.04, 0.06, 0.06)}});
    std::vector<Ring> rings = {box(0, 0, 0.1, 0.1), box(0.04, 0.04, 0.06, 0.06)};
    size_t outside = 0;
    n = land::for_each_sample(holed.vertices.data(), holed.rings_of(0), 2, [&](PackedLocation p) {
        outside += !inside(rings, p);
        return true;
    });
    CHECK(n >= land::kSampleMinCount);
    CHECK(outside == 0u);
}

TEST(islands_whose_land_all_has_a_place_are_left_out) {
    // Island 0 lies in a municipality; island 1 half out of it; island 2 in
    // a county alone.
    const AdminExactRings islands = store_of({{box(0.1, 0.1, 0.2, 0.2)}, {box(0.8, 0.8, 1.2, 1.2)}, {box(3.1, 3.1, 3.2, 3.2)}});
    const auto cover = cover_of({{box(-10, -10, 10, 10)}, {box(0, 0, 1, 1)}, {box(3, 3, 4, 4)}}, {kCountry, kCity, kCounty});
    CHECK(selection(islands, *cover) == std::vector<uint8_t>({0, 1, 1}));
    // A municipality of no country, state or city answers nothing there:
    // the island names the location line.
    const auto unanchored = cover_of({{box(0, 0, 1, 1)}}, {area(14, true, false)});
    CHECK(selection(islands, *unanchored) == std::vector<uint8_t>({1, 1, 1}));
}

TEST(an_island_the_location_line_names_already_is_left_out) {
    // Tasmania in the state of Tasmania; Bruny Island in it too.
    const AdminExactRings islands = store_of({{box(-43, 145, -41, 148)}, {box(-43.4, 147.2, -43.1, 147.4)}});
    land::PlaceCover::Area state = area(8, false, true);
    state.line = land::PlaceCover::Line::State;
    state.name = "Tasmania";
    land::PlaceCover::Area country = kCountry;
    country.line = land::PlaceCover::Line::Country;
    country.name = "Australia";
    const auto cover = cover_of({{box(-45, 140, -10, 155)}, {box(-44, 144, -40, 149)}}, {country, state});
    land::SelectionCounts counts;
    const std::vector<std::string> names = {land::fold_name("Tasmania"), land::fold_name("Bruny Island")};
    const auto keep = land::landmark_capable(islands, [&](uint32_t p, PackedLocation s) { return cover->has_place(s, names[p]); },
                                             2, counts);
    CHECK(keep == std::vector<uint8_t>({0, 1}));
    CHECK(land::same_folded_name(land::fold_name("Ireland"), land::fold_name("Northern Ireland")));
    CHECK(!land::same_folded_name(land::fold_name("Hawaiʻi"), land::fold_name("Hawaii")));
}

TEST(great_britain_is_kept_for_a_small_stretch_without_a_place) {
    // An island of some 74,000 km², a place everywhere but in a county's
    // corner of 3 x 3 km: a sampler of a few hundred points misses it.
    const Ring britain = box(50, -5, 53, 0);
    const AdminExactRings islands = store_of({{britain}});
    const Ring corner = box(51.5, -2.5, 51.527, -2.457);
    const auto cover = cover_of({{box(40, -10, 60, 10)}, {box(49, -6, 54, 1), corner}, {corner}}, {kCountry, kCity, kCounty});
    CHECK(selection(islands, *cover) == std::vector<uint8_t>({1}));
    // Without the corner it has a place everywhere.
    const auto whole = cover_of({{box(40, -10, 60, 10)}, {box(49, -6, 54, 1)}}, {kCountry, kCity});
    CHECK(selection(islands, *whole) == std::vector<uint8_t>({0}));
}

TEST(a_place_node_names_an_island_only_from_inside_its_boundaries) {
    // Two islands in counties of their own beside a village's fuzzy area
    // (2 km each way): the village lies in the first county.
    const AdminExactRings islands = store_of({{box(0.001, 0.001, 0.01, 0.01)}, {box(-0.01, 0.001, -0.001, 0.01)}});
    const land::PlaceCover::Node village{0.005f, -0.0001f, land::kFuzzyHalfSideM[2], 16};
    const auto cover = cover_of({{box(-5, -5, 5, 5)}, {box(0, -1, 1, 1)}, {box(-1, -1, 0, 1)}}, {kCountry, kCounty, kCounty},
                                {village});
    // The second island's county doesn't hold the village: the address walk
    // passes it over there.
    CHECK(selection(islands, *cover) == std::vector<uint8_t>({0, 1}));
    // A node's fuzzy area reaches no farther than its side.
    const AdminExactRings far = store_of({{box(0.05, 0.05, 0.06, 0.06)}});
    CHECK(selection(far, *cover) == std::vector<uint8_t>({1}));
    // Where no boundary holds the point, the node is the whole answer.
    const auto nodes_only = cover_of({}, {}, {village});
    CHECK(selection(islands, *nodes_only) == std::vector<uint8_t>({0, 0}));
}

TEST(a_major_poi_polygon_puts_a_landmark_in_an_anchored_answer) {
    const AdminExactRings islands = store_of({{box(0.1, 0.1, 0.2, 0.2)}, {box(0.3, 0.3, 0.4, 0.4)}});
    const auto cover = cover_of({{box(-5, -5, 5, 5)}}, {kCountry}, {}, {box(0.05, 0.05, 0.25, 0.25)});
    CHECK(selection(islands, *cover) == std::vector<uint8_t>({0, 1}));
    // Without a country the answer is empty, its landmark too.
    const auto bare = cover_of({}, {}, {}, {box(0.05, 0.05, 0.25, 0.25)});
    CHECK(selection(islands, *bare) == std::vector<uint8_t>({1, 1}));
}

TEST(outlines_hold_their_islands_add_little_and_never_overlap) {
    // Two islands of different objects 300 m apart, an islet, and an island
    // with a lagoon.
    const std::vector<std::vector<Ring>> polygons = {
        {box(10, 10, 10.05, 10.05)},
        {box(10, 10.0527, 10.05, 10.1)},
        {box(10.2, 10.2, 10.2001, 10.2001)},
        {box(11, 11, 11.2, 11.2), box(11.05, 11.05, 11.15, 11.15)},
    };
    const AdminExactRings islands = store_of(polygons);
    land::OutlineCounts counts;
    std::vector<uint8_t> keep = {1, 1, 1, 1};
    const auto outlines = outlines_of(islands, {0, 1, 2, 3}, {1, 2, 0, 3}, keep, 2, counts);
    REQUIRE(outlines.size() == 4u);
    for (size_t p = 0; p < 4; p++) {
        // Containment: every vertex of the island in its outline.
        for (const Ring& ring : polygons[p])
            for (PackedLocation v : ring) CHECK(covers(outlines[p], v));
        // The area cap.
        const double island = km2(polygons[p]), added = km2(outlines[p]) - island;
        CHECK(added >= -1e-6);
        CHECK(added <= std::max(land::kOutlineAreaCapFraction * island, land::kOutlineAreaCapFloorM2 / 1e6) + 1e-3);
        // Fewer vertices than the buffer's circle has.
        CHECK(outlines[p][0].size() <= 40u);
    }
    // The islet's outline reaches out but not past the distance and the snap.
    CHECK(km2(outlines[2]) > 0.1);
    // No overlap: a grid of points over both of the near pair's outlines is
    // in one of them at most, but on their islands.
    size_t both = 0;
    for (double lat = 9.98; lat <= 10.07; lat += 0.0005)
        for (double lng = 9.98; lng <= 10.12; lng += 0.0005) {
            const PackedLocation p = at(lat, lng);
            both += inside(outlines[0], p) && inside(outlines[1], p);
        }
    CHECK(both == 0u);
    // The lagoon stays open (it is far wider than twice the distance).
    CHECK(!inside(outlines[3], at(11.1, 11.1)));
    CHECK(counts.clipped >= 1u);
}

TEST(an_outline_never_takes_another_objects_island_and_the_smaller_object_wins_the_water) {
    // A small island 500 m off a big one: the big one's outline would hold it.
    const std::vector<std::vector<Ring>> polygons = {{box(20, 20, 20.3, 20.3)}, {box(20.1, 20.3045, 20.101, 20.305)}};
    const AdminExactRings islands = store_of(polygons);
    land::OutlineCounts counts;
    std::vector<uint8_t> keep = {1, 1};
    const auto outlines = outlines_of(islands, {0, 1}, {1, 0}, keep, 2, counts);
    REQUIRE(outlines.size() == 2u);
    const PackedLocation small = at(20.1005, 20.30475);
    CHECK(!inside(outlines[0], small));
    CHECK(inside(outlines[1], small));
    // The water between them is the small one's next to it.
    CHECK(inside(outlines[1], at(20.1005, 20.3043)));
    CHECK(!inside(outlines[0], at(20.1005, 20.3043)));
    // Left out, the small one keeps its land: the big one's outline goes
    // round it, and the small one ships nothing.
    keep = {1, 0};
    const auto alone = outlines_of(islands, {0, 1}, {1, 0}, keep, 2, counts);
    REQUIRE(alone.size() == 1u);
    CHECK(keep == std::vector<uint8_t>({1, 0}));
    CHECK(!inside(alone[0], small));
    CHECK(!inside(alone[0], at(20.1002, 20.3046)));
    CHECK(inside(alone[0], at(20.1005, 20.3043)));
    for (PackedLocation v : polygons[0][0]) CHECK(covers(alone[0], v));
}

TEST(an_island_left_out_inside_a_kept_one_that_comes_after_it_ships_its_rings) {
    // Kept island K holds island L, left out, which holds M, left out: the
    // server answers M and L there before K, so both ship as they are. N,
    // left out beside K along a shared edge, and A, left out after K over
    // K's corner, answer nowhere K would, and ship nothing.
    const std::vector<std::vector<Ring>> polygons = {
        {box(30, 30, 30.2, 30.2)},          // K, object 0
        {box(30.05, 30.05, 30.07, 30.07)},  // L, object 1
        {box(30.055, 30.055, 30.06, 30.06)},  // M, object 2
        {box(30, 30.2, 30.2, 30.25)},       // N, object 3
        {box(30.15, 30.15, 30.3, 30.3)},    // A, object 4
    };
    const AdminExactRings islands = store_of(polygons);
    land::OutlineCounts counts;
    std::vector<uint8_t> keep = {1, 0, 0, 0, 0};
    const auto outlines = outlines_of(islands, {0, 1, 2, 3, 4}, {3, 1, 0, 2, 4}, keep, 2, counts);
    CHECK(keep == std::vector<uint8_t>({land::kOutlined, land::kBlocker, land::kBlocker, land::kLeftOut, land::kLeftOut}));
    CHECK(counts.blockers == 2u);
    REQUIRE(outlines.size() == 3u);
    CHECK(outlines[1] == polygons[1]);
    CHECK(outlines[2] == polygons[2]);
    for (PackedLocation v : polygons[0][0]) CHECK(covers(outlines[0], v));
    // N's land stays N's: K's outline stops at their edge.
    CHECK(!inside(outlines[0], at(30.1, 30.22)));
    // A polygon of K's own object left out inside it ships nothing.
    keep = {1, 0};
    const auto own = outlines_of(store_of({polygons[0], polygons[1]}), {0, 0}, {0}, keep, 2, counts);
    CHECK(keep == std::vector<uint8_t>({1, 0}));
    CHECK(own.size() == 1u);
}

TEST(an_outline_gives_up_the_land_of_an_island_whose_rings_s2_refuses) {
    // Off a kept island, within its outline: one left out whose ring touches
    // itself at a vertex, which S2Builder splits there, and one whose ring
    // crosses itself, which only its hull stands for.
    const std::vector<std::vector<Ring>> polygons = {
        {box(40, 40, 40.3, 40.3)},
        {{at(40.1, 40.3045), at(40.1, 40.3055), at(40.101, 40.3055), at(40.101, 40.3065), at(40.102, 40.3065),
          at(40.102, 40.3055), at(40.101, 40.3055), at(40.101, 40.3045), at(40.1, 40.3045)}},
        {{at(40.05, 40.3045), at(40.051, 40.3055), at(40.05, 40.3055), at(40.051, 40.3045), at(40.05, 40.3045)}},
    };
    const AdminExactRings islands = store_of(polygons);
    land::OutlineCounts counts;
    std::vector<uint8_t> keep = {1, 0, 0};
    const auto outlines = outlines_of(islands, {0, 1, 2}, {2, 0, 1}, keep, 2, counts);
    REQUIRE(outlines.size() == 1u);
    CHECK(counts.hulls == 1u);
    CHECK(inside(outlines[0], at(40.2, 40.304)));
    for (const PackedLocation p : {at(40.1005, 40.305), at(40.1015, 40.306), at(40.0505, 40.3047), at(40.0505, 40.3053)})
        CHECK(!inside(outlines[0], p));
    for (PackedLocation v : polygons[0][0]) CHECK(covers(outlines[0], v));
}

TEST(a_big_neighbour_gives_up_its_land_and_meets_its_blockers_through_its_pieces) {
    // Rings of more than kIslandPieceVertices vertices: an island left out
    // with an islet 100 m off its coast, whose outline would reach 40 m
    // inland, and a kept one holding an island left out.
    auto circle = [](double lat, double lng, double r) {
        Ring ring;
        const int n = 4 * land::kIslandPieceVertices;
        for (int k = 0; k < n; k++) {
            const double t = 2 * M_PI * k / n;
            ring.push_back(at(lat + r * std::sin(t), lng + r / std::cos(lat * M_PI / 180) * std::cos(t)));
        }
        ring.push_back(ring.front());
        return ring;
    };
    const std::vector<std::vector<Ring>> polygons = {
        {circle(50, 10, 0.1)}, {box(49.9997, 10.157, 50.0003, 10.1576)}, {circle(55, 10, 0.1)},
        {box(54.99, 9.99, 55.01, 10.01)}};
    const PackedLocation inland = at(50, 10.155);
    land::OutlineCounts counts;
    std::vector<uint8_t> keep = {1};
    const auto alone = outlines_of(store_of({polygons[1]}), {0}, {0}, keep, 2, counts);
    REQUIRE(alone.size() == 1u);
    REQUIRE(inside(alone[0], inland));
    keep = {0, 1, 1, 0};
    const auto outlines = outlines_of(store_of(polygons), {0, 1, 2, 3}, {2, 0, 3, 1}, keep, 2, counts);
    CHECK(keep == std::vector<uint8_t>({land::kLeftOut, land::kOutlined, land::kOutlined, land::kBlocker}));
    REQUIRE(outlines.size() == 3u);
    CHECK(!inside(outlines[0], inland));
    CHECK(inside(outlines[0], at(50, 10.1573)));
    CHECK(outlines[2] == polygons[3]);
}

TEST(an_island_at_the_antimeridian_keeps_its_rings) {
    const std::vector<std::vector<Ring>> polygons = {{box(-17.5, 179.8, -17.4, 180)}};
    const AdminExactRings islands = store_of(polygons);
    land::OutlineCounts counts;
    std::vector<uint8_t> keep = {1};
    const auto outlines = outlines_of(islands, {0}, {0}, keep, 1, counts);
    REQUIRE(outlines.size() == 1u);
    CHECK(outlines[0] == polygons[0]);
    CHECK(counts.at_edge == 1u);
}

TEST(cities_keeps_both_sides_of_a_shared_island_outline_on_the_fine_grid) {
    const auto islands = store_of({{box(20, 20, 20.3, 20.3)}, {box(20.1, 20.3045, 20.101, 20.305)}});
    land::OutlineCounts fine_counts, counts;
    std::vector<uint8_t> keep = {1, 1};
    const auto fine = outlines_of(islands, {0, 1}, {1, 0}, keep, 1, fine_counts);
    keep = {1, 1};
    const land::IslandShapes shapes(islands);
    const auto cities = land::outward_outlines(islands, shapes, {0, 1}, {1, 0}, keep, 2, counts,
                                               land::kOutlineMinimalGridExponent);
    REQUIRE(fine_counts.clipped > 0);
    CHECK(cities.polygons == fine);
    CHECK(cities.keep_fine == std::vector<bool>({true, true}));
}

TEST(cities_island_outlines_snap_to_the_grid_and_keep_original_rings_fine) {
    const std::vector<std::vector<Ring>> polygons = {
        {box(10.10001, 20.10001, 10.20001, 20.20001)},
        {box(-17.50001, 179.80001, -17.40001, 180)},
        {box(55.00001, 10.00001, 55.10001, 10.10001)},
        {box(55.03001, 10.03001, 55.04001, 10.04001)},
    };
    const AdminExactRings islands = store_of(polygons);
    const land::IslandShapes shapes(islands);
    land::OutlineCounts counts;
    std::vector<uint8_t> keep = {1, 1, 1, 0};
    const auto result =
        land::outward_outlines(islands, shapes, {0, 1, 2, 3}, {2, 1, 3, 0}, keep, 2, counts, land::kOutlineMinimalGridExponent);
    REQUIRE(result.polygons.size() == polygons.size());
    CHECK(keep[3] == land::kBlocker);
    CHECK(result.keep_fine == std::vector<bool>({false, true, false, true}));
    CHECK(result.polygons[1] == polygons[1]);
    CHECK(result.polygons[3] == polygons[3]);

    const auto store = store_of(result.polygons);
    const auto arcs = build_arc_stage(land::kOutlineStageMinimal, store, {}, "", 2, result.keep_fine);
    const auto blocks = encode_admin_arcs(arcs, store, 2);
    const auto arc_of = arc_at_slot(blocks.set(ArcSet::Full));
    const auto& tier = blocks.tiers[land::kOutlineTier];
    for (uint32_t p = 0; p < polygons.size(); ++p) {
        const auto span = blocks.polygons[p].blocks[land::kOutlineTier];
        std::vector<std::vector<arc_blocks::SlotRef>> refs;
        REQUIRE(arc_blocks::decode_rings(blocks.ring_block(p, land::kOutlineTier), span.size, refs));
        REQUIRE(refs.size() == 1);
        Ring stored;
        for (const auto& ref : refs[0]) {
            const uint32_t a = arc_of[ref.slot];
            arc_blocks::DecodedArc arc;
            REQUIRE(arc_blocks::decode_arc(tier.data(a), tier.bytes_of(a), arc));
            const int32_t grid = result.keep_fine[p] ? kSimplifiedGridE7 : land::kOutlineMinimalGridE7;
            CHECK_EQ(arc.k, arc_blocks::grid_exponent(grid));
            for (PackedLocation v : arc.vertices) {
                CHECK_EQ(v.lat_e7 % grid, 0);
                CHECK_EQ(v.lon_e7 % grid, 0);
            }
            if (ref.reversed) std::reverse(arc.vertices.begin(), arc.vertices.end());
            stored.insert(stored.end(), arc.vertices.begin() + (stored.empty() ? 0 : 1), arc.vertices.end());
        }
        for (PackedLocation v : polygons[p][0]) CHECK(covers({stored}, v));
        if (result.keep_fine[p])
            CHECK(same_closed_ring(stored.data(), stored.size(), polygons[p][0].data(), polygons[p][0].size()));
    }
}

TEST(island_selection_keeps_its_admin_grid_when_cities_arcs_are_coarser) {
    const auto store = store_of({{box(0.00007, 0.00007, 0.10007, 0.10007)}});
    const auto arcs = build_admin_arcs(store, {true}, "", 2);
    const auto published = encode_admin_arcs(arcs, store, 2);
    const auto selection = land::build_island_selection(arcs, store, 2);
    REQUIRE(published.set(ArcSet::Minimal).arcs() == 1);
    const auto& city = published.tiers[kArcTierCount - 1];
    arc_blocks::DecodedArc a, b;
    REQUIRE(arc_blocks::decode_arc(city.data(0), city.bytes_of(0), a));
    REQUIRE(arc_blocks::decode_arc(selection.arcs.data(0), selection.arcs.bytes_of(0), b));
    CHECK_EQ(arc_blocks::grid_step(a.k), 2000);
    CHECK_EQ(arc_blocks::grid_step(b.k), 1000);
    CHECK(std::find(a.vertices.begin(), a.vertices.end(), at(0, 0)) != a.vertices.end());
    CHECK(std::find(b.vertices.begin(), b.vertices.end(), at(0.0001, 0.0001)) != b.vertices.end());
    CHECK(!selection.cells.empty());
}

TEST(a_kept_island_ring_keeps_its_shared_arcs_and_junctions_fine) {
    const AdminExactRings store = store_of({{box(10.00001, 20.00001, 10.10001, 20.10001)},
                                           {box(10.00001, 20.10001, 10.10001, 20.20001)}});
    const auto arcs = build_arc_stage(land::kOutlineStageMinimal, store, {}, "", 2, {true, false});
    const auto& tier = arcs.tiers[land::kOutlineTier];
    for (uint32_t i = arcs.ring_refs[0]; i < arcs.ring_refs[1]; ++i) {
        const uint32_t arc = arcs.refs[i].arc;
        CHECK_EQ(arc_grid_exponent(land::kOutlineTiersMinimal[land::kOutlineTier], tier.grid_of(arc)),
                 arc_blocks::grid_exponent(kSimplifiedGridE7));
    }
    CHECK_EQ(tier.fine_junctions.size(), 2u);
    CHECK(gctest::refusal_of<std::logic_error>([&] { build_arc_stage(land::kOutlineStageMinimal, store, {}, "", 2, {true}); })
              .find("fine grid marks out of step with the rings") != std::string::npos);
}
