// landmark_circles (src/landmark_circles.h): the pole and radius byte Cities
// stores for a landmark's outline, and the cells its circle holds.
#include <s2/s2cell_id.h>
#include <s2/s2latlng.h>

#include <algorithm>
#include <cmath>
#include <random>
#include <vector>

#include "landmark_circles.h"
#include "test_framework.h"
#include "types.h"

namespace lc = landmark_circles;

namespace {

constexpr double kPi = 3.14159265358979323846;

// A ring given in metres in the frame of (lat, lng), closed, as f32 vertices.
std::vector<NodeCoord> ring_m(double lat, double lng, const std::vector<std::pair<double, double>>& xy) {
    const lc::Frame f(lat, lng);
    std::vector<NodeCoord> out;
    for (const auto& [x, y] : xy) out.push_back({static_cast<float>(f.lat_at(y)), static_cast<float>(f.lng_at(x))});
    out.push_back(out.front());
    return out;
}

std::vector<std::pair<double, double>> square_m(double half) {
    return {{-half, -half}, {half, -half}, {half, half}, {-half, half}};
}

// lib.rs point_in_ring in f32.
bool server_contains(float lat, float lng, const std::vector<NodeCoord>& v) {
    bool inside = false;
    for (size_t i = 0, j = v.size() - 1; i < v.size(); j = i++)
        if (((v[i].lng > lng) != (v[j].lng > lng)) &&
            (lat < (v[j].lat - v[i].lat) * (lng - v[i].lng) / (v[j].lng - v[i].lng) + v[i].lat))
            inside = !inside;
    return inside;
}

// The centre-frame offset of (lat, lng) from the circle's centre, in metres.
std::pair<double, double> offset_m(const lc::Circle& c, double lat, double lng) {
    const lc::Frame f(c.lat, c.lng);
    return {f.x(lng), f.y(lat)};
}

const double kStep = std::exp2(1.0 / 12);

}  // namespace

TEST(radius_bytes_are_the_servers_table) {
    // The literals lib.rs a_radius_byte_is_half_a_metre_doubled_every_twelve_steps pins.
    CHECK_EQ(lc::radius_of(0), 0.0);
    CHECK_EQ(lc::radius_of(1), 0.0);
    const std::pair<int, double> pinned[] = {
        {2, 0.5}, {3, 0.5297315471796477}, {14, 1.0}, {26, 2.0}, {53, 9.513656920021768}, {74, 32.0},
        {100, 143.67514218359975}, {110, 256.0}, {146, 2048.0}, {200, 46340.95001184158}, {254, 1048576.0},
        {255, 1110927.5736308924},
    };
    for (const auto& [byte, metres] : pinned) CHECK_EQ(lc::radius_of(byte), metres);
    for (int byte = 2; byte < 255; byte++) {
        CHECK(std::abs(lc::radius_of(byte) / (0.5 * std::exp2((byte - 2) / 12.0)) - 1) < 1e-14);
        CHECK(std::abs(lc::radius_of(byte + 1) / lc::radius_of(byte) / kStep - 1) < 1e-14);
    }
}

TEST(a_squares_circle_sits_at_its_centre_with_the_l2_optimum_radius) {
    // Inside - 2 x outside peaks where the circle's arc inside the square is
    // 2/3 of its whole: r = (side / 2) / cos(15 degrees).
    for (double half : {20.0, 300.0, 5000.0}) {
        const auto ring = ring_m(48.0, 11.0, square_m(half));
        const lc::Circle c = lc::circle_of(ring, 48.0f + 0.3f * float(half / lc::kMetresPerDegree), 11.0f);
        const auto [x, y] = offset_m(c, 48.0, 11.0);
        CHECK(std::hypot(x, y) < std::max(0.5, 0.004 * half));
        REQUIRE(c.byte >= lc::kFirstCircle);
        const double best = half / std::cos(kPi / 12);
        CHECK(lc::radius_of(c.byte) / best < kStep);
        CHECK(best / lc::radius_of(c.byte) < kStep);
    }
}

TEST(an_l_shapes_circle_sits_in_its_thick_arm) {
    // A 400 m square arm and a 40 m wide, 1 km long one: the pole is in the
    // square, which the radius fits.
    const auto ring = ring_m(52.0, 5.0, {{0, 0}, {1400, 0}, {1400, 40}, {400, 40}, {400, 400}, {0, 400}});
    const lc::Circle c = lc::circle_of(ring, ring[3].lat, ring[3].lng);
    const auto [ox, oy] = offset_m(c, 52.0, 5.0);
    const double x = -ox, y = -oy;  // the centre from the ring's corner
    CHECK(x > 150 && x < 250);
    CHECK(y > 150 && y < 250);
    CHECK(server_contains(c.lat, c.lng, ring));
    CHECK(lc::radius_of(c.byte) > 150 && lc::radius_of(c.byte) < 260);
}

TEST(a_spike_bowtie_and_degenerate_ring_get_the_circles_their_area_allows) {
    // A 200 m square with a 5 km spike: the spike adds no radius.
    const auto spiked = ring_m(0.0, 30.0, {{-100, -100}, {100, -100}, {100, -2}, {5000, 0}, {100, 2}, {100, 100}, {-100, 100}});
    const lc::Circle s = lc::circle_of(spiked, spiked[0].lat, spiked[0].lng);
    const auto [sx, sy] = offset_m(s, 0.0, 30.0);
    CHECK(std::hypot(sx, sy) < 2);
    CHECK(lc::radius_of(s.byte) > 90 && lc::radius_of(s.byte) < 120);
    // A bowtie, its lobes' areas cancelling: even-odd, its pole in one lobe,
    // inside by the server's test.
    const auto bowtie = ring_m(0.0, 30.0, {{-200, -100}, {200, 100}, {200, -100}, {-200, 100}});
    const lc::Circle b = lc::circle_of(bowtie, bowtie[0].lat, bowtie[0].lng);
    CHECK(b.byte >= lc::kFirstCircle);
    CHECK(server_contains(b.lat, b.lng, bowtie));
    CHECK(std::abs(offset_m(b, 0.0, 30.0).first) > 50);
    // No area, fewer than three edges: the record point, no circle.
    const auto line = ring_m(0.0, 30.0, {{0, 0}, {100, 0}, {200, 0}});
    const lc::Circle l = lc::circle_of(line, 1.5f, 2.5f);
    CHECK_EQ(int(l.byte), int(lc::kNoCircle));
    const lc::Circle two = lc::circle_of({{1.0f, 2.0f}, {1.001f, 2.0f}}, 1.5f, 2.5f);
    CHECK_EQ(int(two.byte), int(lc::kNoCircle));
    CHECK(two.lat == 1.5f && two.lng == 2.5f);
}

TEST(a_circle_at_high_latitude_and_across_the_antimeridian_fits_as_at_the_equator) {
    const lc::Circle equator = lc::circle_of(ring_m(0.0, 10.0, square_m(50)), 0.0f, 10.0f);
    const lc::Circle north = lc::circle_of(ring_m(70.0, 10.0, square_m(50)), 70.0f, 10.0f);
    CHECK(std::abs(int(north.byte) - int(equator.byte)) <= 1);
    // A 1 km square up to a metre short of 180 degrees east, whose circle
    // reaches some 17 m past it.
    const lc::Circle equator500 = lc::circle_of(ring_m(0.0, 10.0, square_m(500)), 0.0f, 10.0f);
    const lc::Frame f(10.0, 180.0);
    const double east = 180.0 - 1e-5;
    const auto ring = ring_m(10.0, east - 500 / (lc::kMetresPerDegree * f.cos_lat), square_m(500));
    const lc::Circle am = lc::circle_of(ring, ring[0].lat, ring[0].lng);
    CHECK(std::abs(int(am.byte) - int(equator500.byte)) <= 1);
    const double r = lc::radius_of(am.byte);
    const auto cells = lc::circle_cells(am.lat, am.lng, r, 10);
    // Its edge east of the centre lies west of the antimeridian, in a listed cell.
    const lc::Frame cf(am.lat, am.lng);
    const double lng = cf.lng_at(r * 0.999);
    CHECK(lng < -179.9);
    const uint64_t cell = S2CellId(S2LatLng::FromDegrees(am.lat, lng)).parent(10).id();
    CHECK(std::binary_search(cells.begin(), cells.end(), cell));
}

TEST(an_outline_across_the_antimeridian_fits_as_the_same_outline_away_from_it) {
    // A 160 m square centred on 180 degrees at 10 N, two vertices either
    // side, and the same square centred on 10 E.
    const std::vector<std::pair<double, double>> rect = square_m(80);
    const auto away_ring = ring_m(10.0, 10.0, rect);
    const lc::Circle away = lc::circle_of(away_ring, 10.0f, 10.0f);
    REQUIRE(away.byte >= lc::kFirstCircle);
    const auto ring = ring_m(10.0, 180.0, rect);
    REQUIRE(ring[0].lng > 179.99f && ring[1].lng < -179.99f);
    // Its record point a few metres west of the seam, and as the builder
    // stores it: its vertices' mean in raw longitudes, half the world away.
    float mean_lat = 0, mean_lng = 0;
    for (size_t k = 0; k < 4; k++) {
        mean_lat += ring[k].lat / 4;
        mean_lng += ring[k].lng / 4;
    }
    REQUIRE(std::abs(mean_lng) < 1.0f);
    const lc::Frame seam(10.0, 180.0);
    for (const auto& [lat, lng] : {std::pair<float, float>{10.0f, static_cast<float>(seam.lng_at(-30))},
                                   std::pair<float, float>{mean_lat, mean_lng}}) {
        const lc::Circle c = lc::circle_of(ring, lat, lng);
        const auto [x, y] = offset_m(c, 10.0, 180.0);
        CHECK(std::hypot(x, y) < 5);
        CHECK(std::abs(int(c.byte) - int(away.byte)) <= 1);
    }
}

TEST(a_circles_cells_hold_every_point_within_its_radius) {
    std::mt19937_64 rng(12345);
    std::uniform_real_distribution<double> unit(0.0, 1.0);
    const double lats[] = {0.0, 60.0, 85.0, -60.0};
    const double lngs[] = {0.0, 179.99, -179.995, 37.5};
    const double radii[] = {1.0, 30.0, 700.0, 12000.0, 150000.0, 500000.0};
    for (double lat0 : lats)
        for (double lng0 : lngs)
            for (double r : radii) {
                const double lat = lat0 + (unit(rng) - 0.5) * 0.01;
                const double lng = std::max(-180.0, std::min(180.0, lng0 + (unit(rng) - 0.5) * 0.002));
                for (int level : {10, 11}) {
                    const auto cells = lc::circle_cells(lat, lng, r, level);
                    REQUIRE(!cells.empty());
                    CHECK(std::is_sorted(cells.begin(), cells.end()));
                    CHECK(std::adjacent_find(cells.begin(), cells.end()) == cells.end());
                    const lc::Frame f(lat, lng);
                    size_t missed = 0;
                    auto check = [&](double x, double y) {
                        const double plat = f.lat_at(y);
                        if (plat > 90 || plat < -90) return;
                        const uint64_t c = S2CellId(S2LatLng::FromDegrees(plat, f.lng_at(x))).parent(level).id();
                        if (!std::binary_search(cells.begin(), cells.end(), c)) missed++;
                    };
                    const double inner = r * (1 - 1e-9);
                    for (int k = 0; k < 720; k++) {
                        const double th = 2 * kPi * k / 720;
                        check(inner * std::cos(th), inner * std::sin(th));
                    }
                    for (int k = 0; k < 2000; k++) {
                        const double rr = inner * std::sqrt(unit(rng)), th = 2 * kPi * unit(rng);
                        check(rr * std::cos(th), rr * std::sin(th));
                    }
                    check(0, 0);
                    CHECK_EQ(missed, 0u);
                }
            }
}

TEST(a_circle_of_no_radius_holds_its_own_cell_alone) {
    const auto cells = lc::circle_cells(51.5, -0.12, 0.0, 10);
    REQUIRE(cells.size() == 1u);
    CHECK_EQ(cells[0], S2CellId(S2LatLng::FromDegrees(51.5, -0.12)).parent(10).id());
    // A small circle well inside one cell lists that cell alone.
    const S2CellId own = S2CellId(S2LatLng::FromDegrees(51.5, -0.12)).parent(10);
    const S2LatLng mid = own.ToLatLng();
    const auto small = lc::circle_cells(mid.lat().degrees(), mid.lng().degrees(), 2.0, 10);
    CHECK(small == std::vector<uint64_t>{own.id()});
}
