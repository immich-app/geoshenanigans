// The circles Cities' landmarks stand in for their outlines with
// (admin-minimal/poi/poi_radius.bin): a landmark is a point, the pole of
// inaccessibility of its outline, and one byte, the radius of the circle
// round it that best fits the outline (crad, the research's measure). The
// server takes a photo within the radius, in the centre's frame, as inside
// the landmark (lib.rs poi_circle_distance_m).
#pragma once

#include <cstdint>
#include <vector>

#include "types.h"

namespace landmark_circles {

// Metres in a degree, the server's POI_METRES_PER_DEGREE (6,371 km radius).
inline constexpr double kMetresPerDegree = 6371000.0 * 3.14159265358979323846 / 180.0;
// A record's radius byte: a true point (the 25 m rule), an outline with no
// circle (names nothing), or the circle of radius_of(byte), 2 to 255.
inline constexpr uint8_t kPoint = 0, kNoCircle = 1, kFirstCircle = 2;

// The radius in metres of a byte: 0 below kFirstCircle, else
// 0.5 m x 2^((byte - 2) / 12), correctly rounded, from the same 12 literals
// as the server's table (lib.rs POI_RADII_M), so both read every byte as the
// same double.
double radius_of(int byte);

// The frame of a centre (lat, lng): x = dlng cos(lat) M, y = dlat M, the
// difference in longitude wrapped across the antimeridian, M =
// kMetresPerDegree: the server's circle metric.
struct Frame {
    double lat, lng, cos_lat;
    Frame(double clat, double clng);
    double x(double point_lng) const;
    double y(double point_lat) const;
    double lat_at(double y) const;
    double lng_at(double x) const;
};

// A landmark as Cities stores it: its point and radius byte.
struct Circle {
    float lat, lng;
    uint8_t byte;
};

// The circle of the outline `ring` (its vertices as the POI files store and
// the server reads them, one ring, closed or not) of a record at (lat, lng):
// - the pole: polylabel to max(0.25 m, 0.2% of the equal-area radius),
//   even-odd, in the record point's frame, seeded with the record point, the
//   area centroid and the builder's interior point (polygon_rings.h), then
//   rounded to f32 as it is stored; for a ring across the antimeridian the
//   record point (its vertices' raw mean) lies far from, in the frame of
//   that point with their mean longitude taken across it instead;
// - the byte: of the 254 radii, the one maximising inside - 2 x outside
//   (the outline's area inside the circle less twice the circle's area
//   outside it, from 256 rays round the f32 pole), the research's l2 rule;
//   kNoCircle where none scores above 0 or where the f32 pole falls outside
//   the outline (the server's f32 crossing test, of the ring's longitudes
//   taken across the antimeridian to within 180 degrees of the pole), as for
//   a ring of no area.
// The record point and kNoCircle for a ring of fewer than 3 edges.
Circle circle_of(const std::vector<NodeCoord>& ring, float lat, float lng);

// The cells at `level` the circle of radius r metres round (lat, lng) holds
// any of, a superset: S2RegionCoverer's covering of the lat/lng rectangle
// lat +- r/M, lng +- r/(M cos lat) (wrapped across the antimeridian; every
// longitude where it reaches a pole or 180 degrees either way), expanded to
// `level`, less each cell whose bounding rectangle lies wholly farther than r
// from the centre in its frame; the centre's own cell always. Ascending, none
// flagged interior.
std::vector<uint64_t> circle_cells(double lat, double lng, double r, int level);

}  // namespace landmark_circles
