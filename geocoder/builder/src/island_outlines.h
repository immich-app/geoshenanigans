// Outward outlines of islands for the small presets' island layers
// (island_presets.h). Each island polygon, as the simplified tier stores it,
// is buffered by kOutlineDistanceM on the sphere (S2BufferOperation) and the
// buffer simplified by S2Builder onto the simplified grid, its edges kept
// within the distance of the buffer, so the outline holds the island. An
// outline that adds more than max(kOutlineAreaCapFraction of the island,
// kOutlineAreaCapFloorM2) is tried again at half the distance, up to
// kOutlineHalvings times; past them, and for an island S2 can't take or
// one at the antimeridian or a pole, the island keeps its rings.
//
// Then, smallest object first, each outline gives up what another object
// holds: every other object's island, but where the two islands overlap
// already, and the outline of every smaller one. So no outline takes another
// object's land, two outlines of different objects never overlap but where
// their islands do, and where two meet in the water the smaller object's
// wins. Of what is left, the part holding the island stays. A polygon whose
// outline would leave a vertex of its island outside (in the reader's
// straight lines between e7 points) keeps its rings.
#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

#include "packed_location.h"
#include "parsed_data.h"

namespace land {

struct OutlineCounts {
    size_t polygons = 0;
    // Outlined at the distance, at half of it, and so on.
    size_t at_halving[kOutlineHalvings + 1] = {};
    // Polygons that keep their rings: over the area cap at every distance,
    // rings S2 refuses, at the antimeridian or a pole, an outline that
    // would leave the island.
    size_t over_cap = 0, refused = 0, at_edge = 0, uncontained = 0;
    // Outlines that gave something up to a neighbour, and the parts of them
    // left apart from the island.
    size_t clipped = 0, parts_dropped = 0;
    double island_m2 = 0, added_m2 = 0;
    size_t vertices_in = 0, vertices_out = 0;
    // Of vertices_out: those of the polygons that keep their rings, and of
    // the outlines that gave something up.
    size_t vertices_kept = 0, vertices_clipped = 0;
};

// The outlines of the polygons of `islands` that `keep` marks (parallel to
// its polygons), each its rings, the outer first, closed, in polygon order.
// `object_of` names each polygon's object and `object_area` orders the
// objects (smallest first; ties by object number).
std::vector<std::vector<std::vector<PackedLocation>>> outward_outlines(const AdminExactRings& islands,
                                                                       const std::vector<uint32_t>& object_of,
                                                                       const std::vector<double>& object_area,
                                                                       const std::vector<uint8_t>& keep,
                                                                       unsigned threads, OutlineCounts& counts);

}  // namespace land
