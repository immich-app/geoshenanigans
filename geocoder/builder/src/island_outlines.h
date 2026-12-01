// Outward outlines of islands for the small presets' island layers
// (island_presets.h). Each island polygon, as the simplified tier stores it,
// is buffered by kOutlineDistanceM on the sphere (S2BufferOperation) and the
// buffer simplified by S2Builder onto the simplified grid, its edges kept
// within the distance of the buffer, so the outline holds the island. An
// outline that adds more than max(kOutlineAreaCapFraction of the island,
// kOutlineAreaCapFloorM2) is tried again at half the distance, up to
// kOutlineHalvings times; past them, and for an island S2 can't take or
// one at the antimeridian or a pole, the island keeps its rings. S2 takes
// an island's rings as they are or else rebuilt by S2Builder, which splits
// a ring where it touches itself; where it takes neither, the convex hull
// of its vertices stands for the island beside its neighbours.
//
// The server answers the first polygon holding a point in its order of the
// objects (smallest first). A polygon left out that comes before a kept one
// and shares land with it is kept too, in its own rings, as a blocker: else
// the kept one would answer on the land where the full layer answers the
// one left out. A blocker can need one of its own.
//
// Then, smallest object first (the server's order), each outline gives up
// what another object holds: the island of every other object, kept, a
// blocker or left out, but where the two islands overlap already, and the
// outline of every smaller kept one. So no outline takes another object's
// land, two outlines of different objects never overlap but where their
// islands do, and where two meet in the water the smaller object's wins. Of
// what is left, the part holding the island stays. A polygon whose outline
// would leave a vertex of its island outside (in the reader's straight
// lines between e7 points) keeps its rings.
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

#include <s2/s2latlng_rect.h>

#include "packed_location.h"
#include "parsed_data.h"

class S2Polygon;

namespace land {

// A piece of a big polygon cut by S2 cells, of kIslandPieceVertices vertices
// at most, and its bound: an outline near the polygon gives up only the
// pieces it reaches.
struct ShapePiece {
    S2LatLngRect bound;
    std::unique_ptr<S2Polygon> polygon;
};

// Each island polygon as S2 takes it, made once, on first use, on any
// thread, for every preset's layer: its rings as they are, else rebuilt by
// S2Builder; what stands for it beside its neighbours, the island or else
// its hull, and that cut into pieces where it is big. With each polygon's
// box: its outer ring's, grown by kIslandBoxMarginDeg, within the map.
class IslandShapes {
public:
    // The store must outlive this.
    explicit IslandShapes(const AdminExactRings& islands);
    ~IslandShapes();
    // None where S2 takes neither.
    const S2Polygon* island(uint32_t p) const;
    const S2Polygon* cover(uint32_t p) const;
    // None where the cover has kIslandPieceVertices vertices or fewer.
    const std::vector<ShapePiece>& pieces(uint32_t p) const;
    const S2LatLngRect& box(uint32_t p) const { return box_[p]; }
    // The islands taken as their hulls so far.
    size_t hulls() const { return hulls_; }

private:
    void make(uint32_t p) const;
    const AdminExactRings& islands_;
    std::vector<S2LatLngRect> box_;
    std::unique_ptr<std::once_flag[]> once_, pieces_once_;
    mutable std::vector<std::unique_ptr<S2Polygon>> islands_of_, hulls_of_;
    mutable std::vector<std::vector<ShapePiece>> pieces_;
    mutable std::atomic<size_t> hulls_{0};
};

// A polygon's part in a small preset's island layer.
enum IslandPart : uint8_t { kLeftOut = 0, kOutlined = 1, kBlocker = 2 };

struct OutlineCounts {
    size_t polygons = 0;
    // Outlined at the distance, at half of it, and so on.
    size_t at_halving[kOutlineHalvings + 1] = {};
    // Polygons that keep their rings: over the area cap at every distance,
    // rings S2 refuses, at the antimeridian or a pole, an outline that
    // would leave the island.
    size_t over_cap = 0, refused = 0, at_edge = 0, uncontained = 0;
    // Islands S2 takes only as their hulls, of the shapes' so far.
    size_t hulls = 0;
    // Outlines that gave something up to a neighbour, and the parts of them
    // left apart from the island.
    size_t clipped = 0, parts_dropped = 0;
    // Polygons left out that ship as blockers.
    size_t blockers = 0;
    // The waves the outlines ran in.
    size_t waves = 0;
    double island_m2 = 0, added_m2 = 0;
    size_t vertices_in = 0, vertices_out = 0;
    // Of vertices_out: those of the polygons that keep their rings, of the
    // outlines that gave something up, and of the blockers.
    size_t vertices_kept = 0, vertices_clipped = 0, vertices_blockers = 0;
};

// The polygons of `islands` a small preset's island layer ships, `keep`
// marking them on the way in (kOutlined, else kLeftOut; parallel to its
// polygons) and on the way out (the blockers kBlocker): each its rings, the
// outer first, closed, in polygon order, an outline for a kept polygon and
// its own rings for a blocker. `shapes` are the store's, `object_of` names
// each polygon's object and `object_rank` each object's place in the
// server's order.
std::vector<std::vector<std::vector<PackedLocation>>> outward_outlines(const AdminExactRings& islands,
                                                                       const IslandShapes& shapes,
                                                                       const std::vector<uint32_t>& object_of,
                                                                       const std::vector<uint32_t>& object_rank,
                                                                       std::vector<uint8_t>& keep, unsigned threads,
                                                                       OutlineCounts& counts);

}  // namespace land
