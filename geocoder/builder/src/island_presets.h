// The island layers of admin-minimal and admin, the modes of the small
// presets: islands/admin-minimal/ and islands/admin/ beside the full
// islands/simplified/ and islands/exact/ (land_areas.h). Each holds the
// island polygons that can name the location line in its mode, a polygon
// some part of whose land gets an answer with no place of its own there,
// each in an outward outline (island_outlines.h).
//
// Whether a point's answer has a place of its own is read from what the
// mode's dirs hold, as the server builds the answer, leaning to "none" where
// it can't tell, so that no island that can name the location line is left
// out. An answer has an address only where an admin polygon holding the
// point fills its country, a state or a city, or where none fills a field
// and a place node does (Index::query_address's anchoring); else it is
// empty. Where it has one, a place of its own is:
//   - an admin polygon of the mode (its rings at the mode's tier) holds the
//     point and fills a field that is a place of its own: a place type's
//     (city to locality, not state, province, region or county) or, without
//     one, a rank's of kLocalRankMin to kAddressAreaRankMax; or
//   - in admin, read beside a major POI tier or a larger one, a polygon POI
//     of the major tier whose category names a landmark (the server's
//     poi_category_to_osm_class) holds the point: the answer's landmark
//     (admin without POIs takes every island: islands/simplified/); or
//   - a place node the mode's dirs show has the point in its fuzzy area and
//     lies in every admin polygon of the mode holding the point at a rank
//     the address walk gates nodes with, up to the node's: the walk then
//     shows a node row.
// Nor can an island name the location line where the line names it
// already: where the state (state, province, region or county, the finest
// polygon of the first of them the point has) or the country it shows is
// the island's name (the server's same_name, here on names folded in ASCII
// alone, so a name it can't fold is never taken to be the island's).
// Nor can an island name the location line where a smaller island holds
// the point: the answer names that one (IslandAnswers), which the layer
// keeps, as a blocker where it is left out (island_outlines.h).
//
// A polygon's land is sampled on a grid (for_each_sample): at least
// kSampleMinCount points in its area, kSampleMaxSpacingM apart at most, so
// a big island is sampled all over (Great Britain on some 200,000 points),
// after a point inside it.
#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "exact_pip.h"
#include "water_layer.h"

struct ParsedData;

namespace land {

struct IslandSelection {
    ArcBlocks arcs;
    std::vector<CellItemPair> cells;
};

// What the small presets' island layers start from: the island layer's
// objects (their areas summed), every polygon's rings as its simplified tier
// stores them, and the polygons' identities.
struct IslandSource {
    water::Build build;
    water::PolygonIdentities identities;
    IslandSelection minimal_selection;
};

IslandSelection build_island_selection(const AdminArcs& arcs, const AdminExactRings& store, unsigned threads);

// The rings of polygon p in set `set` at tier `tier` of `blocks`, as a
// reader gets them: each closed, the outer first. Appended to `store` as
// one polygon (empty where the set holds none of its rings).
void append_tier_rings(const AdminArcBlocks& blocks, ArcSet set, size_t tier, uint32_t p, AdminExactRings& store);

// Polygon p's area in km², its rings planar in degrees scaled at the middle
// of its box.
double polygon_km2(const AdminExactRings& islands, uint32_t p);

// Calls visit(point) for the samples of the polygon (rings[0] its outer
// ring, then its holes, in v): a point inside it, then its grid points, in
// rows; stops at the first visit that returns false. Returns how many it
// visited.
size_t for_each_sample(const PackedLocation* v, const RingSpan* rings, uint32_t ring_count,
                       const std::function<bool(PackedLocation)>& visit);

// Which of the polygons of `islands` have a sample where `hides(polygon,
// point)` says the island can't name the location line; `hides` is called on
// many threads.
struct SelectionCounts {
    size_t polygons = 0, kept = 0, samples = 0;
};
std::vector<uint8_t> landmark_capable(const AdminExactRings& islands,
                                      const std::function<bool(uint32_t, PackedLocation)>& hides, unsigned threads,
                                      SelectionCounts& counts);

// Whether two names are one as the server's same_name has it, for names
// that differ in ASCII alone: folded (ASCII letters and digits lower case,
// other ASCII left out, the rest kept), equal, or the shorter, of 4
// characters or more, inside the longer.
std::string fold_name(const std::string& name);
bool same_folded_name(const std::string& a, const std::string& b);

// A mode's answers, as far as whether a point has a place of its own.
class PlaceCover {
public:
    // The location line's parts a polygon can fill (Address::location_line).
    enum class Line : uint8_t { None, Country, State, Province, Region, County };
    struct Area {
        uint8_t rank = 0;    // rank_address; 0 for none (a tombstone, a postal area)
        bool row = false;      // it fills a field of the address
        bool anchors = false;  // the field is the country, a state or a city
        bool local = false;    // the field is a place of its own
        Line line = Line::None;
        std::string name;
    };
    struct Node {
        float lat = 0, lng = 0;
        double half_m = 0;  // of its fuzzy area
        uint8_t rank = 0;
    };
    // `cells` (sorted by cell, at kAdminCellLevel, ids flagged INTERIOR_FLAG
    // where the polygon holds the whole cell) lists the areas by cell; none
    // lists every area at every point. `rings(id, store)` appends area id's
    // rings to `store`, once for each id. `landmarks` are the POI polygons
    // that put a landmark in the answer where they hold it, as the server
    // finds them (find_pois): listed in `landmark_cells` (as `cells`) in the
    // point's cell or one beside it, and holding it there, its own cell's
    // flag or the server's ray cast on their f32 vertices saying so; with
    // no cells, every landmark is tested at every point.
    PlaceCover(std::vector<Area> areas, const std::vector<CellItemPair>* cells,
               std::function<void(uint32_t, AdminExactRings&)> rings, std::vector<Node> nodes,
               std::vector<std::vector<NodeCoord>> landmarks = {}, std::vector<CellItemPair> landmark_cells = {});
    ~PlaceCover();
    // Whether the answer at p has a place of its own, or a location line that
    // names `island` (its name, folded: fold_name; empty for none).
    bool has_place(PackedLocation p, const std::string& island = "") const;

private:
    struct Rings;
    const Rings& rings_of(uint32_t id) const;
    bool holds(uint32_t id, PackedLocation p) const;
    bool names(PackedLocation p, const std::string& island) const;
    template <class Fn>
    void areas_at(PackedLocation p, Fn fn) const;
    bool in_landmark(PackedLocation p) const;

    std::vector<Area> areas_;
    const std::vector<CellItemPair>* cells_;
    std::function<void(uint32_t, AdminExactRings&)> decode_;
    std::vector<Node> nodes_;
    mutable std::unique_ptr<std::once_flag[]> once_;
    mutable std::vector<std::unique_ptr<Rings>> decoded_;
    std::vector<std::vector<NodeCoord>> landmarks_;
    std::vector<CellItemPair> landmark_cells_;
    // The nodes by whole degree of latitude and longitude.
    std::vector<std::pair<uint32_t, uint32_t>> node_cells_;
    double node_reach_deg_ = 0;
};

// The cover of mode `mode` (kPresetModes) of the build's admin polygons,
// arcs, cells and place nodes, and for admin its major POI tier's polygons.
std::unique_ptr<PlaceCover> mode_place_cover(const ParsedData& data, const std::string& mode,
                                            const IslandSelection& minimal_selection);

// Each object's place in the server's order of the island records
// (LandLayer::order: the object's area as its record holds it, then its
// name, then its kind).
std::vector<uint32_t> server_ranks(const std::vector<water::Object>& objects);

// Which island the server answers at a point, of the polygons of a store:
// the first in its order (server_ranks).
class IslandAnswers {
public:
    // The store must outlive this.
    IslandAnswers(const AdminExactRings& islands, const std::vector<uint32_t>& object_of,
                  const std::vector<uint32_t>& object_rank);
    ~IslandAnswers();
    // Whether a polygon of an object before p's holds s.
    bool before(uint32_t p, PackedLocation s) const;

private:
    const AdminExactRings& islands_;
    std::vector<uint32_t> rank_;  // by polygon, its object's place in the order
    std::vector<ExactRingBox> boxes_;  // by ring
    std::vector<std::unique_ptr<ExactRingEdgeIndex>> edges_;  // by ring, null for a short one
    std::vector<std::pair<uint32_t, uint32_t>> cells_;  // (whole-degree cell, polygon)
};

// Writes islands/<mode>/ of each of kPresetModes under the planet's dir and,
// with `continents`, each continent's, its slots after `previous`'s.
void write_island_presets(IslandSource source, const ParsedData& data, const std::string& output,
                          const std::string& previous, bool continents, unsigned threads);

}  // namespace land
