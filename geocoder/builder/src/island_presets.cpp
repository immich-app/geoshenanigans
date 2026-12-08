#include "island_presets.h"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cmath>
#include <iostream>
#include <numeric>
#include <stdexcept>

#include <s2/s2cell_id.h>
#include <s2/s2latlng.h>

#include "admin_rank_config.h"
#include "arc_blocks.h"
#include "cell_index.h"
#include "exact_pip.h"
#include "parallel.h"
#include "parsed_data.h"
#include "s2_helpers.h"
#include "vertex_pack.h"

namespace land {
namespace {

using Ring = std::vector<PackedLocation>;

double ring_area2(const PackedLocation* v, uint32_t n) {
    double a = 0;
    for (uint32_t i = 1; i < n; i++) a += double(v[i - 1].lon_e7) * v[i].lat_e7 - double(v[i].lon_e7) * v[i - 1].lat_e7;
    return a;
}

// The places along the parallel at `lat` (e7) where the rings' edges cross
// it, ascending: inside between each pair.
void crossings(const PackedLocation* v, const RingSpan* rings, uint32_t ring_count, double lat, std::vector<double>& xs) {
    xs.clear();
    for (uint32_t r = 0; r < ring_count; r++)
        for (uint32_t k = 1; k < rings[r].count; k++) {
            const PackedLocation a = v[rings[r].begin + k - 1], b = v[rings[r].begin + k];
            if ((a.lat_e7 > lat) == (b.lat_e7 > lat)) continue;
            xs.push_back(a.lon_e7 + (lat - a.lat_e7) * (double(b.lon_e7) - a.lon_e7) / (double(b.lat_e7) - a.lat_e7));
        }
    std::sort(xs.begin(), xs.end());
}

bool is_local_place_type(uint8_t type) {
    switch (static_cast<AdminPlaceType>(type)) {
    case AdminPlaceType::STATE:
    case AdminPlaceType::PROVINCE:
    case AdminPlaceType::REGION:
    case AdminPlaceType::COUNTY:
    case AdminPlaceType::NONE:
        return false;
    default:
        return true;
    }
}

bool gates_nodes(uint8_t rank) {
    return rank > 0 && rank <= kAddressAreaRankMax &&
           std::find(std::begin(kUngatedRanks), std::end(kUngatedRanks), rank) == std::end(kUngatedRanks);
}

// The part of the location line a polygon's field fills (polygon_field):
// its place type's, else its rank's (rank_to_field).
PlaceCover::Line line_of(const AdminPolygon& p) {
    using Line = PlaceCover::Line;
    switch (static_cast<AdminPlaceType>(p.place_type_override)) {
    case AdminPlaceType::STATE: return Line::State;
    case AdminPlaceType::PROVINCE: return Line::Province;
    case AdminPlaceType::REGION: return Line::Region;
    case AdminPlaceType::COUNTY: return Line::County;
    case AdminPlaceType::NONE: break;
    default: return Line::None;
    }
    auto in = [&](const uint8_t (&ranks)[2]) { return p.rank_address >= ranks[0] && p.rank_address <= ranks[1]; };
    if (in(kCountryRanks)) return Line::Country;
    if (in(kRegionRanks)) return Line::Region;
    if (in(kStateRanks)) return Line::State;
    if (in(kCountyRanks)) return Line::County;
    return Line::None;
}

// The whole-degree cells a box meets, as (lat + 90) * 360 + lng + 180.
template <class Fn>
void for_box_cells(const ExactRingBox& box, Fn fn) {
    const int lat0 = std::clamp(int(std::floor(box.lat_lo / 1e7)) + 90, 0, 179);
    const int lat1 = std::clamp(int(std::floor(box.lat_hi / 1e7)) + 90, 0, 179);
    const int lng0 = std::clamp(int(std::floor(box.lng_lo / 1e7)) + 180, 0, 359);
    const int lng1 = std::clamp(int(std::floor(box.lng_hi / 1e7)) + 180, 0, 359);
    for (int a = lat0; a <= lat1; a++)
        for (int g = lng0; g <= lng1; g++) fn(static_cast<uint32_t>(a * 360 + g));
}

uint32_t cell_of(PackedLocation p) {
    return static_cast<uint32_t>(std::clamp(int(std::floor(p.lat_e7 / 1e7)) + 90, 0, 179) * 360 +
                                 std::clamp(int(std::floor(p.lon_e7 / 1e7)) + 180, 0, 359));
}

// Whether a polygon's field anchors an answer (Index::query_address): the
// country, a state or a city.
bool anchors(const AdminPolygon& p) {
    switch (static_cast<AdminPlaceType>(p.place_type_override)) {
    case AdminPlaceType::STATE:
    case AdminPlaceType::CITY:
        return true;
    case AdminPlaceType::NONE:
        return (p.rank_address >= kCountryRanks[0] && p.rank_address <= kCountryRanks[1]) ||
               (p.rank_address >= kStateRanks[0] && p.rank_address <= kStateRanks[1]) ||
               (p.rank_address >= kCityRanks[0] && p.rank_address <= kCityRanks[1]);
    default:
        return false;
    }
}

size_t tier_of(const char* dir) {
    for (size_t t = 0; t < kArcTierCount; t++)
        if (std::string(kArcTiers[t].dir) == dir) return t;
    throw std::logic_error(std::string("no boundary tier ") + dir);
}

}  // namespace

static void append_rings(const AdminArcPolygon& polygon, const ArcSetBlocks& s, const ArcBlocks& arcs, AdminExactRings& store) {
    std::vector<Ring> rings;
    arc_blocks::DecodedArc arc;
    for (uint32_t r = polygon.first_ring; r < polygon.first_ring + polygon.ring_count; r++) {
        if (r + 1 >= s.ring_refs.size() || !s.has_ring(r)) continue;
        Ring ring;
        for (uint32_t k = s.ring_refs[r]; k < s.ring_refs[r + 1]; k++) {
            const ArcRef ref = s.refs[k];
            if (!arc_blocks::decode_arc(arcs.data(ref.arc), arcs.bytes_of(ref.arc), arc))
                throw std::runtime_error("an arc block that doesn't decode");
            if (ref.reversed) std::reverse(arc.vertices.begin(), arc.vertices.end());
            ring.insert(ring.end(), arc.vertices.begin() + (ring.empty() ? 0 : 1), arc.vertices.end());
        }
        rings.push_back(std::move(ring));
    }
    if (rings.empty()) {
        store.polygons.push_back({static_cast<uint32_t>(store.rings.size()), 0});
        return;
    }
    const Ring outer = std::move(rings[0]);
    rings.erase(rings.begin());
    store.append(outer, rings);
}

void append_tier_rings(const AdminArcBlocks& blocks, ArcSet set, size_t tier, uint32_t p, AdminExactRings& store) {
    append_rings(blocks.polygons.at(p), blocks.set(set), blocks.tiers[tier], store);
}

IslandSelection build_island_selection(const AdminArcs& arcs, const AdminExactRings& store, unsigned threads) {
    // Island membership follows the 11 m boundaries under which its sampling was defined.
    constexpr int32_t kIslandSelectionGridE7 = 1000;
    ArcTier tier = kArcTiers[tier_of("admin-minimal")];
    tier.grid_e7 = kIslandSelectionGridE7;
    const auto state = build_arc_tier(arcs, store, tier, exact_rings_nest(store, threads), threads);
    auto cells = admin_tier_cells(arcs, store, tier, state, threads).cells;
    parallel_sort(cells.begin(), cells.end(), cell_item_less, threads);
    return {encode_arc_tier(arcs, store, tier, state, threads), std::move(cells)};
}

double polygon_km2(const AdminExactRings& islands, uint32_t p) {
    const RingSpan* rings = islands.rings_of(p);
    const uint32_t n = islands.polygons[p].ring_count;
    if (!n) return 0;
    const PackedLocation* v = islands.vertices.data();
    const ExactRingBox box = exact_ring_box(v + rings[0].begin, rings[0].count);
    const double cos_lat = std::cos((double(box.lat_lo) + box.lat_hi) / 2 / 1e7 * M_PI / 180);
    double area2 = std::abs(ring_area2(v + rings[0].begin, rings[0].count));
    for (uint32_t r = 1; r < n; r++) area2 -= std::abs(ring_area2(v + rings[r].begin, rings[r].count));
    const double km_per_e7 = kMetresPerDegree / 1e7 / 1e3;
    return std::max(area2, 0.0) / 2 * km_per_e7 * km_per_e7 * cos_lat;
}

size_t for_each_sample(const PackedLocation* v, const RingSpan* rings, uint32_t ring_count,
                       const std::function<bool(PackedLocation)>& visit) {
    if (ring_count == 0 || rings[0].count < kMinClosedRing) return 0;
    const ExactRingBox box = exact_ring_box(v + rings[0].begin, rings[0].count);
    std::vector<double> xs;
    size_t visited = 0;
    // A point inside it: the middle of the widest stretch inside it along
    // the parallel through the middle of its box.
    {
        const double lat = std::floor((double(box.lat_lo) + box.lat_hi) / 2) + 0.5;
        crossings(v, rings, ring_count, lat, xs);
        double widest = 0, at = 0;
        for (size_t k = 0; k + 1 < xs.size(); k += 2)
            if (xs[k + 1] - xs[k] > widest) {
                widest = xs[k + 1] - xs[k];
                at = (xs[k] + xs[k + 1]) / 2;
            }
        if (widest > 0) {
            visited++;
            if (!visit({static_cast<int32_t>(std::lround(lat)), static_cast<int32_t>(std::lround(at))})) return visited;
        }
    }
    const double degrees = M_PI / 180, e7 = 1e7;
    const double cos_lat = std::max(std::cos((double(box.lat_lo) + box.lat_hi) / 2 / e7 * degrees), 1e-3);
    double area2 = std::abs(ring_area2(v + rings[0].begin, rings[0].count));
    for (uint32_t r = 1; r < ring_count; r++) area2 -= std::abs(ring_area2(v + rings[r].begin, rings[r].count));
    const double m_per_e7 = kMetresPerDegree / e7;
    const double area_m2 = std::max(area2, 0.0) / 2 * m_per_e7 * m_per_e7 * cos_lat;
    const double spacing = std::clamp(std::sqrt(area_m2 / kSampleMinCount), kSampleMinSpacingM, kSampleMaxSpacingM);
    const double step_lat = std::max(1.0, spacing / m_per_e7), step_lng = std::max(1.0, step_lat / cos_lat);
    const int64_t rows = std::max<int64_t>(1, static_cast<int64_t>(std::ceil((double(box.lat_hi) - box.lat_lo) / step_lat)));
    const int64_t cols = std::max<int64_t>(1, static_cast<int64_t>(std::ceil((double(box.lng_hi) - box.lng_lo) / step_lng)));
    // The edges crossing each row's parallel, bucketed by row.
    std::vector<uint32_t> first(static_cast<size_t>(rows) + 1, 0);
    std::vector<std::pair<uint32_t, uint32_t>> edges;  // (ring, vertex) of each edge's end
    auto row_span = [&](PackedLocation a, PackedLocation b) {
        const double lo = std::min(a.lat_e7, b.lat_e7) - double(box.lat_lo), hi = std::max(a.lat_e7, b.lat_e7) - double(box.lat_lo);
        const int64_t r0 = std::max<int64_t>(0, static_cast<int64_t>(std::ceil(lo / step_lat - 0.5)));
        const int64_t r1 = std::min<int64_t>(rows - 1, static_cast<int64_t>(std::floor(hi / step_lat - 0.5)));
        return std::make_pair(r0, r1);
    };
    for (int pass = 0; pass < 2; pass++) {
        if (pass) {
            for (size_t r = 0; r < static_cast<size_t>(rows); r++) first[r + 1] += first[r];
            edges.resize(first.back());
        }
        std::vector<uint32_t> fill(pass ? first.begin() : first.end(), first.end());
        for (uint32_t r = 0; r < ring_count; r++)
            for (uint32_t k = 1; k < rings[r].count; k++) {
                const auto [r0, r1] = row_span(v[rings[r].begin + k - 1], v[rings[r].begin + k]);
                for (int64_t row = r0; row <= r1; row++) {
                    if (pass) edges[fill[static_cast<size_t>(row)]++] = {r, k};
                    else first[static_cast<size_t>(row) + 1]++;
                }
            }
    }
    for (int64_t row = 0; row < rows; row++) {
        const double lat = std::round(box.lat_lo + (row + 0.5) * step_lat);
        xs.clear();
        for (uint32_t e = first[static_cast<size_t>(row)]; e < first[static_cast<size_t>(row) + 1]; e++) {
            const PackedLocation a = v[rings[edges[e].first].begin + edges[e].second - 1];
            const PackedLocation b = v[rings[edges[e].first].begin + edges[e].second];
            if ((a.lat_e7 > lat) == (b.lat_e7 > lat)) continue;
            xs.push_back(a.lon_e7 + (lat - a.lat_e7) * (double(b.lon_e7) - a.lon_e7) / (double(b.lat_e7) - a.lat_e7));
        }
        std::sort(xs.begin(), xs.end());
        for (size_t k = 0; k + 1 < xs.size(); k += 2) {
            const int64_t c0 = std::max<int64_t>(0, static_cast<int64_t>(std::ceil((xs[k] - box.lng_lo) / step_lng - 0.5)));
            const int64_t c1 = std::min<int64_t>(cols - 1, static_cast<int64_t>(std::floor((xs[k + 1] - box.lng_lo) / step_lng - 0.5)));
            for (int64_t c = c0; c <= c1; c++) {
                const double lng = std::round(box.lng_lo + (c + 0.5) * step_lng);
                if (lng <= xs[k] || lng >= xs[k + 1]) continue;
                visited++;
                if (!visit({static_cast<int32_t>(lat), static_cast<int32_t>(lng)})) return visited;
            }
        }
    }
    return visited;
}

std::vector<uint8_t> landmark_capable(const AdminExactRings& islands,
                                      const std::function<bool(uint32_t, PackedLocation)>& hides, unsigned threads,
                                      SelectionCounts& counts) {
    const size_t n = islands.polygons.size();
    std::vector<uint8_t> keep(n, 0);
    // The biggest first, so none is left to the end on one core.
    std::vector<uint32_t> order(n);
    std::iota(order.begin(), order.end(), 0u);
    std::vector<uint64_t> size(n);
    for (uint32_t p = 0; p < n; p++) size[p] = islands.occurrences(p);
    std::stable_sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) { return size[a] > size[b]; });
    std::atomic<size_t> samples{0};
    parallel_for_dynamic(n, 1, [&](size_t begin, size_t end, unsigned) {
        for (size_t k = begin; k < end; k++) {
            const uint32_t p = order[k];
            bool open = false;
            samples += for_each_sample(islands.vertices.data(), islands.rings_of(p), islands.polygons[p].ring_count,
                                       [&](PackedLocation s) { return !(open = !hides(p, s)); });
            keep[p] = open;
        }
    }, threads);
    counts.polygons = n;
    counts.kept = static_cast<size_t>(std::count(keep.begin(), keep.end(), 1));
    counts.samples = samples;
    return keep;
}

struct PlaceCover::Rings {
    AdminExactRings store;
    std::vector<ExactRingBox> boxes;
    std::vector<std::unique_ptr<ExactRingEdgeIndex>> edges;
};

PlaceCover::PlaceCover(std::vector<Area> areas, const std::vector<CellItemPair>* cells,
                       std::function<void(uint32_t, AdminExactRings&)> rings, std::vector<Node> nodes,
                       std::vector<std::vector<NodeCoord>> landmarks, std::vector<CellItemPair> landmark_cells)
    : areas_(std::move(areas)), cells_(cells), decode_(std::move(rings)), nodes_(std::move(nodes)),
      once_(new std::once_flag[areas_.size()]), decoded_(areas_.size()), landmarks_(std::move(landmarks)),
      landmark_cells_(std::move(landmark_cells)) {
    double reach = 0;
    for (uint32_t k = 0; k < nodes_.size(); k++) {
        const Node& node = nodes_[k];
        reach = std::max(reach, node.half_m);
        const uint32_t cell = static_cast<uint32_t>(std::clamp<int>(int(std::floor(node.lat)) + 90, 0, 179) * 360 +
                                                    std::clamp<int>(int(std::floor(node.lng)) + 180, 0, 359));
        node_cells_.emplace_back(cell, k);
    }
    std::sort(node_cells_.begin(), node_cells_.end());
    node_reach_deg_ = reach / kMetresPerDegree;
}

PlaceCover::~PlaceCover() = default;

const PlaceCover::Rings& PlaceCover::rings_of(uint32_t id) const {
    std::call_once(once_[id], [&] {
        auto r = std::make_unique<Rings>();
        decode_(id, r->store);
        for (const RingSpan& span : r->store.rings) {
            const PackedLocation* v = r->store.vertices.data() + span.begin;
            r->boxes.push_back(exact_ring_box(v, span.count));
            r->edges.push_back(span.count >= kIndexedRingVertices ? std::make_unique<ExactRingEdgeIndex>(v, span.count)
                                                                   : nullptr);
        }
        decoded_[id] = std::move(r);
    });
    return *decoded_[id];
}

namespace {

// The server's point_in_polygon, in f32 as it casts its ray.
bool f32_polygon_holds(float lat, float lng, const std::vector<NodeCoord>& v) {
    bool inside = false;
    for (size_t i = 0, j = v.size() - 1; i < v.size(); j = i++) {
        const NodeCoord& vi = v[i];
        const NodeCoord& vj = v[j];
        if ((vi.lng > lng) != (vj.lng > lng) && lat < (vj.lat - vi.lat) * (lng - vi.lng) / (vj.lng - vi.lng) + vi.lat)
            inside = !inside;
    }
    return inside;
}

}  // namespace

bool PlaceCover::in_landmark(PackedLocation p) const {
    const auto lat = static_cast<float>(p.lat()), lng = static_cast<float>(p.lon());
    if (landmark_cells_.empty()) {
        for (const auto& ring : landmarks_)
            if (f32_polygon_holds(lat, lng, ring)) return true;
        return false;
    }
    const S2CellId cell = S2CellId(S2LatLng::FromE7(p.lat_e7, p.lon_e7)).parent(kAdminCellLevel);
    std::vector<S2CellId> near{cell};
    cell.AppendAllNeighbors(kAdminCellLevel, &near);
    for (const S2CellId& c : near) {
        auto it = std::lower_bound(landmark_cells_.begin(), landmark_cells_.end(), c.id(),
                                   [](const CellItemPair& e, uint64_t id) { return e.cell_id < id; });
        for (; it != landmark_cells_.end() && it->cell_id == c.id(); ++it) {
            // A cell's flag holds only for a point inside that cell.
            if (c == cell && (it->item_id & INTERIOR_FLAG)) return true;
            if (f32_polygon_holds(lat, lng, landmarks_[it->item_id & ID_MASK])) return true;
        }
    }
    return false;
}

bool PlaceCover::holds(uint32_t id, PackedLocation p) const {
    const Rings& r = rings_of(id);
    bool inside = false;
    for (size_t k = 0; k < r.store.rings.size(); k++) {
        if (exact_ring_box_excludes(r.boxes[k], p)) continue;
        const RingSpan& span = r.store.rings[k];
        if (r.edges[k] ? r.edges[k]->contains(p) : exact_ring_contains(r.store.vertices.data() + span.begin, span.count, p))
            inside = !inside;
    }
    return inside;
}

template <class Fn>
void PlaceCover::areas_at(PackedLocation p, Fn fn) const {
    if (!cells_) {
        for (uint32_t id = 0; id < areas_.size(); id++) fn(id, false);
        return;
    }
    const uint64_t cell = S2CellId(S2LatLng::FromE7(p.lat_e7, p.lon_e7)).parent(kAdminCellLevel).id();
    auto it = std::lower_bound(cells_->begin(), cells_->end(), cell,
                               [](const CellItemPair& e, uint64_t c) { return e.cell_id < c; });
    for (; it != cells_->end() && it->cell_id == cell; ++it) {
        const uint32_t id = it->item_id & ID_MASK;
        if (id < areas_.size()) fn(id, (it->item_id & INTERIOR_FLAG) != 0);
    }
}

bool PlaceCover::names(PackedLocation p, const std::string& island) const {
    if (island.empty()) return false;
    // The finest polygon of each part of the line holding p.
    const Area* best[6] = {};
    areas_at(p, [&](uint32_t id, bool interior) {
        const Area& a = areas_[id];
        if (a.line == Line::None || a.rank == 0) return;
        const Area*& slot = best[static_cast<size_t>(a.line)];
        if (slot && slot->rank >= a.rank) return;
        if (interior || holds(id, p)) slot = &a;
    });
    const Area* country = best[static_cast<size_t>(Line::Country)];
    // The line shows nothing without a country.
    if (!country) return false;
    if (same_folded_name(island, fold_name(country->name))) return true;
    for (Line part : {Line::State, Line::Province, Line::Region, Line::County}) {
        const Area* a = best[static_cast<size_t>(part)];
        // A region of the country's name is left out (Address::label).
        if (!a || (part == Line::Region && a->name == country->name)) continue;
        return same_folded_name(island, fold_name(a->name));
    }
    return false;
}

std::string fold_name(const std::string& name) {
    std::string out;
    for (unsigned char c : name) {
        if (c >= 0x80) out.push_back(static_cast<char>(c));
        else if (std::isalnum(c)) out.push_back(static_cast<char>(std::tolower(c)));
    }
    return out;
}

bool same_folded_name(const std::string& a, const std::string& b) {
    if (a.empty() || b.empty()) return false;
    auto chars = [](const std::string& s) {
        size_t n = 0;
        for (unsigned char c : s) n += (c & 0xC0) != 0x80;
        return n;
    };
    const bool a_short = chars(a) <= chars(b);
    const std::string& shorter = a_short ? a : b;
    const std::string& longer = a_short ? b : a;
    return shorter == longer || (chars(shorter) >= kSameNameMinChars && longer.find(shorter) != std::string::npos);
}

bool PlaceCover::has_place(PackedLocation p, const std::string& island) const {
    // The admin polygons holding p that fill a field.
    std::vector<uint32_t> held;
    bool local = false, anchored = false;
    areas_at(p, [&](uint32_t id, bool interior) {
        const Area& a = areas_[id];
        if (!a.row || !(interior || holds(id, p))) return;
        held.push_back(id);
        local |= a.local;
        anchored |= a.anchors;
    });
    // Boundaries without a country, state or city give an empty answer.
    if (!anchored && !held.empty()) return false;
    if (local) return true;
    if (anchored && in_landmark(p)) return true;
    // A node whose fuzzy area holds p, inside each boundary holding p of a
    // rank that gates it.
    const double lat = p.lat(), lng = p.lon();
    const double reach_lng = node_reach_deg_ / std::max(std::cos(std::min(std::abs(lat) + node_reach_deg_, 89.0) * M_PI / 180), 1e-3);
    for (int a = int(std::floor(lat - node_reach_deg_)); a <= int(std::floor(lat + node_reach_deg_)); a++) {
        if (a < -90 || a > 89) continue;
        for (int g = int(std::floor(lng - reach_lng)); g <= int(std::floor(lng + reach_lng)); g++) {
            const int wrapped = ((g + 180) % 360 + 360) % 360;
            const uint32_t cell = static_cast<uint32_t>((a + 90) * 360 + wrapped);
            auto it = std::lower_bound(node_cells_.begin(), node_cells_.end(), std::make_pair(cell, uint32_t(0)));
            for (; it != node_cells_.end() && it->first == cell; ++it) {
                const Node& node = nodes_[it->second];
                const double lat0 = node.lat, lng0 = node.lng;
                const double dlat_m = std::abs((lat - lat0) * kMetresPerDegree);
                const double dlng_m = std::abs((lng - lng0) * kMetresPerDegree * std::cos(lat0 * M_PI / 180));
                if (dlat_m > node.half_m || dlng_m > node.half_m) continue;
                const PackedLocation at = point_e7(node.lat, node.lng);
                bool gated_in = true;
                for (uint32_t id : held)
                    if (gates_nodes(areas_[id].rank) && areas_[id].rank <= node.rank && !holds(id, at)) {
                        gated_in = false;
                        break;
                    }
                if (gated_in) return true;
            }
        }
    }
    return anchored && names(p, island);
}

std::unique_ptr<PlaceCover> mode_place_cover(const ParsedData& data, const std::string& mode,
                                            const IslandSelection& minimal_selection) {
    const bool minimal = mode == "admin-minimal";
    if (!minimal && mode != "admin") throw std::logic_error("no island preset mode " + mode);
    const ArcSet set = minimal ? ArcSet::Minimal : ArcSet::Full;
    const size_t n = data.admin_polygons.size();
    std::vector<PlaceCover::Area> areas(n);
    std::vector<uint8_t> in_minimal(n, 0);
    for (uint32_t id = 0; id < n; id++) {
        const AdminPolygon& p = data.admin_polygons[id];
        const bool live = p.ring_offset != NO_DATA && p.name_id != NO_DATA && id < data.admin_arcs.polygons.size();
        in_minimal[id] = live && data.admin_arcs.holds(id, ArcSet::Minimal);
        const bool in_mode = live && data.admin_arcs.holds(id, set);
        // A polygon of rank 25 answers only beside streets (area_result).
        if (!in_mode || p.rank_address == 0 || p.rank_address > kAddressAreaRankMax) continue;
        areas[id].rank = p.rank_address;
        areas[id].local = p.place_type_override ? is_local_place_type(p.place_type_override) : p.rank_address >= kLocalRankMin;
        areas[id].row = p.place_type_override ? true : p.rank_address >= kFieldRankMin;
        areas[id].anchors = anchors(p);
        areas[id].line = line_of(p);
        if (areas[id].line != PlaceCover::Line::None) {
            const char* name = data.get_string(p.name_id);
            areas[id].name = name ? name : "";
        }
    }
    std::vector<PlaceCover::Node> nodes;
    for (const PlaceNode& pn : data.place_nodes) {
        if (pn.place_type >= std::size(kFuzzyHalfSideM) || pn.name_id == NO_DATA) continue;
        bool shown = !(pn._pad1 & PLACE_FLAG_HIDDEN);
        if (minimal) {
            if (!admin_minimal_keeps_place(pn.place_type)) continue;
            // admin-minimal shows a node whose claimant it leaves out.
            if (!shown && (pn._pad1 & PLACE_FLAG_LABEL_OF) &&
                (pn.parent_poly_id >= n || !in_minimal[pn.parent_poly_id]))
                shown = true;
        }
        if (!shown || pn.rank_address == 0) continue;
        nodes.push_back({pn.lat, pn.lng, kFuzzyHalfSideM[pn.place_type], pn.rank_address});
    }
    // admin's are read beside a POI tier: the major tier's polygons, as the
    // simplified quality stores them (admin's islands go with simplified
    // boundaries), and their cells.
    std::vector<std::vector<NodeCoord>> landmarks;
    std::vector<CellItemPair> landmark_cells;
    if (!minimal) {
        std::vector<uint32_t> landmark_of(data.poi_records.size(), NO_DATA);
        const PoiTierSelection major = select_poi_tier(data.poi_records, data.poi_sidecar_blob, kMajorPoiTier);
        for (uint32_t i : major.indices) {
            if (!data.poi_sidecar_blob.empty() && gc::id_alloc::is_tombstone(data.poi_sidecar_blob[i])) continue;
            const PoiRecord r = poi_record_in_tier(data.poi_records[i], kMajorPoiTier,
                                                   data.poi_water_importance.empty() ? 0 : data.poi_water_importance[i]);
            const uint8_t importance = r.importance ? r.importance : category_base_importance(static_cast<PoiCategory>(r.category));
            const char* name = data.get_string(r.name_id);
            if (r.vertex_count < kMinClosedRing - 1 || !names_a_landmark(r.category) || !importance || !name || !*name) continue;
            // Its vertices as the tier's file gives them to the server.
            const auto [at, count] = data.poi_outline(i, false);
            std::vector<uint8_t> packed(plan_polygon(&data.poi_vertices[at], count).bytes);
            pack_polygon_at(packed.data(), &data.poi_vertices[at], count);
            landmark_of[i] = static_cast<uint32_t>(landmarks.size());
            landmarks.push_back(unpack_polygon(packed.data(), count));
        }
        // A record's cells are its simplified outline's where it has one.
        auto take = [&](const std::vector<CellItemPair>& cells, bool simplified) {
            for (const CellItemPair& e : cells) {
                const uint32_t i = e.item_id & ID_MASK;
                if (i < landmark_of.size() && landmark_of[i] != NO_DATA &&
                    (data.poi_simplified_count(i) != 0) == simplified)
                    landmark_cells.push_back({e.cell_id, landmark_of[i] | (e.item_id & INTERIOR_FLAG)});
            }
        };
        take(data.sorted_poi_cells, false);
        take(data.sorted_poi_simplified_cells, true);
        std::sort(landmark_cells.begin(), landmark_cells.end(), cell_item_less);
    }
    const auto* cells = minimal ? &minimal_selection.cells : &data.admin_index_cells;
    const auto* blocks = &data.admin_arcs;
    const auto* arcs = minimal ? &minimal_selection.arcs : &blocks->tiers[tier_of("quality/simplified")];
    return std::make_unique<PlaceCover>(std::move(areas), cells, [blocks, arcs, set](uint32_t id, AdminExactRings& store) {
        append_rings(blocks->polygons.at(id), blocks->set(set), *arcs, store);
    }, std::move(nodes), std::move(landmarks), std::move(landmark_cells));
}

std::vector<uint32_t> server_ranks(const std::vector<water::Object>& objects) {
    std::vector<uint32_t> order(objects.size());
    std::iota(order.begin(), order.end(), 0u);
    auto area = [&](uint32_t o) { return static_cast<float>(objects[o].area_deg2); };
    std::stable_sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) {
        if (area(a) != area(b)) return area(a) < area(b);
        if (objects[a].tags.name != objects[b].tags.name) return objects[a].tags.name < objects[b].tags.name;
        return objects[a].tags.code < objects[b].tags.code;
    });
    std::vector<uint32_t> rank(objects.size());
    for (uint32_t k = 0; k < order.size(); k++) rank[order[k]] = k;
    return rank;
}

IslandAnswers::IslandAnswers(const AdminExactRings& islands, const std::vector<uint32_t>& object_of,
                             const std::vector<uint32_t>& object_rank)
    : islands_(islands) {
    rank_.resize(islands.polygons.size());
    for (uint32_t p = 0; p < islands.polygons.size(); p++) {
        rank_[p] = object_rank[object_of[p]];
        const RingSpan* rings = islands.rings_of(p);
        for (uint32_t r = 0; r < islands.polygons[p].ring_count; r++) {
            const PackedLocation* v = islands.vertices.data() + rings[r].begin;
            if (r == 0) for_box_cells(exact_ring_box(v, rings[r].count), [&](uint32_t cell) { cells_.emplace_back(cell, p); });
        }
    }
    for (const RingSpan& span : islands.rings) {
        const PackedLocation* v = islands.vertices.data() + span.begin;
        boxes_.push_back(exact_ring_box(v, span.count));
        edges_.push_back(span.count >= kIndexedRingVertices ? std::make_unique<ExactRingEdgeIndex>(v, span.count) : nullptr);
    }
    std::sort(cells_.begin(), cells_.end());
}

IslandAnswers::~IslandAnswers() = default;

bool IslandAnswers::before(uint32_t p, PackedLocation s) const {
    const uint32_t cell = cell_of(s);
    for (auto it = std::lower_bound(cells_.begin(), cells_.end(), std::make_pair(cell, uint32_t(0)));
         it != cells_.end() && it->first == cell; ++it) {
        const uint32_t q = it->second;
        if (rank_[q] >= rank_[p]) continue;
        bool inside = false;
        const uint32_t first = islands_.polygons[q].first_ring;
        for (uint32_t r = first; r < first + islands_.polygons[q].ring_count; r++) {
            if (exact_ring_box_excludes(boxes_[r], s)) continue;
            const RingSpan& span = islands_.rings[r];
            if (edges_[r] ? edges_[r]->contains(s) : exact_ring_contains(islands_.vertices.data() + span.begin, span.count, s))
                inside = !inside;
        }
        if (inside) return true;
    }
    return false;
}

}  // namespace land
