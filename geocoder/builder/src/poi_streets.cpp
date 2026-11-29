#include "poi_streets.h"

#include "admin_links.h"
#include "cell_index.h"
#include "everything.h"
#include "geometry.h"
#include "line_middle.h"

#include <boost/geometry.hpp>
#include <boost/geometry/index/rtree.hpp>
#include <fstream>

namespace {
namespace bg = boost::geometry;
namespace spatial = bg::index;
using Point = bg::model::d2::point_xy<double>;
using Box = bg::model::box<Point>;
using Entry = std::pair<Box, uint32_t>;
using Tree = spatial::rtree<Entry, spatial::quadratic<POI_ROAD_TREE_FANOUT>>;

Box rectangle(const StreetBox& b) { return {{b.lng_lo, b.lat_lo}, {b.lng_hi, b.lat_hi}}; }

struct Address {
    std::string street, place;
    explicit Address(std::string_view text) {
        const auto sep = text.find(TAG_KEY_SEP);
        street = text.substr(0, sep);
        if (sep != text.npos) place = text.substr(sep + 1);
    }
};

std::string name_key(const std::string& name) {
    // Keep distinct names in scripts the builder's Latin fold cannot represent.
    auto key = normalise_for_matching(name.c_str());
    return key.empty() ? name : key;
}

struct NamedPlace {
    uint32_t slot;
    bool area;
};

class PoiRoads {
public:
    PoiRoads(const ParsedData& data, const EverythingLayer* layer, unsigned threads) : data_(data), countries_(border_country_rings(data, threads)) {
        auto request = [&](std::string_view text) {
            Address a(text);
            if (!a.street.empty()) names_.try_emplace(name_key(a.street));
            if (!a.place.empty()) places_.try_emplace(name_key(a.place));
        };
        for (const auto& entry : data.search_tags->stores[size_t(tag_bundles::Use::PoiStreet)].entries()) request(entry.bundle);
        if (layer) {
            for (uint32_t i = 0; i < layer->street_addresses.size(); ++i) request(layer->street_addresses.get(i));
        }
        boxes_.resize(data_.ways.size());
        std::vector<uint16_t> country(boxes_.size());
        parallel_for(boxes_.size(), [&](size_t begin, size_t end, unsigned) {
            for (size_t i = begin; i < end; ++i) {
                const auto& w = data_.ways[i];
                if (!w.node_count) continue;
                const auto* line = &data_.street_nodes[w.node_offset];
                boxes_[i] = rectangle(street_box(line, w.node_count));
                auto centre = line_middle(line, w.node_count);
                country[i] = country_code_at_point(data_, countries_, centre.lat(), centre.lon());
            }
        }, threads);
        std::unordered_map<uint16_t, std::vector<Entry>> entries;
        const auto& pool = data_.string_pool.data();
        for (uint32_t i = 0; i < boxes_.size(); ++i) {
            const auto& w = data_.ways[i];
            if (!w.node_count || w.name_id == NO_DATA) continue;
            auto cc = country[i];
            entries[cc].emplace_back(boxes_[i], i);
            auto add = [&](std::string_view name) {
                for (size_t pos = 0; pos < name.size();) {
                    const size_t end = name.find(';', pos);
                    auto it = names_.find(name_key(std::string(name.substr(pos, end - pos))));
                    if (it != names_.end()) it->second.push_back(i);
                    if (end == name.npos) break;
                    pos = end + 1;
                }
            };
            add(pool.data() + w.name_id);
            const auto native = data_.way_orig_name_ids[i];
            if (native != NO_DATA && native != w.name_id) add(pool.data() + native);
            auto aliases = data.search_tags->get(tag_bundles::Use::RoadAliases, way_boundary_id(data_.way_osm_ids[i]));
            for (auto [k, v] : tag_bundles::pairs_of(aliases)) add(v);
            max_height_ = std::max(max_height_, north(i) - boxes_[i].min_corner().y());
        }
        for (auto& [cc, rows] : entries) {
            trees_.try_emplace(cc, rows.begin(), rows.end());
            free_storage(rows);
        }
        auto place_names = [&](uint32_t slot, bool area, uint32_t name, uint64_t id, uint8_t rank) {
            if (places_.empty() || name == NO_DATA || rank < POI_PLACE_MIN_RANK || rank > POI_PLACE_MAX_RANK) return;
            auto add = [&](std::string_view value) {
                auto it = places_.find(name_key(std::string(value)));
                if (it != places_.end()) it->second.push_back({slot, area});
            };
            add(pool.data() + name);
            for (auto [k, v] : tag_bundles::pairs_of(data.search_tags->get(tag_bundles::Use::Core, id))) add(v);
        };
        for (uint32_t i = 0; i < data.place_nodes.size(); ++i) {
            const auto& node = data.place_nodes[i];
            if (!place_node_hidden(node)) place_names(i, false, node.name_id, data.place_osm_ids[i], node.rank_address);
        }
        for (uint32_t i = 0; i < data.admin_polygons.size(); ++i) {
            const auto& area = data.admin_polygons[i];
            place_names(i, true, area.name_id, data.admin_osm_ids[i], area.rank_address);
        }
        road_country_ = std::move(country);
        for (auto& entry : names_) {
            auto& ways = entry.second;
            std::sort(ways.begin(), ways.end(), [&](auto a, auto b) { return north(a) < north(b); });
        }
    }

    uint32_t parent(const PoiStreetRequest& request, std::string_view address) const {
        const auto& b = request.box;
        auto cc = country_code_at_point(data_, countries_, (double(b.lat_lo) + b.lat_hi) / 2,
                                        (double(b.lng_lo) + b.lng_hi) / 2);
        const Box box = rectangle(b);
        uint32_t best = NO_DATA;
        double limit = POI_NAMED_ROAD_DEGREES;
        auto consider = [&](uint32_t i) {
            if (road_country_[i] != cc || bg::distance(boxes_[i], box) > limit) return;
            const auto& w = data_.ways[i];
            double distance = INFINITY;
            const auto* nodes = &data_.street_nodes[w.node_offset];
            for (uint16_t j = 1; j < w.node_count; ++j) {
                bg::model::segment<Point> edge{{nodes[j-1].lng, nodes[j-1].lat}, {nodes[j].lng, nodes[j].lat}};
                distance = std::min(distance, bg::distance(edge, box));
                if (!distance) break;
            }
            if (distance < limit || (distance == limit && (best == NO_DATA || data_.way_osm_ids[i] < data_.way_osm_ids[best]))) {
                best = i;
                limit = distance;
            }
        };
        const Address a(address);
        if (!a.street.empty()) {
            auto it = names_.find(name_key(a.street));
            if (it != names_.end()) {
                const auto& ways = it->second;
                const auto first = std::lower_bound(ways.begin(), ways.end(), b.lat_lo - limit,
                    [&](uint32_t i, double south) { return north(i) < south; });
                for (auto w = first; w != ways.end() && north(*w) <= b.lat_hi + limit + max_height_; ++w) consider(*w);
                if (best != NO_DATA) return best;
            }
        }
        if (!a.place.empty()) {
            auto found = places_.find(name_key(a.place));
            if (found != places_.end()) {
                for (const auto& p : found->second)
                    if (place_near(p, box, cc)) return NO_DATA;
            }
        }
        if (request.node) {
            auto it = std::lower_bound(data_.poi_member_ways.begin(), data_.poi_member_ways.end(),
                                       std::make_pair(request.node, uint32_t(0)));
            if (it != data_.poi_member_ways.end() && it->first == request.node) return it->second;
        }
        if ((a.street.empty() && !a.place.empty()) ||
            (double(b.lat_hi) - b.lat_lo) * (double(b.lng_hi) - b.lng_lo) >= POI_MAX_ROAD_AREA_DEG2) return NO_DATA;
        const auto it = trees_.find(cc);
        if (it == trees_.end()) return NO_DATA;
        limit = POI_NEAREST_ROAD_DEGREES;
        const auto& tree = it->second;
        for (auto way = tree.qbegin(spatial::nearest(box, tree.size())); way != tree.qend(); ++way) {
            if (bg::distance(way->first, box) > limit) break;
            consider(way->second);
        }
        return limit < POI_NEAREST_ROAD_DEGREES ? best : NO_DATA;
    }
private:
    bool place_near(const NamedPlace& place, const Box& box, uint16_t cc) const {
        if (!place.area) {
            const auto& n = data_.place_nodes[place.slot];
            return bg::distance(Point(n.lng, n.lat), box) <= POI_NAMED_ROAD_DEGREES &&
                   country_code_at_point(data_, countries_, n.lat, n.lng) == cc;
        }
        const auto& all = data_.admin_exact_rings;
        const auto shape = all.polygons[place.slot];
        if (!shape.ring_count) return false;
        const auto* rings = all.rings_of(place.slot);
        const auto centre = exact_polygon_centroid(all.vertices.data(), rings, shape.ring_count);
        if (country_code_at_point(data_, countries_, centre.first, centre.second) != cc) return false;
        if (countries_.contains(place.slot, point_e7(box.min_corner().y(), box.min_corner().x()))) return true;
        for (uint32_t r = 0; r < shape.ring_count; ++r) {
            const auto* nodes = all.vertices.data() + rings[r].begin;
            for (uint32_t j = 1; j < rings[r].count; ++j) {
                bg::model::segment<Point> edge{{nodes[j-1].lon(), nodes[j-1].lat()}, {nodes[j].lon(), nodes[j].lat()}};
                if (bg::distance(edge, box) <= POI_NAMED_ROAD_DEGREES) return true;
            }
        }
        return false;
    }

    double max_height_ = 0;
    std::unordered_map<std::string, std::vector<NamedPlace>> places_;
    double north(uint32_t i) const { return boxes_[i].max_corner().y(); }
    const ParsedData& data_;
    AdminRings countries_;
    std::vector<Box> boxes_;
    std::vector<uint16_t> road_country_;
    std::unordered_map<uint16_t, Tree> trees_;
    std::unordered_map<std::string, std::vector<uint32_t>> names_;
};
}

void file_poi_streets(ParsedData& data, EverythingLayer* layer, unsigned threads) {
    if (data.ways.empty() || (data.poi_records.empty() && !layer)) return;
    // Several extracts can repeat a member. Choose by stable way id for a node on two roads.
    auto& members = data.poi_member_ways;
    std::sort(members.begin(), members.end(), [&](auto a, auto b) {
        auto id = [&](uint32_t w) { return w == NO_DATA ? INT64_MAX : data.way_osm_ids[w]; };
        return a.first != b.first ? a.first < b.first : id(a.second) < id(b.second);
    });
    members.erase(std::unique(members.begin(), members.end(), [](auto a, auto b) { return a.first == b.first; }), members.end());
    PoiRoads roads(data, layer, threads);
    parallel_for_dynamic(data.poi_records.size(), POI_FILING_BATCH, [&](size_t b, size_t e, unsigned) {
        for (size_t i = b; i < e; ++i) {
            auto& p = data.poi_records[i];
            if (!needs_poi_street(p)) continue;
            const auto id = data.poi_osm_ids[i];
            const auto box = poi_box(p, p.vertex_count ? &data.poi_vertices[p.vertex_offset] : nullptr);
            const auto node = id >> 56 == uint64_t(gc::id_alloc::ObjectType::OSM_NODE) ? int64_t(id & OSM_ID_MASK) : 0;
            const auto w = roads.parent({box, node, 0, 0}, data.search_tags->get(tag_bundles::Use::PoiStreet, id));
            p.parent_street_id = w == NO_DATA ? NO_DATA : data.ways[w].name_id;
        }
    }, threads);
    if (layer) {
        std::ifstream requests(layer->scratch.path() + "/street-requests", std::ios::binary);
        std::ofstream results(layer->scratch.path() + "/street-results", std::ios::binary);
        if (!requests || !results) throw std::runtime_error("cannot open staged POI streets");
        std::vector<PoiStreetRequest> batch(POI_FILING_CHUNK);
        std::vector<uint32_t> ways(batch.size());
        while (requests.read(reinterpret_cast<char*>(batch.data()), batch.size() * sizeof(batch[0])) || requests.gcount()) {
            if (requests.gcount() % sizeof(batch[0])) throw std::runtime_error("partial staged POI street request");
            const size_t count = requests.gcount() / sizeof(batch[0]);
            parallel_for_dynamic(count, POI_FILING_BATCH, [&](size_t begin, size_t end, unsigned) {
                for (size_t i = begin; i < end; ++i) {
                    const auto& r = batch[i];
                    auto address = r.address == NO_DATA ? "" : layer->street_addresses.get(r.address);
                    ways[i] = roads.parent(r, address);
                }
            }, threads);
            for (size_t i = 0; i < count; ++i) {
                if (ways[i] == NO_DATA) continue;
                const uint32_t pair[] = {batch[i].slot, ways[i]};
                results.write(reinterpret_cast<const char*>(pair), sizeof(pair));
            }
        }
        if (!requests.eof() || !results.flush()) throw std::runtime_error("cannot file staged POI streets");
        data.everything_street_names.reserve(data.ways.size());
        for (const auto& way : data.ways) data.everything_street_names.push_back(way.name_id);
    }
    free_storage(members);
}
