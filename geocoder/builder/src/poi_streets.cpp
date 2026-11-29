#include "poi_streets.h"

#include "admin_links.h"
#include "cell_index.h"
#include "everything.h"
#include "geometry.h"
#include "line_middle.h"

#include <fstream>

namespace {
double box_distance2(const StreetBox& a, const StreetBox& b) {
    const double dy = std::max({0.0, double(a.lat_lo) - b.lat_hi, double(b.lat_lo) - a.lat_hi});
    const double dx = std::max({0.0, double(a.lng_lo) - b.lng_hi, double(b.lng_lo) - a.lng_hi});
    return dx * dx + dy * dy;
}

struct Point { double lat, lng; };

double point_distance2(Point p, const StreetBox& b) {
    const double dy = std::max({0.0, b.lat_lo - p.lat, p.lat - b.lat_hi});
    const double dx = std::max({0.0, b.lng_lo - p.lng, p.lng - b.lng_hi});
    return dx * dx + dy * dy;
}

double segment_distance2(Point a, Point b, const StreetBox& box) {
    const double dy = b.lat - a.lat, dx = b.lng - a.lng;
    const double length2 = dy * dy + dx * dx;
    if (length2 == 0) return point_distance2(a, box);
    auto corner_distance2 = [&](double lat, double lng) {
        const double t = std::clamp(((lat - a.lat) * dy + (lng - a.lng) * dx) / length2, 0.0, 1.0);
        const double y = (lat - a.lat) - t * dy, x = (lng - a.lng) - t * dx;
        return x * x + y * y;
    };
    if (box.lat_lo == box.lat_hi && box.lng_lo == box.lng_hi) return corner_distance2(box.lat_lo, box.lng_lo);
    double first = 0, last = 1;
    auto clip = [&](double from, double delta, double lo, double hi) {
        if (!delta) return from >= lo && from <= hi;
        double a = (lo - from) / delta, b = (hi - from) / delta;
        if (a > b) std::swap(a, b);
        first = std::max(first, a);
        last = std::min(last, b);
        return first <= last;
    };
    if (clip(a.lat, dy, box.lat_lo, box.lat_hi) && clip(a.lng, dx, box.lng_lo, box.lng_hi)) return 0;
    return std::min({point_distance2(a, box), point_distance2(b, box),
                     corner_distance2(box.lat_lo, box.lng_lo), corner_distance2(box.lat_lo, box.lng_hi),
                     corner_distance2(box.lat_hi, box.lng_lo), corner_distance2(box.lat_hi, box.lng_hi)});
}

StreetBox union_boxes(const StreetBox& a, const StreetBox& b) {
    return {std::min(a.lat_lo, b.lat_lo), std::max(a.lat_hi, b.lat_hi),
            std::min(a.lng_lo, b.lng_lo), std::max(a.lng_hi, b.lng_hi)};
}

struct TileBounds {
    int south, north, west, east;
};
TileBounds tiles(const StreetBox& b, double reach = 0) {
    auto tile = [](double v) { return int(std::floor(v / POI_NEAREST_ROAD_DEGREES)); };
    return {tile(b.lat_lo - reach), tile(b.lat_hi + reach), tile(b.lng_lo - reach), tile(b.lng_hi + reach)};
}
uint32_t tile_key(int lat, int lng) { return uint32_t(uint16_t(lat)) << 16 | uint16_t(lng); }

struct Bucket {
    uint32_t start, end, tree = NO_DATA;
};

class CountryRoads {
public:
    void build(std::vector<uint64_t>&& tiles, const std::vector<StreetBox>& boxes) {
        std::sort(tiles.begin(), tiles.end());
        ways_.resize(tiles.size());
        for (size_t start = 0; start < tiles.size();) {
            const uint32_t key = tiles[start] >> 32;
            size_t end = start;
            do {
                ways_[end] = uint32_t(tiles[end]);
                ++end;
            } while (end < tiles.size() && tiles[end] >> 32 == key);
            Bucket bucket{uint32_t(start), uint32_t(end)};
            if (end - start > POI_ROAD_TREE_FANOUT) bucket.tree = make_tree(bucket.start, bucket.end, boxes);
            buckets_.emplace(key, bucket);
            start = end;
        }
        std::vector<uint64_t>().swap(tiles);
    }

    template<class Consider>
    void nearest(const StreetBox& box, double& distance2, Consider consider) const {
        const auto range = tiles(box, POI_NEAREST_ROAD_DEGREES);
        const auto origin = tiles(box);
        visit_bucket(tile_key(origin.south, origin.west), box, distance2, consider);
        for (int y = range.south; y <= range.north; ++y) {
            for (int x = range.west; x <= range.east; ++x) {
                if (y == origin.south && x == origin.west) continue;
                const double scale = POI_NEAREST_ROAD_DEGREES;
                const double dy = std::max({0.0, y * scale - box.lat_hi, box.lat_lo - (y + 1) * scale});
                const double dx = std::max({0.0, x * scale - box.lng_hi, box.lng_lo - (x + 1) * scale});
                if (dx * dx + dy * dy <= distance2) visit_bucket(tile_key(y, x), box, distance2, consider);
            }
        }
        visit_bucket(POI_ROAD_WIDE_BUCKET, box, distance2, consider);
    }

private:
    struct Branch {
        StreetBox box;
        uint32_t first, last;
        bool leaf;
    };
    uint32_t make_tree(uint32_t begin, uint32_t end, const std::vector<StreetBox>& boxes) {
        auto bounds = boxes[ways_[begin]];
        for (uint32_t i = begin + 1; i < end; ++i) bounds = union_boxes(bounds, boxes[ways_[i]]);
        const auto node = uint32_t(tree_.size());
        tree_.push_back({bounds, begin, end, true});
        if (end - begin <= POI_ROAD_TREE_FANOUT) return node;
        const auto mid = begin + (end - begin) / 2;
        const bool latitude = bounds.lat_hi - bounds.lat_lo > bounds.lng_hi - bounds.lng_lo;
        std::nth_element(ways_.begin() + begin, ways_.begin() + mid, ways_.begin() + end, [&](auto a, auto b) {
            const auto& x = boxes[a];
            const auto& y = boxes[b];
            return latitude ? x.lat_lo + x.lat_hi < y.lat_lo + y.lat_hi : x.lng_lo + x.lng_hi < y.lng_lo + y.lng_hi;
        });
        const auto left = make_tree(begin, mid, boxes), right = make_tree(mid, end, boxes);
        tree_[node] = {bounds, left, right, false};
        return node;
    }

    template<class Consider>
    void visit_branch(uint32_t node, const StreetBox& box, double bound, double& limit, const Consider& consider) const {
        if (bound > limit) return;
        const auto& b = tree_[node];
        if (b.leaf) {
            for (uint32_t i = b.first; i < b.last; ++i) consider(ways_[i]);
            return;
        }
        double a = box_distance2(tree_[b.first].box, box), z = box_distance2(tree_[b.last].box, box);
        if (a <= z) {
            visit_branch(b.first, box, a, limit, consider);
            visit_branch(b.last, box, z, limit, consider);
        } else {
            visit_branch(b.last, box, z, limit, consider);
            visit_branch(b.first, box, a, limit, consider);
        }
    }

    template<class Consider>
    void visit_bucket(uint32_t key, const StreetBox& box, double& limit, const Consider& consider) const {
        const auto it = buckets_.find(key);
        if (it == buckets_.end()) return;
        const auto& b = it->second;
        if (b.tree == NO_DATA) {
            for (uint32_t i = b.start; i < b.end; ++i) consider(ways_[i]);
        } else {
            visit_branch(b.tree, box, box_distance2(tree_[b.tree].box, box), limit, consider);
        }
    }

    std::vector<uint32_t> ways_;
    std::vector<Branch> tree_;
    std::unordered_map<uint32_t, Bucket> buckets_;
};

void add_tiles(std::vector<uint64_t>& out, const StreetBox& box, uint32_t id) {
    const auto r = tiles(box);
    if ((r.north - r.south + 1) * (r.east - r.west + 1) > POI_ROAD_MAX_TILES) {
        out.push_back(uint64_t(POI_ROAD_WIDE_BUCKET) << 32 | id);
        return;
    }
    for (int y = r.south; y <= r.north; ++y)
        for (int x = r.west; x <= r.east; ++x) out.push_back(uint64_t(tile_key(y, x)) << 32 | id);
}

void name_key(std::string_view name, std::string& key) {
    thread_local std::string input;
    input = name;
    normalise_for_matching_into(input.c_str(), key);
    if (key.empty()) key = name;
}

struct Address {
    std::string street, place;
    explicit Address(std::string_view text = {}) {
        if (text.empty()) return;
        const auto sep = text.find(TAG_KEY_SEP);
        name_key(text.substr(0, sep), street);
        if (sep != text.npos) name_key(text.substr(sep + 1), place);
    }
};

struct NamedPlace {
    uint32_t slot;
    uint16_t country;
    bool area;
    StreetBox bounds;
};

class PoiRoads {
public:
    PoiRoads(const ParsedData& data, const EverythingLayer* layer, unsigned threads)
        : data_(data), countries_(border_country_rings(data, threads)) {
        const auto& tagged = data.search_tags->stores[size_t(tag_bundles::Use::PoiStreet)].entries();
        tagged_.resize(tagged.size());
        staged_.resize(layer ? layer->street_addresses.size() : 0);
        parallel_for(tagged_.size() + staged_.size(), [&](size_t begin, size_t end, unsigned) {
            for (size_t i = begin; i < end; ++i) {
                if (i < tagged_.size()) tagged_[i] = Address(tagged[i].bundle);
                else staged_[i - tagged_.size()] = Address(layer->street_addresses.get(i - tagged_.size()));
            }
        }, threads);

        auto street_index = [&](const Address& a) {
            if (!a.street.empty()) names_.try_emplace(a.street, uint32_t(names_.size()));
            if (!a.place.empty()) places_.try_emplace(a.place);
        };
        for (const auto& a : tagged_) street_index(a);
        for (const auto& a : staged_) street_index(a);

        using TilesByCountry = std::unordered_map<uint16_t, std::vector<uint64_t>>;
        struct RoadsPart {
            TilesByCountry countries;
            std::vector<std::pair<uint32_t, uint32_t>> names;
            float max_height = 0;
        };
        std::vector<RoadsPart> parts(threads);
        boxes_.resize(data_.ways.size());
        road_country_.resize(boxes_.size());
        const auto& pool = data_.string_pool.data();
        parallel_for(boxes_.size(), [&](size_t begin, size_t end, unsigned thread) {
            auto& part = parts[thread];
            std::string key;
            for (uint32_t i = begin; i < end; ++i) {
                const auto& w = data_.ways[i];
                if (!w.node_count || w.name_id == NO_DATA) continue;
                const auto* line = &data_.street_nodes[w.node_offset];
                const auto box = street_box(line, w.node_count);
                boxes_[i] = box;
                const auto centre = line_middle(line, w.node_count);
                const auto cc = country_code_at_point(data_, countries_, centre.lat(), centre.lon());
                road_country_[i] = cc;
                add_tiles(part.countries[cc], box, i);
                part.max_height = std::max(part.max_height, box.lat_hi - box.lat_lo);
                if (names_.empty()) continue;
                auto add = [&](std::string_view name) {
                    for (size_t pos = 0; pos < name.size();) {
                        const auto end = name.find(';', pos);
                        name_key(name.substr(pos, end - pos), key);
                        if (auto entry = names_.find(key); entry != names_.end()) part.names.emplace_back(entry->second, i);
                        if (end == name.npos) break;
                        pos = end + 1;
                    }
                };
                add(pool.data() + w.name_id);
                const auto native = data_.way_orig_name_ids[i];
                if (native != NO_DATA && native != w.name_id) add(pool.data() + native);
                auto aliases = data.search_tags->get(tag_bundles::Use::RoadAliases, way_boundary_id(data_.way_osm_ids[i]));
                for (auto [k, v] : tag_bundles::pairs_of(aliases)) add(v);
            }
        }, threads);
        std::unordered_map<uint16_t, std::vector<std::vector<uint64_t>*>> tiles;
        name_ways_.resize(names_.size());
        for (auto& part : parts) {
            for (auto& [cc, rows] : part.countries) tiles[cc].push_back(&rows);
            for (auto [name, way] : part.names) name_ways_[name].push_back(way);
            max_height_ = std::max(max_height_, part.max_height);
            free_storage(part.names);
        }
        std::vector<std::pair<CountryRoads*, std::vector<std::vector<uint64_t>*>*>> work;
        for (auto& [cc, rows] : tiles) work.emplace_back(&roads_[cc], &rows);
        parallel_for_dynamic(work.size() + name_ways_.size(), 1, [&](size_t begin, size_t end, unsigned) {
            for (size_t i = begin; i < end; ++i) {
                if (i < work.size()) {
                    auto [index, lists] = work[i];
                    size_t size = 0;
                    for (const auto* list : *lists) size += list->size();
                    std::vector<uint64_t> merged;
                    merged.reserve(size);
                    for (auto* list : *lists) {
                        merged.insert(merged.end(), list->begin(), list->end());
                        free_storage(*list);
                    }
                    index->build(std::move(merged), boxes_);
                } else {
                    auto& ways = name_ways_[i - work.size()];
                    std::sort(ways.begin(), ways.end(), [&](uint32_t a, uint32_t b) {
                        return std::tie(road_country_[a], boxes_[a].lat_hi, a) <
                               std::tie(road_country_[b], boxes_[b].lat_hi, b);
                    });
                    ways.erase(std::unique(ways.begin(), ways.end()), ways.end());
                }
            }
        }, threads);
        if (!places_.empty()) collect_places(threads);
    }

    const Address& address(uint64_t packed) const {
        const auto& tags = data_.search_tags->stores[size_t(tag_bundles::Use::PoiStreet)].entries();
        const auto id = tag_bundles::key_of(packed);
        auto it = std::lower_bound(tags.begin(), tags.end(), id, [](const auto& entry, auto id) { return entry.key < id; });
        static const Address empty;
        return it == tags.end() || it->key != id ? empty : tagged_[it - tags.begin()];
    }

    const Address& staged_address(uint32_t id) const {
        static const Address empty;
        return id == NO_DATA ? empty : staged_[id];
    }

    uint32_t parent(const PoiStreetRequest& request, const Address& address) const {
        const auto& b = request.box;
        auto cc = country_code_at_point(data_, countries_, (double(b.lat_lo) + b.lat_hi) / 2,
                                        (double(b.lng_lo) + b.lng_hi) / 2);
        uint32_t best = NO_DATA;
        double limit = POI_NAMED_ROAD_DEGREES * POI_NAMED_ROAD_DEGREES;
        auto consider = [&](uint32_t i) {
            if (box_distance2(boxes_[i], b) > limit) return;
            const auto& w = data_.ways[i];
            double distance = INFINITY;
            const auto* nodes = &data_.street_nodes[w.node_offset];
            for (uint16_t j = 1; j < w.node_count; ++j) {
                distance = std::min(distance, segment_distance2({nodes[j-1].lat, nodes[j-1].lng},
                                                               {nodes[j].lat, nodes[j].lng}, b));
                if (!distance) break;
            }
            if (distance < limit || (distance == limit && (best == NO_DATA || data_.way_osm_ids[i] < data_.way_osm_ids[best]))) {
                best = i;
                limit = distance;
            }
        };
        // associatedStreet relations are not imported for POI filing.
        // Match names by geometry distance. Nominatim orders the street and
        // place name lookups on search_name.centroid.
        if (auto it = names_.find(address.street); it != names_.end()) {
            const auto& ways = name_ways_[it->second];
            const auto first = std::lower_bound(ways.begin(), ways.end(), std::pair(cc, b.lat_lo - POI_NAMED_ROAD_DEGREES),
                [&](uint32_t i, auto key) { return std::pair(road_country_[i], double(boxes_[i].lat_hi)) < key; });
            for (auto w = first; w != ways.end() && road_country_[*w] == cc &&
                 boxes_[*w].lat_hi <= b.lat_hi + POI_NAMED_ROAD_DEGREES + max_height_; ++w) consider(*w);
            if (best != NO_DATA) return best;
        }
        if (auto found = places_.find(address.place); found != places_.end()) {
            for (const auto& p : found->second)
                if (place_near(p, b, cc)) return NO_DATA;
        }
        if (request.node) {
            auto it = std::lower_bound(data_.poi_member_ways.begin(), data_.poi_member_ways.end(),
                                       std::make_pair(request.node, uint32_t(0)));
            if (it != data_.poi_member_ways.end() && it->first == request.node) return it->second;
        }
        if ((address.street.empty() && !address.place.empty()) ||
            (double(b.lat_hi) - b.lat_lo) * (double(b.lng_hi) - b.lng_lo) >= POI_MAX_ROAD_AREA_DEG2) return NO_DATA;
        const auto it = roads_.find(cc);
        if (it == roads_.end()) return NO_DATA;
        const double reach2 = POI_NEAREST_ROAD_DEGREES * POI_NEAREST_ROAD_DEGREES;
        limit = reach2;
        it->second.nearest(b, limit, consider);
        return limit < reach2 ? best : NO_DATA;
    }

private:
    void collect_places(unsigned threads) {
        std::vector<std::vector<std::pair<const std::string*, NamedPlace>>> parts(threads);
        const auto& all = data_.admin_exact_rings;
        const auto& pool = data_.string_pool.data();
        const size_t nodes = data_.place_nodes.size();
        parallel_for(nodes + data_.admin_polygons.size(), [&](size_t begin, size_t end, unsigned t) {
            std::string key;
            std::vector<const std::string*> names;
            for (size_t i = begin; i < end; ++i) {
                const bool area = i >= nodes;
                const uint32_t slot = area ? i - nodes : i;
                const auto rank = area ? data_.admin_polygons[slot].rank_address : data_.place_nodes[slot].rank_address;
                const auto name = area ? data_.admin_polygons[slot].name_id : data_.place_nodes[slot].name_id;
                if (name == NO_DATA || rank < POI_PLACE_MIN_RANK || rank > POI_PLACE_MAX_RANK ||
                    (!area && place_node_hidden(data_.place_nodes[slot]))) continue;
                names.clear();
                auto add = [&](std::string_view name) {
                    name_key(name, key);
                    if (auto entry = places_.find(key); entry != places_.end()) names.push_back(&entry->first);
                };
                const auto id = area ? data_.admin_osm_ids[slot] : data_.place_osm_ids[slot];
                add(pool.data() + name);
                for (auto [k, v] : tag_bundles::pairs_of(data_.search_tags->get(tag_bundles::Use::Core, id))) add(v);
                if (names.empty()) continue;
                LatLng centre;
                StreetBox box;
                if (area) {
                    const auto count = all.polygons[slot].ring_count;
                    if (!count) continue;
                    const auto* rings = all.rings_of(slot);
                    centre = exact_polygon_centroid(all.vertices.data(), rings, count);
                    box = {90, -90, 180, -180};
                    for (uint32_t r = 0; r < count; ++r) {
                        const auto* points = all.vertices.data() + rings[r].begin;
                        auto bounds = exact_ring_box(points, rings[r].count);
                        box = union_boxes(box, {float(PackedLocation{bounds.lat_lo, 0}.lat()),
                                                float(PackedLocation{bounds.lat_hi, 0}.lat()),
                                                float(PackedLocation{0, bounds.lng_lo}.lon()),
                                                float(PackedLocation{0, bounds.lng_hi}.lon())});
                    }
                } else {
                    const auto& n = data_.place_nodes[slot];
                    centre = {n.lat, n.lng};
                    box = {n.lat, n.lat, n.lng, n.lng};
                }
                auto cc = country_code_at_point(data_, countries_, centre.first, centre.second);
                for (const auto* name : names) parts[t].emplace_back(name, NamedPlace{slot, cc, area, box});
            }
        }, threads);
        for (const auto& part : parts)
            for (const auto& [name, place] : part) places_.at(*name).push_back(place);
    }

    bool place_near(const NamedPlace& place, const StreetBox& box, uint16_t cc) const {
        constexpr double reach2 = POI_NAMED_ROAD_DEGREES * POI_NAMED_ROAD_DEGREES;
        if (place.country != cc || box_distance2(place.bounds, box) > reach2) return false;
        if (!place.area) return true;
        // A box entirely in the area needs no boundary distance. Its SW
        // corner is sufficient here because an edge crossing also qualifies.
        if (countries_.contains(place.slot, point_e7(box.lat_lo, box.lng_lo))) return true;
        const auto& all = data_.admin_exact_rings;
        const auto* rings = all.rings_of(place.slot);
        for (uint32_t r = 0; r < all.polygons[place.slot].ring_count; ++r) {
            const auto* nodes = all.vertices.data() + rings[r].begin;
            for (uint32_t j = 1; j < rings[r].count; ++j) {
                if (segment_distance2({nodes[j-1].lat(), nodes[j-1].lon()},
                                      {nodes[j].lat(), nodes[j].lon()}, box) <= reach2) return true;
            }
        }
        return false;
    }

    const ParsedData& data_;
    AdminRings countries_;
    std::vector<StreetBox> boxes_;
    std::vector<uint16_t> road_country_;
    std::unordered_map<uint16_t, CountryRoads> roads_;
    std::unordered_map<std::string, uint32_t> names_;
    std::vector<std::vector<uint32_t>> name_ways_;
    std::unordered_map<std::string, std::vector<NamedPlace>> places_;
    std::vector<Address> tagged_, staged_;
    float max_height_ = 0;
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
            const auto w = roads.parent({box, node, 0, 0}, roads.address(id));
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
                    ways[i] = roads.parent(r, roads.staged_address(r.address));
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
