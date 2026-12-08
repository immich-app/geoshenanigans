#include "everything.h"
#include "everything_geometry.h"
#include "everything_tags.h"
#include "node_index.h"
#include "pbf_reader.h"
#include "poi_files.h"
#include "poi_streets.h"
#include "relation_import.h"
#include "ring_assembly.h"
#include "reorder.h"
#include "s2_helpers.h"
#include "search_files.h"
#include "string_dict.h"
#include "vertex_pack.h"

#include <s2/s2polyline.h>
#include <s2/s2region_coverer.h>
#include <atomic>
#include <deque>
#include <mutex>
#include <map>
#include <unordered_set>

namespace {
using namespace everything;
using gc::id_alloc::ObjectType;
using tag_bundles::Use;

struct Row {
    PoiRecord record{};
    uint64_t id, object;
    uint32_t name, all, address, cls, street;
    uint32_t outer_count;
    uint8_t rank;
};

struct Worker {
    std::vector<Row> rows;
    std::vector<NodeCoord> points;
    StringDict strings;
    tag_bundles::Collector wiki;
    WayGeometries ways;
    size_t simplification_failures = 0;
};

// Streaming callbacks run on a fresh set of threads for each PBF phase.
struct Workers {
    std::deque<Worker> parts;
    std::mutex mutex;
    Worker &local() {
        thread_local Worker *part = nullptr;
        if (!part) {
            std::lock_guard<std::mutex> guard(mutex);
            part = &parts.emplace_back();
        }
        return *part;
    }
};

Tags pbf_tags(const uint32_t *keys, const uint32_t *vals, size_t n, const std::vector<std::string> &table) {
    Tags tags;
    tags.reserve(n);
    for (size_t i = 0; i < n; ++i)
        if (keys[i] < table.size() && vals[i] < table.size()) tags.emplace_back(table[keys[i]], table[vals[i]]);
    return tags;
}

struct Relation {
    int64_t id;
    bool line;
    std::vector<std::pair<std::string, std::string>> tags;
    std::vector<std::pair<int64_t, std::string>> members;
};

std::optional<PoiClassification> shipped(const Tags &tags, Geometry geom) {
    if (geom == Geometry::Line || !poi_name(get(tags, "name:en").data(), get(tags, "name").data())) return {};
    auto tag = [&](Text key) { return get(tags, key).data(); };
    return classify_poi(tag("tourism"), tag("historic"), tag("boundary"), tag("amenity"), tag("leisure"),
                        tag("natural"), tag("railway"), tag("aeroway"), tag("man_made"), tag("building"), tag("craft"),
                        tag("power"), tag("place"), tag("waterway"), tag("office"), tag("wikipedia"), tag("wikidata"),
                        tag("highway"), tag("shop"), tag("landuse"), tag("emergency"), tag("footway"),
                        geom == Geometry::Area);
}

std::vector<Feature> features_of(const Tags &tags, Geometry geom, bool relation = false) {
    auto features = classify(tags, geom, relation);
    if (std::none_of(features.begin(), features.end(), [](const Feature &f) { return !f.part; })) {
        if (auto existing = shipped(tags, geom); existing && existing->class_key) {
            const Text key(existing->class_key), value = get(tags, key);
            const Text name = poi_name(get(tags, "name:en").data(), get(tags, "name").data());
            features.push_back(
                {key, value, name, search_importance::poi_rank(key, value, geom == Geometry::Area, false)});
        }
    }
    return features;
}

void add(Worker &w, const Tags &tags, const Feature &f, Geometry geom, uint64_t object, uint32_t ring,
         const std::vector<PackedLocation> &vertices, bool host, uint32_t outer_count = 0) {
    Row row{};
    row.object = object;
    row.id = (object | (uint64_t(f.part) << POI_PART_SHIFT)) + ring;
    row.rank = f.rank;
    row.outer_count = outer_count;
    auto &r = row.record;
    r.tier = POI_EVERYTHING_TIER;
    auto category = shipped(tags, geom);
    auto tag = [&](Text key) { return get(tags, key).data(); };
    auto cat = f.key == "building"   ? PoiCategory::BUILDING
               : category && !f.part ? category->category
                                     : PoiCategory::GENERIC_RANK30;
    r.category = uint8_t(cat);
    if (category && !f.part && f.rank == POI_DEFAULT_SEARCH_RANK && cat != PoiCategory::BUILDING)
        r.tier = category->tier;
    if (outer_count) r.flags |= POI_FLAG_HOLES;
    r.importance = category_base_importance(cat);
    if (tag("wikipedia")) r.flags |= POI_FLAG_WIKIPEDIA;
    if (tag("wikidata")) r.flags |= POI_FLAG_WIKIDATA;
    if (geom == Geometry::Line) r.flags |= POI_FLAG_LINE;
    if (f.rank < POI_DEFAULT_SEARCH_RANK) r.flags |= POI_FLAG_BELOW_RANK30;
    if (f.name.empty()) r.flags |= POI_FLAG_UNNAMED;

    auto each = [&](auto visit) {
        for (auto [k, v] : tags) visit(k, v);
    };
    auto intern = [&](Text s) { return s.empty() ? NO_DATA : w.strings.add(s.data(), s.size()); };
    row.name = intern(f.name);
    auto all = tag_bundles::select(Use::Poi, each);
    if (tag_bundles::name_alone(all) && Text(all).substr(all.find(TAG_KEY_SEP) + 1) == f.name) all.clear();
    row.all = intern(all);
    row.street = intern(tag_bundles::poi_street(each));
    row.address = host ? intern(tag_bundles::select(Use::PoiAddress, each)) : NO_DATA;
    row.cls = host ? intern(tag_bundles::poi_categories(tags, f.key, geom == Geometry::Area,
                                      (object >> 56) == uint64_t(ObjectType::OSM_RELATION), f.part != 0)) : NO_DATA;
    if (r.flags & (POI_FLAG_WIKIDATA | POI_FLAG_WIKIPEDIA) || get(tags, "capital") == "yes" ||
        std::any_of(tags.begin(), tags.end(), [](auto kv) { return kv.first.substr(0, 10) == "wikipedia:"; }))
        w.wiki.add(tag_bundles::key_of(object), tag_bundles::select(Use::Wiki, each));
    r.vertex_offset = NO_DATA;
    if (geom == Geometry::Point) {
        r.lat = vertices.front().lat();
        r.lng = vertices.front().lon();
    } else {
        r.vertex_offset = w.points.size();
        r.vertex_count = vertices.size();
        double lat = 0, lng = 0;
        for (auto p : vertices) {
            w.points.push_back({float(p.lat()), float(p.lon())});
            lat += p.lat();
            lng += p.lon();
        }
        r.lat = lat / vertices.size();
        r.lng = lng / vertices.size();
    }
    w.rows.push_back(row);
}

// Continue across a shared endpoint only when exactly two member lines meet.
// Osmium's multilinestring includes all member ways, regardless of role.
template <class Emit>
void emit_waterway(const Relation& relation, const WayGeometries& ways, Emit emit) {
    std::vector<CoordSpan> lines;
    std::map<PackedLocation, std::vector<size_t>> ends;
    for (const auto& member : relation.members) {
        const auto* way = ways.find(member.first);
        if (!way) continue;
        auto line = ways.coords_of(*way);
        ends[line.front()].push_back(lines.size());
        ends[line.back()].push_back(lines.size());
        lines.push_back(line);
    }
    std::vector<bool> used(lines.size());
    auto extend = [&](std::vector<PackedLocation>& line) {
        for (;;) {
            const auto& adjacent = ends.at(line.back());
            if (adjacent.size() != 2) return;
            const auto next = used[adjacent.front()] ? adjacent.back() : adjacent.front();
            if (used[next]) return;
            used[next] = true;
            const auto member = lines[next];
            if (member.front() == line.back())
                line.insert(line.end(), member.begin() + 1, member.end());
            else
                line.insert(line.end(), std::make_reverse_iterator(member.end() - 1),
                            std::make_reverse_iterator(member.begin()));
        }
    };
    size_t part = 0;
    for (size_t i = 0; i < lines.size(); ++i) {
        if (used[i]) continue;
        used[i] = true;
        std::vector<PackedLocation> line(lines[i].begin(), lines[i].end());
        extend(line);
        std::reverse(line.begin(), line.end());
        extend(line);
        emit(line, part++);
    }
}

void collect(const std::vector<std::string> &inputs, Workers &workers, bool host, unsigned threads) {
    std::vector<std::unique_ptr<PbfFile>> files;
    for (const auto &input : inputs) files.push_back(std::make_unique<PbfFile>(input, threads));
    std::vector<std::vector<Relation>> parts(threads);
    for (auto &file : files)
        file->read_blocks([&](PbfBlock &block, unsigned t) {
            for (const auto &rel : block.relations) {
                const char *type = rel.tag("type");
                const bool line = type && Text(type) == "waterway";
                if (!line && !is_area_relation_type(type)) continue;
                Tags tags;
                for (auto [k, v] : rel.tags.indices)
                    if (k < block.string_table.size() && v < block.string_table.size())
                        tags.emplace_back(block.string_table[k], block.string_table[v]);
                if (features_of(tags, line ? Geometry::Line : Geometry::Area, true).empty()) continue;
                Relation r{rel.id, line, {}, {}};
                for (auto [k, v] : tags) r.tags.emplace_back(k, v);
                for (size_t i = 0; i < rel.members.size(); ++i)
                    if (rel.members[i].type == 'w') r.members.emplace_back(rel.members[i].ref, rel.member_role(i));
                parts[t].push_back(std::move(r));
            }
        });
    std::vector<Relation> relations;
    std::unordered_set<int64_t> members;
    for (auto &part : parts)
        for (auto &r : part) {
            for (const auto &m : r.members) members.insert(m.first);
            relations.push_back(std::move(r));
        }
    SparseNodeIndex index(MAX_NODE_ID_DEFAULT);
    auto way = [&](bool mark) {
        for (auto &file : files)
            file->read_ways_streaming([&](int64_t id, const WayRefs &refs, const uint32_t *k, const uint32_t *v,
                                          size_t n, const auto &table) {
                const auto tags = pbf_tags(k, v, n, table);
                const bool member = members.count(id);
                if (tags.empty() && !member) return;
                if (!member && tags.size() == 1 && tags[0].first == "building") return;
                const auto &ids = refs.get();
                if (ids.size() < 2) return;
                const auto h = get(tags, "highway");
                const auto geom =
                    ids.size() >= 4 && ids.front() == ids.back() &&
                            (h.empty() || get(tags, "area") == "yes" || one_of(h, {"services", "rest_area"}))
                        ? Geometry::Area
                        : Geometry::Line;
                const auto features = features_of(tags, geom);
                if (features.empty() && !member) return;
                if (mark) {
                    for (auto node : ids) index.mark(node);
                    return;
                }
                std::vector<PackedLocation> points;
                points.reserve(ids.size());
                for (auto node : ids) {
                    auto p = index.get(node);
                    if (!p.valid()) return;
                    points.push_back(p);
                }
                auto &local = workers.local();
                if (member) {
                    auto &ways = local.ways;
                    ways.ways.emplace(
                        id, WayGeometries::Way{ways.coords.size(), uint32_t(points.size()), ids.front(), ids.back()});
                    ways.coords.insert(ways.coords.end(), points.begin(), points.end());
                }
                if (geom == Geometry::Line) {
                    double length = 0;
                    for (size_t i = 1; i < points.size(); ++i)
                        length +=
                            std::hypot(points[i].lat() - points[i - 1].lat(), points[i].lon() - points[i - 1].lon());
                    if (length > POI_MAX_LINE_DEGREES) return;
                }
                Polygons simplified;
                for (const auto &f : features) {
                    const bool simplify = geom == Geometry::Area && large_polygon(1, points.size()) &&
                                          zero_address_rank(f, tags);
                    if (simplify && simplified.empty()) {
                        simplified.push_back({points, {}});
                        if (!simplify_large_polygons(simplified)) ++local.simplification_failures;
                    }
                    add(local, tags, f, geom, pack_osm_id(ObjectType::OSM_WAY, id), 0,
                        simplify ? simplified.front().outer : points, host);
                }
            });
    };
    way(true);
    index.finalize(threads);
    for (auto &file : files)
        file->read_nodes_streaming([&](int64_t id, double lat, double lng, const uint32_t *keys, const uint32_t *vals,
                                       size_t n, const auto &table) {
            index.set(id, lat, lng);
            if (!n) return;
            const auto tags = pbf_tags(keys, vals, n, table);
            for (const auto &f : features_of(tags, Geometry::Point))
                add(workers.local(), tags, f, Geometry::Point, pack_osm_id(ObjectType::OSM_NODE, id), 0,
                    {pack_location(lat, lng)}, host);
        });
    if (index.over_capacity()) throw std::length_error("POI node index capacity exceeded");
    way(false);
    index.release();
    WayGeometries ways;
    for (auto &w : workers.parts) {
        size_t base = ways.coords.size();
        ways.coords.insert(ways.coords.end(), w.ways.coords.begin(), w.ways.coords.end());
        for (auto [id, g] : w.ways.ways) {
            g.offset += base;
            ways.ways.emplace(id, g);
        }
        w.ways = {};
    }
    std::vector<Worker *> assembly(threads);
    for (auto &ptr : assembly) ptr = &workers.parts.emplace_back();
    parallel_for(
        relations.size(),
        [&](size_t b, size_t e, unsigned t) {
            for (size_t i = b; i < e; ++i) {
                const auto &r = relations[i];
                const Tags tags(r.tags.begin(), r.tags.end());
                auto geom = r.line ? Geometry::Line : Geometry::Area;
                const auto features = features_of(tags, geom, true);
                auto emit = [&](const auto &points, size_t ring, uint32_t outer = 0) {
                    if (ring > UINT16_MAX) throw std::length_error("too many components of a POI relation");
                    for (const auto &f : features)
                        add(*assembly[t], tags, f, geom, admin_ring_id(r.id, 0), ring, points, host, outer);
                };
                if (r.line) {
                    emit_waterway(r, ways, emit);
                } else {
                    auto rings = assemble_area_rings(r.members, ways);
                    const auto around = enclosing_rings(rings.rings);
                    auto polygons = nest_rings(std::move(rings.rings), around, ring_depths(around));
                    for (const auto& f : features) {
                        // Separate bridge, tunnel and lock rows can have another address rank.
                        Polygons parts = &f == &features.back() ? std::move(polygons) : polygons;
                        if (zero_address_rank(f, tags) && !simplify_large_polygons(parts))
                            ++assembly[t]->simplification_failures;
                        for (size_t j = 0; j < parts.size(); ++j) {
                            auto& polygon = parts[j];
                            auto& outer = polygon.outer;
                            canonicalize_ring_rotation(outer);
                            const auto count = outer.size();
                            const bool positive = signed_area2(outer) > 0;
                            for (auto& hole : polygon.holes) {
                                if ((signed_area2(hole) > 0) == positive) std::reverse(hole.begin(), hole.end());
                                canonicalize_ring_rotation(hole);
                                // A cut walked in both directions has zero winding and area.
                                outer.insert(outer.end(), hole.begin(), hole.end());
                                outer.push_back(outer.front());
                            }
                            if (j > UINT16_MAX) throw std::length_error("too many components of a POI relation");
                            add(*assembly[t], tags, f, geom, admin_ring_id(r.id, 0), j, outer, host,
                                polygon.holes.empty() ? 0 : count);
                        }
                    }
                }
            }
        },
        threads);
}

struct Ref {
    uint32_t worker = NO_DATA, row = 0;
};

} // namespace

size_t EverythingLayer::extract(const std::vector<std::string> &inputs, const std::string &dir,
                              const std::string &previous, bool host, const std::string &wiki,
                              const search_importance::Raster &raster, unsigned threads) {
    std::filesystem::create_directories(dir);
    Workers workers;
    collect(inputs, workers, host, threads);
    size_t failures = 0;
    for (const auto& worker : workers.parts) failures += worker.simplification_failures;
    std::cerr << "POI everything: " << failures << " simplification failures retained original geometry\n";
    std::vector<Ref> order;
    tag_bundles::Store wiki_tags;
    for (size_t w = 0; w < workers.parts.size(); ++w) {
        auto &part = workers.parts[w];
        for (size_t i = 0; i < part.rows.size(); ++i) order.push_back({uint32_t(w), uint32_t(i)});
        wiki_tags.absorb(part.wiki);
    }
    wiki_tags.sort(threads);
    search_importance::Data importance;
    importance.load_wiki(wiki, wiki_tags, threads);
    wiki_tags = {};
    auto row = [&](Ref ref) -> const Row & { return workers.parts[ref.worker].rows[ref.row]; };
    parallel_sort(
        order.begin(), order.end(),
        [&](Ref a, Ref b) { return std::tie(row(a).id, a.worker, a.row) < std::tie(row(b).id, b.worker, b.row); },
        threads);
    order.erase(std::unique(order.begin(), order.end(), [&](Ref a, Ref b) { return row(a).id == row(b).id; }),
                order.end());
    const size_t live_rows = order.size();
    uint64_t objects = 0, points_count = 0, lines_count = 0, unnamed = 0;
    uint64_t previous_object = 0;
    for (const auto ref : order) {
        const auto &r = row(ref);
        const auto object = r.object | (r.id & (uint64_t(POI_PART_LOCK) << POI_PART_SHIFT));
        if (object != previous_object) ++objects;
        previous_object = object;
        points_count += r.record.vertex_count == 0;
        lines_count += (r.record.flags & POI_FLAG_LINE) != 0;
        unnamed += (r.record.flags & POI_FLAG_UNNAMED) != 0;
    }
    std::cerr << "POI everything: " << objects << " objects, " << order.size() << " live rows (" << points_count
              << " points, " << lines_count << " lines, " << order.size() - points_count - lines_count << " areas), "
              << unnamed << " unnamed rows\n";
    {
        gc::id_alloc::IdAllocator alloc;
        if (!previous.empty()) alloc.load_previous(previous + "/planet/poi/everything/poi_records.osm_ids");
        const auto remap = alloc.allocate_all(order.size(), [&](size_t i) {
            const auto id = row(order[i]).id;
            return gc::id_alloc::SlotIdentity{ObjectType(id >> 56), id & 0x00FFFFFFFFFFFFFFull, POI_EVERYTHING_TIER};
        });
        alloc.finalize();
        alloc.write_sidecar(dir + "/poi_records.osm_ids", alloc.slots());
        slots = alloc.total_slots();
        std::vector<Ref> by_slot(slots);
        for (size_t i = 0; i < order.size(); ++i) by_slot[remap[i]] = order[i];
        order.swap(by_slot);
    }
    auto value = [&](size_t i, uint32_t Row::*field) -> Text {
        auto ref = order[i];
        if (ref.worker == NO_DATA || row(ref).*field == NO_DATA) return {};
        return workers.parts[ref.worker].strings.get(row(ref).*field);
    };
    auto layout_names = [&](uint32_t Row::*field) {
        return tag_bundles::lay_out(
            slots, 1, [&](size_t i) { return value(i, field); }, [](size_t) { return 0; }, threads);
    };
    auto names = layout_names(&Row::name);
    name_strings = names.count();
    string_files::write_file(dir + "/" + STR_TIER_FILENAMES[STR_TIER_POI_EVERYTHING], names.bytes.data(), names.bytes.size());
    free_storage(names.bytes);
    // The full place search, the tier's one use, is built of all names alone.
    {
        const auto nd = search_files::names_dir(dir, ALL_NAMES_DIR);
        const auto tier = layout_names(&Row::all);
        tag_strings = tier.count();
        string_files::write_file(nd + "/" + STR_TIER_FILENAMES[STR_TIER_TAGS_POI], tier.bytes.data(),
                                 tier.bytes.size());
        write_side_file(nd, "poi_tags.bin", tier.ranks, "poi_records.bin", slots);
    }
    if (host) {
        search_files::write_blob(dir + "/poi_addr.host", slots, [&](size_t i) { return value(i, &Row::address); });
        std::vector<Text> classes;
        std::unordered_map<Text, uint32_t> ids;
        std::vector<uint32_t> values(slots, NO_DATA);
        std::vector<uint64_t> objects(slots);
        for (size_t i = 0; i < slots; ++i) {
            const auto cls = value(i, &Row::cls);
            if (cls.empty()) continue;
            objects[i] =
                row(order[i]).object +
                (row(order[i]).id & UINT16_MAX) * (ObjectType(row(order[i]).object >> 56) == ObjectType::OSM_RELATION);
            const auto [it, added] = ids.emplace(cls, classes.size());
            if (added) classes.push_back(cls);
            values[i] = it->second;
        }
        emit_strategy2_sidecar(dir + "/poi_rows.osm_ids", {}, objects);
        search_files::write_blob(dir + "/poi_class_names.host", classes.size(), [&](size_t i) { return classes[i]; });
        write_side_file(dir, "poi_classes.host", values, "poi_records.bin", slots);
    }
    search_files::write_importance_rows(dir, "poi", "_imp.bin", slots, [&](size_t i) {
        if (order[i].worker == NO_DATA) return 0u;
        const auto &r = row(order[i]);
        if (auto score = importance.wiki(r.object)) return score;
        return r.rank == POI_DEFAULT_SEARCH_RANK ? 0u : IMPORTANCE_RANK_FLAG | r.rank;
    });
    auto points = [&](Ref ref) { return workers.parts[ref.worker].points.data() + row(ref).record.vertex_offset; };
    if (!raster.empty())
        search_files::write_importance_rows(dir, "poi", "_raster.host", slots, [&](size_t i) {
            if (order[i].worker == NO_DATA || importance.wiki(row(order[i]).object)) return uint16_t(0);
            const auto &p = row(order[i]).record;
            return p.vertex_count && !(p.flags & POI_FLAG_LINE)
                       ? search_files::surface_sample(raster, points(order[i]), p.vertex_count)
                       : raster.sample(p.lat, p.lng);
        });
    std::atomic<size_t> by_edges_count{0};
    auto cells = parallel_collect<CellItemPair>(
        slots,
        [&](size_t i, auto &out) {
            if (order[i].worker == NO_DATA) return;
            const auto &p = row(order[i]).record;
            auto cell_at = [](double lat, double lng) {
                return S2CellId(S2LatLng::FromDegrees(lat, lng)).parent(POI_EVERYTHING_CELL_LEVEL);
            };
            if (!p.vertex_count) {
                out.push_back({cell_at(p.lat, p.lng).id(), uint32_t(i)});
                return;
            }
            const auto *v = points(order[i]);
            const auto first = cell_at(v[0].lat, v[0].lng);
            if (std::all_of(v + 1, v + p.vertex_count, [&](auto n) { return cell_at(n.lat, n.lng) == first; })) {
                out.push_back({first.id(), uint32_t(i)});
            } else if (p.flags & POI_FLAG_LINE) {
                std::vector<S2Point> line;
                for (size_t j = 0; j < p.vertex_count; ++j) {
                    auto point = S2LatLng::FromDegrees(v[j].lat, v[j].lng).ToPoint();
                    if (line.empty() || line.back() != point) line.push_back(point);
                }
                S2RegionCoverer::Options options;
                options.set_fixed_level(POI_EVERYTHING_CELL_LEVEL);
                S2Polyline polyline(line, S2Debug::DISABLE);
                std::vector<S2CellId> covering;
                S2RegionCoverer(options).GetCovering(polyline, &covering);
                for (auto c : covering) out.push_back({c.id(), uint32_t(i)});
            } else {
                std::vector<LatLng> ring;
                const auto outer = row(order[i]).outer_count;
                for (size_t j = 0; j < (outer ? outer : p.vertex_count); ++j) ring.emplace_back(v[j].lat, v[j].lng);
                bool by_edges = false;
                const auto covering = cover_polygon(ring, POI_EVERYTHING_CELL_LEVEL, &by_edges);
                // A polygon without cells would never be found.
                if (covering.empty()) throw std::logic_error("POI everything outline " + std::to_string(i) + " has no cells");
                if (by_edges) by_edges_count.fetch_add(1, std::memory_order_relaxed);
                for (auto [c, interior] : covering)
                    out.push_back({c.id(), uint32_t(i) | (interior && !outer ? INTERIOR_FLAG : 0)});
            }
        },
        threads);
    std::cerr << "POI everything: " << by_edges_count.load() << " POI outlines covered by their straight edges\n";
    parallel_sort(cells.begin(), cells.end(), cell_item_less, threads);
    write_cell_index_sorted(dir + "/poi_cells.bin", dir + "/poi_entries.bin", cell_pairs::POI, cells);
    free_storage(cells);

    std::ofstream vertices(dir + "/poi_vertices.bin", std::ios::binary);
    std::ofstream requests(scratch.path() + "/street-requests", std::ios::binary);
    std::ofstream staged(scratch.path() + "/records", std::ios::binary);
    std::vector<uint8_t> packed, block;
    uint64_t offset = 0, vertex_count = 0;
    std::set<uint8_t> categories;
    for (size_t i = 0; i < slots; ++i) {
        PoiRecord r{};
        r.name_id = names.ranks[i];
        if (order[i].worker != NO_DATA) {
            r = row(order[i]).record;
            r.name_id = names.ranks[i];
            categories.insert(r.category);
            if (needs_poi_street(r)) {
                const auto address = value(i, &Row::street);
                const auto id = row(order[i]).object;
                const PoiStreetRequest request{
                    poi_box(r, r.vertex_count ? points(order[i]) : nullptr),
                    id >> 56 == uint64_t(ObjectType::OSM_NODE) ? int64_t(id & OSM_ID_MASK) : 0,
                    uint32_t(i), address.empty() ? NO_DATA : street_addresses.add(address.data(), address.size())};
                requests.write(reinterpret_cast<const char*>(&request), sizeof(request));
            }
        }
        if (offset > UINT32_MAX) throw std::length_error("POI V2 block offset exceeds four GiB");
        r.vertex_offset = uint32_t(offset);
        staged.write(reinterpret_cast<const char *>(&r), sizeof(r));
        if (!r.vertex_count) continue;
        const auto *v = points(order[i]);
        const auto plan = plan_polygon(v, r.vertex_count);
        packed.resize(plan.bytes);
        pack_polygon(packed.data(), plan, v, r.vertex_count);
        block.clear();
        poi_files::encode_block(packed.data(), r.vertex_count,
                                poi_files::rd32(reinterpret_cast<const uint8_t *>(&r.lat)),
                                poi_files::rd32(reinterpret_cast<const uint8_t *>(&r.lng)), block);
        vertices.write(reinterpret_cast<const char *>(block.data()), block.size());
        logical_bytes += plan.bytes;
        vertex_count += r.vertex_count;
        offset += block.size();
    }
    const char pad[poi_files::VERTEX_PAD]{};
    vertices.write(pad, sizeof(pad));
    if (!requests.flush() || !vertices.flush() || !staged.flush()) throw std::runtime_error("cannot write POI geometry");
    std::ofstream meta(dir + "/poi_meta.json");
    meta << "{\n";
    for (auto c : categories) {
        auto cat = PoiCategory(c);
        if (c != *categories.begin()) meta << ",\n";
        meta << "  \"" << int(c) << "\": {\"name\": \"" << poi_category_label(cat)
             << "\", \"reference_distance\": " << category_reference_distance(cat)
             << ", \"max_distance\": " << category_max_distance(cat)
             << ", \"default_importance\": " << int(category_base_importance(cat)) << "}";
    }
    meta << "\n}\n";
    if (!meta.flush()) throw std::runtime_error("cannot write POI metadata");
    std::cerr << "POI everything: " << slots << " slots, " << vertex_count << " vertices, " << offset << " V2 bytes, "
              << logical_bytes << " logical bytes\n";
    return live_rows;
}

void EverythingLayer::load_records(const std::vector<uint32_t>& streets) {
    records.resize(slots);
    std::ifstream in(scratch.path() + "/records", std::ios::binary);
    if (!in.read(reinterpret_cast<char *>(records.data()), slots * sizeof(PoiRecord)))
        throw std::runtime_error("cannot read staged POIs");
    if (streets.empty()) return;
    std::ifstream results(scratch.path() + "/street-results", std::ios::binary);
    uint32_t pair[2];
    while (results.read(reinterpret_cast<char*>(pair), sizeof(pair)))
        records.at(pair[0]).parent_street_id = streets.at(pair[1]);
    if (!results.eof() || results.gcount()) throw std::runtime_error("cannot read staged street parents");
}

void EverythingLayer::write_records(const std::string &dir, std::array<uint32_t, STR_TIER_COUNT + 1> layout,
                                    const std::vector<uint64_t> &final_admins) {
    layout[STR_TIER_POI_EVERYTHING] = search_files::tier_end(layout[STR_TIER_TAGS_POI], tag_strings);
    layout.back() = search_files::tier_end(layout[STR_TIER_POI_EVERYTHING], name_strings);
    write_strings_layout(dir, layout, STR_TIER_COUNT);
    std::unordered_map<uint64_t, uint32_t> slots_by_id;
    for (size_t i = 0; i < final_admins.size(); ++i)
        if (final_admins[i]) slots_by_id.emplace(final_admins[i], i);
    std::vector<uint32_t> remap(admin_ids.size(), NO_DATA);
    for (size_t i = 0; i < admin_ids.size(); ++i)
        if (auto it = slots_by_id.find(admin_ids[i]); it != slots_by_id.end()) remap[i] = it->second;
    poi_files::RowEncoder encoder;
    std::ofstream out(dir + "/poi_records.bin", std::ios::binary);
    for (auto &r : records) {
        const auto offset = r.vertex_offset;
        if (!r.vertex_count) r.vertex_offset = NO_DATA;
        if (r.name_id != NO_DATA) r.name_id += layout[STR_TIER_POI_EVERYTHING];
        if (r.tier == 0) r.parent_poly_id = r.parent_postcode_id = r.parent_street_id = NO_DATA;
        if (r.parent_poly_id != NO_DATA) r.parent_poly_id = remap.at(r.parent_poly_id);
        uint8_t bytes[poi_files::ROW_BYTES];
        encoder.encode(reinterpret_cast<const uint8_t *>(&r), offset, bytes);
        out.write(reinterpret_cast<const char *>(bytes), sizeof(bytes));
    }
    auto tail = encoder.tail(logical_bytes);
    out.write(reinterpret_cast<const char *>(tail.data()), tail.size());
    if (!out.flush()) throw std::runtime_error("cannot write POI records");
    free_storage(records);
}
