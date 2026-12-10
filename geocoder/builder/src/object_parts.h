// The parts of a multi-part OSM object that place search leaves out. The
// builder writes each outer ring of a relation as a record of its own: an
// admin polygon of a boundary relation, a POI of a multipolygon. Reverse
// geocoding reads every part, so a point in an exclave still names its area.
// Place search answers with the object once: it keeps one part of each and
// skips the others, which their records flag (ADMIN_FLAG_SECONDARY_PART,
// written as ADMIN_RANK_SECONDARY_PART; POI_FLAG_SECONDARY_RING).
//
// The part kept is the one holding the object's label point, where a part
// holds it: the place node a boundary links, whose search result place search
// puts in the part at the node (search/src/build/sources.rs label_part). Else
// the largest, equal areas to the lower stable id, the rule boundary_polygons
// names a boundary's polygon by. A stable id is the relation and its ring, so
// an object the day leaves as it is keeps the part it kept: the kept part
// changes only where the label node moves to another part, or where an edit
// makes another part the largest.
#pragma once

#include <algorithm>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "place_claims.h"
#include "types.h"

// A record that is a part of an object.
struct ObjectPart {
    uint64_t object;  // the same for every part of one object
    uint64_t id;      // the part's stable id
    float area;
    bool holds_label;
    uint32_t record;
};

// Whether a precedes b as the part of their object to keep: the label's
// holder, then the largest, then the lower stable id.
inline bool kept_before(const ObjectPart& a, const ObjectPart& b) {
    if (a.holds_label != b.holds_label) return a.holds_label;
    if (a.area != b.area) return a.area > b.area;
    return a.id < b.id;
}

// The records of the parts left out, ascending: of each object of two parts
// or more, every part but the kept one.
inline std::vector<uint32_t> secondary_parts(std::vector<ObjectPart> parts) {
    std::sort(parts.begin(), parts.end(), [](const ObjectPart& a, const ObjectPart& b) {
        return a.object != b.object ? a.object < b.object : kept_before(a, b);
    });
    std::vector<uint32_t> out;
    for (size_t i = 1; i < parts.size(); i++)
        if (parts[i].object == parts[i - 1].object) out.push_back(parts[i].record);
    std::sort(out.begin(), out.end());
    return out;
}

// Flags each admin polygon place search leaves out (ADMIN_FLAG_SECONDARY_PART)
// and returns how many: of the polygons of each boundary of two or more
// (polygon_ids: admin_osm_ids, whose rings share admin_boundary_id), every one
// but the kept one, the one holding the boundary's label node where
// covers(polygon, node) says one does. A label node is one `nodes` flags
// PLACE_FLAG_LABEL_OF, its parent_poly_id a polygon of its boundary.
template <class Covers>
size_t flag_secondary_admin_parts(std::vector<AdminPolygon>& polygons, const std::vector<uint64_t>& polygon_ids,
                                  const std::vector<PlaceNode>& nodes, Covers covers) {
    if (polygon_ids.size() != polygons.size()) return 0;
    std::vector<ObjectPart> parts;
    for (uint32_t p = 0; p < polygons.size(); p++)
        if (polygon_ids[p] != 0) parts.push_back({admin_boundary_id(polygon_ids[p]), polygon_ids[p], polygons[p].area, false, p});
    std::sort(parts.begin(), parts.end(),
              [](const ObjectPart& a, const ObjectPart& b) { return std::tie(a.object, a.record) < std::tie(b.object, b.record); });
    auto parts_of = [&](uint64_t object) {
        return std::equal_range(parts.begin(), parts.end(), ObjectPart{object, 0, 0, false, 0},
                                [](const ObjectPart& a, const ObjectPart& b) { return a.object < b.object; });
    };
    for (size_t n = 0; n < nodes.size(); n++) {
        const PlaceNode& pn = nodes[n];
        if (!(pn._pad1 & PLACE_FLAG_LABEL_OF) || pn.parent_poly_id >= polygons.size()) continue;
        const uint64_t id = polygon_ids[pn.parent_poly_id];
        if (id == 0) continue;
        const auto [first, last] = parts_of(admin_boundary_id(id));
        if (last - first < 2) continue;
        for (auto it = first; it != last; ++it) it->holds_label |= covers(it->record, n);
    }
    const std::vector<uint32_t> left_out = secondary_parts(std::move(parts));
    for (const uint32_t p : left_out) polygons[p].flags |= ADMIN_FLAG_SECONDARY_PART;
    return left_out.size();
}

// Unflags a part of each boundary of which a subset of the polygons (a
// continent's, which can leave the kept part out) holds flagged parts only:
// the largest there, equal areas to the lower ring, so that the boundary
// still answers there once. Returns how many.
inline size_t keep_one_part_of_each(std::vector<AdminPolygon>& polygons, const std::vector<uint64_t>& polygon_ids) {
    if (polygon_ids.size() != polygons.size()) return 0;
    // A part kept already sorts first in its boundary, as a label's holder does.
    std::vector<ObjectPart> parts;
    for (uint32_t p = 0; p < polygons.size(); p++)
        if (polygon_ids[p] != 0)
            parts.push_back({admin_boundary_id(polygon_ids[p]), polygon_ids[p], polygons[p].area,
                             !(polygons[p].flags & ADMIN_FLAG_SECONDARY_PART), p});
    std::sort(parts.begin(), parts.end(), [](const ObjectPart& a, const ObjectPart& b) {
        return a.object != b.object ? a.object < b.object : kept_before(a, b);
    });
    size_t kept = 0;
    for (size_t i = 0; i < parts.size(); i++) {
        if (i > 0 && parts[i].object == parts[i - 1].object) continue;
        AdminPolygon& first = polygons[parts[i].record];
        if (!(first.flags & ADMIN_FLAG_SECONDARY_PART)) continue;
        first.flags &= static_cast<uint8_t>(~ADMIN_FLAG_SECONDARY_PART);
        kept++;
    }
    return kept;
}

// Each record's kept part (kAdminKeptPartsFile): of a record left_out(r)
// says place search leaves out, the record of the one part of its object
// (object(r), 0 for a record of none) kept; NO_DATA for every other. Refuses
// an object whose parts left out have no kept part beside them, or more than
// one, which a dir's flags never give: the flags keep one part of each object
// and a dir holds every part of an object or none, but a continent's, which
// keeps one of those it holds (keep_one_part_of_each).
template <class Object, class LeftOut>
std::vector<uint32_t> kept_parts(size_t n, Object object, LeftOut left_out) {
    struct Part {
        uint64_t object;
        bool left_out;
        uint32_t record;
    };
    std::vector<Part> parts;
    for (uint32_t r = 0; r < n; r++)
        if (const uint64_t o = object(r)) parts.push_back({o, static_cast<bool>(left_out(r)), r});
    // Each object's kept parts first.
    std::sort(parts.begin(), parts.end(), [](const Part& a, const Part& b) {
        return std::tie(a.object, a.left_out, a.record) < std::tie(b.object, b.left_out, b.record);
    });
    std::vector<uint32_t> kept(n, NO_DATA);
    for (size_t first = 0, last = 0; first < parts.size(); first = last) {
        size_t left = first;
        while (last < parts.size() && parts[last].object == parts[first].object) left += !parts[last++].left_out;
        if (left == last) continue;
        if (left - first != 1)
            throw std::logic_error("object " + std::to_string(parts[first].object) + ": " +
                                   std::to_string(left - first) + " parts kept beside " + std::to_string(last - left) +
                                   " left out");
        for (size_t i = left; i < last; i++) kept[parts[i].record] = parts[first].record;
    }
    return kept;
}

// The POI records place search leaves out (POI_FLAG_SECONDARY_RING),
// ascending: of the rings of each multipolygon of two or more (ids:
// poi_osm_ids, whose rings share admin_boundary_id), every one but the
// largest by area(record), equal areas to the lower ring. A point, and a
// tombstone, whose record is zeroed, has no outline and is no ring.
template <class Area>
std::vector<uint32_t> secondary_poi_rings(const std::vector<PoiRecord>& records, const std::vector<uint64_t>& ids,
                                          Area area) {
    constexpr uint64_t kRelation = static_cast<uint64_t>(gc::id_alloc::ObjectType::OSM_RELATION);
    if (ids.size() != records.size()) return {};
    std::vector<ObjectPart> parts;
    for (uint32_t i = 0; i < records.size(); i++)
        if (ids[i] >> 56 == kRelation && records[i].vertex_count > 0 && records[i].vertex_offset != NO_DATA)
            parts.push_back({admin_boundary_id(ids[i]), ids[i], static_cast<float>(area(i)), false, i});
    return secondary_parts(std::move(parts));
}
