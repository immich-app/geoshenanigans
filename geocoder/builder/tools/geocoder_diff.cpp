// geocoder-diff v3: Fully custom patch format using merge-sequence encoding.
//
// For each data file: walk old (string-remapped) and new in parallel,
// match records by content, emit MATCH/INSERT/DELETE operations.
// For entry/cell files: include changed cell entry data directly.
// The geo index rebuilt by the patch tool from its old lists (not delta-patched).
//
// Patch format: custom binary, zstd-compressed as a whole for transport.
//
// Usage: geocoder-diff <old-dir> <new-dir> -o <patch-file> [--identity-slots | --identity OLD_META NEW_META]
//                      [--string-pairs-max N] [--string-fixup-bytes-max N] [--offset-fixup-bytes-max N]
//                      [--file-records-max N]
//        geocoder-diff --decode-logical <dir> <out-dir>
//        geocoder-diff --logical-size <dir>
//
// --decode-logical writes the logical files the diff reads of the families
// the builder writes encoded (logical_families), and no patch.
//
// --logical-size prints the bytes a diff maps for <dir>'s record files and
// the bytes it writes to scratch for <dir> (logical_size), and reads no more
// than sizes and footers: tools/generate_patches.sh budgets its diffs by them.
//
// GCPATCH v8: street / interp / addr records match across days by one stable
// entity key per record, not by content; see build_identity_merge_seq and
// PARALLEL_DELTA_STRIDE. --identity-slots takes the keys from the records, for
// two days built in stable slots (<new-dir> with --prev-output from
// <old-dir>'s build): a record's key is its index, a tombstone has none
// (slot_identity_keys). --identity reads them from the sidecars
// <META>/{street,interp,addr}.slot.u32 (record id -> key). Without either the
// families merge by content.

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <dirent.h>
#include <functional>
#include <future>
#include <iomanip>
#include <iostream>
#include <list>
#include <map>
#include <malloc.h>
#include <mutex>
#include <stdexcept>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <thread>
#include <tuple>
#include <unistd.h>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "diff_mapped_file.h"
#include "addr_files.h"
#include "cell_id_diff.h"
#include "chain_diff.h"
#include "geo_corrections.h"
#include "identity_sidecar.h"
#include "logical_decode.h"
#include "merge_sequence.h"
#include "fixed_index.h"
#include "admin_polygon_files.h"
#include "parallel.h"
#include "patch_format.h"
#include "place_files.h"
#include "poi_files.h"
#include "postcode_files.h"
#include "postal_cities.h"
#include "postcode_grid.h"
#include "scratch_dir.h"
#include "record_match.h"
#include "side_blocks.h"
#include "string_offset_map.h"
#include "types.h"
#include "way_files.h"

// Section offset probes for the section-size breakdown (built with -DSEC_PROBES).
#ifdef SEC_PROBES
#define SEC(label) (std::cerr << "SEC " << label << " " << patch.size() << std::endl)
#else
#define SEC(label) ((void)0)
#endif

static size_t get_rss_mb() {
    FILE* f = fopen("/proc/self/statm", "r");
    if (!f) return 0;
    size_t dummy, rss; if (fscanf(f, "%zu %zu", &dummy, &rss) != 2) rss = 0; fclose(f);
    return rss * 4096 / (1024*1024);
}

// --- String remap ---

// The string tier pools as one side of string_offset_pairs, and their
// strings.
using TierMaps = std::array<MappedFile, STRING_TIER_COUNT>;
using TierBases = std::array<uint32_t, STRING_TIER_COUNT + 1>;
using TierCounts = std::array<uint32_t, STRING_TIER_COUNT>;

static TierCounts tier_counts(const TierMaps& maps) {
    TierCounts counts{};
    for (int t = 0; t < STRING_TIER_COUNT; t++) counts[t] = pool_strings(maps[t].data, maps[t].size);
    return counts;
}

// The shifting rows of a detached tag column are in its parent directory.
struct NameParent {
    std::string dir;
    PatchFileId records;
};
static std::optional<NameParent> name_parent(const std::string& dir) {
    auto path = std::filesystem::absolute(dir).lexically_normal();
    if (path.filename().empty()) path = path.parent_path();
    if (path.filename() != EN_NAMES_DIR && path.filename() != ALL_NAMES_DIR) return {};
    const auto parent = path.parent_path();
    if (std::filesystem::exists(path / "place_tags.bin"))
        return NameParent{parent.string(), PatchFileId::PLACE_NODES};
    const bool stable_pois = parent.parent_path().filename() == "poi" &&
                             (parent.filename() == "all" || parent.filename() == "everything");
    if (std::filesystem::exists(path / "poi_tags.bin") && !stable_pois)
        return NameParent{parent.string(), PatchFileId::POI_RECORDS};
    return {};
}

// A POI tier's exact dir (<region>/poi/<tier>/exact) names its records in
// the tier's own string space: it ships the tier dir's strings_poi.bin, and
// the tiers it borrows are found from the tier dir, as for that dir.
static std::string string_space_of(const std::string& dir) {
    auto path = std::filesystem::path(dir).lexically_normal();
    if (path.filename().empty()) path = path.parent_path();
    if (path.filename() == "exact" && path.parent_path().parent_path().filename() == "poi")
        return path.parent_path().string();
    return dir;
}

static std::vector<std::string> tier_paths(const std::string& dir, const std::optional<NameParent>& parent, size_t tier) {
    if (tier >= STR_TIER_TAGS_CORE) return {dir + "/" + STRING_TIER_FILES[tier]};
    const std::string source = parent ? parent->dir : string_space_of(dir);
    std::vector<std::string> paths = {source + "/" + STRING_TIER_FILES[tier]};
    auto component = std::filesystem::path(source).lexically_normal();
    if (component.filename().empty()) component = component.parent_path();
    // Admin-minimal has a local string space, which its landmarks
    // (admin-minimal/poi, and their names dirs by their parent) name too:
    // its core is in the dir above, never full's.
    if (component.filename() == "poi" && component.parent_path().filename() == "admin-minimal") {
        paths.push_back(source + "/../" + STRING_TIER_FILES[tier]);
    } else if (component.filename() != "admin-minimal" && component.filename() != EN_NAMES_DIR &&
               component.filename() != ALL_NAMES_DIR) {
        paths.push_back(source + "/../full/" + STRING_TIER_FILES[tier]);
        paths.push_back(source + "/../../full/" + STRING_TIER_FILES[tier]);
    }
    return paths;
}

// Mode dirs can omit tiers and POI dirs can ship just a prefix. Once a
// later tier has references, its base comes from the writer's layout. A
// tier's ids are its strings (counts).
static TierBases tier_bases(const std::string& dir, const TierMaps& maps, const TierCounts& counts) {
    TierBases bases{};
    if (maps[STR_TIER_TAGS_CORE].size || maps[STR_TIER_TAGS_POI].size || maps[STR_TIER_POI_EVERYTHING].size) {
        std::ifstream layout(dir + "/strings_layout.json");
        if (layout) {
            std::string json((std::istreambuf_iterator<char>(layout)), {});
            size_t at = 0;
            for (int t = 0; t < STRING_TIER_COUNT; ++t) {
                at = json.find("\"end\"", at);
                if (at == json.npos && size_t(t) == STR_TIER_POI_EVERYTHING && !maps[t].size) {
                    bases[t + 1] = bases[t];
                    break;
                }
                if (at == json.npos || (at = json.find(':', at)) == json.npos)
                    throw std::runtime_error("missing tier end in " + dir);
                size_t consumed;
                auto end = std::stoull(json.substr(++at), &consumed);
                if (end > UINT32_MAX || end < uint64_t(bases[t]) + counts[t])
                    throw std::runtime_error("invalid tier extent in " + dir);
                bases[t + 1] = static_cast<uint32_t>(end);
                at += consumed;
            }
            return bases;
        }
    }
    for (int t = 0; t < STRING_TIER_COUNT; ++t) bases[t + 1] = bases[t] + counts[t];
    return bases;
}

static SortedU32Map tier_remap(const TierMaps& old_maps, const TierBases& ob, const TierMaps& new_maps, const TierBases& nb) {
    std::vector<SortedU32Map::Pair> pairs;
    // Normal names can change tier. Tag tiers each own their copy of a bundle.
    for (auto [first, end] : {std::pair<size_t, size_t>{0, STR_TIER_TAGS_CORE},
                              {STR_TIER_TAGS_CORE, STR_TIER_TAGS_POI}, {STR_TIER_TAGS_POI, STR_TIER_POI_EVERYTHING}, {STR_TIER_POI_EVERYTHING, STRING_TIER_COUNT}}) {
        std::vector<StringPoolSegment> olds, news;
        for (size_t t = first; t < end; ++t) {
            if (old_maps[t].size) olds.push_back({old_maps[t].data, old_maps[t].size, ob[t]});
            if (new_maps[t].size) news.push_back({new_maps[t].data, new_maps[t].size, nb[t]});
        }
        auto group = string_offset_pairs(olds, news);
        pairs.insert(pairs.end(), group.begin(), group.end());
    }
    return SortedU32Map(std::move(pairs));
}

// --- Remap + fixup helpers ---

// fn(rec) for every whole `stride`-byte record, on every core: the remaps
// below touch each record alone (planet addr_points: 179M records).
template <class Fn>
static void for_each_record(char* data, size_t size, size_t stride, Fn fn) {
    parallel_for(size / stride, [&](size_t b, size_t e, unsigned) {
        for (size_t i = b; i < e; i++) fn(data + i * stride);
    });
}
static void remap_addr_points(char* data, size_t size, const SortedU32Map& rm) {
    // AddrPoint: 28 bytes (lat:4 + lng:4 + housenumber_id:4 + street_id:4 +
    //                      parent_way_id:4 + vertex_offset:4 + vertex_count:4)
    // String fields at offsets 8, 12 only; parent_way_id/vertex fields are not strings.
    for_each_record(data, size, 28, [&](char* rec) {
        for (size_t off : {8, 12}) {
            uint32_t v; memcpy(&v, rec + off, 4);
            if (const uint32_t* n = rm.find(v)) memcpy(rec + off, n, 4);
        }
    });
}
static void remap_field(char* data, size_t size, size_t stride, size_t field_off, const SortedU32Map& rm) {
    for_each_record(data, size, stride, [&](char* rec) {
        uint32_t v; memcpy(&v, rec + field_off, 4);
        if (const uint32_t* n = rm.find(v)) memcpy(rec + field_off, n, 4);
    });
}
// Rewrites the foreign record id at `field` of each record through an old →
// new id remap (NO_DATA: no new id), into the new build's id space.
static void remap_id_field(char* data, size_t size, size_t stride, size_t field, const std::vector<uint32_t>& rm) {
    for_each_record(data, size, stride, [&](char* rec) {
        uint32_t id; memcpy(&id, rec + field, 4);
        if (id != NO_DATA && id < rm.size() && rm[id] != NO_DATA && rm[id] != id)
            memcpy(rec + field, &rm[id], 4);
    });
}
// The patcher rewrites the same fields (string_field_offsets) of the records
// it copies from old.
static void remap_string_fields(char* data, size_t size, PatchFileId fid, size_t stride, const SortedU32Map& rm) {
    for (size_t off : string_field_offsets(fid)) remap_field(data, size, stride, off, rm);
}

// Content matching for ways (by name + nodes, ignoring node_offset)
static uint64_t fnv_mix(uint64_t h, uint64_t v) { h ^= v; h *= 1099511628211ULL; return h; }

// An offset fixup's old and new records by content key, sorted for pairing.
struct FixupKeys {
    std::vector<KeyedRecord> old_keys, new_keys;
};

static FixupKeys sorted_fixup_keys(std::vector<KeyedRecord> old_keys, std::vector<KeyedRecord> new_keys) {
    sort_keyed_records(old_keys);
    sort_keyed_records(new_keys);
    return {std::move(old_keys), std::move(new_keys)};
}

// The offset fixup of the passes below: old records take the offset field of
// the new record they pair with by content key (pair_records_by_key).
static void copy_paired_offsets(const FixupKeys& keys, char* old_recs, const char* new_recs, size_t stride,
                                size_t field) {
    pair_records_by_key(keys.old_keys, keys.new_keys, [&](uint32_t o, uint32_t n) {
        memcpy(old_recs + (size_t)o * stride + field, new_recs + (size_t)n * stride + field, 4);
    });
}

static void fixup_way_offsets(char* old_ways, size_t old_ways_size,
                                const char* old_nodes, size_t old_nodes_size,
                                const char* new_ways, size_t new_ways_size,
                                const char* new_nodes, size_t new_nodes_size,
                                size_t stride) {
    // If the way records AND node coords are byte-identical between builds,
    // the fixup is a no-op at best and a corruptor at worst: a way_hash
    // collision can match an unchanged record to a different same-hash record
    // and rewrite its node_offset to the wrong value, perturbing OLD so
    // build_merge_seq classifies unchanged records as DELETE+INSERT and the
    // derived id_remap goes non-identity — emitting thousands of spurious
    // corrections of the geo index's street lists for data that did not change. Skip.
    if (old_ways_size == new_ways_size && old_nodes_size == new_nodes_size &&
        old_ways_size > 0 &&
        memcmp(old_ways, new_ways, old_ways_size) == 0 &&
        (old_nodes_size == 0 || memcmp(old_nodes, new_nodes, old_nodes_size) == 0))  // empty maps are null
        return;
    size_t old_n = old_ways_size / stride, new_n = new_ways_size / stride;
    size_t old_nc = old_nodes_size / 8, new_nc = new_nodes_size / 8;

    auto way_hash = [&](const char* w, const char* nodes, size_t max_n) -> uint64_t {
        uint32_t node_offset, name_id;
        memcpy(&node_offset, w, 4); memcpy(&name_id, w + WAY_HEADER_NAME_ID_OFF, 4);
        uint32_t node_count = record_node_count(w);
        uint64_t h = 14695981039346656037ULL;
        h = fnv_mix(h, name_id); h = fnv_mix(h, node_count);
        for (uint32_t j = 0; j < node_count && (node_offset + j) < max_n; j++) {
            float lat, lng;
            size_t off = node_byte_offset(node_offset + j);
            memcpy(&lat, nodes + off, 4);
            memcpy(&lng, nodes + off + 4, 4);
            h = fnv_mix(h, to_grid(lat)); h = fnv_mix(h, to_grid(lng));
        }
        return h;
    };

    // Duplicate ways (identical name + geometry, e.g. stacked OSM ways)
    // must pair in slot order — see fixup_v15_offsets.
    copy_paired_offsets(sorted_fixup_keys(
        keyed_records(old_n, [&](size_t i) { return way_hash(old_ways + i * stride, old_nodes, old_nc); }),
        keyed_records(new_n, [&](size_t i) { return way_hash(new_ways + i * stride, new_nodes, new_nc); })),
        old_ways, new_ways, stride, 0);
}

// v15 POI / address vertex_offset fixup. Identifies polygons across builds
// by (name_id, level, cc, vert_count, hash-of-vertex-bytes) and rewrites
// the old polygon's vert_offset to match the new build's byte offset.
// After this pass, unchanged polygons have byte-identical records, so
// build_merge_seq finds them as MATCH — which is what build_vertex_byte_merge
// needs to emit short MATCH ops on the byte stream rather than full INSERT.
//
// Vertex byte block for polygon i runs from `vert_offset` until the
// next polygon's `vert_offset` (or end of file for the last polygon).
// Unlike v14, we can't decode vertices without parsing the inline
// header — so we just hash the raw byte block (head bytes are enough
// since unchanged polygons produce byte-identical block content).
//
// The fixup is skipped when polygon records AND vertex bytes are
// byte-identical (see fixup_way_offsets): the content-hash match can
// otherwise rewrite an unchanged polygon's vert_offset to a colliding
// polygon's offset, perturbing OLD and producing spurious non-identity
// id_remaps / POI index and geo address list corrections on same-build diffs.
static bool v15_fixup_skipped(const char* old_polys, size_t old_polys_size,
                              const char* old_verts, size_t old_verts_size,
                              const char* new_polys, size_t new_polys_size,
                              const char* new_verts, size_t new_verts_size) {
    return old_polys_size == new_polys_size && old_verts_size == new_verts_size &&
           old_polys_size > 0 &&
           memcmp(old_polys, new_polys, old_polys_size) == 0 &&
           (old_verts_size == 0 || memcmp(old_verts, new_verts, old_verts_size) == 0);  // empty maps are null
}

// The v15 fixup's keys: (record key, vertex block hash) of every record,
// whose vertex offset counts `unit` bytes.
static FixupKeys v15_fixup_keys(const char* old_polys, size_t old_polys_size,
                                const char* old_verts, size_t old_verts_size,
                                const char* new_polys, size_t new_polys_size,
                                const char* new_verts, size_t new_verts_size,
                                size_t stride, size_t off_field_pos, size_t unit,
                                uint64_t (*key_fn)(const char* rec)) {
    auto block_hash = [&](const char* verts, size_t verts_size, const ChildBlock& block) -> uint64_t {
        uint64_t h = 14695981039346656037ULL;
        size_t end = std::min(block.off + block.size, verts_size);
        size_t hash_len = std::min(block.size, (size_t)64); // first 64 bytes are enough — header (10) + ~13 vertices
        for (size_t j = 0; j < hash_len && block.off + j < end; j++) {
            h ^= (uint8_t)verts[block.off + j];
            h *= 1099511628211ULL;
        }
        h = fnv_mix(h, (uint64_t)block.size); // distinguish blocks of same head bytes but different lengths
        return h;
    };

    auto compose_key = [&](uint64_t rec_key, uint64_t bhash) -> uint64_t {
        // FNV-mix the two together to make a single hashtable key.
        uint64_t h = 14695981039346656037ULL;
        h = fnv_mix(h, rec_key);
        h = fnv_mix(h, bhash);
        return h;
    };
    // Each record's (record_key, block_hash) key, the blocks freed per side.
    auto keys_of = [&](const char* polys, size_t polys_size, const char* verts, size_t verts_size) {
        auto blocks = vertex_blocks(polys, polys_size, stride, off_field_pos, verts_size, unit);
        return keyed_records(polys_size / stride, [&](size_t i) {
            return compose_key(key_fn(polys + i * stride), block_hash(verts, verts_size, blocks.block(i)));
        });
    };

    // Content-identical duplicates (e.g. one building polygon copied for
    // every unit's addr_point) MUST pair positionally: an
    // unordered_multimap's find() returns an arbitrary duplicate, which
    // rewrote old voffs to a DIFFERENT copy's position — the record then
    // mismatched its true counterpart and whole duplicate groups were
    // re-serialized (1.27 GB of unchanged addr records in an 11-day
    // planet diff). Records keep stable slot order across chained
    // builds, so k-th old ↔ k-th new within a group is the true pairing.
    auto new_keys = keys_of(new_polys, new_polys_size, new_verts, new_verts_size);
    return sorted_fixup_keys(keys_of(old_polys, old_polys_size, old_verts, old_verts_size), std::move(new_keys));
}

static void fixup_v15_offsets(char* old_polys, size_t old_polys_size,
                              const char* old_verts, size_t old_verts_size,
                              const char* new_polys, size_t new_polys_size,
                              const char* new_verts, size_t new_verts_size,
                              size_t stride, size_t off_field_pos, size_t unit,
                              uint64_t (*key_fn)(const char* rec)) {
    if (v15_fixup_skipped(old_polys, old_polys_size, old_verts, old_verts_size,
                          new_polys, new_polys_size, new_verts, new_verts_size))
        return;
    copy_paired_offsets(v15_fixup_keys(old_polys, old_polys_size, old_verts, old_verts_size, new_polys,
                                       new_polys_size, new_verts, new_verts_size, stride, off_field_pos, unit, key_fn),
                        old_polys, new_polys, stride, off_field_pos);
}

// Same for interp ways
static void fixup_interp_offsets(char* old_data, size_t old_size,
                                   const char* old_nodes, size_t old_nodes_size,
                                   const char* new_data, size_t new_size,
                                   const char* new_nodes, size_t new_nodes_size,
                                   size_t stride) {
    constexpr size_t street_off = INTERP_WAY_STREET_ID_OFF;
    size_t old_n = old_size / stride, new_n = new_size / stride;
    size_t old_nc = old_nodes_size / 8, new_nc = new_nodes_size / 8;

    auto ihash = [&](const char* p, const char* nodes, size_t max_n) -> uint64_t {
        uint32_t node_offset, street_id, start, end; uint8_t itype;
        memcpy(&node_offset, p, 4);
        uint32_t count = record_node_count(p);
        memcpy(&street_id, p + street_off, 4); memcpy(&start, p + street_off + 4, 4);
        memcpy(&end, p + street_off + 8, 4);
        itype = (uint8_t)p[street_off + 12];
        uint64_t h = 14695981039346656037ULL;
        h = fnv_mix(h, street_id); h = fnv_mix(h, start); h = fnv_mix(h, end);
        h = fnv_mix(h, itype); h = fnv_mix(h, count);
        for (uint32_t j = 0; j < count && (node_offset + j) < max_n; j++) {
            float lat, lng;
            size_t off = node_byte_offset(node_offset + j);
            memcpy(&lat, nodes + off, 4); memcpy(&lng, nodes + off + 4, 4);
            h = fnv_mix(h, to_grid(lat)); h = fnv_mix(h, to_grid(lng));
        }
        return h;
    };

    // Content-identical duplicates pair in slot order (see fixup_v15_offsets).
    copy_paired_offsets(sorted_fixup_keys(
        keyed_records(old_n, [&](size_t i) { return ihash(old_data + i * stride, old_nodes, old_nc); }),
        keyed_records(new_n, [&](size_t i) { return ihash(new_data + i * stride, new_nodes, new_nc); })),
        old_data, new_data, stride, 0);
}

// The offsets a fixup pass above rewrote at `field` of each old record;
// old_offsets holds the field from before the pass.
static OffsetFixups collect_offset_fixups(
        const std::vector<uint32_t>& old_offsets, const char* fixed, size_t stride, size_t field) {
    return encode_offset_fixups(old_offsets, [&](size_t i) {
        uint32_t off; memcpy(&off, fixed + i * stride + field, 4);
        return off;
    });
}

// --- Secondary matching for modified records ---
// After the merge sequence is built, match DELETE'd and INSERT'd records by a
// relaxed key to recover ID mappings for records that changed (e.g. geometry edit)
// but represent the same logical entity. Only matches when the key group has
// equal counts on both sides to avoid mismatches.
template<typename KeyFn>
static std::unordered_map<uint32_t, uint32_t> secondary_match_from_merge(
    const MergeSequence& seq,
    const char* old_data, size_t old_size,
    const char* new_data, size_t new_size,
    size_t stride,
    KeyFn key_fn)
{
    std::vector<uint32_t> del_indices, ins_indices;
    size_t old_rec = 0, new_rec = 0;
    for_each_merge_op(seq, stride, [&](uint8_t op, uint32_t count, const char*) {
        if (op == OP_MATCH_RUN || op == OP_REPLACE_RUN) {
            old_rec += count; new_rec += count;
        } else if (op == OP_INSERT_RUN) {
            for (uint32_t k = 0; k < count; k++)
                ins_indices.push_back(static_cast<uint32_t>(new_rec + k));
            new_rec += count;
        } else if (op == OP_DELETE_RUN) {
            for (uint32_t k = 0; k < count; k++)
                del_indices.push_back(static_cast<uint32_t>(old_rec + k));
            old_rec += count;
        }
    });

    std::unordered_map<uint64_t, std::vector<uint32_t>> del_by_key, ins_by_key;
    for (uint32_t di : del_indices) {
        if ((size_t)(di + 1) * stride > old_size) continue;
        del_by_key[key_fn(old_data + di * stride)].push_back(di);
    }
    for (uint32_t ii : ins_indices) {
        if ((size_t)(ii + 1) * stride > new_size) continue;
        ins_by_key[key_fn(new_data + ii * stride)].push_back(ii);
    }

    std::unordered_map<uint32_t, uint32_t> remap;
    for (auto& [key, del_vec] : del_by_key) {
        auto it = ins_by_key.find(key);
        if (it == ins_by_key.end()) continue;
        auto& ins_vec = it->second;
        if (del_vec.size() == ins_vec.size()) {
            std::sort(del_vec.begin(), del_vec.end());
            std::sort(ins_vec.begin(), ins_vec.end());
            for (size_t i = 0; i < del_vec.size(); i++)
                remap[del_vec[i]] = ins_vec[i];
        }
    }
    return remap;
}

// --- Derive ID remap from merge sequence (same logic as patch tool) ---
static std::vector<uint32_t> derive_id_remap_from_merge(
    const MergeSequence& seq, size_t old_count, size_t stride)
{
    std::vector<uint32_t> id_map(old_count, NO_DATA);
    size_t old_rec = 0, new_rec = 0;
    // REPLACE keeps the entity, so it maps like MATCH (v8).
    for_each_merge_op(seq, stride, [&](uint8_t op, uint32_t count, const char*) {
        if (op == OP_MATCH_RUN || op == OP_REPLACE_RUN) {
            for (uint32_t k = 0; k < count; k++)
                if (old_rec + k < id_map.size())
                    id_map[old_rec + k] = static_cast<uint32_t>(new_rec + k);
            old_rec += count; new_rec += count;
        } else if (op == OP_INSERT_RUN) {
            new_rec += count;
        } else if (op == OP_DELETE_RUN) {
            old_rec += count;
        }
    });
    return id_map;
}

// --- Identity matching (v8) ---

// The old record of every in-order kept entity takes its new record's offset
// field, so an unchanged record compares equal (the content-hash fixup
// passes, without the hashing).
static void fixup_offsets_by_identity(char* old_recs, const char* new_recs, size_t stride, size_t field,
                                      const std::vector<uint32_t>& o, const std::vector<uint8_t>& in_order) {
    parallel_for(o.size(), [&](size_t b, size_t e, unsigned) {
        for (size_t j = b; j < e; j++)
            if (in_order[j] && o[j] != NO_DATA) memcpy(old_recs + (size_t)o[j] * stride + field, new_recs + j * stride + field, 4);
    });
}

// Offset fixups of an identity merge: only MATCH records' values matter to
// the patcher, so every other record continues the current shift and never
// splits a run.
static OffsetFixups identity_offset_fixups(const std::vector<uint32_t>& old_offsets, const char* fixed_recs, size_t stride,
                                           size_t field, const std::vector<uint8_t>& matched_old) {
    std::vector<uint32_t> fixed(old_offsets.size());
    uint32_t last = 0;
    for (size_t i = 0; i < old_offsets.size(); i++) {
        uint32_t old = old_offsets[i], cur;
        memcpy(&cur, fixed_recs + i * stride + field, 4);
        if (matched_old[i]) {
            fixed[i] = cur;
            if (old != NO_DATA && cur != NO_DATA) last = cur - old;
        } else {
            fixed[i] = old == NO_DATA ? NO_DATA : old + last;
        }
    }
    return encode_offset_fixups(old_offsets, [&](size_t i) { return fixed[i]; });
}

// The identity merge of one record family: the merge, the moved records'
// pairs and the offset fixups. old_recs must already hold the caller's
// string / foreign-id remaps; its offset field is rewritten (restore it from
// old_offsets for a child merge).
struct IdentityFamily {
    MergeSequence seq;
    OffsetFixups fixups;
    std::unordered_map<uint32_t, uint32_t> moved;
    std::string stats;
};
// An identity merge of old_recs (whose offset fields it fixed up) as a family.
static IdentityFamily family_of(IdentityMerge im, const char* old_recs, size_t stride, size_t offset_field,
                                const std::vector<uint32_t>& old_offsets) {
    IdentityFamily f;
    f.fixups = identity_offset_fixups(old_offsets, old_recs, stride, offset_field, im.matched_old);
    f.seq = std::move(im.seq);
    for (auto& [a, b] : im.moved) f.moved[a] = b;
    f.stats = "match=" + std::to_string(im.n_match) + " replace=" + std::to_string(im.n_replace) +
              " insert=" + std::to_string(im.n_insert) + " delete=" + std::to_string(im.n_delete) +
              " moved=" + std::to_string(im.moved.size());
    return f;
}
static IdentityFamily identity_family(char* old_recs, size_t old_size, const char* new_recs, size_t new_size, size_t stride,
                                      size_t offset_field, const std::vector<uint32_t>& old_offsets,
                                      const std::vector<uint32_t>& old_key, const std::vector<uint32_t>& new_key) {
    auto o = old_index_of_new(old_key, new_key);
    auto in_order = identity_in_order(o);
    fixup_offsets_by_identity(old_recs, new_recs, stride, offset_field, o, in_order);
    auto im = build_identity_merge_seq(old_recs, old_size, new_recs, new_size, stride, o, in_order);
    return family_of(std::move(im), old_recs, stride, offset_field, old_offsets);
}
// The same for a file of slots, by position (build_slot_merge_seq): every
// record's key is its index, tombstones included. Nothing moves.
static IdentityFamily slot_family(char* old_recs, size_t old_size, const char* new_recs, size_t new_size, size_t stride,
                                  size_t offset_field, const std::vector<uint32_t>& old_offsets) {
    auto im = build_slot_merge_seq(old_recs, old_size, new_recs, new_size, stride, offset_field);
    return family_of(std::move(im), old_recs, stride, offset_field, old_offsets);
}

// Both files byte-identical (the patcher then copies old and derives no remap).
static bool same_bytes(const char* a, size_t an, const char* b, size_t bn) {
    return an == bn && (an == 0 || memcmp(a, b, an) == 0);
}

// A record file serialize_merge sends as COPY_OLD (try_emit_copy_old's test,
// on the raw bytes): the patcher copies it, so every record keeps its id
// whatever the string remap makes of its fields. Its merge is then one MATCH
// of every record with no id remap and no secondary pairs, so the entry
// corrections, the street remap of the addresses, the side files and the
// POI cell index start from the ids the patcher keeps.
static bool sent_unchanged(const char* a, size_t an, const char* b, size_t bn) {
    return an > 0 && same_bytes(a, an, b, bn);
}
static MergeSequence match_all(size_t n_records) {
    MergeSequence seq;
    if (n_records) seq.add_match(static_cast<uint32_t>(n_records));
    return seq;
}

static MergeSequence merge_postcode_centroids(const MappedFileRW& old_data, const MappedFile& new_data) {
    using Row = postcode_files::LogicalCentroid;
    const auto* old_rows = reinterpret_cast<const Row*>(old_data.data);
    const auto* new_rows = reinterpret_cast<const Row*>(new_data.data);
    const size_t old_count = old_data.size / sizeof(Row), new_count = new_data.size / sizeof(Row);
    auto key = [](const Row& r) { return std::tie(r.cell_key, r.postcode_id, r.country_code); };

    // Remapping a postcode to another tier can move its row across its whole
    // cell, so look it up in the sorted new rows. A removed postcode can
    // retain a survivor's new numeric id. Keep both old candidates until
    // the strictly increasing subsequence selects which one to copy.
    std::vector<uint32_t> new_of_old(old_count, NO_DATA);
    for (size_t i = 0; i < old_count && new_count != 0; ++i) {
        const Row* found = std::lower_bound(new_rows, new_rows + new_count, key(old_rows[i]),
                                            [&](const Row& r, const auto& k) { return key(r) < k; });
        if (found != new_rows + new_count && std::memcmp(found, &old_rows[i], sizeof(Row)) == 0)
            new_of_old[i] = static_cast<uint32_t>(found - new_rows);
    }
    const auto kept = identity_in_order(new_of_old);
    std::vector<uint32_t> old_of_new(new_count, NO_DATA);
    for (size_t i = 0; i < old_count; ++i)
        if (kept[i]) old_of_new[new_of_old[i]] = static_cast<uint32_t>(i);
    return build_identity_merge_seq(old_data.data, old_data.size, new_data.data, new_data.size, sizeof(Row),
                                    old_of_new, std::vector<uint8_t>(new_count, 1)).seq;
}

// --- Per-file merge result (computed in parallel, serialized sequentially) ---
struct FileMergeResult {
    PatchFileId id;
    std::string name;
    size_t stride;
    uint64_t old_size, new_size;
    MergeSequence seq;
    OffsetFixups fixups;
    std::unordered_map<uint32_t,uint32_t> secondary_matches; // soft old→new ID map
    std::vector<uint32_t> id_remap; // derived old→new ID remap (with secondary merged in)
};

// Emit a COPY_OLD_STRIDE section (standard 6-field header, no data) iff the new
// file at new_path is byte-identical to old_path. Returns true if emitted, so
// callers do `if (try_emit_copy_old(...)) return;`. Single source of truth for
// the copy-old wire format shared by emit_raw / emit_sparse_delta /
// serialize_merge. Never short-circuits a missing or zero-size file (mmap
// returns null → same=false), so the patcher's copy from cur_dir always has a
// real source. memcmp via mmap is cheap relative to the bytes saved.
//
// A record file that feeds entry corrections merges as itself when unchanged
// (sent_unchanged), so the diff derives its dependents with the ids the
// patcher keeps.
// The merges and the side files' deltas diff the logical form of the families
// the builder writes encoded (logical_families): each dir's way pairs
// (way_files.h, the ways' records and their nodes), address files
// (addr_files.h, the address points and their footprints' logical blobs), POI
// files (R2 and V2, poi_files.h), place files (place_files.h, their logical
// stream as place_nodes.bin), postcode centroid files (postcode_files.h,
// their logical stream as postcode_centroids.bin), the postcode grid
// (postcode_grid.h, its runs as postcode_grid.bin), the postal cities
// (postal_cities.h, their rows as postal_cities.bin), side files
// (side_blocks.h, each its u32 values) and the admin geometry's slot files
// (arc_index.bin, fixed_index.h, as its slots' u32 offsets, and
// admin_polygons.bin with admin_ring_index.bin, admin_polygon_files.h, as
// their 16-byte rows) are decoded at the start into a scratch dir of their
// own, which merge_path reads them from.
static std::map<std::string, std::string>& logical_dirs() {
    static std::map<std::string, std::string> dirs;
    return dirs;
}
// A family of files the builder writes encoded and the merges diff in
// logical form. files: its logical files, which the merges and the patch's
// sections name. written: the files the builder writes for it, which a dir
// with the family holds. decode: dir's files of the family decoded into the
// logical files in `to`; false, and nothing written: dir has none of them.
// logical_size: the bytes decode writes for dir, from its files' footers and
// sizes alone; 0 for a dir without the family. Both take the family's own
// row, so families of one format share them.
struct LogicalFamily {
    const char* name;
    std::vector<const char*> files;
    std::vector<const char*> written;
    bool (*decode)(const LogicalFamily& family, const std::string& dir, const std::string& to);
    uint64_t (*logical_size)(const LogicalFamily& family, const std::string& dir);
};
// The kind of a way pair's family, by its ways file.
static const way_files::Kind& way_kind(const LogicalFamily& family) {
    return family.files[0] == std::string(way_files::STREETS.ways_file) ? way_files::STREETS : way_files::INTERPS;
}
// A file of a way pair or of the address files mapped whole, of the size
// ABSENT, which both formats take for a file the dir does not have.
struct FamilyFileMap {
    static constexpr uint64_t ABSENT = way_files::ABSENT;
    static_assert(ABSENT == addr_files::ABSENT, "the way files and the address files give an absent file one size");
    MappedFile map;
    uint64_t size;
    explicit FamilyFileMap(const std::string& path) : map{nullptr, 0}, size(ABSENT) {
        struct stat st;
        if (stat(path.c_str(), &st) != 0) return;
        map = mmap_file(path);
        if (static_cast<uint64_t>(st.st_size) != map.size) throw std::runtime_error("Cannot read " + path);
        size = map.size;
    }
    FamilyFileMap(const FamilyFileMap&) = delete;
    ~FamilyFileMap() {
        if (map.data) unmap_file(map);
    }
    const uint8_t* data() const { return reinterpret_cast<const uint8_t*>(map.data); }
    // Its last `bytes` bytes, or all of a shorter file.
    const uint8_t* end(size_t bytes) const {
        return size == ABSENT ? nullptr : data() + (size - std::min<uint64_t>(size, bytes));
    }
};
// The footers of a pair's two files.
static way_files::Footers way_footers(const way_files::Kind& kind, const FamilyFileMap& ways, const FamilyFileMap& nodes) {
    return way_files::read_footers(kind, ways.end(way_files::WAYS_FOOTER_BYTES), ways.size, nodes.end(way_files::NODES_FOOTER_BYTES),
                                   nodes.size);
}
// Decodes dir's way pair of the family, its ways file and its nodes file,
// into the ways' records and their nodes in to; false: dir has neither file.
static bool decode_way_files(const LogicalFamily& family, const std::string& dir, const std::string& to) {
    const way_files::Kind& kind = way_kind(family);
    const FamilyFileMap ways(dir + "/" + kind.ways_file), nodes(dir + "/" + kind.nodes_file);
    if (ways.size == FamilyFileMap::ABSENT && nodes.size == FamilyFileMap::ABSENT) return false;
    // A dir with one file of the pair is refused before anything is written.
    way_footers(kind, ways, nodes);
    logical_decode::ScratchFile wo(to + "/" + kind.ways_file), no(to + "/" + kind.nodes_file);
    const bool written = logical_decode::decode_way_files(kind, ways.data(), ways.size, nodes.data(), nodes.size, wo.fd(), no.fd(),
                                                          logical_decode::decode_threads());
    if (!written || !wo.flush() || !no.flush())
        throw std::runtime_error(std::string("Cannot write the decoded ") + kind.ways_file + " of " + dir);
    return true;
}
// The bytes decode_way_files writes for dir, from the two files' footers
// alone; 0 without the files.
static uint64_t way_logical_size(const LogicalFamily& family, const std::string& dir) {
    const way_files::Kind& kind = way_kind(family);
    const FamilyFileMap ways(dir + "/" + kind.ways_file), nodes(dir + "/" + kind.nodes_file);
    const way_files::LogicalSizes sizes = way_files::logical_sizes(kind, way_footers(kind, ways, nodes));
    return sizes.ways + sizes.nodes;
}
// The address files of dir, each mapped whole.
struct AddrFileMaps {
    FamilyFileMap points, vertices, index;
    explicit AddrFileMaps(const std::string& dir)
        : points(dir + "/" + addr_files::POINTS_FILE),
          vertices(dir + "/" + addr_files::VERTICES_FILE),
          index(dir + "/" + addr_files::INDEX_FILE) {}
    // Whether dir has none of the three.
    bool none() const {
        const uint64_t absent = FamilyFileMap::ABSENT;
        return points.size == absent && vertices.size == absent && index.size == absent;
    }
    // Their footers. Refuses a dir with some of the three, and footers that
    // give more footprint bytes or records than a patch indexes.
    addr_files::Footers footers() const {
        return addr_files::read_footers(points.end(addr_files::POINTS_FOOTER_BYTES), points.size,
                                        vertices.end(addr_files::VERTICES_FOOTER_BYTES), vertices.size,
                                        index.end(addr_files::INDEX_FOOTER_BYTES), index.size);
    }
};
// Decodes dir's address files, addr_points.bin, addr_vertices.bin and
// addr_index.bin, into the address points' records and their footprints'
// logical blobs in to; false: dir has none of the three.
static bool decode_addr_files(const LogicalFamily&, const std::string& dir, const std::string& to) {
    const AddrFileMaps files(dir);
    if (files.none()) return false;
    // What the footers alone refuse is refused before anything is written.
    files.footers();
    logical_decode::ScratchFile po(to + "/" + addr_files::POINTS_FILE), vo(to + "/" + addr_files::VERTICES_FILE);
    const bool written = logical_decode::decode_addr_files(files.points.data(), files.points.size, files.vertices.data(),
                                                           files.vertices.size, files.index.data(), files.index.size, po.fd(),
                                                           vo.fd(), logical_decode::decode_threads());
    if (!written || !po.flush() || !vo.flush()) throw std::runtime_error("Cannot write the decoded address files of " + dir);
    return true;
}
// The bytes decode_addr_files writes for dir, from the three files' footers
// alone; 0 without the files.
static uint64_t addr_logical_size(const LogicalFamily&, const std::string& dir) {
    const addr_files::LogicalSizes sizes = addr_files::logical_sizes(AddrFileMaps(dir).footers());
    return sizes.points + sizes.vertices;
}
// Decodes dir's POI files into to; false: dir has none.
static bool decode_poi_files(const LogicalFamily&, const std::string& dir, const std::string& to) {
    const std::string rp = dir + "/poi_records.bin", vp = dir + "/poi_vertices.bin";
    struct stat st;
    const bool has_r = stat(rp.c_str(), &st) == 0, has_v = stat(vp.c_str(), &st) == 0;
    if (!has_r && !has_v) return false;
    if (!has_r || !has_v) throw std::runtime_error(dir + " has one of poi_records.bin and poi_vertices.bin");
    MappedFile r = mmap_file(rp), v = mmap_file(vp);
    if (!r.data || !v.data) throw std::runtime_error("Cannot read the POI files of " + dir);
    logical_decode::ScratchFile ro(to + "/poi_records.bin"), vo(to + "/poi_vertices.bin");
    poi_files::decode(reinterpret_cast<const uint8_t*>(r.data), r.size, reinterpret_cast<const uint8_t*>(v.data), v.size,
                      [&](const uint8_t* rec) { ro.write(rec, poi_files::LOGICAL_STRIDE); },
                      [&](const uint8_t* p, size_t n) { vo.write(p, n); }, true);
    unmap_file(r);
    unmap_file(v);
    if (!ro.flush() || !vo.flush()) throw std::runtime_error("Cannot write the decoded POI files of " + dir);
    return true;
}
// The bytes decode_poi_files writes for dir, from poi_records.bin's footer
// alone; 0 without the file.
static uint64_t poi_logical_size(const LogicalFamily&, const std::string& dir) {
    const std::string rp = dir + "/poi_records.bin";
    struct stat st;
    if (stat(rp.c_str(), &st) != 0) return 0;
    MappedFile r = mmap_file(rp);
    if (static_cast<uint64_t>(st.st_size) != r.size) throw std::runtime_error("Cannot read " + rp);
    const poi_files::Footer ft = poi_files::read_footer(
        reinterpret_cast<const uint8_t*>(r.data) + r.size - std::min<size_t>(r.size, poi_files::FOOTER_BYTES), r.size);
    unmap_file(r);
    return ft.rows * poi_files::LOGICAL_STRIDE + ft.logical_vertex_bytes;
}
// Decodes dir's place files into to's place_nodes.bin, their logical stream;
// false: dir has none.
static bool decode_place_files(const LogicalFamily&, const std::string& dir, const std::string& to) {
    const std::string names[] = {place_files::CELLS_FILE, place_files::NODES_FILE, place_files::HIDDEN_FILE};
    MappedFile m[3];
    int has = 0;
    for (int k = 0; k < 3; k++) {
        struct stat st;
        if (stat((dir + "/" + names[k]).c_str(), &st) != 0) {
            m[k] = {nullptr, 0};
            continue;
        }
        has++;
        m[k] = mmap_file(dir + "/" + names[k]);
        if (static_cast<uint64_t>(st.st_size) != m[k].size) throw std::runtime_error("Cannot read " + dir + "/" + names[k]);
    }
    if (!has) return false;
    if (has != 3) throw std::runtime_error(dir + " has some of the place files");
    auto u8 = [](const MappedFile& f) { return reinterpret_cast<const uint8_t*>(f.data); };
    logical_decode::ScratchFile o(to + "/" + place_files::NODES_FILE);
    place_files::decode(u8(m[0]), m[0].size, u8(m[1]), m[1].size, u8(m[2]), m[2].size,
                        [&](const place_files::LogicalPlace& p) { o.write(&p, place_files::LOGICAL_STRIDE); });
    for (MappedFile& f : m)
        if (f.data) unmap_file(f);
    if (!o.flush()) throw std::runtime_error("Cannot write the decoded place files of " + dir);
    return true;
}
// The bytes decode_place_files writes for dir, from place_nodes.bin's and
// place_hidden.bin's footers alone; 0 without place_nodes.bin.
static uint64_t place_logical_size(const LogicalFamily&, const std::string& dir) {
    const std::string np = dir + "/" + place_files::NODES_FILE, hp = dir + "/" + place_files::HIDDEN_FILE;
    struct stat st;
    if (stat(np.c_str(), &st) != 0) return 0;
    MappedFile n = mmap_file(np);
    if (static_cast<uint64_t>(st.st_size) != n.size) throw std::runtime_error("Cannot read " + np);
    const place_files::Footer f = place_files::read_footer(
        reinterpret_cast<const uint8_t*>(n.data) + n.size - std::min<size_t>(n.size, place_files::FOOTER_BYTES), n.size);
    unmap_file(n);
    uint64_t hidden = 0;
    if (stat(hp.c_str(), &st) == 0) {
        MappedFile h = mmap_file(hp);
        if (static_cast<uint64_t>(st.st_size) != h.size) throw std::runtime_error("Cannot read " + hp);
        const auto* bytes = reinterpret_cast<const uint8_t*>(h.data);
        uint8_t tail[place_files::HIDDEN_FOOTER_BYTES] = {};
        if (h.size >= place_files::HIDDEN_FOOTER_BYTES) std::memcpy(tail, bytes + h.size - place_files::HIDDEN_FOOTER_BYTES, sizeof tail);
        if (h.data) unmap_file(h);
        hidden = place_files::read_hidden_footer(tail, st.st_size).rows;
    }
    return place_files::LOGICAL_STRIDE * (uint64_t{f.rows} + hidden);
}

static bool uses_cities_place_grid(const std::string& dir) {
    if (dir.empty()) return false;
    MappedFile nodes = mmap_file(dir + "/" + place_files::NODES_FILE);
    if (!nodes.data) return false;
    const auto* bytes = reinterpret_cast<const uint8_t*>(nodes.data);
    const auto footer = place_files::read_footer(bytes + nodes.size - std::min<size_t>(nodes.size, place_files::FOOTER_BYTES),
                                                  nodes.size);
    const bool cities = footer.blocks && place_files::read_entry(bytes + footer.table_at).k == place_files::CITIES_GRID_K;
    unmap_file(nodes);
    return cities;
}
// Decodes dir's postcode centroid files into to's postcode_centroids.bin,
// their logical stream; false: dir has neither. Refuses a dir with one.
static bool decode_postcode_files(const LogicalFamily&, const std::string& dir, const std::string& to) {
    const std::string names[] = {postcode_files::CENTROIDS_FILE, postcode_files::CELLS_FILE};
    int has = 0;
    for (const std::string& name : names) {
        struct stat st;
        has += stat((dir + "/" + name).c_str(), &st) == 0;
    }
    if (!has) return false;
    if (has != 2) throw std::runtime_error(dir + " has one of postcode_centroids.bin and postcode_centroid_cells.bin");
    const std::vector<char> centroids = read_file(dir + "/" + names[0]), cells = read_file(dir + "/" + names[1]);
    auto u8 = [](const std::vector<char>& v) { return reinterpret_cast<const uint8_t*>(v.data()); };
    logical_decode::ScratchFile o(to + "/" + postcode_files::CENTROIDS_FILE);
    postcode_files::decode(u8(centroids), centroids.size(), u8(cells), cells.size(),
                           [&](const postcode_files::LogicalCentroid& c) { o.write(&c, postcode_files::LOGICAL_STRIDE); });
    if (!o.flush()) throw std::runtime_error("Cannot write the decoded postcode centroid files of " + dir);
    return true;
}
// The bytes decode_postcode_files writes for dir, from postcode_centroids.bin's
// footer alone; 0 without the files.
static uint64_t postcode_logical_size(const LogicalFamily&, const std::string& dir) {
    const std::string cp = dir + "/" + postcode_files::CENTROIDS_FILE;
    struct stat st;
    if (stat(cp.c_str(), &st) != 0) return 0;
    MappedFile m = mmap_file(cp);
    if (static_cast<uint64_t>(st.st_size) != m.size) throw std::runtime_error("Cannot read " + cp);
    const postcode_files::Footer f = postcode_files::read_footer(
        reinterpret_cast<const uint8_t*>(m.data) + m.size - std::min<size_t>(m.size, postcode_files::FOOTER_BYTES), m.size);
    unmap_file(m);
    return postcode_files::logical_size(f);
}
// Decodes dir's postcode grid into to's postcode_grid.bin, its logical
// stream; false: dir has none.
static bool decode_grid_file(const LogicalFamily&, const std::string& dir, const std::string& to) {
    const std::string path = dir + "/" + postcode_grid::FILE_NAME;
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return false;
    const std::vector<char> file = read_file(path);
    if (file.size() != static_cast<uint64_t>(st.st_size)) throw std::runtime_error("Cannot read " + path);
    logical_decode::ScratchFile o(to + "/" + postcode_grid::FILE_NAME);
    postcode_grid::decode(reinterpret_cast<const uint8_t*>(file.data()), file.size(),
                          [&](const postcode_grid::LogicalRow& r) { o.write(&r, postcode_grid::LOGICAL_STRIDE); });
    if (!o.flush()) throw std::runtime_error("Cannot write the decoded postcode grid of " + dir);
    return true;
}
// The bytes decode_grid_file writes for dir, from postcode_grid.bin's footer
// alone; 0 without the file.
static uint64_t grid_logical_size(const LogicalFamily&, const std::string& dir) {
    const std::string path = dir + "/" + postcode_grid::FILE_NAME;
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return 0;
    MappedFile m = mmap_file(path);
    if (static_cast<uint64_t>(st.st_size) != m.size) throw std::runtime_error("Cannot read " + path);
    const postcode_grid::Footer f = postcode_grid::read_footer(
        reinterpret_cast<const uint8_t*>(m.data) + m.size - std::min<size_t>(m.size, postcode_grid::FOOTER_BYTES), m.size);
    unmap_file(m);
    return postcode_grid::logical_size(f);
}
// Decodes dir's postal cities into to's postal_cities.bin, their logical
// stream; false: dir has none.
static bool decode_postal_file(const LogicalFamily&, const std::string& dir, const std::string& to) {
    const std::string path = dir + "/" + postal_cities::FILE_NAME;
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return false;
    const std::vector<char> file = read_file(path);
    if (file.size() != static_cast<uint64_t>(st.st_size)) throw std::runtime_error("Cannot read " + path);
    logical_decode::ScratchFile o(to + "/" + postal_cities::FILE_NAME);
    postal_cities::decode(reinterpret_cast<const uint8_t*>(file.data()), file.size(),
                          [&](const postal_cities::LogicalRow& r) { o.write(&r, postal_cities::LOGICAL_STRIDE); });
    if (!o.flush()) throw std::runtime_error("Cannot write the decoded postal cities of " + dir);
    return true;
}
// The bytes decode_postal_file writes for dir, from postal_cities.bin's
// footer alone; 0 without the file.
static uint64_t postal_logical_size(const LogicalFamily&, const std::string& dir) {
    const std::string path = dir + "/" + postal_cities::FILE_NAME;
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return 0;
    MappedFile m = mmap_file(path);
    if (static_cast<uint64_t>(st.st_size) != m.size) throw std::runtime_error("Cannot read " + path);
    const postal_cities::Footer f = postal_cities::read_footer(
        reinterpret_cast<const uint8_t*>(m.data) + m.size - std::min<size_t>(m.size, postal_cities::FOOTER_BYTES), m.size);
    unmap_file(m);
    return postal_cities::logical_size(f);
}
// Decodes dir's side file, the family's one file, into its values in to;
// false: dir has no such file.
static bool decode_side_file(const LogicalFamily& family, const std::string& dir, const std::string& to) {
    const char* name = family.files[0];
    const std::string path = dir + "/" + name;
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return false;
    MappedFile m = mmap_file(path);
    if (static_cast<uint64_t>(st.st_size) != m.size) throw std::runtime_error("Cannot read " + path);
    logical_decode::ScratchFile o(to + "/" + name);
    side_blocks::decode(name, reinterpret_cast<const uint8_t*>(m.data), m.size,
                        [&](const uint32_t* values, size_t count) { o.write(values, 4 * count); });
    unmap_file(m);
    if (!o.flush()) throw std::runtime_error("Cannot write the decoded " + path);
    return true;
}
// The bytes decode_side_file writes for dir, from the file's footer alone; 0
// without the file.
static uint64_t side_logical_size(const LogicalFamily& family, const std::string& dir) {
    const char* name = family.files[0];
    const std::string path = dir + "/" + name;
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return 0;
    MappedFile m = mmap_file(path);
    if (static_cast<uint64_t>(st.st_size) != m.size) throw std::runtime_error("Cannot read " + path);
    const side_blocks::Footer f = side_blocks::read_footer(
        name, reinterpret_cast<const uint8_t*>(m.data) + m.size - std::min<size_t>(m.size, side_blocks::FOOTER_BYTES), m.size);
    unmap_file(m);
    return f.logical_bytes();
}
// Decodes dir's arc_index.bin (fixed_index.h: each slot's block offset,
// then arc_vertices.bin's size) into its slots' u32 offsets in to, refusing
// an end other than arc_vertices.bin's size; false: dir has no such file.
static bool decode_arc_index_file(const LogicalFamily& family, const std::string& dir, const std::string& to) {
    const char* name = family.files[0];
    const std::string path = dir + "/" + name;
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return false;
    MappedFile m = mmap_file(path);
    if (static_cast<uint64_t>(st.st_size) != m.size) throw std::runtime_error("Cannot read " + path);
    struct stat vs;
    const uint64_t vertices = stat((dir + "/arc_vertices.bin").c_str(), &vs) == 0 ? static_cast<uint64_t>(vs.st_size) : 0;
    logical_decode::ScratchFile o(to + "/" + name);
    uint32_t held = 0;
    bool any = false;
    fixed_index::decode(reinterpret_cast<const uint8_t*>(m.data), m.size, [&](uint32_t v) {
        if (any) o.write(&held, 4);
        held = v;
        any = true;
    });
    if (m.data) unmap_file(m);
    if (!any) throw std::runtime_error("Malformed fixed index: " + path + " holds no values, not even its end");
    if (held != vertices)
        throw std::runtime_error("Malformed fixed index: " + path + " ends at " + std::to_string(held) + ", arc_vertices.bin holds " +
                                 std::to_string(vertices) + " bytes");
    if (!o.flush()) throw std::runtime_error("Cannot write the decoded " + path);
    return true;
}
// The bytes decode_arc_index_file writes for dir, 4 a slot, from the file's
// footer alone; 0 without the file.
static uint64_t arc_index_logical_size(const LogicalFamily& family, const std::string& dir) {
    const std::string path = dir + "/" + family.files[0];
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return 0;
    MappedFile m = mmap_file(path);
    if (static_cast<uint64_t>(st.st_size) != m.size) throw std::runtime_error("Cannot read " + path);
    const uint8_t* tail = m.size >= fixed_index::FOOTER_BYTES ? reinterpret_cast<const uint8_t*>(m.data) + m.size - fixed_index::FOOTER_BYTES : nullptr;
    const fixed_index::Footer f = fixed_index::read_footer(tail, m.size);
    if (m.data) unmap_file(m);
    if (f.count == 0) throw std::runtime_error("Malformed fixed index: " + path + " holds no values, not even its end");
    return 4 * (uint64_t(f.count) - 1);
}
// Decodes dir's admin_polygons.bin and admin_ring_index.bin
// (admin_polygon_files.h) into their 16-byte rows in to, refusing a ring index
// that ends elsewhere than admin_rings.bin; false: dir has no such file.
static bool decode_polygon_files(const LogicalFamily& family, const std::string& dir, const std::string& to) {
    const char* name = family.files[0];
    const std::string path = dir + "/" + name, ipath = dir + "/" + family.written[1];
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return false;
    MappedFile m = mmap_file(path), ix = mmap_file(ipath);
    struct stat rs;
    const uint64_t rings = stat((dir + "/admin_rings.bin").c_str(), &rs) == 0 ? static_cast<uint64_t>(rs.st_size) : 0;
    logical_decode::ScratchFile o(to + "/" + name);
    admin_polygon_files::decode(reinterpret_cast<const uint8_t*>(m.data), m.size, reinterpret_cast<const uint8_t*>(ix.data), ix.size, rings,
                                [&](const uint8_t* row) { o.write(row, admin_polygon_files::ROW); });
    if (m.data) unmap_file(m);
    if (ix.data) unmap_file(ix);
    if (!o.flush()) throw std::runtime_error("Cannot write the decoded " + path);
    return true;
}
// The bytes decode_polygon_files writes for dir, 16 a record, from the code
// table alone; 0 without the file.
static uint64_t polygon_logical_size(const LogicalFamily& family, const std::string& dir) {
    const std::string path = dir + "/" + family.files[0];
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return 0;
    MappedFile m = mmap_file(path);
    const uint8_t* tail = m.size >= admin_polygon_files::COUNT_BYTES ? reinterpret_cast<const uint8_t*>(m.data) + m.size - admin_polygon_files::COUNT_BYTES : nullptr;
    const admin_polygon_files::Table t = admin_polygon_files::read_table(tail, m.size);
    if (m.data) unmap_file(m);
    return admin_polygon_files::ROW * t.records;
}
static std::vector<LogicalFamily> encoded_logical_families() {
    std::vector<LogicalFamily> f = {
        {"streets", {"street_ways.bin", "street_nodes.bin"}, {"street_ways.bin", "street_nodes.bin"}, decode_way_files, way_logical_size},
        {"interps", {"interp_ways.bin", "interp_nodes.bin"}, {"interp_ways.bin", "interp_nodes.bin"}, decode_way_files, way_logical_size},
        {"addr",
         {addr_files::POINTS_FILE, addr_files::VERTICES_FILE},
         {addr_files::POINTS_FILE, addr_files::VERTICES_FILE, addr_files::INDEX_FILE},
         decode_addr_files,
         addr_logical_size},
        {"poi", {"poi_records.bin", "poi_vertices.bin"}, {"poi_records.bin", "poi_vertices.bin"}, decode_poi_files, poi_logical_size},
        {"places",
         {place_files::NODES_FILE},
         {place_files::CELLS_FILE, place_files::NODES_FILE, place_files::HIDDEN_FILE},
         decode_place_files,
         place_logical_size},
        {"postcodes",
         {postcode_files::CENTROIDS_FILE},
         {postcode_files::CENTROIDS_FILE, postcode_files::CELLS_FILE},
         decode_postcode_files,
         postcode_logical_size},
        {"grid", {postcode_grid::FILE_NAME}, {postcode_grid::FILE_NAME}, decode_grid_file, grid_logical_size},
        {"postal", {postal_cities::FILE_NAME}, {postal_cities::FILE_NAME}, decode_postal_file, postal_logical_size},
    };
    for (const side_blocks::SideFile& s : side_blocks::SIDE_FILES)
        f.push_back({s.family, {s.file}, {s.file}, decode_side_file, side_logical_size});
    // The admin geometry's slot files, which group 7 merges by slot; their
    // blocks (arc_vertices.bin, admin_rings.bin) are read where they sit.
    f.push_back({"arc_index", {"arc_index.bin"}, {"arc_index.bin"}, decode_arc_index_file, arc_index_logical_size});
    // admin_polygons.bin's rows are its logical file; the ring index is written beside it.
    f.push_back({"polygons", {admin_polygon_files::FILE_NAME}, {admin_polygon_files::FILE_NAME, admin_polygon_files::RING_INDEX},
                 decode_polygon_files, polygon_logical_size});
    return f;
}
static const std::vector<LogicalFamily>& logical_families() {
    static const std::vector<LogicalFamily> f = encoded_logical_families();
    return f;
}
static bool is_logical_file(const std::string& name) {
    for (const LogicalFamily& f : logical_families())
        for (const char* file : f.files)
            if (name == file) return true;
    return false;
}
// The file a merge reads for name in dir: the decoded one for a logical
// family's file.
static std::string merge_path(const std::string& dir, const std::string& name) {
    if (is_logical_file(name)) {
        auto it = logical_dirs().find(dir);
        if (it != logical_dirs().end()) return it->second + "/" + name;
    }
    return dir + "/" + name;
}
// Decodes dir's files of every logical family into the dir `to`, each family
// on a thread of its own: per family, whether dir has it.
static std::vector<char> decode_logical_families(const std::string& dir, const std::string& to) {
    const std::vector<LogicalFamily>& families = logical_families();
    std::vector<char> has(families.size(), 0);
    parallel_for(
        families.size(),
        [&](size_t begin, size_t end, unsigned) {
            for (size_t f = begin; f < end; f++) has[f] = families[f].decode(families[f], dir, to);
        },
        static_cast<unsigned>(families.size()));
    return has;
}
// Decodes dir's logical families into to (a new dir); false: dir has none.
static bool decode_logical_files(const std::string& dir, const std::string& to) {
    if (mkdir(to.c_str(), 0700) != 0) throw std::runtime_error("Cannot create " + to);
    const std::vector<char> has = decode_logical_families(dir, to);
    return std::find(has.begin(), has.end(), 1) != has.end();
}
// geocoder-diff --decode-logical: the logical files a diff of dir reads, into
// out (made, or empty), and nothing for a family dir lacks. Refuses a family
// whose decoded bytes are not what its logical_size gives.
static int decode_logical(const std::string& dir, const std::string& out) {
    if (!std::filesystem::is_directory(dir)) throw std::runtime_error("Not a dir: " + dir);
    std::filesystem::create_directories(out);
    if (!std::filesystem::is_empty(out)) throw std::runtime_error("Output dir is not empty: " + out);
    const std::vector<LogicalFamily>& families = logical_families();
    const std::vector<char> has = decode_logical_families(dir, out);
    for (size_t f = 0; f < families.size(); f++) {
        if (!has[f]) {
            std::cerr << "  " << families[f].name << ": none" << std::endl;
            continue;
        }
        uint64_t written = 0;
        for (const char* file : families[f].files) {
            struct stat st;
            if (stat((out + "/" + file).c_str(), &st) != 0) throw std::runtime_error("Cannot read " + out + "/" + file);
            written += static_cast<uint64_t>(st.st_size);
        }
        const uint64_t expected = families[f].logical_size(families[f], dir);
        if (written != expected)
            throw std::runtime_error(std::string(families[f].name) + " of " + dir + " decodes to " + std::to_string(written) +
                                     " bytes, its files give " + std::to_string(expected));
        std::cerr << "  " << families[f].name << ": " << written << " logical bytes" << std::endl;
    }
    return 0;
}

// The bytes of the pool map_string_pool decodes from the tier file at path,
// from its footer alone; 0 without the file.
static uint64_t string_pool_size(const std::string& path) {
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return 0;
    MappedFile f = mmap_file(path);
    if (static_cast<uint64_t>(st.st_size) != f.size) throw std::runtime_error("Cannot read " + path);
    const uint64_t pool = string_files::read_footer(reinterpret_cast<const uint8_t*>(f.data), f.size, path).raw_size;
    unmap_file(f);
    return pool;
}
// geocoder-diff --logical-size: two numbers on stdout, from dir's file sizes
// and footers alone, by which a caller that runs diffs side by side budgets
// them. The bytes a diff maps for dir's record files: every .bin of dir but
// its string tiers at its size, the written files of a logical family at the
// family's logical size instead. And the bytes a diff writes to scratch for
// dir, which stay on the volume while it runs: the logical files of its
// families and the pool of each string tier where the diff of a dir that
// ships none finds one (load_tiers: dir, ../full, ../../full, an empty pool
// as none).
static int logical_size(const std::string& dir) {
    if (!std::filesystem::is_directory(dir)) throw std::runtime_error("Not a dir: " + dir);
    uint64_t mapped = 0, scratch = 0;
    const auto parent = name_parent(dir);
    for (const LogicalFamily& f : logical_families()) {
        uint64_t logical = f.logical_size(f, dir);
        if (parent && f.files.front() == std::string(patch_file_names[static_cast<uint32_t>(parent->records)])) {
            logical += f.logical_size(f, parent->dir);
        }
        mapped += logical;
        scratch += logical;
    }
    auto is_written_file = [](const std::string& name) {
        for (const LogicalFamily& f : logical_families())
            for (const char* file : f.written)
                if (name == file) return true;
        return false;
    };
    for (const auto& e : std::filesystem::directory_iterator(dir)) {
        const std::string name = e.path().filename().string();
        if (!has_suffix(name, ".bin") || !e.is_regular_file() || is_written_file(name)) continue;
        if (std::find(std::begin(STRING_TIER_FILES), std::end(STRING_TIER_FILES), name) != std::end(STRING_TIER_FILES)) continue;
        mapped += e.file_size();
    }
    for (size_t t = 0; t < STRING_TIER_COUNT; ++t) {
        for (const auto& path : tier_paths(dir, parent, t)) {
            const uint64_t pool = string_pool_size(path);
            if (pool == 0) continue;
            scratch += pool;
            break;
        }
    }
    std::cout << mapped << " " << scratch << std::endl;
    return 0;
}

// A string tier's pool, as the diff reads it: the file at path (FCC4,
// string_files.h) decoded into the scratch file `to` and mapped, as mmap_file
// maps a file: {nullptr, 0} for a missing file or an empty pool. The scratch
// file goes at once; its pages stay until the pool is unmapped.
static MappedFile map_string_pool(const std::string& path, const std::string& to) {
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return {nullptr, 0};
    MappedFile f = mmap_file(path);
    {
        logical_decode::ScratchFile o(to);
        string_files::decode(
            reinterpret_cast<const uint8_t*>(f.data), f.size, [&](const char* p, size_t n) { o.write(p, n); }, path);
        if (!o.flush()) throw std::runtime_error("Cannot write the decoded pool of " + path);
    }
    unmap_file(f);
    MappedFile pool = mmap_file(to);
    unlink(to.c_str());
    return pool;
}

// A string tier file's hash (string_tier_file_hash): the strings section's
// check of a shipped tier, old and new.
static uint64_t string_tier_file_hash_of(const std::string& path) {
    MappedFile f = mmap_file(path);
    if (!f.data) throw std::runtime_error("Cannot read " + path);
    const uint64_t h = string_tier_file_hash(reinterpret_cast<const uint8_t*>(f.data), f.size, path);
    unmap_file(f);
    return h;
}

static bool try_emit_copy_old(std::vector<char>& patch, uint32_t fid,
                              const std::string& old_path, const std::string& new_path,
                              uint64_t old_size, uint64_t new_size, const char* log_name) {
    if (old_size != new_size || new_size == 0) return false;
    auto om = mmap_file(old_path);
    auto nm = mmap_file(new_path);
    bool same = om.data && nm.data &&
                memcmp(om.data, nm.data, (size_t)new_size) == 0;
    if (om.data) unmap_file(om);
    if (nm.data) unmap_file(nm);
    if (!same) return false;
    uint32_t stride = COPY_OLD_STRIDE, nfix = 0;
    uint64_t ds = 0;
    auto w = [&](const void* d, size_t s) {
        patch.insert(patch.end(), (const char*)d, (const char*)d + s);
    };
    w(&fid, 4); w(&stride, 4); w(&old_size, 8); w(&new_size, 8); w(&nfix, 4); w(&ds, 8);
    std::cerr << "  " << log_name << ": unchanged (copy old, "
              << new_size << " bytes saved)" << std::endl;
    return true;
}

// The string remap as the patcher applies it: the diff's per-string map, but
// for the moved strings the strings section didn't send as pairs (more than
// its cap), whose old offsets the patcher's remap keeps. The merges' records
// that hold them carry their new values as string fixups (string_fixups_of),
// each merge's within fixup_limits, and the side files' values that hold them
// arrive as changes.
class PatcherStringRemap {
public:
    PatcherStringRemap(const SortedU32Map& full, std::vector<SortedU32Map::Pair> unsent, StringFixupLimits fixup_limits)
        : full_(full), unsent_(std::move(unsent)), fixup_limits_(fixup_limits) {}
    uint32_t map(uint32_t v) const { return unsent_.find(v) ? v : full_.map(v); }
    bool sent_every_pair() const { return unsent_.size() == 0; }
    StringFixupLimits fixup_limits() const { return fixup_limits_; }

private:
    const SortedU32Map& full_;
    SortedU32Map unsent_;
    StringFixupLimits fixup_limits_;
};

// A merge's string fixups: the new value of each string field of its MATCH
// records that the patcher's string remap maps elsewhere, which only a moved
// string the strings section didn't send as a pair does (a MATCH record is
// the old one with the diff's remap). Reads the original old file, which the
// merge remapped in its own copy, and the new one in order, and only when
// the strings section left pairs out. Refuses fixups past the limits, which
// the section's header could not give.
static StringFixups string_fixups_of(const FileMergeResult& r, const std::string& old_dir, const std::string& new_dir,
                                     const PatcherStringRemap& strings) {
    StringFixups fixups(r.name, strings.fixup_limits());
    const std::vector<size_t> fields = string_field_offsets(r.id);
    if (strings.sent_every_pair() || fields.empty() || r.old_size == 0 || r.new_size == 0) return fixups;
    MappedFile old_m = mmap_file(merge_path(old_dir, r.name)), new_m = mmap_file(merge_path(new_dir, r.name));
    if (old_m.size != r.old_size || new_m.size != r.new_size)
        throw std::runtime_error("String fixups of " + r.name + ": the files are not the ones merged");
    madvise(const_cast<char*>(old_m.data), old_m.size, MADV_SEQUENTIAL);
    madvise(const_cast<char*>(new_m.data), new_m.size, MADV_SEQUENTIAL);
    uint64_t oi = 0, ni = 0;
    for_each_merge_op(r.seq, r.stride, [&](uint8_t op, uint32_t count, const char*) {
        if (op == OP_MATCH_RUN) {
            for (uint64_t k = 0; k < count; k++) {
                const char* o = old_m.data + (oi + k) * r.stride;
                const char* n = new_m.data + (ni + k) * r.stride;
                for (size_t f = 0; f < fields.size(); f++) {
                    uint32_t ov, nv;
                    memcpy(&ov, o + fields[f], 4);
                    memcpy(&nv, n + fields[f], 4);
                    if (strings.map(ov) != nv) fixups.add((oi + k) * fields.size() + f, nv);
                }
            }
        }
        if (op != OP_INSERT_RUN) oi += count;
        if (op != OP_DELETE_RUN) ni += count;
    });
    unmap_file(old_m);
    unmap_file(new_m);
    return fixups;
}

// The hash section (OLD_FILE_HASH_MARKER) of a file of HASHED_OLD_FILES as
// old_dir holds it; none for a file the dir lacks.
static void append_old_file_hash(std::vector<char>& patch, const std::string& old_dir, PatchFileId file) {
    const std::string path = old_dir + "/" + patch_file_names[static_cast<uint32_t>(file)];
    struct stat st;
    if (stat(path.c_str(), &st) != 0) return;
    MappedFile f = mmap_file(path);
    if (!f.data) throw std::runtime_error("Cannot read " + path);
    const uint64_t h = lane_hash(f.data, f.size);
    unmap_file(f);
    const uint32_t marker = OLD_FILE_HASH_MARKER, fid = static_cast<uint32_t>(file);
    patch.insert(patch.end(), reinterpret_cast<const char*>(&marker), reinterpret_cast<const char*>(&marker) + 4);
    patch.insert(patch.end(), reinterpret_cast<const char*>(&fid), reinterpret_cast<const char*>(&fid) + 4);
    patch.insert(patch.end(), reinterpret_cast<const char*>(&h), reinterpret_cast<const char*>(&h) + 8);
}

// Serialize a pre-computed merge result into the patch buffer. Refuses
// offset fixups past offset_limits, which the section's header could not
// give, before writing a byte of the section.
static void serialize_merge(std::vector<char>& patch, const FileMergeResult& r, const std::string& old_dir,
                            const std::string& new_dir, const PatcherStringRemap& strings,
                            OffsetFixupLimits offset_limits, bool allow_copy = true) {
    auto wv = [&](const void* data, size_t size) {
        patch.insert(patch.end(), (const char*)data, (const char*)data + size);
    };
    SEC("merge:" << r.name);
    // Unchanged short-circuit: emit a copy-old marker instead of the merge
    // sequence when the file is byte-identical to old. The merge runs after
    // upstream fixups (string-pool remap, vertex_offset rewrites) that can
    // perturb the byte-merge into emitting ops for a file that is in fact
    // identical (addr_vertices / street_nodes were byte-equal yet encoded
    // ~0.1 MiB each on a same-PBF planet diff). Skipped automatically when
    // either file isn't present at <dir>/<name> (mmap returns null).
    if (allow_copy && !old_dir.empty() &&
        try_emit_copy_old(patch, static_cast<uint32_t>(r.id),
                          merge_path(old_dir, r.name), merge_path(new_dir, r.name),
                          r.old_size, r.new_size, r.name.c_str()))
        return;
    uint32_t fid = static_cast<uint32_t>(r.id);
    uint32_t st = static_cast<uint32_t>(r.stride);
    const OffsetFixups& f = r.fixups;
    check_offset_fixups(f, r.name, offset_limits);
    uint32_t runs_size = static_cast<uint32_t>(f.runs.size());
    uint32_t values_size = static_cast<uint32_t>(f.values.size());
    wv(&fid, 4); wv(&st, 4); wv(&r.old_size, 8); wv(&r.new_size, 8);
    wv(&f.n_runs, 4); wv(&f.n_values, 4); wv(&runs_size, 4); wv(&values_size, 4);
    patch.insert(patch.end(), f.runs.begin(), f.runs.end());
    patch.insert(patch.end(), f.values.begin(), f.values.end());
    const StringFixups string_fixups = string_fixups_of(r, old_dir, new_dir, strings);
    const uint32_t n_string_fixups = string_fixups.count(), string_fixups_size = string_fixups.size();
    wv(&n_string_fixups, 4); wv(&string_fixups_size, 4);
    patch.insert(patch.end(), string_fixups.bytes().begin(), string_fixups.bytes().end());
    if (n_string_fixups > 0)
        std::cerr << "  " << r.name << ": " << n_string_fixups << " string fixups (" << string_fixups_size << " bytes)"
                  << std::endl;
    uint64_t ss = r.seq.data.size();
    wv(&ss, 8);
    patch.insert(patch.end(), r.seq.data.begin(), r.seq.data.end());
}

static std::mutex log_mutex;
// The RSS once `after` is done. Written under log_mutex like every line the
// merge threads log, so lines of threads running at once never split.
static void log_rss(const char* after) {
    const size_t mb = get_rss_mb();
    std::lock_guard<std::mutex> lock(log_mutex);
    std::cerr << "  RSS after " << after << ": " << mb << " MiB" << std::endl;
}
static void log_merge(const FileMergeResult& r) {
    // Ops and records per op kind (MATCH / INSERT / DELETE / REPLACE).
    uint64_t ops[4] = {}, recs[4] = {};
    if (r.stride > 0)
        for_each_merge_op(r.seq, r.stride, [&](uint8_t op, uint32_t count, const char*) {
            if (op < 4) { ops[op]++; recs[op] += count; }
        });
    std::lock_guard<std::mutex> lock(log_mutex);
    std::cerr << "  " << r.name << ": seq=" << r.seq.data.size()
              << " fixup_runs=" << r.fixups.n_runs << " fixup_values=" << r.fixups.n_values
              << " fixup_bytes=" << r.fixups.runs.size() + r.fixups.values.size()
              << " (" << std::fixed << std::setprecision(2)
              << (r.new_size > 0 ? r.seq.data.size() * 100.0 / r.new_size : 0) << "%)"
              << " ops m/i/d/r=" << ops[0] << "/" << ops[1] << "/" << ops[2] << "/" << ops[3]
              << " recs m/i/d/r=" << recs[0] << "/" << recs[1] << "/" << recs[2] << "/" << recs[3] << std::endl;
}

// --- Write helpers ---
static void wval(std::vector<char>& buf, const void* data, size_t size) {
    buf.insert(buf.end(), (const char*)data, (const char*)data + size);
}

// A full replacement's head (stride 0, no fixups), the new file's new_size
// bytes to follow it: emit_raw's sections, and an empty admin geometry file's.
static void write_full_replacement_head(std::vector<char>& buf, uint32_t fid, uint64_t old_size, uint64_t new_size) {
    const uint32_t stride = 0, nfix = 0;
    wval(buf, &fid, 4);
    wval(buf, &stride, 4);
    wval(buf, &old_size, 8);
    wval(buf, &new_size, 8);
    wval(buf, &nfix, 4);
    wval(buf, &new_size, 8);
}

// Appends n (u32) and rm's n pairs ascending by old id, as the patcher reads
// remap pairs where they sit (SortedTable); returns n.
static uint32_t append_remap_pairs(std::vector<char>& buf, const std::unordered_map<uint32_t, uint32_t>& rm) {
    std::vector<RemapPair> pairs;
    pairs.reserve(rm.size());
    for (const auto& [o, n] : rm) pairs.push_back({o, n});
    std::sort(pairs.begin(), pairs.end(), [](RemapPair a, RemapPair b) { return a.from < b.from; });
    const uint32_t count = static_cast<uint32_t>(pairs.size());
    wval(buf, &count, 4);
    wval(buf, pairs.data(), pairs.size() * sizeof(RemapPair));
    return count;
}

// The client files of a variant dir (see CLIENT_FILES_MARKER), sorted by name,
// the inline ones' bytes read into `contents`. Fails on a file no patch section
// can reproduce, so a new builder output can never be silently dropped from
// patched installs.
static std::vector<ClientFile> list_client_files(const std::string& dir, std::list<std::vector<char>>& contents) {
    std::unordered_set<std::string> section_files(std::begin(patch_file_names), std::end(patch_file_names));
    section_files.insert(std::begin(PLACE_SIDE_FILES), std::end(PLACE_SIDE_FILES));
    section_files.insert(std::begin(POSTCODE_SIDE_FILES), std::end(POSTCODE_SIDE_FILES));
    section_files.insert(std::begin(ADDR_SIDE_FILES), std::end(ADDR_SIDE_FILES));
    section_files.insert(std::begin(POLYGON_SIDE_FILES), std::end(POLYGON_SIDE_FILES));
    // Ids that name no file name none of a dir's.
    for (uint32_t id = 0; id < uint32_t(PatchFileId::COUNT); id++)
        if (names_no_file(id)) section_files.erase(patch_file_names[id]);
    std::vector<ClientFile> files;
    DIR* d = opendir(dir.c_str());
    if (!d) throw std::runtime_error("Cannot read " + dir);
    while (struct dirent* e = readdir(d)) {
        std::string name = e->d_name;
        if (!is_client_file(name)) continue;
        std::string path = dir + "/" + name;
        struct stat st;
        if (stat(path.c_str(), &st) != 0 || !S_ISREG(st.st_mode)) continue;
        ClientFile f{name, static_cast<uint64_t>(st.st_size), nullptr};
        if (!is_inline_client_file(name)) {
            if (!section_files.count(name)) { closedir(d); throw std::runtime_error("No patch section for " + path); }
        } else if (!has_suffix(name, ".json") || f.size > MAX_INLINE_CLIENT_FILE_BYTES) {
            closedir(d);
            throw std::runtime_error("Cannot carry " + path + " in a patch");
        } else {
            const std::vector<char>& bytes = contents.emplace_back(read_file(path));
            if (bytes.size() != f.size) { closedir(d); throw std::runtime_error("Short read: " + path); }
            f.bytes = bytes.data();
        }
        files.push_back(std::move(f));
    }
    closedir(d);
    std::sort(files.begin(), files.end(), [](const ClientFile& a, const ClientFile& b) { return a.name < b.name; });
    return files;
}

// The string tiers the variant's own old files reference: every string field
// the patcher remaps (STRING_RECORD_FILES, sparse kind 2), read from
// old_dir only, never a sibling. Reads the raw bytes through a read-only map,
// so it must not see the in-place remaps of the merge threads.
static uint32_t referenced_string_tiers_of(const std::string& old_dir, const uint32_t (&tier_ends)[STRING_TIER_COUNT]) {
    uint32_t mask = 0;
    auto scan = [&](PatchFileId fid, size_t stride, const std::vector<size_t>& fields) {
        const std::string name = patch_file_names[(uint32_t)fid];
        MappedFile m = mmap_file(merge_path(old_dir, name));
        if (!m.data) return;
        mask |= referenced_string_tiers(m.data, m.size, stride, fields, tier_ends, name);
        unmap_file(m);
    };
    for (const auto& f : STRING_RECORD_FILES) scan(f.fid, f.stride, string_field_offsets(f.fid));
    for (const auto& f : SPARSE_DELTA_FILES)
        if (f.remap_kind == 2 && tag_tier_of(f.fid) < 0) scan(f.fid, f.value_stride, {0});
    return mask;
}

// The record files the merges read, by the stride of their merge sections (a
// byte stream's is 1, the address footprints' ADDR_VERTEX_STRIDE, a node's
// lat and lng 8).
// The admin geometry files merge at their own strides (ADMIN_SLOT_FAMILIES):
// an arc index at 4, never the admin polygons' 24 that ids 26 and 27 merged
// at as the postal files.
struct MergedFile {
    PatchFileId id;
    size_t stride;
};
static constexpr MergedFile MERGED_FILES[] = {
    {PatchFileId::STREET_WAYS, WAY_HEADER_STRIDE},
    {PatchFileId::STREET_NODES, 8},
    {PatchFileId::INTERP_WAYS, INTERP_WAY_STRIDE},
    {PatchFileId::INTERP_NODES, 8},
    {PatchFileId::ADDR_POINTS, ADDR_POINT_STRIDE},
    {PatchFileId::ADDR_VERTICES, ADDR_VERTEX_STRIDE},
    {PatchFileId::POI_RECORDS, POI_RECORD_STRIDE},
    {PatchFileId::POI_VERTICES, 1},
    {PatchFileId::PLACE_NODES, PLACE_NODE_STRIDE},
    {PatchFileId::POSTCODE_CENTROIDS, POSTCODE_CENTROID_STRIDE},
    {PatchFileId::POSTCODE_GRID, POSTCODE_GRID_STRIDE},
    {PatchFileId::POSTAL_CITIES, POSTAL_CITY_STRIDE},
    {PatchFileId::ARC_INDEX, ARC_INDEX_STRIDE},
    {PatchFileId::ARC_VERTICES, 1},
    {PatchFileId::ADMIN_POLYGONS, ADMIN_POLYGON_STRIDE},
    {PatchFileId::ADMIN_RINGS, 1},
    {PatchFileId::ADMIN_OWN_NAMES, ADMIN_OWN_NAME_STRIDE},
};

static int run(int argc, char* argv[]) {
    const char* usage =
        "Usage: geocoder-diff <old-dir> <new-dir> -o <patch-file> [--identity-slots | --identity OLD_META NEW_META]"
        " [--string-pairs-max N] [--string-fixup-bytes-max N] [--offset-fixup-bytes-max N] [--file-records-max N]\n"
        "       geocoder-diff --decode-logical <dir> <out-dir>\n"
        "       geocoder-diff --logical-size <dir>";
    if (argc >= 2 && std::string(argv[1]) == "--decode-logical") {
        if (argc != 4) {
            std::cerr << usage << std::endl;
            return 1;
        }
        return decode_logical(argv[2], argv[3]);
    }
    if (argc >= 2 && std::string(argv[1]) == "--logical-size") {
        if (argc != 3) {
            std::cerr << usage << std::endl;
            return 1;
        }
        return logical_size(argv[2]);
    }
    if (argc < 5 || std::string(argv[3]) != "-o") {
        std::cerr << usage << std::endl;
        return 1;
    }
    std::string old_dir = argv[1], new_dir = argv[2], patch_path = argv[4];
    std::string id_old_meta, id_new_meta;
    bool identity_slots = false;
    // The most moved strings the strings section sends as pairs; more go as
    // string fixups. Lower for tests.
    uint32_t string_pairs_max = STRING_PAIRS_MAX;
    // The most a merge's string fixups, and its offset fixups, may hold.
    // Lower for tests.
    StringFixupLimits string_fixup_limits;
    OffsetFixupLimits offset_fixup_limits;
    // The most records a merged file may hold. Lower for tests.
    uint32_t file_records_max = FILE_RECORDS_MAX;
    for (int a = 5; a < argc; a++) {
        const std::string arg = argv[a];
        if (arg == "--identity" && a + 2 < argc) { id_old_meta = argv[a + 1]; id_new_meta = argv[a + 2]; a += 2; }
        else if (arg == "--identity-slots") identity_slots = true;
        else if (arg == "--string-pairs-max" && a + 1 < argc) {
            if (!u32_option(arg, argv[++a], STRING_PAIRS_MAX, string_pairs_max)) return 1;
        }
        else if (arg == "--string-fixup-bytes-max" && a + 1 < argc) {
            if (!u32_option(arg, argv[++a], UINT32_MAX, string_fixup_limits.bytes)) return 1;
        }
        else if (arg == "--offset-fixup-bytes-max" && a + 1 < argc) {
            if (!u32_option(arg, argv[++a], UINT32_MAX, offset_fixup_limits.bytes)) return 1;
        }
        else if (arg == "--file-records-max" && a + 1 < argc) {
            if (!u32_option(arg, argv[++a], FILE_RECORDS_MAX, file_records_max)) return 1;
        }
        else { std::cerr << "Unknown argument " << arg << std::endl << usage << std::endl; return 1; }
    }
    if (identity_slots && !id_old_meta.empty()) {
        std::cerr << "--identity and --identity-slots both give the keys" << std::endl << usage << std::endl;
        return 1;
    }
    ScratchDir scratch("geocoder-diff");
    // The logical files, removed beside the patch's last sections once they
    // are read; the diff ends once they are gone.
    logical_decode::Remover removing;
    const auto detached = name_parent(new_dir);
    auto old_parent = detached;
    if (old_parent) {
        old_parent->dir = std::filesystem::absolute(std::filesystem::path(old_dir) / "..").lexically_normal().string();
    }
    const std::string parent_old = scratch.path() + "/parent-old", parent_new = scratch.path() + "/parent-new";
    auto decode_name_parent = [](const std::optional<NameParent>& parent, const std::string& to) {
        if (!parent) return;
        const auto& families = logical_families();
        const char* file = patch_file_names[static_cast<uint32_t>(parent->records)];
        for (const auto& family : families) {
            if (family.files.front() != std::string_view(file)) continue;
            std::filesystem::create_directory(to);
            family.decode(family, parent->dir, to);
            return;
        }
        throw std::logic_error(std::string("No decoder for ") + file);
    };
    // A shipped tier is rebuilt from the client's own old file, so both
    // sides come from the dir itself. The others are only remapped through
    // and may be borrowed; a newly shipped one is sent whole at the end.
    const ShippedStringTiers tier_files = shipped_string_tiers(old_dir, new_dir);
    const uint32_t shipped = tier_files.shipped;
    // Each day's string tiers: each tier's pool, decoded from its FCC4 file
    // into scratch and mapped (map_string_pool), and the hash of a shipped
    // tier's file. String tiers may be absent from the input dir when
    // geocoder-diff is invoked on a per-variant subdir (e.g.
    // <region>/quality/<q>/ or <region>/poi/<tier>/) — strings_*.bin live
    // under the sibling <region>/full/ directory. Fall back upward through
    // one or two path levels to find them. Without this fallback the
    // str_remap ends up empty and records that should match (after name_id
    // re-tier) get classified as INSERT/DELETE → byte-block walker produces
    // patches the size of the whole vertex stream.
    std::array<MappedFile, STRING_TIER_COUNT> old_tier_maps{}, new_tier_maps{};
    std::array<uint64_t, STRING_TIER_COUNT> old_tier_hash{}, new_tier_hash{};
    auto load_tiers = [&](const std::string& dir, const std::optional<NameParent>& parent, const std::string& day,
                          std::array<MappedFile, STRING_TIER_COUNT>& maps, std::array<uint64_t, STRING_TIER_COUNT>& hashes) {
        size_t pools = 0;
        auto load_tier = [&](const std::string& path) {
            return map_string_pool(path, scratch.path() + "/pool-" + day + "-" + std::to_string(pools++));
        };
        for (int t = 0; t < STRING_TIER_COUNT; t++) {
            const char* name = STRING_TIER_FILES[t];
            if (shipped >> t & 1) {
                maps[t] = load_tier(dir + "/" + name);
                hashes[t] = string_tier_file_hash_of(dir + "/" + name);
                continue;
            }
            for (const auto& path : tier_paths(dir, parent, t)) {
                maps[t] = load_tier(path);
                if (maps[t].size > 0 || maps[t].data != nullptr) break;
            }
        }
    };
    // The two days' logical files and string tiers, each of the four beside
    // the others. A day's families fail the diff first, a tier after the
    // record limits below.
    std::exception_ptr old_tiers_failed, new_tiers_failed;
    {
        const std::string old_to = scratch.path() + "/old-logical", new_to = scratch.path() + "/new-logical";
        bool old_has = false, new_has = false;
        std::exception_ptr old_failed, new_failed;
        auto beside = [](std::exception_ptr& failed, std::function<void()> work) {
            return std::thread([&failed, work = std::move(work)] {
                try {
                    work();
                } catch (...) {
                    failed = std::current_exception();
                }
            });
        };
        std::thread t_old = beside(old_failed, [&] {
            old_has = decode_logical_files(old_dir, old_to);
            decode_name_parent(old_parent, parent_old);
        });
        std::thread t_old_tiers = beside(old_tiers_failed, [&] { load_tiers(old_dir, old_parent, "old", old_tier_maps, old_tier_hash); });
        std::thread t_new_tiers = beside(new_tiers_failed, [&] { load_tiers(new_dir, detached, "new", new_tier_maps, new_tier_hash); });
        try {
            new_has = decode_logical_files(new_dir, new_to);
            decode_name_parent(detached, parent_new);
        } catch (...) {
            new_failed = std::current_exception();
        }
        t_old.join();
        t_old_tiers.join();
        t_new_tiers.join();
        if (old_failed) std::rethrow_exception(old_failed);
        if (new_failed) std::rethrow_exception(new_failed);
        if (old_has) logical_dirs()[old_dir] = old_to;
        if (new_has && new_dir != old_dir) logical_dirs()[new_dir] = new_to;
    }
    // A family's keys from one day's sidecar (see identity_keys). A sidecar
    // that is not one key per record is rejected with a warning: the family
    // then merges by content.
    auto load_identity = [&](const std::string& meta_dir, const char* family, size_t n_records) {
        const std::string path = meta_dir + "/" + family + ".slot.u32";
        const auto bytes = read_file(path);
        if (bytes.size() != n_records * sizeof(uint32_t)) {
            std::lock_guard<std::mutex> lock(log_mutex);
            std::cerr << "  Warning: " << family << " identity sidecar " << path << " rejected (" << bytes.size()
                      << " bytes for " << n_records << " records); " << family << " merges by content" << std::endl;
        }
        return identity_keys(bytes, n_records);
    };
    static_assert(sizeof(WayHeader) == WAY_HEADER_STRIDE && sizeof(InterpWay) == INTERP_WAY_STRIDE &&
                      sizeof(AddrPoint) == ADDR_POINT_STRIDE,
                  "a family's tombstone is one record of its merge's stride");
    static_assert(ADDR_VERTEX_STRIDE == addr_files::VERTEX_OFFSET_UNIT,
                  "the footprints' runs count the units a vertex_offset counts");
    // A family's keys on both days, when both have one per record: from the
    // records its merge maps, before any remap (--identity-slots; tombstone
    // is the family's, types.h), or from the days' sidecars (--identity).
    // None: the family merges by content.
    auto identity_of = [&](const char* family, const auto& tombstone, const char* old_recs, size_t old_size,
                           const char* new_recs, size_t new_size)
            -> std::pair<std::vector<uint32_t>, std::vector<uint32_t>> {
        std::vector<uint32_t> ok, nk;
        if (identity_slots) {
            ok = slot_identity_keys(old_recs, old_size, tombstone);
            nk = slot_identity_keys(new_recs, new_size, tombstone);
        } else if (!id_old_meta.empty()) {
            ok = load_identity(id_old_meta, family, old_size / sizeof tombstone);
            nk = load_identity(id_new_meta, family, new_size / sizeof tombstone);
        }
        if (ok.empty() || nk.empty()) return {};
        return {std::move(ok), std::move(nk)};
    };

    // Build string remap (the tiers' pools, loaded above) over the
    // global-offset layout that record name_ids point into.
    // Tier bases are the cumulative sizes of the tiers found; a tier found
    // nowhere is empty (strings_poi.bin beside full/).
    std::cerr << "Building string remap... (RSS=" << get_rss_mb() << " MiB)" << std::endl;
    // Every record file the merges read, old and new, is refused before it is
    // diffed when it holds more records than a patch can index. Its size is
    // the dir's own file's, as the merges' loads find it (merge_path), but
    // from stat: a mapping's is narrowed to a 32-bit size_t, and 0 for a file
    // that can't be mapped. A dir without the file has none: no other dir's
    // is read for it.
    auto merged_size = [&](const std::string& dir, const char* name) -> uint64_t {
        struct stat st;
        return stat(merge_path(dir, name).c_str(), &st) == 0 ? static_cast<uint64_t>(st.st_size) : 0;
    };
    for (const MergedFile& f : MERGED_FILES) {
        const char* name = patch_file_names[static_cast<uint32_t>(f.id)];
        const bool follows = detached && detached->records == f.id;
        const uint64_t old_size = merged_size(follows ? parent_old : old_dir, name),
                       new_size = merged_size(follows ? parent_new : new_dir, name);
        require_merge_records(name, old_size, new_size, f.id == PatchFileId::POI_VERTICES ? poi_files::patch_vertex_unit(old_size,new_size) : f.stride, file_records_max);
    }
    if (old_tiers_failed) std::rethrow_exception(old_tiers_failed);
    if (new_tiers_failed) std::rethrow_exception(new_tiers_failed);
    // Ordinary offsets are only used to align the detached column's parent
    // records. They do not share the tag tier's local offset space.
    SortedU32Map parent_strings;
    if (detached) {
        TierMaps old_records{}, new_records{};
        std::swap_ranges(old_tier_maps.begin(), old_tier_maps.begin() + STR_TIER_TAGS_CORE, old_records.begin());
        std::swap_ranges(new_tier_maps.begin(), new_tier_maps.begin() + STR_TIER_TAGS_CORE, new_records.begin());
        parent_strings = tier_remap(old_records, tier_bases(old_parent->dir, old_records, tier_counts(old_records)),
                                    new_records, tier_bases(detached->dir, new_records, tier_counts(new_records)));
        for (size_t t = 0; t < STR_TIER_TAGS_CORE; ++t) {
            unmap_file(old_records[t]);
            unmap_file(new_records[t]);
        }
    }
    const TierCounts old_tier_counts = tier_counts(old_tier_maps), new_tier_counts = tier_counts(new_tier_maps);
    const auto old_tier_bases = tier_bases(old_dir, old_tier_maps, old_tier_counts);
    const auto new_tier_bases = tier_bases(new_dir, new_tier_maps, new_tier_counts);
    auto str_remap = tier_remap(old_tier_maps, old_tier_bases, new_tier_maps, new_tier_bases);

    const size_t way_stride = WAY_HEADER_STRIDE;
    const size_t interp_stride = INTERP_WAY_STRIDE;
    const size_t poi_stride = POI_RECORD_STRIDE;
    const size_t place_stride = PLACE_NODE_STRIDE;
    const size_t postcode_stride = POSTCODE_CENTROID_STRIDE;

    // Build patch data (uncompressed, will be zstd-compressed at the end)
    std::vector<char> patch;
    if (!id_old_meta.empty()) std::cerr << "Identity sidecars: " << id_old_meta << " -> " << id_new_meta << std::endl;
    if (identity_slots) std::cerr << "Identity keys: each record's slot" << std::endl;
    patch.insert(patch.end(), GCPATCH_MAGIC, GCPATCH_MAGIC + 8);
    const bool cities_place_grid = uses_cities_place_grid(new_dir);
    const bool same_place_grid = cities_place_grid == uses_cities_place_grid(old_dir);
    const uint32_t ver = GCPATCH_VERSION, flags = cities_place_grid ? GCPATCH_CITIES_PLACE_GRID : 0;
    wval(patch, &ver, 4); wval(patch, &flags, 4);
    {
        std::list<std::vector<char>> inline_contents;
        auto client_files = list_client_files(new_dir, inline_contents);
        // A list the patcher would refuse (more than MAX_CLIENT_FILES files, say) fails the diff
        // here, before a patch is written.
        append_client_files(patch, client_files);
        std::cerr << "  Client files: " << client_files.size() << std::endl;
    }
    append_old_file_sizes(patch, old_dir);

    // --- Section: Per-file merge sequences (computed in parallel) ---
    // Stored merge sequences for ID remap derivation

    // The strings section (STRINGS_TIERED_MARKER). Unshipped tiers the dir's
    // own old files reference send their shift runs; scanning is skipped when
    // every non-empty tier is shipped (the full variants).
    SEC("strings");
    std::vector<std::pair<uint32_t, uint32_t>> unsent_string_pairs;
    {
        std::array<StringTierPools, STRING_TIER_COUNT> tiers;
        uint32_t tier_ends[STRING_TIER_COUNT];
        for (int t = 0; t < STRING_TIER_COUNT; t++) {
            tiers[t] = {old_tier_maps[t].data, old_tier_maps[t].size, new_tier_maps[t].data, new_tier_maps[t].size,
                        old_tier_hash[t], new_tier_hash[t], old_tier_counts[t], new_tier_counts[t]};
            tiers[t].old_gap = old_tier_bases[t + 1] - old_tier_bases[t] - old_tier_counts[t];
            tiers[t].new_gap = new_tier_bases[t + 1] - new_tier_bases[t] - new_tier_counts[t];
            tier_ends[t] = old_tier_bases[t + 1];
        }
        const uint32_t referenced =
            unshipped_string_tiers(tiers, shipped) == 0 ? 0 : referenced_string_tiers_of(old_dir, tier_ends);
        StringsSectionStats stats = append_strings_section(patch, tiers, shipped, referenced, str_remap, string_pairs_max);
        for (int t = 0; t < STRING_TIER_COUNT; t++) {
            if (stats.sent >> t & 1)
                std::cerr << "  " << STRING_TIER_FILES[t] << ": " << stats.n_runs[t] << " shift runs ("
                          << stats.runs_bytes[t] << " bytes, not shipped)" << std::endl;
            else if (shipped >> t & 1)
                std::cerr << "  " << STRING_TIER_FILES[t] << ": +" << stats.n_added[t] << " -" << stats.n_deleted[t]
                          << " strings, " << stats.edit_bytes[t] << " patch bytes" << std::endl;
        }
        std::cerr << "  String remap: shipped tiers 0x" << std::hex << shipped << ", newly shipped 0x"
                  << tier_files.newly_shipped << ", referenced 0x" << referenced << std::dec << ", "
                  << stats.n_pairs << " moved-string pairs";
        if (!stats.unsent_pairs.empty())
            std::cerr << ", " << stats.unsent_pairs.size() << " moved strings past the " << string_pairs_max
                      << "-pair cap sent as string fixups";
        std::cerr << std::endl;
        unsent_string_pairs.swap(stats.unsent_pairs);
    }
    const PatcherStringRemap patcher_strings(str_remap, std::move(unsent_string_pairs), string_fixup_limits);
    std::array<StringTierPlace, STRING_TIER_COUNT> side_tiers{};
    for (int t = STR_TIER_TAGS_CORE; t < STRING_TIER_COUNT; ++t)
        side_tiers[t] = {old_tier_bases[t], new_tier_bases[t], new_tier_counts[t]};
    auto remap_side = [&](PatchFileId id, uint32_t value, uint32_t kind) {
        return remap_side_value(id, value, kind, side_tiers, [&](uint32_t v) { return patcher_strings.map(v); });
    };
    for (int t = 0; t < STRING_TIER_COUNT; t++) {
        unmap_file(old_tier_maps[t]);
        unmap_file(new_tier_maps[t]);
    }

    SEC("after_strings");
    // Build merge sequences for all data files in parallel
    // Group 1: addr_points (independent)
    // Group 2: street_ways → street_nodes (sequential within group)
    // Group 3: interp_ways → interp_nodes (sequential within group)
    FileMergeResult res_addr, res_addr_v, res_ways, res_nodes, res_interp_w, res_interp_n, res_postcodes, res_grid, res_postal;
    FileMergeResult res_poi_r{PatchFileId::POI_RECORDS, "poi_records.bin", poi_stride, 0, 0, {}, {}};
    FileMergeResult res_poi_v{PatchFileId::POI_VERTICES, "poi_vertices.bin", 1, 0, 0, {}, {}};
    FileMergeResult res_place_n{PatchFileId::PLACE_NODES, "place_nodes.bin", place_stride, 0, 0, {}, {}};
    FileMergeResult detached_merge{};

    // Byte-block merge for the v15 variable-stride vertex stream
    // (poi_vertices / addr_vertices). The vertex bytes for polygon i live
    // at the polygon's `vertex_offset` and run until the next polygon's
    // `vertex_offset` (or end-of-file for the last).
    //
    // Correctness depends on polygon byte blocks landing at the same byte
    // offset in old and new vertices when the polygon record is a MATCH in
    // the parent sequence (verified by the byte-identical patch verify — if
    // blocks shifted, MATCH records would have stale vertex_offset values).
    //
    // off_field_pos: byte offset of vertex_offset on the parent record.
    // unit: the bytes a vertex_offset and a run of the merge count by.
    auto build_vertex_byte_merge = [](const MergeSequence& parent_seq,
                                       const char* old_parent, size_t old_parent_size,
                                       const char* new_parent, size_t new_parent_size,
                                       const char* old_verts, size_t old_verts_size,
                                       const char* new_verts, size_t new_verts_size,
                                       size_t parent_stride,
                                       size_t off_field_pos, size_t unit) -> MergeSequence {
        // Precompute block sizes O(n) so the walker's per-record lookup is O(1).
        auto old_off_sz = vertex_blocks(old_parent, old_parent_size, parent_stride, off_field_pos, old_verts_size, unit);
        auto new_off_sz = vertex_blocks(new_parent, new_parent_size, parent_stride, off_field_pos, new_verts_size, unit);
        auto block_of = [](const VertexBlocks& v) {
            return [&v](size_t i) { return v.block(i); };
        };
        return merge_child_blocks(parent_seq, parent_stride, unit, old_verts, old_verts_size,
                                  new_verts, new_verts_size, block_of(old_off_sz), block_of(new_off_sz));
    };

    // Node merge of street_ways / interp_ways from the parent way merge:
    // node_count is read with record_node_count (u16 at byte 4),
    // off_field_pos is the byte offset of node_offset (0 for both).
    auto build_child_merge = [](const MergeSequence& parent_seq,
                                 const char* old_parent, size_t /*old_parent_size*/,
                                 const char* new_parent, size_t /*new_parent_size*/,
                                 const char* old_child, size_t old_child_size,
                                 const char* new_child, size_t new_child_size,
                                 size_t parent_stride,
                                 size_t off_field_pos = 0) -> MergeSequence {
        auto block_of = [=](const char* parent) {
            return [=](size_t i) -> ChildBlock {
                const char* rec = parent + i * parent_stride;
                uint32_t off; memcpy(&off, rec + off_field_pos, 4);
                // node_byte_offset widens before `* 8`: planet street_nodes
                // passes 2^29 nodes, where 32-bit math wraps.
                return {node_byte_offset(off), (size_t)record_node_count(rec) * 8};
            };
        };
        return merge_child_blocks(parent_seq, parent_stride, 8, old_child, old_child_size,
                                  new_child, new_child_size, block_of(old_parent), block_of(new_parent));
    };

    // --- Timing helper ---
    auto now_ms = []() -> double {
        struct timespec ts; clock_gettime(CLOCK_MONOTONIC, &ts);
        return ts.tv_sec * 1000.0 + ts.tv_nsec / 1e6;
    };
    auto log_time = [&](const char* label, double start) {
        std::lock_guard<std::mutex> lock(log_mutex);
        std::cerr << "  [" << std::fixed << std::setprecision(1) << (now_ms() - start) / 1000.0 << "s] " << label << std::endl;
    };

    double merge_start = now_ms();
    std::cerr << "Building merge sequences (parallel)..." << std::endl;

    // t_addr rewrites old addresses' parent_way_id through the street
    // id_remap before its merge; t_street signals it ready so t_addr runs
    // alongside it up to there.
    std::promise<void> street_remap_ready;
    std::shared_future<void> street_remap_future = street_remap_ready.get_future().share();

    // Group 1: addr_points, the dir's own address files in their logical form
    // (addr_files.h) (old=COW mmap for string remap, new=read-only mmap)
    std::thread t_addr([&]() {
        double gs = now_ms();
        auto old_m = mmap_file_rw(merge_path(old_dir, "addr_points.bin"));
        auto new_m = mmap_file(merge_path(new_dir, "addr_points.bin"));
        // The points merge at their records' stride with or without records:
        // a dir's first address points are one INSERT and its last one
        // DELETE, and their footprints the child stream of either. A family
        // without a record on either day has no child stream to merge.
        const size_t addr_stride = ADDR_POINT_STRIDE;
        const bool has_records = old_m.size > 0 || new_m.size > 0;
        // Identity matching (v8) unless the files are byte-identical (the
        // patcher then copies old and derives no remap).
        std::pair<std::vector<uint32_t>, std::vector<uint32_t>> addr_ids;
        if (has_records && !same_bytes(old_m.data, old_m.size, new_m.data, new_m.size))
            addr_ids = identity_of("addr", addr_point_tombstone(), old_m.data, old_m.size, new_m.data, new_m.size);
        const bool addr_identity = !addr_ids.first.empty();
        const bool unchanged = sent_unchanged(old_m.data, old_m.size, new_m.data, new_m.size);
        remap_addr_points(old_m.data, old_m.size, str_remap);
        // Identify polygon-bearing addr_points across builds by polygon
        // VERTEX BYTE CONTENT (purely content-hash; key_fn returns 0 so
        // the match is independent of any other addr_point field). This
        // rewrites old_m's byte-20 vertex_offset to point at the matching
        // polygon's byte position in NEW addr_vertices, so build_merge_seq
        // below classifies stable-polygon addr_points as MATCH instead of
        // DELETE+INSERT — without depending on slot stability.
        //
        // For point-only addr_points (vertex_offset==NO_DATA, block_size
        // 0), the fixup is a no-op (NO_DATA→NO_DATA). Their identity is
        // recovered downstream by str_remap + the secondary-match path.
        //
        // The keys read no parent_way_id, so they are built while t_street
        // still runs; the skip check and the pairing wait for the remap.
        MappedFile old_av{}, new_av{};
        std::vector<uint32_t> old_vert_offsets;
        FixupKeys addr_keys;
        const char* old_av_data = "";
        const char* new_av_data = "";
        if (has_records) {
            old_av = mmap_file(merge_path(old_dir, "addr_vertices.bin"));
            new_av = mmap_file(merge_path(new_dir, "addr_vertices.bin"));
            if (old_av.data) old_av_data = old_av.data;
            if (new_av.data) new_av_data = new_av.data;
            size_t n_old = old_m.size / addr_stride;
            old_vert_offsets.resize(n_old);
            for (size_t i = 0; i < n_old; i++)
                memcpy(&old_vert_offsets[i],
                       old_m.data + i * addr_stride + 20, 4);
            if (!addr_identity && !unchanged)
                addr_keys = v15_fixup_keys(old_m.data, old_m.size, old_av_data, old_av.size,
                                           new_m.data, new_m.size, new_av_data, new_av.size,
                                           addr_stride, /*off_field_pos*/ 20, ADDR_VERTEX_STRIDE,
                                           /*key_fn*/ [](const char*) -> uint64_t { return 0; });
        }
        // parent_way_id (byte 16-19) is a foreign id into street_ways.bin.
        // It shifts day-over-day whenever the way ordering changes (which
        // is on every build). Without rewriting it to the new id-space,
        // every addr_point's bytes differ between old and new even when
        // the underlying address didn't change — build_merge_seq would
        // classify all 174M planet addr_points as DELETE+INSERT, which is
        // exactly what we observed (4.89 GB merge sequence on a 4.89 GB
        // file). Wait on t_street's id_remap and apply before merge_seq.
        if (old_m.size > 0) {
            street_remap_future.wait();
            remap_id_field(old_m.data, old_m.size, addr_stride, 16, res_ways.id_remap);
        }
        MergeSequence seq;
        std::unordered_map<uint32_t, uint32_t> soft;
        OffsetFixups addr_fixups;
        if (unchanged) {
            seq = match_all(old_m.size / addr_stride);
        } else if (addr_identity) {
            auto f = identity_family(old_m.data, old_m.size, new_m.data, new_m.size, addr_stride,
                                     ADDR_POINT_VERTEX_OFFSET_OFF, old_vert_offsets, addr_ids.first, addr_ids.second);
            seq = std::move(f.seq); addr_fixups = std::move(f.fixups); soft = std::move(f.moved);
            std::lock_guard<std::mutex> lock(log_mutex);
            std::cerr << "  addr_points identity: " << f.stats << std::endl;
        } else {
            if (has_records &&
                !v15_fixup_skipped(old_m.data, old_m.size, old_av_data, old_av.size, new_m.data, new_m.size,
                                   new_av_data, new_av.size))
                copy_paired_offsets(addr_keys, old_m.data, new_m.data, addr_stride, /*off_field_pos*/ 20);
            addr_keys = {};

            seq = build_merge_seq(old_m.data, old_m.size, new_m.data, new_m.size, addr_stride);
            soft = secondary_match_from_merge(seq, old_m.data, old_m.size, new_m.data, new_m.size, addr_stride,
                [](const char* rec) -> uint64_t {
                    uint32_t hn_id, st_id;
                    memcpy(&hn_id, rec + 8, 4); memcpy(&st_id, rec + 12, 4);
                    return ((uint64_t)st_id << 32) | hn_id;
                });
            // Capture vertex_offset (byte 20) fixups for the merge so the
            // patch tool can rewrite byte 20 of each MATCH-replayed record
            // (it reads raw OLD from disk; without the fixup the reconstructed
            // bytes would carry OLD's vertex_offset instead of NEW's, mismatching
            // the new file).
            addr_fixups = collect_offset_fixups(old_vert_offsets, old_m.data, addr_stride,
                                                ADDR_POINT_VERTEX_OFFSET_OFF);
        }
        auto id_rm = unchanged ? std::vector<uint32_t>{}
                               : derive_id_remap_from_merge(seq, old_m.size / addr_stride, addr_stride);
        for (auto& [o,n] : soft) if (o < id_rm.size()) id_rm[o] = n;
        res_addr = {PatchFileId::ADDR_POINTS, "addr_points.bin", addr_stride,
                    old_m.size, new_m.size, std::move(seq), std::move(addr_fixups),
                    std::move(soft), std::move(id_rm)};
        log_merge(res_addr);

        // Byte-block merge for addr_vertices. Walk the addr_points parent
        // merge sequence: MATCH parent slots contribute MATCH ops on the
        // polygon byte block (since fixup_v15_offsets above made stable
        // polygons share a byte position in BOTH old and new), DELETE
        // parent slots drop their old block, INSERT parent slots emit
        // new block bytes. Mirrors build_vertex_byte_merge usage for
        // poi_vertices.
        if (has_records) {
            // Restore old's original vertex_offsets so build_vertex_byte_merge
            // reads each polygon's old block from the *original* byte
            // position (it was rewritten by fixup_v15_offsets to match new).
            size_t n_old = old_m.size / addr_stride;
            for (size_t i = 0; i < n_old; i++)
                memcpy(old_m.data + i * addr_stride + 20,
                       &old_vert_offsets[i], 4);
            auto av_seq = build_vertex_byte_merge(res_addr.seq,
                old_m.data, old_m.size,
                new_m.data, new_m.size,
                old_av_data, old_av.size,
                new_av_data, new_av.size,
                addr_stride, /*off_field_pos*/ 20, ADDR_VERTEX_STRIDE);
            res_addr_v = {PatchFileId::ADDR_VERTICES, "addr_vertices.bin", ADDR_VERTEX_STRIDE,
                          old_av.size, new_av.size, std::move(av_seq), {}};
            log_merge(res_addr_v);
        } else {
            // No address point on either day: the dir's addr_vertices.bin,
            // if any, goes whole (emit_raw) later.
            res_addr_v = {PatchFileId::ADDR_VERTICES, "addr_vertices.bin", 0,
                          0, 0, MergeSequence{}, {}};
        }
        if (old_av.data) unmap_file(old_av);
        if (new_av.data) unmap_file(new_av);
        unmap_file(old_m); unmap_file(new_m);
        log_time("  group:addr_points", gs);
        log_rss("addr_points");
    });

    // Group 2: street_ways → street_nodes, the dir's own pair in its logical
    // form (way_files.h). A variant without street files (admin,
    // admin-minimal, the POI tiers) merges none: its sections are those of a
    // pair of no ways, and no other variant's streets are read for it.
    // old_w = COW mmap (needs string remap + offset fixup), new_w = read-only mmap
    // nodes = read-only mmap (huge files, never modified — biggest memory win)
    std::thread t_street([&]() {
        double gs = now_ms();
        auto old_w = mmap_file_rw(merge_path(old_dir, "street_ways.bin"));
        auto new_w = mmap_file(merge_path(new_dir, "street_ways.bin"));
        const bool unchanged = sent_unchanged(old_w.data, old_w.size, new_w.data, new_w.size);
        std::pair<std::vector<uint32_t>, std::vector<uint32_t>> street_ids;
        if (!same_bytes(old_w.data, old_w.size, new_w.data, new_w.size))
            street_ids = identity_of("street", street_way_tombstone(), old_w.data, old_w.size, new_w.data, new_w.size);

        remap_string_fields(old_w.data, old_w.size, PatchFileId::STREET_WAYS, way_stride, str_remap);
        auto old_n = mmap_file(merge_path(old_dir, "street_nodes.bin"));
        auto new_n = mmap_file(merge_path(new_dir, "street_nodes.bin"));
        madvise(const_cast<char*>(old_n.data), old_n.size, MADV_SEQUENTIAL);
        madvise(const_cast<char*>(new_n.data), new_n.size, MADV_SEQUENTIAL);
        // Fixup node_offsets
        size_t wn = old_w.size / way_stride;
        std::vector<uint32_t> old_offsets(wn);
        for (size_t i = 0; i < wn; i++) memcpy(&old_offsets[i], old_w.data + i * way_stride, 4);
        MergeSequence way_seq;
        OffsetFixups fixups;
        std::unordered_map<uint32_t, uint32_t> soft;
        if (unchanged) {
            way_seq = match_all(wn);
        } else if (!street_ids.first.empty()) {
            auto f = identity_family(old_w.data, old_w.size, new_w.data, new_w.size, way_stride, 0, old_offsets,
                                     street_ids.first, street_ids.second);
            way_seq = std::move(f.seq); fixups = std::move(f.fixups); soft = std::move(f.moved);
            std::lock_guard<std::mutex> lock(log_mutex);
            std::cerr << "  street_ways identity: " << f.stats << std::endl;
        } else {
            fixup_way_offsets(old_w.data, old_w.size, old_n.data, old_n.size,
                              new_w.data, new_w.size, new_n.data, new_n.size, way_stride);
            fixups = collect_offset_fixups(old_offsets, old_w.data, way_stride, 0);
            way_seq = build_merge_seq(old_w.data, old_w.size, new_w.data, new_w.size, way_stride);
            soft = secondary_match_from_merge(way_seq, old_w.data, old_w.size, new_w.data, new_w.size, way_stride,
                [](const char* rec) -> uint64_t {
                    uint32_t name_id; memcpy(&name_id, rec + WAY_HEADER_NAME_ID_OFF, 4);
                    uint32_t nc = record_node_count(rec);
                    return ((uint64_t)name_id << 16) | nc;
                });
        }
        // Published to t_addr, which remaps parent_way_id by it.
        auto id_rm = unchanged ? std::vector<uint32_t>{}
                               : derive_id_remap_from_merge(way_seq, old_w.size / way_stride, way_stride);
        for (auto& [o,n] : soft) if (o < id_rm.size()) id_rm[o] = n;
        res_ways = {PatchFileId::STREET_WAYS, "street_ways.bin", way_stride,
                    old_w.size, new_w.size, way_seq, std::move(fixups), std::move(soft), std::move(id_rm)};
        log_merge(res_ways);
        // Signal t_poi that res_ways.id_remap is ready. Anything that
        // happens after this point in t_street (node merge, suppression,
        // unmaps) doesn't affect the data t_poi reads.
        street_remap_ready.set_value();
        // Restore original node_offsets for child merge
        for (size_t i = 0; i < wn; i++) memcpy(old_w.data + i * way_stride, &old_offsets[i], 4);
        // The nodes merge as the ways' child stream whether or not either day
        // has one: a dir's first nodes go as one INSERT and its last as one
        // DELETE, and a pair of no ways on both days merges as nothing.
        auto node_seq = build_child_merge(way_seq, old_w.data, old_w.size, new_w.data, new_w.size,
                                           old_n.data, old_n.size, new_n.data, new_n.size, way_stride);
        res_nodes = {PatchFileId::STREET_NODES, "street_nodes.bin", 8,
                     old_n.size, new_n.size, std::move(node_seq), {}};
        log_merge(res_nodes);
        unmap_file(old_w); unmap_file(new_w); unmap_file(old_n); unmap_file(new_n);
        log_time("  group:streets", gs);
        log_rss("streets");
    });

    // Group 3: interp_ways → interp_nodes
    std::thread t_interp([&]() {
        double gs = now_ms();
        auto old_data = mmap_file_rw(merge_path(old_dir, "interp_ways.bin"));
        auto new_data = mmap_file_rw(merge_path(new_dir, "interp_ways.bin"));
        std::pair<std::vector<uint32_t>, std::vector<uint32_t>> interp_ids;
        if (!same_bytes(old_data.data, old_data.size, new_data.data, new_data.size))
            interp_ids = identity_of("interp", interp_way_tombstone(), old_data.data, old_data.size, new_data.data, new_data.size);
        const bool unchanged = sent_unchanged(old_data.data, old_data.size, new_data.data, new_data.size);
        remap_string_fields(old_data.data, old_data.size, PatchFileId::INTERP_WAYS, interp_stride, str_remap);
        auto old_n = mmap_file(merge_path(old_dir, "interp_nodes.bin"));
        auto new_n = mmap_file(merge_path(new_dir, "interp_nodes.bin"));
        size_t n = old_data.size / interp_stride;
        std::vector<uint32_t> old_offsets(n);
        for (size_t i = 0; i < n; i++) memcpy(&old_offsets[i], old_data.data + i * interp_stride, 4);
        MergeSequence iw_seq;
        OffsetFixups fixups;
        std::unordered_map<uint32_t, uint32_t> soft;
        if (unchanged) {
            iw_seq = match_all(n);
        } else if (!interp_ids.first.empty()) {
            auto f = identity_family(old_data.data, old_data.size, new_data.data, new_data.size, interp_stride, 0,
                                     old_offsets, interp_ids.first, interp_ids.second);
            iw_seq = std::move(f.seq); fixups = std::move(f.fixups); soft = std::move(f.moved);
            std::lock_guard<std::mutex> lock(log_mutex);
            std::cerr << "  interp_ways identity: " << f.stats << std::endl;
        } else {
            fixup_interp_offsets(old_data.data, old_data.size, old_n.data, old_n.size,
                                 new_data.data, new_data.size, new_n.data, new_n.size, interp_stride);
            fixups = collect_offset_fixups(old_offsets, old_data.data, interp_stride, 0);
            iw_seq = build_merge_seq(old_data.data, old_data.size, new_data.data, new_data.size, interp_stride);
            soft = secondary_match_from_merge(iw_seq, old_data.data, old_data.size, new_data.data, new_data.size, interp_stride,
                [](const char* rec) -> uint64_t {
                    uint32_t street_id, start;
                    memcpy(&street_id, rec + INTERP_WAY_STREET_ID_OFF, 4);
                    memcpy(&start, rec + INTERP_WAY_STREET_ID_OFF + 4, 4);
                    return ((uint64_t)street_id << 32) | start;
                });
        }
        auto id_rm = unchanged ? std::vector<uint32_t>{}
                               : derive_id_remap_from_merge(iw_seq, old_data.size / interp_stride, interp_stride);
        for (auto& [o,n] : soft) if (o < id_rm.size()) id_rm[o] = n;
        res_interp_w = {PatchFileId::INTERP_WAYS, "interp_ways.bin", interp_stride,
                        old_data.size, new_data.size, iw_seq, std::move(fixups), std::move(soft), std::move(id_rm)};
        log_merge(res_interp_w);
        for (size_t i = 0; i < n; i++) memcpy(old_data.data + i * interp_stride, &old_offsets[i], 4);
        auto in_seq = build_child_merge(iw_seq, old_data.data, old_data.size, new_data.data, new_data.size,
                                         old_n.data, old_n.size, new_n.data, new_n.size, interp_stride);
        res_interp_n = {PatchFileId::INTERP_NODES, "interp_nodes.bin", 8,
                        old_n.size, new_n.size, std::move(in_seq), {}};
        log_merge(res_interp_n);
        unmap_file(old_data); unmap_file(new_data); unmap_file(old_n); unmap_file(new_n);
        log_time("  group:interp", gs);
        log_rss("interp");
    });

    // Group 4: poi_records → poi_vertices (may not exist in old builds)
    std::thread t_poi([&]() {
        double gs = now_ms();
        const bool follows = detached && detached->records == PatchFileId::POI_RECORDS;
        const auto& old_records = follows ? parent_old : old_dir;
        const auto& new_records = follows ? parent_new : new_dir;
        FileMergeResult& records = follows ? detached_merge : res_poi_r;
        auto old_data = mmap_file_rw(merge_path(old_records, "poi_records.bin"));
        auto new_data = mmap_file_rw(merge_path(new_records, "poi_records.bin"));
        // Handle missing POI files gracefully (new feature, old builds may not have them)
        if (new_data.size == 0 && old_data.size == 0) {
            if (follows) detached_merge = res_poi_r;
            if (old_data.data) unmap_file(old_data);
            if (new_data.data) unmap_file(new_data);
            log_time("  group:poi (empty)", gs);
            return;
        }
        auto old_v = mmap_file(merge_path(old_records, "poi_vertices.bin"));
        auto new_v = mmap_file(merge_path(new_records, "poi_vertices.bin"));
        const auto unit = poi_files::patch_vertex_unit(old_v.size, new_v.size);
        // Crossing four GiB between days puts both sides in the larger address space.
        auto align_offsets = [&](auto& records_map, size_t bytes) {
            if (poi_files::patch_vertex_unit(0, bytes) == unit) return;
            for (size_t at = poi_files::OFF_VERTEX_OFFSET; at < records_map.size; at += poi_stride) {
                auto* field = reinterpret_cast<uint8_t*>(records_map.data + at);
                const auto off = poi_files::rd32(field);
                if (off != poi_files::NO) poi_files::wr32(field, poi_files::patch_vertex_offset(off, unit));
            }
        };
        align_offsets(old_data, old_v.size);
        align_offsets(new_data, new_v.size);
        // String remap on the three string-offset fields:
        //   byte 16 = name_id
        //   byte 24 = parent_street_id  (string id of nearest street name)
        //   byte 28 = parent_postcode_id(string id of POI postcode)
        // All three are string ids and shift day-over-day exactly
        // like name_id, so they get the same str_remap. Byte 32
        // (parent_poly_id) is an admin slot, which a polygon keeps.
        const bool unchanged = sent_unchanged(old_data.data, old_data.size, new_data.data, new_data.size);
        if (old_data.size > 0)
            remap_string_fields(old_data.data, old_data.size, PatchFileId::POI_RECORDS, poi_stride,
                                follows ? parent_strings : str_remap);

        if (old_v.data) madvise(const_cast<char*>(old_v.data), old_v.size, MADV_SEQUENTIAL);
        if (new_v.data) madvise(const_cast<char*>(new_v.data), new_v.size, MADV_SEQUENTIAL);
        size_t n = old_data.size / poi_stride;
        std::vector<uint32_t> old_offsets(n);
        for (size_t i = 0; i < n; i++) memcpy(&old_offsets[i], old_data.data + i * poi_stride + 8, 4);
        // v15-aware fixup: PoiRecord's vertex_offset lives at byte 8.
        if (old_data.size > 0 && new_data.size > 0 && !unchanged) {
            fixup_v15_offsets(old_data.data, old_data.size, old_v.data, old_v.size,
                              new_data.data, new_data.size, new_v.data, new_v.size,
                              poi_stride, /*off_field_pos=*/8, unit,
                              [](const char* rec) -> uint64_t {
                                  uint32_t name_id; memcpy(&name_id, rec + 16, 4);
                                  uint8_t cat = static_cast<uint8_t>(rec[20]);
                                  uint32_t vert_count; memcpy(&vert_count, rec + 12, 4);
                                  return ((uint64_t)name_id << 16) | ((uint64_t)cat << 8) | (vert_count & 0xff);
                              });
        }
        auto pr_seq = unchanged ? match_all(n)
                                : build_merge_seq(old_data.data, old_data.size, new_data.data, new_data.size, poi_stride);
        if (follows) {
            records = {PatchFileId::POI_RECORDS, "poi_records.bin", poi_stride,
                       old_data.size, new_data.size, std::move(pr_seq), {}};
            unmap_file(old_data);
            unmap_file(new_data);
            unmap_file(old_v);
            unmap_file(new_v);
            return;
        }
        auto fixups = collect_offset_fixups(old_offsets, old_data.data, poi_stride, POI_RECORD_VERTEX_OFFSET_OFF);
        auto soft = secondary_match_from_merge(pr_seq, old_data.data, old_data.size,
            new_data.data, new_data.size, poi_stride,
            [](const char* rec) -> uint64_t {
                uint32_t name_id; memcpy(&name_id, rec + 16, 4);
                uint8_t category = static_cast<uint8_t>(rec[20]);
                return ((uint64_t)name_id << 8) | category;
            });
        res_poi_r = {PatchFileId::POI_RECORDS, "poi_records.bin", poi_stride,
                     old_data.size, new_data.size, pr_seq, std::move(fixups), std::move(soft), {}};
        log_merge(res_poi_r);
        // Byte-block delta over poi_vertices.bin — same shape as the
        // addr_vertices path. Restore original old vert_offsets first
        // (build_vertex_byte_merge reads each POI's bytes from old_v
        // at the *original* old offset; build_merge_seq above used the
        // fixed-up offsets to find MATCH runs).
        for (size_t i = 0; i < n; i++) memcpy(old_data.data + i * poi_stride + 8, &old_offsets[i], 4);
        auto pv_seq = build_vertex_byte_merge(pr_seq,
            old_data.data, old_data.size, new_data.data, new_data.size,
            old_v.data ? old_v.data : "", old_v.size,
            new_v.data ? new_v.data : "", new_v.size,
            poi_stride, /*off_field_pos=*/8, unit);
        res_poi_v = {PatchFileId::POI_VERTICES, "poi_vertices.bin", unit,
                     old_v.size, new_v.size, std::move(pv_seq), {}, {}, {}};
        log_merge(res_poi_v);
        if (old_data.data) unmap_file(old_data);
        unmap_file(new_data);
        if (old_v.data) unmap_file(old_v);
        if (new_v.data) unmap_file(new_v);
        log_time("  group:poi", gs);
        log_rss("poi");
    });

    // Group 5: cell changes
    std::vector<uint64_t> g_added, g_removed, a_added, a_removed, p_added, p_removed;
    std::thread t_cells([&]() {
        double gs = now_ms();
        // A cell pair index's cells, decoded: absent files are an index of none.
        auto diff_pair_cells = [&](const std::string& prefix, std::vector<uint64_t>& added,
                                   std::vector<uint64_t>& removed) {
            auto cells_of = [&](const std::string& dir) {
                const auto lists = parse_cell_lists(read_file(dir + "/" + prefix + "_cells.bin"),
                                                    read_file(dir + "/" + prefix + "_entries.bin"),
                                                    cell_pairs::format_of(prefix));
                std::vector<uint64_t> cells;
                cells.reserve(lists.size());
                for (const auto& kv : lists) cells.push_back(kv.first);
                return cells;
            };
            const std::vector<uint64_t> o = cells_of(old_dir), n = cells_of(new_dir);
            auto d = diff_cell_ids(reinterpret_cast<const char*>(o.data()), o.size(),
                                   reinterpret_cast<const char*>(n.data()), n.size(), sizeof(uint64_t));
            added = std::move(d.added);
            removed = std::move(d.removed);
        };
        {
            const GeoIndexMap old_geo(old_dir), new_geo(new_dir);
            CellIdDiff d = diff_geo_cells(old_geo.view, new_geo.view);
            g_added = std::move(d.added);
            g_removed = std::move(d.removed);
        }
        diff_pair_cells("admin", a_added, a_removed);
        diff_pair_cells("poi", p_added, p_removed);
        log_time("  group:cell_changes", gs);
    });

    // Group 6: place_nodes (no child files, simple fixed-stride merge)
    std::thread t_place([&]() {
        double gs = now_ms();
        // The place files' logical streams (decode_place_files).
        const bool follows = detached && detached->records == PatchFileId::PLACE_NODES;
        FileMergeResult& records = follows ? detached_merge : res_place_n;
        auto old_data = mmap_file_rw(merge_path(follows ? parent_old : old_dir, place_files::NODES_FILE));
        auto new_data = mmap_file(merge_path(follows ? parent_new : new_dir, place_files::NODES_FILE));
        // Handle missing place files gracefully (new feature, old builds may not have them)
        if (new_data.size == 0 && old_data.size == 0) {
            if (follows) detached_merge = res_place_n;
            if (old_data.data) unmap_file(old_data);
            if (new_data.data) unmap_file(new_data);
            log_time("  group:place (empty)", gs);
            return;
        }
        const bool unchanged = same_place_grid && sent_unchanged(old_data.data, old_data.size, new_data.data, new_data.size);
        // String remap on name_id field (offset 8); parent_poly_id (byte 16)
        // is an admin slot, which a polygon keeps.
        if (old_data.size > 0)
            remap_string_fields(old_data.data, old_data.size, PatchFileId::PLACE_NODES, place_stride,
                                follows ? parent_strings : str_remap);
        // A merge of the logical rows, the visible nodes in cell order and
        // then the hidden ones: a day's new node is an INSERT among MATCH
        // runs. No id remap: no file the patch rebuilds holds place node ids.
        auto pn_seq = unchanged ? match_all(old_data.size / place_stride)
                                : build_merge_seq(old_data.data, old_data.size, new_data.data, new_data.size, place_stride);
        records = {PatchFileId::PLACE_NODES, "place_nodes.bin", place_stride,
                       old_data.size, new_data.size, std::move(pn_seq), {}};
        log_merge(records);
        if (old_data.data) unmap_file(old_data);
        if (new_data.data) unmap_file(new_data);
        log_time("  group:place", gs);
        log_rss("place");
    });

    // Group 6b: postcode_centroids (no child files, a fixed-stride merge)
    std::thread t_postcode([&]() {
        double gs = now_ms();
        // The postcode centroid files' logical streams (decode_postcode_files).
        auto old_data = mmap_file_rw(merge_path(old_dir, postcode_files::CENTROIDS_FILE));
        auto new_data = mmap_file(merge_path(new_dir, postcode_files::CENTROIDS_FILE));
        if (new_data.size == 0 && old_data.size == 0) {
            res_postcodes = {PatchFileId::POSTCODE_CENTROIDS, postcode_files::CENTROIDS_FILE, postcode_stride, 0, 0, MergeSequence{}, {}};
            if (old_data.data) unmap_file(old_data);
            if (new_data.data) unmap_file(new_data);
            log_time("  group:postcode (empty)", gs);
            return;
        }
        const bool unchanged = sent_unchanged(old_data.data, old_data.size, new_data.data, new_data.size);
        // String remap on the postcode_id field (offset 8).
        if (old_data.size > 0)
            remap_string_fields(old_data.data, old_data.size, PatchFileId::POSTCODE_CENTROIDS, postcode_stride, str_remap);
        // A merge of the logical rows in cell order: a day's new centroid is
        // an INSERT among MATCH runs, a moved one a DELETE and an INSERT. No
        // id remap: no file the patch rebuilds holds a centroid's row.
        auto seq = unchanged ? match_all(old_data.size / postcode_stride)
                             : merge_postcode_centroids(old_data, new_data);
        res_postcodes = {PatchFileId::POSTCODE_CENTROIDS, postcode_files::CENTROIDS_FILE, postcode_stride, old_data.size, new_data.size,
                         seq, {}};
        log_merge(res_postcodes);
        if (old_data.data) unmap_file(old_data);
        if (new_data.data) unmap_file(new_data);
        log_time("  group:postcode", gs);
        log_rss("postcode");
    });

    // Group 6c: the postcode grid (no child files, a fixed-stride merge, no
    // string field)
    std::thread t_grid([&]() {
        double gs = now_ms();
        const size_t grid_stride = POSTCODE_GRID_STRIDE;
        // The grid's logical streams (decode_grid_file).
        auto old_data = mmap_file(merge_path(old_dir, postcode_grid::FILE_NAME));
        auto new_data = mmap_file(merge_path(new_dir, postcode_grid::FILE_NAME));
        if (new_data.size == 0 && old_data.size == 0) {
            res_grid = {PatchFileId::POSTCODE_GRID, postcode_grid::FILE_NAME, grid_stride, 0, 0, MergeSequence{}, {}};
            log_time("  group:grid (empty)", gs);
            return;
        }
        // A merge of the runs walked by their first cells, which ascend on
        // both days (build_keyed_merge_seq): a day's new run is an INSERT
        // among MATCH runs, one whose postcode or first cell moved a DELETE
        // and an INSERT, however many new runs come before a kept one. No id
        // remap: no file the patch rebuilds holds a run's row.
        const bool unchanged = sent_unchanged(old_data.data, old_data.size, new_data.data, new_data.size);
        auto seq = unchanged ? match_all(old_data.size / grid_stride)
                             : build_keyed_merge_seq(old_data.data, old_data.size, new_data.data, new_data.size, grid_stride);
        res_grid = {PatchFileId::POSTCODE_GRID, postcode_grid::FILE_NAME, grid_stride, old_data.size, new_data.size, seq, {}};
        log_merge(res_grid);
        if (old_data.data) unmap_file(old_data);
        if (new_data.data) unmap_file(new_data);
        log_time("  group:grid", gs);
        log_rss("grid");
    });

    // Group 6d: the postal cities (no child files, a fixed-stride merge, no
    // string field)
    std::thread t_postal([&]() {
        double ps = now_ms();
        const size_t postal_stride = POSTAL_CITY_STRIDE;
        // The table's logical streams (decode_postal_file).
        auto old_data = mmap_file(merge_path(old_dir, postal_cities::FILE_NAME));
        auto new_data = mmap_file(merge_path(new_dir, postal_cities::FILE_NAME));
        if (new_data.size == 0 && old_data.size == 0) {
            res_postal = {PatchFileId::POSTAL_CITIES, postal_cities::FILE_NAME, postal_stride, 0, 0, MergeSequence{}, {}};
            log_time("  group:postal (empty)", ps);
            return;
        }
        // A merge of the rows in (country, code) order: a postcode's new row
        // is an INSERT among MATCH rows, one whose name changed a DELETE and
        // an INSERT. No id remap: no file the patch rebuilds holds a row.
        const bool unchanged = sent_unchanged(old_data.data, old_data.size, new_data.data, new_data.size);
        auto seq = unchanged ? match_all(old_data.size / postal_stride)
                             : build_merge_seq(old_data.data, old_data.size, new_data.data, new_data.size, postal_stride);
        res_postal = {PatchFileId::POSTAL_CITIES, postal_cities::FILE_NAME, postal_stride, old_data.size, new_data.size, seq, {}};
        log_merge(res_postal);
        if (old_data.data) unmap_file(old_data);
        if (new_data.data) unmap_file(new_data);
        log_time("  group:postal", ps);
        log_rss("postal");
    });

    // Group 7: the admin geometry by slot, each family's slots (arc_index,
    // admin_polygons) and then its blocks (arc_vertices, admin_rings) along
    // them. A slot on both days is its old record (slot_family), its block
    // kept, edited (head and tail kept) or replaced; a birth or a recycled
    // slot's block is an INSERT, a death's a DELETE. A dir without them
    // merges empty files, which the serialization below leaves out.
    std::array<FileMergeResult, std::size(ADMIN_SLOT_FAMILIES)> res_slots, res_blocks;
    std::thread t_admin([&]() {
        double gs = now_ms();
        for (size_t f = 0; f < std::size(ADMIN_SLOT_FAMILIES); f++) {
            const AdminSlotFamily& family = ADMIN_SLOT_FAMILIES[f];
            const std::string slots_name = patch_file_names[static_cast<uint32_t>(family.slots)];
            const std::string blocks_name = patch_file_names[static_cast<uint32_t>(family.blocks)];
            const size_t stride = family.stride;
            // The slot files' logical streams (logical_families), the old one
            // mapped private for the string remap; the blocks where they sit.
            auto old_r = mmap_file_rw(merge_path(old_dir, slots_name));
            auto new_r = mmap_file(merge_path(new_dir, slots_name));
            auto old_b = mmap_file(old_dir + "/" + blocks_name);
            auto new_b = mmap_file(new_dir + "/" + blocks_name);
            if (old_b.data) madvise(const_cast<char*>(old_b.data), old_b.size, MADV_SEQUENTIAL);
            if (new_b.data) madvise(const_cast<char*>(new_b.data), new_b.size, MADV_SEQUENTIAL);
            const size_t n = old_r.size / stride;
            std::vector<uint32_t> old_offsets(n);
            for (size_t i = 0; i < n; i++) memcpy(&old_offsets[i], old_r.data + i * stride, 4);
            MergeSequence seq;
            OffsetFixups fixups;
            if (sent_unchanged(old_r.data, old_r.size, new_r.data, new_r.size)) {
                seq = match_all(n);
            } else {
                if (old_r.size > 0) remap_string_fields(old_r.data, old_r.size, family.slots, stride, str_remap);
                auto sf = slot_family(old_r.data, old_r.size, new_r.data, new_r.size, stride, 0, old_offsets);
                seq = std::move(sf.seq);
                fixups = std::move(sf.fixups);
                {
                    std::lock_guard<std::mutex> lock(log_mutex);
                    std::cerr << "  " << slots_name << " by slot: " << sf.stats << std::endl;
                }
                // The block merge reads each old record's block where it was.
                for (size_t i = 0; i < n; i++) memcpy(old_r.data + i * stride, &old_offsets[i], 4);
            }
            auto block_seq = build_vertex_byte_merge(seq, old_r.data, old_r.size, new_r.data, new_r.size,
                                                     old_b.data ? old_b.data : "", old_b.size,
                                                     new_b.data ? new_b.data : "", new_b.size, stride, 0, 1);
            res_slots[f] = {family.slots, slots_name, stride, old_r.size, new_r.size, std::move(seq), std::move(fixups), {}, {}};
            res_blocks[f] = {family.blocks, blocks_name, 1, old_b.size, new_b.size, std::move(block_seq), {}, {}, {}};
            log_merge(res_slots[f]);
            log_merge(res_blocks[f]);
            if (old_r.data) unmap_file(old_r);
            if (new_r.data) unmap_file(new_r);
            if (old_b.data) unmap_file(old_b);
            if (new_b.data) unmap_file(new_b);
        }
        log_time("  group:admin", gs);
        log_rss("admin");
    });

    // Group 8: the own names beside the admin polygons, records of a slot and
    // a string: a record whose string only moved MATCHes, one of a new
    // polygon or name is an INSERT. No id remap: no file holds their rows.
    FileMergeResult res_own;
    std::thread t_own([&]() {
        double gs = now_ms();
        const char* name = patch_file_names[static_cast<uint32_t>(PatchFileId::ADMIN_OWN_NAMES)];
        auto old_data = mmap_file_rw(old_dir + "/" + name);
        auto new_data = mmap_file(new_dir + "/" + name);
        const size_t stride = ADMIN_OWN_NAME_STRIDE;
        const bool unchanged = sent_unchanged(old_data.data, old_data.size, new_data.data, new_data.size);
        if (old_data.size > 0) remap_string_fields(old_data.data, old_data.size, PatchFileId::ADMIN_OWN_NAMES, stride, str_remap);
        auto seq = unchanged || (old_data.size == 0 && new_data.size == 0)
                       ? match_all(old_data.size / stride)
                       : build_merge_seq(old_data.data, old_data.size, new_data.data, new_data.size, stride);
        res_own = {PatchFileId::ADMIN_OWN_NAMES, name, stride, old_data.size, new_data.size, std::move(seq), {}};
        log_merge(res_own);
        if (old_data.data) unmap_file(old_data);
        if (new_data.data) unmap_file(new_data);
        log_time("  group:own names", gs);
    });

    t_addr.join(); t_street.join(); t_interp.join(); t_poi.join(); t_place.join(); t_postcode.join(); t_grid.join(); t_postal.join(); t_cells.join(); t_admin.join();
    t_own.join();
    log_time("All merge sequences + cell changes built", merge_start);
    // str_remap is kept alive for emit_sparse_delta below — it consumes
    // the map directly to decide which addr_postcodes / way_postcodes
    // positions actually shifted vs just got a string-tier remap. Freeing it here previously caused sparse_delta to
    // see an empty map → no remap applied during diff, patch applied the
    // full remap → verify mismatch (e.g. oceania/full addr_postcodes.bin
    // first_diff=267889).
    log_rss("merge phase");

    // The parent-id remap: the street ways' moved pairs, which the patcher
    // needs before the street ways' section, as the street replay's remap
    // they complete is what the address replay moves parent_way_id by. A dir
    // without address points sends them in the secondary remap instead.
    // Without it, every address on a moved way would differ day over day
    // (planet/full's addr_points was 4.89 GiB emitted as INSERT once).
    const bool has_addr = res_addr.old_size > 0 || res_addr.new_size > 0;
    const std::unordered_map<uint32_t, uint32_t> no_pairs;
    if (has_addr) {
        SEC("poi_parent_remap");
        uint32_t marker = POI_PARENT_REMAP_MARKER;
        wval(patch, &marker, 4);
        const uint32_t ns = append_remap_pairs(patch, res_ways.secondary_matches);
        std::cerr << "  POI parent-id remap: street_pairs=" << ns << std::endl;
    }

    // The hashes of a way pair's two old files, before the ways' section: the patcher's way replay
    // copies the node blocks of the groups the day leaves whole, with their rows' anchors, counts
    // and codes, and checks both files by them.
    auto append_way_pair_hashes = [&](const FileMergeResult& ways, PatchFileId nodes) {
        if (!ways.old_size && !ways.new_size) return;
        append_old_file_hash(patch, old_dir, ways.id);
        append_old_file_hash(patch, old_dir, nodes);
    };

    // Serialize merge results to patch in canonical order, freeing as we go.
    // v8: street ways go before addresses, whose parent_way_id the patcher
    // remaps through the street replay's remap. The parent seqs stay alive
    // for the side files (PARALLEL_DELTA_STRIDE).
    append_way_pair_hashes(res_ways, PatchFileId::STREET_NODES);
    serialize_merge(patch, res_ways, old_dir, new_dir, patcher_strings, offset_fixup_limits);
    serialize_merge(patch, res_nodes, old_dir, new_dir, patcher_strings, offset_fixup_limits);
    { std::vector<char>().swap(res_nodes.seq.data); }
    append_way_pair_hashes(res_interp_w, PatchFileId::INTERP_NODES);
    serialize_merge(patch, res_interp_w, old_dir, new_dir, patcher_strings, offset_fixup_limits);
    serialize_merge(patch, res_interp_n, old_dir, new_dir, patcher_strings, offset_fixup_limits);
    { std::vector<char>().swap(res_interp_n.seq.data); }
    // The hashes of the old addr_points.bin and addr_vertices.bin, before the address points'
    // section: the patcher's address replay copies the blobs the day leaves whole, each under its
    // old record's point, and checks both files by them.
    if (res_addr.old_size || res_addr.new_size) {
        append_old_file_hash(patch, old_dir, PatchFileId::ADDR_POINTS);
        append_old_file_hash(patch, old_dir, PatchFileId::ADDR_VERTICES);
    }
    serialize_merge(patch, res_addr, old_dir, new_dir, patcher_strings, offset_fixup_limits);
    // res_addr_v is built in t_addr only when a day has address points;
    // without them it keeps stride=0 and old/new sizes 0, which we treat as
    // "not built" → fall through to the emit_raw(ADDR_VERTICES) call later
    // in the section pipeline. Any other stride marks a merge ready to ship.
    if (res_addr_v.stride != 0) {
        serialize_merge(patch, res_addr_v, old_dir, new_dir, patcher_strings, offset_fixup_limits);
        { std::vector<char>().swap(res_addr_v.seq.data); }
    }
    // The hashes of the old R2 and V2 files, before the POI records' section: the patcher's POI
    // replay copies the blocks the day leaves whole, each under its old row's lat and lng, and
    // checks both files by them.
    if (res_poi_r.old_size || res_poi_r.new_size) {
        append_old_file_hash(patch, old_dir, PatchFileId::POI_RECORDS);
        append_old_file_hash(patch, old_dir, PatchFileId::POI_VERTICES);
    }
    serialize_merge(patch, res_poi_r, old_dir, new_dir, patcher_strings, offset_fixup_limits);
    serialize_merge(patch, res_poi_v, old_dir, new_dir, patcher_strings, offset_fixup_limits);
    { std::vector<char>().swap(res_poi_v.seq.data); }
    serialize_merge(patch, res_place_n, old_dir, new_dir, patcher_strings, offset_fixup_limits, same_place_grid);
    serialize_merge(patch, res_postcodes, old_dir, new_dir, patcher_strings, offset_fixup_limits);
    // The hash of the old postcode_grid.bin, before its section: a day that
    // changes no run sends the grid unchanged, and the patcher copies the old
    // file as it sits, held to the hash.
    if (res_grid.old_size) append_old_file_hash(patch, old_dir, PatchFileId::POSTCODE_GRID);
    serialize_merge(patch, res_grid, old_dir, new_dir, patcher_strings, offset_fixup_limits);
    // The postal cities' hash likewise: their names are text too.
    if (res_postal.old_size) append_old_file_hash(patch, old_dir, PatchFileId::POSTAL_CITIES);
    serialize_merge(patch, res_postal, old_dir, new_dir, patcher_strings, offset_fixup_limits);
    // The admin geometry, ahead of the admin cells: arc_index, arc_vertices,
    // admin_polygons, admin_rings. A file the new dir lacks gets no section,
    // as it got no full replacement (emit_raw): the patch lists no such
    // client file, and a dir without admin geometry (full, poi, the mode
    // dirs) carries no empty merge of the four. An empty one (Antarctica's
    // dirs hold no admin polygon) goes as a full replacement of nothing, 36
    // bytes against an empty merge's 56, as emit_raw sent it: COPY_OLD never
    // stands for an empty file (try_emit_copy_old).
    std::vector<FileMergeResult*> admin_files;
    for (size_t f = 0; f < res_slots.size(); f++) admin_files.insert(admin_files.end(), {&res_slots[f], &res_blocks[f]});
    admin_files.push_back(&res_own);  // the own names beside them, the same way
    for (FileMergeResult* r : admin_files) {
        struct stat st;
        if (stat(merge_path(new_dir, r->name).c_str(), &st) == 0) {
            if (st.st_size == 0) {
                write_full_replacement_head(patch, static_cast<uint32_t>(r->id), r->old_size, 0);
                std::cerr << "  " << r->name << ": full replace 0 bytes" << std::endl;
            } else {
                serialize_merge(patch, *r, old_dir, new_dir, patcher_strings, offset_fixup_limits);
            }
        }
        std::vector<char>().swap(r->seq.data);
    }
    malloc_trim(0); // return freed heap to OS
    log_rss("serialize");
    // The record families' logical files are read no more: removed beside
    // the corrections. The side files' deltas read theirs at the end, and an
    // address family without records its footprints (emit_raw).
    {
        std::vector<std::string> paths;
        for (const auto& dirs : logical_dirs())
            for (const LogicalFamily& family : logical_families())
                for (const char* file : family.files)
                    if (family.decode != decode_side_file && (res_addr_v.stride != 0 || file != std::string(addr_files::VERTICES_FILE)))
                        paths.push_back(dirs.second + "/" + file);
        removing.remove(std::move(paths));
    }
    double t0 = now_ms();

    // ID remaps were pre-computed in the parallel merge groups.
    // Cell changes were computed in parallel with merge groups.
    // Just need to compute the POI remap (kept as hash map).
    auto& w_rm_v = res_ways.id_remap;
    auto& a_rm_v = res_addr.id_remap;
    auto& i_rm_v = res_interp_w.id_remap;
    std::unordered_map<uint32_t,uint32_t> poi_rm_d;
    if (res_poi_r.old_size > 0 || res_poi_r.new_size > 0) {
        auto vec = derive_id_remap_from_merge(
            res_poi_r.seq,
            res_poi_r.old_size / poi_stride, poi_stride);
        poi_rm_d.reserve(vec.size());
        for (uint32_t i = 0; i < vec.size(); i++)
            if (vec[i] != NO_DATA) poi_rm_d[i] = vec[i];
        for (auto& [o,n] : res_poi_r.secondary_matches) poi_rm_d[o] = n;
    }
    log_time("POI remap", t0);

    // Emit cell changes
    SEC("cell_changes");
    { uint32_t marker = CELL_CHANGES_GEO_MARKER, na = g_added.size(), nr = g_removed.size();
      wval(patch, &marker, 4); wval(patch, &na, 4); wval(patch, &nr, 4);
      for (auto c : g_added) wval(patch, &c, 8); for (auto c : g_removed) wval(patch, &c, 8);
      std::cerr << "  Geo cell changes: +" << na << " -" << nr << std::endl; }
    { uint32_t marker = CELL_CHANGES_ADMIN_MARKER, na = a_added.size(), nr = a_removed.size();
      wval(patch, &marker, 4); wval(patch, &na, 4); wval(patch, &nr, 4);
      for (auto c : a_added) wval(patch, &c, 8); for (auto c : a_removed) wval(patch, &c, 8);
      std::cerr << "  Admin cell changes: +" << na << " -" << nr << std::endl; }
    { uint32_t marker = CELL_CHANGES_POI_MARKER, na = p_added.size(), nr = p_removed.size();
      wval(patch, &marker, 4); wval(patch, &na, 4); wval(patch, &nr, 4);
      for (auto c : p_added) wval(patch, &c, 8); for (auto c : p_removed) wval(patch, &c, 8);
      std::cerr << "  POI cell changes: +" << na << " -" << nr << std::endl; }

    // Emit secondary remap section (from merge results, no re-reads)
    std::cerr << "  Secondary matches: ways=" << res_ways.secondary_matches.size()
              << " addr=" << res_addr.secondary_matches.size()
              << " interp=" << res_interp_w.secondary_matches.size()
              << " poi=" << res_poi_r.secondary_matches.size() << std::endl;
    SEC("secondary_remap");
    { uint32_t marker = SECONDARY_REMAP_MARKER; wval(patch, &marker, 4);
      auto emit_remap = [&](PatchFileId fid, const std::unordered_map<uint32_t,uint32_t>& rm) {
          uint32_t file = static_cast<uint32_t>(fid);
          wval(patch, &file, 4);
          append_remap_pairs(patch, rm);
      };
      uint32_t n_files = 4; wval(patch, &n_files, 4);
      // v8: street pairs already went in the parent-id remap.
      emit_remap(PatchFileId::STREET_WAYS, has_addr ? no_pairs : res_ways.secondary_matches);
      emit_remap(PatchFileId::ADDR_POINTS, res_addr.secondary_matches);
      emit_remap(PatchFileId::INTERP_WAYS, res_interp_w.secondary_matches);
      emit_remap(PatchFileId::POI_RECORDS, res_poi_r.secondary_matches);
    }

    // --- Streaming entry corrections ---
    // Both days' geo indexes walked block by block, split across cores: for
    // each old cell, its lists' ids remapped on the fly and compared with the
    // new lists.
    double t1 = now_ms();

    // The merge of each of PARALLEL_DELTA_PARENTS, kept until the side files
    // are sent when a side file follows it.
    const std::map<PatchFileId, FileMergeResult*> parent_merges = {
        {PatchFileId::STREET_WAYS, &res_ways}, {PatchFileId::ADDR_POINTS, &res_addr},
        {PatchFileId::INTERP_WAYS, &res_interp_w}, {PatchFileId::POI_RECORDS, &res_poi_r},
        {PatchFileId::PLACE_NODES, &res_place_n}};
    // Free merge sequences (already serialized to patch), but those the side
    // files follow.
    { std::vector<char>().swap(res_nodes.seq.data); std::vector<char>().swap(res_interp_n.seq.data);
      std::vector<char>().swap(res_poi_v.seq.data); std::vector<char>().swap(res_postcodes.seq.data);
      std::vector<char>().swap(res_grid.seq.data); std::vector<char>().swap(res_postal.seq.data);
      for (const auto& [parent, merge] : parent_merges)
          if (!has_side_files(parent)) std::vector<char>().swap(merge->seq.data); }

    {
        const GeoIndexMap old_geo(old_dir), new_geo(new_dir);
        std::cerr << "  Streaming entry corrections: " << old_geo.view.rows() << " old cells, " << new_geo.view.rows()
                  << " new cells, +" << g_added.size() << " -" << g_removed.size() << std::endl;
        std::cerr << "  RSS before corrections: " << get_rss_mb() << " MiB" << std::endl;
        SEC("geodelta");
        // v8: an old id the remap doesn't map is a deleted record and drops
        // out (the patcher does the same when it replayed the file). A file
        // sent unchanged has no remap and keeps every id, as its copy does.
        const GeoEntryCorrections c = geo_entry_corrections(old_geo.view, new_geo.view, g_added, g_removed,
                                                            {&w_rm_v, &a_rm_v, &i_rm_v},
                                                            {!w_rm_v.empty(), !a_rm_v.empty(), !i_rm_v.empty()});
        for (size_t t = 0; t < geo_index::TABLES; t++) {
            std::cerr << "  " << patch_file_names[static_cast<uint32_t>(GEO_ENTRIES_FILES[t])] << ": " << c.cells[t]
                      << " cell corrections (" << c.sections[t].size() - 12 << " bytes)" << std::endl;
            patch.insert(patch.end(), c.sections[t].begin(), c.sections[t].end());
        }
    }

    // Free remaps
    { std::vector<uint32_t>().swap(w_rm_v); std::vector<uint32_t>().swap(a_rm_v);
      std::vector<uint32_t>().swap(i_rm_v); }
    malloc_trim(0);
    log_time("Streaming entry corrections", t1);
    log_rss("geo corrections");

    // The delta from a cell index as the patcher rebuilds it from an id remap
    // to the new one, for every index the old or the new dir holds. Admin
    // polygons keep their slots, so the admin index's remap is the identity.
    // The patcher writes through a cell_pairs::Writer, in the old index's
    // format (parent dictionaries or not, as its header says): a new index it
    // doesn't reproduce can't be rebuilt, and the diff never silently falls
    // back.
    auto emit_cell_index_delta = [&](PatchFileId entries_fid, const std::string& prefix,
                                     const std::unordered_map<uint32_t,uint32_t>& rm,
                                     const std::vector<uint64_t>& added, const std::vector<uint64_t>& removed) {
        const std::string cells = "/" + prefix + "_cells.bin", entries = "/" + prefix + "_entries.bin";
        struct stat st;
        if (stat((old_dir + cells).c_str(), &st) != 0 && stat((new_dir + cells).c_str(), &st) != 0) return;
        const cell_pairs::Format base = cell_pairs::format_of(prefix);
        auto new_c = read_file(new_dir + cells);
        auto new_e = read_file(new_dir + entries);
        auto old_c = read_file(old_dir + cells);
        const cell_pairs::Format format = cell_index_format(new_c, base);
        if (!(cell_index_format(old_c, base) == format))
            throw std::runtime_error("Cell index " + prefix + " has parent dictionaries on one day only: the patcher " +
                                     "writes the old index's format");
        auto new_lists = parse_cell_lists(new_c, new_e, base);
        if (write_cell_lists(new_lists, format) != std::make_pair(new_c, new_e))
            throw std::runtime_error("Cell index " + prefix + " has a layout write_cell_lists can't reproduce");
        const CellLists derived =
            rebuild_cell_lists(parse_cell_lists(old_c, read_file(old_dir + entries), base), rm, added, removed);
        std::vector<char> payload;
        const CellListDeltaCounts n = append_cell_list_delta(payload, derived, new_lists);
        SEC("celldelta:" << prefix);
        uint32_t marker = CELL_INDEX_DELTA_MARKER, file = static_cast<uint32_t>(entries_fid);
        uint64_t size = payload.size();
        wval(patch, &marker, 4); wval(patch, &file, 4); wval(patch, &size, 8);
        patch.insert(patch.end(), payload.begin(), payload.end());
        std::cerr << "  " << prefix << "_entries.bin: cell index delta (" << size << " bytes: " << n.gone << " gone and "
                  << n.fresh << " new cells, " << n.lost_runs << " lost and " << n.gained_runs << " gained runs)" << std::endl;
    };
    emit_cell_index_delta(PatchFileId::ADMIN_ENTRIES, "admin", {}, a_added, a_removed);
    emit_cell_index_delta(PatchFileId::POI_ENTRIES, "poi", poi_rm_d, p_added, p_removed);

    log_time("Entry corrections", t1);
    // No CELL_FLAGS section: every cell whose street / addr / interp list
    // appears or empties already carries an entry correction, which decides
    // the patcher's output on its own (planet: 0.09 MiB/day and a hash map
    // of every old geo cell).

    // --- Full-replacement sections ---
    // The fallback for a file the sections below can't delta (no old
    // file, a layout the merge can't take) and for a newly shipped string
    // tier. The patch tool's stride==0 path writes it byte-for-byte from
    // the patch stream. Old-build size is looked up so the `old_size`
    // header field is correct; missing old files (first-time addition)
    // show 0. The whole patch is zstd-compressed at the end of the diff
    // tool, so embedding raw file bytes here does not inflate the
    // final .gcpatch much.
    //
    // The footprints of an address family without records on either day go
    // this way: the section's sizes and bytes are the logical file's
    // (merge_path), and it holds none.
    auto emit_raw = [&](PatchFileId fid, const std::string& fname) {
        SEC("raw:" << fname);
        struct stat nst;
        // Skip only if the new dir doesn't hold the file. Empty files
        // (size 0) still need an entry so the patch tool creates an
        // empty file in the verify dir — otherwise cmp sees a missing
        // verify file vs an empty new file and reports a mismatch.
        if (stat((new_dir + "/" + fname).c_str(), &nst) != 0) return;
        const std::string new_path = merge_path(new_dir, fname), old_path = merge_path(old_dir, fname);
        if (stat(new_path.c_str(), &nst) != 0) throw std::runtime_error("Cannot read " + new_path);
        uint64_t new_size = (uint64_t)nst.st_size;
        struct stat ost;
        uint64_t old_size = (stat(old_path.c_str(), &ost) == 0) ? (uint64_t)ost.st_size : 0;

        // Unchanged short-circuit: emit a copy-old marker instead of dumping
        // the whole file when it's byte-identical to old.
        if (try_emit_copy_old(patch, static_cast<uint32_t>(fid), old_path, new_path,
                              old_size, new_size, fname.c_str()))
            return;

        write_full_replacement_head(patch, static_cast<uint32_t>(fid), old_size, new_size);
        if (new_size > 0) {
            auto new_m = mmap_file(new_path);
            if (new_m.data) {
                patch.insert(patch.end(), new_m.data, new_m.data + new_size);
                unmap_file(new_m);
            }
        }
        std::cerr << "  " << fname << ": full replace " << new_size << " bytes" << std::endl;
    };

    // Sparse position-keyed delta for files where strategy-2 keeps the
    // record index stable and the stored *value* is a slot or needs the
    // string remap to align old & new (postcode string ids shift via
    // str_remap). For unchanged
    // entries (vast majority day-over-day), the diff after remap matches
    // byte-for-byte and contributes 0 to the patch. For changed entries,
    // each emits 4 + value_stride bytes. Replaces full_replace which
    // dumped the entire file every day (planet was 666 MiB way_parents,
    // 208 MiB addr_postcodes, 208 MiB admin_parents, 63 MiB
    // postcode_centroids, 4 MiB way_postcodes — about 1.1 GiB
    // uncompressed cut from the patch).
    //
    // remap_kind:
    //   0 = none                  (raw byte compare; admin slots)
    //   2 = string id    (patcher_strings)
    // String ids are remapped as the patcher will remap them, so a moved
    // string the strings section sends no pair for arrives as a change.
    //
    // A side file (side_blocks.h) is diffed and sent as its values: the
    // section's sizes, its changes and a full replacement's payload are of
    // the logical file (merge_path), which the patcher encodes.
    auto emit_sparse_delta = [&](PatchFileId fid, const char* fname,
                                  uint32_t value_stride, uint32_t remap_kind) {
        SEC("sparse:" << fname);
        struct stat nst;
        if (stat((new_dir + "/" + fname).c_str(), &nst) != 0) return;
        const std::string new_path = merge_path(new_dir, fname), old_path = merge_path(old_dir, fname);
        if (stat(new_path.c_str(), &nst) != 0) throw std::runtime_error("Cannot read " + new_path);
        uint64_t new_size = (uint64_t)nst.st_size;
        struct stat ost;
        uint64_t old_size = (stat(old_path.c_str(), &ost) == 0) ? (uint64_t)ost.st_size : 0;
        // Unchanged short-circuit: emit a copy-old marker when byte-identical.
        // The sparse delta remaps OLD values via an id_remap before comparing,
        // so when an upstream array is non-deterministic the remap can be
        // spuriously non-identity and emit thousands of changes for a file that
        // is in fact byte-identical (observed: 30k way_parents entries on a
        // same-PBF planet diff).
        if (try_emit_copy_old(patch, static_cast<uint32_t>(fid), old_path, new_path,
                              old_size, new_size, fname))
            return;
        if (new_size > 0 && (new_size % value_stride != 0 || old_size == 0)) {
            // Stride mismatch OR introduction day (no old file): fall back to
            // full_replace. A sparse delta against an absent old file would
            // encode EVERY position as an 8-byte (pos,value) pair — 2x the
            // raw file — where a raw replacement compresses far better.
            if (old_size == 0)
                std::cerr << "  " << fname << ": no old file, using full replace ("
                          << new_size << " bytes)" << std::endl;
            else
            std::cerr << "  " << fname << ": stride mismatch (size " << new_size
                      << " not divisible by " << value_stride << "), using full replace" << std::endl;
            uint32_t fid_u = (uint32_t)fid;
            uint32_t stride = 0;
            uint32_t nfix = 0;
            uint64_t ds = new_size;
            wval(patch, &fid_u, 4);
            wval(patch, &stride, 4);
            wval(patch, &old_size, 8);
            wval(patch, &new_size, 8);
            wval(patch, &nfix, 4);
            wval(patch, &ds, 8);
            if (new_size > 0) {
                auto new_m = mmap_file(new_path);
                if (new_m.data) {
                    patch.insert(patch.end(), new_m.data, new_m.data + new_size);
                    unmap_file(new_m);
                }
            }
            return;
        }

        auto old_m = (old_size > 0) ? mmap_file(old_path) : MappedFile{0, 0};
        auto new_m = (new_size > 0) ? mmap_file(new_path) : MappedFile{0, 0};

        size_t old_n = (old_m.data ? old_m.size : 0) / value_stride;
        size_t new_n = (new_m.data ? new_m.size : 0) / value_stride;

        std::vector<char> delta_buf;
        delta_buf.reserve(std::min(new_n * (size_t)(4 + value_stride),
                                    (size_t)64 * 1024));
        uint32_t n_changes = 0;
        // Run-length stats — tells us whether changes cluster (run-length
        // encoding would shrink the fallback) or are scattered (only a
        // structural fix to slot-position stability helps).
        uint32_t n_runs = 0;
        uint32_t cur_run_len = 0;
        uint32_t max_run_len = 0;
        uint64_t sum_runs_len_sq = 0; // for mean-of-squares (run-length-aware size)
        uint32_t last_change_pos = UINT32_MAX;
        auto close_run = [&]() {
            if (cur_run_len > 0) {
                if (cur_run_len > max_run_len) max_run_len = cur_run_len;
                sum_runs_len_sq += (uint64_t)cur_run_len * cur_run_len;
                cur_run_len = 0;
            }
        };
        auto emit_change = [&](uint32_t pos, const char* val_ptr) {
            delta_buf.insert(delta_buf.end(),
                             reinterpret_cast<const char*>(&pos),
                             reinterpret_cast<const char*>(&pos) + 4);
            delta_buf.insert(delta_buf.end(), val_ptr, val_ptr + value_stride);
            n_changes++;
            if (last_change_pos != UINT32_MAX && pos == last_change_pos + 1) {
                cur_run_len++;
            } else {
                close_run();
                cur_run_len = 1;
                n_runs++;
            }
            last_change_pos = pos;
        };

        // The changed positions are found on every core (planet addr_postcodes:
        // 179M string remap lookups), then emitted in order: a u32 array, the
        // string remap on its values for kind 2.
        auto changed = [&](size_t pos) {
            uint32_t new_val; memcpy(&new_val, new_m.data + pos * 4, 4);
            if (pos >= old_n) return true;
            uint32_t old_val; memcpy(&old_val, old_m.data + pos * 4, 4);
            const uint32_t remapped = remap_side(fid, old_val, remap_kind);
            return remapped != new_val;
        };
        for (size_t pos : parallel_filter<size_t>(new_n, changed)) {
            uint32_t new_val; memcpy(&new_val, new_m.data + pos * 4, 4);
            emit_change((uint32_t)pos, reinterpret_cast<const char*>(&new_val));
        }

        close_run();
        // Hypothetical run-length-encoded size for diagnostic comparison.
        // Format would be (start_pos:u32, run_len:u32, values:run_len*vs).
        // Per-run overhead is 8 bytes (pos+len); per-value cost is vs bytes.
        size_t rle_payload_bytes = (size_t)n_runs * 8 + (size_t)n_changes * value_stride;
        double mean_run_len = n_runs ? (double)n_changes / (double)n_runs : 0.0;
        size_t sparse_section_bytes = 4 /*stride*/ + 8 /*old_size*/ + 8 /*new_size*/
                                       + 4 /*value_stride*/ + 4 /*remap_kind*/
                                       + 4 /*n_changes*/ + delta_buf.size();
        size_t full_section_bytes = 4 /*stride*/ + 8 + 8 + 4 /*nfix*/ + 8 /*ds*/ + (size_t)new_size;
        // NOTE: we used to fall back to FULL_REPLACE when sparse ≥ full.
        // That branch hid the underlying defect — sparse only grows past
        // full when >50% of positions appear "changed" after remap, which
        // means strategy-2 slot stability is broken upstream (the file
        // contents at slot[i] genuinely diverge day-over-day instead of
        // mostly matching via str_remap / postcode remap).
        // Per project direction: never silently fall back. Always emit
        // the sparse format and let the patch size expose the real cost
        // of any instability so the build-side fix can be tracked.
        uint32_t fid_u = (uint32_t)fid;

        uint32_t stride = SPARSE_DELTA_STRIDE;
        wval(patch, &fid_u, 4);
        wval(patch, &stride, 4);
        wval(patch, &old_size, 8);
        wval(patch, &new_size, 8);
        wval(patch, &value_stride, 4);
        wval(patch, &remap_kind, 4);
        wval(patch, &n_changes, 4);
        patch.insert(patch.end(), delta_buf.begin(), delta_buf.end());

        if (old_m.data) unmap_file(old_m);
        if (new_m.data) unmap_file(new_m);

        std::cerr << "  " << fname << ": sparse delta " << n_changes << "/"
                  << new_n << " (" << sparse_section_bytes
                  << " bytes vs " << new_size << " full"
                  << " runs=" << n_runs << " mean_run=" << mean_run_len
                  << " max_run=" << max_run_len
                  << " rle_payload=" << rle_payload_bytes << ")" << std::endl;
    };

    // v8: a per-record side file follows its parent's merge (old values of
    // kept records copied and remapped, inserted records' values inline),
    // then the values that changed. A name tier carries the merge runs
    // inline when its rows shift and its parent is patched separately.
    auto emit_parallel_delta = [&](const ParallelDeltaFile& f) {
        const char* fname = patch_file_names[(uint32_t)f.fid];
        struct stat nst, ost;
        if (stat((new_dir + "/" + fname).c_str(), &nst) != 0) return;
        // The values, as emit_sparse_delta reads them.
        const std::string new_path = merge_path(new_dir, fname), old_path = merge_path(old_dir, fname);
        if (stat(new_path.c_str(), &nst) != 0) throw std::runtime_error("Cannot read " + new_path);
        uint64_t new_size = (uint64_t)nst.st_size;
        uint64_t old_size = stat(old_path.c_str(), &ost) == 0 ? (uint64_t)ost.st_size : 0;
        const bool inline_runs = detached && f.parent == detached->records;
        const FileMergeResult& parent = inline_runs ? detached_merge : *parent_merges.at(f.parent);
        const size_t ps = parent.stride;
        const size_t p_old = ps ? parent.old_size / ps : 0, p_new = ps ? parent.new_size / ps : 0;
        if (ps == 0 || (!inline_runs && p_old == 0) || old_size != p_old * f.value_stride || new_size != p_new * f.value_stride) {
            if (inline_runs) throw std::runtime_error(std::string("Tag column row count differs from its parent: ") + fname);
            emit_sparse_delta(f.fid, fname, f.value_stride, f.remap_kind);
            return;
        }
        SEC("parallel:" << fname);
        if (try_emit_copy_old(patch, static_cast<uint32_t>(f.fid), old_path, new_path, old_size, new_size, fname))
            return;
        auto old_m = mmap_file(old_path);
        auto new_m = mmap_file(new_path);
        auto val = [](const MappedFile& m, size_t i) { uint32_t v; memcpy(&v, m.data + i * 4, 4); return v; };
        auto remap_value = [&](uint32_t v) -> uint32_t {
            return remap_side(f.fid, v, f.remap_kind);
        };
        std::vector<uint32_t> ins;
        std::vector<char> changes;
        uint32_t n_changes = 0;
        size_t oi = 0, ni = 0;
        auto walk = [&](uint8_t op, uint32_t count) {
            if (op == OP_MATCH_RUN || op == OP_REPLACE_RUN) {
                for (uint32_t k = 0; k < count; k++) {
                    uint32_t nv = val(new_m, ni + k);
                    if (remap_value(val(old_m, oi + k)) != nv) {
                        uint32_t pos32 = static_cast<uint32_t>(ni + k);
                        changes.insert(changes.end(), (const char*)&pos32, (const char*)&pos32 + 4);
                        changes.insert(changes.end(), (const char*)&nv, (const char*)&nv + 4);
                        n_changes++;
                    }
                }
                oi += count; ni += count;
            } else if (op == OP_INSERT_RUN) {
                for (uint32_t k = 0; k < count; k++) ins.push_back(val(new_m, ni + k));
                ni += count;
            } else if (op == OP_DELETE_RUN) {
                oi += count;
            }
        };
        // An unchanged parent's merge is one MATCH (sent_unchanged), as the
        // patcher walks a parent it copied.
        for_each_merge_op(parent.seq, ps, [&](uint8_t op, uint32_t count, const char*) { walk(op, count); });
        if (oi != p_old || ni != p_new) throw std::runtime_error(std::string("Parallel delta walk mismatch: ") + fname);
        uint32_t fid_u = (uint32_t)f.fid, stride = inline_runs ? DETACHED_PARALLEL_STRIDE : PARALLEL_DELTA_STRIDE,
                 pfid = (uint32_t)f.parent;
        uint32_t vs = f.value_stride, rk = f.remap_kind, n_ins = static_cast<uint32_t>(ins.size());
        wval(patch, &fid_u, 4); wval(patch, &stride, 4); wval(patch, &old_size, 8); wval(patch, &new_size, 8);
        wval(patch, &pfid, 4); wval(patch, &vs, 4); wval(patch, &rk, 4);
        if (inline_runs) {
            const size_t count_at = patch.size();
            uint32_t runs = 0, rows = 0;
            uint8_t last = OP_MATCH_RUN;
            wval(patch, &runs, 4);
            auto flush = [&] {
                if (!rows) return;
                wval(patch, &last, 1);
                wval(patch, &rows, 4);
                ++runs;
                rows = 0;
            };
            for_each_merge_op(parent.seq, ps, [&](uint8_t op, uint32_t count, const char*) {
                if (op == OP_REPLACE_RUN) op = OP_MATCH_RUN;
                if (op != last) flush();
                last = op;
                rows += count;
            });
            flush();
            memcpy(patch.data() + count_at, &runs, 4);
        }
        wval(patch, &n_ins, 4);
        if (n_ins) wval(patch, ins.data(), (size_t)n_ins * 4);
        wval(patch, &n_changes, 4);
        patch.insert(patch.end(), changes.begin(), changes.end());
        unmap_file(old_m); unmap_file(new_m);
        std::cerr << "  " << fname << ": parallel delta along " << patch_file_names[pfid] << ", " << n_ins
                  << " inserted values, " << n_changes << " changes of " << p_new << std::endl;
    };
    for (const auto& f : SPARSE_DELTA_FILES) {
        const auto before = patch.size();
        if (const ParallelDeltaFile* pf = parallel_delta_file(f.fid)) emit_parallel_delta(*pf);
        else emit_sparse_delta(f.fid, patch_file_names[(uint32_t)f.fid], f.value_stride, f.remap_kind);
        if (patch.size() != before && f.fid >= PatchFileId::PLACE_TAGS)
            std::cerr << "  " << patch_file_names[uint32_t(f.fid)] << ": " << patch.size() - before << " patch bytes\n";
    }
    for (const auto& parent : parent_merges) std::vector<char>().swap(parent.second->seq.data);
    // ADDR_VERTICES was already serialized as a byte-merge just after
    // res_addr when a day has address points. Only fall back to
    // FULL_REPLACE here for a dir without them on both
    // (res_addr_v.stride == 0).
    if (res_addr_v.stride == 0) {
        emit_raw(PatchFileId::ADDR_VERTICES, "addr_vertices.bin");
    }
    std::optional<std::vector<uint32_t>> chain_remap;
    auto emit_chain = [&](PatchFileId id) {
        const uint32_t fid = static_cast<uint32_t>(id);
        const char* name = patch_file_names[fid];
        if (!std::filesystem::exists(new_dir + "/" + name)) return;
        const auto old_path = merge_path(old_dir, name), new_path = merge_path(new_dir, name);
        FamilyFileMap old(old_path), next(new_path);
        const uint64_t old_size = old.map.size, new_size = next.map.size;
        if (next.size == FamilyFileMap::ABSENT) throw std::runtime_error("Cannot read " + new_path);
        if (try_emit_copy_old(patch, fid, old_path, new_path, old_size, new_size, name)) return;
        const size_t before = patch.size();
        wval(patch, &fid, sizeof fid);
        wval(patch, &CHAIN_DELTA_STRIDE, sizeof CHAIN_DELTA_STRIDE);
        wval(patch, &old_size, sizeof old_size);
        wval(patch, &new_size, sizeof new_size);
        if (id == PatchFileId::SEARCH_CHAINS) {
            chain_remap = chain_diff::dictionary(patch, old.map, next.map, file_records_max);
        } else {
            chain_diff::column(patch, old_dir, new_dir, id, old.map, next.map, chain_remap, file_records_max);
        }
        std::cerr << "  " << name << ": " << patch.size() - before << " patch bytes\n";
    };
    emit_chain(PatchFileId::SEARCH_CHAINS);
    for (auto id : CHAIN_COLUMNS) emit_chain(id);
    // A string tier the old dir lacks has no old file to rebuild from.
    for (int t = 0; t < STRING_TIER_COUNT; t++)
        if (tier_files.newly_shipped >> t & 1) emit_raw(string_tier_file_id(t), STRING_TIER_FILES[t]);

    // Every logical file is read: the rest go beside the compression.
    {
        std::vector<std::string> paths;
        for (const auto& dirs : logical_dirs()) {
            std::error_code ec;
            for (auto e = std::filesystem::directory_iterator(dirs.second, ec); !ec && e != std::filesystem::directory_iterator();
                 e.increment(ec))
                paths.push_back(e->path().string());
        }
        removing.remove(std::move(paths));
    }

    // Now safe to free str_remap — all consumers (sparse_delta above)
    // have finished using it.
    str_remap = SortedU32Map();

    // End marker
    SEC("end");
    uint32_t end_marker = SECTION_END_MARKER;
    wval(patch, &end_marker, 4);

    std::cerr << "\nUncompressed patch: " << patch.size() << " bytes ("
              << patch.size() / 1024 / 1024 << " MiB)"
              << " RSS=" << get_rss_mb() << " MiB" << std::endl;

    // Compress for transport, streaming straight into zstd: no staged
    // uncompressed copy, and a short write or zstd failure fails the diff.
    // The window is pinned to what a patcher on the zstd command accepts.
    {
        double tc = now_ms();
        std::string cmd = "zstd -19 --zstd=wlog=" + std::to_string(PATCH_ZSTD_WINDOW_LOG) + " -T0 -q -f -o '" + patch_path + "'";
        FILE* z = popen(cmd.c_str(), "w");
        size_t put = z ? fwrite(patch.data(), 1, patch.size(), z) : 0;
        int rc = z ? pclose(z) : -1;
        if (put != patch.size() || rc == -1 || !WIFEXITED(rc) || WEXITSTATUS(rc) != 0) {
            std::cerr << "Patch compression failed (wrote " << put << " of " << patch.size()
                      << " bytes, zstd rc=" << rc << ")" << std::endl;
            return 1;
        }
        struct stat cst; stat(patch_path.c_str(), &cst);
        std::cerr << "Compressed patch: " << cst.st_size << " bytes ("
                  << cst.st_size / 1024 / 1024 << " MiB)" << std::endl;
        log_time("zstd -19 -T0 compression", tc);
    }
    const double tr = now_ms();
    removing.wait();
    log_time("waited for the logical files' removal", tr);
    return 0;
}

// The one error edge for run().
int main(int argc, char* argv[]) {
    try {
        return run(argc, argv);
    } catch (const std::exception& e) {
        std::cerr << e.what() << std::endl;
        return 1;
    }
}
