#pragma once

#include "merge_sequence.h"
#include "patch_format.h"
#include "place_files.h"
#include "poi_files.h"
#include <deque>
#include <string_view>

namespace chain_diff {

inline std::vector<std::string_view> tuples(MappedFile file, uint32_t max_rows = FILE_RECORDS_MAX) {
    std::vector<std::string_view> rows;
    size_t at = 0;
    SectionReader in(file.data, file.size, at, "chain dictionary");
    while (!in.at_end()) {
        if (rows.size() == max_rows) throw std::runtime_error("Chain dictionary exceeds the patch record limit");
        const size_t start = at;
        skip_chain_tuple(in);
        rows.emplace_back(file.data + start, at - start);
    }
    return rows;
}

inline void run(std::vector<char>& out, MergeOp op, uint32_t count) {
    out.push_back(static_cast<char>(op));
    write_varint(out, count);
}

inline void unpack(std::string_view row, std::vector<uint32_t>& slots) {
    size_t at = 0;
    SectionReader in(row.data(), row.size(), at, "chain tuple");
    read_chain_tuple(in, slots);
}

inline std::unordered_set<uint32_t> polygon_slots(const std::vector<std::string_view>& rows) {
    std::unordered_set<uint32_t> members;
    std::vector<uint32_t> slots;
    for (auto row : rows) {
        unpack(row, slots);
        members.insert(slots.begin(), slots.end());
    }
    return members;
}

// The surviving slots identify a tuple even when a whole boundary drops out
// of thousands of memberships, or a new boundary joins them on the next day.
struct TupleKeys {
    std::vector<std::string_view> common;
    std::deque<std::string> storage;
    std::unordered_map<std::string_view, uint32_t> exact, shortened;

    TupleKeys(const std::vector<std::string_view>& rows, const std::unordered_set<uint32_t>& other_slots) {
        std::vector<uint32_t> slots;
        std::vector<char> bytes;
        for (uint32_t i = 0; i < rows.size(); ++i) {
            auto raw = rows[i];
            exact.emplace(raw, i);
            unpack(raw, slots);
            const auto end = std::remove_if(slots.begin(), slots.end(), [&](uint32_t s) { return !other_slots.count(s); });
            if (end == slots.end()) {
                common.push_back(raw);
                continue;
            }
            bytes.clear();
            write_varint(bytes, end - slots.begin());
            for (auto it = slots.begin(); it != end; ++it) write_varint(bytes, *it);
            common.emplace_back(storage.emplace_back(bytes.begin(), bytes.end()));
            shortened.emplace(common.back(), i);
        }
    }

    uint32_t lookup(std::string_view raw, std::string_view key) const {
        if (auto it = exact.find(raw); it != exact.end()) return it->second;
        if (auto it = exact.find(key); it != exact.end()) return it->second;
        auto it = shortened.find(key);
        return it == shortened.end() ? NO_DATA : it->second;
    }
};

// Two old tuples may name the same new tuple after a polygon retires.
// The columns need both ids remapped even though the dictionary copies only one.
inline void write_id_runs(std::vector<char>& out, const std::vector<uint32_t>& remap) {
    uint32_t old = 0, previous_end = 0;
    while (old < remap.size()) {
        const uint32_t begin = old;
        while (old < remap.size() && remap[old] == NO_DATA) ++old;
        write_varint(out, old - begin);
        if (old == remap.size()) break;
        const uint32_t first = old++, target = remap[first];
        while (old < remap.size() && remap[old] != NO_DATA && remap[old] == target + (old - first)) ++old;
        write_varint(out, old - first);
        write_varint(out, zigzag32(target - previous_end));
        previous_end = target + (old - first);
    }
}

inline void write_dictionary_rows(std::vector<char>& out, const std::vector<std::string_view>& old,
                                  const std::vector<std::string_view>& next, const TupleKeys& before, const TupleKeys& after,
                                  const std::unordered_set<uint32_t>& old_slots) {
    std::vector<uint32_t> source(next.size()), recipe(next.size(), CHAIN_LITERAL), slots;
    std::map<ChainAdditions, uint32_t> recipe_ids;
    std::vector<ChainAdditions> recipes;
    for (uint32_t i = 0; i < next.size(); ++i) {
        source[i] = before.lookup(next[i], after.common[i]);
        if (source[i] == NO_DATA) continue;
        if (old[source[i]] == next[i]) {
            recipe[i] = CHAIN_COPY;
            continue;
        }
        unpack(next[i], slots);
        ChainAdditions additions;
        size_t encoded_size = varint_size(slots.size());
        for (uint32_t j = 0; j < slots.size(); ++j) {
            encoded_size += varint_size(slots[j]);
            if (!old_slots.count(slots[j])) additions.emplace_back(j, slots[j]);
        }
        // Re-encoding the slots would shorten a nonminimal varint.
        if (encoded_size != next[i].size()) continue;
        auto [it, inserted] = recipe_ids.emplace(additions, recipes.size());
        if (inserted) recipes.push_back(std::move(additions));
        if (it->second > UINT32_MAX - CHAIN_FIRST_RECIPE) throw std::runtime_error("Too many chain edits");
        recipe[i] = CHAIN_FIRST_RECIPE + it->second;
    }
    write_varint(out, recipes.size());
    for (const auto& additions : recipes) {
        write_varint(out, additions.size());
        for (auto [position, slot] : additions) {
            write_varint(out, position);
            write_varint(out, slot);
        }
    }
    uint32_t previous_end = 0;
    for (uint32_t i = 0; i < next.size();) {
        const uint32_t first = i++, kind = recipe[first];
        while (i < next.size() && recipe[i] == kind &&
               (kind == CHAIN_LITERAL || source[i] == source[first] + (i - first))) ++i;
        write_varint(out, kind);
        write_varint(out, i - first);
        if (kind == CHAIN_LITERAL) {
            for (uint32_t j = first; j < i; ++j) out.insert(out.end(), next[j].begin(), next[j].end());
        } else {
            write_varint(out, zigzag32(source[first] - previous_end));
            previous_end = source[first] + (i - first);
        }
    }
}

inline std::vector<uint32_t> dictionary(std::vector<char>& out, MappedFile old_file, MappedFile new_file,
                                        uint32_t max_rows = FILE_RECORDS_MAX) {
    const auto old = tuples(old_file, max_rows), next = tuples(new_file, max_rows);
    const auto old_slots = polygon_slots(old), new_slots = polygon_slots(next);
    const TupleKeys before(old, new_slots), after(next, old_slots);
    std::vector<uint32_t> retired;
    for (uint32_t slot : old_slots) if (!new_slots.count(slot)) retired.push_back(slot);
    std::sort(retired.begin(), retired.end());
    write_varint(out, old.size());
    write_varint(out, next.size());
    write_varint(out, retired.size());
    for (auto slot : retired) write_varint(out, slot);

    write_dictionary_rows(out, old, next, before, after, old_slots);
    std::vector<uint32_t> remap(old.size());
    for (uint32_t i = 0; i < old.size(); ++i) remap[i] = after.lookup(old[i], before.common[i]);
    write_id_runs(out, remap);
    return remap;
}

using RowKey = std::array<uint32_t, 3>;

// The chain variant has no parent on the device. On the build host use
// the parent's point in its original row order to find the merge runs.
inline std::vector<RowKey> parent_keys(std::filesystem::path dir, PatchFileId fid) {
    std::vector<RowKey> keys;
    if (dir.filename().empty()) dir = dir.parent_path();
    const auto geometry = dir.parent_path(), chains = geometry.parent_path();
    if (chains.filename() != "chains") return keys;
    auto region = chains.parent_path();
    if (fid == PatchFileId::POI_CHAINS) {
        auto path = region / "poi" / dir.filename() / "poi_records.bin";
        if (!std::filesystem::exists(path)) return keys;
        auto m = mmap_file(path);
        if (m.size < poi_files::FOOTER_BYTES) throw std::runtime_error("Missing POI footer in " + path.string());
        auto bytes = reinterpret_cast<const uint8_t*>(m.data);
        auto footer = poi_files::read_footer(bytes + m.size - poi_files::FOOTER_BYTES, m.size);
        keys.resize(footer.rows);
        for (size_t i = 0; i < keys.size(); ++i)
            memcpy(keys[i].data(), bytes + i * poi_files::ROW_BYTES, 2 * sizeof(uint32_t));
        unmap_file(m);
    } else if (fid == PatchFileId::PLACE_CHAINS) {
        const auto name = geometry.filename().string();
        auto parent = region / "full";
        if (name == "minimal") parent = region / (dir.filename() == "none" ? "admin-minimal" : "admin-minimal-poi");
        if (name.rfind(ADMIN_CHAINS_PREFIX, 0) == 0) parent = region / "admin";
        if (!std::filesystem::exists(parent / place_files::NODES_FILE)) return keys;
        auto c = mmap_file(parent / place_files::CELLS_FILE), n = mmap_file(parent / place_files::NODES_FILE);
        auto h = mmap_file(parent / place_files::HIDDEN_FILE);
        auto bytes = [](MappedFile m) { return reinterpret_cast<const uint8_t*>(m.data); };
        if (n.size < place_files::FOOTER_BYTES) throw std::runtime_error("Missing place footer in " + parent.string());
        place_files::decode(bytes(c), c.size, bytes(n), n.size, bytes(h), h.size, [&](const place_files::LogicalPlace& p) {
            RowKey key{0, 0, p.node.place_type};
            memcpy(key.data(), &p.node.lat, 2 * sizeof(float));
            keys.push_back(key);
        });
        unmap_file(c); unmap_file(n); unmap_file(h);
    }
    return keys;
}

// Isolated and flat directories can be diffed on their own. Neighbouring
// values distinguish repeated chain ids when their parent isn't available.
inline std::vector<RowKey> row_keys(const std::string& dir, PatchFileId fid, const std::vector<uint32_t>& rows) {
    if (rows.empty()) return {};
    auto keys = parent_keys(std::filesystem::path(dir).lexically_normal(), fid);
    if (!keys.empty()) {
        if (keys.size() != rows.size()) throw std::runtime_error("Parent row count differs from chain column in " + dir);
        return keys;
    }
    keys.resize(rows.size());
    for (size_t i = 0; i < rows.size(); ++i)
        for (size_t j = 0; j < keys[i].size() && j < rows.size() - i; ++j) keys[i][j] = rows[i + j];
    return keys;
}

inline void column(std::vector<char>& out, const std::string& old_dir, const std::string& new_dir, PatchFileId fid,
                   MappedFile old_file, MappedFile new_file, const std::optional<std::vector<uint32_t>>& remap, uint32_t max_rows) {
    require_merge_records("chain column", old_file.size, new_file.size, sizeof(uint32_t), max_rows);
    auto values = [](MappedFile m) {
        if (m.size % sizeof(uint32_t)) throw std::runtime_error("Invalid chain column size");
        std::vector<uint32_t> ids(m.size / sizeof(uint32_t));
        if (m.size) memcpy(ids.data(), m.data, m.size);
        return ids;
    };
    auto old = values(old_file), next = values(new_file);
    if (remap) {
        for (auto& id : old) {
            if (id != NO_DATA) id = remap->at(id);
        }
    }
    size_t oi = 0, ni = 0;
    MergeOp current = OP_MATCH_RUN;
    uint32_t count = 0;
    auto flush = [&] {
        if (!count) return;
        run(out, current, count);
        if (current == OP_INSERT_RUN || current == OP_REPLACE_RUN)
            for (size_t i = ni - count; i < ni; ++i) write_varint(out, next[i]);
        count = 0;
    };
    auto add = [&](MergeOp op, size_t n) {
        if (!n) return;
        if (current != op) { flush(); current = op; }
        count += n;
        if (op != OP_INSERT_RUN) oi += n;
        if (op != OP_DELETE_RUN) ni += n;
    };
    auto align_until = [&](size_t old_end, size_t new_end) {
        while (oi < old_end && ni < new_end) add(old[oi] == next[ni] ? OP_MATCH_RUN : OP_REPLACE_RUN, 1);
        add(OP_DELETE_RUN, old_end - oi);
        add(OP_INSERT_RUN, new_end - ni);
    };
    if (fid != PatchFileId::ADMIN_CHAINS && old != next && !old.empty() && !next.empty()) {
        auto a = row_keys(old_dir, fid, old), b = row_keys(new_dir, fid, next);
        auto seq = build_merge_seq(reinterpret_cast<const char*>(a.data()), a.size() * sizeof(RowKey),
                                   reinterpret_cast<const char*>(b.data()), b.size() * sizeof(RowKey), sizeof(RowKey));
        size_t o = 0, n = 0;
        for_each_merge_op(seq, sizeof(RowKey), [&](uint8_t op, uint32_t len, const char*) {
            if (op == OP_MATCH_RUN) {
                align_until(o, n);
                align_until(o + len, n + len);
            }
            if (op != OP_INSERT_RUN) o += len;
            if (op != OP_DELETE_RUN) n += len;
        });
    }
    align_until(old.size(), next.size());
    flush();
}

} // namespace chain_diff
