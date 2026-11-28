#pragma once

#include "merge_sequence.h"
#include "patch_format.h"
#include "place_files.h"
#include "poi_files.h"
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

// Level separators determine tuple order but are implicit on the wire.
// Matching complete tuple bytes also handles a polygon changing level.
inline std::vector<uint32_t> dictionary(std::vector<char>& out, MappedFile old_file, MappedFile new_file,
                                        uint32_t max_rows = FILE_RECORDS_MAX) {
    auto old = tuples(old_file, max_rows), next = tuples(new_file, max_rows);
    std::unordered_map<std::string_view, uint32_t> old_ids;
    for (uint32_t i = 0; i < old.size(); ++i) old_ids.emplace(old[i], i);
    std::vector<uint32_t> old_of_new(next.size(), NO_DATA), remap(old.size(), NO_DATA);
    for (uint32_t i = 0; i < next.size(); ++i) {
        auto it = old_ids.find(next[i]);
        if (it != old_ids.end()) old_of_new[i] = it->second;
    }
    auto keep = identity_in_order(old_of_new);
    write_varint(out, old.size());
    write_varint(out, next.size());
    uint32_t o = 0, n = 0;
    while (n < next.size()) {
        uint32_t first = n;
        while (n < next.size() && !keep[n]) ++n;
        if (n > first) {
            run(out, OP_INSERT_RUN, n - first);
            for (uint32_t i = first; i < n; ++i) out.insert(out.end(), next[i].begin(), next[i].end());
        }
        if (n == next.size()) break;
        if (o < old_of_new[n]) run(out, OP_DELETE_RUN, old_of_new[n] - o);
        o = old_of_new[n];
        first = n;
        while (n < next.size() && keep[n] && old_of_new[n] == o) {
            remap[o++] = n++;
        }
        run(out, OP_MATCH_RUN, n - first);
    }
    if (o < old.size()) run(out, OP_DELETE_RUN, old.size() - o);
    std::vector<RemapPair> moved;
    for (uint32_t i = 0; i < next.size(); ++i) {
        if (keep[i] || old_of_new[i] == NO_DATA) continue;
        remap[old_of_new[i]] = i;
        moved.push_back({old_of_new[i], i});
    }
    std::sort(moved.begin(), moved.end(), [](RemapPair a, RemapPair b) { return a.from < b.from; });
    write_varint(out, moved.size());
    for (const auto& pair : moved) {
        const char* bytes = reinterpret_cast<const char*>(&pair);
        out.insert(out.end(), bytes, bytes + sizeof(pair));
    }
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
        auto parent = region / "admin";
        if (geometry.filename() == "minimal") parent = region / (dir.filename() == "none" ? "admin-minimal" : "admin-minimal-poi");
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
