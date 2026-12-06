// A dir's admin polygon records: admin_polygons.bin and admin_ring_index.bin. The builder writes
// them, the patcher decodes and encodes them (tools/gcs_codec.h: the polygons family), the diff
// decodes them, the server reads them in place (server/src/lib.rs AdminRecords) and the transport
// decoder writes them (server/src/transport/polygons.rs). Integers are little-endian.
//
// A record's logical form is its 16-byte AdminPolygonRecord (types.h): ring_offset u32, name_id
// u32, area f32, country_code u16, level_override u8, rank_address u8. The patch carries those
// rows; the files hold them as:
//
//   admin_polygons.bin: a 10-byte record a slot, its name_id (u32), its area (f32) and the code
//     (u16) of its last four bytes (country_code, level_override, rank_address: its triple); then
//     the code table, each code's triple (4 bytes) in code order; then the count of codes (u16).
//     A triple's code is the order it is first seen in, slot by slot, so the codes follow from
//     the rows alone; there are at most MAX_CODES. A file of no records is empty, with no table.
//   admin_ring_index.bin: each slot's ring_offset, then where the last ring block ends (the size
//     of admin_rings.bin), as a fixed index (fixed_index.h, ring_codec): a slot's ring block runs from its
//     value to the next.
#pragma once

#include <cstdint>
#include <cstring>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "fixed_index.h"

namespace admin_polygon_files {

// admin_ring_index.bin's codec, as arc_index.bin's: the Elias-Fano offset index (offset_index.h)
// is a third smaller, but its lookups slowed an admin lookup past its budget (the cities-shrink
// plan's gate Q: Cities find_admin warm median +10.6% over the C7 tree on the city points).
namespace ring_codec = fixed_index;

inline constexpr const char* FILE_NAME = "admin_polygons.bin";
inline constexpr const char* RING_INDEX = "admin_ring_index.bin";
// A logical row, a record, a code table entry, the code count.
inline constexpr size_t ROW = 16, RECORD = 10, ENTRY = 4, COUNT_BYTES = 2;
// The most codes a file holds: its count is a u16.
inline constexpr uint32_t MAX_CODES = 65535;

[[noreturn]] inline void malformed(const std::string& what) { throw std::runtime_error("Malformed admin polygons: " + what); }

inline uint32_t get32(const uint8_t* p) {
    uint32_t v;
    std::memcpy(&v, p, 4);
    return v;
}

// A logical row's triple: its last four bytes as a u32.
inline uint32_t triple_of(const uint8_t* row) { return get32(row + 12); }

// The codes of the triples of a stream of rows, first seen first: an open-addressed table over
// the triples seen, grown as they come. It holds at most MAX_CODES triples (u32) and 2^17 slots
// (u16): 512 KiB at the cap, the format's bound.
class CodeMap {
public:
    // The code of triple t, the next one when t is new; throws past MAX_CODES.
    uint16_t code(uint32_t t) {
        if (entries_.size() * 2 >= slots_.size()) grow();
        const size_t mask = slots_.size() - 1;
        for (size_t i = home(t, mask);; i = (i + 1) & mask) {
            const uint16_t s = slots_[i];
            if (s == FREE) {
                if (entries_.size() == MAX_CODES) malformed("more than 65535 (country code, level, rank) triples");
                slots_[i] = uint16_t(entries_.size());
                entries_.push_back(t);
                return slots_[i];
            }
            if (entries_[s] == t) return s;
        }
    }
    // Each code's triple, in code order.
    const std::vector<uint32_t>& entries() const { return entries_; }
    // The bytes it holds.
    size_t bytes() const { return entries_.capacity() * 4 + slots_.capacity() * 2; }

private:
    static constexpr uint16_t FREE = 0xFFFF;
    static size_t home(uint32_t t, size_t mask) { return size_t((uint64_t(t) * 0x9E3779B97F4A7C15ull) >> 40) & mask; }
    void grow() {
        const size_t n = slots_.empty() ? 64 : slots_.size() * 2;
        slots_.assign(n, FREE);
        for (size_t c = 0; c < entries_.size(); c++)
            for (size_t i = home(entries_[c], n - 1);; i = (i + 1) & (n - 1))
                if (slots_[i] == FREE) {
                    slots_[i] = uint16_t(c);
                    break;
                }
    }
    std::vector<uint32_t> entries_;
    std::vector<uint16_t> slots_;
};

// admin_polygons.bin written as its rows come: each row's record through sink at once, the code
// table and count at finish. The ring offsets are the caller's (ring_codec::Encoder).
template <class Sink>
class RecordWriter {
public:
    explicit RecordWriter(Sink sink) : sink_(std::move(sink)) {}
    void row(const uint8_t* r) {
        uint8_t rec[RECORD];
        std::memcpy(rec, r + 4, 8);
        const uint16_t c = codes_.code(triple_of(r));
        std::memcpy(rec + 8, &c, 2);
        sink_(rec, RECORD);
        rows_++;
    }
    void finish() {
        if (!rows_) return;
        for (const uint32_t t : codes_.entries()) sink_(reinterpret_cast<const uint8_t*>(&t), ENTRY);
        const uint16_t n = uint16_t(codes_.entries().size());
        sink_(reinterpret_cast<const uint8_t*>(&n), COUNT_BYTES);
    }
    uint64_t rows() const { return rows_; }
    const CodeMap& codes() const { return codes_; }

private:
    Sink sink_;
    CodeMap codes_;
    uint64_t rows_ = 0;
};

// Where a file's records and code table lie, from its size and its last COUNT_BYTES bytes
// (`tail`; null for an empty file).
struct Table {
    uint32_t codes = 0;
    uint64_t records = 0;
    uint64_t at = 0;  // where the table starts: the records' bytes
};
inline Table read_table(const uint8_t* tail, uint64_t size) {
    Table t;
    if (size == 0) return t;
    if (size < COUNT_BYTES || !tail) malformed("a file shorter than its code count");
    uint16_t n;
    std::memcpy(&n, tail, 2);
    t.codes = n;
    const uint64_t table = uint64_t(ENTRY) * n + COUNT_BYTES;
    if (size < table) malformed("a code table past the start of the file");
    t.at = size - table;
    if (t.at % RECORD) malformed("records of " + std::to_string(t.at) + " bytes, not whole records of 10");
    t.records = t.at / RECORD;
    if (t.records == 0) malformed("a code table without records");
    if (n == 0) malformed("records without codes");
    return t;
}

// The two files of the logical rows `rows` (n of them) beside an admin_rings.bin of `rings_end`
// bytes: admin_polygons.bin and admin_ring_index.bin (the builder's, the tests').
inline std::pair<std::vector<uint8_t>, std::vector<uint8_t>> encode(const uint8_t* rows, size_t n, uint32_t rings_end) {
    std::vector<uint8_t> polygons;
    RecordWriter writer([&](const uint8_t* p, size_t k) { polygons.insert(polygons.end(), p, p + k); });
    std::vector<uint32_t> offsets;
    offsets.reserve(n + 1);
    for (size_t i = 0; i < n; i++) {
        writer.row(rows + ROW * i);
        offsets.push_back(get32(rows + ROW * i));
    }
    writer.finish();
    offsets.push_back(rings_end);
    return {std::move(polygons), ring_codec::encode(offsets)};
}

// The logical rows of the two files (`polygons` of `psize` bytes, `index` of `isize`) beside an
// admin_rings.bin of `rings_end` bytes, each to emit(row), checked: a code past the table, a ring
// index of other than a value a record and the end, or one ending elsewhere than rings_end, is
// refused.
template <class Emit>
void decode(const uint8_t* polygons, uint64_t psize, const uint8_t* index, uint64_t isize, uint64_t rings_end, Emit emit) {
    const Table t = read_table(psize >= COUNT_BYTES ? polygons + psize - COUNT_BYTES : nullptr, psize);
    uint64_t i = 0;
    bool ended = false;
    ring_codec::decode(index, isize, [&](uint32_t offset) {
        if (ended) malformed("a ring index of more values than the records and the end");
        if (i == t.records) {
            if (offset != rings_end)
                malformed("a ring index ending at " + std::to_string(offset) + ", admin_rings.bin holds " + std::to_string(rings_end) + " bytes");
            ended = true;
            return;
        }
        const uint8_t* rec = polygons + RECORD * i;
        uint16_t c;
        std::memcpy(&c, rec + 8, 2);
        if (c >= t.codes) malformed("record " + std::to_string(i) + "'s code " + std::to_string(c) + ", past the table's " + std::to_string(t.codes));
        uint8_t row[ROW];
        std::memcpy(row, &offset, 4);
        std::memcpy(row + 4, rec, 8);
        std::memcpy(row + 12, polygons + t.at + uint64_t(ENTRY) * c, ENTRY);
        emit(static_cast<const uint8_t*>(row));
        i++;
    });
    if (!ended) malformed("a ring index of fewer values than the records and the end");
}

// A dir's records as their logical rows (ROW bytes each), its files read whole: none without
// admin_polygons.bin (the tests' and the tools').
inline std::vector<uint8_t> read_rows(const std::string& dir) {
    auto slurp = [](const std::string& path, bool& found) {
        std::ifstream f(path, std::ios::binary);
        found = bool(f);
        return std::vector<uint8_t>(std::istreambuf_iterator<char>(f), std::istreambuf_iterator<char>());
    };
    bool has_polygons = false, has_index = false, has_rings = false;
    const std::vector<uint8_t> polygons = slurp(dir + "/" + FILE_NAME, has_polygons);
    if (!has_polygons) return {};
    const std::vector<uint8_t> index = slurp(dir + "/" + RING_INDEX, has_index);
    if (!has_index) malformed(dir + " has admin_polygons.bin without admin_ring_index.bin");
    const std::vector<uint8_t> rings = slurp(dir + "/admin_rings.bin", has_rings);
    std::vector<uint8_t> rows;
    decode(polygons.data(), polygons.size(), index.data(), index.size(), rings.size(),
           [&](const uint8_t* row) { rows.insert(rows.end(), row, row + ROW); });
    return rows;
}

}  // namespace admin_polygon_files
