// The cell pair index files (cell_pairs.h): every list shape reads back from
// each kind of index, the Writer's bytes are fixed (the server's reader and
// fixture writer check the same bytes, server/src/cell_pairs/tests.rs), the
// Reader refuses each malformed part, a small region's index stays small, and
// a Writer with parent dictionaries holds a parent within its bound.
#include "cell_pairs.h"

#include <malloc.h>

#include <cstdio>
#include <fstream>
#include <map>
#include <random>
#include <string>
#include <vector>

#include "patch_format.h"
#include "scratch_dir.h"
#include "test_framework.h"

#if defined(__SANITIZE_ADDRESS__)
// ASan's runtime has it, but GCC ships no sanitizer/allocator_interface.h
// to declare it.
extern "C" size_t __sanitizer_get_current_allocated_bytes();
#endif

using gctest::refusal_of;
using namespace cell_pairs;

namespace {

using Lists = std::vector<std::pair<uint64_t, std::vector<uint32_t>>>;
using Files = std::pair<std::vector<char>, std::vector<char>>;

constexpr Format FORMATS[] = {ADMIN, ADMIN_DICT, POI};

// The level-10 cell of number n (face * 4^10 + its position).
uint64_t cell(uint64_t n) { return cell_of(n, 10); }

Files encode(const Lists& lists, Format format) {
    Files out;
    Writer writer(
        format, [&](const char* p, size_t n) { out.first.insert(out.first.end(), p, p + n); },
        [&](const char* p, size_t n) { out.second.insert(out.second.end(), p, p + n); });
    for (const auto& [c, ids] : lists) writer.add(c, ids.data(), ids.size());
    writer.finish();
    return out;
}

template <typename Src>
Lists decode_from(Src& cells, Src& entries, Format format) {
    Reader reader(cells, entries, format);
    Lists out;
    uint64_t c;
    std::vector<uint32_t> ids;
    while (reader.next(c, ids)) out.push_back({c, ids});
    return out;
}

Lists decode(const Files& files, Format format) {
    ByteSpan c{files.first.data(), files.first.size()}, e{files.second.data(), files.second.size()};
    return decode_from(c, e, format);
}

// Lists of every shape over parents at the bitmap's word ends and the last
// face's last parent, each holding its first and last children, runs of
// neighbours and lone cells: empty lists, one id, runs of ids, sparse ids
// with gaps of 1 to 4 bytes, repeated ids, interior flags, ids at the top of
// the bare and the u32 range, a list the row before has (SAME, a shared
// offset) and ones it has but for an id dropped, added or its flag toggled
// (EDIT), and at the last cell one of 0xFFFF ids.
Lists shapes(std::mt19937_64& rng) {
    Lists out;
    std::vector<uint32_t> prev = {3, 9};
    for (uint64_t parent : {0, 1, 63, 64, 65, 1000, 4095, 6143}) {
        std::vector<uint64_t> children = {0, 1, 2, 63, 64, 511, 1022, 1023};
        for (int k = 0; k < 40; k++) children.push_back(rng() % 1024);
        std::sort(children.begin(), children.end());
        children.erase(std::unique(children.begin(), children.end()), children.end());
        for (uint64_t child : children) {
            std::vector<uint32_t> l;
            switch (rng() % 14) {
            case 0: break;
            case 1: l = {static_cast<uint32_t>(rng() % 1000)}; break;
            case 2: l = {BARE}; break;
            case 3: l = {0xFFFFFFFFu}; break;
            case 4: for (uint32_t v = 100; v < 140; v++) l.push_back(v); break;
            case 5: for (int k = 0; k < 30; k++) l.push_back(static_cast<uint32_t>(rng() >> (8 * (rng() % 4) + 33))); break;
            case 6: for (int k = 0; k < 12; k++) l.push_back(static_cast<uint32_t>(rng() % 50)); break;
            case 7:
                for (int k = 0; k < 10; k++) l.push_back(static_cast<uint32_t>(rng() % 5000) | (rng() % 3 == 0 ? FLAG : 0));
                break;
            case 8: case 9: l = prev; break;
            case 10: l = prev; if (!l.empty()) l.erase(l.begin() + static_cast<long>(rng() % l.size())); break;
            case 11: l = prev; l.push_back(static_cast<uint32_t>(rng() % 6000)); break;
            case 12: l = prev; if (!l.empty()) l[0] ^= FLAG; break;
            default:
                for (uint32_t k = 0; k < 4; k++) {
                    const uint32_t at[] = {0, 255, 256, 65535, 65536, 16777215, 16777216, BARE};
                    l.push_back(at[rng() % 8] + k);
                }
            }
            std::sort(l.begin(), l.end());
            prev = l;
            out.push_back({cell(parent << 10 | child), l});
        }
    }
    out.back().second.clear();
    for (uint32_t k = 0; k < LIST_MAX; k++) out.back().second.push_back(k * 7);
    return out;
}

void write_bytes(const std::string& path, const std::vector<char>& bytes) {
    std::ofstream(path, std::ios::binary).write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}

}  // namespace

TEST(cell_pairs_every_list_shape_reads_back_from_each_kind) {
    std::mt19937_64 rng(20261109);
    ScratchDir dir("gctest-cellpairs");
    for (Format format : FORMATS) {
        const Lists lists = shapes(rng);
        const Files files = encode(lists, format);
        CHECK(decode(files, format) == lists);
        // From files through a 16-byte window: refilled mid-list, grown for long lists, read front to back.
        write_bytes(dir.path() + "/c.bin", files.first);
        write_bytes(dir.path() + "/e.bin", files.second);
        SequentialFileReader c(dir.path() + "/c.bin", 16), e(dir.path() + "/e.bin", 16);
        CHECK(decode_from(c, e, format) == lists);
        CHECK_EQ(c.rewinds() + e.rewinds(), uint64_t(0));
    }
}

// Every level an index can be at (5 to 13): lists in its first and last
// parents and those at the bitmap's word ends among them read back, and the
// bitmap runs to the last parent's word. Below level 8 a level's parents (6,
// 24 and 96) end inside a word.
TEST(cell_pairs_every_level_reads_back) {
    std::mt19937_64 rng(5);
    for (int level = MIN_LEVEL; level <= MAX_LEVEL; level++) {
        const uint64_t parents = parents_at(level);
        std::vector<uint64_t> at = {0, 1, parents - 2, parents - 1};
        for (uint64_t p : {63, 64, 65, 127, 128})
            if (p < parents) at.push_back(p);
        std::sort(at.begin(), at.end());
        at.erase(std::unique(at.begin(), at.end()), at.end());
        Lists lists;
        for (uint64_t parent : at)
            for (uint64_t child : {0, 1, 512, 1023}) {
                std::vector<uint32_t> l(1 + rng() % 5);
                for (uint32_t& id : l) id = static_cast<uint32_t>(rng() % 1000) | (rng() % 4 == 0 ? FLAG : 0);
                std::sort(l.begin(), l.end());
                lists.push_back({cell_of(parent << (2 * LEAF_LEVELS) | child, level), l});
            }
        for (Format format : FORMATS) {
            const Files files = encode(lists, format);
            CHECK(decode(files, format) == lists);
            uint32_t words;
            std::memcpy(&words, files.first.data() + files.first.size() - 4, 4);
            CHECK_EQ(words, static_cast<uint32_t>((parents - 1) / 64 + 1));
        }
    }
}

// The Writer's bytes for small indexes of each kind, which the server's tests
// read and its fixture writer writes; ADMIN's and POI's as they were before
// parent dictionaries. ADMIN: a block of a PLAIN row, a SAME row, an EDIT (9
// toggled, 12 added) and a row repeating an id, then an empty list in another
// parent. ADMIN_DICT: the same lists as local indexes after each parent's
// dictionary, the second parent's empty. POI: gaps of 1 to 4 bytes and a
// flagged id, a shared list, another parent.
static const Lists GOLDEN_ADMIN = {{cell(5), {3, 9}}, {cell(6), {3, 9}}, {cell(7), {3, 12, 9 | FLAG}},
                                   {cell(8), {7, 7}}, {cell(1030), {}}};
static const Lists GOLDEN_POI = {{cell(5), {1, 300, 70000, 20000000, 5 | FLAG}}, {cell(6), {1, 300, 70000, 20000000, 5 | FLAG}},
                                 {cell(2048), {42}}};

// The cells file of GOLDEN_ADMIN with parent dictionaries, by hash (ADMIN's
// but for its flags and the second parent's offset).
static constexpr uint64_t GOLDEN_DICT_CELLS_HASH = 0x868aabf8b77caa0eull;

// FNV-1a 64 of bytes: the long cells files of the golden indexes, compared by hash.
static uint64_t fnv1a(const std::vector<char>& bytes) {
    uint64_t h = 0xcbf29ce484222325ull;
    for (char b : bytes) h = (h ^ static_cast<uint8_t>(b)) * 0x100000001b3ull;
    return h;
}

TEST(cell_pairs_writer_bytes_are_fixed) {
    struct Case {
        const Lists* lists;
        Format format;
        size_t cells_bytes;
        uint64_t cells_hash;
        std::vector<uint8_t> entries;
    };
    const Case cases[] = {
        {&GOLDEN_ADMIN, ADMIN, 312, 0x736bd71a2827593bull, {36, 0, 4, 0, 6, 5, 8, 1, 24, 5, 0, 8, 0, 0, 0, 0, 0}},
        {&GOLDEN_ADMIN, ADMIN_DICT, 312, GOLDEN_DICT_CELLS_HASH,
         {4, 3, 100, 3, 0, 146, 37, 36, 0, 4, 0, 0, 1, 8, 1, 6, 5, 0, 2, 0, 0, 0, 0, 0, 0}},
        {&GOLDEN_POI, POI, 316, 0xa98150bcae9640a2ull, {8, 1, 1, 57, 42, 1, 67, 16, 1, 143, 27, 48, 1, 5, 2, 0, 42}},
    };
    for (const Case& c : cases) {
        const Files files = encode(*c.lists, c.format);
        CHECK_EQ(files.first.size(), c.cells_bytes);
        CHECK_EQ(fnv1a(files.first), c.cells_hash);
        CHECK(std::vector<uint8_t>(files.second.begin(), files.second.end()) == c.entries);
        CHECK(decode(files, c.format) == *c.lists);
    }
    // The admin block's parts: codes PLAIN, SAME, EDIT, PLAIN; {3, 9} as 2 << 1, no flagged ids, zigzag 3, gap
    // 5; the edit's ops (3 kept, 9 toggled: 2 << 2) and the added 12 as 12 << 1; {7, 7} with repeats against the
    // last first, 3. The cells file: the header, then parent 0's record, its leaf (rows 5 to 8) and its block at 0.
    const Files admin = encode(GOLDEN_ADMIN, ADMIN);
    const std::vector<uint8_t> head = {'G', 'C', 'P', '1', 1, 1, 10, 0, 0, 0, 0, 0, 0xE0, 1};
    CHECK(std::vector<uint8_t>(admin.first.begin(), admin.first.begin() + head.size()) == head);
    // The first parent's dictionary {3, 7, 9, 12}: n 4, min 3, w 4 (12 - 3 = 9) | c 3 (the last sum, 4) << 5, 3
    // bytes of bits: the chunk's first less min (0) in 4 bits, the sums 0 and 4 in 3 bits each, then 4, 6 and 9 in
    // 4 bits each, 22 bits. Its rows as local indexes: {0, 2}, SAME, an EDIT (2 toggled, 3 added) and {1, 1}; the
    // second parent's dictionary is empty, its row too. The cells file: flags 5, and each parent's first offset
    // its dictionary's (0, then 20).
    const Files dict = encode(GOLDEN_ADMIN, ADMIN_DICT);
    CHECK_EQ(int(dict.first[5]), 5);
    uint32_t second;
    std::memcpy(&second, dict.first.data() + dict.first.size() - FOOTER_BYTES - 4, 4);
    uint32_t offset;
    std::memcpy(&offset, dict.first.data() + second + 4 + LEAF_BYTES, 4);
    CHECK_EQ(offset, 20u);
}

// No cells, as Antarctica's admin dirs have: two empty files. A region of one
// cell: its bitmap is the words up to its parent's, never the 6 * 4^10 bits
// of a bitmap of its cells (CI's flat bitmap was 816 KiB at any size).
TEST(cell_pairs_small_regions_stay_small) {
    for (Format format : FORMATS) {
        const Files none = encode({}, format);
        // With parent dictionaries, the header alone at level 0: the patcher keeps the format it reads.
        const std::vector<char> header = {'G', 'C', 'P', '1', char(format.kind), char(format.flags()), 0, 0};
        CHECK(none.first == (format.dict ? header : std::vector<char>{}));
        CHECK(none.second.empty());
        CHECK(decode(none, format).empty());
        CHECK(decode(none, ADMIN_DICT == format ? ADMIN : format).empty());
    }
    for (auto [n, words] : {std::pair<uint64_t, size_t>{5, 1}, {64 << 10, 2}, {(uint64_t(6) << 20) - 1, 96}}) {
        const Files one = encode({{cell(n), {7}}}, ADMIN);
        CHECK_EQ(one.first.size(), HEADER_BYTES + (4 + LEAF_BYTES + 4) + 4 + words * 12 + 4 + FOOTER_BYTES);
        CHECK_EQ(one.second.size(), size_t(5));
    }
}

TEST(cell_pairs_writer_refuses_what_it_cant_write) {
    auto refusal = [](const Lists& lists, Format format = ADMIN) {
        return refusal_of<std::exception>([&] { encode(lists, format); });
    };
    std::vector<uint32_t> longest(LIST_MAX), past(LIST_MAX + 1);
    for (uint32_t k = 0; k < past.size(); k++) past[k] = k;
    CHECK_EQ(refusal({{cell(1), longest}}), std::string());
    CHECK_EQ(refusal({{cell(1), past}}), std::string("Cell holds 65536 entries, more than 65535"));
    CHECK_EQ(refusal({{cell(2), {1}}, {cell(1), {1}}}), std::string("cell_pairs::Writer: cells out of order"));
    CHECK_EQ(refusal({{cell(2), {1}}, {cell(2), {1}}}), std::string("cell_pairs::Writer: cells out of order"));
    CHECK_EQ(refusal({{cell(2), {1}}, {cell_of(9, 11), {1}}}), std::string("cell_pairs::Writer: cells of two levels"));
    CHECK(refusal({{cell_of(1, 4), {1}}}).find("is not a cell of levels 5 to 13") != std::string::npos);
    CHECK(refusal({{cell_of(1, 14), {1}}}).find("is not a cell of levels 5 to 13") != std::string::npos);
    CHECK(refusal({{7, {1}}}).find("is not a cell of levels 5 to 13") != std::string::npos);
    CHECK_EQ(refusal({{cell(1), {2, 1}}}), std::string("cell_pairs::Writer: a list out of order"));
}

namespace {

// A cells file put together by hand: the header, the records (a parent, its
// children, its offsets) and END_OF_RECORDS, then the tail they make.
struct Record {
    uint32_t parent;
    std::vector<unsigned> children;
    std::vector<uint32_t> offsets;
};
template <typename T>
void put(std::vector<char>& out, T v) {
    out.insert(out.end(), reinterpret_cast<const char*>(&v), reinterpret_cast<const char*>(&v) + sizeof v);
}
std::vector<char> cells_by_hand(Format format, const std::vector<Record>& records, uint8_t level = 10) {
    std::vector<char> out = {'G', 'C', 'P', '1', char(format.kind), char(format.flags()), char(level), 0};
    std::vector<uint32_t> starts;
    std::vector<uint64_t> bits;
    for (const Record& r : records) {
        starts.push_back(static_cast<uint32_t>(out.size()));
        put(out, r.parent);
        uint64_t leaf[LEAF_WORDS] = {};
        for (unsigned c : r.children) leaf[c / 64] |= uint64_t(1) << (c % 64);
        for (uint64_t w : leaf) put(out, w);
        for (uint32_t o : r.offsets) put(out, o);
        if (bits.size() <= r.parent / 64) bits.resize(r.parent / 64 + 1);
        bits[r.parent / 64] |= uint64_t(1) << (r.parent % 64);
    }
    put(out, END_OF_RECORDS);
    for (uint64_t w : bits) put(out, w);
    uint32_t before = 0;
    for (uint64_t w : bits) {
        put(out, before);
        before += static_cast<uint32_t>(__builtin_popcountll(w));
    }
    for (uint32_t s : starts) put(out, s);
    put(out, static_cast<uint32_t>(records.size()));
    put(out, static_cast<uint32_t>(bits.size()));
    return out;
}
std::vector<char> bytes(std::initializer_list<int> v) {
    std::vector<char> out;
    for (int b : v) out.push_back(static_cast<char>(b));
    return out;
}
std::string refusal_reading(const std::vector<char>& cells, const std::vector<char>& entries, Format format) {
    return refusal_of([&] { decode({cells, entries}, format); });
}

}  // namespace

namespace {

using Ranges = std::vector<std::pair<uint64_t, uint32_t>>;  // cell, rows

struct Range {
    uint64_t cell;
    uint32_t first, end;
    bool operator==(const Range& o) const { return cell == o.cell && first == o.first && end == o.end; }
};

std::vector<char> encode_ranges(const Ranges& ranges, int* entries_bytes = nullptr) {
    std::vector<char> out;
    int entries = 0;
    Writer writer(
        POSTCODE_CELLS, [&](const char* p, size_t n) { out.insert(out.end(), p, p + n); },
        [&](const char*, size_t n) { entries += int(n); });
    for (const auto& [c, rows] : ranges) writer.add_range(c, rows);
    writer.finish();
    if (entries_bytes) *entries_bytes = entries;
    return out;
}

// The ranges a file of rows in cell order has: each cell's first row and the
// next one's.
std::vector<Range> tiled(const Ranges& ranges) {
    std::vector<Range> out;
    uint32_t row = 0;
    for (const auto& [c, rows] : ranges) {
        out.push_back({c, row, row + rows});
        row += rows;
    }
    return out;
}

template <typename Src>
std::vector<Range> decode_ranges_from(Src& cells, uint32_t* end = nullptr) {
    ByteSpan none{nullptr, 0};
    Reader reader(cells, none, POSTCODE_CELLS);
    std::vector<Range> out;
    Range r{};
    while (reader.next_range(r.cell, r.first, r.end)) out.push_back(r);
    if (end) *end = reader.ranges_end();
    return out;
}

std::vector<Range> decode_ranges(const std::vector<char>& cells, uint32_t* end = nullptr) {
    ByteSpan c{cells.data(), cells.size()};
    return decode_ranges_from(c, end);
}

// Cells over parents at the bitmap's word ends and the last face's last
// parent, their first and last children, runs of neighbours and lone cells,
// holding one row, a few, a block's worth either side of 32, and thousands.
Ranges range_shapes(std::mt19937_64& rng) {
    Ranges out;
    for (uint64_t parent : {0, 1, 63, 64, 65, 1000, 4095, 6143}) {
        std::vector<uint64_t> children = {0, 1, 2, 63, 64, 511, 1022, 1023};
        for (int k = 0; k < 40; k++) children.push_back(rng() % 1024);
        std::sort(children.begin(), children.end());
        children.erase(std::unique(children.begin(), children.end()), children.end());
        for (uint64_t child : children) {
            const uint32_t sizes[] = {1, 1, 2, 5, 31, 32, 33, 64, 200, 22690};
            const uint32_t rows = sizes[rng() % std::size(sizes)];
            out.push_back({cell(parent << 10 | child), rows});
        }
    }
    return out;
}

}  // namespace

TEST(cell_pairs_every_range_reads_back) {
    std::mt19937_64 rng(20261117);
    ScratchDir dir("gctest-cellranges");
    const Ranges ranges = range_shapes(rng);
    int entries = -1;
    const std::vector<char> cells = encode_ranges(ranges, &entries);
    CHECK_EQ(entries, 0);
    uint32_t end = 0;
    CHECK(decode_ranges(cells, &end) == tiled(ranges));
    CHECK_EQ(end, tiled(ranges).back().end);
    // From a file through a 16-byte window: refilled mid-record, read front to back.
    write_bytes(dir.path() + "/c.bin", cells);
    SequentialFileReader c(dir.path() + "/c.bin", 16);
    CHECK(decode_ranges_from(c) == tiled(ranges));
    CHECK_EQ(c.rewinds(), uint64_t(0));
}

// Every level an index can be at: ranges in the first and last parents and
// those at the bitmap's word ends read back.
TEST(cell_pairs_ranges_at_every_level_read_back) {
    std::mt19937_64 rng(6);
    for (int level = MIN_LEVEL; level <= MAX_LEVEL; level++) {
        const uint64_t parents = parents_at(level);
        std::vector<uint64_t> at = {0, 1, parents - 2, parents - 1};
        for (uint64_t p : {63, 64, 65, 127, 128})
            if (p < parents) at.push_back(p);
        std::sort(at.begin(), at.end());
        at.erase(std::unique(at.begin(), at.end()), at.end());
        Ranges ranges;
        for (uint64_t parent : at)
            for (uint64_t child : {0, 1, 512, 1023})
                ranges.push_back({cell_of(parent << (2 * LEAF_LEVELS) | child, level), uint32_t(1 + rng() % 50)});
        const std::vector<char> cells = encode_ranges(ranges);
        CHECK(decode_ranges(cells) == tiled(ranges));
        uint32_t words;
        std::memcpy(&words, cells.data() + cells.size() - 4, 4);
        CHECK_EQ(words, static_cast<uint32_t>((parents - 1) / 64 + 1));
    }
}

// The Writer's bytes for a small ranges index, which the server's tests read
// and its fixture writer writes: three cells of parent 0 holding 3, 1 and 40
// rows, then a cell of parent 2 holding 2.
static const Ranges GOLDEN_RANGES = {{cell(5), 3}, {cell(6), 1}, {cell(7), 40}, {cell(2048), 2}};

TEST(cell_pairs_ranges_writer_bytes_are_fixed) {
    const std::vector<char> cells = encode_ranges(GOLDEN_RANGES);
    CHECK_EQ(cells.size(), size_t(328));
    CHECK_EQ(fnv1a(cells), 0x926643484cc72de1ull);
    CHECK(decode_ranges(cells) == tiled(GOLDEN_RANGES));
    // The header (kind 3, no flags), parent 0's record, its leaf (rows 5 to 7),
    // and its rows' first rows and its end: 0, 3, 4, then 44.
    const std::vector<uint8_t> head = {'G', 'C', 'P', '1', 3, 0, 10, 0, 0, 0, 0, 0, 0xE0, 0};
    CHECK(std::vector<uint8_t>(cells.begin(), cells.begin() + head.size()) == head);
    uint32_t payload[4];
    std::memcpy(payload, cells.data() + HEADER_BYTES + 4 + LEAF_BYTES, sizeof payload);
    CHECK(std::vector<uint32_t>(payload, payload + 4) == (std::vector<uint32_t>{0, 3, 4, 44}));
    // Parent 2's record (its child 0), then its payload: 44, then 46.
    uint32_t second[3];
    std::memcpy(second, cells.data() + HEADER_BYTES + 4 + LEAF_BYTES + 16, sizeof second);
    CHECK(std::vector<uint32_t>(second, second + 3) == (std::vector<uint32_t>{2, 1, 0}));
    std::memcpy(second, cells.data() + HEADER_BYTES + 2 * (4 + LEAF_BYTES) + 16, 8);
    CHECK(std::vector<uint32_t>(second, second + 2) == (std::vector<uint32_t>{44, 46}));
}

TEST(a_ranges_index_of_no_cells_is_an_empty_file) {
    const std::vector<char> none = encode_ranges({});
    CHECK(none.empty());
    uint32_t end = 7;
    CHECK(decode_ranges(none, &end).empty());
    CHECK_EQ(end, 0u);
    // One cell: its record holds its first row and its end.
    const std::vector<char> one = encode_ranges({{cell(5), 9}});
    CHECK_EQ(one.size(), HEADER_BYTES + (4 + LEAF_BYTES + 8) + 4 + 12 + 4 + FOOTER_BYTES);
}

TEST(cell_pairs_ranges_writer_refuses_what_it_cant_write) {
    auto refusal = [](const Ranges& ranges) { return refusal_of<std::exception>([&] { encode_ranges(ranges); }); };
    CHECK_EQ(refusal({{cell(1), 0xFFFFFFFFu}}), std::string());
    CHECK_EQ(refusal({{cell(1), 0}}), std::string("cell_pairs::Writer: a cell without rows"));
    CHECK_EQ(refusal({{cell(1), 0xFFFFFFFFu}, {cell(2), 1}}), std::string("Cell index rows past 2^32 - 1"));
    CHECK_EQ(refusal({{cell(2), 1}, {cell(1), 1}}), std::string("cell_pairs::Writer: cells out of order"));
    CHECK_EQ(refusal({{cell(2), 1}, {cell_of(9, 11), 1}}), std::string("cell_pairs::Writer: cells of two levels"));
    // A ranges index holds no lists, and an index of lists no ranges.
    CHECK_EQ(refusal_of<std::logic_error>([] {
                 Writer w(POSTCODE_CELLS, [](const char*, size_t) {}, [](const char*, size_t) {});
                 const uint32_t id = 1;
                 w.add(cell(1), &id, 1);
             }),
             std::string("cell_pairs::Writer: a list in a ranges index"));
    CHECK_EQ(refusal_of<std::logic_error>([] {
                 Writer w(ADMIN, [](const char*, size_t) {}, [](const char*, size_t) {});
                 w.add_range(cell(1), 1);
             }),
             std::string("cell_pairs::Writer: a range in an index of lists"));
}

// Each part of a ranges index the Reader checks, malformed by hand.
TEST(cell_pairs_reader_refuses_each_malformed_range) {
    const std::string m = "Malformed cell index: ";
    auto refusal = [](const std::vector<char>& cells, const std::vector<char>& entries = {}) {
        return refusal_of([&] {
            ByteSpan c{cells.data(), cells.size()}, e{entries.data(), entries.size()};
            Reader reader(c, e, POSTCODE_CELLS);
            uint64_t cell;
            uint32_t first, end;
            while (reader.next_range(cell, first, end)) {
            }
        });
    };
    // Two cells of 3 and 2 rows, then a cell of 4 in parent 1.
    const std::vector<Record> good = {{0, {5, 6}, {0, 3, 5}}, {1, {7}, {5, 9}}};
    CHECK_EQ(refusal(cells_by_hand(POSTCODE_CELLS, good)), std::string());
    struct Case { const char* why; std::vector<Record> records; };
    const Case cases[] = {
        {"a record that doesn't start where the one before ends", {{0, {5, 6}, {1, 3, 5}}, {1, {7}, {5, 9}}}},
        {"a record that doesn't start where the one before ends", {{0, {5, 6}, {0, 3, 5}}, {1, {7}, {6, 9}}}},
        {"a record that doesn't start where the one before ends", {{0, {5, 6}, {0, 3, 5}}, {1, {7}, {4, 9}}}},
        {"a cell without rows", {{0, {5, 6}, {0, 3, 3}}, {1, {7}, {3, 9}}}},
        {"a cell without rows", {{0, {5, 6}, {0, 0, 5}}, {1, {7}, {5, 9}}}},
        {"rows out of order", {{0, {5, 6}, {0, 3, 2}}, {1, {7}, {2, 9}}}},
        {"rows out of order", {{0, {5, 6}, {0, 3, 5}}, {1, {7}, {5, 1}}}},
    };
    for (const Case& c : cases) {
        const std::string got = refusal(cells_by_hand(POSTCODE_CELLS, c.records));
        if (got != m + c.why) std::printf("    want %s, got %s\n", c.why, got.c_str());
        CHECK_EQ(got, m + c.why);
    }
    // A record whose payload is one short: its end is the next record's number.
    CHECK_EQ(refusal(cells_by_hand(POSTCODE_CELLS, {{0, {5, 6}, {0, 3}}, {1, {7}, {5, 9}}})), m + "rows out of order");
    // A ranges index has no entries file, and is no index of lists.
    CHECK_EQ(refusal(cells_by_hand(POSTCODE_CELLS, good), bytes({0})), m + "entries beside a ranges index");
    CHECK_EQ(refusal(cells_by_hand(POI, {{0, {5}, {0}}})), m + "a cells file of another kind of index");
    CHECK_EQ(refusal_reading(cells_by_hand(POSTCODE_CELLS, good), {}, POI),
             m + "a cells file of another kind of index");
}

// Each part the Reader checks, malformed by hand, and refused as it is.
TEST(cell_pairs_reader_refuses_each_malformed_part) {
    const std::string m = "Malformed cell index: ";
    // One block of two rows: {3, 9} PLAIN and SAME.
    const std::vector<Record> one = {{0, {5, 6}, {0}}};
    const std::vector<char> good_block = bytes({4, 0, 4, 0, 6, 5});
    CHECK_EQ(refusal_reading(cells_by_hand(ADMIN, one), good_block, ADMIN), std::string());
    const std::vector<char> cells = cells_by_hand(ADMIN, one);
    struct Case { const char* why; std::vector<char> cells, entries; Format format; };
    std::vector<Case> cases;
    auto with = [&](std::vector<char> c, size_t at, char v) { c[at] = v; return c; };
    cases.push_back({"entries without cells", {}, good_block, ADMIN});
    cases.push_back({"a cells file too short for its header", std::vector<char>(cells.begin(), cells.begin() + 12), good_block, ADMIN});
    cases.push_back({"not a GCP1 cells file", with(cells, 0, 'X'), good_block, ADMIN});
    cases.push_back({"a cells file of another kind of index", cells, good_block, POI});
    cases.push_back({"a cells file of another kind of index", with(cells, 5, 3), good_block, ADMIN});
    cases.push_back({"a header past the levels it takes", with(cells, 6, 4), good_block, ADMIN});
    cases.push_back({"a header past the levels it takes", with(cells, 6, 14), good_block, ADMIN});
    cases.push_back({"a header past the levels it takes", with(cells, 7, 1), good_block, ADMIN});
    cases.push_back({"a cells file without records", cells_by_hand(ADMIN, {}), {}, ADMIN});
    cases.push_back({"parent records out of order", cells_by_hand(ADMIN, {{1, {5, 6}, {0}}, {1, {7, 8}, {6}}}), good_block, ADMIN});
    cases.push_back({"parent records out of order", cells_by_hand(ADMIN, {{6144, {5}, {0}}}), good_block, ADMIN});
    cases.push_back({"records past the end of the cells file", std::vector<char>(cells.begin(), cells.begin() + 8 + 136 + 2), good_block, ADMIN});
    cases.push_back({"a parent record past the end of the cells file", std::vector<char>(cells.begin(), cells.begin() + 8 + 100), good_block, ADMIN});
    cases.push_back({"a parent record past the end of the cells file", std::vector<char>(cells.begin(), cells.begin() + 8 + 134), good_block, ADMIN});
    cases.push_back({"a parent record without rows", cells_by_hand(ADMIN, {{0, {}, {}}}), {}, ADMIN});
    cases.push_back({"a block where none starts", cells_by_hand(ADMIN, {{0, {5, 6}, {1}}}), good_block, ADMIN});
    cases.push_back({"codes past a block's rows", cells, bytes({4, 1, 4, 0, 6, 5}), ADMIN});
    cases.push_back({"a block whose first row isn't PLAIN", cells, bytes({5, 0, 4, 0, 6, 5}), ADMIN});
    cases.push_back({"a row code of 3", cells, bytes({12, 0, 4, 0, 6, 5}), ADMIN});
    cases.push_back({"a list of more than 65535 ids", cells, bytes({4, 0, 0x80, 0x80, 0x08, 0}), ADMIN});
    cases.push_back({"a list of more than 65535 ids", cells, bytes({4, 0, 0xFE, 0xFF, 0x07, 4, 0}), ADMIN});
    cases.push_back({"an id past the ids a list holds", cells, bytes({4, 0, 2, 0, 1}), ADMIN});           // zigzag -1
    cases.push_back({"an id past the ids a list holds", cells, bytes({4, 0, 2, 0, 0x80, 0x80, 0x80, 0x80, 0x10}), ADMIN});
    cases.push_back({"an id past the ids a list holds", cells, bytes({4, 0, 4, 0, 6, 0xFF, 0xFF, 0xFF, 0xFF, 0x07}), ADMIN});
    // Row 1 an EDIT of {3, 9}.
    cases.push_back({"an edit op of 3", cells, bytes({8, 0, 4, 0, 6, 5, 3, 0}), ADMIN});
    cases.push_back({"edit ops past the list", cells, bytes({8, 0, 4, 0, 6, 5, 0x10, 0}), ADMIN});
    cases.push_back({"an edit of a list with a repeated id", cells, bytes({8, 0, 5, 0, 6, 0, 0, 0}), ADMIN});
    cases.push_back({"an edit to a list with a repeated id", cells, bytes({8, 0, 4, 0, 6, 5, 0, 1, 6}), ADMIN});
    cases.push_back({"an added id past 32 bits", cells, bytes({8, 0, 4, 0, 6, 5, 0, 1, 0x80, 0x80, 0x80, 0x80, 0x10}), ADMIN});
    cases.push_back({"a varint past 64 bits", cells, bytes({4, 0, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x7F}), ADMIN});
    cases.push_back({"a list past the end of the entries file", cells, bytes({4, 0, 4, 0, 6}), ADMIN});
    cases.push_back({"entries past the last list", cells, bytes({4, 0, 4, 0, 6, 5, 0}), ADMIN});
    // The tail.
    const size_t tail = cells.size() - (12 + 4 + FOOTER_BYTES);
    cases.push_back({"a tail that isn't the records'", [&] { auto c = cells; c.insert(c.end(), 0); return c; }(), good_block, ADMIN});
    cases.push_back({"a parent bitmap that isn't the records'", with(cells, tail, 3), good_block, ADMIN});
    cases.push_back({"ranks that aren't the bitmap's", with(cells, tail + 8, 1), good_block, ADMIN});
    cases.push_back({"a directory that isn't the records'", with(cells, tail + 12, 9), good_block, ADMIN});
    cases.push_back({"a footer that isn't the tail's", with(cells, tail + 20, 2), good_block, ADMIN});
    // Direct lists: two rows, the second sharing the first's offset.
    const std::vector<char> direct = cells_by_hand(POI, {{0, {5, 6}, {0, 0}}});
    CHECK_EQ(refusal_reading(direct, bytes({4, 0, 3, 0, 5}), POI), std::string());
    cases.push_back({"a list where none starts", cells_by_hand(POI, {{0, {5, 6}, {0, 2}}}), bytes({4, 0, 3, 0, 5}), POI});
    cases.push_back({"a list where none starts", cells_by_hand(POI, {{0, {5}, {1}}}), bytes({4, 0, 3, 0, 5}), POI});
    // Group varint gaps: {3, 4, 300}, lengths 1 and 2 bytes; then lengths past the list, and a gap in 2 bytes
    // that takes 1.
    CHECK_EQ(refusal_reading(cells_by_hand(POI, {{0, {5}, {0}}}), bytes({6, 0, 3, 0x04, 0, 0x2B, 1}), POI), std::string());
    cases.push_back({"gap lengths past a list", cells_by_hand(POI, {{0, {5}, {0}}}), bytes({6, 0, 3, 0x14, 0, 0x2B, 1}), POI});
    cases.push_back({"a gap longer than it takes", cells_by_hand(POI, {{0, {5}, {0}}}), bytes({6, 0, 3, 0x05, 0, 0, 0x2B, 1}), POI});
    for (const Case& c : cases) {
        const std::string got = refusal_reading(c.cells, c.entries, c.format);
        if (got != m + c.why) std::printf("    want %s, got %s\n", c.why, got.c_str());
        CHECK_EQ(got, m + c.why);
    }
}

// An index read as ADMIN reads with parent dictionaries where its header says
// so, and says which it read (the patcher writes the next day's in it); read
// as ADMIN_DICT, an index without them is another kind, as one of another
// kind is either way. format_in tells from the bytes, an empty file ADMIN.
TEST(cell_pairs_an_admin_index_is_read_in_the_format_its_header_says) {
    const std::string m = "Malformed cell index: ";
    std::mt19937_64 rng(7);
    const Lists lists = shapes(rng);
    for (const Format format : {ADMIN, ADMIN_DICT}) {
        const Files files = encode(lists, format);
        ByteSpan c{files.first.data(), files.first.size()}, e{files.second.data(), files.second.size()};
        Reader reader(c, e, ADMIN);
        CHECK(reader.format() == format);
        CHECK(decode(files, ADMIN) == lists);
        CHECK(format_in(files.first.data(), files.first.size(), ADMIN) == format);
        CHECK(format_in(files.first.data(), files.first.size(), POI) == POI);
    }
    CHECK(format_in(nullptr, 0, ADMIN) == ADMIN);
    CHECK_EQ(refusal_reading(encode(lists, ADMIN).first, encode(lists, ADMIN).second, ADMIN_DICT),
             m + "a cells file of another kind of index");
    CHECK_EQ(refusal_reading(encode(lists, ADMIN_DICT).first, encode(lists, ADMIN_DICT).second, POI),
             m + "a cells file of another kind of index");
    // The Writer takes parent dictionaries only in blocks with interior groups.
    const Lists one = {{cell(1), {7}}};
    CHECK(refusal_of<std::logic_error>([&] { encode(one, Format{Kind::DIRECT, true, Gaps::GROUP_VARINT, true}); }) != "");
    CHECK(refusal_of<std::logic_error>([&] { encode(one, Format{Kind::BLOCKS, false, Gaps::VARINT, true}); }) != "");
}

TEST(cell_pairs_refuses_parent_dictionaries_with_group_varint_gaps) {
    constexpr Format grouped{Kind::BLOCKS, true, Gaps::GROUP_VARINT};
    constexpr Format unsupported{Kind::BLOCKS, true, Gaps::GROUP_VARINT, true};
    const Lists lists = {{cell(5), {10, 50}}, {cell(6), {30}}};
    CHECK(decode(encode(lists, grouped), grouped) == lists);
    CHECK(!refusal_of<std::logic_error>([&] { encode(lists, unsupported); }).empty());

    const auto cells = cells_by_hand(unsupported, {{0, {5, 6}, {0}}});
    const auto entries = bytes({3, 10, 102, 3, 0, 76, 161, 0, 0, 4, 0, 0, 0, 1, 2, 0, 2});
    CHECK(!refusal_of<std::runtime_error>([&] { format_in(cells.data(), cells.size(), grouped); }).empty());
    for (Format format : {ADMIN, grouped, unsupported})
        CHECK_EQ(refusal_reading(cells, entries, format), "Malformed cell index: a cells file of another kind of index");
}

// A parent's dictionary is read checked: one dictionary of each parent's ids,
// the Writer's one encoding of it, and each entry listed. GOLDEN_ADMIN's
// first parent: its dictionary {3, 7, 9, 12} (bytes 0 to 6) and its block of
// {0, 2}, SAME, an EDIT and {1, 1} (bytes 7 to 19); the second parent's
// empty dictionary (20) and its empty row's block (21 to 24).
TEST(cell_pairs_reader_refuses_each_malformed_dictionary) {
    const std::string m = "Malformed cell index: ";
    const Files good = encode(GOLDEN_ADMIN, ADMIN_DICT);
    CHECK(decode(good, ADMIN_DICT) == GOLDEN_ADMIN);
    const std::vector<char>& cells = good.first;
    const std::vector<char>& entries = good.second;
    auto with = [&](size_t at, int v) { auto e = entries; e[at] = static_cast<char>(v); return e; };
    auto spliced = [&](size_t at, size_t gone, std::initializer_list<int> put) {
        auto e = entries;
        e.erase(e.begin() + static_cast<long>(at), e.begin() + static_cast<long>(at + gone));
        e.insert(e.begin() + static_cast<long>(at), put.begin(), put.end());
        return e;
    };
    // A dictionary at a parent's first offset: the second parent's moved one byte on.
    std::vector<char> moved = cells;
    uint32_t second;
    std::memcpy(&second, moved.data() + moved.size() - FOOTER_BYTES - 4, 4);
    const uint32_t off = 21;
    std::memcpy(moved.data() + second + 4 + LEAF_BYTES, &off, 4);
    struct Case { const char* why; std::vector<char> cells, entries; };
    const std::vector<Case> cases = {
        {"a dictionary where none starts", moved, entries},
        // n past the parent's 4 rows of LIST_MAX ids.
        {"a dictionary longer than its parent's lists", cells, spliced(0, 1, {0x81, 0x80, 0x10})},
        {"a dictionary past the ids it holds", cells, spliced(1, 1, {0x80, 0x80, 0x80, 0x80, 0x08})},  // min 2^31
        {"a dictionary past the ids it holds", cells, spliced(2, 1, {0x80, 0x08})},                    // w | c << 5 past 10 bits
        {"a dictionary longer than its entries", cells, with(3, 40)},
        {"a dictionary past the end of the entries file", cells, std::vector<char>(entries.begin(), entries.begin() + 5)},
        {"a dictionary longer than its bytes", cells, spliced(2, 2, {4 | 3 << 5, 1})},                 // 22 bits in 1 byte
        {"a dictionary longer than its bytes", cells, with(0, 5)},                                     // 5 entries in 22 bits
        {"a dictionary longer than its bytes", cells, with(5, 147)},                                   // 28 bits in 3 bytes
        {"a dictionary whose first sum isn't 0", cells, with(4, 0x10)},
        // Sums in 6 bits (w | c << 5 = 196, two bytes of varint), the second 32.
        {"a dictionary chunk wider than 31 bits", cells, spliced(2, 4, {0xC4, 0x01, 3, 0x00, 0x80})},
        {"dictionary entries out of order", cells, with(4, 1)},                                        // its first less min 1
        {"dictionary entries out of order", cells, with(6, 25)},                                       // 4, 6, 6
        {"a dictionary chunk of another width", cells, with(6, 29)},                                   // 4, 6, 7: width 3
        // The same entries with w 5 for the width of 9 (4): their first in 5 bits, the sums from bit 5.
        {"a dictionary of other widths", cells, spliced(2, 5, {5 | 3 << 5, 3, 0, 36, 75})},
        {"a dictionary of other bytes than its entries'", cells, with(6, 37 | 64)},                    // a bit past the last field
        {"a dictionary of other bytes than its entries'", cells, spliced(3, 4, {4, 0, 146, 37, 0})},   // a byte past them
        // The first row {0, 4}: 4 past the dictionary; {0, 1, ...}: 2 (9) listed by no row.
        {"an index past its parent's dictionary", cells, with(12, 3)},
        // Every row {0, 1, 3}: PLAIN, then SAME three times.
        {"a dictionary entry no row lists", cells, spliced(7, 13, {84, 0, 6, 0, 0, 0, 1})},
    };
    for (const Case& c : cases) {
        const std::string got = refusal_reading(c.cells, c.entries, ADMIN);
        if (got != m + c.why) std::printf("    want %s, got %s\n", c.why, got.c_str());
        CHECK_EQ(got, m + c.why);
    }
    // A dictionary index of no cells: its header alone, at level 0, with no entries.
    const std::vector<char> none = encode({}, ADMIN_DICT).first;
    CHECK_EQ(refusal_reading(none, {}, ADMIN), std::string());
    auto header_with = [&](size_t at, int v) { auto c = none; c[at] = static_cast<char>(v); return c; };
    CHECK_EQ(refusal_reading(header_with(6, 10), {}, ADMIN), m + "a header past the levels it takes");
    CHECK_EQ(refusal_reading(header_with(7, 1), {}, ADMIN), m + "a header past the levels it takes");
    CHECK_EQ(refusal_reading(none, bytes({0}), ADMIN), m + "entries without cells");
    CHECK_EQ(refusal_reading(header_with(5, 1), {}, ADMIN), m + "a cells file too short for its header");
}

namespace {

// The heap's bytes in use, where the build can tell: ASan's count under
// ASan, else glibc's arenas and mapped blocks.
std::optional<size_t> heap_in_use() {
#if defined(__SANITIZE_ADDRESS__)
    return __sanitizer_get_current_allocated_bytes();
#elif defined(__GLIBC__)
    const struct mallinfo2 mi = mallinfo2();
    return mi.uordblks + mi.hblkhd;
#else
    return std::nullopt;
#endif
}

}  // namespace

TEST(cell_pairs_reader_checks_dictionary_tables_before_allocating) {
    constexpr size_t PAYLOAD_BYTES = 256 << 10, HEAP_BOUND = 16 << 10;
    constexpr uint32_t ENTRIES = 1 << 20, MAX_WIDTH = 31;
    Lists lists;
    for (uint32_t i = 0; i <= ENTRIES / LIST_MAX; i++) lists.push_back({cell(i), {}});
    auto [cells, entries] = encode(lists, ADMIN_DICT);
    entries.resize(PAYLOAD_BYTES);
    auto* const start = reinterpret_cast<uint8_t*>(entries.data());
    auto* end = write_varint(start, ENTRIES);
    end = write_varint(end, 0);
    end = write_varint(end, MAX_WIDTH | MAX_WIDTH << 5);
    end = write_varint(end, PAYLOAD_BYTES);
    entries.resize(PAYLOAD_BYTES + (end - start));

    ByteSpan c{cells.data(), cells.size()}, e{entries.data(), entries.size()};
    Reader reader(c, e, ADMIN);
    uint64_t id;
    std::vector<uint32_t> ids;
    const auto before = heap_in_use();
    CHECK_EQ(refusal_of<std::runtime_error>([&] { reader.next(id, ids); }),
             "Malformed cell index: a dictionary longer than its bytes");
    if (before) CHECK(*heap_in_use() <= *before + HEAP_BOUND);
}

// A Writer with parent dictionaries holds a parent's rows until it ends, and
// no more than dict_writer_bound: here a parent 21 times planet Cities'
// largest (24,735 ids), its 1,024 rows each 1,024 ids long, half of them its
// own and half shared by every row, some flagged; a parent of one short
// list before it and 64 after it, which hold no more. The bytes it holds
// are the heap it takes (but for its block and its bitmap and directory,
// which a Writer without dictionaries holds too).
TEST(cell_pairs_a_dictionary_writer_holds_a_parent_within_its_bound) {
    constexpr uint32_t ROWS = LEAF_CELLS, LONG = 1024;
    const std::optional<size_t> before = heap_in_use();
    std::vector<uint32_t> ids;
    ids.reserve(LONG);
    uint64_t written = 0, most_held = 0, held_after_largest = 0;
    size_t heap_peak = before.value_or(0);
    {
        Writer writer(
            ADMIN_DICT, [&](const char*, size_t n) { written += n; }, [&](const char*, size_t n) { written += n; });
        const auto add = [&](uint64_t number) {
            writer.add(cell(number), ids.data(), ids.size());
            most_held = std::max(most_held, writer.held_bytes());
            if (before) heap_peak = std::max(heap_peak, *heap_in_use());
        };
        ids = {5};
        add(0);  // parent 0
        for (uint32_t r = 0; r < ROWS; r++) {
            ids.clear();
            for (uint32_t k = 0; k < LONG / 2; k++) ids.push_back(k * 3 | (k % 5 == 0 ? FLAG : 0));
            for (uint32_t k = 0; k < LONG / 2; k++) ids.push_back(1000000 + r * LONG + k * 2);
            std::sort(ids.begin(), ids.end());
            add(uint64_t(1) << 10 | r);  // parent 1
        }
        ids = {7};
        add(uint64_t(2) << 10);  // parent 2: ends parent 1
        held_after_largest = writer.held_bytes();
        for (uint64_t p = 3; p < 66; p++) add(p << 10);
        writer.finish();
        most_held = std::max(most_held, writer.held_bytes());
        CHECK_EQ(writer.held_bytes(), held_after_largest);
    }
    const uint64_t largest = uint64_t(ROWS) * LONG, bound = dict_writer_bound(largest, ROWS);
    std::printf("    held %llu B at most (%.2f B an id of the largest parent), bound %llu B\n", (unsigned long long)most_held,
                double(most_held) / double(largest), (unsigned long long)bound);
    CHECK(most_held <= bound);
    CHECK(most_held >= 8 * largest);  // its ids, and its dictionary sorted from them
    CHECK(written > 0);
    // The block, the previous list and the edit's scratch a Writer of either kind holds: a block of 8 lists of
    // LONG ids, at most 5 bytes an id, twice as it grows.
    if (before) CHECK(heap_peak - *before <= bound + 2 * (8 * 5 + 3 * 4) * LONG + (64 << 10));
}
