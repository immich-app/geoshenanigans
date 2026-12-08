// The cell pair indexes: the admin and POI indexes, each a sorted list of
// ids per cell, in a cells file and an entries file that are both written
// front to back in one pass, so the patcher rebuilds them with a block in
// memory (Writer) from the old ones read the same way (Reader); and the
// ranges kind, a cells file alone, the rows each cell holds of a file of rows
// in cell order (the postcode centroids'). No S2 here, so the tools and the
// unit tests can read and write them.
//
// <prefix>_cells.bin, the cells file:
//   header, 8 bytes: "GCP1", the kind (1 blocks, 2 direct, 3 ranges), flags
//     (bit 0: interior groups; bit 1: group varint gaps; bit 2: parent
//     dictionaries, blocks kind only), the cell level L, 0.
//   the parent records, ascending by parent. A parent is a cell at level
//     L - 5, numbered face * 4^(L - 5) + its position along the face; its
//     record, at a 4-byte boundary:
//       its number (u32);
//       its leaf, 16 u64 words: bit j % 64 of word j / 64 says its child j at
//       level L, in S2 order, has a list; such a cell is a row of the index;
//       u32 offsets into the entries file: blocks kind, one per block of 8 of
//       its rows (block m holds its rows 8m to 8m + 7); direct kind, one per
//       row. Ranges kind: u32 rows of the ranged file, each of its rows' first
//       row, then the record's end row (its rows + 1 numbers).
//   0xFFFFFFFF, past the last record;
//   the parent bitmap: u64 words, bit p % 64 of word p / 64 set for each
//     parent p with a record, up to the word of the last one;
//   the ranks: per word of the bitmap, the number of parents before it (u32);
//   the directory: per record, in order, where it starts in this file (u32);
//   footer, 8 bytes: the number of records (u32), of bitmap words (u32).
//   An index of no cells is an empty cells file and an empty entries file;
//   with parent dictionaries its cells file is the header alone, at level 0,
//   so that the patcher, which keeps an index's format, reads it there.
// <prefix>_entries.bin, the entries file: the blocks (blocks kind) or the
//   lists (direct kind) back to back, each at its offset. A ranges index has
//   none: a cell's rows of the ranged file run from its first to the next
//   cell's (the record's end for its last), at least one; the first record
//   starts at row 0, each next where the one before ends, and the last ends at
//   the ranged file's last row.
//   A block: a u16 of 2-bit codes, row k's at bit 2k (0 past the block's
//   rows), then each row's payload in order. Code 0 PLAIN: the list. Code 1
//   SAME: nothing, the list is the previous row's. Code 2 EDIT: the edit of
//   the previous row's list into the row's (neither with a repeated id). Row 0
//   is PLAIN.
//   Direct: a row's list; a row whose list is the previous row's has that
//   row's offset.
// A list holds at most LIST_MAX ids, ascending (an id can repeat). With
// interior groups, the ids flagged INTERIOR_FLAG are its group 1, the others
// its group 0 (all are group 0 without). Numbers are varints (LEB128) unless
// said otherwise.
//   PLAIN: n0 << 1 | repeats; with groups, n1; then each group that has ids:
//     its first id without the flag (the bare id), as zigzag(first - the
//     group's last first) in a block or as it is (direct), then each next one
//     as its gap from the one before less 1 (less 0 with repeats): varints,
//     or with group varint gaps, quads of them: a byte of 2-bit lengths less
//     1, gap k's at bit 2k (0 past the group's last gap), then the gaps in as
//     few little-endian bytes as each takes (at least 1). A group's last first
//     in a block is the bare first id of that group in the last list before
//     that has one, 0 at the block's start.
//   EDIT of P into L: ops over P, LSB first: with groups 2 bits each (0 keep,
//     1 drop, 2 keep with the flag toggled), without 1 bit (0 keep, 1 drop),
//     ceil(|P| * bits / 8) bytes, 0 past the last; then n_add and the ids L
//     adds by t(id) (groups: bare id << 1 | flag; else the id) ascending, the
//     first as it is, each next as its gap less 1. L is the ids kept, toggled
//     and added, sorted.
// Parent dictionaries (blocks kind with interior groups; Cities' admin
// index, admin-minimal/): a parent's lists hold local indexes into its
// dictionary, the sorted distinct bare ids its rows list, in place of the
// ids (flags kept), and code them as above. Its record's first offset is the
// dictionary's; its first block follows the dictionary.
//   The dictionary: varint n, its entries; when n > 0, varint its first
//   entry (min), varint w | c << 5 and varint the bytes of its bits. The
//   entries are in chunks of DICT_CHUNK (8), the last one short; each chunk
//   has a width, that of its last entry less its first. The bits, LSB first
//   from the first byte: per chunk, its first entry less min in w bits; per
//   chunk and one more, the sum of the widths of the chunks before it in c
//   bits; per chunk, each entry after its first less its first in the
//   chunk's width, chunk k's from bit 7 * (its sum) of these; zero bits to
//   the last byte. w is the width of the last entry less min and c that of
//   the last sum. An entry is read in at most four fields (its chunk's first,
//   two sums, its own): no walk.
// The Writer's choices are fixed, so a set of lists has one encoding: a
// block row is SAME when its list is the previous row's, else EDIT when both
// lists lack repeats and the edit is shorter than the PLAIN list, else PLAIN;
// an edit toggles an id of P when L holds it with the flag toggled and P
// doesn't; a direct row shares the previous row's offset when its list is the
// same; a dictionary holds every id its parent's lists hold and no other.
#pragma once

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace cell_pairs {

inline constexpr char MAGIC[4] = {'G', 'C', 'P', '1'};
inline constexpr size_t HEADER_BYTES = 8, FOOTER_BYTES = 8;
// A parent holds the 4^5 cells below it at the index's level.
inline constexpr int LEAF_LEVELS = 5;
inline constexpr size_t LEAF_CELLS = size_t(1) << (2 * LEAF_LEVELS), LEAF_WORDS = LEAF_CELLS / 64,
                        LEAF_BYTES = LEAF_WORDS * 8;
inline constexpr size_t BLOCK_ROWS = 8;
// A list's count is that of a u16, as the server's lists always were.
inline constexpr uint32_t LIST_MAX = 0xFFFF;
inline constexpr uint32_t FLAG = 0x80000000u, BARE = 0x7FFFFFFFu;
inline constexpr uint32_t END_OF_RECORDS = 0xFFFFFFFFu;
// The levels an index can be at: below 5 there is no parent, and past 13 the
// parent bitmap (6 * 4^(L - 5) bits) outgrows a small region's index.
inline constexpr int MIN_LEVEL = LEAF_LEVELS, MAX_LEVEL = 13;

enum class Kind : uint8_t { BLOCKS = 1, DIRECT = 2, RANGES = 3 };
enum class Gaps : uint8_t { VARINT = 0, GROUP_VARINT = 1 };
inline constexpr uint8_t GROUP_VARINT_FLAG = 2, DICT_FLAG = 4;
struct Format {
    Kind kind;
    bool groups;        // INTERIOR_FLAG ids coded as a group of their own
    Gaps gaps;          // how a PLAIN list's gaps are coded
    bool dict = false;  // blocks: lists hold indexes into a dictionary per parent
    constexpr uint8_t flags() const {
        return uint8_t((groups ? 1 : 0) | (gaps == Gaps::GROUP_VARINT ? GROUP_VARINT_FLAG : 0) |
                       (dict ? DICT_FLAG : 0));
    }
    bool operator==(const Format& o) const {
        return kind == o.kind && groups == o.groups && gaps == o.gaps && dict == o.dict;
    }
};
inline constexpr size_t DICT_CHUNK = 8;
// Admin cells list a few polygons each, much like their neighbours': blocks
// of 8 rows, each list against the one before. POI cells are read nine at a
// time and list many ids: one list per row. A POI list's gaps vary in length
// (planet poi/all: 22 ids a cell), which varints decode slower than
// today's u32s.
inline constexpr Format ADMIN{Kind::BLOCKS, true, Gaps::VARINT}, POI{Kind::DIRECT, true, Gaps::GROUP_VARINT};
// Cities' admin index (admin-minimal/, each region's): a parent's polygons
// recur in its cells, so each list names them by their place among the
// parent's (planet: 21% smaller). Not the island or Antarctic copies, which
// it grows, nor any POI index.
inline constexpr Format ADMIN_DICT{Kind::BLOCKS, true, Gaps::VARINT, true};
// The postcode centroids are in cell order, so a cell's are a range of rows.
inline constexpr Format POSTCODE_CELLS{Kind::RANGES, false, Gaps::VARINT};

inline constexpr bool takes_dict(Format format) {
    return format.kind == Kind::BLOCKS && format.groups && format.gaps == Gaps::VARINT;
}

// The format of the index whose files are <prefix>_cells.bin and
// <prefix>_entries.bin, none for a prefix no index has: the admin index's
// without parent dictionaries, which its header says it has (format_in).
inline std::optional<Format> format_named(const std::string& prefix) {
    if (prefix == "admin") return ADMIN;
    if (prefix == "poi") return POI;
    return std::nullopt;
}
inline Format format_of(const std::string& prefix) {
    if (const std::optional<Format> f = format_named(prefix)) return *f;
    throw std::logic_error("No cell pair index is named " + prefix);
}

[[noreturn, gnu::cold, gnu::noinline]] inline void malformed(const std::string& what) {
    throw std::runtime_error("Malformed cell index: " + what);
}

// The format of an index of `base`'s kind whose cells file is `cells`
// (`size` bytes): base, with parent dictionaries where base may have them
// and the header says so. An empty file is an index of none in base.
inline Format format_in(const void* cells, size_t size, Format base) {
    if (size >= 6 && std::memcmp(cells, MAGIC, 4) == 0) {
        const uint8_t flags = static_cast<const uint8_t*>(cells)[5];
        constexpr uint8_t incompatible = DICT_FLAG | GROUP_VARINT_FLAG;
        if ((flags & incompatible) == incompatible) malformed("parent dictionaries with group-varint gaps");
        if (takes_dict(base)) base.dict = (flags & DICT_FLAG) != 0;
    }
    return base;
}

// The level of an S2 cell id, -1 when it isn't one.
inline int level_of(uint64_t cell) {
    if (cell == 0 || (cell >> 61) > 5) return -1;
    const int zeros = __builtin_ctzll(cell);
    return zeros % 2 ? -1 : 30 - zeros / 2;
}
// A level-L cell's number among the level's cells: face * 4^L + its position.
inline uint64_t number_of(uint64_t cell, int level) { return cell >> (61 - 2 * level); }
inline uint64_t cell_of(uint64_t number, int level) {
    return number << (61 - 2 * level) | uint64_t(1) << (60 - 2 * level);
}
// The parents of a level-L index: the cells at level L - 5.
inline uint64_t parents_at(int level) { return uint64_t(6) << (2 * (level - LEAF_LEVELS)); }
// The words of a bitmap of every parent at the level: past the last whole
// one below level 8 (6, 24 and 96 parents), at least one.
inline size_t parent_words_at(int level) { return static_cast<size_t>((parents_at(level) + 63) / 64); }

// Bytes written through a pointer: room(n) gives at least n bytes past
// size() (zeroed once, kept between uses), end_at(p) sets where they end.
class ByteBuffer {
public:
    uint8_t* room(size_t n) {
        if (size_ + n > buf_.size()) buf_.resize(std::max(buf_.size() * 2, size_ + n));
        return buf_.data() + size_;
    }
    void end_at(const uint8_t* p) { size_ = static_cast<size_t>(p - buf_.data()); }
    void append(const uint8_t* p, size_t n) {
        if (n) std::memcpy(room(n), p, n);
        size_ += n;
    }
    uint8_t* data() { return buf_.data(); }
    const uint8_t* data() const { return buf_.data(); }
    size_t size() const { return size_; }
    size_t capacity() const { return buf_.capacity(); }
    bool empty() const { return size_ == 0; }
    void clear() { size_ = 0; }

private:
    std::vector<uint8_t> buf_;
    size_t size_ = 0;
};

// The varint written at p, returning past it.
inline uint8_t* write_varint(uint8_t* p, uint64_t v) {
    for (; v >= 0x80; v >>= 7) *p++ = static_cast<uint8_t>(v | 0x80);
    *p++ = static_cast<uint8_t>(v);
    return p;
}
// The most bytes a list's count (at most LIST_MAX, doubled) takes as a
// varint, and an id or a gap of one (a u32, or the zigzag of the step from
// a last first) as a varint or in a quad of gaps with its share of the
// lengths byte.
inline constexpr size_t COUNT_MOST = 3, ID_MOST = 5;
// The ids a writer takes room for at a time: a long list's buffer grows with
// its bytes, not ID_MOST bytes an id.
inline constexpr size_t STRETCH_IDS = 256;
inline uint64_t zigzag(int64_t v) { return v >= 0 ? uint64_t(v) << 1 : (uint64_t(-(v + 1)) << 1) | 1; }
inline int64_t unzigzag(uint64_t v) { return v & 1 ? -int64_t(v >> 1) - 1 : int64_t(v >> 1); }

inline bool has_repeats(const uint32_t* ids, size_t n) {
    for (size_t i = 1; i < n; i++)
        if (ids[i] == ids[i - 1]) return true;
    return false;
}

// The ids of group 1 (flagged) start at the first flagged id: they sort last.
inline size_t group0_size(const uint32_t* ids, size_t n, bool groups) {
    if (!groups) return n;
    return static_cast<size_t>(std::lower_bound(ids, ids + n, FLAG) - ids);
}

// The gaps of ids[from, to) less inc each, as varints, a stretch at a time.
inline void put_gaps(ByteBuffer& out, const uint32_t* ids, size_t from, size_t to, uint32_t inc) {
    for (size_t i = from + 1; i < to;) {
        const size_t end = std::min(to, i + STRETCH_IDS);
        uint8_t* p = out.room(ID_MOST * (end - i));
        for (; i < end; i++) p = write_varint(p, uint64_t(ids[i]) - ids[i - 1] - inc);
        out.end_at(p);
    }
}

// The gaps of ids[from, to) less inc each in quads: a byte of lengths, then
// the gaps; a stretch (whole quads) at a time.
inline void put_group_gaps(ByteBuffer& out, const uint32_t* ids, size_t from, size_t to, uint32_t inc) {
    static_assert(STRETCH_IDS % 4 == 0, "a stretch of whole quads");
    for (size_t i = from + 1; i < to;) {
        const size_t end = std::min(to, i + STRETCH_IDS);
        uint8_t* p = out.room(ID_MOST * (end - i));
        for (; i < end; i += 4) {
            uint8_t* const lengths = p++;
            unsigned l = 0;
            for (size_t q = 0; q < 4 && i + q < end; q++) {
                const uint32_t gap = ids[i + q] - ids[i + q - 1] - inc;
                const unsigned bytes = gap < 1u << 8 ? 1 : gap < 1u << 16 ? 2 : gap < 1u << 24 ? 3 : 4;
                l |= (bytes - 1) << (2 * q);
                for (unsigned b = 0; b < bytes; b++) *p++ = static_cast<uint8_t>(gap >> (8 * b));
            }
            *lengths = static_cast<uint8_t>(l);
        }
        out.end_at(p);
    }
}

// The PLAIN list of ids[0, n), sorted, appended to out: lf is the block's
// last firsts, or null for absolute firsts.
inline void put_plain(ByteBuffer& out, const uint32_t* ids, size_t n, bool groups, Gaps gaps, const uint32_t* lf) {
    const bool rep = has_repeats(ids, n);
    const uint32_t inc = rep ? 0 : 1;
    const size_t n0 = group0_size(ids, n, groups);
    uint8_t* p = out.room(2 * COUNT_MOST);
    p = write_varint(p, uint64_t(groups ? n0 : n) << 1 | rep);
    if (groups) p = write_varint(p, n - n0);
    out.end_at(p);
    const uint32_t bare = groups ? BARE : 0xFFFFFFFFu;
    for (int g = 0; g < (groups ? 2 : 1); g++) {
        const size_t from = g ? n0 : 0, to = g ? n : (groups ? n0 : n);
        if (from == to) continue;
        const uint32_t first = ids[from] & bare;
        p = out.room(ID_MOST);
        p = write_varint(p, lf ? zigzag(int64_t(first) - int64_t(lf[g])) : first);
        out.end_at(p);
        if (gaps == Gaps::GROUP_VARINT) put_group_gaps(out, ids, from, to, inc);
        else put_gaps(out, ids, from, to, inc);
    }
}

// The firsts a block's later lists code theirs against, after ids[0, n).
inline void update_firsts(const uint32_t* ids, size_t n, bool groups, uint32_t lf[2]) {
    if (n == 0) return;
    const size_t n0 = group0_size(ids, n, groups);
    if (n0 > 0) lf[0] = groups ? ids[0] & BARE : ids[0];
    if (n0 < n) lf[1] = ids[n0] & BARE;
}

inline uint32_t edit_order(uint32_t id, bool groups) { return groups ? (id & BARE) << 1 | id >> 31 : id; }
inline uint32_t edit_id(uint32_t t, bool groups) { return groups ? t >> 1 | t << 31 : t; }

// The EDIT of prev into ids[0, n), neither with a repeated id, appended to
// out.
inline void put_edit(ByteBuffer& out, const std::vector<uint32_t>& prev, const uint32_t* ids, size_t n, bool groups,
                     std::vector<uint32_t>& adds, std::vector<char>& used) {
    const int bits = groups ? 2 : 1;
    const size_t ops = (prev.size() * bits + 7) / 8;
    // The ops, then the count of the adds.
    uint8_t* const op_bytes = out.room(ops + COUNT_MOST);
    std::fill_n(op_bytes, ops, uint8_t(0));
    used.assign(n, 0);
    const uint32_t* end = ids + n;
    for (size_t i = 0; i < prev.size(); i++) {
        unsigned op = 1;
        const uint32_t* hit = std::lower_bound(ids, end, prev[i]);
        if (hit != end && *hit == prev[i]) {
            op = 0;
            used[hit - ids] = 1;
        } else if (groups) {
            const uint32_t toggled = prev[i] ^ FLAG;
            const uint32_t* t = std::lower_bound(ids, end, toggled);
            if (t != end && *t == toggled && !std::binary_search(prev.begin(), prev.end(), toggled)) {
                op = 2;
                used[t - ids] = 1;
            }
        }
        op_bytes[i * bits / 8] |= static_cast<uint8_t>(op << (i * bits % 8));
    }
    adds.clear();
    for (size_t j = 0; j < n; j++)
        if (!used[j]) adds.push_back(edit_order(ids[j], groups));
    std::sort(adds.begin(), adds.end());
    out.end_at(write_varint(op_bytes + ops, adds.size()));
    for (size_t j = 0; j < adds.size();) {
        const size_t stop = std::min(adds.size(), j + STRETCH_IDS);
        uint8_t* p = out.room(ID_MOST * (stop - j));
        for (; j < stop; j++) p = write_varint(p, j ? uint64_t(adds[j]) - adds[j - 1] - 1 : adds[0]);
        out.end_at(p);
    }
}

// The most bytes a Writer with parent dictionaries holds for its parents
// (held_bytes) when the largest of them held `ids` ids over `rows` rows: 4
// bytes an id and a row for the rows, twice as they grow, 4 an id for the
// dictionary sorted from them and a u32 sum per chunk of it, and twice its
// bytes (at most 5 an entry, and its head). Its dictionary must come before
// its blocks, so a Writer holds a parent whole: the format bounds one to
// LEAF_CELLS rows of LIST_MAX ids; planet Cities' largest (2026-10) holds
// 24,735 ids over 1,024 rows.
inline constexpr uint64_t dict_writer_bound(uint64_t ids, uint64_t rows) {
    return 8 * (ids + rows) + 4 * ids + 4 * (ids / DICT_CHUNK + 2) + 2 * (5 * ids + 48);
}

// Writes an index's two files front to back through cells(bytes, n) and
// entries(bytes, n): add() each cell's list in cell order, then finish().
// Holds the block or the parent record it is at (at most 1,024 offsets and 8
// lists), the previous list, and the parent bitmap and directory (a word per
// 64 parents and a u32 per record, 24 KiB at most at level 10); with parent
// dictionaries, the parent's rows too, until it ends (dict_writer_bound).
template <typename CellsOut, typename EntriesOut>
class Writer {
public:
    Writer(Format format, CellsOut cells, EntriesOut entries)
        : format_(format), cells_out_(std::move(cells)), entries_out_(std::move(entries)) {
        if (format.dict && !takes_dict(format))
            throw std::logic_error("cell_pairs::Writer: parent dictionaries need blocks with interior groups and varint gaps");
    }

    // The next row: a cell past the last one, at the level of the first, and
    // its ids, ascending (repeats allowed), at most LIST_MAX of them.
    void add(uint64_t cell, const uint32_t* ids, size_t n) {
        if (finished_) throw std::logic_error("cell_pairs::Writer: add after finish");
        if (format_.kind == Kind::RANGES) throw std::logic_error("cell_pairs::Writer: a list in a ranges index");
        if (n > LIST_MAX)
            throw std::runtime_error("Cell holds " + std::to_string(n) + " entries, more than " +
                                     std::to_string(LIST_MAX));
        for (size_t i = 1; i < n; i++)
            if (ids[i] < ids[i - 1]) throw std::runtime_error("cell_pairs::Writer: a list out of order");
        add_row(cell);
        if (format_.dict) {
            // The parent's rows wait for its dictionary (end_parent); at most LEAF_CELLS * LIST_MAX ids, which
            // fit a u32.
            parent_ids_.insert(parent_ids_.end(), ids, ids + n);
            parent_ends_.push_back(static_cast<uint32_t>(parent_ids_.size()));
        } else if (format_.kind == Kind::BLOCKS) {
            add_block_row(ids, n);
        } else {
            add_direct_row(ids, n);
        }
    }

    // The next row of a ranges index: a cell past the last one, at the level
    // of the first, and the rows it holds of the ranged file, at least one;
    // they follow the rows of the cells before it.
    void add_range(uint64_t cell, uint32_t rows) {
        if (finished_) throw std::logic_error("cell_pairs::Writer: add after finish");
        if (format_.kind != Kind::RANGES) throw std::logic_error("cell_pairs::Writer: a range in an index of lists");
        if (rows == 0) throw std::runtime_error("cell_pairs::Writer: a cell without rows");
        if (uint64_t(range_end_) + rows > 0xFFFFFFFFull) throw std::runtime_error("Cell index rows past 2^32 - 1");
        add_row(cell);
        offsets_.push_back(range_end_);
        range_end_ += rows;
    }

    // Writes what is left: the last block and record, then the tail.
    void finish() {
        if (finished_) return;
        finished_ = true;
        if (level_ < 0) {
            // An index of no cells; with parent dictionaries, its header says so, at level 0.
            if (format_.dict) {
                const uint8_t header[HEADER_BYTES] = {uint8_t(MAGIC[0]), uint8_t(MAGIC[1]), uint8_t(MAGIC[2]),
                                                      uint8_t(MAGIC[3]), uint8_t(format_.kind), format_.flags(), 0, 0};
                put_cells(header, sizeof header);
            }
            return;
        }
        end_parent();
        put_cells_u32(END_OF_RECORDS);
        const size_t words = static_cast<size_t>(last_parent_ / 64 + 1);
        uint32_t before = 0;
        std::vector<uint32_t> ranks(words);
        for (size_t w = 0; w < words; w++) {
            ranks[w] = before;
            before += static_cast<uint32_t>(__builtin_popcountll(pbits_[w]));
        }
        put_cells(pbits_.data(), words * 8);
        put_cells(ranks.data(), words * 4);
        put_cells(directory_.data(), directory_.size() * 4);
        put_cells_u32(static_cast<uint32_t>(directory_.size()));
        put_cells_u32(static_cast<uint32_t>(words));
    }

    uint64_t rows() const { return rows_; }
    uint64_t cells_bytes() const { return cells_bytes_; }
    uint64_t entries_bytes() const { return entries_bytes_; }
    // The bytes the buffers of parent dictionaries hold (dict_writer_bound).
    uint64_t held_bytes() const {
        return 4 * (parent_ids_.capacity() + parent_ends_.capacity() + dict_.capacity() + dict_sums_.capacity()) +
               dict_head_.capacity();
    }

private:
    static constexpr uint64_t NONE = ~uint64_t(0);

    // A row's cell: its bit in its parent's leaf, the parent's record ended
    // when it is a new one's.
    void add_row(uint64_t cell) {
        if (level_ < 0) start(cell);
        else if (level_of(cell) != level_) throw std::runtime_error("cell_pairs::Writer: cells of two levels");
        else if (cell <= last_cell_) throw std::runtime_error("cell_pairs::Writer: cells out of order");
        last_cell_ = cell;
        const uint64_t number = number_of(cell, level_);
        const uint64_t parent = number >> (2 * LEAF_LEVELS);
        if (parent != parent_) {
            if (parent_ != NONE) end_parent();
            parent_ = parent;
            std::fill(leaf_, leaf_ + LEAF_WORDS, 0);
        }
        const size_t child = number & (LEAF_CELLS - 1);
        leaf_[child / 64] |= uint64_t(1) << (child % 64);
        rows_++;
    }

    void start(uint64_t cell) {
        level_ = level_of(cell);
        if (level_ < MIN_LEVEL || level_ > MAX_LEVEL)
            throw std::runtime_error("cell_pairs::Writer: cell " + std::to_string(cell) + " is not a cell of levels " +
                                   std::to_string(MIN_LEVEL) + " to " + std::to_string(MAX_LEVEL));
        pbits_.assign(parent_words_at(level_), 0);
        const uint8_t header[HEADER_BYTES] = {uint8_t(MAGIC[0]), uint8_t(MAGIC[1]), uint8_t(MAGIC[2]), uint8_t(MAGIC[3]),
                                              uint8_t(format_.kind), format_.flags(),
                                              uint8_t(level_), 0};
        put_cells(header, sizeof header);
    }

    void put_cells(const void* p, size_t n) {
        if (n == 0) return;
        cells_out_(static_cast<const char*>(p), n);
        cells_bytes_ += n;
    }
    void put_cells_u32(uint32_t v) { put_cells(&v, 4); }
    void put_entries(const ByteBuffer& bytes) {
        if (bytes.empty()) return;
        entries_out_(reinterpret_cast<const char*>(bytes.data()), bytes.size());
        entries_bytes_ += bytes.size();
    }
    // Where the next bytes of the entries file go, as an offset.
    uint32_t entries_offset() const {
        if (entries_bytes_ > 0xFFFFFFFFull) throw std::runtime_error("Cell index entries past 4 GiB");
        return static_cast<uint32_t>(entries_bytes_);
    }

    void add_block_row(const uint32_t* ids, size_t n) {
        const bool groups = format_.groups;
        if (block_rows_ == 0) {
            block_.clear();
            uint8_t* const codes_at = block_.room(2);
            codes_at[0] = codes_at[1] = 0;
            block_.end_at(codes_at + 2);
            lf_[0] = lf_[1] = 0;
        }
        unsigned code = 0;
        if (block_rows_ > 0 && prev_.size() == n && std::equal(ids, ids + n, prev_.begin())) {
            code = 1;
        } else {
            // The PLAIN list where the block's bytes go and the EDIT beside it: an EDIT that is shorter replaces it.
            const size_t at = block_.size();
            put_plain(block_, ids, n, groups, format_.gaps, lf_);
            if (block_rows_ > 0 && !has_repeats(ids, n) && !has_repeats(prev_.data(), prev_.size())) {
                edit_.clear();
                put_edit(edit_, prev_, ids, n, groups, adds_, used_);
                if (edit_.size() < block_.size() - at) {
                    code = 2;
                    std::memcpy(block_.data() + at, edit_.data(), edit_.size());
                    block_.end_at(block_.data() + at + edit_.size());
                }
            }
        }
        uint8_t* const codes_at = block_.data();
        const uint16_t codes = static_cast<uint16_t>(codes_at[0] | codes_at[1] << 8) | uint16_t(code << (2 * block_rows_));
        codes_at[0] = static_cast<uint8_t>(codes);
        codes_at[1] = static_cast<uint8_t>(codes >> 8);
        update_firsts(ids, n, groups, lf_);
        prev_.assign(ids, ids + n);
        if (++block_rows_ == BLOCK_ROWS) end_block();
    }

    void end_block() {
        if (block_rows_ == 0) return;
        // A dictionary parent's first block follows its dictionary, which its first offset points at.
        offsets_.push_back(dict_pending_ ? dict_offset_ : entries_offset());
        dict_pending_ = false;
        put_entries(block_);
        block_rows_ = 0;
    }

    // A dictionary parent's dictionary, then its rows as local indexes, in blocks. Each buffer is sized once to
    // what the parent needs (dict_writer_bound).
    void put_dict_parent() {
        dict_.clear();
        dict_.reserve(parent_ids_.size());
        for (const uint32_t id : parent_ids_) dict_.push_back(id & BARE);
        std::sort(dict_.begin(), dict_.end());
        dict_.erase(std::unique(dict_.begin(), dict_.end()), dict_.end());
        const size_t n = dict_.size();
        constexpr size_t HEAD_MOST = 4 * 10;  // n, min, w | c << 5 and the bytes, as varints
        dict_head_.clear();
        if (n == 0) {
            dict_head_.end_at(write_varint(dict_head_.room(HEAD_MOST), 0));
        } else {
            const size_t chunks = (n + DICT_CHUNK - 1) / DICT_CHUNK;
            const auto width = [](uint64_t v) { return v ? unsigned(64 - __builtin_clzll(v)) : 0u; };
            const unsigned w = width(dict_.back() - dict_[0]);
            dict_sums_.assign(chunks + 1, 0);
            uint64_t bits = 0;
            for (size_t k = 0; k < chunks; k++) {
                const size_t first = k * DICT_CHUNK, last = std::min(n, first + DICT_CHUNK) - 1;
                const unsigned wk = width(dict_[last] - dict_[first]);
                dict_sums_[k + 1] = dict_sums_[k] + wk;
                bits += uint64_t(last - first) * wk;
            }
            const unsigned c = width(dict_sums_[chunks]);
            bits += uint64_t(chunks) * w + uint64_t(chunks + 1) * c;
            const size_t bytes = static_cast<size_t>((bits + 7) / 8);
            uint8_t* p = dict_head_.room(HEAD_MOST + bytes);
            p = write_varint(p, n);
            p = write_varint(p, dict_[0]);
            p = write_varint(p, w | c << 5);
            p = write_varint(p, bytes);
            uint64_t acc = 0;
            unsigned held = 0;
            const auto put = [&](uint64_t v, unsigned b) {
                acc |= v << held;
                for (held += b; held >= 8; held -= 8, acc >>= 8) *p++ = uint8_t(acc);
            };
            for (size_t k = 0; k < chunks; k++) put(dict_[k * DICT_CHUNK] - dict_[0], w);
            for (size_t k = 0; k <= chunks; k++) put(dict_sums_[k], c);
            for (size_t k = 0; k < chunks; k++) {
                const size_t first = k * DICT_CHUNK, end = std::min(n, first + DICT_CHUNK);
                const unsigned wk = dict_sums_[k + 1] - dict_sums_[k];
                for (size_t i = first + 1; i < end; i++) put(dict_[i] - dict_[first], wk);
            }
            if (held) *p++ = uint8_t(acc);
            dict_head_.end_at(p);
        }
        dict_offset_ = entries_offset();
        dict_pending_ = true;
        put_entries(dict_head_);
        // The rows' ids become their local indexes in place, flags kept, then go into blocks.
        for (uint32_t& id : parent_ids_)
            id = static_cast<uint32_t>(std::lower_bound(dict_.begin(), dict_.end(), id & BARE) - dict_.begin()) | (id & FLAG);
        uint32_t from = 0;
        for (const uint32_t end : parent_ends_) {
            add_block_row(parent_ids_.data() + from, end - from);
            from = end;
        }
        end_block();
        parent_ids_.clear();
        parent_ends_.clear();
    }

    void add_direct_row(const uint32_t* ids, size_t n) {
        if (rows_ > 1 && prev_.size() == n && std::equal(ids, ids + n, prev_.begin())) {
            offsets_.push_back(prev_offset_);
            return;
        }
        prev_offset_ = entries_offset();
        offsets_.push_back(prev_offset_);
        plain_.clear();
        put_plain(plain_, ids, n, format_.groups, format_.gaps, nullptr);
        put_entries(plain_);
        prev_.assign(ids, ids + n);
    }

    void end_parent() {
        // A block never spans two parents: the next parent's rows start one.
        if (format_.dict) put_dict_parent();
        else if (format_.kind == Kind::BLOCKS) end_block();
        // A ranges record ends with its end row.
        if (format_.kind == Kind::RANGES) offsets_.push_back(range_end_);
        if (cells_bytes_ > 0xFFFFFFFFull) throw std::runtime_error("Cell index cells past 4 GiB");
        directory_.push_back(static_cast<uint32_t>(cells_bytes_));
        pbits_[parent_ / 64] |= uint64_t(1) << (parent_ % 64);
        last_parent_ = parent_;
        put_cells_u32(static_cast<uint32_t>(parent_));
        put_cells(leaf_, LEAF_BYTES);
        put_cells(offsets_.data(), offsets_.size() * 4);
        offsets_.clear();
    }

    Format format_;
    CellsOut cells_out_;
    EntriesOut entries_out_;
    bool finished_ = false;
    int level_ = -1;
    uint64_t last_cell_ = 0, parent_ = NONE, last_parent_ = 0;
    uint64_t leaf_[LEAF_WORDS] = {};
    std::vector<uint32_t> offsets_, directory_;
    std::vector<uint64_t> pbits_;
    ByteBuffer block_, plain_, edit_;
    size_t block_rows_ = 0;
    uint32_t lf_[2] = {0, 0};
    std::vector<uint32_t> prev_, adds_;
    std::vector<char> used_;
    uint32_t prev_offset_ = 0, range_end_ = 0;
    uint64_t rows_ = 0, cells_bytes_ = 0, entries_bytes_ = 0;
    // A dictionary index's parent until it ends: its rows' ids and where each
    // row ends; its dictionary, the widths' sums of its chunks and its bytes
    // (dict_writer_bound).
    std::vector<uint32_t> parent_ids_, parent_ends_, dict_, dict_sums_;
    ByteBuffer dict_head_;
    uint32_t dict_offset_ = 0;
    bool dict_pending_ = false;
};

template <typename CellsOut, typename EntriesOut>
Writer(Format, CellsOut, EntriesOut) -> Writer<CellsOut, EntriesOut>;

// A file read front to back through size() and at(off, n), a view valid
// until the next call (SequentialFileReader, ByteSpan), a byte at a time.
template <typename Src>
class ByteIn {
public:
    explicit ByteIn(Src& src) : src_(src), size_(src.size()) {}
    uint64_t pos() const { return base_ + static_cast<uint64_t>(p_ - begin_); }
    uint64_t size() const { return size_; }
    uint8_t byte() {
        if (p_ == end_) refill();
        return *p_++;
    }
    uint64_t varint() {
        uint64_t v = 0;
        for (int shift = 0; shift < 64; shift += 7) {
            const uint8_t b = byte();
            if (shift == 63 && b > 1) break;
            v |= uint64_t(b & 0x7F) << shift;
            if (!(b & 0x80)) return v;
        }
        malformed("a varint past 64 bits");
    }

private:
    static constexpr uint64_t CHUNK = 4096;
    void refill() {
        base_ = pos();
        const uint64_t n = std::min<uint64_t>(CHUNK, size_ - base_);
        if (n == 0) malformed("a list past the end of the entries file");
        begin_ = p_ = reinterpret_cast<const uint8_t*>(src_.at(base_, static_cast<size_t>(n)));
        end_ = p_ + n;
    }
    Src& src_;
    uint64_t size_, base_ = 0;
    const uint8_t *begin_ = nullptr, *p_ = nullptr, *end_ = nullptr;
};

// Reads an index's two files front to back (each through size() and
// at(off, n), as ByteIn), checking them as it goes: next() gives each row's
// cell and list in cell order (next_range() a ranges index's cell and rows),
// then checks the tail and that both files end there. Holds one parent
// record, the row's list and the previous one (but for a direct table read
// through next(cell, ids, repeat): the caller's list alone), and the parent
// bitmap and record starts (as the Writer); with parent dictionaries, the
// parent's dictionary and which of its entries its rows used. An index read
// in a format that may have parent dictionaries is read with or without
// them, as its header says (format()). Every refusal is a "Malformed cell
// index" runtime_error.
template <typename Cells, typename Entries>
class Reader {
public:
    Reader(Cells& cells, Entries& entries, Format format)
        : cells_(cells), entries_(entries), in_(entries), format_(format), cells_size_(cells.size()) {
        if (format.kind == Kind::RANGES && in_.size() != 0) malformed("entries beside a ranges index");
        if (cells_size_ == 0) {
            if (in_.size() != 0) malformed("entries without cells");
            done_ = true;
            return;
        }
        if (cells_size_ < HEADER_BYTES) malformed("a cells file too short for its header");
        uint8_t h[HEADER_BYTES];
        std::memcpy(h, cells_.at(0, HEADER_BYTES), HEADER_BYTES);
        if (std::memcmp(h, MAGIC, 4) != 0) malformed("not a GCP1 cells file");
        if (takes_dict(format) && !format.dict && h[5] == (format.flags() | DICT_FLAG)) format_.dict = true;
        if (h[4] != uint8_t(format_.kind) || h[5] != format_.flags() || (format_.dict && !takes_dict(format_)))
            malformed("a cells file of another kind of index");
        if (cells_size_ == HEADER_BYTES && format_.dict) {
            // A dictionary index of no cells: its header alone, at level 0.
            if (h[6] != 0 || h[7] != 0) malformed("a header past the levels it takes");
            if (in_.size() != 0) malformed("entries without cells");
            done_ = true;
            return;
        }
        if (cells_size_ < HEADER_BYTES + 4 + FOOTER_BYTES) malformed("a cells file too short for its header");
        level_ = h[6];
        if (level_ < MIN_LEVEL || level_ > MAX_LEVEL || h[7] != 0) malformed("a header past the levels it takes");
        pbits_.assign(parent_words_at(level_), 0);
        pos_ = HEADER_BYTES;
    }
    Reader(const Reader&) = delete;
    Reader& operator=(const Reader&) = delete;

    // The index's level, -1 for an index of no cells.
    int level() const { return level_; }
    // The format it is read in: the one it was opened in, with parent
    // dictionaries where its header says it has them.
    Format format() const { return format_; }
    uint64_t rows() const { return rows_; }
    // A ranges index's rows of the ranged file so far: the end of the last
    // cell read.
    uint32_t ranges_end() const { return ranges_end_; }

    // The next cell of a ranges index and its rows of the ranged file,
    // [first, end); false past the last.
    bool next_range(uint64_t& cell, uint32_t& first, uint32_t& end) {
        if (format_.kind != Kind::RANGES) throw std::logic_error("cell_pairs::Reader: ranges of an index of lists");
        if (!next_cell(cell)) return false;
        first = offsets_[row_];
        end = offsets_[row_ + 1];
        row_++;
        rows_++;
        return true;
    }

    // The next row's cell and list (ids replaced), false past the last.
    bool next(uint64_t& cell, std::vector<uint32_t>& ids) {
        bool repeat = false;
        if (!next(cell, ids, repeat)) return false;
        if (format_.kind == Kind::DIRECT) {
            if (repeat) ids = prev_;
            else prev_ = ids;
        }
        return true;
    }

    // next() for a caller that keeps the list it is given until the next
    // call: a direct table's row that shares the list of the row before sets
    // repeat and leaves ids as they are, so the reader holds no copy of a
    // direct table's lists. A block index's rows edit the one before, so its
    // reader keeps that one, and repeat stays false.
    bool next(uint64_t& cell, std::vector<uint32_t>& ids, bool& repeat) {
        if (format_.kind == Kind::RANGES) throw std::logic_error("cell_pairs::Reader: lists of a ranges index");
        repeat = false;
        if (!next_cell(cell)) return false;
        if (format_.kind == Kind::BLOCKS) block_row(ids);
        else repeat = direct_row(ids);
        row_++;
        rows_++;
        return true;
    }

private:
    // The next row's cell, its record read when it starts one; false, the
    // tail checked, past the last.
    bool next_cell(uint64_t& cell) {
        if (done_) return false;
        while (row_ == row_count_) {
            if (!next_record()) {
                finish();
                return false;
            }
        }
        while (word_bits_ == 0) word_bits_ = leaf_[++word_];
        const unsigned bit = static_cast<unsigned>(__builtin_ctzll(word_bits_));
        word_bits_ &= word_bits_ - 1;
        cell = cell_of(parent_ << (2 * LEAF_LEVELS) | (word_ * 64 + bit), level_);
        return true;
    }

    uint32_t cells_u32(uint64_t off) {
        uint32_t v;
        std::memcpy(&v, cells_.at(off, 4), 4);
        return v;
    }

    bool next_record() {
        if (format_.dict && !records_.empty()) end_dict();
        if (pos_ + 4 > cells_size_) malformed("records past the end of the cells file");
        const uint32_t number = cells_u32(pos_);
        if (number == END_OF_RECORDS) {
            if (records_.empty()) malformed("a cells file without records");
            pos_ += 4;
            return false;
        }
        if (number >= parents_at(level_) || (!records_.empty() && number <= parent_))
            malformed("parent records out of order");
        if (pos_ + 4 + LEAF_BYTES > cells_size_) malformed("a parent record past the end of the cells file");
        records_.push_back(static_cast<uint32_t>(pos_));
        parent_ = number;
        pbits_[number / 64] |= uint64_t(1) << (number % 64);
        std::memcpy(leaf_, cells_.at(pos_ + 4, LEAF_BYTES), LEAF_BYTES);
        size_t n = 0;
        for (uint64_t w : leaf_) n += static_cast<size_t>(__builtin_popcountll(w));
        if (n == 0) malformed("a parent record without rows");
        const size_t m = format_.kind == Kind::BLOCKS ? (n + BLOCK_ROWS - 1) / BLOCK_ROWS
                         : format_.kind == Kind::RANGES ? n + 1
                                                        : n;
        if (pos_ + 4 + LEAF_BYTES + 4 * m > cells_size_) malformed("a parent record past the end of the cells file");
        offsets_.resize(m);
        std::memcpy(offsets_.data(), cells_.at(pos_ + 4 + LEAF_BYTES, 4 * m), 4 * m);
        pos_ += 4 + LEAF_BYTES + 4 * m;
        if (format_.kind == Kind::RANGES) {
            if (offsets_[0] != ranges_end_) malformed("a record that doesn't start where the one before ends");
            for (size_t k = 0; k < n; k++) {
                if (offsets_[k + 1] == offsets_[k]) malformed("a cell without rows");
                if (offsets_[k + 1] < offsets_[k]) malformed("rows out of order");
            }
            ranges_end_ = offsets_[n];
        }
        row_ = 0;
        row_count_ = n;
        word_ = 0;
        word_bits_ = leaf_[0];
        return true;
    }

    void block_row(std::vector<uint32_t>& ids) {
        const size_t k = row_ % BLOCK_ROWS;
        if (k == 0) {
            if (format_.dict && row_ == 0) {
                // A dictionary parent's first offset is its dictionary's, and its first block follows it.
                if (offsets_[0] != in_.pos()) malformed("a dictionary where none starts");
                get_dict();
            } else if (offsets_[row_ / BLOCK_ROWS] != in_.pos()) {
                malformed("a block where none starts");
            }
            codes_ = static_cast<uint16_t>(in_.byte());
            codes_ |= static_cast<uint16_t>(in_.byte() << 8);
            const size_t rows = std::min(BLOCK_ROWS, row_count_ - row_);
            if (rows < BLOCK_ROWS && (codes_ >> (2 * rows)) != 0) malformed("codes past a block's rows");
            if ((codes_ & 3) != 0) malformed("a block whose first row isn't PLAIN");
            lf_[0] = lf_[1] = 0;
        }
        // A dictionary parent's rows are its local indexes, which its dictionary maps to ids.
        std::vector<uint32_t>& row = format_.dict ? local_ : ids;
        const unsigned code = (codes_ >> (2 * k)) & 3;
        if (code == 0) get_plain(row, lf_);
        else if (code == 1) row = prev_;
        else if (code == 2) get_edit(row);
        else malformed("a row code of 3");
        update_firsts(row.data(), row.size(), format_.groups, lf_);
        prev_ = row;
        if (format_.dict) map_dict(ids);
    }

    // A dictionary parent's dictionary, read whole and checked: its entries
    // ascend, at most the parent's rows' LIST_MAX each, and it is the one
    // encoding of them (the Writer's widths, sums and bytes, zero bits past
    // the last field).
    void get_dict() {
        const uint64_t n = in_.varint();
        if (n > row_count_ * uint64_t(LIST_MAX)) malformed("a dictionary longer than its parent's lists");
        dict_.clear();
        dict_used_.clear();
        if (n == 0) return;
        const uint64_t min = in_.varint(), wc = in_.varint(), bytes = in_.varint();
        const unsigned w = static_cast<unsigned>(wc & 31), c = static_cast<unsigned>(wc >> 5);
        if (min > BARE || wc >> 10) malformed("a dictionary past the ids it holds");
        const uint64_t chunks = (n + DICT_CHUNK - 1) / DICT_CHUNK;
        const uint64_t sums_at = chunks * w, rest_at = sums_at + (chunks + 1) * c;
        // Each entry after a chunk's first in at most 31 bits.
        const uint64_t most = rest_at + (n - chunks) * 31;
        if (bytes > (most + 7) / 8) malformed("a dictionary longer than its entries");
        if (bytes > in_.size() - in_.pos()) malformed("a dictionary past the end of the entries file");
        const uint64_t payload_bits = bytes * 8;
        if (rest_at > payload_bits) malformed("a dictionary longer than its bytes");
        dict_bits_.resize(static_cast<size_t>(bytes) + 8);
        for (uint64_t i = 0; i < bytes; i++) dict_bits_[i] = in_.byte();
        std::fill(dict_bits_.end() - 8, dict_bits_.end(), uint8_t(0));
        const auto field = [&](uint64_t bit, unsigned width) -> uint64_t {
            if (width == 0) return 0;
            uint64_t v;
            std::memcpy(&v, dict_bits_.data() + bit / 8, 8);
            return (v >> (bit % 8)) & ((uint64_t(1) << width) - 1);
        };
        const auto width_of = [](uint64_t v) { return v ? unsigned(64 - __builtin_clzll(v)) : 0u; };
        uint64_t bits = rest_at, sum = 0;
        if (field(sums_at, c) != 0) malformed("a dictionary whose first sum isn't 0");
        for (uint64_t k = 0; k < chunks; k++) {
            const uint64_t next = field(sums_at + (k + 1) * c, c);
            if (next < sum || next - sum > 31) malformed("a dictionary chunk wider than 31 bits");
            const unsigned wk = static_cast<unsigned>(next - sum);
            const uint64_t first = k * DICT_CHUNK, len = std::min<uint64_t>(n - first, DICT_CHUNK);
            if (bits + (len - 1) * wk > payload_bits) malformed("a dictionary longer than its bytes");
            // Chunk k's entries after its first start at bit 7 * (its sum) past the sums: every chunk before it
            // is whole.
            const uint64_t head = min + field(k * w, w);
            if (k == 0 ? head != min : head <= dict_.back()) malformed("dictionary entries out of order");
            if (head > BARE) malformed("a dictionary past the ids it holds");
            dict_.push_back(static_cast<uint32_t>(head));
            for (uint64_t j = 1; j < len; j++) {
                const uint64_t v = head + field(bits + (j - 1) * wk, wk);
                if (v <= dict_.back()) malformed("dictionary entries out of order");
                if (v > BARE) malformed("a dictionary past the ids it holds");
                dict_.push_back(static_cast<uint32_t>(v));
            }
            if (width_of(dict_.back() - head) != wk) malformed("a dictionary chunk of another width");
            bits += (len - 1) * wk;
            sum = next;
        }
        if (width_of(dict_.back() - min) != w || width_of(sum) != c) malformed("a dictionary of other widths");
        if ((bits + 7) / 8 != bytes || (bits % 8 && dict_bits_[bits / 8] >> (bits % 8)))
            malformed("a dictionary of other bytes than its entries'");
        dict_used_.assign((dict_.size() + 63) / 64, 0);
    }

    // The ids of the local indexes local_ holds, each used.
    void map_dict(std::vector<uint32_t>& ids) {
        ids.resize(local_.size());
        for (size_t i = 0; i < local_.size(); i++) {
            const uint32_t t = local_[i] & BARE;
            if (t >= dict_.size()) malformed("an index past its parent's dictionary");
            dict_used_[t / 64] |= uint64_t(1) << (t % 64);
            ids[i] = dict_[t] | (local_[i] & FLAG);
        }
    }

    // A dictionary parent's end: its rows used every entry of its dictionary.
    void end_dict() {
        const size_t n = dict_.size();
        for (size_t w = 0; w < dict_used_.size(); w++) {
            const uint64_t all = w + 1 < dict_used_.size() || n % 64 == 0 ? ~uint64_t(0) : (uint64_t(1) << (n % 64)) - 1;
            if (dict_used_[w] != all) malformed("a dictionary entry no row lists");
        }
    }

    // A direct table's row: its list into ids, or true for a row that shares
    // the list of the row before (ids untouched).
    bool direct_row(std::vector<uint32_t>& ids) {
        const uint32_t off = offsets_[row_];
        if (off == in_.pos()) {
            get_plain(ids, nullptr);
            prev_offset_ = off;
            return false;
        }
        if (rows_ > 0 && off == prev_offset_) return true;
        malformed("a list where none starts");
    }

    void get_plain(std::vector<uint32_t>& ids, const uint32_t* lf) {
        const bool groups = format_.groups;
        const uint64_t h = in_.varint();
        const bool rep = h & 1;
        const uint64_t n0 = h >> 1, n1 = groups ? in_.varint() : 0;
        if (n0 > LIST_MAX || n1 > LIST_MAX - n0) malformed("a list of more than 65535 ids");
        const uint64_t top = groups ? BARE : 0xFFFFFFFFull;
        ids.clear();
        for (int g = 0; g < 2; g++) {
            const uint64_t n = g ? n1 : n0;
            if (n == 0) continue;
            // A first past 2^34 (zigzag of the gap from the last first) is past any id; bounded so before
            // it adds up.
            const uint64_t coded = in_.varint();
            if (coded >> 34) malformed("an id past the ids a list holds");
            const int64_t v0 = lf ? int64_t(lf[g]) + unzigzag(coded) : static_cast<int64_t>(coded);
            if (v0 < 0 || uint64_t(v0) > top) malformed("an id past the ids a list holds");
            int64_t v = v0;
            const uint32_t flag = g ? FLAG : 0;
            ids.push_back(static_cast<uint32_t>(v) | flag);
            unsigned lengths = 0;
            for (uint64_t i = 1; i < n; i++) {
                uint64_t gap;
                if (format_.gaps == Gaps::GROUP_VARINT) {
                    const unsigned q = static_cast<unsigned>((i - 1) % 4);
                    if (q == 0) {
                        lengths = in_.byte();
                        const uint64_t left = n - i;
                        if (left < 4 && (lengths >> (2 * left)) != 0) malformed("gap lengths past a list");
                    }
                    const unsigned bytes = ((lengths >> (2 * q)) & 3) + 1;
                    gap = 0;
                    for (unsigned b = 0; b < bytes; b++) gap |= uint64_t(in_.byte()) << (8 * b);
                    if (bytes > 1 && gap >> (8 * (bytes - 1)) == 0) malformed("a gap longer than it takes");
                } else {
                    gap = in_.varint();
                }
                if (gap > top || uint64_t(v) + gap + (rep ? 0 : 1) > top) malformed("an id past the ids a list holds");
                v += static_cast<int64_t>(gap + (rep ? 0 : 1));
                ids.push_back(static_cast<uint32_t>(v) | flag);
            }
        }
    }

    void get_edit(std::vector<uint32_t>& ids) {
        const bool groups = format_.groups;
        if (has_repeats(prev_.data(), prev_.size())) malformed("an edit of a list with a repeated id");
        const unsigned bits = groups ? 2 : 1;
        ids.clear();
        uint8_t byte = 0;
        for (size_t i = 0; i < prev_.size(); i++) {
            if (i * bits % 8 == 0) byte = in_.byte();
            const unsigned op = (byte >> (i * bits % 8)) & ((1u << bits) - 1);
            if (op == 0) ids.push_back(prev_[i]);
            else if (op == 2) ids.push_back(prev_[i] ^ FLAG);
            else if (op == 3) malformed("an edit op of 3");
        }
        const size_t used_bits = prev_.size() * bits % 8;
        if (used_bits != 0 && (byte >> used_bits) != 0) malformed("edit ops past the list");
        const uint64_t adds = in_.varint();
        if (adds > LIST_MAX - ids.size()) malformed("a list of more than 65535 ids");
        uint64_t t = 0;
        for (uint64_t j = 0; j < adds; j++) {
            const uint64_t gap = in_.varint();
            t = j ? t + gap + 1 : gap;
            if (gap > 0xFFFFFFFFull || t > 0xFFFFFFFFull) malformed("an added id past 32 bits");
            ids.push_back(edit_id(static_cast<uint32_t>(t), groups));
        }
        std::sort(ids.begin(), ids.end());
        if (has_repeats(ids.data(), ids.size())) malformed("an edit to a list with a repeated id");
    }

    // The tail: the bitmap, ranks and directory of the records read, the
    // footer, and both files ending there.
    void finish() {
        done_ = true;
        const size_t words = static_cast<size_t>(parent_ / 64 + 1);
        const uint64_t tail = words * 12 + records_.size() * 4 + FOOTER_BYTES;
        if (cells_size_ - pos_ != tail) malformed("a tail that isn't the records'");
        uint32_t before = 0;
        for (size_t w = 0; w < words; w++, pos_ += 8) {
            uint64_t v;
            std::memcpy(&v, cells_.at(pos_, 8), 8);
            if (v != pbits_[w]) malformed("a parent bitmap that isn't the records'");
        }
        for (size_t w = 0; w < words; w++, pos_ += 4) {
            if (cells_u32(pos_) != before) malformed("ranks that aren't the bitmap's");
            before += static_cast<uint32_t>(__builtin_popcountll(pbits_[w]));
        }
        for (uint32_t start : records_) {
            if (cells_u32(pos_) != start) malformed("a directory that isn't the records'");
            pos_ += 4;
        }
        if (cells_u32(pos_) != records_.size() || cells_u32(pos_ + 4) != words) malformed("a footer that isn't the tail's");
        if (in_.pos() != in_.size()) malformed("entries past the last list");
    }

    Cells& cells_;
    Entries& entries_;
    ByteIn<Entries> in_;
    Format format_;
    uint64_t cells_size_, pos_ = 0, rows_ = 0;
    int level_ = -1;
    bool done_ = false;
    uint64_t parent_ = 0;
    uint64_t leaf_[LEAF_WORDS] = {};
    size_t word_ = 0, row_ = 0, row_count_ = 0;
    uint64_t word_bits_ = 0;
    std::vector<uint32_t> offsets_, records_, prev_;
    std::vector<uint64_t> pbits_;
    // A dictionary parent's: its entries, which its rows used, its bytes as
    // read, and the row's local indexes.
    std::vector<uint32_t> dict_, local_;
    std::vector<uint64_t> dict_used_;
    std::vector<uint8_t> dict_bits_;
    uint16_t codes_ = 0;
    uint32_t lf_[2] = {0, 0};
    uint32_t prev_offset_ = 0, ranges_end_ = 0;
};

}  // namespace cell_pairs
