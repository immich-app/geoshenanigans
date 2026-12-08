// The place node files as they sit on disk: the cell table (place_cells.bin),
// the visible nodes bit-packed in blocks (place_nodes.bin) and the hidden ones
// (place_hidden.bin). The builder writes them and the patcher rebuilds them
// through Encoder; the server reads them in place (server/src/place_files.rs).
// The patch tools diff and replay the logical form, which these files hold
// losslessly: a 24-byte LogicalPlace per node, a PlaceNode (types.h) and its
// cell's key, the visible nodes in cell order and then the hidden ones. The
// encoding has no choices, so a logical set has one encoding, and the decoder
// refuses any other. Integers are little-endian, bits LSB first.
//
// A visible node is one reverse geocoding reads: no PLACE_FLAG_* bit set (a
// label is hidden too) and no parent. Its cell is the admin cell (S2, at the
// build's admin cell level) of its point, and the cell's key that id >> 32: an
// id at level 14 or coarser ends in 32 zero bits, so a key ends in a one and
// 28 - 2 level zero bits. A hidden node's key is NO_DATA. A node's id is its
// row: a visible node's in place_nodes.bin, a hidden one's the visible rows
// plus its row in place_hidden.bin.
//
// place_cells.bin, the cells holding visible nodes, ascending by key:
//   the keys: each cell's key >> shift, as an offset index (offset_index.h),
//     whole: its blocks, its directory and its footer;
//   the counts: each cell's rows (at least one), in cell order, as an
//     Elias-gamma code: N zero bits, a one, then the low N bits of the count,
//     N = floor(log2 count); from a byte, the last byte filled with zero bits.
//     A cell's rows run from the rows of the cells before it;
//   the samples, SAMPLE_BYTES per SAMPLE_CELLS cells: cell 64 s's first row
//     (u32) and the bit its count starts at in the counts (u32);
//   footer, CELLS_FOOTER_BYTES: the cells (u32), the visible rows (u32), where
//     the counts start (u32: the keys' bytes), the shift (u8), three 0 bytes,
//     "PCL1". The shift is the first key's trailing zero bits plus one, so
//     every key ends in a one and shift - 1 zero bits; 0 with no cells.
// place_nodes.bin, the visible nodes in their logical order (by key), in
//   blocks of BLOCK_ROWS rows, the last one shorter:
//   the blocks, back to back, each from a byte: the mask of the type fields
//     its rows hold (u32, bit t for field t), then per row, LSB first, its lat
//     key less the block's lat base (wl bits), its lng key less its lng base
//     (wg bits), its type field's rank among the mask's bits (wt bits, the
//     width of the mask's bits less one: 0 for a block of one type) and
//     name_id (wn bits); the last byte filled with zero bits. A type field
//     (TYPE_BITS) holds place_type in its low four bits and its top one set
//     where the node is promoted. A visible node's rank_address is its type's
//     (place_node_rank), PLACE_NODE_PROMOTION more where it is promoted. A
//     coordinate's key in a block of grid exponent 0 is its f32 bit pattern
//     ordered as the floats are (order_key); in one of grid exponent k, its units
//     (c + 90 for a lat, c + 180 for a lng) times 2^k. Cities uses k=14 for all
//     blocks; elsewhere a block uses k=16 when its coordinates all fit that grid
//     (less 90 or 180) and neither is -0.0: each is an f32, which
//     the units give back exactly. A block's bases are its least keys, wl and
//     wg the widths of its largest differences from them and wn that of its
//     largest name_id;
//   the block table, TABLE_ENTRY_BYTES a block: the lat base and lng base
//     (u32), the offset of the block (u32), wl, wg, wn and the grid exponent
//     (u8);
//   footer, FOOTER_BYTES: the rows (u32), "PNL6".
//   A bit reader's 8-byte loads past the last block's bits land in the table.
// place_hidden.bin, the hidden nodes in the logical order:
//   the rows, HIDDEN_POINT_BYTES + ceil((wp + wt) / 8) bytes a node: lat, lng
//     (f32), then LSB first its parent_poly_id + 1 (wp bits: a label's
//     (PLACE_FLAG_LABEL_OF) boundary polygon plus one, 0 for a node that
//     labels none) and place_type (wt bits), the last byte filled with zero
//     bits;
//   the names, NAME_BYTES a node that names itself, by row: its row (u32,
//     from 0 in this file) and its name_id (u32, never NO_DATA). A label
//     whose name is its polygon's record's (in the dir's own ids) has none:
//     its logical name_id is NO_DATA, which a reader takes from the polygon's
//     record; every other node names itself;
//   footer, HIDDEN_FOOTER_BYTES: the rows (u32), the names (u32), wp and wt
//     (u8: the widths of the largest parent_poly_id + 1 and place_type), two
//     0 bytes, "PHD1".
//   A hidden node's logical rank_address is 0.
#pragma once

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <vector>

#include "admin_rank_config.h"
#include "offset_index.h"
#include "types.h"

namespace place_files {

inline constexpr size_t LOGICAL_STRIDE = 24, BLOCK_ROWS = 64, TABLE_ENTRY_BYTES = 16, FOOTER_BYTES = 8, MASK_BYTES = 4,
                        SAMPLE_CELLS = 64, SAMPLE_BYTES = 8, CELLS_FOOTER_BYTES = 20, HIDDEN_POINT_BYTES = 8, NAME_BYTES = 8,
                        HIDDEN_FOOTER_BYTES = 16;
inline constexpr uint32_t TYPE_BITS = 5, HIDDEN_TYPE_BITS = 4;
// A hidden node as an Encoder spills it: its PlaceNode.
inline constexpr size_t SPILL_BYTES = sizeof(PlaceNode);
// The type field's bit of a promoted node.
inline constexpr uint32_t PROMOTED_BIT = 1u << HIDDEN_TYPE_BITS;
// The grid exponent of a block whose coordinates are all on the place grid:
// multiples of 2^-GRID_K degree.
inline constexpr uint8_t GRID_K = 16;
inline constexpr uint8_t CITIES_GRID_K = 14;
// The most shift a cell key can give: a level 0 cell's key ends in a one and
// 28 zero bits.
inline constexpr uint32_t MAX_CELL_SHIFT = 29;
inline constexpr char MAGIC[4] = {'P', 'N', 'L', '6'};
inline constexpr char CELLS_MAGIC[4] = {'P', 'C', 'L', '1'};
inline constexpr char HIDDEN_MAGIC[4] = {'P', 'H', 'D', '1'};
inline constexpr const char* CELLS_FILE = "place_cells.bin";
inline constexpr const char* NODES_FILE = "place_nodes.bin";
inline constexpr const char* HIDDEN_FILE = "place_hidden.bin";

// A node as the patch tools diff and replay it.
struct LogicalPlace {
    PlaceNode node;
    uint32_t cell_key = NO_DATA;
};
static_assert(sizeof(LogicalPlace) == LOGICAL_STRIDE, "LogicalPlace must be 24 bytes");

[[noreturn]] inline void malformed(const std::string& what) { throw std::runtime_error("Malformed place files: " + what); }

inline bool is_visible(const PlaceNode& p) { return p._pad1 == 0 && p.parent_poly_id == NO_DATA; }

// A visible row's type field: its place type and whether it is promoted, from
// its rank, which must be its type's or a promoted one; and the rank back.
inline uint32_t type_field(const PlaceNode& n) {
    const uint8_t base = place_node_rank(n.place_type);
    if (n.rank_address == base) return n.place_type;
    if (n.rank_address != base + PLACE_NODE_PROMOTION)
        malformed("a node of rank " + std::to_string(n.rank_address) + ", neither its type's nor a promoted one");
    if (!place_node_promotable(base)) malformed("a node promoted from rank " + std::to_string(base));
    return n.place_type | PROMOTED_BIT;
}
inline uint8_t rank_of_field(uint32_t field) {
    const uint8_t base = place_node_rank(static_cast<uint8_t>(field & (PROMOTED_BIT - 1)));
    return field & PROMOTED_BIT ? static_cast<uint8_t>(base + PLACE_NODE_PROMOTION) : base;
}

// The key of an admin cell id, which must end in 32 zero bits.
inline uint32_t cell_key(uint64_t cell_id) {
    if (cell_id & 0xFFFFFFFFull) throw std::logic_error("a place cell finer than level 14");
    return static_cast<uint32_t>(cell_id >> 32);
}

// An f32 bit pattern's place in the floats' order (-0 before +0), and back.
inline uint32_t order_key(uint32_t bits) { return bits & 0x80000000u ? ~bits : bits | 0x80000000u; }
inline uint32_t from_order_key(uint32_t key) { return key & 0x80000000u ? key & 0x7FFFFFFFu : ~key; }
inline uint32_t bits_of(float f) {
    uint32_t b;
    std::memcpy(&b, &f, 4);
    return b;
}
inline float float_of(uint32_t b) {
    float f;
    std::memcpy(&f, &b, 4);
    return f;
}
inline uint32_t width_of(uint32_t v) { return v ? 32 - static_cast<uint32_t>(__builtin_clz(v)) : 0; }

inline void put32(uint8_t* p, uint32_t v) { std::memcpy(p, &v, 4); }
inline uint32_t get32(const uint8_t* p) {
    uint32_t v;
    std::memcpy(&v, p, 4);
    return v;
}

// The grid offsets of a lat and a lng, and the most units each takes.
inline constexpr uint32_t LAT_OFFSET = 90, LNG_OFFSET = 180;
inline constexpr uint32_t grid_max(uint32_t offset, uint8_t k = GRID_K) { return 2 * offset << k; }
// The coordinate of `units` grid units from -offset: exact in f64 and as an f32.
inline float grid_coord(uint32_t units, uint32_t offset, uint8_t k = GRID_K) {
    return static_cast<float>(double(units) / double(1u << k) - double(offset));
}
// A coordinate's grid units from -offset where it is on the grid (not -0.0,
// within [-offset, offset], a multiple of 2^-GRID_K that the units give back).
inline bool grid_units(float c, uint32_t offset, uint32_t& units, uint8_t k = GRID_K) {
    const uint32_t b = bits_of(c);
    if (b == 0x80000000u || !(c >= -float(offset) && c <= float(offset))) return false;
    const double u = (double(c) + double(offset)) * double(1u << k);
    if (u != std::floor(u) || u > double(grid_max(offset, k))) return false;
    units = static_cast<uint32_t>(u);
    return bits_of(grid_coord(units, offset, k)) == b;
}

inline float snap_cities_coordinate(float coordinate) {
    constexpr double scale = 1u << CITIES_GRID_K;
    return static_cast<float>(std::floor(double(coordinate) * scale + 0.5) / scale);
}

// A block's table entry, and its type rank's width (wt, from its mask).
struct BlockEntry {
    uint32_t lat_base = 0, lng_base = 0, offset = 0;
    uint8_t wl = 0, wg = 0, wn = 0, k = 0;
    uint32_t row_bits(uint32_t wt) const { return uint32_t(wl) + wg + wt + wn; }
    // The bytes of its rows' bits after the mask.
    size_t row_bytes(size_t rows, uint32_t wt) const { return (rows * row_bits(wt) + 7) / 8; }
};

// The width of a type rank in a block of mask `mask` (one with a bit set).
inline uint32_t rank_width(uint32_t mask) { return width_of(uint32_t(__builtin_popcount(mask)) - 1); }
// The type field of rank r among the mask's bits.
inline uint32_t field_of_rank(uint32_t mask, uint32_t r) {
    for (uint32_t i = 0; i < r; i++) mask &= mask - 1;
    return uint32_t(__builtin_ctz(mask));
}

inline void write_entry(const BlockEntry& e, uint8_t* out) {
    put32(out, e.lat_base);
    put32(out + 4, e.lng_base);
    put32(out + 8, e.offset);
    out[12] = e.wl;
    out[13] = e.wg;
    out[14] = e.wn;
    out[15] = e.k;
}

inline BlockEntry read_entry(const uint8_t* in) {
    BlockEntry e;
    e.lat_base = get32(in);
    e.lng_base = get32(in + 4);
    e.offset = get32(in + 8);
    e.wl = in[12];
    e.wg = in[13];
    e.wn = in[14];
    e.k = in[15];
    if ((e.k && e.k != GRID_K && e.k != CITIES_GRID_K) || e.wl > 32 || e.wg > 32 || e.wn > 32)
        malformed("a block table entry out of range");
    return e;
}

// Where an Encoder's bytes go: each file front to back is what its sinks get,
// one after the other in this order. place_cells.bin: keys (the offset
// index's blocks), dir (its directory and footer), counts, samples (and the
// footer); place_nodes.bin: blocks, table (and the footer). spill gets each
// hidden node's PlaceNode (SPILL_BYTES: its cell key is NO_DATA), for a
// HiddenEncoder of the widths the Encoder gives once they are all in
// (hidden_widths).
template <class Sink>
struct Sinks {
    Sink keys, dir, counts, samples, blocks, table, spill;
};

// A sink into a vector.
struct Into {
    std::vector<uint8_t>* v;
    void operator()(const uint8_t* p, size_t n) const { v->insert(v->end(), p, p + n); }
};

// place_cells.bin's writer: the cells in key order, each with its first row,
// then finish() with the rows. Holds a block of keys and a few bytes.
template <class Sink>
class CellsEncoder {
public:
    CellsEncoder(Sink keys, Sink dir, Sink counts, Sink samples)
        : dir_(std::move(dir)), counts_(std::move(counts)), samples_(std::move(samples)), keys_(std::move(keys)) {}

    // The next cell, of key `key`, its rows from `first`, past the cells
    // before it's.
    void add(uint32_t key, uint32_t first) {
        if (n_ == 0) {
            if (!key || uint32_t(__builtin_ctz(key)) + 1 > MAX_CELL_SHIFT) malformed("a cell key of no cell of level 0 to 14");
            shift_ = uint32_t(__builtin_ctz(key)) + 1;
            if (first) throw std::logic_error("place_files::CellsEncoder: the first cell's rows don't start at 0");
        } else {
            if (key <= last_key_) malformed("cells out of key order");
            if (first <= last_first_) throw std::logic_error("place_files::CellsEncoder: a cell without rows");
            put_count(first - last_first_);
        }
        if ((key & ((uint32_t(1) << shift_) - 1)) != uint32_t(1) << (shift_ - 1)) malformed("cell keys of two levels");
        if (n_ % SAMPLE_CELLS == 0) {
            if (bit_ > UINT32_MAX) malformed("place_cells.bin's counts past 2^32 bits");
            uint8_t s[SAMPLE_BYTES];
            put32(s, first);
            put32(s + 4, uint32_t(bit_));
            samples_(s, SAMPLE_BYTES);
        }
        keys_.add(key >> shift_);
        drain_dir();
        last_key_ = key;
        last_first_ = first;
        n_++;
    }

    // After the last cell: its rows run to `rows`.
    void finish(uint32_t rows) {
        if (n_) {
            if (rows <= last_first_) throw std::logic_error("place_files::CellsEncoder: a last cell without rows");
            put_count(rows - last_first_);
        }
        if (have_) put_byte(uint8_t(acc_));
        flush_counts();
        keys_.finish();
        drain_dir();
        const auto kf = keys_.footer();
        dir_(kf.data(), kf.size());
        const uint64_t counts_at = keys_.block_bytes() + 4 * uint64_t(offset_index::blocks_of(n_)) + offset_index::FOOTER_BYTES;
        if (counts_at > UINT32_MAX) malformed("place_cells.bin's keys past 4 GiB");
        uint8_t f[CELLS_FOOTER_BYTES] = {};
        put32(f, n_);
        put32(f + 4, rows);
        put32(f + 8, uint32_t(counts_at));
        f[12] = uint8_t(shift_);
        std::memcpy(f + 16, CELLS_MAGIC, 4);
        samples_(f, CELLS_FOOTER_BYTES);
    }

    uint32_t cells() const { return n_; }

private:
    void drain_dir() {
        for (const uint32_t d : keys_.directory()) {
            uint8_t b[4];
            put32(b, d);
            dir_(b, 4);
        }
        keys_.clear_directory();
    }
    void put_byte(uint8_t b) {
        buf_[len_++] = b;
        if (len_ == sizeof buf_) flush_counts();
    }
    void flush_counts() {
        if (len_) counts_(buf_, len_);
        len_ = 0;
    }
    void put_bits(uint64_t v, uint32_t w) {
        acc_ |= v << have_;
        have_ += w;
        bit_ += w;
        while (have_ >= 8) {
            put_byte(uint8_t(acc_));
            acc_ >>= 8;
            have_ -= 8;
        }
    }
    void put_count(uint32_t c) {
        const uint32_t n = 31 - uint32_t(__builtin_clz(c));
        put_bits(0, n);
        put_bits(1, 1);
        put_bits(c & ((uint64_t(1) << n) - 1), n);
    }

    Sink dir_, counts_, samples_;
    offset_index::Encoder<Sink> keys_;
    uint32_t n_ = 0, shift_ = 0, last_key_ = 0, last_first_ = 0, have_ = 0;
    uint64_t acc_ = 0, bit_ = 0;
    uint8_t buf_[64];
    size_t len_ = 0;
};

// place_hidden.bin's widths: wp for parent + 1, wt for place_type.
struct HiddenWidths {
    uint32_t wp = 0, wt = 0;
    // A row's bytes.
    size_t row_bytes() const { return HIDDEN_POINT_BYTES + (wp + wt + 7) / 8; }
};

// place_hidden.bin's writer, given its widths up front (the largest parent +
// 1's and type's of the nodes it will get): the hidden nodes in order (the
// Encoder checks each), then finish(). The rows go to `rows`, and the names
// and the footer, which follow them in the file, to `names`. Holds nothing
// but a row.
template <class Sink>
class HiddenEncoder {
public:
    HiddenEncoder(HiddenWidths w, Sink rows, Sink names) : w_(w), rows_sink_(std::move(rows)), names_(std::move(names)) {
        if (w.wp > 32 || w.wt > HIDDEN_TYPE_BITS) malformed("place_hidden.bin's widths past a parent's or a type's");
    }

    void add(const PlaceNode& n) {
        const uint32_t parent = n.parent_poly_id + 1, type = n.place_type;
        if (width_of(parent) > w_.wp || width_of(type) > w_.wt) malformed("a hidden node past its file's widths");
        if (rows_ == UINT32_MAX) malformed("more than 2^32 - 1 hidden place nodes");
        uint8_t row[HIDDEN_POINT_BYTES + 8] = {};
        put32(row, bits_of(n.lat));
        put32(row + 4, bits_of(n.lng));
        const uint64_t v = uint64_t(parent) | uint64_t(type) << w_.wp;
        std::memcpy(row + HIDDEN_POINT_BYTES, &v, 8);
        rows_sink_(row, w_.row_bytes());
        if (n.name_id != NO_DATA) {
            uint8_t e[NAME_BYTES];
            put32(e, rows_);
            put32(e + 4, n.name_id);
            names_(e, NAME_BYTES);
            names_count_++;
        }
        parent_max_ = std::max(parent_max_, parent);
        type_max_ = std::max(type_max_, type);
        rows_++;
    }

    // The footer, after the names; refuses widths the nodes didn't take.
    void finish() {
        if (width_of(parent_max_) != w_.wp || width_of(type_max_) != w_.wt) malformed("place_hidden.bin's widths are not its nodes' largest");
        uint8_t f[HIDDEN_FOOTER_BYTES] = {};
        put32(f, rows_);
        put32(f + 4, names_count_);
        f[8] = uint8_t(w_.wp);
        f[9] = uint8_t(w_.wt);
        std::memcpy(f + 12, HIDDEN_MAGIC, 4);
        names_(f, HIDDEN_FOOTER_BYTES);
    }

private:
    HiddenWidths w_;
    Sink rows_sink_, names_;
    uint32_t rows_ = 0, names_count_ = 0, parent_max_ = 0, type_max_ = 0;
};

// The logical stream in, the three files out through the sinks (Sinks says
// which bytes go where), front to back. Refuses a stream the files can't
// hold. finish() writes the last block and every file's end.
template <class Sink>
class Encoder {
public:
    explicit Encoder(Sinks<Sink> s, uint8_t grid_k = GRID_K)
        : blocks_(std::move(s.blocks)), table_(std::move(s.table)), spill_(std::move(s.spill)),
          cells_(std::move(s.keys), std::move(s.dir), std::move(s.counts), std::move(s.samples)), grid_k_(grid_k) {}

    void add(const LogicalPlace& p) {
        if (finished_) throw std::logic_error("place_files::Encoder: add after finish");
        const PlaceNode& n = p.node;
        if (n.place_type >= 1u << HIDDEN_TYPE_BITS) malformed("a place type past " + std::to_string(HIDDEN_TYPE_BITS) + " bits");
        if (n._pad2) malformed("a node with its reserved bytes set");
        if (uint64_t(rows_) + hidden_rows_ >= UINT32_MAX) malformed("more than 2^32 - 1 place nodes: their ids are u32");
        if (is_visible(n)) {
            if (n.name_id == NO_DATA) malformed("a node without a name");
            if (hidden_rows_) malformed("a visible node after a hidden one");
            if (p.cell_key == NO_DATA) malformed("a visible node without a cell");
            if (rows_ && p.cell_key < last_key_) malformed("visible nodes out of cell order");
            type_field(n);
            if (!rows_ || p.cell_key != last_key_) {
                cells_.add(p.cell_key, rows_);
                last_key_ = p.cell_key;
            }
            block_.push_back(n);
            rows_++;
            if (block_.size() == BLOCK_ROWS) flush_block();
            return;
        }
        if (p.cell_key != NO_DATA) malformed("a hidden node with a cell");
        if (n.rank_address) malformed("a hidden node with a rank");
        if (!(n._pad1 & PLACE_FLAG_HIDDEN) || (n._pad1 & ~(PLACE_FLAG_HIDDEN | PLACE_FLAG_LABEL_OF)))
            malformed("a node neither visible nor hidden");
        const bool label = n._pad1 & PLACE_FLAG_LABEL_OF;
        if (label != (n.parent_poly_id != NO_DATA)) malformed("a hidden node's parent without its label, or its label without one");
        // Only a label takes its name from its polygon.
        if (!label && n.name_id == NO_DATA) malformed("a hidden node without a name that labels no polygon");
        parent_max_ = std::max(parent_max_, n.parent_poly_id + 1);
        type_max_ = std::max<uint32_t>(type_max_, n.place_type);
        uint8_t row[SPILL_BYTES];
        std::memcpy(row, &n, SPILL_BYTES);
        spill_(row, SPILL_BYTES);
        hidden_rows_++;
    }

    // Writes the last block and the files' ends: place_nodes.bin's footer
    // after its table, place_cells.bin's sections.
    void finish() {
        if (finished_) return;
        finished_ = true;
        flush_block();
        uint8_t f[FOOTER_BYTES];
        put32(f, rows_);
        std::memcpy(f + 4, MAGIC, 4);
        table_(f, FOOTER_BYTES);
        cells_.finish(rows_);
    }

    uint32_t rows() const { return rows_; }
    uint64_t hidden_rows() const { return hidden_rows_; }
    uint64_t block_bytes() const { return offset_; }
    // place_hidden.bin's widths: those of the largest parent + 1 and type of the hidden nodes so far.
    HiddenWidths hidden_widths() const { return {width_of(parent_max_), width_of(type_max_)}; }

private:
    void flush_block() {
        if (block_.empty()) return;
        BlockEntry e;
        e.lat_base = e.lng_base = UINT32_MAX;
        uint32_t lat_max = 0, lng_max = 0, name_max = 0, mask = 0;
        std::array<uint32_t, BLOCK_ROWS> lk, gk, field;
        bool grid = true;
        for (size_t k = 0; k < block_.size() && grid; k++)
            grid = grid_units(block_[k].lat, LAT_OFFSET, lk[k], grid_k_) && grid_units(block_[k].lng, LNG_OFFSET, gk[k], grid_k_);
        if (!grid && grid_k_ == CITIES_GRID_K) malformed("a visible Cities place off its grid");
        for (size_t k = 0; k < block_.size(); k++) {
            const PlaceNode& n = block_[k];
            if (!grid) {
                lk[k] = order_key(bits_of(n.lat));
                gk[k] = order_key(bits_of(n.lng));
            }
            e.lat_base = std::min(e.lat_base, lk[k]);
            e.lng_base = std::min(e.lng_base, gk[k]);
            lat_max = std::max(lat_max, lk[k]);
            lng_max = std::max(lng_max, gk[k]);
            name_max = std::max(name_max, n.name_id);
            field[k] = type_field(n);
            mask |= 1u << field[k];
        }
        e.wl = uint8_t(width_of(lat_max - e.lat_base));
        e.wg = uint8_t(width_of(lng_max - e.lng_base));
        e.wn = uint8_t(width_of(name_max));
        e.k = grid ? grid_k_ : 0;
        if (offset_ > UINT32_MAX) malformed("place_nodes.bin's blocks past 4 GiB");
        e.offset = uint32_t(offset_);
        uint8_t entry[TABLE_ENTRY_BYTES];
        write_entry(e, entry);
        table_(entry, TABLE_ENTRY_BYTES);
        const uint32_t wt = rank_width(mask);
        // Each field ORed in with one 8-byte load and store at its first byte (a field of at most 32
        // bits shifted by at most 7 fits 64), into zeroed bytes with 8 to spare.
        const size_t bytes = MASK_BYTES + e.row_bytes(block_.size(), wt);
        bytes_.assign(bytes + 8, 0);
        put32(bytes_.data(), mask);
        uint8_t* out = bytes_.data() + MASK_BYTES;
        uint64_t bit = 0;
        auto add = [&](uint64_t v, uint32_t w) {
            uint64_t word;
            std::memcpy(&word, out + (bit >> 3), 8);
            word |= v << (bit & 7);
            std::memcpy(out + (bit >> 3), &word, 8);
            bit += w;
        };
        for (size_t k = 0; k < block_.size(); k++) {
            add(lk[k] - e.lat_base, e.wl);
            add(gk[k] - e.lng_base, e.wg);
            add(uint32_t(__builtin_popcount(mask & ((1u << field[k]) - 1))), wt);
            add(block_[k].name_id, e.wn);
        }
        if (MASK_BYTES + (bit + 7) / 8 != bytes) throw std::logic_error("a place block's bytes don't add up");
        blocks_(bytes_.data(), bytes);
        offset_ += bytes;
        block_.clear();
    }

    Sink blocks_, table_, spill_;
    CellsEncoder<Sink> cells_;
    const uint8_t grid_k_;
    std::vector<PlaceNode> block_;
    std::vector<uint8_t> bytes_;
    uint64_t offset_ = 0, hidden_rows_ = 0;
    uint32_t rows_ = 0, last_key_ = 0, parent_max_ = 0, type_max_ = 0;
    bool finished_ = false;
};

// The three files, in memory.
struct Files {
    std::vector<uint8_t> cells, nodes, hidden;
    bool operator==(const Files& o) const { return cells == o.cells && nodes == o.nodes && hidden == o.hidden; }
};

// An Encoder into memory (the builder's, and the tests'): add the stream,
// then take the files.
class MemoryEncoder {
public:
    explicit MemoryEncoder(uint8_t grid_k = GRID_K)
        : enc_(Sinks<Into>{{&v_[0]}, {&v_[1]}, {&v_[2]}, {&v_[3]}, {&v_[4]}, {&v_[5]}, {&v_[6]}}, grid_k) {}
    MemoryEncoder(const MemoryEncoder&) = delete;
    MemoryEncoder& operator=(const MemoryEncoder&) = delete;
    void add(const LogicalPlace& p) { enc_.add(p); }
    // The files. place_hidden.bin's rows and names go into vectors of their
    // whole size, so the spilled nodes are all it holds beside them.
    Files finish() {
        enc_.finish();
        Files f;
        for (int i : {0, 1, 2, 3}) {
            f.cells.insert(f.cells.end(), v_[i].begin(), v_[i].end());
            std::vector<uint8_t>().swap(v_[i]);
        }
        f.nodes = std::move(v_[4]);
        f.nodes.insert(f.nodes.end(), v_[5].begin(), v_[5].end());
        std::vector<uint8_t>().swap(v_[5]);
        const std::vector<uint8_t>& spilled = v_[6];
        auto node = [&](size_t at) {
            PlaceNode n;
            std::memcpy(&n, spilled.data() + at, SPILL_BYTES);
            return n;
        };
        size_t named = 0;
        for (size_t at = 0; at < spilled.size(); at += SPILL_BYTES) named += node(at).name_id != NO_DATA;
        const HiddenWidths w = enc_.hidden_widths();
        std::vector<uint8_t> names;
        names.reserve(named * NAME_BYTES + HIDDEN_FOOTER_BYTES);
        f.hidden.reserve(spilled.size() / SPILL_BYTES * w.row_bytes() + names.capacity());
        HiddenEncoder<Into> hidden(w, Into{&f.hidden}, Into{&names});
        for (size_t at = 0; at < spilled.size(); at += SPILL_BYTES) hidden.add(node(at));
        hidden.finish();
        f.hidden.insert(f.hidden.end(), names.begin(), names.end());
        return f;
    }

private:
    std::vector<uint8_t> v_[7];
    Encoder<Into> enc_;
};

inline Files encode(const std::vector<LogicalPlace>& rows) {
    MemoryEncoder enc;
    for (const LogicalPlace& p : rows) enc.add(p);
    return enc.finish();
}

// A block's rows' fields, LSB first, from its bytes [p, end).
struct RowReader {
    const uint8_t* p;
    const uint8_t* end;
    uint64_t bit = 0;
    uint32_t take(uint32_t w) {
        if (!w) return 0;
        const uint8_t* at = p + (bit >> 3);
        uint64_t word = 0;
        // One 8-byte load where the block holds 8 bytes from here (the fixed size inlines).
        if (end - at >= 8) std::memcpy(&word, at, 8);
        else std::memcpy(&word, at, size_t(end - at));
        const uint32_t v = uint32_t((word >> (bit & 7)) & ((uint64_t(1) << w) - 1));
        bit += w;
        return v;
    }
};

// The footer of a place_nodes.bin of size bytes: its rows and blocks, and
// where the table starts.
struct Footer {
    uint32_t rows = 0;
    size_t blocks = 0;
    uint64_t table_at = 0;
    // Block b's rows.
    size_t rows_of(size_t b) const { return std::min<size_t>(BLOCK_ROWS, rows - b * BLOCK_ROWS); }
};
inline Footer read_footer(const uint8_t* footer, uint64_t size) {
    if (size < FOOTER_BYTES) malformed("place_nodes.bin is shorter than its footer");
    if (std::memcmp(footer + 4, MAGIC, 4) != 0) malformed("place_nodes.bin's footer has no PNL6");
    Footer f;
    f.rows = get32(footer);
    f.blocks = (size_t(f.rows) + BLOCK_ROWS - 1) / BLOCK_ROWS;
    const uint64_t table = uint64_t(f.blocks) * TABLE_ENTRY_BYTES + FOOTER_BYTES;
    if (table > size) malformed("place_nodes.bin is shorter than its block table");
    f.table_at = size - table;
    return f;
}

// The footer of a place_cells.bin of size bytes (its last CELLS_FOOTER_BYTES
// at tail): its cells, rows and shift, and where its sections start. keys is
// the keys' offset index footer, which check_keys reads.
struct CellsFooter {
    uint32_t cells = 0, rows = 0, shift = 0;
    uint64_t counts_at = 0, samples_at = 0, footer_at = 0;
    offset_index::Footer keys;
    // The bytes the keys' footer is at.
    uint64_t keys_footer_at() const { return counts_at - offset_index::FOOTER_BYTES; }
};
inline CellsFooter read_cells_footer(const uint8_t* tail, uint64_t size) {
    if (size < CELLS_FOOTER_BYTES) malformed("place_cells.bin is shorter than its footer");
    if (std::memcmp(tail + 16, CELLS_MAGIC, 4) != 0) malformed("place_cells.bin's footer has no PCL1");
    if (tail[13] || tail[14] || tail[15]) malformed("place_cells.bin's footer has its reserved bytes set");
    CellsFooter f;
    f.cells = get32(tail);
    f.rows = get32(tail + 4);
    f.counts_at = get32(tail + 8);
    f.shift = tail[12];
    if ((f.cells == 0) != (f.rows == 0) || f.cells > f.rows) malformed("place_cells.bin's cells can't hold its rows");
    if (f.cells ? f.shift == 0 || f.shift > MAX_CELL_SHIFT : f.shift != 0) malformed("place_cells.bin's shift is not one a key gives");
    f.footer_at = size - CELLS_FOOTER_BYTES;
    const uint64_t samples = (uint64_t(f.cells) + SAMPLE_CELLS - 1) / SAMPLE_CELLS * SAMPLE_BYTES;
    if (samples > f.footer_at) malformed("place_cells.bin is shorter than its samples");
    f.samples_at = f.footer_at - samples;
    if (f.counts_at < offset_index::FOOTER_BYTES || f.counts_at > f.samples_at) malformed("place_cells.bin's counts are not between its keys and its samples");
    if (!f.cells && f.counts_at != f.samples_at) malformed("place_cells.bin has counts but no cells");
    return f;
}
// The keys' footer (the FOOTER_BYTES at f.keys_footer_at()) into f: it must
// count the cells.
inline void check_keys(CellsFooter& f, const uint8_t* keys_tail) {
    f.keys = offset_index::read_footer(keys_tail, f.counts_at);
    if (f.keys.count != f.cells) malformed("place_cells.bin's keys don't count its cells");
}

// A file's bytes front to back, as a gcs Reader hands them: take(n) the next
// n (valid until the next take), left() those after them.
struct ByteSource {
    const uint8_t* p;
    uint64_t n;
    const uint8_t* take(size_t k) {
        if (k > n) malformed("a place file ends inside a section");
        const uint8_t* at = p;
        p += k;
        n -= k;
        return at;
    }
    uint64_t left() const { return n; }
};

// place_cells.bin's cells, each with its key and rows, from its sections
// read front to back (sources like ByteSource: the keys' blocks, its
// directory, the counts and the samples), checked as the encoder writes
// them: the keys ascend, of one level, and every section ends where the
// next one starts. key_of hands each visible row's cell's key, the rows
// asked in order; finish checks the cells end at the last row.
template <class Src>
class CellsDecoder {
public:
    CellsDecoder(const CellsFooter& f, Src& blocks, Src& dir, Src& counts, Src& samples)
        : f_(f), blocks_(blocks), dir_(dir), counts_(counts), samples_(samples) {
        if (f_.keys.count != f_.cells) throw std::logic_error("place_files::CellsDecoder: the keys' footer is not read");
        if (f_.keys.blocks) next_start_ = dir_word();
    }

    uint32_t key_of(uint32_t row) {
        while (row >= end_) next_cell();
        return key_;
    }

    void finish() {
        if (i_ != f_.cells) malformed("place_cells.bin has cells past the last visible row");
        if (end_ != f_.rows) malformed("place_cells.bin's cells end before the last visible row");
        if (at_ != f_.keys.dir_at || dir_.left()) malformed("place_cells.bin's keys run on past their last block");
        if (acc_) malformed("place_cells.bin has bits set past its last count");
        if (counts_.left()) malformed("place_cells.bin has bytes after its last count");
        if (samples_.left()) malformed("place_cells.bin has samples past its cells");
    }

private:
    uint32_t dir_word() { return get32(dir_.take(4)); }
    void next_block() {
        const uint64_t start = next_start_;
        const uint64_t stop = b_ + 1 < f_.keys.blocks ? uint64_t(dir_word()) : f_.keys.dir_at;
        if (start != at_) malformed("place_cells.bin's key block " + std::to_string(b_) + " is not where the blocks before it end");
        if (stop < start || stop > f_.keys.dir_at) malformed("place_cells.bin's key block " + std::to_string(b_) + " ends past the blocks");
        const size_t len = size_t(stop - start), m = offset_index::values_in_block(f_.cells, b_);
        const uint8_t* p = blocks_.take(len);
        if (offset_index::decode_block(p, len, m, prev_, v_.data()) != len)
            malformed("place_cells.bin's key block " + std::to_string(b_) + " does not end where the next one starts");
        prev_ = v_[m - 1];
        at_ = stop;
        next_start_ = uint32_t(stop);
        b_++;
    }
    uint32_t bit() {
        if (!have_) {
            if (!counts_.left()) malformed("place_cells.bin's counts end before its cells");
            acc_ = *counts_.take(1);
            have_ = 8;
        }
        const uint32_t b = acc_ & 1;
        acc_ >>= 1;
        have_--;
        pos_++;
        return b;
    }
    void next_cell() {
        if (i_ == f_.cells) malformed("visible rows past place_cells.bin's last cell");
        if (i_ % offset_index::BLOCK == 0) next_block();
        const uint64_t v = v_[i_ % offset_index::BLOCK];
        if (v >> (32 - f_.shift)) malformed("a place cell key past 32 bits");
        const uint32_t key = uint32_t(v << f_.shift | uint64_t(1) << (f_.shift - 1));
        if (i_ && key <= key_) malformed("place_cells.bin's keys don't ascend");
        // The key a hidden node's row holds: no visible node has it.
        if (key == NO_DATA) malformed("a visible node without a cell");
        if (i_ % SAMPLE_CELLS == 0) {
            const uint8_t* s = samples_.take(SAMPLE_BYTES);
            if (get32(s) != end_ || get32(s + 4) != pos_) malformed("place_cells.bin's sample of cell " + std::to_string(i_) + " is not its cell's");
        }
        uint32_t n = 0;
        while (!bit())
            if (++n > 31) malformed("a place cell's count past 32 bits");
        uint32_t low = 0;
        for (uint32_t k = 0; k < n; k++) low |= bit() << k;
        const uint64_t count = uint64_t(1) << n | low;
        if (end_ + count > f_.rows) malformed("a cell with rows past the last");
        key_ = key;
        end_ += uint32_t(count);
        i_++;
    }

    CellsFooter f_;
    Src &blocks_, &dir_, &counts_, &samples_;
    std::array<uint32_t, offset_index::BLOCK> v_{};
    size_t b_ = 0;
    uint64_t at_ = 0, pos_ = 0;
    uint32_t next_start_ = 0, prev_ = 0, i_ = 0, key_ = 0, end_ = 0, acc_ = 0, have_ = 0;
};

// The visible node of a row: lat, lng, place type and rank (its type field)
// and name; no flags, no parent.
inline PlaceNode visible_node(float lat, float lng, uint32_t type, uint32_t name) {
    PlaceNode n{};
    n.lat = lat;
    n.lng = lng;
    n.name_id = name;
    n.place_type = uint8_t(type & (PROMOTED_BIT - 1));
    n.rank_address = rank_of_field(type);
    n._pad1 = 0;
    n.parent_poly_id = NO_DATA;
    return n;
}

// The footer of a place_hidden.bin of size bytes (its last HIDDEN_FOOTER_BYTES
// at tail): its rows, names and widths, and where its sections start.
struct HiddenFooter {
    uint32_t rows = 0, names = 0;
    HiddenWidths w;
    uint64_t names_at = 0, footer_at = 0;
};
inline HiddenFooter read_hidden_footer(const uint8_t* tail, uint64_t size) {
    if (size < HIDDEN_FOOTER_BYTES) malformed("place_hidden.bin is shorter than its footer");
    if (std::memcmp(tail + 12, HIDDEN_MAGIC, 4) != 0 || tail[10] || tail[11]) malformed("place_hidden.bin's footer has no PHD1");
    HiddenFooter f;
    f.rows = get32(tail);
    f.names = get32(tail + 4);
    f.w = {tail[8], tail[9]};
    if (f.w.wp > 32 || f.w.wt > HIDDEN_TYPE_BITS) malformed("place_hidden.bin's widths past a parent's or a type's");
    if (f.names > f.rows) malformed("place_hidden.bin names more nodes than it holds");
    f.footer_at = size - HIDDEN_FOOTER_BYTES;
    f.names_at = uint64_t(f.rows) * f.w.row_bytes();
    if (f.names_at + uint64_t(f.names) * NAME_BYTES != f.footer_at) malformed("place_hidden.bin is not its rows, names and footer");
    return f;
}

// place_hidden.bin's nodes in order (next), from its rows and its names
// (sources with take(n) and left(), each one section); finish() after the
// last. Refuses a file the encoder would not write.
template <class Src>
class HiddenDecoder {
public:
    HiddenDecoder(const HiddenFooter& f, Src& rows, Src& names) : f_(f), rows_(rows), names_(names) { next_name(); }

    bool done() const { return row_ == f_.rows; }

    LogicalPlace next() {
        if (done()) throw std::logic_error("place_files::HiddenDecoder: past the last row");
        const uint8_t* r = rows_.take(f_.w.row_bytes());
        uint64_t v = 0;
        std::memcpy(&v, r + HIDDEN_POINT_BYTES, f_.w.row_bytes() - HIDDEN_POINT_BYTES);
        const uint32_t bits = f_.w.wp + f_.w.wt;
        if (bits < 64 && (v >> bits)) malformed("place_hidden.bin's row " + std::to_string(row_) + " has bits set past its fields");
        const uint32_t parent = uint32_t(v & ((uint64_t(1) << f_.w.wp) - 1)), type = uint32_t(v >> f_.w.wp);
        LogicalPlace p;
        PlaceNode& n = p.node;
        n = PlaceNode{};
        n.lat = float_of(get32(r));
        n.lng = float_of(get32(r + 4));
        n.place_type = uint8_t(type);
        n.parent_poly_id = parent - 1;
        n._pad1 = uint8_t(PLACE_FLAG_HIDDEN | (parent ? PLACE_FLAG_LABEL_OF : 0));
        n.name_id = NO_DATA;
        if (name_row_ == row_) {
            n.name_id = name_;
            next_name();
        } else if (!parent) {
            malformed("place_hidden.bin's row " + std::to_string(row_) + " labels no polygon and has no name");
        }
        p.cell_key = NO_DATA;
        parent_max_ = std::max(parent_max_, parent);
        type_max_ = std::max(type_max_, type);
        row_++;
        return p;
    }

    // After the last row: every name read, and widths the rows take.
    void finish() {
        if (!done() || names_read_ != f_.names || rows_.left() || names_.left()) malformed("place_hidden.bin's sections don't end together");
        if (width_of(parent_max_) != f_.w.wp || width_of(type_max_) != f_.w.wt) malformed("place_hidden.bin's widths are not its nodes' largest");
    }

private:
    void next_name() {
        if (names_read_ == f_.names) {
            name_row_ = UINT64_MAX;
            return;
        }
        const uint8_t* e = names_.take(NAME_BYTES);
        const uint32_t row = get32(e);
        if (names_read_ && row <= name_row_) malformed("place_hidden.bin's names out of row order");
        if (row >= f_.rows) malformed("place_hidden.bin names a row past its last");
        name_row_ = row;
        name_ = get32(e + 4);
        if (name_ == NO_DATA) malformed("place_hidden.bin names a node NO_DATA");
        names_read_++;
    }

    HiddenFooter f_;
    Src& rows_;
    Src& names_;
    uint32_t row_ = 0, names_read_ = 0, name_ = 0, parent_max_ = 0, type_max_ = 0;
    uint64_t name_row_ = UINT64_MAX;
};

// Block b's rows (its entry e, rows of them, its mask and its row bits [p, p +
// e.row_bytes(rows, rank_width(mask))), to put(const LogicalPlace&), each with
// key(row), its cell's key. Refuses a block the encoder would not write.
template <class Key, class Put>
void decode_block(size_t b, const BlockEntry& e, size_t rows, uint32_t mask, const uint8_t* p, Key key, Put put) {
    const std::string name = "block " + std::to_string(b);
    if (!mask) malformed(name + " holds no type");
    const uint32_t wt = rank_width(mask), types = uint32_t(__builtin_popcount(mask));
    const size_t bytes = e.row_bytes(rows, wt);
    RowReader r{p, p + bytes};
    uint32_t lat_max = 0, lng_max = 0, name_max = 0, used = 0;
    bool lat_at_base = false, lng_at_base = false, on_grid = true;
    for (size_t k = 0; k < rows; k++) {
        const uint32_t dl = r.take(e.wl), dg = r.take(e.wg), rank = r.take(wt), nm = r.take(e.wn);
        if (uint64_t(e.lat_base) + dl > UINT32_MAX || uint64_t(e.lng_base) + dg > UINT32_MAX) malformed("a row's key past 32 bits");
        if (rank >= types) malformed(name + " has a type rank past its mask");
        const uint32_t type = field_of_rank(mask, rank);
        used |= 1u << type;
        lat_max = std::max(lat_max, dl);
        lng_max = std::max(lng_max, dg);
        name_max = std::max(name_max, nm);
        lat_at_base |= dl == 0;
        lng_at_base |= dg == 0;
        const uint32_t lu = e.lat_base + dl, gu = e.lng_base + dg;
        float lat, lng;
        if (e.k) {
            if (lu > grid_max(LAT_OFFSET, e.k) || gu > grid_max(LNG_OFFSET, e.k)) malformed(name + " has a coordinate off the globe");
            lat = grid_coord(lu, LAT_OFFSET, e.k);
            lng = grid_coord(gu, LNG_OFFSET, e.k);
        } else {
            lat = float_of(from_order_key(lu));
            lng = float_of(from_order_key(gu));
            uint32_t unused;
            on_grid = on_grid && grid_units(lat, LAT_OFFSET, unused) && grid_units(lng, LNG_OFFSET, unused);
        }
        LogicalPlace pl;
        pl.node = visible_node(lat, lng, type, nm);
        pl.cell_key = key(uint32_t(b * BLOCK_ROWS + k));
        if (pl.node.name_id == NO_DATA) malformed("a node without a name");
        if ((type & PROMOTED_BIT) && !place_node_promotable(place_node_rank(pl.node.place_type)))
            malformed(name + " promotes a node of rank " + std::to_string(place_node_rank(pl.node.place_type)));
        put(pl);
    }
    if (!lat_at_base || !lng_at_base || width_of(lat_max) != e.wl || width_of(lng_max) != e.wg || width_of(name_max) != e.wn ||
        used != mask || (!e.k && on_grid))
        malformed(name + " is not the encoder's");
    const uint64_t bits = uint64_t(rows) * e.row_bits(wt);
    if (bits % 8 && (p[bytes - 1] >> (bits % 8))) malformed(name + " has bits set past its last row");
}

// The logical stream of the three files (whole, in memory), node by node to
// put(const LogicalPlace&). Refuses files the encoder would not write.
template <class Put>
void decode(const uint8_t* cells, size_t cells_size, const uint8_t* nodes, size_t nodes_size, const uint8_t* hidden,
            size_t hidden_size, Put put) {
    const Footer f = read_footer(nodes + nodes_size - std::min(nodes_size, FOOTER_BYTES), nodes_size);
    if (cells_size < CELLS_FOOTER_BYTES) malformed("place_cells.bin is shorter than its footer");
    CellsFooter cf = read_cells_footer(cells + cells_size - CELLS_FOOTER_BYTES, cells_size);
    check_keys(cf, cells + cf.keys_footer_at());
    if (cf.rows != f.rows) malformed("place_cells.bin and place_nodes.bin disagree on the visible rows");
    const HiddenFooter hf = read_hidden_footer(hidden + hidden_size - std::min(hidden_size, HIDDEN_FOOTER_BYTES), hidden_size);
    ByteSource kb{cells, cf.keys.dir_at}, kd{cells + cf.keys.dir_at, cf.keys_footer_at() - cf.keys.dir_at},
        cn{cells + cf.counts_at, cf.samples_at - cf.counts_at}, sm{cells + cf.samples_at, cf.footer_at - cf.samples_at};
    CellsDecoder<ByteSource> cursor(cf, kb, kd, cn, sm);
    uint64_t at = 0;
    for (size_t b = 0; b < f.blocks; b++) {
        const BlockEntry e = read_entry(nodes + f.table_at + b * TABLE_ENTRY_BYTES);
        const size_t rows = f.rows_of(b);
        if (e.offset != at) malformed("block " + std::to_string(b) + " is not where the blocks before it end");
        if (at + MASK_BYTES > f.table_at) malformed("block " + std::to_string(b) + " runs into the block table");
        const uint32_t mask = get32(nodes + at);
        const size_t bytes = MASK_BYTES + (mask ? e.row_bytes(rows, rank_width(mask)) : 0);
        if (at + bytes > f.table_at) malformed("block " + std::to_string(b) + " runs into the block table");
        decode_block(b, e, rows, mask, nodes + at + MASK_BYTES, [&](uint32_t row) { return cursor.key_of(row); }, put);
        at += bytes;
    }
    if (at != f.table_at) malformed("place_nodes.bin has bytes between its blocks and its table");
    cursor.finish();
    ByteSource hr{hidden, hf.names_at}, hn{hidden + hf.names_at, hf.footer_at - hf.names_at};
    HiddenDecoder<ByteSource> h(hf, hr, hn);
    while (!h.done()) put(h.next());
    h.finish();
}

// place_hidden.bin's nodes alone (whole, in memory), as decode gives them.
inline std::vector<LogicalPlace> decode_hidden(const uint8_t* hidden, size_t size) {
    const HiddenFooter hf = read_hidden_footer(hidden + size - std::min(size, HIDDEN_FOOTER_BYTES), size);
    ByteSource hr{hidden, hf.names_at}, hn{hidden + hf.names_at, hf.footer_at - hf.names_at};
    HiddenDecoder<ByteSource> h(hf, hr, hn);
    std::vector<LogicalPlace> out;
    while (!h.done()) out.push_back(h.next());
    h.finish();
    return out;
}

}  // namespace place_files
