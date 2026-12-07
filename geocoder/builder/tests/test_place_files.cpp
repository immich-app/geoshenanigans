// The place files (place_files.h): the encoder's files decode to the logical
// stream it took, one stream has one encoding, and the streams and files the
// format can't hold are refused, a rank past a node's type's and its
// promotion among them.
#include <array>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <random>
#include <sstream>
#include <string>
#include <vector>

#include "place_files.h"
#include "test_framework.h"
#include "types.h"

using place_files::LogicalPlace;

namespace {

using place_files::Files;

using place_files::encode;

std::vector<LogicalPlace> decode(const Files& f) {
    std::vector<LogicalPlace> out;
    place_files::decode(f.cells.data(), f.cells.size(), f.nodes.data(), f.nodes.size(), f.hidden.data(), f.hidden.size(),
                        [&](const LogicalPlace& p) { out.push_back(p); });
    return out;
}

bool same(const std::vector<LogicalPlace>& a, const std::vector<LogicalPlace>& b) {
    return a.size() == b.size() && (a.empty() || std::memcmp(a.data(), b.data(), a.size() * sizeof(LogicalPlace)) == 0);
}

// The key of the k-th level 10 cell: k, then a one and eight zero bits.
uint32_t key10(uint32_t k) { return k << 9 | 0x100; }

// A visible node of its type's rank, two more where `promoted`.
LogicalPlace visible(float lat, float lng, uint32_t name, uint8_t type, uint32_t key, bool promoted = false) {
    LogicalPlace p;
    p.node = PlaceNode{};
    p.node.lat = lat;
    p.node.lng = lng;
    p.node.name_id = name;
    p.node.place_type = type;
    p.node.rank_address = static_cast<uint8_t>(place_node_rank(type) + (promoted ? PLACE_NODE_PROMOTION : 0));
    p.cell_key = key;
    return p;
}

LogicalPlace hidden(float lat, float lng, uint32_t name, uint8_t type, uint32_t parent) {
    LogicalPlace p = visible(lat, lng, name, type, NO_DATA);
    p.node._pad1 = PLACE_FLAG_HIDDEN | (parent == NO_DATA ? 0 : PLACE_FLAG_LABEL_OF);
    p.node.rank_address = 0;
    p.node.parent_poly_id = parent;
    return p;
}

// n visible nodes in cells of ascending keys (several to a cell, some cells
// far apart), names of every width, then n / 5 hidden ones, half of them
// labels, most of those taking their name from their polygon (NO_DATA).
std::vector<LogicalPlace> random_stream(std::mt19937_64& rng, size_t n) {
    std::vector<LogicalPlace> rows;
    uint32_t cell = uint32_t(rng() % 1000);
    // Some runs of rows on the place grid (2^-16 degree), whose blocks take its units.
    const bool grid = rng() % 2;
    // One draw a statement: the same stream whatever order a compiler evaluates arguments in.
    for (size_t i = 0; i < n; i++) {
        if (rng() % 4 == 0) {
            const uint64_t reach = rng() % 2 ? 3 : 1000;
            cell += 1 + uint32_t(rng() % reach);
        }
        const uint32_t key = key10(cell);
        float lat = float(int64_t(rng() % 1800001) - 900000) / 10000.0f;
        float lng = float(int64_t(rng() % 3600001) - 1800000) / 10000.0f;
        if (grid && (i / 64) % 3 != 1) {
            lat = float(double(int64_t(rng() % (180u << 16))) / 65536.0 - 90.0);
            lng = float(double(int64_t(rng() % (360u << 16))) / 65536.0 - 180.0);
        }
        const bool zero = rng() % 13 == 0;
        const uint64_t shift = 32 + rng() % 32;
        const uint32_t name = uint32_t(rng() >> shift);
        const uint8_t type = uint8_t(rng() % 8);
        const bool promoted = rng() % 3 == 0 && place_node_promotable(place_node_rank(type));
        rows.push_back(visible(zero ? -0.0f : lat, lng, name, type, key, promoted));
    }
    for (size_t i = 0; i < n / 5; i++) {
        const uint64_t shift = 32 + rng() % 32;
        const uint32_t own = uint32_t(rng() >> shift) % NO_DATA;
        const uint8_t type = uint8_t(rng() % 8);
        const bool label = rng() % 2;
        const uint32_t parent = label ? uint32_t(rng() % 50000) : NO_DATA;
        const bool inherits = label && rng() % 4 != 0;
        rows.push_back(hidden(float(i) * 0.01f, -float(i), inherits ? NO_DATA : own, type, parent));
    }
    return rows;
}

std::string refusal(const std::vector<LogicalPlace>& rows) {
    try {
        encode(rows);
    } catch (const std::runtime_error& e) {
        return e.what();
    }
    return "";
}

}  // namespace

TEST(place_files_decode_to_the_stream_the_encoder_took) {
    std::mt19937_64 rng(20261113);
    for (size_t n : {size_t(0), size_t(1), size_t(63), size_t(64), size_t(65), size_t(128), size_t(129), size_t(3000)}) {
        const std::vector<LogicalPlace> rows = random_stream(rng, n);
        const Files f = encode(rows);
        CHECK(same(decode(f), rows));
        CHECK(encode(decode(f)) == f);
        // The footer counts the visible rows, the table an entry a block of 64.
        const size_t visible = n, blocks = (visible + 63) / 64;
        CHECK_EQ(place_files::get32(f.nodes.data() + f.nodes.size() - 8), uint32_t(visible));
        // place_hidden.bin: its rows, a name each for the nodes that name themselves, the footer.
        size_t named = 0;
        for (const LogicalPlace& p : rows) named += !place_files::is_visible(p.node) && p.node.name_id != NO_DATA;
        const auto hf = place_files::read_hidden_footer(f.hidden.data() + f.hidden.size() - 16, f.hidden.size());
        CHECK_EQ(hf.rows, uint32_t(n / 5));
        CHECK_EQ(hf.names, uint32_t(named));
        CHECK_EQ(f.hidden.size(), (n / 5) * hf.w.row_bytes() + named * place_files::NAME_BYTES + place_files::HIDDEN_FOOTER_BYTES);
        CHECK(f.nodes.size() >= blocks * place_files::TABLE_ENTRY_BYTES + place_files::FOOTER_BYTES);
        CHECK_EQ(place_files::get32(f.cells.data() + f.cells.size() - 16), uint32_t(visible));
    }
}

TEST(cities_blocks_refuse_an_unsnapped_visible_node) {
    place_files::MemoryEncoder enc(place_files::CITIES_GRID_K);
    enc.add(visible(0.1f, 0.2f, 0, 1, key10(0)));
    CHECK(gctest::refusal_of([&] { enc.finish(); }).find("a visible Cities place off its grid") != std::string::npos);
}

// place_cells.bin's sections, as its footer places them.
struct CellSections {
    place_files::CellsFooter f;
    std::vector<uint32_t> keys;  // >> shift
    std::vector<uint8_t> counts, samples;
};
CellSections sections(const std::vector<uint8_t>& cells) {
    CellSections s;
    s.f = place_files::read_cells_footer(cells.data() + cells.size() - place_files::CELLS_FOOTER_BYTES, cells.size());
    place_files::check_keys(s.f, cells.data() + s.f.keys_footer_at());
    offset_index::decode(cells.data(), s.f.counts_at, [&](uint32_t v) { s.keys.push_back(v); });
    s.counts.assign(cells.begin() + std::ptrdiff_t(s.f.counts_at), cells.begin() + std::ptrdiff_t(s.f.samples_at));
    s.samples.assign(cells.begin() + std::ptrdiff_t(s.f.samples_at), cells.begin() + std::ptrdiff_t(s.f.footer_at));
    return s;
}

// A place_cells.bin put together by hand: the keys >> shift as an offset
// index, the counts' bytes and the samples as given, and the footer.
std::vector<uint8_t> cells_file(uint32_t shift, const std::vector<uint32_t>& keys, const std::vector<uint8_t>& counts,
                                const std::vector<uint8_t>& samples, uint32_t rows) {
    std::vector<uint8_t> out = offset_index::encode(keys);
    const uint32_t counts_at = uint32_t(out.size());
    out.insert(out.end(), counts.begin(), counts.end());
    out.insert(out.end(), samples.begin(), samples.end());
    uint8_t f[place_files::CELLS_FOOTER_BYTES] = {};
    place_files::put32(f, uint32_t(keys.size()));
    place_files::put32(f + 4, rows);
    place_files::put32(f + 8, counts_at);
    f[12] = uint8_t(shift);
    std::memcpy(f + 16, "PCL1", 4);
    out.insert(out.end(), f, f + sizeof f);
    return out;
}

std::string decode_refusal(const Files& f) {
    try {
        decode(f);
    } catch (const std::runtime_error& e) {
        return e.what();
    }
    return "";
}

TEST(place_cells_hold_the_keys_shifted_and_each_cells_rows_as_a_gamma_code) {
    // Cells of 2, 1 and 5 rows: keys of level 10 (a one and eight zero bits) shift by 9. The
    // counts' codes, LSB first: 2 = 0 1 0, 1 = 1, 5 = 0 0 1 1 0 (its low bits 01).
    const Files f = encode({visible(1, 1, 0, 0, key10(5)), visible(2, 2, 0, 0, key10(5)), visible(3, 3, 0, 0, key10(9)),
                            visible(4, 4, 0, 0, key10(70)), visible(4, 4, 1, 0, key10(70)), visible(4, 4, 2, 0, key10(70)),
                            visible(4, 4, 3, 0, key10(70)), visible(4, 4, 4, 0, key10(70)), hidden(0, 0, 1, 0, NO_DATA)});
    const CellSections s = sections(f.cells);
    CHECK_EQ(s.f.cells, 3u);
    CHECK_EQ(s.f.rows, 8u);
    CHECK_EQ(s.f.shift, 9u);
    CHECK(s.keys == std::vector<uint32_t>({5, 9, 70}));
    REQUIRE(s.counts.size() == 2);
    CHECK_EQ(int(s.counts[0]), 0b11001010);
    CHECK_EQ(int(s.counts[1]), 0);
    // One sample: cell 0's first row and the bit its count starts at.
    REQUIRE(s.samples.size() == place_files::SAMPLE_BYTES);
    CHECK_EQ(place_files::get32(s.samples.data()), 0u);
    CHECK_EQ(place_files::get32(s.samples.data() + 4), 0u);
    const std::vector<LogicalPlace> rows = decode(f);
    REQUIRE(rows.size() == 9);
    CHECK_EQ(rows[1].cell_key, key10(5));
    CHECK_EQ(rows[2].cell_key, key10(9));
    CHECK_EQ(rows[7].cell_key, key10(70));
    // No visible nodes: the keys' footer, no counts or samples, and the footer.
    const Files none = encode({hidden(0, 0, 1, 0, NO_DATA)});
    CHECK_EQ(none.cells.size(), offset_index::FOOTER_BYTES + place_files::CELLS_FOOTER_BYTES);
}

TEST(place_cells_sample_every_64th_cells_first_row_and_count_bit) {
    // 200 cells of 1, 2, 3, 1, 2, 3, ... rows: samples at cells 0, 64, 128 and 192.
    std::vector<LogicalPlace> rows;
    std::vector<uint32_t> counts;
    for (uint32_t c = 0; c < 200; c++) {
        counts.push_back(1 + c % 3);
        for (uint32_t r = 0; r < 1 + c % 3; r++) rows.push_back(visible(1, 1, r, 0, key10(3 * c + 1)));
    }
    const CellSections s = sections(encode(rows).cells);
    REQUIRE(s.samples.size() == 4 * place_files::SAMPLE_BYTES);
    uint32_t first = 0, bit = 0;
    for (uint32_t c = 0; c < 200; c++) {
        if (c % 64 == 0) {
            CHECK_EQ(place_files::get32(s.samples.data() + c / 64 * 8), first);
            CHECK_EQ(place_files::get32(s.samples.data() + c / 64 * 8 + 4), bit);
        }
        first += counts[c];
        bit += counts[c] == 1 ? 1 : 3;
    }
    CHECK_EQ(s.counts.size(), size_t((bit + 7) / 8));
}

TEST(place_cells_the_encoder_would_not_write_are_refused) {
    const Files good = encode({visible(1, 1, 0, 0, key10(5)), visible(2, 2, 0, 0, key10(5)), visible(3, 3, 0, 0, key10(9))});
    const std::vector<uint8_t> sample = {0, 0, 0, 0, 0, 0, 0, 0};
    auto with_cells = [&](std::vector<uint8_t> cells) {
        Files f = good;
        f.cells = std::move(cells);
        return f;
    };
    // The file the encoder writes, put together by hand: counts 2 and 1 (bits 0,1,0, 1).
    CHECK(with_cells(cells_file(9, {5, 9}, {0b1010}, sample, 3)) == good);
    struct Case {
        std::vector<uint8_t> cells;
        std::string refusal;
    };
    const Case cases[] = {
        {cells_file(9, {5, 5}, {0b1010}, sample, 3), "keys don't ascend"},
        {cells_file(9, {5, 9}, {0b11010}, sample, 3), "bits set past its last count"},
        {cells_file(9, {5, 9}, {0b1010, 0}, sample, 3), "bytes after its last count"},
        {cells_file(9, {5, 9}, {0b0010}, sample, 3), "counts end before its cells"},
        {cells_file(9, {5, 9}, {0b1010}, {0, 0, 0, 0, 1, 0, 0, 0}, 3), "sample of cell 0"},
        {cells_file(9, {5, 9}, {0b1010}, sample, 4), "disagree on the visible rows"},
        {cells_file(9, {5, 1u << 23}, {0b1010}, sample, 3), "key past 32 bits"},
        {cells_file(30, {0, 1}, {0b1010}, sample, 3), "shift is not one a key gives"},
        {cells_file(0, {5, 9}, {0b1010}, sample, 3), "shift is not one a key gives"},
    };
    for (const Case& c : cases) {
        const std::string got = decode_refusal(with_cells(c.cells));
        CHECK(got.find(c.refusal) != std::string::npos);
        if (got.find(c.refusal) == std::string::npos) std::printf("    want %s, got %s\n", c.refusal.c_str(), got.c_str());
    }
}

TEST(place_cells_take_keys_of_one_level_of_a_cell) {
    auto refused = [](const std::vector<LogicalPlace>& rows) {
        try {
            encode(rows);
        } catch (const std::runtime_error& e) {
            return std::string(e.what());
        }
        return std::string();
    };
    CHECK(refused({visible(1, 1, 0, 0, key10(5)), visible(1, 1, 0, 0, 7u << 11 | 0x400)}).find("cell keys of two levels") !=
          std::string::npos);
    CHECK(refused({visible(1, 1, 0, 0, 0)}).find("a cell key of no cell of level 0 to 14") != std::string::npos);
    CHECK(refused({visible(1, 1, 0, 0, 1u << 29)}).find("a cell key of no cell of level 0 to 14") != std::string::npos);
    // Level 0 (a one and 28 zero bits) and level 14 (a one alone) are cells' keys.
    CHECK_EQ(refused({visible(1, 1, 0, 0, 1u << 28), visible(1, 1, 0, 0, 3u << 28)}), std::string());
    CHECK_EQ(refused({visible(1, 1, 0, 0, 1), visible(1, 1, 0, 0, 0xFFFFFFFDu)}), std::string());
}

TEST(a_visible_cell_keyed_as_a_hidden_node_is_refused) {
    // NO_DATA is the key of a hidden node's row; the encoder refuses a visible node with it, so
    // no file may decode to one: with shift 1 the key 0x7FFFFFFF << 1 | 1 would be.
    Files f = encode({visible(1, 1, 0, 0, 5), visible(2, 2, 0, 0, 0xFFFFFFFDu), hidden(0, 0, 1, 0, NO_DATA)});
    CHECK(f.cells == cells_file(1, {2, 0x7FFFFFFE}, {0b11}, {0, 0, 0, 0, 0, 0, 0, 0}, 2));
    f.cells = cells_file(1, {2, 0x7FFFFFFF}, {0b11}, {0, 0, 0, 0, 0, 0, 0, 0}, 2);
    CHECK(decode_refusal(f).find("a visible node without a cell") != std::string::npos);
}

TEST(a_block_of_grid_coordinates_holds_their_units) {
    // Every row on the 2^-16 degree grid: grid exponent 16, keys in units from -90 and -180.
    auto g = [](double units, double offset) { return float(units / 65536.0 - offset); };
    const std::vector<LogicalPlace> rows{visible(g(5898240 + 3, 90), g(11796480 + 7, 180), 1, 1, key10(1)),
                                         visible(g(0, 90), g(23592960, 180), 1, 1, key10(1)),
                                         visible(g(11796480, 90), g(0, 180), 2, 1, key10(2))};
    const Files f = encode(rows);
    const place_files::Footer ft = place_files::read_footer(f.nodes.data() + f.nodes.size() - 8, f.nodes.size());
    const place_files::BlockEntry e = place_files::read_entry(f.nodes.data() + ft.table_at);
    CHECK_EQ(int(e.k), 16);
    CHECK_EQ(e.lat_base, 0u);
    CHECK_EQ(e.lng_base, 0u);
    CHECK_EQ(int(e.wl), 24);  // 180 x 2^16 = 11796480 takes 24 bits
    CHECK_EQ(int(e.wg), 25);
    CHECK(same(decode(f), rows));
    // A row off the grid, or at -0.0, keeps the block on order keys.
    for (const float off : {g(5898240, 90) + 1e-6f, -0.0f, 1e-30f}) {
        std::vector<LogicalPlace> r = rows;
        r[1].node.lat = off;
        const Files o = encode(r);
        const place_files::Footer of = place_files::read_footer(o.nodes.data() + o.nodes.size() - 8, o.nodes.size());
        CHECK_EQ(int(place_files::read_entry(o.nodes.data() + of.table_at).k), 0);
        CHECK(same(decode(o), r));
    }
    // A grid exponent the format doesn't give is refused, and so is a block of order keys whose
    // rows are all on the grid: one row at (-90, -180), its keys the bases.
    Files bad = f;
    bad.nodes[ft.table_at + 15] = 15;
    CHECK(decode_refusal(bad).find("a block table entry out of range") != std::string::npos);
    Files corner = encode({visible(-90.0f, -180.0f, 1, 1, key10(1))});
    const uint64_t at = corner.nodes.size() - 8 - place_files::TABLE_ENTRY_BYTES;
    CHECK_EQ(int(corner.nodes[at + 15]), 16);
    place_files::put32(corner.nodes.data() + at, place_files::order_key(place_files::bits_of(-90.0f)));
    place_files::put32(corner.nodes.data() + at + 4, place_files::order_key(place_files::bits_of(-180.0f)));
    corner.nodes[at + 15] = 0;
    CHECK(decode_refusal(corner).find("block 0 is not the encoder's") != std::string::npos);
    // Every multiple of 2^-16 is an f32: the edges and their neighbours come back.
    for (const double u : {0.0, 1.0, 5898239.0, 5898240.0, 5898241.0, 11796479.0, 11796480.0}) {
        uint32_t units = 0;
        CHECK(place_files::grid_units(g(u, 90), 90, units));
        CHECK_EQ(units, uint32_t(u));
    }
    for (const double u : {0.0, 1.0, 11796480.0, 23592959.0, 23592960.0}) {
        uint32_t units = 0;
        CHECK(place_files::grid_units(g(u, 180), 180, units));
        CHECK_EQ(units, uint32_t(u));
    }
}

TEST(a_blocks_types_are_ranks_among_its_mask) {
    // Types 1, 3 and promoted 2 (field 18): mask bits 1, 3, 18; ranks 0, 1, 2 in 2 bits.
    const Files f = encode({visible(1, 1, 0, 1, key10(1)), visible(1, 1, 0, 3, key10(1)), visible(1, 1, 0, 2, key10(1), true)});
    CHECK_EQ(place_files::get32(f.nodes.data()), (1u << 1) | (1u << 3) | (1u << 18));
    // Rows of no coordinate or name bits: their ranks alone, 2 bits each.
    CHECK_EQ(int(f.nodes[4]), 0b100100);
    // One type: no rank bits.
    const Files one = encode({visible(1, 1, 5, 1, key10(1)), visible(1, 1, 6, 1, key10(1))});
    const place_files::Footer ft = place_files::read_footer(one.nodes.data() + one.nodes.size() - 8, one.nodes.size());
    CHECK_EQ(ft.table_at, uint64_t(4 + 1));  // the mask, then two names of 3 bits
    // A mask bit no row takes, and a rank past the mask, are refused.
    Files bad = f;
    bad.nodes[1] |= 0x80;
    CHECK(decode_refusal(bad).find("is not the encoder's") != std::string::npos);
    Files past = one;
    past.nodes[0] = 0;
    CHECK(decode_refusal(past).find("holds no type") != std::string::npos);
    // Every type of the 5-bit fields in one block (32 fields, 5 rank bits): the ones a node can
    // be, all of them promotable or not.
    std::vector<LogicalPlace> all;
    for (uint8_t t = 0; t < 16; t++) {
        all.push_back(visible(1, 1, t, t, key10(1)));
        if (place_node_promotable(place_node_rank(t))) all.push_back(visible(1, 1, t, t, key10(1), true));
    }
    const Files many = encode(all);
    CHECK(same(decode(many), all));
}

TEST(the_encoder_refuses_a_stream_the_files_cant_hold) {
    const LogicalPlace v = visible(1, 1, 3, 1, 10), h = hidden(1, 1, 3, 1, NO_DATA);
    auto with = [](LogicalPlace p, auto edit) {
        edit(p);
        return p;
    };
    struct Case {
        std::vector<LogicalPlace> rows;
        std::string refusal;
    };
    const Case cases[] = {
        {{h, v}, "a visible node after a hidden one"},
        {{visible(1, 1, 3, 1, 11), v}, "visible nodes out of cell order"},
        {{with(v, [](LogicalPlace& p) { p.cell_key = NO_DATA; })}, "a visible node without a cell"},
        {{with(h, [](LogicalPlace& p) { p.cell_key = 4; })}, "a hidden node with a cell"},
        {{with(v, [](LogicalPlace& p) { p.node.name_id = NO_DATA; })}, "a node without a name"},
        {{with(v, [](LogicalPlace& p) { p.node.place_type = 16; })}, "a place type past 4 bits"},
        {{with(v, [](LogicalPlace& p) { p.node._pad2 = 1; })}, "a node with its reserved bytes set"},
        {{with(v, [](LogicalPlace& p) { p.node.rank_address = 0; })}, "a node of rank 0, neither its type's nor a promoted one"},
        {{with(v, [](LogicalPlace& p) { p.node.rank_address = 17; })}, "a node of rank 17"},
        // A neighbourhood (24) is no rank a relation promotes.
        {{visible(1, 1, 3, 5, 10, true)}, "a node promoted from rank 24"},
        {{with(h, [](LogicalPlace& p) { p.node.rank_address = 16; })}, "a hidden node with a rank"},
        {{with(h, [](LogicalPlace& p) { p.node._pad1 |= PLACE_FLAG_LABEL_OF; })}, "a hidden node's parent without its label"},
        {{with(h, [](LogicalPlace& p) { p.node.parent_poly_id = 3; })}, "a hidden node's parent without its label"},
        {{with(h, [](LogicalPlace& p) { p.node.name_id = NO_DATA; })}, "a hidden node without a name that labels no polygon"},
        {{with(h, [](LogicalPlace& p) { p.node._pad1 = PLACE_FLAG_HIDDEN | 0x10; })}, "a node neither visible nor hidden"},
        {{with(h, [](LogicalPlace& p) { p.node._pad1 = PLACE_FLAG_LABEL_OF; p.node.parent_poly_id = 2; })},
         "a node neither visible nor hidden"},
    };
    for (const Case& c : cases) {
        const std::string got = refusal(c.rows);
        CHECK(got.find(c.refusal) != std::string::npos);
        if (got.find(c.refusal) == std::string::npos) std::printf("    want %s, got %s\n", c.refusal.c_str(), got.c_str());
    }
    CHECK_EQ(refusal({v, h}), std::string());
    CHECK_EQ(refusal({visible(1, 1, 3, 1, 10, true), visible(1, 1, 3, 6, 10, true)}), std::string());
    // A label may take its name from its polygon.
    CHECK_EQ(refusal({v, hidden(1, 1, NO_DATA, 1, 7)}), std::string());
}

TEST(a_visible_rows_top_type_bit_promotes_the_node_by_2) {
    // One row a block: its mask holds its type field's bit. A town (16) with the top bit (field
    // 17) reads as 18; a neighbourhood (24, field 21), which nothing promotes, is refused.
    Files town = encode({visible(1, 1, 3, 1, key10(1))});
    CHECK_EQ(place_files::get32(town.nodes.data()), 1u << 1);
    place_files::put32(town.nodes.data(), 1u << 17);
    const std::vector<LogicalPlace> rows = decode(town);
    REQUIRE(rows.size() == 1);
    CHECK_EQ(rows[0].node.place_type, uint8_t(1));
    CHECK_EQ(rows[0].node.rank_address, uint8_t(18));
    CHECK(encode(rows) == town);
    Files neighbourhood = encode({visible(1, 1, 3, 5, key10(1))});
    place_files::put32(neighbourhood.nodes.data(), 1u << 21);
    CHECK(decode_refusal(neighbourhood).find("promotes a node of rank 24") != std::string::npos);
}

// Every file a byte changed in, or cut short, either is refused or decodes
// to a stream whose encoding it is: no stream has two encodings.
TEST(a_logical_stream_has_one_encoding) {
    std::mt19937_64 rng(77);
    const Files f = encode(random_stream(rng, 300));
    size_t refused = 0, decoded = 0;
    for (int t = 0; t < 4000; t++) {
        Files g = f;
        std::vector<uint8_t>& file = t % 3 == 0 ? g.cells : t % 3 == 1 ? g.nodes : g.hidden;
        if (file.empty()) continue;
        if (t % 50 == 0) {
            file.resize(rng() % file.size());
        } else {
            const size_t at = rng() % file.size();
            file[at] ^= uint8_t(1u << (rng() % 8));
        }
        // Only the decoder may refuse: a stream it hands back that the
        // encoder then refuses fails the test.
        std::vector<LogicalPlace> rows;
        try {
            rows = decode(g);
        } catch (const std::runtime_error&) {
            refused++;
            continue;
        }
        decoded++;
        CHECK(encode(rows) == g);
    }
    CHECK(refused > 0 && decoded > 0);
}

TEST(place_files_are_the_shared_vectors_byte_for_byte) {
    // geocoder/testdata/place_files.tsv, which the server's reader and test encoder read too.
    std::ifstream in(std::string(GEOCODER_TESTDATA_DIR) + "/place_files.tsv");
    REQUIRE(in.good());
    auto bytes = [](const std::string& hex) {
        std::vector<uint8_t> out;
        for (size_t i = 0; i + 1 < hex.size(); i += 2) out.push_back(uint8_t(std::stoi(hex.substr(i, 2), nullptr, 16)));
        return out;
    };
    size_t cases = 0;
    bool header = true;
    for (std::string line; std::getline(in, line);) {
        if (line.empty() || line[0] == '#') continue;
        if (header) {
            header = false;
            continue;
        }
        std::vector<std::string> field;
        size_t a = 0;
        for (size_t b; (b = line.find('\t', a)) != std::string::npos; a = b + 1) field.push_back(line.substr(a, b - a));
        field.push_back(line.substr(a));
        REQUIRE(field.size() == 5);
        std::vector<LogicalPlace> rows;
        std::stringstream rs(field[1]);
        for (std::string r; std::getline(rs, r, ';');) {
            unsigned lat, lng, name, type, flags, parent, key, rank;
            REQUIRE(std::sscanf(r.c_str(), "%x,%x,%u,%u,%u,%u,%u,%u", &lat, &lng, &name, &type, &flags, &parent, &key,
                                &rank) == 8);
            LogicalPlace p;
            p.node = PlaceNode{};
            p.node.lat = place_files::float_of(lat);
            p.node.lng = place_files::float_of(lng);
            p.node.name_id = name;
            p.node.place_type = uint8_t(type);
            p.node._pad1 = uint8_t(flags);
            p.node.rank_address = uint8_t(rank);
            p.node.parent_poly_id = parent;
            p.cell_key = key;
            rows.push_back(p);
        }
        const Files want{bytes(field[2]), bytes(field[3]), bytes(field[4])};
        CHECK(encode(rows) == want);
        CHECK(same(decode(want), rows));
        cases++;
    }
    CHECK(cases >= 9);
}

TEST(place_files_preserve_four_type_bits_in_visible_hidden_and_label_rows) {
    const std::vector<LogicalPlace> rows{visible(1, 2, 0, 8, key10(10)), hidden(1, 2, 1, 9, NO_DATA),
                                          hidden(1, 2, NO_DATA - 1, 11, 7)};
    const Files files = encode(rows);
    CHECK(std::string(files.nodes.end() - 4, files.nodes.end()) == "PNL6");
    CHECK(std::string(files.cells.end() - 4, files.cells.end()) == "PCL1");
    CHECK(std::string(files.hidden.end() - 4, files.hidden.end()) == "PHD1");
    CHECK(same(decode(files), rows));
}

namespace {

// place_hidden.bin put together by hand: rows of (lat, lng, parent + 1, type) at widths wp and wt,
// the names (row, name) and a footer of `rows` rows (the rows' count unless given).
std::vector<uint8_t> hidden_file(uint32_t wp, uint32_t wt, const std::vector<std::array<uint32_t, 4>>& rows,
                                 const std::vector<std::pair<uint32_t, uint32_t>>& names, int64_t count = -1) {
    std::vector<uint8_t> f;
    auto put = [&](uint32_t v) {
        uint8_t b[4];
        place_files::put32(b, v);
        f.insert(f.end(), b, b + 4);
    };
    const size_t hb = (wp + wt + 7) / 8;
    for (const auto& r : rows) {
        put(r[0]);
        put(r[1]);
        const uint64_t v = uint64_t(r[2]) | uint64_t(r[3]) << wp;
        for (size_t k = 0; k < hb; k++) f.push_back(uint8_t(v >> (8 * k)));
    }
    for (const auto& [row, name] : names) {
        put(row);
        put(name);
    }
    put(count < 0 ? uint32_t(rows.size()) : uint32_t(count));
    put(uint32_t(names.size()));
    f.push_back(uint8_t(wp));
    f.push_back(uint8_t(wt));
    f.push_back(0);
    f.push_back(0);
    f.insert(f.end(), {'P', 'H', 'D', '1'});
    return f;
}

std::string hidden_refusal(const std::vector<uint8_t>& f) {
    try {
        place_files::decode_hidden(f.data(), f.size());
    } catch (const std::runtime_error& e) {
        return e.what();
    }
    return "";
}

}  // namespace

TEST(place_hidden_holds_parents_and_types_at_their_widths_and_only_the_names_a_polygon_doesnt_give) {
    // A label of polygon 5 named as it (NO_DATA), one of polygon 2 named 9, a node that labels
    // none named 4: parent + 1 up to 6 (3 bits), types up to 3 (2 bits), one byte a row's fields.
    const std::vector<LogicalPlace> rows{visible(1, 1, 1, 0, key10(1)), hidden(1.5f, 2.5f, NO_DATA, 3, 5), hidden(3, 4, 9, 1, 2),
                                          hidden(5, 6, 4, 2, NO_DATA)};
    const Files f = encode(rows);
    const auto want = hidden_file(3, 2, {{place_files::bits_of(1.5f), place_files::bits_of(2.5f), 6, 3},
                                         {place_files::bits_of(3.f), place_files::bits_of(4.f), 3, 1},
                                         {place_files::bits_of(5.f), place_files::bits_of(6.f), 0, 2}},
                                  {{1, 9}, {2, 4}});
    CHECK(f.hidden == want);
    CHECK(same(decode(f), rows));
    // No hidden nodes: a footer alone.
    const Files none = encode({visible(1, 1, 1, 0, key10(1))});
    CHECK(none.hidden == hidden_file(0, 0, {}, {}));
    CHECK(place_files::decode_hidden(none.hidden.data(), none.hidden.size()).empty());
}

TEST(place_hidden_files_the_encoder_would_not_write_are_refused) {
    const uint32_t a = place_files::bits_of(1.f), b = place_files::bits_of(2.f);
    CHECK_EQ(hidden_refusal(hidden_file(3, 2, {{a, b, 6, 3}, {a, b, 0, 2}}, {{1, 4}})), std::string());
    struct Case {
        std::vector<uint8_t> file;
        std::string refusal;
    };
    std::vector<uint8_t> bad_magic = hidden_file(0, 0, {}, {});
    bad_magic.back() = '2';
    std::vector<uint8_t> fill = hidden_file(3, 2, {{a, b, 6, 3}}, {});
    fill[8] |= 0x80;
    const Case cases[] = {
        {{1, 2, 3}, "shorter than its footer"},
        {bad_magic, "has no PHD1"},
        // A parent's width past its largest, and a type's.
        {hidden_file(4, 2, {{a, b, 6, 3}}, {}), "widths are not its nodes' largest"},
        {hidden_file(3, 3, {{a, b, 6, 3}}, {}), "widths are not its nodes' largest"},
        {hidden_file(3, 5, {{a, b, 6, 3}}, {}), "widths past"},
        {fill, "bits set past its fields"},
        // A node that labels no polygon without a name, names out of order or past the rows, a
        // name of NO_DATA.
        {hidden_file(3, 2, {{a, b, 6, 3}, {a, b, 0, 2}}, {}), "labels no polygon and has no name"},
        {hidden_file(3, 2, {{a, b, 6, 3}, {a, b, 6, 2}}, {{1, 4}, {0, 4}}), "out of row order"},
        {hidden_file(3, 2, {{a, b, 6, 3}}, {{0, 4}, {0, 5}}), "names more nodes than it holds"},
        {hidden_file(3, 2, {{a, b, 6, 3}, {a, b, 6, 2}}, {{0, 4}, {2, 5}}), "names a row past its last"},
        {hidden_file(3, 2, {{a, b, 0, 3}}, {{0, NO_DATA}}), "names a node NO_DATA"},
        // A footer whose rows don't fit the bytes.
        {hidden_file(3, 2, {{a, b, 6, 3}}, {}, 2), "not its rows, names and footer"},
    };
    for (const Case& c : cases) {
        const std::string got = hidden_refusal(c.file);
        CHECK(got.find(c.refusal) != std::string::npos);
        if (got.find(c.refusal) == std::string::npos) std::printf("    want %s, got %s\n", c.refusal.c_str(), got.c_str());
    }
}
