// gen_place_vectors: writes geocoder/testdata/place_files.tsv, the place files the builder's
// encoder (builder/src/place_files.h) writes for a fixed set of logical streams, which the
// builder's and the server's tests both check (the server's reader and its test encoder,
// place_files.rs, must agree with them byte for byte).
//   g++ -std=c++20 -O1 -I geocoder/builder/src geocoder/testdata/gen_place_vectors.cpp -o gen
//   ./gen > geocoder/testdata/place_files.tsv
#include <cstdio>
#include <random>
#include <string>
#include <vector>

#include "place_files.h"

using place_files::LogicalPlace;

static std::string hex(const std::vector<uint8_t>& b) {
    std::string out;
    char c[3];
    for (uint8_t x : b) {
        snprintf(c, sizeof c, "%02x", x);
        out += c;
    }
    return out;
}

static void row(const char* what, const std::vector<LogicalPlace>& rows) {
    const place_files::Files f = place_files::encode(rows);
    const std::vector<uint8_t>&cells = f.cells, &blocks = f.nodes, &hidden = f.hidden;
    std::string logical;
    for (const LogicalPlace& p : rows) {
        char b[112];
        snprintf(b, sizeof b, "%s%08x,%08x,%u,%u,%u,%u,%u,%u", logical.empty() ? "" : ";", place_files::bits_of(p.node.lat),
                 place_files::bits_of(p.node.lng), p.node.name_id, unsigned(p.node.place_type), unsigned(p.node._pad1),
                 p.node.parent_poly_id, p.cell_key, unsigned(p.node.rank_address));
        logical += b;
    }
    printf("%s\t%s\t%s\t%s\t%s\n", what, logical.c_str(), hex(cells).c_str(), hex(blocks).c_str(), hex(hidden).c_str());
}

// A visible node of its type's rank, two more where `promoted`.
static LogicalPlace visible(float lat, float lng, uint32_t name, uint8_t type, uint32_t key, bool promoted = false) {
    LogicalPlace p;
    p.node = PlaceNode{};
    p.node.lat = lat;
    p.node.lng = lng;
    p.node.name_id = name;
    p.node.place_type = type;
    p.node.rank_address = uint8_t(place_node_rank(type) + (promoted ? PLACE_NODE_PROMOTION : 0));
    p.cell_key = key;
    return p;
}

static LogicalPlace hidden(float lat, float lng, uint32_t name, uint8_t type, uint32_t parent) {
    LogicalPlace p = visible(lat, lng, name, type, NO_DATA);
    p.node._pad1 = PLACE_FLAG_HIDDEN | (parent == NO_DATA ? 0 : PLACE_FLAG_LABEL_OF);
    p.node.rank_address = 0;
    p.node.parent_poly_id = parent;
    return p;
}

int main() {
    printf("# Place files as the builder's encoder writes them (builder/src/place_files.h): what the case\n");
    printf("# covers, the logical rows (lat and lng f32 bits in hex, name_id, place_type, flags,\n");
    printf("# parent_poly_id, cell key, rank_address; ...), and place_cells.bin, place_nodes.bin and\n");
    printf("# place_hidden.bin as hex. The builder's tests encode the rows to the files and decode them\n");
    printf("# back; the server's read the rows from the files and its test encoder (place_files.rs) must\n");
    printf("# write the same files.\n");
    printf("# Regenerate with geocoder/testdata/gen_place_vectors.cpp.\n");
    printf("case\trows\tcells\tnodes\thidden\n");
    row("no nodes", {});
    row("one visible node", {visible(52.37f, 4.89f, 7, 2, 0x47c60100)});
    row("one hidden label", {hidden(52.37f, 4.89f, 7, 0, 12)});
    row("promoted nodes of every promotable type",
        {visible(52.37f, 4.89f, 3, 0, 0x47c60100, true), visible(52.371f, 4.891f, 4, 1, 0x47c60100, true),
         visible(52.372f, 4.892f, 5, 2, 0x47c60100, true), visible(52.373f, 4.893f, 6, 3, 0x47c60100, true),
         visible(52.374f, 4.894f, 7, 4, 0x47c60100, true), visible(52.375f, 4.895f, 8, 6, 0x47c60100, true),
         visible(52.376f, 4.896f, 9, 5, 0x47c60100), visible(52.377f, 4.897f, 10, 11, 0x47c60100, true)});
    row("two cells, a label and a hidden node",
        {visible(52.37f, 4.89f, 3, 1, 0x47c60100), visible(52.38f, 4.90f, 900, 8, 0x47c60100),
         visible(-33.87f, 151.21f, 0, 6, 0x6b120100), hidden(52.37f, 4.89f, (1u << 28) - 1, 11, 5), hidden(0.0f, -0.0f, 1, 4, NO_DATA)});
    row("signed zeros and the edges of the globe",
        {visible(-0.0f, 0.0f, 1, 0, 0x10000000), visible(0.0f, -0.0f, 1, 0, 0x10000000), visible(-90.0f, -180.0f, 2, 3, 0x30000000),
         visible(90.0f, 180.0f, (1u << 31) + 5, 5, 0x50000000), hidden(-90.0f, 180.0f, (1u << 28) - 1, 7, 0xFFFFFFFEu)});
    row("labels named by their polygons beside one named itself and a node that labels none",
        {visible(1.0f, 2.0f, 5, 1, 0x10000000), hidden(1.5f, 2.5f, NO_DATA, 3, 40), hidden(3.0f, 4.0f, NO_DATA, 1, 0),
         hidden(5.0f, 6.0f, 9, 2, 40), hidden(7.0f, 8.0f, NO_DATA - 1, 0, NO_DATA)});
    constexpr float grid_step = 1.0f / (1u << place_files::GRID_K);
    constexpr uint32_t grid_cell = 0x10000000, off_grid_cell = 0x30000000;
    std::vector<LogicalPlace> grid_rows;
    for (uint32_t i = 1; i <= place_files::BLOCK_ROWS; i++) {
        const float coord = float(i) * grid_step;
        grid_rows.push_back(visible(coord, -coord, i, 1, grid_cell));
    }
    grid_rows.push_back(visible(0.1f, 90.0f, place_files::BLOCK_ROWS + 1, 2, off_grid_cell));
    row("rows on the place grid and a block off it", grid_rows);
    std::mt19937_64 rng(20261113);
    for (size_t n : {size_t(63), size_t(64), size_t(65), size_t(200)}) {
        std::vector<LogicalPlace> rows;
        uint32_t key = 0x01000100;
        // One draw a statement, so the vectors don't depend on the order a compiler evaluates
        // arguments in.
        for (size_t i = 0; i < n; i++) {
            if (rng() % 5 == 0) key += (1 + uint32_t(rng() % 1000)) << 9;
            const float lat = float(int64_t(rng() % 1700000) - 850000) / 10000.0f;
            const float lng = float(int64_t(rng() % 3500000) - 1750000) / 10000.0f;
            const uint32_t name = uint32_t(rng() % 4000000);
            const uint32_t shift = uint32_t(rng() % 22);
            const uint8_t type = uint8_t(rng() % 7);
            const bool promoted = rng() % 4 == 0 && place_node_promotable(place_node_rank(type));
            rows.push_back(visible(lat, lng, name >> shift, type, key, promoted));
        }
        for (size_t i = 0; i < n / 7; i++) {
            const uint32_t name = uint32_t(rng() % (1u << 28));
            const uint8_t type = uint8_t(rng() % 7);
            const bool label = rng() % 2;
            const uint32_t parent = label ? uint32_t(rng() % 100000) : NO_DATA;
            const bool inherits = label && rng() % 3 != 0;
            rows.push_back(hidden(float(i), float(i) / 3.0f, inherits ? NO_DATA : name, type, parent));
        }
        row((std::to_string(n) + " visible nodes, " + std::to_string(n / 7) + " hidden").c_str(), rows);
    }
    return 0;
}
