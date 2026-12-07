// cell_pairs_dict IN OUT [SKIP_LOG2]: PROTOTYPE (plan C14, boundaries-7). Rewrites the admin
// index IN_cells.bin + IN_entries.bin (cell_pairs ADMIN) with parent dictionaries
// (cell_pairs ADMIN_DICT, skip interval 2^SKIP_LOG2, default DICT_SKIP_DEFAULT) into
// OUT_cells.bin + OUT_entries.bin, the same lists cell for cell, and prints one line of sizes
// and dictionary counts. Header only: g++ -O2 -std=c++20 -I geocoder/builder/src.
#include <cstdio>
#include <fstream>
#include <iostream>
#include <iterator>
#include <string>
#include <vector>

#include "cell_pairs.h"

namespace {

struct Bytes {
    std::vector<char> b;
    uint64_t size() const { return b.size(); }
    const char* at(uint64_t off, size_t) const { return b.data() + off; }
};

Bytes slurp(const std::string& path) {
    std::ifstream f(path, std::ios::binary);
    if (!f) throw std::runtime_error("cannot open " + path);
    return Bytes{std::vector<char>(std::istreambuf_iterator<char>(f), {})};
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 3 || argc > 4) {
        std::cerr << "usage: cell_pairs_dict IN_PREFIX OUT_PREFIX [SKIP_LOG2]\n";
        return 2;
    }
    const std::string in = argv[1], out = argv[2];
    const int skip = argc == 4 ? std::stoi(argv[3]) : cell_pairs::DICT_SKIP_DEFAULT;
    Bytes cells = slurp(in + "_cells.bin"), entries = slurp(in + "_entries.bin");
    cell_pairs::Reader reader(cells, entries, cell_pairs::ADMIN);
    std::ofstream cells_file(out + "_cells.bin", std::ios::binary), entries_file(out + "_entries.bin", std::ios::binary);
    cell_pairs::Writer writer(
        cell_pairs::ADMIN_DICT, [&](const char* p, size_t n) { cells_file.write(p, static_cast<std::streamsize>(n)); },
        [&](const char* p, size_t n) { entries_file.write(p, static_cast<std::streamsize>(n)); });
    writer.set_dict_skip(skip);
    uint64_t cell = 0, ids_total = 0, parents = 0, dict_total = 0, dict_max = 0, last_parent = ~uint64_t(0);
    std::vector<uint32_t> ids, dict;
    auto end_parent = [&] {
        std::sort(dict.begin(), dict.end());
        dict.erase(std::unique(dict.begin(), dict.end()), dict.end());
        dict_total += dict.size();
        dict_max = std::max<uint64_t>(dict_max, dict.size());
        dict.clear();
    };
    while (reader.next(cell, ids)) {
        const uint64_t parent = cell_pairs::number_of(cell, reader.level()) >> (2 * cell_pairs::LEAF_LEVELS);
        if (parent != last_parent) {
            if (last_parent != ~uint64_t(0)) end_parent();
            last_parent = parent;
            parents++;
        }
        for (uint32_t id : ids) dict.push_back(id & cell_pairs::BARE);
        ids_total += ids.size();
        writer.add(cell, ids.data(), ids.size());
    }
    if (parents) end_parent();
    writer.finish();
    cells_file.flush();
    entries_file.flush();
    if (!cells_file || !entries_file) throw std::runtime_error("failed to write " + out);
    std::printf(
        "rows=%llu ids=%llu parents=%llu dict_entries=%llu dict_max=%llu skip_log2=%d cells_in=%llu entries_in=%llu "
        "cells_out=%llu entries_out=%llu saved=%lld\n",
        (unsigned long long)writer.rows(), (unsigned long long)ids_total, (unsigned long long)parents,
        (unsigned long long)dict_total, (unsigned long long)dict_max, skip, (unsigned long long)cells.size(),
        (unsigned long long)entries.size(), (unsigned long long)writer.cells_bytes(),
        (unsigned long long)writer.entries_bytes(),
        (long long)(cells.size() + entries.size()) - (long long)(writer.cells_bytes() + writer.entries_bytes()));
    return 0;
}
