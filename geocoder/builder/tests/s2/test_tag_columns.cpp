// The builder's host tag columns (src/tag_columns.h) through the search
// crate's writer and reader.
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "scratch_dir.h"
#include "tag_columns.h"
#include "test_framework.h"

namespace {

std::string bytes_of(const std::string& path) {
    std::ifstream in(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(in), {}};
}

}  // namespace

TEST(a_host_tag_column_reads_back_every_row_the_builder_gave_it) {
    const ScratchDir dir("tag-columns");
    std::vector<std::string> rows;
    for (size_t i = 0; i < 5000; ++i)
        rows.push_back(i % 7 ? std::string("addr:housenumber\x1f") + std::to_string(i) + "\x1e" "addr:street\x1fMain" : "");
    const auto views = dir.path() + "/views.host", copies = dir.path() + "/copies.host";
    search_files::write_blob(views, rows.size(), [&](size_t i) { return std::string_view(rows[i]); });
    CHECK(search_files::read_blob(views) == rows);
    // A row made for the call lives until the writer has copied it.
    search_files::write_blob(copies, rows.size(), [&](size_t i) { return std::string(rows[i]); });
    CHECK(search_files::read_blob(copies) == rows);
    CHECK(bytes_of(views) == bytes_of(copies));
    size_t raw = 0;
    for (const auto& row : rows) raw += row.size();
    CHECK(bytes_of(views).size() * 2 < raw);
}

TEST(a_host_tag_column_that_cannot_be_written_or_read_says_so) {
    const ScratchDir dir("tag-columns-fail");
    bool threw = false;
    try {
        search_files::write_blob(dir.path() + "/no/such/dir.host", 1, [](size_t) { return std::string_view("a"); });
    } catch (const std::runtime_error&) {
        threw = true;
    }
    CHECK(threw);
    std::string message;
    try {
        search_files::write_blob(dir.path() + "/thrown.host", 100, [](size_t i) {
            if (i == 50) throw std::invalid_argument("row 50");
            return std::string_view("a");
        });
    } catch (const std::invalid_argument& e) {
        message = e.what();
    }
    CHECK(message == "row 50");
    CHECK(search_files::read_blob(dir.path() + "/missing.host").empty());
    std::ofstream(dir.path() + "/plain.host") << "not a column";
    CHECK(search_files::read_blob(dir.path() + "/plain.host").empty());
}
