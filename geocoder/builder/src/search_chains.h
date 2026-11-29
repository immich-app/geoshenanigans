#pragma once

#include <filesystem>

void write_search_chains(const std::filesystem::path& region, bool multi_output, unsigned threads,
                         unsigned street_level, unsigned admin_level, bool everything = false);
