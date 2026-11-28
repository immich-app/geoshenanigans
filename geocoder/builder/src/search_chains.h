#pragma once

#include <filesystem>

void write_search_chains(const std::filesystem::path& region, bool multi_output, unsigned threads);
