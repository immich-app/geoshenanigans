#pragma once

#include <filesystem>

// every_selection writes the chains of every boundary tier and POI tier, as a build with host data
// keeps them; otherwise only those of the selections that build the immich-profile core. Beside each
// boundary tier's chains (the full and no-addresses dirs' place rows) go the admin dir's
// (ADMIN_CHAINS_PREFIX).
void write_search_chains(const std::filesystem::path& region, bool multi_output, unsigned threads,
                         unsigned street_level, unsigned admin_level, bool everything, bool every_selection);
