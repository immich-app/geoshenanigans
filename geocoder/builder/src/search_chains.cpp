#include "search_chains.h"
#include "scratch_dir.h"

#include <array>
#include <stdexcept>

namespace fs = std::filesystem;

extern "C" bool geocoder_write_chains(const char* set, const char* poi, const char* out,
                                      const char* const* tiers, size_t tier_count, bool split, size_t threads,
                                      unsigned street_level, unsigned admin_level);

void write_search_chains(const fs::path& region, bool multi_output, unsigned threads,
                         unsigned street_level, unsigned admin_level) {
    constexpr std::array<const char*, 4> tiers{"none", "major", "notable", "all"};
    const auto poi = region / "poi";
    auto write = [&](const fs::path& set, const fs::path& out, size_t first, size_t count) {
        if (!geocoder_write_chains(set.c_str(), poi.c_str(), out.c_str(), tiers.data() + first, count,
                                   multi_output, threads, street_level, admin_level))
            throw std::runtime_error("Cannot write search chains for " + out.string());
    };
    if (!multi_output) {
        write(region, region, 0, tiers.size());
        return;
    }

    const auto chains = region / "chains";
    for (const char* quality : {"simplified", "exact"}) {
        // A client's flat index joins the mode's cells and place rows to the selected arcs.
        ScratchDir set("search-chains");
        for (const auto& dir : {region / "admin", region / "quality" / quality}) {
            for (const auto& file : fs::directory_iterator(dir)) {
                if (file.is_regular_file())
                    fs::create_symlink(fs::absolute(file.path()), fs::path(set.path()) / file.path().filename());
            }
        }
        write(set.path(), chains / quality, 0, tiers.size());
    }
    if (fs::exists(region / "admin-minimal")) {
        // The two minimal dirs have different slot numbers even for a polygon they both hold.
        write(region / "admin-minimal", chains / "minimal", 0, 1);
        write(region / "admin-minimal-poi", chains / "minimal", 1, tiers.size() - 1);
    }
}
