#include "search_chains.h"
#include "scratch_dir.h"

#include <array>
#include <stdexcept>

namespace fs = std::filesystem;

extern "C" bool geocoder_write_chains(const char* set, const char* poi, const char* out,
                                      const char* const* tiers, size_t tier_count, bool split, size_t threads,
                                      unsigned street_level, unsigned admin_level);

void write_search_chains(const fs::path& region, bool multi_output, unsigned threads,
                         unsigned street_level, unsigned admin_level, bool everything) {
    constexpr std::array<const char*, 4> tiers{"none", "major", "notable", "all"};
    const char* extra = "everything";
    const auto poi = region / "poi";
    auto write = [&](const fs::path& set, const fs::path& out, const char* const* names, size_t count) {
        if (!geocoder_write_chains(set.c_str(), poi.c_str(), out.c_str(), names, count,
                                   multi_output, threads, street_level, admin_level))
            throw std::runtime_error("Cannot write search chains for " + out.string());
    };
    if (!multi_output) {
        write(region, region, tiers.data(), tiers.size());
        if (everything) write(region, poi / extra, &extra, 1);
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
        write(set.path(), chains / quality, tiers.data(), tiers.size());
        if (everything) write(set.path(), chains / quality, &extra, 1);
    }
    if (fs::exists(region / "admin-minimal")) {
        // The two minimal dirs have different slot numbers even for a polygon they both hold.
        write(region / "admin-minimal", chains / "minimal", tiers.data(), 1);
        write(region / "admin-minimal-poi", chains / "minimal", tiers.data() + 1, tiers.size() - 1);
        if (everything) write(region / "admin-minimal-poi", chains / "minimal", &extra, 1);
    }
}
