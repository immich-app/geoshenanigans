#include "search_chains.h"
#include "scratch_dir.h"
#include "types.h"

#include <array>
#include <stdexcept>

namespace fs = std::filesystem;

extern "C" bool geocoder_write_chains(const char* set, const char* poi, const char* out, const char* own_set,
                                      const char* own_out, const char* const* tiers, size_t tier_count, bool split,
                                      size_t threads, unsigned street_level, unsigned admin_level);

void write_search_chains(const fs::path& region, bool multi_output, unsigned threads,
                         unsigned street_level, unsigned admin_level, bool everything, bool every_selection) {
    constexpr std::array<const char*, 4> tiers{"none", "major", "notable", "all"};
    const char* extra = "everything";
    const char* shipped = CORE_SHIPPED_CHAIN_TIER;
    const auto poi = region / "poi";
    // own: another mode dir's place rows on the same boundaries, and where their chains go.
    auto write = [&](const fs::path& set, const fs::path& out, const char* const* names, size_t count,
                     const fs::path* own_set = nullptr, const fs::path* own_out = nullptr) {
        if (!geocoder_write_chains(set.c_str(), poi.c_str(), out.c_str(), own_set ? own_set->c_str() : nullptr,
                                   own_out ? own_out->c_str() : nullptr, names, count, multi_output, threads,
                                   street_level, admin_level))
            throw std::runtime_error("Cannot write search chains for " + out.string());
    };
    if (!multi_output) {
        write(region, region, tiers.data(), tiers.size());
        if (everything) write(region, poi / extra, &extra, 1);
        return;
    }

    const auto chains = region / "chains";
    for (const char* quality : {"simplified", "exact"}) {
        // A client's flat index joins the mode's cells and place rows to the selected arcs. The
        // full and no-addresses dirs hold the same place rows and the admin dir fewer: one set
        // of the admin dir's files as the full dir holds them, and one of the admin dir's own.
        ScratchDir set("search-chains"), own("search-chains-admin");
        auto link = [](const ScratchDir& dir, const fs::path& file) {
            fs::create_symlink(fs::absolute(file), fs::path(dir.path()) / file.filename());
        };
        for (const auto& file : fs::directory_iterator(region / "admin")) {
            if (!file.is_regular_file()) continue;
            const auto full = region / "full" / file.path().filename();
            link(set, fs::is_regular_file(full) ? full : file.path());
            link(own, file.path());
        }
        for (const auto& file : fs::directory_iterator(region / "quality" / quality)) {
            if (!file.is_regular_file()) continue;
            link(set, file.path());
            link(own, file.path());
        }
        const fs::path own_set = own.path(), own_out = chains / (std::string(ADMIN_CHAINS_PREFIX) + quality);
        // The dictionary is the union of the tiers' tuples, and every tier's POIs are poi/all's, so
        // poi/all's columns come out the same written alone; the admin dir's places are among the
        // full dir's, so their chains share that dictionary.
        if (every_selection) write(set.path(), chains / quality, tiers.data(), tiers.size(), &own_set, &own_out);
        else write(set.path(), chains / quality, &shipped, 1, &own_set, &own_out);
        if (everything) write(set.path(), chains / quality, &extra, 1);
    }
    if (fs::exists(region / "admin-minimal")) {
        // The two minimal dirs have different slot numbers even for a polygon they both hold.
        if (every_selection) {
            write(region / "admin-minimal", chains / "minimal", tiers.data(), 1);
            write(region / "admin-minimal-poi", chains / "minimal", tiers.data() + 1, tiers.size() - 1);
        }
        if (everything) write(region / "admin-minimal-poi", chains / "minimal", &extra, 1);
    }
}
