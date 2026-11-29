#include "everything_tags.h"

namespace tag_bundles {
std::string poi_categories(const std::vector<Pair>& tags, std::string_view key, bool area, bool relation, bool separate) {
    using namespace everything;
    const auto value = get(tags, key);
    if (key.empty() || value.empty()) return {};
    std::string main = std::string(key) + "=" + std::string(value);
    Tags eligible;
    if (separate) eligible.emplace_back(key, value);
    else classify(tags, area ? Geometry::Area : Geometry::Point, relation, &eligible);
    std::vector<std::string> categories;
    for (auto [k, v] : eligible) {
        if ((k == "place" && v == "house") ||
            (k == "building" && one_of(v, {"yes", "house", "residential", "detached", "apartment",
                                           "semi_detached_house", "terrace"}))) continue;
        std::string type(v);
        if (type.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-") != type.npos)
            type = "yes";
        std::replace(type.begin(), type.end(), '-', '_');
        categories.push_back(std::string(k) + "=" + type);
    }
    std::sort(categories.begin(), categories.end());
    categories.erase(std::unique(categories.begin(), categories.end()), categories.end());
    if (categories.size() == 1 && categories.front() == main) return main;
    main += KEY_SEP;
    for (size_t i = 0; i < categories.size(); ++i) {
        if (i) main += PAIR_SEP;
        main += categories[i];
    }
    return main;
}
}
