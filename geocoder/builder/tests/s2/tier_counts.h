#pragma once

#include <fstream>
#include <map>
#include <string>

#include "test_framework.h"

namespace gctest {

inline std::map<std::string, std::map<std::string, size_t>> tier_counts(
    const std::string& dir, const std::string& region = "planet") {
    std::ifstream input(dir + "/" + region + "/tier-counts.tsv");
    REQUIRE(input.is_open());
    std::map<std::string, std::map<std::string, size_t>> counts;
    std::string axis, tier;
    size_t count;
    while (input >> axis >> tier >> count) counts[axis][tier] = count;
    REQUIRE(input.eof());
    return counts;
}

}  // namespace gctest
