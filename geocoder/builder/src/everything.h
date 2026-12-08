#pragma once

#include "parsed_data.h"
#include "scratch_dir.h"
#include "string_dict.h"

// Geometry and tag extraction finish before the ordinary build needs the planet
// node index. Only the records return for the parent links and final layout.
struct EverythingLayer {
    ScratchDir scratch{"poi-everything"};
    size_t slots = 0, name_strings = 0, tag_strings = 0;
    uint64_t logical_bytes = 0;
    std::vector<PoiRecord> records;
    StringDict street_addresses;
    std::vector<uint64_t> admin_ids;

    size_t extract(const std::vector<std::string> &inputs, const std::string &dir, const std::string &previous, bool host,
                 const std::string &wiki, const search_importance::Raster &raster, unsigned threads);
    void load_records(const std::vector<uint32_t>& streets);
    void write_records(const std::string &dir, std::array<uint32_t, STR_TIER_COUNT + 1> layout,
                       const std::vector<uint64_t> &final_admins);
};
