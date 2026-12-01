#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace tag_bundles { class Store; }

namespace search_importance {

class Raster {
public:
    void load(const std::string& path);
    bool empty() const { return tiles_.empty(); }
    uint16_t sample(double lat, double lon) const;

private:
    struct Tile {
        double lat, lon;
        size_t order;
        std::vector<uint16_t> cells;
    };
    double lon_ = 0, lat_ = 0, dx_ = 0, dy_ = 0;
    int width_ = 0, height_ = 0;
    std::unordered_map<uint64_t, Tile> tiles_;
};

struct Admin {
    uint32_t shipped = 0;
    uint32_t raster = 0;
};

class Data {
public:
    Raster raster;
    void load_wiki(const std::string& path, const tag_bundles::Store& tags, unsigned threads);
    bool has_wiki() const { return !wiki_.empty(); }
    uint32_t wiki(uint64_t id) const;
    bool capital(uint64_t id) const;
    Admin admin(uint64_t id) const;
    void add_admin(uint64_t id, Admin value);

private:
    std::vector<std::pair<uint64_t, uint32_t>> wiki_;
    std::vector<std::pair<uint64_t, Admin>> admins_;
    std::vector<uint64_t> capitals_;
};

// Throws unless the file at path opens and starts with the table's header,
// so a bad --wikimedia-importance fails the build before the PBF passes.
void check_wiki_file(const std::string& path);
uint32_t packed_raster(unsigned rank, uint16_t sample);
uint8_t poi_rank(std::string_view key, std::string_view value, bool area, bool capital);
Admin linked(uint32_t own_wiki, unsigned own_rank, uint16_t own_raster,
             uint32_t linked_wiki, unsigned linked_rank, uint16_t linked_raster);

}  // namespace search_importance
