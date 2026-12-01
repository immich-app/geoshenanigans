#include "search_importance.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <string_view>
#include <unordered_map>

#include <zlib.h>

#include "tag_bundles.h"
#include "types.h"

namespace search_importance {
namespace {

class Lines {
public:
    explicit Lines(const std::string& path) : path_(path), file_(gzopen(path.c_str(), "rb")) {
        if (!file_) fail("cannot open");
        gzbuffer(file_, IMPORTANCE_READ_BUFFER);
    }
    ~Lines() { gzclose(file_); }
    Lines(const Lines&) = delete;
    Lines& operator=(const Lines&) = delete;

    bool read(std::string& line) {
        line.clear();
        while (gzgets(file_, buffer_.data(), buffer_.size())) {
            line += buffer_.data();
            if (!line.empty() && line.back() == '\n') {
                line.pop_back();
                if (!line.empty() && line.back() == '\r') line.pop_back();
                return true;
            }
        }
        int error;
        const char* message = gzerror(file_, &error);
        if (error != Z_OK && error != Z_STREAM_END) fail(message);
        return !line.empty();
    }

    [[noreturn]] void fail(const std::string& what) const { throw std::runtime_error(path_ + ": " + what); }

private:
    const std::string& path_;
    gzFile file_;
    std::array<char, IMPORTANCE_READ_BUFFER> buffer_;
};

using Fields = std::array<std::string, 5>;

void read_wiki_header(Lines& input) {
    std::string line;
    if (!input.read(line) || line != "language\ttype\ttitle\timportance\twikidata_id")
        input.fail("invalid Wikimedia header");
}

void split_wikimedia_row(Lines& input, std::string& line, Fields& fields) {
    size_t at = 0;
    for (auto& field : fields) {
        field.clear();
        if (at < line.size() && line[at] == '|') {
            ++at;
            for (;;) {
                const size_t quote = line.find('|', at);
                field.append(line, at, quote == line.npos ? quote : quote - at);
                if (quote == line.npos) {
                    if (!input.read(line)) input.fail("unterminated quoted Wikimedia field");
                    field += '\n';
                    at = 0;
                    continue;
                }
                at = quote + 1;
                if (at == line.size() || line[at] != '|') break;
                field += '|';
                ++at;
            }
        } else {
            const size_t end = line.find('\t', at);
            field.assign(line, at, end == line.npos ? end : end - at);
            at = end == line.npos ? line.size() : end;
        }
        if (&field == &fields.back()) {
            if (at != line.size()) input.fail("too many Wikimedia columns");
        } else if (at == line.size() || line[at++] != '\t') {
            input.fail("missing Wikimedia column");
        }
    }
}

std::string_view trim_spaces(std::string_view value) {
    const auto first = value.find_first_not_of(' ');
    if (first == value.npos) return {};
    return value.substr(first, value.find_last_not_of(' ') - first + 1);
}

std::string article_key(std::string_view lang, std::string_view title) {
    std::string key(lang);
    key += ':';
    const auto start = key.size();
    key += title;
    std::replace(key.begin() + start, key.end(), ' ', '_');
    return key;
}

template <class Article, class Item>
uint32_t lookup(std::string_view bundle, Article article, Item item) {
    const auto tags = tag_bundles::pairs_of(bundle);
    auto tag = [&](std::string_view key) -> std::string_view {
        const auto entry = std::lower_bound(tags.begin(), tags.end(), key,
                                           [](const auto& pair, auto name) { return pair.first < name; });
        return entry != tags.end() && entry->first == key ? entry->second : std::string_view{};
    };
    const auto primary = tag("wikipedia");
    const auto colon = primary.find(':');
    if (colon == 2 || colon == 3) {
        std::string language(trim_spaces(primary.substr(0, colon)));
        for (char& ch : language)
            if (ch >= 'A' && ch <= 'Z') ch += 'a' - 'A';
        if (const auto score = article(article_key(language, trim_spaces(primary.substr(colon + 1))))) return score;
    }
    constexpr std::string_view prefix = "wikipedia:";
    auto best = std::end(IMPORTANCE_WIKI_LANGUAGES);
    uint32_t best_score = 0;
    for (const auto& [key, title] : tags) {
        if (key.substr(0, prefix.size()) != prefix) continue;
        const auto language = key.substr(prefix.size());
        const auto next = std::find(std::begin(IMPORTANCE_WIKI_LANGUAGES), best, language);
        if (next == best) continue;
        if (const auto score = article(article_key(language, title))) {
            best_score = score;
            best = next;
        }
    }
    if (best_score) return best_score;
    const auto qid = tag("wikidata");
    return qid.empty() ? 0 : item(std::string(qid));
}

template <class T>
auto find_id(const std::vector<std::pair<uint64_t, T>>& rows, uint64_t id) {
    return std::lower_bound(rows.begin(), rows.end(), tag_bundles::key_of(id),
                            [](const auto& pair, uint64_t key) { return pair.first < key; });
}

uint32_t load_score(const std::string& value, Lines& input) {
    char* end;
    const double number = std::strtod(value.c_str(), &end);
    if (end == value.c_str() || *end || !std::isfinite(number) || number < 0 ||
        number * WIKIMEDIA_IMPORTANCE_SCALE >= IMPORTANCE_WIKI_ZERO)
        input.fail("invalid Wikimedia importance");
    const auto units = static_cast<uint32_t>(std::lround(number * WIKIMEDIA_IMPORTANCE_SCALE));
    return units == 0 ? IMPORTANCE_WIKI_ZERO : units;
}

uint32_t wiki_units(uint32_t wiki) { return wiki == IMPORTANCE_WIKI_ZERO ? 0 : wiki; }

uint32_t rank_units(unsigned rank) {
    return DEFAULT_SEARCH_IMPORTANCE_UNITS - rank * SEARCH_IMPORTANCE_RANK_STEP;
}

uint64_t tile_key(int col, int row) {
    return (uint64_t(uint32_t(col)) << 32) | uint32_t(row);
}

uint8_t nibble(char ch, Lines& input) {
    if (ch >= '0' && ch <= '9') return ch - '0';
    if (ch >= 'A' && ch <= 'F') return ch - 'A' + 10;
    if (ch >= 'a' && ch <= 'f') return ch - 'a' + 10;
    input.fail("invalid raster hex digit");
}

class RasterWkb {
public:
    RasterWkb(const std::string& hex, Lines& input) : input_(input), bytes_(hex.size() / 2) {
        if (hex.size() % 2 || bytes_.size() < RASTER_WKB_HEADER) input_.fail("truncated raster WKB");
        for (size_t i = 0; i < bytes_.size(); ++i)
            bytes_[i] = (nibble(hex[2 * i], input) << 4) | nibble(hex[2 * i + 1], input);
        if (bytes_[0] > 1) input_.fail("invalid raster byte order");
        little_ = bytes_[0] == 1;
        ++pos_;
    }
    template <class T> T number() {
        if (bytes_.size() - pos_ < sizeof(T)) input_.fail("truncated raster WKB");
        using Bits = std::conditional_t<sizeof(T) == sizeof(uint64_t), uint64_t, uint32_t>;
        Bits bits = 0;
        for (size_t i = 0; i < sizeof(T); ++i)
            bits = (bits << 8) | bytes_[pos_ + (little_ ? sizeof(T) - i - 1 : i)];
        pos_ += sizeof(T);
        if constexpr (std::is_floating_point_v<T>) {
            T out;
            std::memcpy(&out, &bits, sizeof(out));
            return out;
        } else {
            return static_cast<T>(bits);
        }
    }
    size_t remaining() const { return bytes_.size() - pos_; }

private:
    Lines& input_;
    std::vector<uint8_t> bytes_;
    size_t pos_ = 0;
    bool little_ = true;
};

}  // namespace

void Data::load_wiki(const std::string& path, const tag_bundles::Store& tags, unsigned threads) {
    const auto& entries = tags.entries();
    for (const auto& [id, bundle] : entries)
        if (std::string_view(bundle).substr(0, sizeof("capital\x1fyes") - 1) == "capital\x1fyes")
            capitals_.push_back(id);
    if (path.empty()) return;
    std::unordered_map<std::string, uint32_t> articles, items;
    for (const auto& entry : entries)
        lookup(entry.bundle, [&](std::string key) { articles.try_emplace(std::move(key)); return 0; },
                       [&](std::string key) { items.try_emplace(std::move(key)); return 0; });

    Lines input(path);
    read_wiki_header(input);
    std::string line, key;
    Fields fields;
    while (input.read(line)) {
        split_wikimedia_row(input, line, fields);
        const auto& [language, type, title, score, id] = fields;
        key = language;
        key += ':';
        key += title;
        const auto article = articles.find(key);
        const auto item = items.find(id);
        const bool new_article = article != articles.end() && !article->second;
        const bool new_item = item != items.end() && !item->second;
        if (!new_article && !new_item) continue;
        const auto units = load_score(score, input);
        // A redirect contributes a title too. Wikidata keeps the first row in the import.
        if (new_article) article->second = units;
        if (new_item) item->second = units;
    }

    const auto& by_article = articles;
    const auto& by_item = items;
    std::vector<uint32_t> scores(entries.size());
    parallel_for(entries.size(), [&](size_t begin, size_t end, unsigned) {
        for (size_t i = begin; i < end; ++i)
            scores[i] = lookup(entries[i].bundle, [&](const std::string& title) { return by_article.at(title); },
                                                 [&](const std::string& id) { return by_item.at(id); });
    }, threads);
    for (size_t i = 0; i < entries.size(); ++i)
        if (scores[i]) wiki_.emplace_back(entries[i].key, scores[i]);
}

void check_wiki_file(const std::string& path) {
    Lines input(path);
    read_wiki_header(input);
}

uint32_t Data::wiki(uint64_t id) const {
    const auto hit = find_id(wiki_, id);
    return hit != wiki_.end() && hit->first == tag_bundles::key_of(id) ? hit->second : 0;
}

bool Data::capital(uint64_t id) const {
    return std::binary_search(capitals_.begin(), capitals_.end(), tag_bundles::key_of(id));
}

Admin Data::admin(uint64_t id) const {
    const auto hit = find_id(admins_, id);
    return hit != admins_.end() && hit->first == tag_bundles::key_of(id) ? hit->second : Admin{wiki(id), 0};
}

void Data::add_admin(uint64_t id, Admin value) {
    if (!value.shipped && !value.raster) return;
    if (!admins_.empty() && id <= admins_.back().first) throw std::logic_error("unordered admin importance");
    admins_.emplace_back(id, value);
}

uint32_t packed_raster(unsigned rank, uint16_t sample) {
    return ((rank + 1) << IMPORTANCE_RASTER_BITS) | sample;
}

uint8_t poi_rank(std::string_view key, std::string_view value, bool area, bool capital) {
    if (!area && (key == "landuse" || key == "highway")) return POI_DEFAULT_SEARCH_RANK;
    for (const auto& rule : POI_IMPORTANCE_RANKS)
        if (rule.key == key && (!*rule.value || rule.value == value)) return rule.rank - capital;
    return POI_DEFAULT_SEARCH_RANK - capital;
}

Admin linked(uint32_t own_wiki, unsigned own_rank, uint16_t own_raster,
             uint32_t linked_wiki, unsigned linked_rank, uint16_t linked_raster) {
    const auto evaluate = [](uint32_t wiki, unsigned rank) { return wiki ? wiki_units(wiki) : rank_units(rank); };
    Admin result;
    result.shipped = evaluate(own_wiki, own_rank) >= evaluate(linked_wiki, linked_rank)
                         ? (own_wiki ? own_wiki : IMPORTANCE_RANK_FLAG | own_rank)
                         : (linked_wiki ? linked_wiki : IMPORTANCE_RANK_FLAG | linked_rank);
    if (!own_wiki) result.raster = packed_raster(own_rank, own_raster);
    if (!linked_wiki && (own_wiki || rank_units(linked_rank) + linked_raster > rank_units(own_rank) + own_raster))
        result.raster = packed_raster(linked_rank, linked_raster);
    return result;
}

void Raster::load(const std::string& path) {
    Lines input(path);
    std::string line;
    size_t order = 0;
    auto add_tile = [&] {
        RasterWkb wkb(line, input);
        if (wkb.number<uint16_t>() != 0 || wkb.number<uint16_t>() != 1) input.fail("expected one raster band");
        const double dx = wkb.number<double>(), dy = wkb.number<double>();
        const double lon = wkb.number<double>(), lat = wkb.number<double>();
        const double skew_x = wkb.number<double>(), skew_y = wkb.number<double>();
        const auto srid = wkb.number<uint32_t>();
        const auto width = wkb.number<uint16_t>(), height = wkb.number<uint16_t>();
        if (!(dx > 0 && dy < 0 && std::isfinite(dx) && std::isfinite(dy) && std::isfinite(lon) &&
              std::isfinite(lat) && skew_x == 0 && skew_y == 0 && srid == RASTER_WGS84 && width && height))
            input.fail("expected an aligned WGS84 raster");
        const auto band = wkb.number<uint8_t>();
        if ((band & ~(RASTER_HAS_NODATA | RASTER_IS_NODATA)) != RASTER_U16_BAND)
            input.fail("expected an inline 16-bit unsigned raster band");
        const auto nodata = wkb.number<uint16_t>();
        if (wkb.remaining() != size_t(width) * height * sizeof(uint16_t)) input.fail("invalid raster cell count");
        if (order == 0) {
            lon_ = lon; lat_ = lat; dx_ = dx; dy_ = dy; width_ = width; height_ = height;
        }
        const double x = (lon - lon_) / (dx_ * width_), y = (lat - lat_) / (dy_ * height_);
        if (dx != dx_ || dy != dy_ || width != width_ || height != height_ ||
            x != std::round(x) || y != std::round(y) || std::abs(x) >= INT32_MAX || std::abs(y) >= INT32_MAX)
            input.fail("inconsistent raster grid");
        Tile tile{lat, lon, order++, {}};
        tile.cells.reserve(size_t(width) * height);
        while (wkb.remaining()) {
            const auto cell = wkb.number<uint16_t>();
            tile.cells.push_back((band & RASTER_HAS_NODATA) && cell == nodata ? 0 : cell);
        }
        if (!tiles_.try_emplace(tile_key(int(x), int(y)), std::move(tile)).second)
            input.fail("duplicate raster tile");
    };
    while (input.read(line)) {
        if (line != "COPY \"public\".\"secondary_importance\" (\"rast\") FROM stdin;") continue;
        while (input.read(line) && line != "\\.") add_tile();
        if (line != "\\.") input.fail("incomplete secondary importance COPY data");
    }
    if (tiles_.empty()) input.fail("missing secondary importance COPY data");
}

uint16_t Raster::sample(double lat, double lon) const {
    if (tiles_.empty() || !std::isfinite(lat) || !std::isfinite(lon)) return 0;
    const double x = (lon - lon_) / (dx_ * width_), y = (lat - lat_) / (dy_ * height_);
    if (std::abs(x) >= INT32_MAX || std::abs(y) >= INT32_MAX) return 0;
    const auto col = static_cast<int>(std::floor(x)), row = static_cast<int>(std::floor(y));
    const Tile* first = nullptr;
    // A hull includes its far edges, even where ST_Value has no pixel on that side.
    for (int c = col - (x == col); c <= col; ++c) {
        for (int r = row - (y == row); r <= row; ++r) {
            const auto tile = tiles_.find(tile_key(c, r));
            if (tile != tiles_.end() && (!first || tile->second.order < first->order))
                first = &tile->second;
        }
    }
    if (!first) return 0;
    const auto px = static_cast<int>(std::floor((lon - first->lon) / dx_));
    const auto py = static_cast<int>(std::floor((lat - first->lat) / dy_));
    return px < 0 || px >= width_ || py < 0 || py >= height_ ? 0 : first->cells[size_t(py) * width_ + px];
}

}  // namespace search_importance
