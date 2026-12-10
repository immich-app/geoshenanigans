#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cerrno>
#include <cmath>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <iterator>
#include <limits>
#include <mutex>
#include <numeric>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <tuple>
#include <unordered_set>
#include <vector>

#include <fcntl.h>
#include <unistd.h>
#ifdef __GLIBC__
#include <malloc.h>
#endif

#include "pbf_reader.h"

#include <absl/synchronization/mutex.h>
#include <s2/s2cell.h>
#include <s2/s2cell_id.h>
#include <s2/s2latlng.h>
#include <s2/s2latlng_rect.h>

#include "types.h"
#include "string_files.h"
#include "string_pool.h"
#include "geometry.h"
#include "country_code.h"
#include "postcode_validation.h"
#include "id_allocator.h"
#include "parsed_data.h"
#include "poi_files.h"
#include "poi_outlines.h"
#include "poi_streets.h"
#include "everything_tags.h"
#include "reorder.h"

#include "s2_helpers.h"
#include "ring_assembly.h"
#include "continent_boundaries.h"
#include "interpolation.h"
#include "continent_filter.h"
#include "cell_index.h"
#include "cities_landmarks.h"
#include "search_files.h"
#include "everything.h"
#include "everything_tags.h"
#include "parent_linking.h"
#include "polygon_rings.h"
#include "admin_rank_config.h"
#include "admin_arcs.h"
#include "admin_cover.h"
#include "admin_links.h"
#include "object_parts.h"
#include "cell_walk.h"
#include "parallel.h"
#include "place_links.h"
#include "rank_address.h"
#include "rank_dump.h"
#include "relation_import.h"
#include "scratch_dir.h"
#include "search_chains.h"
#include "tiger.h"
#include "way_tags.h"
#include "node_index.h"
#include "paged_bits.h"
#include "string_dict.h"
#include "vertex_pack.h"
#include "memory_limit.h"
#include "output_dir.h"
#include "write_schedule.h"
#include "water_layer.h"
#include "land_areas.h"
#include "island_presets.h"
#include "zlib_blob.h"
#include "admin_carry.h"

// The POI writer reads PoiRecord as the logical record it encodes.
static_assert(sizeof(PoiRecord) == poi_files::LOGICAL_STRIDE && offsetof(PoiRecord, vertex_offset) == poi_files::OFF_VERTEX_OFFSET &&
              offsetof(PoiRecord, vertex_count) == poi_files::OFF_VERTEX_COUNT && offsetof(PoiRecord, name_id) == poi_files::OFF_NAME &&
              offsetof(PoiRecord, category) == poi_files::OFF_COMBO && offsetof(PoiRecord, parent_street_id) == poi_files::OFF_STREET &&
              offsetof(PoiRecord, parent_postcode_id) == poi_files::OFF_POSTCODE &&
              offsetof(PoiRecord, parent_poly_id) == poi_files::OFF_POLY);

// --- Place type override classification ---

static AdminPlaceType classify_place_override(const char* place_tag) {
    // Nominatim's get_label_tag (classtypes.py) only checks
    //   extratags['place']  and  extratags['linked_place']
    // to short-circuit ADMIN_LABELS; `border_type` is kept in extratags
    // but NOT read by the labeller. placex_update drops an OSM
    // `linked_place` tag (placex_triggers.sql:810), and sets its own from
    // the node a polygon links (place_links.h). The value labels the area
    // as itself (place_label_of), a locality's too.
    return place_label_of(place_value_of(place_tag));
}

// --- TIGER address data loading ---

// Reads a whole file into `out`; false when it can't be opened.
static bool read_whole_file(const std::string& path, std::string& out) {
    std::ifstream f(path, std::ios::binary | std::ios::ate);
    if (!f) return false;
    out.resize(static_cast<size_t>(f.tellg()));
    f.seekg(0);
    f.read(out.data(), static_cast<std::streamsize>(out.size()));
    out.resize(static_cast<size_t>(f.gcount()));
    return true;
}

static bool has_numeric_ref(const char* ref) {
    if (!ref) return false;
    size_t digits = 0;
    for (; *ref; ++ref) {
        digits = *ref >= '0' && *ref <= '9' ? digits + 1 : 0;
        if (digits == US_ZIP_DIGITS) return true;
    }
    return false;
}

// The TIGER CSVs to load, sorted: those in the directory given, or in the
// tarball's extraction, which lives as long as this does.
struct TigerCsvFiles {
    std::unique_ptr<ScratchDir> extract;
    std::vector<std::string> paths;
};

static TigerCsvFiles find_tiger_csvs(const std::string& path) {
    TigerCsvFiles files;
    std::string dir_path = path;
    if (path.find(".tar.gz") != std::string::npos || path.find(".tgz") != std::string::npos) {
        files.extract = std::make_unique<ScratchDir>("tiger-extract");
        dir_path = files.extract->path();
        std::string cmd = "tar xzf '" + path + "' -C '" + dir_path + "'";
        if (system(cmd.c_str()) != 0) {
            // --tiger-data was explicitly requested: a silently TIGER-less
            // planet build would ship without US address ranges/ZIPs.
            throw std::runtime_error("TIGER extraction failed (tar xzf " + path + ")");
        }
    }
    DIR* dir = opendir(dir_path.c_str());
    if (dir) {
        struct dirent* ent;
        while ((ent = readdir(dir)) != nullptr) {
            std::string fname = ent->d_name;
            if (fname.size() > 4 && fname.substr(fname.size()-4) == ".csv") {
                files.paths.push_back(dir_path + "/" + fname);
            }
        }
        closedir(dir);
    }
    std::sort(files.paths.begin(), files.paths.end());
    return files;
}

// `pending` is find_tiger_csvs(path), started early so the extraction
// overlaps the PBF passes. Removing the extraction, gigabytes of CSVs, and
// freeing their parsed rows take one core seconds: the returned future does
// it, for the caller to wait on off the critical path.
static std::future<void> load_tiger_data(ParsedData& data, const std::string& path,
                std::future<TigerCsvFiles> pending) {
    std::cerr << "Loading TIGER address data from " << path << "..." << std::endl;
    auto _tt = std::chrono::steady_clock::now();
    auto _tc = CpuTicks::now();

    TigerCsvFiles csvs = pending.get();
    const std::vector<std::string>& csv_files = csvs.paths;
    log_phase("  TIGER: extract wait", _tt, _tc);
    std::cerr << "  Found " << csv_files.size() << " TIGER CSV files" << std::endl;
    if (csv_files.empty())
        throw std::runtime_error("--tiger-data given but no .csv files found under " + path);

    // TIGER rows follow the OSM sections, whose node postcodes are resolved later.
    data.interp_postcode_ids.resize(data.interp_ways.size(), NO_DATA);

    // Files parse on every core; their strings intern as a serial load
    // interns them, and their ranges are laid out after, every file at once.
    // A file that can't be read stays empty.
    std::vector<TigerCsv> parsed(csv_files.size());
    parallel_for_each(csv_files.size(), [&](size_t i, unsigned) {
        std::string text;
        if (read_whole_file(csv_files[i], text)) parsed[i] = parse_tiger_csv(text);
    });
    uint64_t total_rows = 0;
    uint64_t loaded_rows = 0;
    for (const auto& csv : parsed) {
        total_rows += csv.rows;
        loaded_rows += csv.ranges.size();
    }
    // The arrays grow, seconds of page faults, while the strings intern.
    auto layout = std::async(std::launch::async, [&] { return grow_tiger_arrays(data, parsed); });
    const auto string_ids = intern_tiger_csvs(data, parsed);
    fill_tiger_ranges(data, parsed, string_ids, layout.get());

    if (loaded_rows == 0)
        throw std::runtime_error("--tiger-data given but 0 address ranges loaded from " + path);

    std::cerr << "  TIGER: loaded " << loaded_rows << "/" << total_rows << " address ranges from "
              << csv_files.size() << " files" << std::endl;
    std::cerr << "  Interp ways now: " << data.interp_ways.size()
              << " (" << loaded_rows << " from TIGER)" << std::endl;
    log_phase("  TIGER: parse", _tt, _tc);
    return std::async(std::launch::async, [csvs = std::move(csvs), parsed = std::move(parsed)]() mutable {
        csvs.extract.reset();
        std::vector<TigerCsv>().swap(parsed);
    });
}

// --- GeoNames postcode loading ---
// Format: CSV with header "postcode,lat,lon,country_code"
// Source: GeoNames GB_full (CI), the GB set Nominatim also supplements with
// Merged into postcode_accum per country; they fill the (country, postcode)
// pairs OSM has no centroid for (matching Nominatim's _update_from_external).

// The GeoNames rows that pass their country's postcode pattern, in file order.
struct ExternalPostcodes {
    struct Row {
        std::string postcode;
        double lat, lng;
        uint16_t cc;
    };
    std::vector<Row> rows;
    uint64_t skipped = 0;  // rejected by the pattern
};

// Reads the file apart from ParsedData, so that it can overlap TIGER's load.
static ExternalPostcodes read_external_postcodes(const std::string& path) {
    std::string cmd;
    std::string tmp_csv;
    std::optional<ScratchDir> scratch;
    if (path.find(".gz") != std::string::npos) {
        scratch.emplace("external-postcodes");
        tmp_csv = scratch->path() + "/postcodes.csv";
        cmd = "gunzip -c '" + path + "' > '" + tmp_csv + "'";
        if (system(cmd.c_str()) != 0) {
            throw std::runtime_error("--external-postcodes: failed to gunzip " + path);
        }
    } else {
        tmp_csv = path;
    }

    std::ifstream f(tmp_csv);
    if (!f) throw std::runtime_error("--external-postcodes: failed to open " + tmp_csv);

    std::string header;
    std::getline(f, header); // skip header

    ExternalPostcodes out;
    std::string line;
    while (std::getline(f, line)) {
        // Parse: postcode,lat,lon,country_code
        size_t p1 = line.find(',');
        if (p1 == std::string::npos) continue;
        size_t p2 = line.find(',', p1 + 1);
        if (p2 == std::string::npos) continue;
        size_t p3 = line.find(',', p2 + 1);
        if (p3 == std::string::npos) continue;

        std::string postcode = line.substr(0, p1);
        double lat = std::strtod(line.c_str() + p1 + 1, nullptr);
        double lng = std::strtod(line.c_str() + p2 + 1, nullptr);
        std::string cc_str = line.substr(p3 + 1, 2);

        if (postcode.empty() || cc_str.size() < 2) continue;
        if (lat == 0 && lng == 0) continue;

        // _update_from_external keeps the postcode the country's pattern
        // makes of the row's (m.norm), of a row the pattern takes.
        const uint16_t cc = pack_country_code(static_cast<char>(std::toupper(static_cast<unsigned char>(cc_str[0]))),
                                              static_cast<char>(std::toupper(static_cast<unsigned char>(cc_str[1]))));
        std::optional<std::string> norm = match_postcode(cc, postcode, PostcodeDefault::Any);
        if (!norm) {
            out.skipped++;
            continue;
        }
        out.rows.push_back({std::move(*norm), lat, lng, cc});
    }
    return out;
}

// GeoNames' postal places (--postal-places, postal_cities_build.h's
// parse_places: our TSV, or GeoNames' own files, plain or gzipped), by
// their ZIP as the postcode grid's pattern takes it. A gzipped file is
// inflated in memory: its path goes to no shell.
static postal_cities::Places read_postal_places(const std::string& path) {
    std::ifstream f(path, std::ios::binary);
    if (!f) throw std::runtime_error("--postal-places: failed to open " + path);
    std::string text((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
    if (f.bad()) throw std::runtime_error("--postal-places: failed to read " + path);
    if (path.size() > 3 && path.compare(path.size() - 3, 3, ".gz") == 0) {
        try {
            text = gzip_inflate(text);
        } catch (const std::runtime_error& e) {
            throw std::runtime_error("--postal-places: " + path + ": " + e.what());
        }
    }
    std::istringstream in(std::move(text));
    postal_cities::Places places = postal_cities::parse_places(in, postcode_grid::grid_postcode);
    // A file given that names no ZIP is none of GeoNames': a build of it
    // would name a ZIP of few votes as one without --postal-places does.
    if (places.empty()) throw std::runtime_error("--postal-places: no row of a ZIP in " + path);
    return places;
}

// Yesterday's postal cities (--prev-postal-cities): any mode dir's
// postal_cities.bin of yesterday's planet, whose names keep their margin.
static postal_cities::Names read_prev_postal_cities(const std::string& path) {
    std::ifstream f(path, std::ios::binary);
    if (!f) throw std::runtime_error("--prev-postal-cities: failed to open " + path);
    const std::vector<uint8_t> file((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
    if (f.bad()) throw std::runtime_error("--prev-postal-cities: failed to read " + path);
    return postal_cities::names_of(file);
}

static void load_external_postcodes(ParsedData& data, const std::string& path,
                std::future<ExternalPostcodes> pending) {
    std::cerr << "Loading external postcode centroids from " << path << "..." << std::endl;
    auto _gt = std::chrono::steady_clock::now();
    auto _gc = CpuTicks::now();
    const ExternalPostcodes external = pending.get();
    const auto& rows = external.rows;

    std::vector<std::string_view> postcodes(rows.size());
    for (size_t i = 0; i < rows.size(); i++) postcodes[i] = rows[i].postcode;
    const std::vector<uint32_t> ids = data.string_pool.intern_all(postcodes);

    uint64_t loaded = 0;
    for (size_t i = 0; i < rows.size(); i++) {
        // Keyed by the CSV's own country: GeoNames knows which country a
        // postcode belongs to, where a centroid-based lookup mis-assigns
        // border-strip entries. A (country, postcode) TIGER already
        // provides wins; OSM pairs win at write time, as Nominatim's
        // _update_from_external adds external postcodes only when OSM has
        // none.
        auto [it, added] = data.postcode_accum.try_emplace(postcode_key(rows[i].cc, ids[i]));
        if (added) {
            it->second.add(rows[i].lat, rows[i].lng);
            // A GB row is GB_full's, whose credit takes Code-Point Open's.
            it->second.source = static_cast<uint8_t>(
                ATTRIBUTION_GEONAMES | (rows[i].cc == pack_country_code('G', 'B') ? ATTRIBUTION_CODEPOINT : 0));
            loaded++;
        }
    }

    std::cerr << "  GeoNames: loaded " << loaded << " new postcodes, "
              << external.skipped << " rejected by pattern, "
              << data.postcode_accum.size() << " total centroids" << std::endl;
    log_phase("  GeoNames: load", _gt, _gc);
}

// --- Main ---

#include "poi_classify.h"

// Build configuration parsed from argv, threaded through the extracted pipeline
// phases (decomposition seam: free functions taking ParsedData& data + const BuildConfig&).
struct BuildConfig {
    unsigned int num_threads = 1;
    IndexMode mode = IndexMode::Full;
    bool multi_output = false;
    bool multi_quality = false;
    std::string output_dir;
    std::string prev_output_dir;
    // Where to write how each boundary and place area came to its rank (--rank-dump), or "",
    // and the descriptor of the file made there (create_rank_dump), else -1.
    std::string rank_dump;
    int rank_dump_fd = -1;
    EverythingLayer* everything = nullptr;
};

// Shared nearest-named-street sweep used by the addr backfill and the POI
// parent-street pass: expand a 5x5 ring of street-level cells around the
// point's cell — binary-searching sorted_way_cells — then visit
// the named streets listed there, each once, nearest first by the smallest
// local-flat point-to-segment distance-squared over its segments. Callers
// keep their own best-candidate selection, including the deterministic osm_id
// tie-break for exact-distance ties. Visiting per listing and per segment
// would pick the same streets: a repeat never beats the pick it already lost
// or set, and only a street's smallest distance can win. Both passes walk
// their points per street cell, so each cell's streets are gathered once.

// Where a nearby street comes in the sweep: its distance-squared, osm id,
// then its place in NearbyStreets::ways, the order the sweep used to visit.
struct StreetKey {
    double d2;
    int64_t osm;
    uint32_t listed;
    bool operator<(const StreetKey& o) const {
        if (d2 != o.d2) return d2 < o.d2;
        if (osm != o.osm) return osm < o.osm;
        return listed < o.listed;
    }
};

struct NearbyStreets {
    std::vector<S2CellId> ring1, ring2;
    std::vector<uint64_t> cells;
    std::vector<uint32_t> ways;
    std::vector<StreetBox> boxes;  // parallel to ways
    std::vector<uint32_t> seen;
    LazyAscending<StreetKey> order;
    // Street cell ids by (face, i, j), as met lately: the next few cells of
    // a cell walk share most of a cell's neighbours, and an id costs a
    // Hilbert curve walk.
    struct CellAt { uint64_t ij = ~uint64_t(0), cell = 0; };
    std::array<CellAt, 64> cell_at;
    TokenMatcher street_tokens;  // a point's addr:street, for the backfill
    // Where the last cell's lookups began in sorted_way_cells: the next
    // cell of the walk looks nearby.
    size_t lookup_hint = 0;
};

// Every street's box, for gather_nearby_named_streets: computed once here,
// not once for each street cell around the street.
static std::vector<StreetBox> street_boxes_of(const ParsedData& data, unsigned int threads) {
    std::vector<StreetBox> boxes(data.ways.size());
    parallel_for(boxes.size(), [&](size_t b, size_t e, unsigned) {
        for (size_t i = b; i < e; i++) {
            const auto& w = data.ways[i];
            if (static_cast<size_t>(w.node_offset) + w.node_count <= data.street_nodes.size())
                boxes[i] = street_box(data.street_nodes.data() + w.node_offset, w.node_count);
        }
    }, threads);
    return boxes;
}

static uint64_t street_cell_of(float lat, float lng) {
    return S2CellId(S2LatLng::FromDegrees(lat, lng)).parent(kStreetCellLevel).id();
}

// Fills nearby.ways with the named streets listed around `center`, each once,
// in the order the sweep has always met them: cells by id, each cell's ways
// by index.
static void gather_nearby_named_streets(const ParsedData& data, const std::vector<StreetBox>& street_boxes,
                S2CellId center, NearbyStreets& nearby) {
    // Walk the centre plus a 5x5 ring of neighbours at kStreetCellLevel
    // (~300m per cell) = ~1.5km coverage: enough to find the nearest named
    // street, tight enough to avoid quadratic blow-up.
    auto& cells_to_check = nearby.cells;
    cells_to_check.clear();
    // Two or more cells in from every cube-face edge, the neighbours of the
    // neighbours are exactly the same-face block (i, j) +- 2 cells; build it
    // directly. Nearer an edge they wrap onto other faces: expand through S2.
    int ci, cj;
    int face = center.ToFaceIJOrientation(&ci, &cj, nullptr);
    int size = center.GetSizeIJ();
    ci &= -size;
    cj &= -size;
    int64_t reach = 2 * int64_t(size);
    if (ci - reach >= 0 && ci + reach < S2CellId::kMaxSize &&
        cj - reach >= 0 && cj + reach < S2CellId::kMaxSize) {
        for (int a = -2; a <= 2; a++) {
            for (int b = -2; b <= 2; b++) {
                const int i = ci + a * size, j = cj + b * size;
                const uint64_t ij = (uint64_t(face) << 60) | (uint64_t(i) << 30) | uint64_t(j);
                auto& at = nearby.cell_at[(ij * 0x9E3779B97F4A7C15ull) >> 58];
                if (at.ij != ij) at = {ij, S2CellId::FromFaceIJ(face, i, j).parent(kStreetCellLevel).id()};
                cells_to_check.push_back(at.cell);
            }
        }
    } else {
        cells_to_check.push_back(center.id());
        auto& ring1 = nearby.ring1;
        auto& ring2 = nearby.ring2;
        ring1.clear();
        center.AppendAllNeighbors(kStreetCellLevel, &ring1);
        for (const auto& n : ring1) {
            cells_to_check.push_back(n.id());
            ring2.clear();
            n.AppendAllNeighbors(kStreetCellLevel, &ring2);
            for (const auto& n2 : ring2) {
                cells_to_check.push_back(n2.id());
            }
        }
    }
    // De-duplicate expansion.
    std::sort(cells_to_check.begin(), cells_to_check.end());
    cells_to_check.erase(
        std::unique(cells_to_check.begin(), cells_to_check.end()),
        cells_to_check.end());

    auto& ways = nearby.ways;
    ways.clear();
    const auto first = data.sorted_way_cells.begin();
    const auto last = data.sorted_way_cells.end();
    auto from = first;
    for (size_t k = 0; k < cells_to_check.size(); k++) {
        uint64_t cid = cells_to_check[k];
        CellItemPair probe{cid, 0};
        // The cells ascend, so each run starts past the previous one: gallop
        // from there instead of searching the whole table again, and for
        // the first, from where the last cell's began.
        auto p = k == 0
            ? lower_bound_near(first, last, first + std::min(nearby.lookup_hint, data.sorted_way_cells.size()),
                               probe, cell_item_less)
            : gallop_lower_bound(from, last, probe, cell_item_less);
        if (k == 0) nearby.lookup_hint = static_cast<size_t>(p - first);
        for (; p != last && p->cell_id == cid; ++p) {
            uint32_t way_id = p->item_id;
            if (way_id >= data.ways.size()) continue;
            const auto& w = data.ways[way_id];
            // Only named streets matter for parent linking.
            if (w.name_id == NO_DATA) continue;
            if (w.node_count < 2) continue;
            if (static_cast<size_t>(w.node_offset) + w.node_count > data.street_nodes.size()) continue;
            ways.push_back(way_id);
        }
        from = p;
    }
    keep_first_occurrences(ways, nearby.seen);
    nearby.boxes.clear();
    for (uint32_t way_id : ways) nearby.boxes.push_back(street_boxes[way_id]);
}

// visit(way_id, way, d2, osm_id) for nearby.ways, gathered around the street
// cell of (plat, plng), in StreetKey order until visit returns false. A
// street's distance is computed only once its box could put it next.
template <typename Visit>
static void for_each_nearby_named_street(const ParsedData& data, NearbyStreets& nearby,
                float plat, float plng, Visit visit) {
    const double cos_lat = std::cos(
        plat * M_PI / 180.0);
    nearby.order.reset(static_cast<uint32_t>(nearby.ways.size()), [&](uint32_t k) {
        return street_box_d2(nearby.boxes[k], plat, plng, cos_lat);
    });
    auto key_of = [&](uint32_t k) {
        uint32_t way_id = nearby.ways[k];
        int64_t osm = way_id < data.way_osm_ids.size() ? data.way_osm_ids[way_id] : INT64_MAX;
        const auto& w = data.ways[way_id];
        return StreetKey{street_d2(&data.street_nodes[w.node_offset], w.node_count, plat, plng, cos_lat), osm, k};
    };
    auto beyond = [](double box_d2, const StreetKey& key) {
        return std::sqrt(box_d2) > std::sqrt(key.d2) + kStreetBoxSlack;
    };
    uint32_t k;
    StreetKey key;
    while (nearby.order.next(k, key, key_of, beyond)) {
        uint32_t way_id = nearby.ways[k];
        if (!visit(way_id, data.ways[way_id], key.d2, key.osm)) return;
    }
}

// Address-point parent-street backfill: link addr_points lacking addr:street to the
// nearest named street's name_id (Nominatim parent_place_id parity).
static void backfill_addr_point_parent_streets(ParsedData& data, const BuildConfig& cfg,
                const std::vector<StreetBox>& street_boxes,
                std::chrono::steady_clock::time_point& _s2t, CpuTicks& _s2cpu) {
    unsigned int num_threads = cfg.num_threads;
    if (!data.addr_points.empty() && !data.ways.empty()) {
        auto _as_t = std::chrono::steady_clock::now();
        size_t backfill_candidates = parallel_count(data.addr_points.size(),
            [&](size_t i) { return data.addr_points[i].street_id == NO_DATA; }, num_threads);
        std::cerr << "Backfilling addr_point parent streets ("
                  << backfill_candidates << "/"
                  << data.addr_points.size() << " need it)..."
                  << std::endl;

        const auto& pool_data = data.string_pool.data();
        auto order = items_by_cell(data.addr_points.size(), num_threads, [&](size_t i) {
            return street_cell_of(data.addr_points[i].lat, data.addr_points[i].lng);
        });
        walk_items_by_cell<NearbyStreets>(order, num_threads,
            [&](S2CellId cell, NearbyStreets& nearby) { gather_nearby_named_streets(data, street_boxes, cell, nearby); },
            [&](uint32_t i, NearbyStreets& nearby) {
                auto& ap = data.addr_points[i];
                ap.parent_way_id = NO_DATA;

                double best_d2 = 1e18;
                uint32_t best_name = NO_DATA;
                uint32_t best_way_idx = NO_DATA;
                // Stable tie-break for EXACT-distance ties. The
                // candidate iteration is ordered by sorted_way_cells
                // item_id = the pre-sort way index, which is
                // non-deterministic (parallel PBF parse order). When
                // an addr point is exactly equidistant from two
                // different (non-duplicate) ways — corners,
                // intersections, shared nodes — a strict `d2 < best`
                // pick lets the build-encounter order decide the
                // winner, so parent_way_id flips between same-PBF
                // builds. Since parent_way_id is part of the dedup
                // key, those flips cascade into massive addr_points
                // patch churn. Break exact ties by the way's osm_id
                // (invariant across builds) for a deterministic pick.
                int64_t best_osm = INT64_MAX;
                // Token-matched resolution: track nearest
                // way whose original name matches addr:street
                uint32_t best_match_name = NO_DATA;
                uint32_t best_match_way = NO_DATA;
                const char* addr_street_str = nullptr;
                if (ap.street_id != NO_DATA) {
                    addr_street_str = pool_data.data() + ap.street_id;
                }
                // The streets come nearest first, so the first is the
                // nearest and the match is the first whose original name
                // shares a token with addr:street: the token match runs on
                // no street beyond it.
                bool first = true;
                bool tokenised = false;
                for_each_nearby_named_street(data, nearby, ap.lat, ap.lng,
                    [&](uint32_t way_id, const WayHeader& w, double d2, int64_t cand_osm) {
                        if (first && (d2 < best_d2 ||
                            (d2 == best_d2 && cand_osm < best_osm))) {
                            best_d2 = d2;
                            best_name = w.name_id;
                            best_way_idx = way_id;
                            best_osm = cand_osm;
                        }
                        first = false;
                        if (!addr_street_str) return false;
                        // Token-matched: a way whose original name may
                        // match addr:street, within the (1e18, INT64_MAX)
                        // bound the match starts from.
                        if ((d2 < 1e18 || (d2 == 1e18 && cand_osm < INT64_MAX))
                            && way_id < data.way_orig_name_ids.size()) {
                            uint32_t orig_id = data.way_orig_name_ids[way_id];
                            if (orig_id == NO_DATA) return true;
                            if (!tokenised) {
                                nearby.street_tokens.reset(addr_street_str);
                                tokenised = true;
                            }
                            if (nearby.street_tokens.overlaps(pool_data.data() + orig_id)) {
                                best_match_name = w.name_id;
                                best_match_way = way_id;
                                return false;
                            }
                        }
                        return true;
                    });
                if (best_way_idx != NO_DATA) {
                    // Prefer token-matched way (matches
                    // Nominatim's getNearestNamedRoadPlaceId
                    // which finds the closest street whose
                    // name tokens overlap with addr:street).
                    if (best_match_way != NO_DATA) {
                        ap.parent_way_id = best_match_way;
                        ap.street_id = best_match_name;
                    } else {
                        ap.parent_way_id = best_way_idx;
                        if (ap.street_id == NO_DATA && best_name != NO_DATA) {
                            ap.street_id = best_name;
                        }
                    }
                }
            });
        // Counted afterwards: a shared per-point counter would bounce one
        // cache line between every core.
        size_t ap_linked = parallel_count(data.addr_points.size(),
            [&](size_t i) { return data.addr_points[i].parent_way_id != NO_DATA; }, num_threads);
        double _ap_elapsed = std::chrono::duration<double>(
            std::chrono::steady_clock::now() - _as_t).count();
        std::cerr << "Addr parent-street backfill: "
                  << ap_linked << "/"
                  << backfill_candidates
                  << " addr_points linked in "
                  << _ap_elapsed << "s" << std::endl;
        log_phase("  Addr: parent-street backfill", _s2t, _s2cpu);
    }
}

// The (cell_id, item_id) pairs emit(i, scratch, out) appends for each item i
// in [0, n), one list per worker, for parallel_sort_and_build. Items go out
// in chunks of `grain` to whichever worker is free; each worker keeps its own
// Scratch and list, off the other workers' cache lines.
template <class Scratch, class Emit>
static std::vector<std::vector<CellItemPair>> emit_item_cells(size_t n, size_t grain, unsigned int threads,
                Emit emit) {
    struct alignas(64) Worker {
        Scratch scratch;
        std::vector<CellItemPair> pairs;
    };
    std::vector<Worker> workers(std::max(1u, threads));
    parallel_for_dynamic(n, grain, [&](size_t begin, size_t end, unsigned w) {
        Worker& worker = workers[w];
        for (size_t i = begin; i < end; i++) emit(i, worker.scratch, worker.pairs);
    }, threads);
    std::vector<std::vector<CellItemPair>> pairs(workers.size());
    for (size_t w = 0; w < workers.size(); w++) pairs[w] = std::move(workers[w].pairs);
    return pairs;
}

// Scratch for covering a polyline's edges with street-level cells.
struct EdgeCellScratch {
    std::vector<S2CellId> node_cells, edge_cells;
    std::vector<uint64_t> cells;
};

// Appends (cell, item) for each street-level cell the polyline's edges cross,
// once per cell, in cell order.
static void emit_polyline_cells(const NodeCoord* nodes, uint16_t count, uint32_t item,
                EdgeCellScratch& s, std::vector<CellItemPair>& out) {
    s.cells.clear();
    s.node_cells.clear();
    if (count >= 2)
        for (uint16_t j = 0; j < count; j++) s.node_cells.push_back(point_to_cell(nodes[j].lat, nodes[j].lng));
    for (uint16_t j = 0; j + 1 < count; j++) {
        cover_edge(s.node_cells[j], s.node_cells[j + 1], nodes[j].lat, nodes[j].lng, nodes[j + 1].lat,
                   nodes[j + 1].lng, s.edge_cells);
        for (const auto& c : s.edge_cells) s.cells.push_back(c.id());
    }
    std::sort(s.cells.begin(), s.cells.end());
    s.cells.erase(std::unique(s.cells.begin(), s.cells.end()), s.cells.end());
    for (uint64_t cell_id : s.cells) out.push_back({cell_id, item});
}

// Flat (cell_id,item_id) pair sort used by the S2 cell-computation phases
// (street/interp ways and POIs/places): sorts each worker's pairs, then
// merges them straight into sorted_out on every core, with no concatenated
// copy and no scratch table. Pairs equal under cell_item_less are equal in
// both fields, so the order is unique. sorted_out is used directly for
// writing.
static void sort_pair_lists(std::vector<std::vector<CellItemPair>>& thread_pairs) {
    parallel_for_each(thread_pairs.size(), [&](size_t t, unsigned) {
        std::sort(thread_pairs[t].begin(), thread_pairs[t].end(), cell_item_less);
    });
}

// The merge step, for lists sort_pair_lists sorted. A sorted_out already
// holding as many pairs as the lists (made beside earlier work) is filled as
// it is; any other is made on every core.
static void merge_pair_lists(std::vector<std::vector<CellItemPair>>& thread_pairs,
                             std::vector<CellItemPair>& sorted_out) {
    size_t total = 0;
    for (const auto& pairs : thread_pairs) total += pairs.size();
    if (sorted_out.size() != total) {
        sorted_out.clear();
        grow_by(sorted_out, total);
    }
    std::vector<std::pair<CellItemPair*, size_t>> runs;
    for (auto& pairs : thread_pairs) runs.push_back({pairs.data(), pairs.size()});
    parallel_merge(runs, sorted_out.data(), cell_item_less);
    parallel_for_each(thread_pairs.size(), [&](size_t t, unsigned) { thread_pairs[t] = {}; });
}

static void parallel_sort_and_build(std::vector<std::vector<CellItemPair>>& thread_pairs,
                                    std::vector<CellItemPair>& sorted_out) {
    sort_pair_lists(thread_pairs);
    merge_pair_lists(thread_pairs, sorted_out);
}

// What a closed way links a place node by (place_links.h): its name and
// wikidata tags.
static AdminTags way_link_tags(const WayTags& t, int64_t way_id) {
    AdminTags tags;
    tags.boundary = way_boundary_id(way_id);
    if (t.name) tags.name = lowercase_utf8(t.name);
    if (t.wikidata) tags.wikidata = t.wikidata;
    tags.name_en = t.name_en && t.name_en[0];  // best_name's
    return tags;
}

struct PostcodeLineCentre {
    double length = 0, lat = 0, lng = 0;

    void add(CoordSpan nodes) {
        for (size_t i = 1; i < nodes.size(); ++i) {
            const auto a = nodes[i - 1], b = nodes[i];
            const auto weight = std::hypot(a.lat() - b.lat(), a.lon() - b.lon());
            lat += weight * (a.lat() + b.lat()) / 2;
            lng += weight * (a.lon() + b.lon()) / 2;
            length += weight;
        }
    }

    std::optional<PackedLocation> point() const {
        return length > 0 ? std::optional(point_e7(lat / length, lng / length)) : std::nullopt;
    }
};

static PackedLocation postcode_way_centre(const std::vector<PackedLocation>& nodes, bool closed) {
    if (closed && nodes.size() >= 4) {
        const RingSpan ring{0, uint32_t(nodes.size())};
        const auto [lat, lng] = exact_polygon_centroid(nodes.data(), &ring, 1);
        return point_e7(lat, lng);
    }
    PostcodeLineCentre centre;
    centre.add({nodes.data(), nodes.size()});
    return centre.point().value_or(nodes.front());
}

static std::optional<PackedLocation> postcode_relation_centre(std::vector<NestedPolygon<PackedLocation>> polygons) {
    double area = 0, lat = 0, lng = 0;
    for (auto& polygon : polygons) {
        std::vector<RingSpan> rings{{0, uint32_t(polygon.outer.size())}};
        for (const auto& hole : polygon.holes) {
            rings.push_back({uint32_t(polygon.outer.size()), uint32_t(hole.size())});
            polygon.outer.insert(polygon.outer.end(), hole.begin(), hole.end());
        }
        const auto weight = exact_polygon_area(polygon.outer.data(), rings.data(), rings.size());
        const auto centre = exact_polygon_centroid(polygon.outer.data(), rings.data(), rings.size());
        area += weight;
        lat += weight * centre.first;
        lng += weight * centre.second;
    }
    return area > 0 ? std::optional(point_e7(lat / area, lng / area)) : std::nullopt;
}

// Gives each postal area (POSTAL_AREA_LEVEL) the country its centroid lies in,
// as Nominatim gives a place_postcode row the country of its centroid
// (postcodes.py update_postcodes, get_country_code). A relation is one row,
// its centroid its whole multipolygon's (init.lua postcode_area,
// o.geometry:centroid()): its rings' centroids weighted by their areas, and
// every ring of it takes that country. A US area of a ZIP+4 is its ZIP's.
// The areas of a postcode the country's pattern rejects are marked
// POSTAL_AREA_INVALID: Nominatim makes no postcode area of those
// (_update_postcode_areas), so they name nothing.
static void assign_postal_area_countries(ParsedData& data, const AdminRings& countries, unsigned int threads) {
    const auto& rings = data.admin_exact_rings;
    const bool ids = data.admin_osm_ids.size() == data.admin_polygons.size();
    // (boundary, slot) of each postal ring, a relation's together in ring order.
    std::vector<std::pair<uint64_t, uint32_t>> rings_of;
    for (uint32_t i = 0; i < data.admin_polygons.size(); i++) {
        const AdminPolygon& poly = data.admin_polygons[i];
        if (poly.admin_level != POSTAL_AREA_LEVEL || poly.name_id == NO_DATA || rings.polygons[i].ring_count == 0) continue;
        rings_of.push_back({ids ? admin_boundary_id(data.admin_osm_ids[i]) : i, i});
    }
    std::sort(rings_of.begin(), rings_of.end(), [&](const auto& a, const auto& b) {
        if (a.first != b.first) return a.first < b.first;
        return ids ? data.admin_osm_ids[a.second] < data.admin_osm_ids[b.second] : a.second < b.second;
    });
    std::vector<size_t> starts;
    for (size_t k = 0; k < rings_of.size(); k++)
        if (k == 0 || rings_of[k].first != rings_of[k - 1].first) starts.push_back(k);
    starts.push_back(rings_of.size());
    const size_t areas = starts.size() - 1;

    std::vector<uint16_t> country(areas);
    parallel_for(areas, [&](size_t begin, size_t end, unsigned) {
        for (size_t a = begin; a < end; a++) {
            double weight = 0, lat = 0, lng = 0;
            LatLng first{};
            for (size_t k = starts[a]; k < starts[a + 1]; k++) {
                const uint32_t i = rings_of[k].second;
                const LatLng c = exact_polygon_centroid(rings.vertices.data(), rings.rings_of(i), rings.polygons[i].ring_count);
                if (k == starts[a]) first = c;
                const double area = data.admin_polygons[i].area;
                weight += area;
                lat += area * c.first;
                lng += area * c.second;
            }
            const LatLng centre = weight > 0 ? LatLng{lat / weight, lng / weight} : first;
            country[a] = country_code_at_point(data, countries, centre.first, centre.second);
        }
    }, threads);

    // One after another: interning a postcode grows the pool. Each takes
    // the postcode its country's pattern makes of its tag (m.norm), a US
    // ZIP+4 its ZIP; one of no country known keeps its tag.
    size_t invalid = 0, renamed = 0;
    for (size_t a = 0; a < areas; a++) {
        const uint16_t cc = country[a];
        uint32_t name_id = data.admin_polygons[rings_of[starts[a]].second].name_id;
        bool valid = true;
        if (cc != 0) {
            const std::string postcode = data.string_pool.data().data() + name_id;
            const std::optional<std::string> norm = match_postcode(cc, postcode, PostcodeDefault::Any);
            valid = norm.has_value();
            if (valid && *norm != postcode) {
                name_id = data.string_pool.intern(*norm);
                renamed++;
            }
        }
        invalid += !valid;
        for (size_t k = starts[a]; k < starts[a + 1]; k++) {
            AdminPolygon& poly = data.admin_polygons[rings_of[k].second];
            poly.country_code = cc;
            poly.name_id = name_id;
            if (!valid) poly.place_type_override = POSTAL_AREA_INVALID;
        }
    }
    std::cerr << "Postal areas: " << areas << " given their centroid's country (" << rings_of.size() << " rings), "
              << invalid << " of a postcode their country's pattern rejects, " << renamed
              << " renamed to the postcode it makes" << std::endl;
}

// Nominatim's find_linked_place for every boundary and place area
// (place_links.h), on the exact rings, each node's country looked up in the
// country polygons: their labels, links and claims.
static void link_admin_polygons(ParsedData& data, unsigned threads, std::chrono::steady_clock::time_point& _pt,
                                CpuTicks& _cpu) {
    const auto started = std::chrono::steady_clock::now();
    const AdminRings countries = border_country_rings(data, threads);
    RankLookups lookups;
    lookups.country_at = [&](PackedLocation p) { return country_code_at_point(data, countries, p.lat(), p.lon()); };
    const LinkStats stats = find_linked_places(data, lookups, threads);
    std::cerr << "Links: " << stats.polygons << " boundaries and place areas in " << stats.runners << " runners, "
              << stats.candidates << " place nodes to link; linked " << stats.by_step[size_t(LinkStep::LABEL)]
              << " by a label member, " << stats.by_step[size_t(LinkStep::WIKIDATA)] << " by wikidata, "
              << stats.by_step[size_t(LinkStep::TYPE)] << " by place type, " << stats.by_step[size_t(LinkStep::NAME)]
              << " by name; " << stats.claimed << " nodes claimed, " << stats.taken
              << " taken over by a later label link; " << stats.named << " named by their node's English name; "
              << stats.covers << " covers tests; "
              << std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count() << " s" << std::endl;
    log_phase("Admin links", _pt, _cpu);
}

// Hides each linked place node (the link pass's claims) as Nominatim's
// linked_place_id does, naming its claimant's polygon once the polygons have
// their order, and gives the postal areas their countries.
static void hide_linked_place_nodes(ParsedData& data, const AdminRings& countries, unsigned threads) {
    assign_postal_area_countries(data, countries, threads);
    const size_t claims = data.place_claims.size();
    const size_t hidden = hide_claimed_place_nodes(data.place_nodes, data.place_osm_ids, std::move(data.place_claims),
                                                   data.admin_polygons, data.admin_osm_ids, threads);
    std::vector<PlaceClaim>().swap(data.place_claims);
    std::cerr << "Hidden place nodes: " << hidden << " linked (" << claims << " claims)" << std::endl;
}

// Flags the parts of the multi-part boundaries that place search leaves out
// (object_parts.h), each label node tested at its e7 point against the exact
// `rings`, as the rank pass tests it.
static void flag_secondary_parts(ParsedData& data, const AdminRings& rings) {
    const std::vector<PackedLocation>& points = data.place_points;
    if (points.size() != data.place_nodes.size()) throw std::logic_error("the part flags need every place node's e7 point");
    const size_t flagged = flag_secondary_admin_parts(data.admin_polygons, data.admin_osm_ids, data.place_nodes,
                                                      [&](uint32_t polygon, size_t node) { return rings.covers(polygon, points[node]); });
    std::cerr << "Search parts: " << flagged << " parts of multi-part boundaries left out of place search" << std::endl;
}

// Nominatim's rank_address of every admin polygon and place node
// (rank_address.h), on the exact `rings`, the points looked up in the admin
// cell index and the countries in `countries`; with `dump`, how each came to
// it, there.
static void rank_admin_polygons(ParsedData& data, const AdminRings& rings, const AdminRings& countries, unsigned threads,
                                const std::string& dump, int dump_fd, std::chrono::steady_clock::time_point& _pt,
                                CpuTicks& _cpu) {
    const auto started = std::chrono::steady_clock::now();
    RankLookups lookups;
    lookups.polygons_near = [&](PackedLocation p, const std::function<void(uint32_t)>& visit) {
        const auto [first, last] = admin_cell_entries(data.admin_index_cells, admin_link_cell(p).id());
        for (const CellItemPair* e = first; e != last; ++e) visit(e->item_id & ID_MASK);
    };
    lookups.covers = [&](uint32_t pid, PackedLocation p) { return rings.covers(pid, p); };
    lookups.country_at = [&](PackedLocation p) { return country_code_at_point(data, countries, p.lat(), p.lon()); };
    std::vector<RankTrace> trace;
    const RankStats stats = compute_rank_addresses(data, lookups, threads, dump.empty() ? nullptr : &trace);
    std::cerr << "Ranks: " << stats.boundaries << " boundaries (" << stats.nested << " lifted by a parent, "
              << stats.duplicates << " repeating their parent, " << stats.contained << " lifted by a containing area, "
              << stats.linked << " ranked by a linked place, " << stats.lowered << " of them lowered, "
              << stats.own_tags << " ranked by their own place tag, " << stats.own_lowered << " of them lowered), " << stats.place_areas << " place areas; "
              << stats.nodes_promoted << " of " << stats.nodes << " place nodes promoted; " << stats.pairs
              << " containment tests in " << stats.pair_seconds << " s; "
              << std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count() << " s"
              << std::endl;
    if (dump_fd >= 0) {
        const size_t rows = trace.size();
        write_rank_dump(dump_fd, dump, std::move(trace));
        std::cerr << "Ranks: wrote " << rows << " rows to " << dump << std::endl;
    }
    log_phase("Admin ranks", _pt, _cpu);
}

// The polygons admin-minimal keeps (admin_minimal_keeps), by the field each
// fills once linked and ranked, logged with what it leaves out, and the
// place nodes it keeps that are shown there for a claimant it leaves out
// (remap_place_parent_unhiding_orphans).
static std::vector<bool> pick_admin_minimal(const ParsedData& data) {
    const size_t n = data.admin_polygons.size();
    std::vector<bool> in_minimal(n);
    size_t kept = 0, past_level_8 = 0, unranked = 0, sub_city = 0;
    for (size_t p = 0; p < n; p++) {
        const AdminPolygon& a = data.admin_polygons[p];
        in_minimal[p] = admin_minimal_keeps(a.admin_level, a.place_type_override, a.rank_address);
        if (in_minimal[p]) {
            kept++;
            past_level_8 += a.admin_level > 8 && a.admin_level <= kMaxBoundaryLevel;
        } else if (a.rank_address == 0 || a.rank_address > land::kAddressAreaRankMax) {
            unranked++;
        } else if (fills_sub_city_field(a.place_type_override, a.rank_address)) {
            sub_city++;
        }
    }
    size_t orphans = 0;
    for (const PlaceNode& pn : data.place_nodes)
        orphans += admin_minimal_keeps_place(pn.place_type) && (pn._pad1 & PLACE_FLAG_LABEL_OF) &&
                   pn.parent_poly_id < n && !in_minimal[pn.parent_poly_id];
    std::cerr << "Admin-minimal: " << kept << " of " << n << " polygons (" << past_level_8
              << " settlements of levels 9 to 12); left out " << unranked << " of rank 0 or past "
              << int(land::kAddressAreaRankMax) << ", " << sub_city << " below a city, " << n - kept - unranked - sub_city
              << " of other levels or place types; " << orphans
              << " of its place nodes shown for a claimant it leaves out" << std::endl;
    return in_minimal;
}

// S2 + POI cell computation: builds the street/interp cell index, then the POI
// parent links (street/postcode/admin) and the POI/place cell index. Owns the
// section running timer (_s2t); takes the outer _pt/_cpu only for the opening
// 'Admin assembly' transition log.
// S2 cell index for street + interpolation ways: emit (cell,item) pairs in
// parallel, then sort+group into the cell maps.
static void compute_s2_cells_ways_interp(ParsedData& data, const BuildConfig& cfg,
                std::chrono::steady_clock::time_point& _s2t, CpuTicks& _s2cpu) {
    unsigned int num_threads = cfg.num_threads;
    // Process streets: emit (cell_id, way_id) pairs. Longest first and one
    // at a time: a way spanning thousands of km takes seconds to cover, and
    // started last, or in a chunk with the next longest, it would leave one
    // core working alone.
    std::cerr << "  Processing " << data.deferred_ways.size() << " street ways..." << std::endl;
    const std::vector<uint32_t> ways_longest_first = costliest_first(data.deferred_ways.size(), [&](size_t i) {
        const auto& dw = data.deferred_ways[i];
        const NodeCoord* n = data.street_nodes.data() + dw.node_offset;
        float span = 0;
        for (uint16_t j = 0; j + 1 < dw.node_count; j++)
            span += std::max(std::abs(n[j + 1].lat - n[j].lat), std::abs(n[j + 1].lng - n[j].lng));
        return span;
    }, num_threads);
    auto way_pairs = emit_item_cells<EdgeCellScratch>(data.deferred_ways.size(), 1, num_threads,
        [&](size_t k, EdgeCellScratch& scratch, std::vector<CellItemPair>& out) {
            const auto& dw = data.deferred_ways[ways_longest_first[k]];
            emit_polyline_cells(data.street_nodes.data() + dw.node_offset, dw.node_count, dw.way_id, scratch, out);
        });
    log_phase("  S2: street ways (parallel)", _s2t, _s2cpu);
    // The street table's pages take seconds to fault in on one core: that
    // core takes them while the others cover the interps and sort the
    // street pairs. Faulting them on every core costs more than it saves
    // there.
    size_t way_pair_count = 0;
    for (const auto& pairs : way_pairs) way_pair_count += pairs.size();
    auto way_cells = vector_beside<CellItemPair>(way_pair_count);
    auto ways_sorted = std::async(std::launch::async, [&] { sort_pair_lists(way_pairs); });

    // Process interpolations: emit (cell_id, interp_id) pairs
    std::cerr << "  Processing " << data.deferred_interps.size() << " interpolation ways..." << std::endl;
    auto interp_pairs = emit_item_cells<EdgeCellScratch>(data.deferred_interps.size(), kItemGrain, num_threads,
        [&](size_t i, EdgeCellScratch& scratch, std::vector<CellItemPair>& out) {
            const auto& di = data.deferred_interps[i];
            emit_polyline_cells(data.interp_nodes.data() + di.node_offset, di.node_count, di.interp_id, scratch, out);
        });
    log_phase("  S2: interp ways (parallel)", _s2t, _s2cpu);
    ways_sorted.get();
    data.sorted_way_cells = way_cells.get();

    // Merge the per-worker pairs into single sorted tables.
    std::cerr << "  Sorting and grouping cell pairs..." << std::endl;
    auto f_ways = std::async(std::launch::async, [&] {
        merge_pair_lists(way_pairs, data.sorted_way_cells);
    });
    auto f_interps = std::async(std::launch::async, [&] {
        parallel_sort_and_build(interp_pairs, data.sorted_interp_cells);
    });
    f_ways.get();
    f_interps.get();
    log_phase("  S2: sort + group into cell maps", _s2t, _s2cpu);
}

// What the simplified POI outlines' repair did over the parse
// (poi_outlines::Repair): the rings it gave vertices back, those vertices,
// the rings left with conflicts of their own edges, and the rings it stored
// as they are for their winding.
static std::atomic<uint64_t> g_outlines_repaired{0}, g_outline_vertices_restored{0}, g_outlines_unmendable{0},
    g_outlines_turned{0};
static void count_repair(const poi_outlines::Repair& r) {
    if (r.restored) {
        g_outlines_repaired.fetch_add(1, std::memory_order_relaxed);
        g_outline_vertices_restored.fetch_add(r.restored, std::memory_order_relaxed);
    }
    if (r.unmendable) g_outlines_unmendable.fetch_add(1, std::memory_order_relaxed);
    if (r.turned) g_outlines_turned.fetch_add(1, std::memory_order_relaxed);
}

// POI + place-node S2 cell index: emit (cell,item) pairs in parallel and
// sort+group into the POI and place cell maps.
static void compute_poi_s2_cells(ParsedData& data, const BuildConfig& cfg,
                std::chrono::steady_clock::time_point& _s2t, CpuTicks& _s2cpu) {
    unsigned int num_threads = cfg.num_threads;
    if (!data.poi_records.empty()) {
        std::cerr << "  Computing S2 cells for " << data.poi_records.size() << " POIs..." << std::endl;
        std::atomic<size_t> by_edges_count{0};
        auto poi_pairs = emit_item_cells<std::vector<std::pair<double, double>>>(
            data.poi_records.size(), kItemGrain, num_threads,
            [&](size_t i, std::vector<std::pair<double, double>>& verts, std::vector<CellItemPair>& out) {
                const auto& pr = data.poi_records[i];
                if (pr.vertex_count == 0) {
                    // Point POI
                    S2CellId cell = S2CellId(S2LatLng::FromDegrees(pr.lat, pr.lng)).parent(kAdminCellLevel);
                    out.push_back({cell.id(), static_cast<uint32_t>(i)});
                    return;
                }
                // Polygon POI — cover its exact outline with S2 cells, as
                // both qualities' files store it (cover_exact_outline)
                verts.clear();
                for (uint32_t j = 0; j < pr.vertex_count; j++) {
                    const auto& v = data.poi_vertices[pr.vertex_offset + j];
                    verts.emplace_back(v.lat, v.lng);
                }
                bool by_edges = false;
                const auto cells = cover_exact_outline(verts, kAdminCellLevel, &by_edges);
                // A polygon without cells would never be found.
                if (cells.empty()) throw std::logic_error("POI outline " + std::to_string(i) + " has no cells");
                if (by_edges) by_edges_count.fetch_add(1, std::memory_order_relaxed);
                for (const auto& [cell_id, is_interior] : cells) {
                    uint32_t id = static_cast<uint32_t>(i);
                    if (is_interior) id |= INTERIOR_FLAG;
                    out.push_back({cell_id.id(), id});
                }
            });
        std::cerr << "  " << by_edges_count.load() << " POI outlines covered by their straight edges" << std::endl;
        log_phase("  S2: POI cells (parallel)", _s2t, _s2cpu);

        // The simplified outlines' cells, each of the outline before the
        // store's rounding, as every other outline's, or where S2 refuses
        // that, of the outline as the files store it (poi_outlines::stored):
        // the vertices the repair kept clear of crossings, which the server
        // reads. S2's covering of that one where S2 takes it, else its
        // straight edges'.
        auto simplified_pairs = emit_item_cells<std::vector<std::pair<double, double>>>(
            data.poi_records.size(), kItemGrain, num_threads,
            [&](size_t i, std::vector<std::pair<double, double>>& verts, std::vector<CellItemPair>& out) {
                if (!data.poi_simplified_count(i)) return;
                const auto [at, count] = data.poi_outline(i, false);
                const auto first = data.poi_vertices.begin() + static_cast<std::ptrdiff_t>(at);
                verts.clear();
                for (auto v = first; v != first + count; ++v) verts.emplace_back(v->lat, v->lng);
                bool by_edges = false;
                auto cells = cover_polygon(verts, kAdminCellLevel, &by_edges);
                if (by_edges) {
                    verts.clear();
                    for (const NodeCoord& v : poi_outlines::stored(std::vector<NodeCoord>(first, first + count)))
                        verts.emplace_back(v.lat, v.lng);
                    cells = cover_polygon(verts);
                }
                for (const auto& [cell_id, is_interior] : cells)
                    out.push_back({cell_id.id(), static_cast<uint32_t>(i) | (is_interior ? INTERIOR_FLAG : 0)});
            });
        std::cerr << "  POI outlines: " << parallel_count(data.poi_records.size(), [&](size_t i) {
                         return data.poi_simplified_count(i) != 0;
                     }) << " simplified (" << g_outlines_repaired.load() << " given back "
                  << g_outline_vertices_restored.load() << " vertices to mend crossings, "
                  << g_outlines_unmendable.load() << " left with crossings of their own edges), "
                  << g_outlines_turned.load() << " stored exact for their winding" << std::endl;
        log_phase("  S2: POI simplified outline cells (parallel)", _s2t, _s2cpu);

        parallel_sort_and_build(poi_pairs, data.sorted_poi_cells);
        parallel_sort_and_build(simplified_pairs, data.sorted_poi_simplified_cells);
        log_phase("  S2: POI sort + group", _s2t, _s2cpu);
    }

    // Place node S2 cells
    if (!data.place_nodes.empty()) {
        std::cerr << "  Computing S2 cells for " << data.place_nodes.size() << " place nodes..." << std::endl;
        struct NoScratch {};
        auto place_pairs = emit_item_cells<NoScratch>(data.place_nodes.size(), kItemGrain, num_threads,
            [&](size_t i, NoScratch&, std::vector<CellItemPair>& out) {
                const auto& pn = data.place_nodes[i];
                S2CellId cell = S2CellId(S2LatLng::FromDegrees(pn.lat, pn.lng)).parent(kAdminCellLevel);
                out.push_back({cell.id(), static_cast<uint32_t>(i)});
            });
        parallel_sort_and_build(place_pairs, data.sorted_place_cells);
        std::cerr << "  Place nodes: " << data.place_nodes.size() << " nodes, "
                  << data.sorted_place_cells.size() << " cell pairs" << std::endl;
        log_phase("  S2: place nodes", _s2t, _s2cpu);
    }
}

static void compute_s2_and_poi_cells(ParsedData& data, const BuildConfig& cfg,
                std::chrono::steady_clock::time_point& _pt, CpuTicks& _cpu) {
    unsigned int num_threads = cfg.num_threads;
    {
        log_phase("Admin assembly", _pt, _cpu);
        std::cerr << "Computing S2 cells for ways with " << num_threads << " threads..." << std::endl;

        // Flat-array approach: threads emit (cell_id, item_id) pairs into
        // thread-local vectors, then we sort globally and group by cell_id.
        // This avoids hash maps entirely — sort is cache-friendly O(n log n).


        auto _s2t = std::chrono::steady_clock::now();
        auto _s2cpu = CpuTicks::now();

        if (cfg.everything) {
            timed_phase("  Everything: parent-street linking", [&] {
                file_everything_streets(data, *cfg.everything, num_threads);
            });
        }
        compute_s2_cells_ways_interp(data, cfg, _s2t, _s2cpu);

        // The POIs by street cell, for both POI passes.
        std::vector<CellItemPair> poi_order;
        if (!data.poi_records.empty())
            poi_order = items_by_cell(data.poi_records.size(), num_threads, [&](size_t i) {
                return street_cell_of(data.poi_records[i].lat, data.poi_records[i].lng);
            });

        std::vector<StreetBox> street_boxes = street_boxes_of(data, num_threads);

        // A winning curated POI uses this field for the reverse caption.
        // Keep the nearest named street from the centroid's street cells.
        if (!poi_order.empty() && !data.ways.empty()) {
            walk_items_by_cell<NearbyStreets>(poi_order, num_threads,
                [&](S2CellId cell, NearbyStreets& nearby) { gather_nearby_named_streets(data, street_boxes, cell, nearby); },
                [&](uint32_t i, NearbyStreets& nearby) {
                    auto& poi = data.poi_records[i];
                    if (poi.flags & POI_FLAG_PLACES_ONLY) return;
                    for_each_nearby_named_street(data, nearby, poi.lat, poi.lng,
                        [&](uint32_t, const WayHeader& way, double, int64_t) {
                            poi.parent_street_id = way.name_id;
                            return false;
                        });
                });
            log_phase("  POI: parent-street linking", _s2t, _s2cpu);
        }

        compute_poi_parent_polygons(data, num_threads, std::move(poi_order), _s2t, _s2cpu);

        backfill_addr_point_parent_streets(data, cfg, street_boxes, _s2t, _s2cpu);
        std::vector<StreetBox>().swap(street_boxes);

        // Free deferred work items
        data.deferred_ways.clear();
        data.deferred_ways.shrink_to_fit();
        data.deferred_interps.clear();
        data.deferred_interps.shrink_to_fit();

        compute_poi_s2_cells(data, cfg, _s2t, _s2cpu);

        std::cerr << "S2 cell computation complete." << std::endl;
    }
}

// Write all index files (full + multi-output variants + qualities + continents),
// and from `islands` the small presets' island layers.
static void write_all_index_files(ParsedData& data, const BuildConfig& cfg, bool generate_continents,
                std::optional<size_t> everything_count,
                land::IslandSource* islands, std::chrono::steady_clock::time_point& _pt, CpuTicks& _cpu) {
    const std::string& output_dir = cfg.output_dir;
    const std::string& prev_output_dir = cfg.prev_output_dir;
    bool multi_output = cfg.multi_output;
    bool multi_quality = cfg.multi_quality;
    IndexMode mode = cfg.mode;
    log_phase("Deterministic ordering", _pt, _cpu);
    if (islands) {
        land::write_island_presets(std::move(*islands), data, output_dir, prev_output_dir, generate_continents,
                                   cfg.num_threads);
        log_phase("Island presets", _pt, _cpu);
    }
    std::cerr << "Writing index files to " << output_dir << "..." << std::endl;

    enum class RegionRun { Planet, Continent };

    // Write one region: modes, boundary tiers, place files, admin-minimal
    // and POI tiers. Takes ParsedData& (non-const) because
    // apply_strategy2_remaps reorders the in-memory record arrays and
    // rewrites every reference site; the stages after it only read.
    //
    // RegionRun::Planet: the planet hoists its remap to before the planet
    // async launches — apply_strategy2_remaps mutates the shared
    // ParsedData, and running it inside the async raced the continent
    // filtering that reads the same arrays (UB; benign only by schedule
    // timing). RegionRun::Continent remaps its own subset here.
    //
    // `order` runs the stages (and a continent's strategy-2 passes) at once
    // or one after another. With a `budget`, each stage holds its estimated
    // cost of it while it runs, beside whatever else holds the rest.
    auto write_region = [&](ParsedData& d, const std::string& base_dir, RegionRun run, RunOrder order,
                            MemoryBudget* budget) {
        ensure_dir(base_dir);
        const std::string region = base_dir.substr(base_dir.find_last_of('/') + 1);

        // Locate this region's previous build dir under prev_output_dir
        // (mirrors the layout we write under output_dir). Empty path
        // is the "no prev / fresh start" signal — apply_strategy2_remaps
        // becomes a no-op and IDs remain in collection order.
        std::string region_prev;
        if (!prev_output_dir.empty()) {
            std::string rel = base_dir;
            if (rel.rfind(output_dir, 0) == 0) rel = rel.substr(output_dir.size());
            region_prev = prev_output_dir + rel;
        }
        if (run == RegionRun::Continent) {
            timed_phase("    " + region + ": strategy2 remap", [&] { apply_strategy2_remaps(d, region_prev, order); });
            // Its own arc slots, as the remap gives its polygons theirs.
            if (!d.admin_arcs.polygons.empty())
                timed_phase("    " + region + ": arc slots",
                            [&] { assign_region_arc_slots(d.admin_arcs, region_prev, region, 0); });
            timed_phase("    " + region + ": water arc slots",
                        [&] { assign_region_arc_slots(d.water.arcs, region_prev, region, 0); });
            timed_phase("    " + region + ": poi names in record order", [&] { order_poi_strings_by_record(d); });
        }

        // Each mode dir's place rows (place_file_order): full's and
        // no-addresses', which the layout's tag tier and the chains follow,
        // and admin's own.
        auto rows_of = [&](IndexMode m) {
            std::vector<uint32_t> keys;
            return place_file_order(d.place_nodes, keys, m);
        };
        const auto place_order = rows_of(multi_output ? IndexMode::Full : mode);
        const auto admin_place_order = multi_output ? rows_of(IndexMode::AdminOnly) : std::vector<uint32_t>{};
        const auto place = [&](size_t i) { return place_order[i]; };
        const auto admin = [](size_t i) { return uint32_t(i); };
        const auto core_tags = search_files::core(d, place_order.size(), place, d.admin_polygons.size(), admin);
        const auto core_en = search_files::core<tag_bundles::Use::CoreEn>(d, place_order.size(), place, d.admin_polygons.size(), admin);
        const auto poi_tags = search_files::poi(d);
        const auto poi_en = search_files::poi<tag_bundles::Use::PoiEn>(d);
        auto layout = d.strings_tier_bases;
        layout[STR_TIER_TAGS_POI] = search_files::tier_end(layout[STR_TIER_TAGS_CORE], core_tags.count());
        layout[STR_TIER_POI_EVERYTHING] = layout.back() = search_files::tier_end(layout[STR_TIER_TAGS_POI], poi_tags.count());
        if (run == RegionRun::Planet && cfg.everything)
            cfg.everything->write_records(base_dir + "/poi/everything", layout, d.admin_osm_ids);
        auto mode_files = [&](const std::string& dir, IndexMode selected) {
            const bool own_rows = multi_output && selected == IndexMode::AdminOnly;
            const auto& rows = own_rows ? admin_place_order : place_order;
            const auto row = [&](size_t i) { return rows[i]; };
            write_index(d, dir, selected, &layout,
                        search_files::core_importance_sources(d, rows.size(), row, d.admin_polygons.size(), admin));
            const auto all = multi_output ? search_files::names_dir(dir, ALL_NAMES_DIR) : dir;
            const auto en = search_files::names_dir(dir, EN_NAMES_DIR);
            if (own_rows) {
                // The admin dir's own tags, one tier at a time, in the
                // layout's tag tier, which they end before.
                search_files::write_core(all, search_files::core(d, rows.size(), row, d.admin_polygons.size(), admin), rows.size());
                search_files::write_core(
                    en, search_files::core<tag_bundles::Use::CoreEn>(d, rows.size(), row, d.admin_polygons.size(), admin),
                    rows.size());
            } else {
                search_files::write_core(all, core_tags, rows.size());
                search_files::write_core(en, core_en, rows.size());
            }
            search_files::write_core_importance(d, dir, rows.size(), row, d.admin_polygons.size(), admin);
            if (d.search_tags->host) {
                std::vector<uint64_t> ids;
                for (uint32_t i : rows) ids.push_back(search_files::object(d.place_osm_ids, i));
                emit_strategy2_sidecar(dir + "/place_nodes.osm_ids", {}, ids);
            }
        };
        auto write_modes = [&] {
            if (multi_output) {
                // Write all 3 modes in parallel (they read shared data, write to separate dirs)
                auto wf1 = std::async(std::launch::async, [&]{ mode_files(base_dir + "/full", IndexMode::Full); });
                auto wf2 = std::async(std::launch::async, [&]{ mode_files(base_dir + "/no-addresses", IndexMode::NoAddresses); });
                auto wf3 = std::async(std::launch::async, [&]{ mode_files(base_dir + "/admin", IndexMode::AdminOnly); });
                wf1.get(); wf2.get(); wf3.get();
            } else {
                mode_files(base_dir, mode);
            }
        };
        auto write_boundary_tiers = [&] {
            if (multi_quality) write_admin_tiers(d, base_dir);
            // A single output dir is a whole index: the exact tier's
            // geometry (lossless) beside the mode's files. --multi-output's
            // mode dirs are read beside a boundary tier.
            if (!multi_output) write_exact_admin_geometry(d, base_dir);
        };
        auto write_places = [&] {
            // The place files (place_files.h) in each mode directory.
            if (!d.place_nodes.empty()) {
                auto write_places_in = [&](const std::string& dir, IndexMode m) {
                    ensure_dir(dir);
                    write_place_files(dir, d.place_nodes, [&](uint32_t id) { return shared_record_name(d, id); }, m);
                };

                if (multi_output) {
                    write_places_in(base_dir + "/full", IndexMode::Full);
                    write_places_in(base_dir + "/no-addresses", IndexMode::NoAddresses);
                    write_places_in(base_dir + "/admin", IndexMode::AdminOnly);
                } else {
                    write_places_in(base_dir, mode);
                }
                std::cerr << "  Place nodes: " << d.place_nodes.size() << " nodes";
                if (multi_output) std::cerr << ", " << admin_place_order.size() << " in admin";
                std::cerr << std::endl;
            }
        };
        size_t landmark_count = 0;
        std::map<std::string, size_t> poi_counts{{"major", 0}, {"notable", 0}, {"all", 0}};
        auto write_admin_minimal_set = [&] {
            // Written for a region without admin polygons too: every
            // configuration of the region lists the tier's files.
            if (multi_output && !d.place_nodes.empty()) landmark_count = write_admin_minimal(d, base_dir, region_prev);
        };
        auto write_poi_tiers = [&] {
            // Write POI tier variants
            if (!d.poi_records.empty()) {
                struct PoiTierVariant {
                    const char* name;
                    uint8_t max_tier;
                };
                PoiTierVariant poi_tiers[] = {
                    {"major",   1},
                    {"notable", 2},
                    {"all",     POI_MAX_SHIPPED_TIER},
                };

                // Canonical FULL-set POI sidecar that apply_strategy2_pois
                // reads as <prev>/poi/all/poi_records.osm_ids on the next
                // build. This must contain ALL d.poi_records (not the
                // tier-filtered subset) so the IdAllocator can stabilize
                // every POI's idx — otherwise the lookup keys (osm_id) map
                // to indices in tier-filtered space, not full-set space,
                // and the next build assigns wrong slots to most POIs.
                //
                // Emit BEFORE the tier filter loop runs, into the canonical
                // /poi/all/ subdir (which apply_strategy2_pois already
                // looks for). The per-tier writes below do NOT emit their
                // own sidecars — this canonical full-set one is the single
                // source of truth.
                ensure_dir(base_dir + "/poi/all");
                emit_strategy2_sidecar(base_dir + "/poi/all/poi_records.osm_ids",
                                        d.poi_sidecar_blob, d.poi_osm_ids);
                // The rings of the multipolygons place search leaves out, of
                // this dir's records, which may hold a ring and not the
                // largest of its multipolygon (a continent's).
                const std::vector<uint32_t> secondary_rings =
                    secondary_poi_rings(d.poi_records, d.poi_osm_ids, [&](uint32_t i) {
                        const auto [at, count] = d.poi_outline(i, true);
                        return std::abs(poi_outlines::signed_area2(d.poi_vertices.data() + at, count));
                    });
                std::cerr << "  POI search rings: " << secondary_rings.size()
                          << " rings of multipolygons left out of place search" << std::endl;

                for (const auto& tier_var : poi_tiers) {
                    auto _pt = std::chrono::steady_clock::now();
                    auto _pc = CpuTicks::now();
                    const std::string tier_path = std::string("poi/") + tier_var.name;
                    std::string poi_dir = base_dir + "/" + tier_path;
                    ensure_dir(poi_dir);

                    // Filter records by tier. A tombstone keeps its bytes but
                    // only goes to the tiers that held its record, so a death
                    // never touches the files that never carried it. A record
                    // goes as the tier ships it: a water object of a category
                    // the tier doesn't ship as its water kind
                    // (poi_record_in_tier).
                    const PoiTierSelection selection =
                        select_poi_tier(d.poi_records, d.poi_sidecar_blob, tier_var.max_tier);
                    const auto& selected = selection.indices;
                    poi_counts[tier_var.name] = count_poi_features(d, selected);
                    std::vector<uint32_t> id_remap;
                    parallel_resize(id_remap, d.poi_records.size(), NO_DATA);
                    parallel_for(selected.size(), [&](size_t b, size_t e, unsigned) {
                        for (size_t k = b; k < e; k++) id_remap[selected[k]] = static_cast<uint32_t>(k);
                    });
                    // Point POI — no header / no vertices.
                    auto is_polygon = [](const PoiRecord& pr) { return pr.vertex_count > 0 && pr.vertex_offset != NO_DATA; };

                    // The files of the tier's records with one quality's
                    // outlines (poi_outlines.h), into dir: the simplified
                    // quality's (exact false) in the tier's dir, the exact
                    // quality's in its exact/ dir. Everything else of the
                    // tier both qualities share.
                    auto write_outlines = [&](const std::string& dir, bool exact) {
                        // Pack each polygon's vertices into the
                        // variable-stride byte stream (per-record
                        // VertexEncoding tag, byte_offset into vertex stream):
                        // the exact quality's on a grid that keeps every
                        // vertex as it is (plan_polygon_exact), the
                        // simplified quality's on the one its span takes.
                        std::vector<PoiRecord> filtered_records;
                        std::vector<uint8_t> filtered_vertex_bytes;
                        auto plan = [&](const NodeCoord* v, uint32_t n) {
                            return exact ? plan_polygon_exact(v, n) : plan_polygon(v, n);
                        };
                        parallel_resize(filtered_records, selected.size());
                        parallel_prefix_fill(selected.size(),
                            [&](size_t k) -> size_t {
                                if (!is_polygon(d.poi_records[selected[k]])) return 0;
                                const auto [at, count] = d.poi_outline(selected[k], exact);
                                return plan(&d.poi_vertices[at], count).bytes;
                            },
                            [&](size_t total) { parallel_resize(filtered_vertex_bytes, total); },
                            [&](size_t k, size_t offset) -> size_t {
                                auto pr = poi_record_in_tier(d.poi_records[selected[k]], tier_var.max_tier,
                                                             d.poi_water_importance.empty() ? 0 : d.poi_water_importance[selected[k]]);
                                if (std::binary_search(secondary_rings.begin(), secondary_rings.end(), selected[k]))
                                    pr.flags |= POI_FLAG_SECONDARY_RING;
                                size_t bytes = 0;
                                if (is_polygon(pr)) {
                                    const auto [at, count] = d.poi_outline(selected[k], exact);
                                    const PolygonPacking packing = plan(&d.poi_vertices[at], count);
                                    pack_polygon(filtered_vertex_bytes.data() + offset, packing, &d.poi_vertices[at], count);
                                    bytes = packing.bytes;
                                    pr.vertex_offset = static_cast<uint32_t>(offset);
                                    pr.vertex_count = count;
                                } else {
                                    pr.vertex_offset = NO_DATA;
                                    pr.vertex_count = 0;
                                }
                                filtered_records[k] = pr;
                                return bytes;
                            });

                        // Filtered cell index (preserving INTERIOR_FLAG):
                        // the exact outlines' cells, and in the simplified
                        // quality those of the records with a simplified
                        // outline by it instead. id_remap ascends and keeps
                        // the flag bit, so each table filtered stays in
                        // canonical order and repeats sit side by side. A
                        // repeat maps from an equal pair (id_remap is one to
                        // one), so comparing with the pair before finds it.
                        auto filtered = [&](const std::vector<CellItemPair>& poi_cells, bool simplified) {
                            return parallel_collect<CellItemPair>(poi_cells.size(),
                                [&](size_t i, std::vector<CellItemPair>& out) {
                                    const auto& p = poi_cells[i];
                                    uint32_t flags = p.item_id & INTERIOR_FLAG;
                                    uint32_t raw_id = p.item_id & ID_MASK;
                                    if (raw_id >= id_remap.size() || id_remap[raw_id] == NO_DATA) return;
                                    if (!exact && (d.poi_simplified_count(raw_id) != 0) != simplified) return;
                                    if (i > 0 && poi_cells[i - 1].cell_id == p.cell_id && poi_cells[i - 1].item_id == p.item_id) return;
                                    out.push_back({p.cell_id, id_remap[raw_id] | flags});
                                });
                        };
                        std::vector<CellItemPair> filtered_cells = filtered(d.sorted_poi_cells, false);
                        if (!exact) {
                            const std::vector<CellItemPair> simplified = filtered(d.sorted_poi_simplified_cells, true);
                            std::vector<CellItemPair> both(filtered_cells.size() + simplified.size());
                            std::merge(filtered_cells.begin(), filtered_cells.end(), simplified.begin(), simplified.end(),
                                       both.begin(), cell_item_less);
                            filtered_cells = std::move(both);
                        }

                        // Write files: the records as R2 and their polygons as V2
                        // blocks (poi_files.h), one record at a time.
                        {
                            std::ofstream rf(dir + "/poi_records.bin", std::ios::binary);
                            std::ofstream vf(dir + "/poi_vertices.bin", std::ios::binary);
                            poi_files::Writer w(
                                [&](const uint8_t* p, size_t n) { rf.write(reinterpret_cast<const char*>(p), static_cast<std::streamsize>(n)); },
                                [&](const uint8_t* p, size_t n) { vf.write(reinterpret_cast<const char*>(p), static_cast<std::streamsize>(n)); });
                            for (const PoiRecord& pr : filtered_records)
                                w.add(reinterpret_cast<const uint8_t*>(&pr),
                                      pr.vertex_count ? filtered_vertex_bytes.data() + pr.vertex_offset : nullptr);
                            w.finish();
                            if (!rf.flush() || !vf.flush()) throw std::runtime_error("Cannot write the POI files of " + dir);
                        }
                        write_cell_index_sorted(dir + "/poi_cells.bin", dir + "/poi_entries.bin",
                                                cell_pairs::POI, filtered_cells);

                        const std::string name = tier_path + (exact ? "/exact" : "");
                        std::cerr << "  POI " << name << ": "
                                  << filtered_records.size() << " records ("
                                  << selection.tombstones << " tombstones), "
                                  << filtered_vertex_bytes.size() << " vertex bytes, "
                                  << count_cells(filtered_cells) << " cells" << std::endl;
                        // How near the tier's logical vertex stream is to the
                        // most a patch indexes of one: a byte a record, below
                        // NO_DATA (tools/patch_format.h, FILE_RECORDS_MAX).
                        if (!filtered_records.empty())
                            std::cerr << stream_bytes_line(region + "/" + name, "poi_vertices", filtered_vertex_bytes.size(),
                                                           uint64_t{UINT32_MAX} - 1);
                    };
                    write_outlines(poi_dir, false);
                    ensure_dir(poi_dir + "/exact");
                    write_outlines(poi_dir + "/exact", true);

                    // No per-tier sidecar emission — the canonical sidecar
                    // for apply_strategy2_pois lives at base_dir/poi/all/
                    // and contains the FULL POI set (emitted above, before
                    // this loop). Per-tier sidecars would represent
                    // tier-filtered index spaces that don't match what
                    // apply_strategy2_pois operates on (the full d.poi_records
                    // array), so reading them at the next build's allocator
                    // would put records at the wrong slots.

                    // POI tier strings — only clients opting in to POI get
                    // these names, and each dir only the head of the tier
                    // that holds its POIs' names (order_poi_strings_by_record).
                    // The layout stays the build's, so string ids resolve
                    // without the mode dir; the tier's strings are its head,
                    // so the shorter file moves no id.
                    {
                        const std::string_view names = poi_dir_strings(d, tier_var.max_tier);
                        string_files::write_file(poi_dir + "/" + STR_TIER_FILENAMES[STR_TIER_POI], names.data(),
                                                 names.size());
                    }
                    search_files::write_poi(search_files::names_dir(poi_dir, ALL_NAMES_DIR), poi_tags, tier_var.max_tier, selected);
                    search_files::write_poi(search_files::names_dir(poi_dir, EN_NAMES_DIR), poi_en, tier_var.max_tier, selected);
                    const bool shipped_importance = !multi_output || tier_var.max_tier == CORE_SHIPPED_POI_TIER;
                    if (shipped_importance || d.search_tags->host) search_files::write_poi_importance(d, poi_dir, selected);
                    if (d.search_tags->host) search_files::write_host_poi(d, poi_dir, selected);
                    write_strings_layout(poi_dir, layout);
                    // Wikidata's credit, where its sitelinks ranked a live POI
                    // of the tier, and the Wikipedia importance's, where the
                    // tier's shipped importance file took a score from it; the
                    // mode dir credits the rest. A tombstone carries no flags.
                    const bool sitelinked = parallel_count(selected.size(), [&](size_t k) {
                        return (d.poi_records[selected[k]].flags & POI_FLAG_SITELINKS) != 0;
                    }) > 0;
                    const uint8_t poi_credit = (sitelinked ? ATTRIBUTION_WIKIDATA : 0) |
                                               (shipped_importance ? search_files::poi_importance_sources(d, selected) : 0);
                    if (poi_credit) write_attribution(poi_dir, poi_credit, POI_ATTRIBUTION_FILE);

                    // Write poi_meta.json (category metadata for the server)
                    write_poi_meta(poi_dir, d.poi_records, d.poi_sidecar_blob, selection);

                    // The exact dir is a whole POI dir: a client with exact
                    // boundaries holds it in place of the tier dir and
                    // patches it with its own patch, as a client patches
                    // each dir it holds (it can't patch part of one). Beside
                    // its own records, vertices, cells and entries, the
                    // tier's other client files, byte for byte.
                    for (const char* name : poi_outlines::POI_TIER_SHARED_FILES) {
                        const std::filesystem::path from = std::filesystem::path(poi_dir) / name;
                        if (std::filesystem::exists(from))
                            std::filesystem::copy_file(from, std::filesystem::path(poi_dir) / "exact" / name,
                                                       std::filesystem::copy_options::overwrite_existing);
                    }

                    log_phase(("    " + region + ": " + tier_path).c_str(), _pt, _pc);
                }
            }
        };

        auto write_water = [&] {
            // Written for a region without water too: every configuration of
            // the region that takes water lists the dirs' files.
            if (multi_output)
                std::cerr << water::write_water_dirs(d.water, base_dir, region_prev, region);
            else
                water::write_water_exact(d.water, base_dir);
        };

        // A continent's arc slots load the all set's sidecar of a previous
        // build that wrote the water dirs whether this one does or not.
        const StageCosts costs =
            stage_costs(record_bytes(d), d.water.cells.size(), multi_output ? water::previous_slots(region_prev) : 0,
                        water_arc_slots_past(water::previous_arc_slots(region_prev), water::arc_counts(d.water),
                                             multi_output),
                        cities_landmark_rows(d));
        struct Stage {
            const char* name;
            std::function<void()> write;
            uint64_t cost;
        };
        std::vector<Stage> stages = {
            {"modes", write_modes, costs.modes},
            {"boundary tiers", write_boundary_tiers, costs.admin_tiers},
            {"place files", write_places, costs.places},
            {"admin-minimal", write_admin_minimal_set, costs.admin_minimal},
            {"poi tiers", write_poi_tiers, costs.poi_tiers},
            {"water", write_water, costs.water},
        };
        auto run_stage = [&](const Stage& stage) {
            std::optional<BudgetLease> lease;
            if (budget) lease.emplace(*budget, stage.cost);
            timed_phase(std::string("    ") + region + ": " + stage.name, stage.write);
        };
        if (order == RunOrder::Serial) {
            for (const auto& stage : stages) run_stage(stage);
        } else {
            std::vector<std::future<void>> running;
            for (const auto& stage : stages)
                running.push_back(std::async(std::launch::async, [&] { run_stage(stage); }));
            for (auto& f : running) f.get();
        }

        poi_counts["landmarks"] = landmark_count;
        if (run == RegionRun::Planet && everything_count) poi_counts["everything"] = *everything_count;
        // A region carries all polygons touching its cells. Several can belong to one water object.
        const auto& objects = d.water.objects;
        std::vector<uint8_t> seen;
        if (!objects.empty()) seen.resize(size_t(*std::max_element(objects.begin(), objects.end())) + 1);
        size_t all = 0, major = 0;
        for (size_t p = 0; p < objects.size(); ++p) {
            if (seen[objects[p]]) continue;
            seen[objects[p]] = 1;
            ++all;
            major += d.water.major[p];
        }
        std::ofstream counts(base_dir + "/tier-counts.tsv");
        for (const auto& [tier, n] : poi_counts) counts << "poi_tier\t" << tier << '\t' << n << '\n';
        counts << "water\tmajor\t" << major << "\nwater\tall\t" << all << "\nwater\tall-exact\t" << all << '\n';
        counts.close();
        if (!counts) throw std::runtime_error("Cannot write tier counts for " + region);
    };

    // Postcode centroids are final before the split: a continent that
    // recomputed them from its own addr points put RU 430000 on two
    // mis-tagged Moscow addresses (Saransk's 21 fall in the asia subset).
    // They come before the strategy-2 remap, which only reorders the addr
    // points and admin polygons they read: their sums are integers, merged
    // in any order, and a point's country rests on area and code, not slot.
    if (auto* layer = cfg.everything) {
        layer->load_records(data.everything_street_names);
        free_storage(data.everything_street_names);
        data.poi_records.swap(layer->records);
        auto order = items_by_cell(data.poi_records.size(), cfg.num_threads, [&](size_t i) {
            return street_cell_of(data.poi_records[i].lat, data.poi_records[i].lng);
        });
        compute_poi_parent_polygons(data, cfg.num_threads, std::move(order), _pt, _cpu);
        data.poi_records.swap(layer->records);
        layer->admin_ids = data.admin_osm_ids;
    }
    timed_phase("    planet: postcode centroids", [&] { collect_postcode_centroids(data); });
    // The postcode grid's cells, final before the split as the centroids
    // are, of each point's country as they find it; nothing in them follows
    // a record's slot.
    timed_phase("    planet: postcode grid", [&] { collect_postcode_grid(data); });
    // Gone before the strategy-2 remap takes its budget from what the build
    // holds: the exact rings and the countries' cells never reach the remap,
    // which would have to follow them, nor the write phase.
    free_storage(data.admin_exact_rings);
    free_storage(data.admin_country_cells);

    // Strategy-2 remap for the planet region runs synchronously HERE — before
    // the planet write launches and before continent filtering reads the
    // record arrays. apply_strategy2_remaps mutates the shared ParsedData, so
    // running it inside the planet async raced filter_by_bbox_masked /
    // precompute_masks below. Continent subsets are also built from the
    // post-remap arrays this way (the schedule the racy code effectively
    // produced in practice). Its passes run at once as far as the memory the
    // host allows past what the build holds.
    const uint64_t memory_limit = memory_limit_bytes();
    {
        std::string planet_prev;
        if (!prev_output_dir.empty()) planet_prev = prev_output_dir + "/planet";
        MemoryBudget remap_budget(write_budget(memory_limit, static_cast<uint64_t>(get_rss_mb()) << 20));
        timed_phase("    planet: strategy2 remap", [&] {
            apply_strategy2_remaps(data, planet_prev, RunOrder::Concurrent, &remap_budget);
        });
        // Like the remap, before the planet write and the continent filters
        // read the records and the pool.
        timed_phase("    planet: poi names in record order", [&] { order_poi_strings_by_record(data); });
        // Cities' landmarks, picked once on the planet's final slots, before
        // the continent filters, which keep the planet's pick of the rows
        // they hold.
        if (multi_output)
            timed_phase("    planet: cities landmarks", [&] { select_cities_landmarks(data, planet_prev); });
    }
#ifdef __GLIBC__
    // The earlier phases' freed blocks sit in the malloc arenas; handed back,
    // they leave the write phase and the page cache room.
    timed_phase("    malloc trim", [] { malloc_trim(0); });
#endif

    // What runs beside what: the planet's stages (one after another) and the
    // continents share the memory the host allows past what the build holds
    // now (and the continent masks, a byte per cell pair, will), each
    // holding its estimated cost while it runs.
    const uint64_t in_use = static_cast<uint64_t>(get_rss_mb()) << 20;
    const KindValues planet_pairs = pair_counts(data);
    const uint64_t masks_bytes = generate_continents ? sum(planet_pairs) : 0;
    MemoryBudget budget(write_budget(memory_limit, in_use + masks_bytes));
    std::cerr << "Write schedule: memory limit " << (memory_limit >> 20) << " MiB, " << (in_use >> 20)
              << " MiB in use, budget " << (budget.capacity() >> 20) << " MiB" << std::endl;

    // Write planet (async, beside the continents). Its stages run at once
    // when the budget holds them beside the costliest continents that can
    // run together; else one after another, to hold memory down while
    // continent subsets build alongside.
    // The water stage keeps every slot of the previous build's water dirs,
    // and its slot allocations load the arc slots, those past today's arcs
    // among them: the all set's whether this build writes the water dirs or
    // not (a continent's arc slots load them), the major tier's only where
    // it does.
    auto water_slots_before = [&](const std::string& region) -> uint64_t {
        return multi_output && !prev_output_dir.empty() ? water::previous_slots(prev_output_dir + "/" + region) : 0;
    };
    auto water_arc_slots_before = [&](const std::string& region, const water::ArcCounts& today) -> uint64_t {
        return !prev_output_dir.empty()
                   ? water_arc_slots_past(water::previous_arc_slots(prev_output_dir + "/" + region), today, multi_output)
                   : 0;
    };
    const uint64_t planet_water_slots = water_slots_before("planet");
    const uint64_t planet_water_arc_slots = water_arc_slots_before("planet", water::arc_counts(data.water));
    // A continent holds some of the planet's landmark rows at most.
    const uint64_t planet_landmark_rows = cities_landmark_rows(data);
    const uint64_t planet_stages = stage_costs(record_bytes(data), data.water.cells.size(), planet_water_slots,
                                               planet_water_arc_slots, planet_landmark_rows)
                                       .total();

    // The planet's own write and each continent's split read the planet
    // records; the last of them to finish frees them beside the work left,
    // rather than the build's end freeing the lot on one core.
    std::atomic<size_t> data_readers{1 + (generate_continents ? kContinentCount : 0)};
    std::future<void> data_freed;
    auto done_reading = [&] {
        if (--data_readers == 0)
            data_freed = std::async(std::launch::async, [&data] { ParsedData freed = std::move(data); });
    };

    std::future<void> planet_future;
    auto write_planet = [&](uint64_t beside) {
        const RunOrder order = planet_stages + beside <= budget.capacity() ? RunOrder::Concurrent : RunOrder::Serial;
        const KindValues bytes = record_bytes(data);
        const StageCosts costs =
            stage_costs(bytes, data.water.cells.size(), planet_water_slots, planet_water_arc_slots, planet_landmark_rows);
        std::cerr << "Planet: stages " << (order == RunOrder::Serial ? "one at a time" : "at once") << " (admins "
                  << (at(bytes, RecordKind::Admins) >> 20) << " MiB, pois " << (at(bytes, RecordKind::Pois) >> 20)
                  << " MiB, waters " << (at(bytes, RecordKind::Waters) >> 20)
                  << " MiB; estimates: modes " << (costs.modes >> 20) << ", boundary tiers " << (costs.admin_tiers >> 20)
                  << ", admin-minimal " << (costs.admin_minimal >> 20) << ", poi tiers " << (costs.poi_tiers >> 20)
                  << ", water " << (costs.water >> 20) << " MiB)" << std::endl;
        planet_future = std::async(std::launch::async, [&, order]() {
            timed_phase("    planet: write", [&] {
                write_region(data, output_dir + "/planet", RegionRun::Planet, order, &budget);
            });
            done_reading();
        });
    };
    if (!generate_continents) write_planet(0);

    // Process continents with bounded concurrency, largest first.
    if (generate_continents) {
        // Pre-compute continent membership for each unique cell in sorted pairs.
        // One parallel scan replaces 8 × cell_in_bbox per cell during filtering.
        auto _pct = std::chrono::steady_clock::now();
        auto _pcc = CpuTicks::now();

        // Load continent polygons for boundary-based filtering
        auto continent_polys = get_continent_polygons();
        std::cerr << "  Loaded " << continent_polys.size() << " continent boundary polygons" << std::endl;

        // A point outside a polygon's bounding box, widened far past the ring
        // test's rounding error, is outside the polygon: no ring test there.
        struct Box { double min_lat, max_lat, min_lng, max_lng; };
        std::vector<Box> boxes;
        std::vector<std::optional<PolygonIndex>> indexes(continent_polys.size());
        for (size_t ci = 0; ci < continent_polys.size(); ci++)
            if (!continent_polys[ci].vertices.empty()) indexes[ci].emplace(continent_polys[ci].vertices);
        for (const auto& cp : continent_polys) {
            constexpr double kMargin = 1e-9;
            Box box{std::numeric_limits<double>::infinity(), -std::numeric_limits<double>::infinity(),
                    std::numeric_limits<double>::infinity(), -std::numeric_limits<double>::infinity()};
            for (const auto& [vlat, vlng] : cp.vertices) {
                box.min_lat = std::min(box.min_lat, vlat - kMargin);
                box.max_lat = std::max(box.max_lat, vlat + kMargin);
                box.min_lng = std::min(box.min_lng, vlng - kMargin);
                box.max_lng = std::max(box.max_lng, vlng + kMargin);
            }
            boxes.push_back(box);
        }

        // For each sorted pair array, build a parallel array of continent bitmasks.
        // Since pairs are sorted by cell_id, consecutive entries share the same mask.
        auto precompute_masks = [&continent_polys, &boxes, &indexes](const std::vector<CellItemPair>& sorted) -> std::vector<uint8_t> {
            if (sorted.empty()) return {};
            std::vector<uint8_t> masks(sorted.size(), 0);
            parallel_for_runs(sorted.size(), same_cell(sorted), [&](size_t begin, size_t end, unsigned) {
                for (size_t i = begin; i < end; ) {
                    uint64_t cell_id = sorted[i].cell_id;
                    S2CellId cell(cell_id);
                    S2LatLng center = cell.ToLatLng();
                    double lat = center.lat().degrees();
                    double lng = center.lng().degrees();
                    uint8_t mask = 0;
                    // Test against continent polygons (not bboxes)
                    for (size_t ci = 0; ci < continent_polys.size() && ci < 8; ci++) {
                        const Box& box = boxes[ci];
                        if (lat < box.min_lat || lat > box.max_lat || lng < box.min_lng || lng > box.max_lng) continue;
                        if (indexes[ci] && indexes[ci]->contains(lat, lng))
                            mask |= (1u << ci);
                    }
                    while (i < end && sorted[i].cell_id == cell_id) {
                        masks[i] = mask;
                        i++;
                    }
                }
            });
            return masks;
        };

        // Precompute masks for every sorted-pair array we'll filter through
        // filter_by_bbox_masked: ways, addrs, interps, POIs, and place nodes.
        auto way_masks = std::async(std::launch::async, [&]{ return precompute_masks(data.sorted_way_cells); });
        auto addr_masks = std::async(std::launch::async, [&]{ return precompute_masks(data.sorted_addr_cells); });
        auto interp_masks = std::async(std::launch::async, [&]{ return precompute_masks(data.sorted_interp_cells); });
        auto poi_masks = std::async(std::launch::async, [&]{ return precompute_masks(data.sorted_poi_cells); });
        auto poi_simplified_masks =
            std::async(std::launch::async, [&] { return precompute_masks(data.sorted_poi_simplified_cells); });
        auto place_masks = std::async(std::launch::async, [&]{ return precompute_masks(data.sorted_place_cells); });
        // The water cell index's: a continent's bit where it holds the
        // entry's cell or one around it, by its polygon or else its box, as
        // the admin cell indexes' split routes them (admin_cell_routed). The
        // schedule sizes each share by it and the split keeps those entries.
        auto water_masks = std::async(std::launch::async, [&] {
            return water::routed_cell_masks(data.water.cells, std::min<size_t>(kContinentCount, 8),
                                            [&](size_t c, uint64_t cell) {
                const PolygonIndex* polygon = c < indexes.size() && indexes[c] ? &*indexes[c] : nullptr;
                return cell_in_continent(cell, kContinents[c], polygon);
            });
        });
        auto way_continent_masks = way_masks.get();
        auto addr_continent_masks = addr_masks.get();
        auto interp_continent_masks = interp_masks.get();
        auto poi_continent_masks = poi_masks.get();
        auto poi_simplified_continent_masks = poi_simplified_masks.get();
        auto place_continent_masks = place_masks.get();
        auto water_continent_masks = water_masks.get();

        log_phase("Pre-compute continent masks", _pct, _pcc);

        // Each continent's cell pairs by kind; most first, so the biggest
        // subset (Europe, whose bbox is small) doesn't start last and finish
        // alone.
        std::vector<KindValues> continent_pairs(kContinentCount, KindValues{});
        const std::pair<RecordKind, const std::vector<uint8_t>*> kind_masks[] = {
            {RecordKind::Ways, &way_continent_masks}, {RecordKind::Addrs, &addr_continent_masks},
            {RecordKind::Interps, &interp_continent_masks}, {RecordKind::Pois, &poi_continent_masks},
            {RecordKind::Pois, &poi_simplified_continent_masks}, {RecordKind::Places, &place_continent_masks},
            {RecordKind::Waters, &water_continent_masks}};
        for (const auto& [kind, masks] : kind_masks) {
            std::vector<std::array<uint64_t, 8>> counts(parallel_threads(), std::array<uint64_t, 8>{});
            parallel_for(masks->size(), [&](size_t begin, size_t end, unsigned w) {
                for (size_t i = begin; i < end; i++)
                    for (size_t c = 0; c < 8; c++) counts[w][c] += ((*masks)[i] >> c) & 1u;
            });
            for (const auto& per_worker : counts)
                for (size_t c = 0; c < kContinentCount && c < 8; c++) at(continent_pairs[c], kind) += per_worker[c];
        }
        // What each continent's share of the water layer holds: a polygon of
        // its cells comes whole, with its arcs.
        std::vector<water::ArcCounts> water_share_arcs;
        const std::vector<uint64_t> water_shares = water::share_bytes(
            data.water, water_continent_masks, std::min<size_t>(kContinentCount, 8), &water_share_arcs);
        std::vector<size_t> continent_order(kContinentCount);
        std::iota(continent_order.begin(), continent_order.end(), 0u);
        std::stable_sort(continent_order.begin(), continent_order.end(), [&](size_t a, size_t b) {
            return sum(continent_pairs[a]) > sum(continent_pairs[b]);
        });

        // Cap at 3 so the cores stay shared with the planet's stages; the
        // budget may hold fewer. A continent whose cost doesn't fit beside
        // what runs waits, and a later one that fits goes ahead of it; one
        // that doesn't fit the budget even alone runs alone, its steps one
        // after another.
        unsigned max_concurrent = std::max(1u, std::min(3u,
            std::thread::hardware_concurrency() / 8));
        const KindValues planet_bytes = record_bytes(data);
        const KindValues planet_counts = record_counts(data);
        // The water split marks every planet water polygon and arc.
        const uint64_t planet_water_polygons = data.water.size(),
                       planet_water_arcs = data.water.arcs.set(ArcSet::Full).arcs();
        struct ContinentRun {
            size_t continent;
            RegionCost cost;
        };
        std::vector<ContinentRun> pending;
        for (size_t c : continent_order) {
            const KindValues bytes = continent_share(planet_bytes, planet_pairs, continent_pairs[c],
                                                     c < water_shares.size() ? water_shares[c] : 0);
            const KindValues counts = continent_share(planet_counts, planet_pairs, continent_pairs[c]);
            const uint64_t filter_bytes =
                filter_cost(planet_counts, continent_pairs[c], planet_water_polygons, planet_water_arcs);
            // Its write runs without a budget (run_continent), so its
            // reservation holds every stage, the boundary tiers and the
            // admin-minimal dir included.
            pending.push_back({c, continent_cost(bytes, counts, filter_bytes, budget.capacity(),
                                                 at(continent_pairs[c], RecordKind::Waters),
                                                 water_slots_before(kContinents[c].name),
                                                 water_arc_slots_before(kContinents[c].name,
                                                                        c < water_share_arcs.size() ? water_share_arcs[c]
                                                                                                    : water::ArcCounts{}),
                                                 planet_landmark_rows)});
        }
        // A continent past the budget even with its steps one after another
        // goes last, once nothing else reads the planet records: its split
        // frees them kind by kind as it copies them, so the two never stand
        // whole at once.
        std::optional<ContinentRun> consumer;
        auto costliest_run = std::max_element(pending.begin(), pending.end(),
            [](const ContinentRun& a, const ContinentRun& b) { return a.cost.bytes < b.cost.bytes; });
        if (costliest_run != pending.end() && costliest_run->cost.bytes > budget.capacity()) {
            consumer = *costliest_run;
            pending.erase(costliest_run);
        }
        std::vector<uint64_t> costliest;
        for (const auto& run : pending) costliest.push_back(run.cost.bytes);
        std::sort(costliest.begin(), costliest.end(), std::greater<uint64_t>());
        costliest.resize(std::min<size_t>(costliest.size(), max_concurrent));
        write_planet(std::accumulate(costliest.begin(), costliest.end(), uint64_t(0)));
        std::cerr << "Processing " << kContinentCount << " continents ("
                  << max_concurrent << " concurrent, largest first)..." << std::endl;

        auto run_continent = [&](const ContinentRun& run, PlanetRecords records) {
            const auto& continent = kContinents[run.continent];
            auto _ct = std::chrono::steady_clock::now();
            auto _cc = CpuTicks::now();
            std::cerr << "Continent: " << continent.name << " (start, "
                      << (run.cost.order == RunOrder::Serial ? "steps one at a time" : "steps at once")
                      << (records == PlanetRecords::Consume ? ", last, freeing the planet records" : "")
                      << ", ~" << (run.cost.bytes >> 20) << " MiB)..." << std::endl;
            uint8_t cbit = 1u << run.continent;
            const auto* poly = (run.continent < continent_polys.size() && !continent_polys[run.continent].vertices.empty())
                ? &continent_polys[run.continent].vertices : nullptr;
            auto subset = filter_by_bbox_masked(data, continent, cbit,
                way_continent_masks, addr_continent_masks, interp_continent_masks,
                poi_continent_masks, poi_simplified_continent_masks, place_continent_masks, water_continent_masks,
                poly, records);
            done_reading();
            log_phase(("  " + std::string(continent.name) + ": filter").c_str(), _ct, _cc);
            write_region(subset, output_dir + "/" + continent.name, RegionRun::Continent, run.cost.order, nullptr);
            log_phase(("  " + std::string(continent.name) + ": total").c_str(), _ct, _cc);
        };

        std::atomic<unsigned> active{0};
        std::mutex cv_mutex;
        std::condition_variable cv;
        std::vector<std::future<void>> futures;

        while (!pending.empty()) {
            {
                std::unique_lock<std::mutex> lock(cv_mutex);
                cv.wait(lock, [&]{ return active.load() < max_concurrent; });
            }
            std::vector<uint64_t> costs;
            for (const auto& run : pending) costs.push_back(run.cost.bytes);
            const size_t pick = budget.acquire_first(costs);
            const ContinentRun run = pending[pick];
            pending.erase(pending.begin() + static_cast<std::ptrdiff_t>(pick));
            active.fetch_add(1);

            auto launch = [&] { return std::async(std::launch::async, [&, run]() {
                // Frees the slot and the budget however the continent ends,
                // so the loop above never waits on a failed one.
                struct Done {
                    std::atomic<unsigned>& active;
                    std::mutex& mtx;
                    std::condition_variable& cv;
                    ~Done() {
                        {
                            std::lock_guard<std::mutex> lk(mtx);
                            active.fetch_sub(1);
                        }
                        cv.notify_one();
                    }
                } done{active, cv_mutex, cv};
                BudgetLease lease(budget, run.cost.bytes, std::adopt_lock);
                run_continent(run, PlanetRecords::Keep);
            }); };
            try {
                futures.push_back(launch());
            } catch (...) {
                // No thread holds the slot or the budget (std::async could not
                // start one): hand both back, or later waits never end.
                budget.release(run.cost.bytes);
                active.fetch_sub(1);
                throw;
            }
        }
        for (auto& f : futures) f.get();
        if (consumer) {
            planet_future.wait();
#ifdef __GLIBC__
            // What the other regions freed sits in the malloc arenas.
            timed_phase("    malloc trim", [] { malloc_trim(0); });
#endif
            run_continent(*consumer, PlanetRecords::Consume);
        }
    }

    // Wait for planet write if not already done
    planet_future.get();
    if (data_freed.valid()) data_freed.get();
    log_phase("All index writing (total)", _pt, _cpu);
}

// Deterministically sort/reorder/dedup/remap all data so the same input yields
// the same on-disk byte layout regardless of thread scheduling (enables patching).
// The POI side arrays and sitelinks serve only the POI step: taken by value,
// they are gone before the write phase.
static void reorder_deterministically(ParsedData& data, std::vector<float> poi_elevations,
                std::vector<uint32_t> poi_qids, std::vector<QidSitelinks> sitelinks_data,
                std::vector<CellItemPair>& island_selection_cells) {
    std::cerr << "Deterministic ordering..." << std::endl;
    auto _st = std::chrono::steady_clock::now();
    auto _sc = CpuTicks::now();

    // 1. Partition the string pool into per-consumer tiers, sort
    //    alphabetically within each tier, and rewrite all record
    //    offsets to the new globally-contiguous layout.  Shared
    //    helper so continent_filter can re-run this on per-continent
    //    subsets with their own flat pool.
    {
        partition_strings_into_tiers(data);
        std::cerr << "  String pool partitioned into tiers:" << std::endl;
        for (size_t t = 0; t < STR_TIER_COUNT; t++) {
            size_t tier_size = data.strings_tiers[t].size();
            std::cerr << "    " << STR_TIER_NAMES[t] << ": "
                      << (tier_size / (1024*1024)) << " MiB" << std::endl;
        }
    }
    log_phase("  Sort strings", _st, _sc);

    // Interps share no data with the other steps, and tied TIGER duplicates
    // can force their sort onto one core, so they sort beside them.
    auto interps_sorted = std::async(std::launch::async, [&data] {
        auto start = std::chrono::steady_clock::now();
        reorder_interps(data);
        return std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    });
    // What each step may hold beyond its inputs: the memory the host allows
    // past what the build holds as it starts.
    const uint64_t memory_limit = memory_limit_bytes();
    auto headroom = [&] { return write_budget(memory_limit, static_cast<uint64_t>(get_rss_mb()) << 20); };
    if (ordering_cost(data) <= headroom()) {
        // The steps share only parents: the ways remap the addr points'
        // parent ways once the addrs have sorted on them, and the admins
        // remap the parents the ways, POIs and places hold, a value remap
        // that commutes with their reorders and keeps the equalities their
        // dedups test. With room for all their buffers at once, the addrs,
        // ways, POIs and places sort side by side.
        std::vector<uint32_t> way_old_to_new;
        auto ways = std::async(std::launch::async, [&] { way_old_to_new = sort_ways(data); });
        auto pois = std::async(std::launch::async, [&] {
            reorder_pois(data, poi_elevations, poi_qids, sitelinks_data);
        });
        auto places = std::async(std::launch::async, [&] { reorder_place_nodes(data); });
        reorder_addr_points(data);
        ways.get();
        pois.get();
        places.get();
        remap_parent_ways(data, way_old_to_new);
        log_phase("  Sort addr_points, ways, POIs and place nodes at once", _st, _sc);
        reorder_admin_polygons(data, 0, &island_selection_cells);
        log_phase("  Sort admin", _st, _sc);
    } else {
        reorder_addr_points(data, 0, headroom());
        log_phase("  Sort addr_points", _st, _sc);
        reorder_ways(data, 0, headroom());
        log_phase("  Sort ways", _st, _sc);
        reorder_admin_polygons(data, 0, &island_selection_cells);
        log_phase("  Sort admin", _st, _sc);
        reorder_pois(data, poi_elevations, poi_qids, sitelinks_data, 0, headroom());
        log_phase("  Sort POIs", _st, _sc);
        reorder_place_nodes(data);
        log_phase("  Sort place nodes", _st, _sc);
    }
    double interps_seconds = interps_sorted.get();
    std::cerr << "  Interps took " << std::fixed << std::setprecision(1) << interps_seconds
              << "s beside the other steps" << std::endl;
    log_phase("  Sort interps (wait)", _st, _sc);
}

// Records a parse merge copies per parallel_for_parts range.
static constexpr size_t kMergeGrain = size_t(1) << 16;

// Where each parse thread's records start once the merge lays the threads'
// buffers back to back, in thread order, with the total last.
template <class Locals, class SizeOf>
static std::vector<size_t> local_offsets(const Locals& locals, SizeOf size_of) {
    std::vector<size_t> at{0};
    for (const auto& local : locals) at.push_back(at.back() + size_of(local));
    return at;
}

// Copies each parse thread's buffer(local) into `out` from `base` on, in
// thread order, on every core, then frees the buffers. `out` must hold them.
template <class T, class Locals, class Buffer>
static void copy_locals(std::vector<T>& out, size_t base, Locals& locals, Buffer buffer) {
    const auto at = local_offsets(locals, [&](const auto& local) { return buffer(local).size(); });
    parallel_for_parts(at, kMergeGrain, [&](size_t k, size_t begin, size_t end, size_t to) {
        const auto& b = buffer(locals[k]);
        std::copy(b.begin() + begin, b.begin() + end, out.begin() + base + to);
    });
    parallel_for_each(locals.size(), [&](size_t k, unsigned) { free_storage(buffer(locals[k])); });
}

// Grows `out` by the parse threads' buffer(local) sizes on a thread of its
// own: growing zero-fills on one core, seconds for the largest merge
// targets, which then pass beside the merges before theirs. Returns `out`'s
// size before, where copy_locals puts the buffers once get() returns.
template <class T, class Locals, class Buffer>
static std::pair<size_t, std::future<void>> grow_beside(std::vector<T>& out, const Locals& locals, Buffer buffer) {
    const size_t n = local_offsets(locals, [&](const auto& local) { return buffer(local).size(); }).back();
    return {out.size(), std::async(std::launch::async, [&out, n] { grow_by(out, n); })};
}

// A way's tags as the water layer reads them (water::object_tags).
static water::ObjectTags water_way_tags(const WayTags& t) {
    return water::object_tags([&](const char* key) -> const char* {
        if (std::strcmp(key, "natural") == 0) return t.natural;
        if (std::strcmp(key, "water") == 0) return t.water;
        if (std::strcmp(key, "waterway") == 0) return t.waterway;
        if (std::strcmp(key, "landuse") == 0) return t.landuse;
        if (std::strcmp(key, "name") == 0) return t.name;
        if (std::strcmp(key, "name:en") == 0) return t.name_en;
        if (std::strcmp(key, "wikidata") == 0) return t.wikidata;
        return nullptr;
    });
}

// Whether the water layer reads a way: a member of a water area relation
// (`member`), a stream of a waterway relation (collect_water_relations)
// whatever its own waterway tag (`in_waterway`), a waterway=river or canal
// way with a name, or a closed way in scope (`closed()`, which decodes its
// refs, asked only then). The node pre-scan and the way pass apply it
// alike.
template <class Closed>
static bool water_way_wanted(const WayTags& t, bool member, bool in_waterway, Closed closed) {
    if (member || in_waterway) return true;
    if (water::is_naming_waterway(t.waterway) && ((t.name && *t.name) || (t.name_en && *t.name_en))) return true;
    return (t.natural || t.landuse || t.waterway) && water::in_scope(water_way_tags(t)) && closed();
}

// The water layer's relations of a block: the areas in scope, and the named
// waterway=river or canal relations, which name river areas, with their
// member ways of the river's streams: the roles main_stream and side_stream,
// and none (an older main stream). A tributary, a spring or a riverbank's
// outline (riverbank, waterbody) names no area for it.
static void collect_water_relations(const PbfBlock& block, std::vector<water::CollectedArea>& areas,
                                    std::vector<water::CollectedWaterway>& waterways) {
    for (const auto& rel : block.relations) {
        const char* w_type = rel.tag("type");
        auto tag = [&](const char* key) { return rel.tag(key); };
        if (is_area_relation_type(w_type)) {
            water::ObjectTags tags = water::object_tags(tag);
            if (!water::in_scope(tags)) continue;
            water::CollectedArea area;
            area.id = rel.id;
            area.tags = std::move(tags);
            for (size_t mi = 0; mi < rel.members.size(); mi++)
                if (rel.members[mi].type == 'w') area.members.emplace_back(rel.members[mi].ref, rel.member_role(mi));
            if (!area.members.empty()) areas.push_back(std::move(area));
        } else if (w_type && std::strcmp(w_type, "waterway") == 0 && water::is_naming_waterway(rel.tag("waterway"))) {
            const char* w_name = rel.tag("name");
            const char* w_name_en = rel.tag("name:en");
            if (w_name && !*w_name) w_name = nullptr;
            if (w_name_en && !*w_name_en) w_name_en = nullptr;
            if (!w_name && !w_name_en) continue;
            water::CollectedWaterway way;
            way.id = rel.id;
            way.name = w_name_en ? w_name_en : w_name;
            way.local_name = w_name ? w_name : w_name_en;
            way.english = w_name_en != nullptr;
            way.qid = water::qid_of(rel.tag("wikidata"));
            for (size_t mi = 0; mi < rel.members.size(); mi++) {
                if (rel.members[mi].type != 'w') continue;
                const std::string& role = rel.member_role(mi);
                if (role.empty() || role == "main_stream" || role == "side_stream") way.ways.push_back(rel.members[mi].ref);
            }
            if (!way.ways.empty()) waterways.push_back(std::move(way));
        }
    }
}

static void collect_island_relations(const PbfBlock& block, std::vector<water::CollectedArea>& areas) {
    for (const auto& rel : block.relations) {
        const auto kind = land::island_kind(rel.tag("place"));
        if (!kind || !rel.tag("type") || std::strcmp(rel.tag("type"), "multipolygon") != 0) continue;
        const char* name = rel.tag("name:en");
        if (!name || !*name) name = rel.tag("name");
        if (!name || !*name) continue;
        water::CollectedArea area;
        area.id = rel.id;
        area.tags.code = kind;
        area.tags.name = name;
        for (size_t i = 0; i < rel.members.size(); ++i)
            if (rel.members[i].type == 'w') area.members.emplace_back(rel.members[i].ref, rel.member_role(i));
        areas.push_back(std::move(area));
    }
}

// An admin boundary that had polygons in the previous build and builds none
// today (admin_carry.h): a boundary=administrative relation whose rings
// don't assemble, or a named administrative way that is no closed ring of
// valid nodes now. What its carried polygons take: today's tags.
struct CarryCandidate {
    uint64_t boundary = 0;  // relation_boundary_id or way_boundary_id
    std::string name;
    uint8_t admin_level = 0;
    std::string country_code;
    uint8_t place_type_override = 0;
    uint8_t own_place_value = 0;
    uint8_t flags = 0;
    // A closed way's link tags (a relation's are in admin_tags whatever it builds).
    std::optional<AdminTags> tags;
};

// The country of a level 2 boundary with polygons now (assembled or carried)
// whose exact rings hold each point (inside its outer ring, in none of its
// holes; the lowest polygon of several), 0 for none: what carried.json names
// as the country of a carried boundary whose tags give none (a state's).
static std::vector<uint16_t> countries_at(const ParsedData& data, const std::vector<std::optional<PackedLocation>>& points) {
    std::vector<uint16_t> out(points.size(), 0);
    if (std::none_of(points.begin(), points.end(), [](const auto& p) { return p.has_value(); })) return out;
    const AdminExactRings& exact = data.admin_exact_rings;
    std::vector<std::pair<uint32_t, ExactRingBox>> outers;
    for (uint32_t pid = 0; pid < data.admin_polygons.size(); pid++) {
        const AdminPolygon& poly = data.admin_polygons[pid];
        if (poly.admin_level != 2 || poly.country_code == 0 || exact.polygons[pid].ring_count == 0) continue;
        const RingSpan& outer = exact.rings_of(pid)[0];
        outers.push_back({pid, exact_ring_box(exact.vertices.data() + outer.begin, outer.count)});
    }
    for (size_t k = 0; k < points.size(); k++) {
        if (!points[k]) continue;
        for (const auto& [pid, box] : outers) {
            if (exact_ring_box_excludes(box, *points[k])) continue;
            const RingSpan* rings = exact.rings_of(pid);
            auto holds = [&](uint32_t r) {
                return exact_ring_contains(exact.vertices.data() + rings[r].begin, rings[r].count, *points[k]);
            };
            bool inside = holds(0);
            for (uint32_t r = 1; inside && r < exact.polygons[pid].ring_count; r++) inside = !holds(r);
            if (inside) {
                out[k] = data.admin_polygons[pid].country_code;
                break;
            }
        }
    }
    return out;
}

// Admin carry-over (admin_carry.h): each candidate that no input built gets
// the previous build's polygons, with the same relation id and ring index or
// way id, its exact rings and today's tags; then the boundaries carried and
// lost go to stderr as ADMIN_CHECK lines, and the carry record and
// carried.json into output_dir.
static void carry_admin_boundaries(ParsedData& data, const admin_carry::Source& source,
                                   std::vector<CarryCandidate> candidates, const std::string& output_dir,
                                   uint32_t build_date) {
    using namespace admin_carry;
    Report report;
    report.build_date = build_date;
    report.carry_on = source.on();
    report.status = source.status();
    report.previous_known = source.knows_previous();
    auto boundaries_now = [&] {
        std::vector<uint64_t> out(data.admin_osm_ids.size());
        for (size_t p = 0; p < out.size(); p++) out[p] = admin_boundary_id(data.admin_osm_ids[p]);
        std::sort(out.begin(), out.end());
        out.erase(std::unique(out.begin(), out.end()), out.end());
        return out;
    };
    auto has = [](const std::vector<uint64_t>& v, uint64_t b) { return std::binary_search(v.begin(), v.end(), b); };
    const std::vector<uint64_t> built = boundaries_now();
    std::stable_sort(candidates.begin(), candidates.end(),
                     [](const CarryCandidate& a, const CarryCandidate& b) { return a.boundary < b.boundary; });
    candidates.erase(std::unique(candidates.begin(), candidates.end(),
                                 [](const CarryCandidate& a, const CarryCandidate& b) { return a.boundary == b.boundary; }),
                     candidates.end());
    std::vector<uint64_t> carried;
    std::vector<std::optional<PackedLocation>> inside;  // in each carried boundary of no country of its own
    for (CarryCandidate& c : candidates) {
        if (has(built, c.boundary)) continue;  // another input built it
        ReportBoundary r;
        r.boundary = c.boundary;
        r.name = c.name;
        r.level = c.admin_level;
        r.country_code = c.country_code.size() >= 2 ? pack_tag_country_code(c.country_code[0], c.country_code[1]) : 0;
        if (!source.on()) {
            r.reason = "uncarried";
            report.lost.push_back(std::move(r));
            continue;
        }
        std::vector<PrevPolygon> polygons;
        try {
            polygons = source.polygons(c.boundary);
        } catch (const std::exception& e) {
            std::cerr << ("  WARN: no carry of " + std::string(boundary_type(c.boundary)) + " " +
                          std::to_string(boundary_osm_id(c.boundary)) + " '" + c.name + "': " + e.what() + "\n");
            r.reason = "undecodable";
            report.lost.push_back(std::move(r));
            continue;
        }
        const char* cc = c.country_code.empty() ? nullptr : c.country_code.c_str();
        for (PrevPolygon& p : polygons) {
            if (c.tags) {
                // A closed way: its one ring, as the way pass adds one.
                add_admin_polygon(data, p.rings[0], c.name.c_str(), c.admin_level, cc, c.place_type_override,
                                  boundary_osm_id(c.boundary));
                data.admin_polygons.back().own_place_value = c.own_place_value;
                continue;
            }
            const uint32_t pid = static_cast<uint32_t>(data.admin_polygons.size());
            std::vector<std::vector<PackedLocation>> holes(std::make_move_iterator(p.rings.begin() + 1),
                                                           std::make_move_iterator(p.rings.end()));
            data.admin_exact_rings.append(p.rings[0], holes);
            AdminPolygon poly{};
            poly.name_id = data.string_pool.intern(c.name);
            poly.admin_level = c.admin_level;
            poly.place_type_override = c.place_type_override;
            poly.own_place_value = c.own_place_value;
            poly.flags = c.flags;
            poly.area = data.admin_exact_rings.area(pid);
            poly.country_code = r.country_code;
            data.admin_polygons.push_back(poly);
            data.admin_osm_ids.push_back(admin_ring_id(boundary_osm_id(c.boundary), p.ring_index));
        }
        if (c.tags) data.admin_tags.push_back(std::move(*c.tags));
        r.polygons = static_cast<uint32_t>(polygons.size());
        inside.push_back(r.country_code ? std::nullopt : admin_carry::point_in_ring(polygons[0].rings[0]));
        const RecordEntry* before = source.carried_before(c.boundary);
        r.since = before ? before->since : build_date;
        r.builds = before ? before->builds + 1 : 1;
        carried.push_back(c.boundary);
        report.carried.push_back(std::move(r));
    }

    const std::vector<uint16_t> countries = countries_at(data, inside);
    for (size_t k = 0; k < report.carried.size(); k++)
        if (!report.carried[k].country_code) report.carried[k].country_code = countries[k];

    // Lost: of the previous build's admin boundaries, those with no polygon
    // now, carried or not (a candidate not carried is already listed).
    const std::vector<uint64_t> now = boundaries_now();
    if (source.knows_previous()) {
        std::vector<uint64_t> listed;
        for (const ReportBoundary& r : report.lost) listed.push_back(r.boundary);
        std::sort(listed.begin(), listed.end());
        for (const PrevBoundary& b : source.boundaries()) {
            if (b.level < 2 || b.level > kMaxBoundaryLevel || has(now, b.boundary) || has(listed, b.boundary)) continue;
            ReportBoundary r;
            r.boundary = b.boundary;
            r.level = b.level;
            r.country_code = b.country_code;
            r.reason = "gone";
            report.lost.push_back(std::move(r));
        }
    }
    std::sort(report.lost.begin(), report.lost.end(),
              [](const ReportBoundary& a, const ReportBoundary& b) { return a.boundary < b.boundary; });
    for (const ReportBoundary& r : report.lost) report.lost_count[r.level & 15]++;

    // Today's boundaries by level (each its first polygon's), and the level 2
    // to 4 relations among them.
    std::sort(carried.begin(), carried.end());
    std::vector<std::pair<uint64_t, uint32_t>> first_polygon(data.admin_osm_ids.size());
    for (size_t p = 0; p < first_polygon.size(); p++)
        first_polygon[p] = {admin_boundary_id(data.admin_osm_ids[p]), static_cast<uint32_t>(p)};
    std::sort(first_polygon.begin(), first_polygon.end());
    for (size_t k = 0; k < first_polygon.size(); k++) {
        if (k > 0 && first_polygon[k].first == first_polygon[k - 1].first) continue;
        const auto [boundary, p] = first_polygon[k];
        const AdminPolygon& poly = data.admin_polygons[p];
        if (poly.admin_level < 2 || poly.admin_level > kMaxBoundaryLevel) continue;
        (has(carried, boundary) ? report.carried_count : report.assembled)[poly.admin_level]++;
        if (poly.admin_level > 4 || std::string(boundary_type(boundary)) != "relation") continue;
        ReportBoundary r;
        r.boundary = boundary;
        r.name = data.string_pool.data().data() + poly.name_id;
        r.level = poly.admin_level;
        r.country_code = poly.country_code;
        report.boundaries.push_back(std::move(r));
    }

    std::cerr << check_lines(report);
    ensure_dir(output_dir);
    write_record(output_dir + "/" + kRecordFile, record_of(report));
    const std::string json = report_json(report);
    write_binary_file(output_dir + "/" + kReportFile, json.data(), json.size());
}

// Whether an argument reads as the scale list --multi-quality once took
// (0,0.2,0.5): digits, dots and commas.
static bool is_scale_list(const char* arg) {
    if (!*arg) return false;
    for (const char* c = arg; *c; c++)
        if (!std::isdigit(static_cast<unsigned char>(*c)) && *c != '.' && *c != ',') return false;
    return true;
}

static int run(int argc, char* argv[]) {
    if (argc < 2) {
        std::cerr << "Usage: build-index <output-dir> <input.osm.pbf> [options]" << std::endl;
        std::cerr << "  <output-dir> must be new or empty" << std::endl;
        std::cerr << "  Without --multi-output each region's dir is one whole index: the mode's files," << std::endl;
        std::cerr << "  the admin geometry at the exact tier and <region>/water/ (the water layer's exact tier)"
                  << std::endl;
        std::cerr << std::endl;
        std::cerr << "Options:" << std::endl;
        std::cerr << "  --street-level N       S2 cell level for streets (default: 17)" << std::endl;
        std::cerr << "  --admin-level N        S2 cell level for admin (default: 10)" << std::endl;
        std::cerr << "  --max-admin-level N    Only include admin levels <= N" << std::endl;
        std::cerr << "  --multi-output         Write full, no-addresses, admin-only indexes (needs --multi-quality)" << std::endl;
        std::cerr << "  --continents           Also generate per-continent indexes" << std::endl;
        std::cerr << "  --mode <mode>          Index mode: full, no-addresses, admin-only (default: full)" << std::endl;
        std::cerr << "  --poi-everything       Build the planet POI tier with full feature geometry" << std::endl;
        std::cerr << "  --host-data            Write search host sidecars and row maps" << std::endl;
        std::cerr << "  --multi-quality        Write the boundary tiers: quality/simplified and quality/exact" << std::endl;
        std::cerr << "  --tiger-data <path>          Load TIGER address data (tar.gz or directory of CSVs)" << std::endl;
        std::cerr << "  --external-postcodes <path>  Load GeoNames postcode centroids (CSV or .csv.gz)" << std::endl;
        std::cerr << "  --wikidata-sitelinks <path>  Load QID→sitelinks binary for POI importance" << std::endl;
        std::cerr << "  --wikimedia-importance <path>   Load Wikimedia importance (Nominatim TSV or TSV.gz)" << std::endl;
        std::cerr << "  --secondary-importance <path>   Load secondary importance (Nominatim SQL or SQL.gz, with --host-data)" << std::endl;
        std::cerr << "  --rank-dump <path>           Write how each boundary and place area came to its rank (TSV)" << std::endl;
        std::cerr << "  --postal-places <path>       GeoNames' US postal place names for postal_cities.bin (TSV or .gz)" << std::endl;
        std::cerr << "  --prev-postal-cities <path>  Yesterday's postal_cities.bin, whose names keep a margin" << std::endl;
        std::cerr << "  --dump-postal-votes <path>   Write each ZIP's postal city votes as TSV" << std::endl;
        std::cerr << "  --marine <path>              Load the seas and oceans (tools/marine_import.py) into the water layer"
                  << std::endl;
        return 1;
    }

    std::string output_dir = argv[1];
    std::vector<std::string> input_files;
    std::string wikidata_sitelinks_path;
    std::string wikimedia_importance_path, secondary_importance_path;
    std::string tiger_data_path;
    std::string external_postcodes_path;
    std::string postal_places_path, prev_postal_cities_path, postal_votes_dump_path;
    std::string marine_path;
    // strategy-2: previous build's output root, used to read
    // <prev_dir>/<region>/<variant>/*.osm_ids sidecars and assign
    // the same dense IDs to records carried over from the previous
    // build. Empty means "fresh start, no stable IDs".
    std::string prev_output_dir;
    // The build's date (--build-date YYYY-MM-DD): the date the carry record
    // and carried.json give a boundary first carried today (admin_carry.h).
    uint32_t build_date = 0;
    std::string rank_dump;
    bool host_data = false;
    std::unique_ptr<EverythingLayer> everything;
    bool multi_output = false;
    bool generate_continents = false;
    IndexMode mode = IndexMode::Full;
    bool multi_quality = false;

    for (int i = 2; i < argc; i++) {
        std::string arg = argv[i];
        if (arg == "--street-level" && i + 1 < argc) {
            kStreetCellLevel = std::atoi(argv[++i]);
        } else if (arg == "--admin-level" && i + 1 < argc) {
            kAdminCellLevel = std::atoi(argv[++i]);
        } else if (arg == "--max-admin-level" && i + 1 < argc) {
            kMaxAdminLevel = std::atoi(argv[++i]);
        } else if (arg == "--multi-output") {
            multi_output = true;
        } else if (arg == "--continents") {
            generate_continents = true;
        } else if (arg == "--poi-everything") {
            everything = std::make_unique<EverythingLayer>();
        } else if (arg == "--host-data") {
            host_data = true;
        } else if (arg == "--multi-quality") {
            multi_quality = true;
            if (i + 1 < argc && is_scale_list(argv[i + 1])) {
                std::cerr << "Error: --multi-quality takes no scale list ('" << argv[i + 1]
                          << "'): it writes the boundary tiers, quality/simplified and quality/exact" << std::endl;
                return 1;
            }
        } else if (arg == "--mode" && i + 1 < argc) {
            std::string mode_str = argv[++i];
            if (mode_str == "full") {
                mode = IndexMode::Full;
            } else if (mode_str == "no-addresses") {
                mode = IndexMode::NoAddresses;
            } else if (mode_str == "admin-only") {
                mode = IndexMode::AdminOnly;
            } else {
                std::cerr << "Error: unknown mode '" << mode_str << "'" << std::endl;
                return 1;
            }
        } else if (arg == "--wikidata-sitelinks" && i + 1 < argc) {
            wikidata_sitelinks_path = argv[++i];
        } else if (arg == "--wikimedia-importance" && i + 1 < argc) {
            wikimedia_importance_path = argv[++i];
        } else if (arg == "--secondary-importance" && i + 1 < argc) {
            secondary_importance_path = argv[++i];
        } else if (arg == "--tiger-data" && i + 1 < argc) {
            tiger_data_path = argv[++i];
        } else if (arg == "--external-postcodes" && i + 1 < argc) {
            external_postcodes_path = argv[++i];
        } else if (arg == "--marine" && i + 1 < argc) {
            marine_path = argv[++i];
        } else if (arg == "--prev-output" && i + 1 < argc) {
            prev_output_dir = argv[++i];
        } else if (arg == "--build-date" && i + 1 < argc) {
            build_date = admin_carry::parse_date(argv[++i]);
            if (!build_date) {
                std::cerr << "Error: --build-date takes a date as YYYY-MM-DD, not '" << argv[i] << "'" << std::endl;
                return 1;
            }
        } else if (arg == "--rank-dump" && i + 1 < argc) {
            rank_dump = argv[++i];
        } else if (arg == "--postal-places" && i + 1 < argc) {
            postal_places_path = argv[++i];
        } else if (arg == "--prev-postal-cities" && i + 1 < argc) {
            prev_postal_cities_path = argv[++i];
        } else if (arg == "--dump-postal-votes" && i + 1 < argc) {
            postal_votes_dump_path = argv[++i];
        } else {
            input_files.push_back(arg);
        }
    }
    // The mode dirs hold no admin geometry: a client reads them beside a
    // boundary tier, without which none of them would load (only
    // admin-minimal, which holds its own arcs, would).
    if (multi_output && !multi_quality) {
        std::cerr << "Error: --multi-output needs --multi-quality: its mode dirs (full, no-addresses, admin) hold no "
                     "admin geometry, which a client reads from a boundary tier (quality/simplified or quality/exact)"
                  << std::endl;
        return 1;
    }
    require_new_or_empty_output_dir(output_dir);
    if (!marine_path.empty()) marine::check_file(marine_path);
    // The previous build's admin boundaries, which a boundary that builds no
    // area today keeps (admin_carry.h).
    const admin_carry::Source carry_source(prev_output_dir);
    std::cerr << "Admin carry: " << carry_source.status() << std::endl;
    if (!wikimedia_importance_path.empty()) search_importance::check_wiki_file(wikimedia_importance_path);

    ParsedData data;
    std::vector<SectionPostcodeNodes> section_postcode_nodes;
    data.search_tags->host = host_data;
    if (host_data && !secondary_importance_path.empty())
        data.search_importance->raster.load(secondary_importance_path);
    using tag_bundles::Use;
    // The postal cities' inputs, small and read before the parse, so a bad
    // one fails the build at once.
    if (!postal_places_path.empty()) {
        data.postal_places = read_postal_places(postal_places_path);
        std::cerr << "Loaded " << data.postal_places.size() << " postal places from " << postal_places_path << std::endl;
    }
    if (!prev_postal_cities_path.empty()) {
        data.prev_postal_names = read_prev_postal_cities(prev_postal_cities_path);
        std::cerr << "Loaded " << data.prev_postal_names.size() << " postal cities from " << prev_postal_cities_path << std::endl;
    }
    data.postal_votes_dump = postal_votes_dump_path;
    auto _pt = std::chrono::steady_clock::now();
    auto _cpu = CpuTicks::now();

    std::vector<float> poi_elevations; // build-time only, not in ParsedData
    std::vector<uint32_t> poi_qids; // build-time only: wikidata QID numbers

    // Load wikidata sitelinks data (QID → sitelinks count).
    // The file is PACKED 6-byte records — struct.pack('<IH', qid, count) in
    // extract_wikidata_sitelinks.py — NOT sizeof(QidSitelinks)=8 with padding.
    // The old 8-byte-stride read parsed record 0 correctly and garbage for
    // every record after it, silently zeroing sitelink-based POI importance.
    std::vector<QidSitelinks> sitelinks_data;
    if (!wikidata_sitelinks_path.empty()) {
        auto _wt = std::chrono::steady_clock::now();
        auto _wc = CpuTicks::now();
        std::ifstream sf(wikidata_sitelinks_path, std::ios::binary | std::ios::ate);
        if (sf) {
            size_t sz = sf.tellg();
            sf.seekg(0);
            if (sz % 6 != 0)
                throw std::runtime_error("qid_sitelinks.bin size not a multiple of 6 bytes");
            std::vector<char> raw(sz);
            sf.read(raw.data(), sz);
            if (!sf) throw std::runtime_error("short read on " + wikidata_sitelinks_path);
            sitelinks_data.resize(sz / 6);
            for (size_t i = 0; i < sitelinks_data.size(); i++) {
                std::memcpy(&sitelinks_data[i].qid,   raw.data() + i * 6,     4);
                std::memcpy(&sitelinks_data[i].count, raw.data() + i * 6 + 4, 2);
            }
            // lookup_sitelinks binary-searches by qid — enforce sortedness.
            for (size_t i = 1; i < sitelinks_data.size(); i++) {
                if (sitelinks_data[i].qid < sitelinks_data[i - 1].qid)
                    throw std::runtime_error("qid_sitelinks.bin not sorted by qid");
            }
            std::cerr << "Loaded " << sitelinks_data.size() << " wikidata sitelinks entries." << std::endl;
        }
        log_phase("  Wikidata sitelinks: load", _wt, _wc);
    }

    unsigned int num_threads = std::max(1u, std::thread::hardware_concurrency() - 1);
    const int rank_dump_fd = rank_dump.empty() ? -1 : create_rank_dump(rank_dump);
    BuildConfig cfg{num_threads, mode, multi_output, multi_quality, output_dir, prev_output_dir, rank_dump, rank_dump_fd, everything.get()};
    // The island layer as the small presets' island layers start from it,
    // which take the admin dirs' answers too, written last.
    land::IslandSource island_source;
    std::optional<size_t> everything_count;
    {
        // Parse PBF files (always collect everything)
        if (input_files.empty()) {
            std::cerr << "Error: no input files specified" << std::endl;
            return 1;
        }

        if (everything) timed_phase("planet: extract everything POIs", [&] {
            everything_count = everything->extract(input_files, output_dir + "/planet/poi/everything",
                prev_output_dir, host_data, wikimedia_importance_path, data.search_importance->raster, num_threads);
        });

        // The TIGER tarball extracts (a core and the disk) during the PBF passes.
        std::future<TigerCsvFiles> tiger_csvs;
        if (!tiger_data_path.empty())
            tiger_csvs = std::async(std::launch::async, find_tiger_csvs, tiger_data_path);

        std::cerr << "Using " << num_threads << " worker threads." << std::endl;

        // The last input's way geometries, freed beside the admin linking.
        WayGeometries spent_geometries;
        // What the passes collect for the water layer, over every input.
        water::Collected water_collected, island_collected;
        std::vector<land::CoastWay> coast;
        // Of several inputs, the water relations of all of them, in input
        // order, before any input's ways: a way the layer reads for a
        // relation (an area's member, a river way of no name of its own)
        // is read whichever input holds the relation.
        const bool water_relations_read = input_files.size() > 1;
        if (water_relations_read) {
            auto _wt = std::chrono::steady_clock::now();
            auto _wc = CpuTicks::now();
            for (const auto& input_file : input_files) {
                PbfFile pbf(input_file, num_threads);
                std::vector<std::pair<std::vector<water::CollectedArea>, std::vector<water::CollectedWaterway>>> found(
                    pbf.thread_count());
                std::vector<std::vector<water::CollectedArea>> islands(pbf.thread_count());
                pbf.read_blocks([&](PbfBlock& block, unsigned thread) {
                    collect_island_relations(block, islands[thread]);
                    collect_water_relations(block, found[thread].first, found[thread].second);
                });
                for (auto& v : islands)
                    std::move(v.begin(), v.end(), std::back_inserter(island_collected.relations));
                for (auto& [areas, waterways] : found) {
                    std::move(areas.begin(), areas.end(), std::back_inserter(water_collected.relations));
                    std::move(waterways.begin(), waterways.end(), std::back_inserter(water_collected.waterways));
                }
            }
            std::cerr << "  Water: " << water_collected.relations.size() << " area relations and "
                      << water_collected.waterways.size() << " waterway relations over " << input_files.size()
                      << " inputs" << std::endl;
            log_phase("Water relations of every input", _wt, _wc);
        }
        // Way ids the relation member bitsets below reach.
        static constexpr size_t MAX_WAY_ID = 2000000000ULL; // 2B, ~250 MiB
        // The water layer's relation member ways: the areas' (the
        // waterways' are in water_collected.waterway_of_way), marked once
        // for every input's way passes, in the first input's: of several
        // inputs, every one's relations are read before it. In pages, which
        // only the member ways' ids allocate: an extract without water
        // relations holds none.
        PagedBits water_way_bits(MAX_WAY_ID), island_way_bits(MAX_WAY_ID);
        std::unordered_set<int64_t> island_ways_past;
        // The member ways of ids the bits don't reach.
        std::unordered_set<int64_t> water_ways_past;
        size_t water_way_count = 0;
        bool water_ways_marked = false;
        // Every input's admin boundaries that built no area but had polygons
        // in the previous build (carry_admin_boundaries).
        std::vector<CarryCandidate> carry_candidates;
        for (const auto& input_file : input_files) {
            std::cerr << "Processing " << input_file << "..." << std::endl;

            // --- Pass 1: collect relation members for parallel admin assembly ---
            std::cerr << "  Pass 1: scanning relations..." << std::endl;
            auto _bt = std::chrono::steady_clock::now();
            auto _bc = CpuTicks::now();
            PbfFile pbf(input_file, num_threads);
            log_phase("  Pass 1: blob scan", _bt, _bc);

            std::unordered_set<int64_t> wanted_label_nodes; // node IDs referenced as role=label
            {
                // What each reader thread collects, joined after: one shared
                // lock held across the vectors' growth queued every thread.
                struct Collected {
                    tag_bundles::Collections tags;
                    std::vector<CollectedRelation> relations;
                    std::vector<int64_t> label_nodes;
                    std::vector<CollectedPoiRelation> poi_relations;
                    std::vector<water::CollectedArea> water_areas, islands;
                    std::vector<water::CollectedWaterway> waterways;
                    // Relations whose tags make an area kind (RelationKind)
                    // or a POI, left out for not being multipolygon/boundary.
                    std::array<size_t, 4> not_area_type{};
                    size_t poi_not_area_type = 0;
                    size_t postal_without_code = 0;
                    size_t place_rank0 = 0;
                };
                std::vector<Collected> collected(pbf.thread_count());
                pbf.read_blocks([&](PbfBlock& block, unsigned thread) {
                    Collected& mine = collected[thread];
                    auto collect = [&](const PbfRelation& rel, Use use, const char* class_key = nullptr, bool has_address = false) {
                        const uint64_t id = relation_boundary_id(rel.id);
                        auto each = [&](auto f) {
                            const auto& st = *rel.tags.string_table;
                            for (auto [k, v] : rel.tags.indices)
                                if (k < st.size() && v < st.size()) f(st[k], st[v]);
                        };
                        if (use == Use::Poi) {
                            mine.tags.add_poi(id, each, class_key, true, host_data);
                            if (host_data && has_address) mine.tags.add(Use::Address, id, each);
                        } else {
                            mine.tags.add(use, id, each);
                            mine.tags.add(Use::Wiki, id, each);
                        }
                    };
                    for (auto& rel : block.relations) {
                        const char* boundary = rel.tag("boundary");
                        const char* rel_type = rel.tag("type");
                        const char* rel_place = rel.tag("place");

                        // Place relations (e.g. Moscow R2555133, type=multipolygon
                        // + place=city) are placex rows of their own at the place
                        // type's rank, beside any boundary=administrative relation.
                        // A place type of address rank 0 (state, province, region)
                        // makes no address area.
                        const AdminPlaceType rel_pt = rel_place ? classify_place_override(rel_place) : AdminPlaceType::NONE;
                        const RelationKind kind = area_relation_kind(boundary, is_address_place_type(rel_pt));
                        if (kind == RelationKind::NONE) {
                            if (rel_pt != AdminPlaceType::NONE && is_area_relation_type(rel_type)) mine.place_rank0++;
                            continue;
                        }
                        if (!is_area_relation_type(rel_type)) {
                            mine.not_area_type[static_cast<size_t>(kind)]++;
                            continue;
                        }

                        bool is_admin = kind == RelationKind::ADMIN;
                        bool is_postal = kind == RelationKind::POSTAL;
                        bool is_place_area = kind == RelationKind::PLACE;

                        // Its label member nodes (Nominatim's primary place-link lookup).
                        std::vector<int64_t> label_node_ids;
                        for (size_t mi = 0; mi < rel.members.size(); mi++)
                            if (rel.members[mi].type == 'n' && rel.member_role(mi) == "label")
                                label_node_ids.push_back(rel.members[mi].ref);

                        // Place areas: boundary=place (e.g., Washington DC) and
                        // multipolygons with place=* (e.g., Moscow R2555133).
                        if (is_place_area) {
                            const char* place_tag = rel_place;
                            if (place_tag) {
                                AdminPlaceType pt = classify_place_override(place_tag);
                                if (pt != AdminPlaceType::NONE) {
                                    // A name:en of '' is none, as Nominatim reads an empty name.
                                    const char* name = rel.tag("name:en");
                                    const bool own_name_en = name && name[0];
                                    if (!own_name_en) name = rel.tag("name");
                                    if (name) {
                                        CollectedRelation cr;
                                        cr.id = rel.id;
                                        cr.name_en = own_name_en;
                                        cr.label_node_ids = label_node_ids;
                                        cr.admin_level = 15;  // special marker for boundary=place / place multipolygon
                                        cr.name = name;
                                        cr.is_postal = false;
                                        cr.own_place_value = static_cast<uint8_t>(place_value_of(place_tag));
                                        cr.boundary_category = is_boundary_category(boundary);
                                        if (const char* n = rel.tag("name")) cr.name_tag = n;
                                        if (const char* wd = rel.tag("wikidata")) cr.wikidata = wd;
                                        for (size_t mi = 0; mi < rel.members.size(); mi++) {
                                            if (rel.members[mi].type == 'w') {
                                                cr.members.emplace_back(rel.members[mi].ref, rel.member_role(mi));
                                            }
                                        }
                                        if (!cr.members.empty()) {
                                            collect(rel, Use::Core);
                                            mine.relations.push_back(std::move(cr));
                                            mine.label_nodes.insert(mine.label_nodes.end(), label_node_ids.begin(),
                                                                    label_node_ids.end());
                                        }
                                    }
                                }
                            }
                            continue;
                        }

                        // Nominatim's administrative levels run 2 to 12 (address-levels.json);
                        // a tag it reads as no such number ranks 0 (nominatim_admin_level).
                        uint8_t admin_level = 0;
                        if (is_admin) {
                            admin_level = nominatim_admin_level(rel.tag("admin_level"));
                            if (admin_level < 2 || admin_level > kMaxBoundaryLevel) continue;
                            if (kMaxAdminLevel > 0 && admin_level > kMaxAdminLevel) continue;
                        } else {
                            admin_level = POSTAL_AREA_LEVEL;
                        }

                        const char* name_en = rel.tag("name:en");
                        const char* name = rel.tag("name");
                        const bool own_name_en = name_en && name_en[0];
                        if (!own_name_en) name_en = name;
                        if (!name_en && is_admin) continue;

                        std::string name_str;
                        if (is_postal) {
                            const char* postal_code = postal_area_code([&](const char* key) { return rel.tag(key); });
                            if (!postal_code) {
                                mine.postal_without_code++;
                                continue;
                            }
                            name_str = postal_code;
                        } else {
                            name_str = name_en;
                        }

                        std::string country_code;
                        if (admin_level == 2) {
                            const char* cc = rel.tag("ISO3166-1:alpha2");
                            if (cc) country_code = cc;
                        }

                        // place=* tag on boundary=administrative relations (e.g. Tokyo
                        // has place=province, Suginami has place=city), which Nominatim's
                        // import keeps in the boundary's extratags but for an island's
                        // (boundary_place_value). Its get_label_tag prefers
                        // extratags['place'] over the admin_level → rank label, so it
                        // labels a boundary that links no place node, and placex_update
                        // ranks one by it. A postal area has neither.
                        const char* place_tag_on_admin = is_postal ? nullptr : rel.tag("place");

                        CollectedRelation cr;
                        cr.id = rel.id;
                        if (!is_postal) cr.label_node_ids = std::move(label_node_ids);
                        cr.admin_level = admin_level;
                        cr.name = std::move(name_str);
                        cr.country_code = std::move(country_code);
                        cr.is_postal = is_postal;
                        cr.own_place_value = static_cast<uint8_t>(boundary_place_value(place_tag_on_admin));
                        cr.name_en = own_name_en;
                        if (!is_postal) {
                            if (name) cr.name_tag = name;
                            if (const char* wd = rel.tag("wikidata")) cr.wikidata = wd;
                        }

                        for (size_t mi = 0; mi < rel.members.size(); mi++) {
                            if (rel.members[mi].type == 'w') {
                                cr.members.emplace_back(rel.members[mi].ref, rel.member_role(mi));
                            }
                        }

                        // One with no way member builds no area. An administrative
                        // one the previous build had polygons of is kept all the
                        // same: the assembly takes it as unbuilt, a candidate to
                        // carry (carry_admin_boundaries), not gone.
                        const bool carry_bare = cr.members.empty() && is_admin && carry_source.knows_previous() &&
                                                carry_source.had(relation_boundary_id(rel.id));
                        if (!cr.members.empty() || carry_bare) {
                            mine.label_nodes.insert(mine.label_nodes.end(), cr.label_node_ids.begin(),
                                                    cr.label_node_ids.end());
                            collect(rel, Use::Core);
                            mine.relations.push_back(std::move(cr));
                        }
                    }
                    // --- POI relation scanning (same pass) ---
                    for (auto& rel : block.relations) {
                        const char* type = rel.tag("type");
                        const bool area_type = is_area_relation_type(type);
                        const bool waterway_type = type && std::strcmp(type, "waterway") == 0;
                        const char* r_boundary = rel.tag("boundary");
                        const char* r_leisure  = rel.tag("leisure");
                        const char* r_tourism  = rel.tag("tourism");
                        const char* r_natural  = rel.tag("natural");
                        const char* r_aeroway  = rel.tag("aeroway");
                        const char* r_place    = rel.tag("place");
                        const char* r_office   = rel.tag("office");

                        PoiCategory poi_cat = PoiCategory::UNKNOWN;
                        const char* class_key = nullptr;
                        // A water multipolygon (poi_water_kind), which
                        // Nominatim imports as it does a closed way, is
                        // classified as a closed way is (classify_poi), but
                        // of the water kinds the scan takes bays, glaciers and
                        // streets alone: a lake, a wetland or a reservoir that
                        // is no street is no POI as its water kind in any
                        // tier. One that is a rank-30 POI of another main tag
                        // is that POI. One that is the water it is (a main tag
                        // of a lower rank ranks it, it is a reservoir of a
                        // class the POI lane leaves out, or no tier ships what
                        // its rank-30 tags make of it) is a bay or a glacier,
                        // or a street where a highway kind ranks it one, as it
                        // ranks the closed way, or else takes the scan's own
                        // categories below, as before, but never the primary
                        // slot (POI_FLAG_PLACES_ONLY). One the classifier
                        // makes one that could take it (a rank-30 POI, or a
                        // street) but that has holes, which its polygon of the
                        // outer rings alone would fill, takes the scan's own
                        // categories instead, and never the slot: one of none
                        // is no POI, whose name, or address, a point in a hole
                        // would find. Nor is any water multipolygon an
                        // address point that is a street (poi_water_street)
                        // or has holes, which the address's polygon of the
                        // outer rings would fill: its addr:* tags give none.
                        std::optional<PoiClassification> water_poi;
                        bool places_only = false;
                        const char* r_landuse = rel.tag("landuse");
                        const PoiCategory r_water = area_type ? poi_water_kind(r_natural, r_landuse) : PoiCategory::UNKNOWN;
                        bool no_address = false;
                        if (r_water != PoiCategory::UNKNOWN) {
                            for (size_t mi = 0; mi < rel.members.size(); mi++)
                                if (rel.member_role(mi) == "inner") no_address = true;
                            if (poi_water_street(r_natural, r_landuse, rel.tag("highway"), rel.tag("footway"), r_place))
                                no_address = true;
                            auto cls = classify_poi(r_tourism, rel.tag("historic"), r_boundary, rel.tag("amenity"),
                                                    r_leisure, r_natural, rel.tag("railway"), r_aeroway,
                                                    rel.tag("man_made"), rel.tag("building"), rel.tag("craft"),
                                                    rel.tag("power"), r_place, rel.tag("waterway"), r_office,
                                                    rel.tag("wikipedia"), rel.tag("wikidata"), rel.tag("highway"),
                                                    rel.tag("shop"), r_landuse, rel.tag("emergency"), rel.tag("footway"),
                                                    /*area=*/true);
                            auto taken = [](PoiCategory c) {
                                return c == PoiCategory::BAY || c == PoiCategory::GLACIER;
                            };
                            if (cls && cls->water != PoiCategory::UNKNOWN && cls->category != cls->water) {
                                if (!taken(poi_water_of(cls->flags)))
                                    cls->flags &= static_cast<uint8_t>(~POI_FLAG_WATER_MASK);
                                water_poi = cls;
                            } else if (cls && cls->category == r_water) {
                                if (taken(r_water) || (cls->flags & POI_FLAG_HIGHWAY)) water_poi = cls;
                                else places_only = true;
                            }
                            if (water_poi) {
                                const bool could_lead =
                                    water_poi->category != r_water || (water_poi->flags & POI_FLAG_HIGHWAY);
                                for (size_t mi = 0; could_lead && mi < rel.members.size(); mi++)
                                    if (rel.member_role(mi) == "inner") places_only = true;
                                if (places_only) water_poi.reset();
                                else {
                                    poi_cat = water_poi->category;
                                    class_key = water_poi->class_key;
                                }
                            }
                        }
                        // boundary
                        if (poi_cat == PoiCategory::UNKNOWN && r_boundary) {
                            class_key = "boundary";
                            if (std::strcmp(r_boundary, "national_park") == 0) poi_cat = PoiCategory::NATIONAL_PARK;
                            else if (std::strcmp(r_boundary, "protected_area") == 0) poi_cat = PoiCategory::PROTECTED_AREA;
                        }
                        // leisure
                        if (poi_cat == PoiCategory::UNKNOWN && r_leisure) {
                            class_key = "leisure";
                            if (std::strcmp(r_leisure, "park") == 0) poi_cat = PoiCategory::PARK;
                            else if (std::strcmp(r_leisure, "nature_reserve") == 0) poi_cat = PoiCategory::NATURE_RESERVE;
                            else if (std::strcmp(r_leisure, "stadium") == 0) poi_cat = PoiCategory::STADIUM;
                            else if (std::strcmp(r_leisure, "sports_centre") == 0) poi_cat = PoiCategory::STADIUM;
                            else if (std::strcmp(r_leisure, "water_park") == 0) poi_cat = PoiCategory::WATER_PARK;
                            else if (std::strcmp(r_leisure, "golf_course") == 0) poi_cat = PoiCategory::GOLF_COURSE;
                            else if (std::strcmp(r_leisure, "garden") == 0) poi_cat = PoiCategory::GARDEN;
                            else if (std::strcmp(r_leisure, "marina") == 0) poi_cat = PoiCategory::MARINA;
                        }
                        // tourism
                        if (poi_cat == PoiCategory::UNKNOWN && r_tourism) {
                            class_key = "tourism";
                            if (std::strcmp(r_tourism, "theme_park") == 0) poi_cat = PoiCategory::THEME_PARK;
                            else if (std::strcmp(r_tourism, "zoo") == 0) poi_cat = PoiCategory::ZOO;
                            else if (std::strcmp(r_tourism, "museum") == 0) poi_cat = PoiCategory::MUSEUM;
                            else if (std::strcmp(r_tourism, "attraction") == 0) poi_cat = PoiCategory::ATTRACTION;
                            else if (std::strcmp(r_tourism, "aquarium") == 0) poi_cat = PoiCategory::AQUARIUM;
                            else if (std::strcmp(r_tourism, "resort") == 0) poi_cat = PoiCategory::RESORT;
                        }
                        // natural
                        if (poi_cat == PoiCategory::UNKNOWN && r_natural) {
                            class_key = "natural";
                            if (std::strcmp(r_natural, "bay") == 0) poi_cat = PoiCategory::BAY;
                            else if (std::strcmp(r_natural, "island") == 0) poi_cat = PoiCategory::ISLAND;
                            else if (std::strcmp(r_natural, "beach") == 0) poi_cat = PoiCategory::BEACH;
                            else if (std::strcmp(r_natural, "glacier") == 0) poi_cat = PoiCategory::GLACIER;
                            else if (std::strcmp(r_natural, "volcano") == 0) poi_cat = PoiCategory::VOLCANO;
                        }
                        // aeroway
                        if (poi_cat == PoiCategory::UNKNOWN && r_aeroway) {
                            class_key = "aeroway";
                            if (std::strcmp(r_aeroway, "aerodrome") == 0) poi_cat = PoiCategory::AERODROME;
                        }
                        // place
                        if (poi_cat == PoiCategory::UNKNOWN && r_place) {
                            class_key = "place";
                            if (std::strcmp(r_place, "island") == 0 || std::strcmp(r_place, "islet") == 0)
                                poi_cat = PoiCategory::ISLAND;
                        }
                        // office
                        if (poi_cat == PoiCategory::UNKNOWN && r_office) {
                            class_key = "office";
                            if (std::strcmp(r_office, "government") == 0) poi_cat = PoiCategory::GOVERNMENT;
                        }

                        if (poi_cat != PoiCategory::UNKNOWN && !area_type) mine.poi_not_area_type++;
                        const char* r_name = rel.tag("name:en");
                        if (!r_name || !*r_name) r_name = rel.tag("name");
                        const bool named_poi = area_type && poi_cat != PoiCategory::UNKNOWN && r_name && *r_name;
                        const char* number = address_number(rel.tag("addr:housenumber"), rel.tag("addr:streetnumber"),
                                                            rel.tag("addr:conscriptionnumber"));
                        const bool has_address = number && !no_address &&
                                                 (named_poi || (type && std::strcmp(type, "multipolygon") == 0));
                        const char* postcode = address_postcode(rel.tag("addr:postcode"), rel.tag("postal_code"), rel.tag("postcode"));
                        const bool postcode_observation = (area_type || waterway_type) && !number && postcode &&
                            !(r_boundary && std::strcmp(r_boundary, "postal_code") == 0);
                        if (named_poi || has_address || postcode_observation) {
                            CollectedPoiRelation cpr{};
                            cpr.id = rel.id;
                            cpr.category = PoiCategory::UNKNOWN;
                            cpr.postcode_line = waterway_type;
                            if (named_poi) {
                                uint8_t flags = 0;
                                if (rel.tag("wikipedia")) flags |= POI_FLAG_WIKIPEDIA;
                                if (rel.tag("wikidata"))  flags |= POI_FLAG_WIKIDATA;
                                // highway=pedestrian/footway/etc. relations
                                // like Mexico City's "Constitution Square"
                                // (r19430125, tourism=attraction AND
                                // highway=pedestrian) land here because of
                                // the tourism tag but are rank-26 in
                                // nominatim. Flag so the server surfaces
                                // the relation's own name as `road`.
                                const char* r_highway = rel.tag("highway");
                                if (r_highway && (
                                        std::strcmp(r_highway, "pedestrian") == 0 ||
                                        std::strcmp(r_highway, "footway") == 0 ||
                                        std::strcmp(r_highway, "living_street") == 0 ||
                                        std::strcmp(r_highway, "path") == 0 ||
                                        std::strcmp(r_highway, "cycleway") == 0 ||
                                        std::strcmp(r_highway, "service") == 0)) {
                                    flags |= POI_FLAG_HIGHWAY;
                                }
                                uint8_t tier = poi_get_default_tier(poi_cat);
                                if ((flags & (POI_FLAG_WIKIPEDIA | POI_FLAG_WIKIDATA)) && tier > 1) tier--;
                                if (water_poi) {
                                    tier = water_poi->tier;
                                    flags = water_poi->flags;
                                }
                                // One that never takes the slot is no street
                                // either, though its highway tag is one.
                                if (places_only)
                                    flags = static_cast<uint8_t>((flags & ~POI_FLAG_HIGHWAY) | POI_FLAG_PLACES_ONLY);

                                cpr.category = poi_cat;
                                cpr.tier = tier;
                                cpr.flags = flags;
                                cpr.qid = 0;
                                const char* r_wd = rel.tag("wikidata");
                                if (r_wd && r_wd[0] == 'Q') {
                                    cpr.qid = static_cast<uint32_t>(std::strtoul(r_wd + 1, nullptr, 10));
                                }
                                cpr.name = r_name;
                            }
                            if (postcode && (has_address || postcode_observation)) cpr.addr_postcode = postcode;
                            if (has_address) {
                                cpr.addr_housenumber = number;
                                if (const char* street = rel.tag("addr:street")) cpr.addr_street = street;
                                if (const char* city = rel.tag("addr:city")) cpr.addr_city = city;
                            }
                            for (size_t mi = 0; mi < rel.members.size(); mi++) {
                                if (rel.members[mi].type == 'w')
                                    cpr.members.emplace_back(rel.members[mi].ref, rel.member_role(mi));
                            }
                            if (!cpr.members.empty()) {
                                if (named_poi) collect(rel, Use::Poi, class_key, has_address);
                                else if (host_data) collect(rel, Use::Address);
                                mine.poi_relations.push_back(std::move(cpr));
                            }
                        }
                    }
                    // --- Water relations (same pass), unless every input's
                    // were read before the first input's ways ---
                    if (!water_relations_read) {
                        collect_water_relations(block, mine.water_areas, mine.waterways);
                        collect_island_relations(block, mine.islands);
                    }
                });
                // Which thread read a block is down to timing, so this join
                // order is as arbitrary as the shared lock's was.
                std::array<size_t, 4> not_area_type{};
                size_t poi_not_area_type = 0;
                size_t postal_without_code = 0;
                size_t place_rank0 = 0;
                for (auto& c : collected) {
                    data.search_tags->absorb(c.tags);
                    std::move(c.relations.begin(), c.relations.end(), std::back_inserter(data.collected_relations));
                    wanted_label_nodes.insert(c.label_nodes.begin(), c.label_nodes.end());
                    std::move(c.poi_relations.begin(), c.poi_relations.end(),
                              std::back_inserter(data.collected_poi_relations));
                    std::move(c.islands.begin(), c.islands.end(), std::back_inserter(island_collected.relations));
                    std::move(c.water_areas.begin(), c.water_areas.end(), std::back_inserter(water_collected.relations));
                    std::move(c.waterways.begin(), c.waterways.end(), std::back_inserter(water_collected.waterways));
                    for (size_t k = 0; k < not_area_type.size(); k++) not_area_type[k] += c.not_area_type[k];
                    poi_not_area_type += c.poi_not_area_type;
                    postal_without_code += c.postal_without_code;
                    place_rank0 += c.place_rank0;
                }
                std::cerr << "  Relations not of type multipolygon/boundary, left out: "
                          << not_area_type[static_cast<size_t>(RelationKind::ADMIN)] << " admin, "
                          << not_area_type[static_cast<size_t>(RelationKind::POSTAL)] << " postal, "
                          << not_area_type[static_cast<size_t>(RelationKind::PLACE)] << " place, "
                          << poi_not_area_type << " POI." << std::endl;
                std::cerr << "  Postal relations without a postcode tag, left out: "
                          << postal_without_code << "." << std::endl;
                std::cerr << "  Place relations of address rank 0 (state, province, region), left out: "
                          << place_rank0 << "." << std::endl;
            }
            std::cerr << "  Collected " << data.collected_relations.size()
                      << " admin/postal relations for parallel assembly." << std::endl;
            std::cerr << "  Collected " << data.collected_poi_relations.size()
                      << " POI relations for parallel assembly." << std::endl;
            log_phase("Pass 1: relation scanning", _pt, _cpu);

            // Build admin_way_ids as a bitset for O(1) lookup
            // Max way ID ~1.3B → ~162 MiB bitset (much faster than unordered_set)
            std::vector<uint8_t> admin_way_bits(MAX_WAY_ID / 8 + 1, 0);
            size_t admin_way_count = 0;
            for (const auto& rel : data.collected_relations) {
                for (const auto& [way_id, role] : rel.members) {
                    if (way_id > 0 && static_cast<size_t>(way_id) < MAX_WAY_ID) {
                        admin_way_bits[way_id / 8] |= (1 << (way_id % 8));
                        admin_way_count++;
                    }
                }
            }
            auto is_admin_way = [&](int64_t id) -> bool {
                if (id <= 0 || static_cast<size_t>(id) >= MAX_WAY_ID) return false;
                return admin_way_bits[id / 8] & (1 << (id % 8));
            };
            std::cerr << "  Admin assembly needs " << admin_way_count << " way geometries." << std::endl;

            // Build poi_way_bits for POI relation member ways
            std::vector<uint8_t> poi_way_bits(MAX_WAY_ID / 8 + 1, 0);
            size_t poi_way_count = 0;
            for (const auto& rel : data.collected_poi_relations) {
                for (const auto& [way_id, role] : rel.members) {
                    if (way_id > 0 && static_cast<size_t>(way_id) < MAX_WAY_ID) {
                        poi_way_bits[way_id / 8] |= (1 << (way_id % 8));
                        poi_way_count++;
                    }
                }
            }
            auto is_poi_way = [&](int64_t id) -> bool {
                if (id <= 0 || static_cast<size_t>(id) >= MAX_WAY_ID) return false;
                return poi_way_bits[id / 8] & (1 << (id % 8));
            };
            std::cerr << "  POI assembly needs " << poi_way_count << " way geometries." << std::endl;

            // The water layer's relations, indexed, and their member ways
            // marked, once.
            water::index_collected(water_collected);
            if (!water_ways_marked) {
                for (const auto& rel : water_collected.relations)
                    for (const auto& [way_id, role] : rel.members) {
                        if (way_id > 0 && static_cast<size_t>(way_id) < MAX_WAY_ID)
                            water_way_bits.set(static_cast<uint64_t>(way_id));
                        else
                            water_ways_past.insert(way_id);
                        water_way_count++;
                    }
                for (const auto& area : island_collected.relations)
                    for (const auto& member : area.members) {
                        const auto id = static_cast<size_t>(member.first);
                        if (id < MAX_WAY_ID) island_way_bits.set(id);
                        else island_ways_past.insert(member.first);
                    }
                water_ways_marked = true;
            }
            auto is_water_way = [&](int64_t id) -> bool {
                if (id <= 0 || static_cast<size_t>(id) >= MAX_WAY_ID) return water_ways_past.count(id) > 0;
                return water_way_bits.test(static_cast<uint64_t>(id));
            };
            auto island_member = [&](int64_t id) {
                return static_cast<size_t>(id) < MAX_WAY_ID ? island_way_bits.test(id) : island_ways_past.count(id) != 0;
            };
            auto coastline = [](const WayTags& t) {
                // The coastline=bogus ways close the Mercator map at its latitude limit.
                return t.natural && std::strcmp(t.natural, "coastline") == 0 &&
                       !(t.coastline && std::strcmp(t.coastline, "bogus") == 0);
            };
            auto island_way = [](const WayTags& t, const WayRefs& refs) {
                return land::island_kind(t.place) && t.best_name() && *t.best_name() &&
                       refs.get().size() >= kMinClosedRing && refs.get().front() == refs.get().back();
            };
            auto in_waterway = [&](int64_t id) { return water_collected.waterway_of_way.count(id) > 0; };
            std::cerr << "  Water: " << water_collected.relations.size() << " area relations ("
                      << water_way_count << " member ways), " << water_collected.waterways.size()
                      << " waterway relations (" << water_collected.waterway_of_way.size() << " member ways)."
                      << std::endl;

            // --- Pass 2 pre-scan: mark the nodes the way pass looks up ---
            // Only their coordinates are kept. The way pass applies the
            // same way_needs_nodes rule to the same blobs, and a lookup of
            // an unmarked id fails the build after it.
            SparseNodeIndex index(MAX_NODE_ID_DEFAULT);
            std::unordered_set<int64_t> interpolation_refs;
            std::mutex interpolation_refs_mutex;
            std::unordered_map<int64_t, InterpolationMember> interpolation_members;
            std::vector<int64_t> poi_nodes;
            std::unique_ptr<SparseNodeIndex> roads;
            if (host_data) roads = std::make_unique<SparseNodeIndex>(MAX_NODE_ID_DEFAULT);
            {
                auto _mt = std::chrono::steady_clock::now();
                auto _mc = CpuTicks::now();
                pbf.read_ways_streaming([&](int64_t way_id, const WayRefs& refs,
                    const uint32_t* tag_keys, const uint32_t* tag_vals, size_t ntags,
                    const std::vector<std::string>& st) {
                    if (refs.empty()) return;
                    bool relation_member = is_admin_way(way_id) || is_poi_way(way_id);
                    const WayTags t = parse_way_tags(tag_keys, tag_vals, ntags, st);
                    if (t.interpolation && interpolation_step(t.interpolation)) {
                        const auto& ids = refs.get();
                        std::lock_guard<std::mutex> lock(interpolation_refs_mutex);
                        interpolation_refs.insert(ids.begin(), ids.end());
                    }
                    if (roads && t.highway && is_included_highway_full(t.highway, t.footway) &&
                        ((t.best_name() && *t.best_name()) || is_unnamed_address_road(t.highway))) {
                        const auto& nodes = refs.get();
                        if (nodes.size() >= 2)
                            for (int64_t ref : nodes) roads->mark(ref);
                    }
                    if (!way_needs_nodes(t, relation_member) && !coastline(t) && !island_way(t, refs) && !island_member(way_id) &&
                        !water_way_wanted(t, is_water_way(way_id), in_waterway(way_id), [&] {
                            const auto& r = refs.get();
                            return r.size() >= 4 && r.front() == r.back();
                        }))
                        return;
                    for (int64_t ref : refs.get()) index.mark(static_cast<uint64_t>(ref));
                });
                index.finalize();
                std::cerr << "  Node index: " << index.marked() << " node ids looked up by ways ("
                          << (index.bytes() >> 20) << " MiB)." << std::endl;
                log_phase("    Pass 2: way node pre-scan", _mt, _mc);
            }

            // --- Pass 2: Node processing (streaming — no PbfNode objects) ---
            // POI classification helper
            // POI classification uses the classify_poi() free function (above main())
            // and the PoiClassification struct from types.h.

            std::cerr << "  Pass 2: processing nodes with " << num_threads << " threads..." << std::endl;
            {
                struct NodeThreadLocal {
                    std::vector<std::pair<int64_t, InterpolationMember>> interpolation_members;
                    tag_bundles::Collections tags;
                    std::vector<int64_t> road_members;
                    // Strings below are codes into `strings` (kNone: none).
                    StringDict strings;
                    // Address locations as stored (float) and street cells of
                    // the exact node locations, computed here in parallel.
                    std::vector<NodeCoord> addr_coords;
                    std::vector<uint64_t> addr_cells;
                    std::vector<std::pair<uint32_t, uint32_t>> addr_strings; // {hn, street}
                    std::vector<uint32_t> addr_postcodes; // parallel to addr_strings
                    // addr:city, parallel to addr_strings: interned in the
                    // pool and, for the postal cities' votes, apart from it.
                    std::vector<uint32_t> addr_cities;
                    std::vector<int64_t> addr_osm_node_ids; // parallel to addr_coords; strategy-2 stable identity
                    uint64_t count = 0;
                    uint64_t nodes = 0;
                    // POI node data
                    std::vector<PoiRecord> poi_records;
                    std::vector<int64_t> poi_osm_node_ids; // parallel to poi_records; strategy-2 stable identity
                    std::vector<uint32_t> poi_names;
                    std::vector<float> poi_elevations;
                    std::vector<uint32_t> poi_qids;
                    uint64_t poi_count = 0;
                    // Place node data
                    std::vector<PlaceNode> place_nodes;
                    std::vector<int64_t> place_osm_node_ids; // parallel to place_nodes; strategy-2 stable identity
                    std::vector<PackedLocation> place_points;  // parallel to place_nodes: OSM's e7 points
                    std::vector<uint32_t> place_names;
                    // The place nodes a boundary or place area may link.
                    LinkCandidates link_candidates;
                    std::vector<ParsedData::PostcodeNode> postcode_nodes;
                    std::vector<int64_t> everything_poi_nodes;
                };
                // Use thread_local for streaming callback (no thread index available)
                static thread_local NodeThreadLocal* tl_node_data = nullptr;
                std::vector<NodeThreadLocal> ntld(num_threads);
                std::atomic<unsigned> next_tl{0};
                auto _st = std::chrono::steady_clock::now();
                auto _sc = CpuTicks::now();

                pbf.read_nodes_streaming([&](int64_t id, double lat, double lng,
                    const uint32_t* tag_keys, const uint32_t* tag_vals, size_t ntags,
                    const std::vector<std::string>& st) {

                    // Lazy init thread-local pointer
                    if (!tl_node_data) {
                        unsigned idx = next_tl.fetch_add(1);
                        tl_node_data = &ntld[idx % ntld.size()];
                    }

                    tl_node_data->nodes++;
                    if (id > 0) {
                        index.set(static_cast<uint64_t>(id), lat, lng);
                    }

                    // Check for address + POI tags (fast — no string copies for tagless nodes)
                    if (ntags > 0) {
                        const char* housenumber = nullptr;
                        const char* addr_place = nullptr;
                        const char* street_number = nullptr;
                        const char* conscription_number = nullptr;
                        const char* street = nullptr;
                        const char* postcode = nullptr;
                        const char* city = nullptr;
                        const char* n_tourism = nullptr;
                        const char* n_historic = nullptr;
                        const char* n_amenity = nullptr;
                        const char* n_leisure = nullptr;
                        const char* n_natural = nullptr;
                        const char* n_aeroway = nullptr;
                        const char* n_railway = nullptr;
                        const char* n_man_made = nullptr;
                        const char* n_building = nullptr;
                        const char* n_craft = nullptr;
                        const char* n_power = nullptr;
                        const char* n_place = nullptr;
                        const char* n_waterway = nullptr;
                        const char* n_boundary = nullptr;
                        const char* n_office = nullptr;
                        const char* n_name = nullptr;
                        const char* n_name_en = nullptr;
                        const char* n_ref = nullptr;
                        const char* n_wikipedia = nullptr;
                        const char* n_wikidata = nullptr;
                        const char* n_ele = nullptr;
                        const char* n_highway = nullptr;
                        const char* n_shop = nullptr;
                        const char* n_landuse = nullptr;
                        const char* n_emergency = nullptr;
                        for (size_t i = 0; i < ntags; i++) {
                            if (tag_keys[i] >= st.size()) continue;
                            const auto& k = st[tag_keys[i]];
                            const char* v = tag_vals[i] < st.size() ? st[tag_vals[i]].c_str() : nullptr;
                            switch (k.size() > 0 ? k[0] : 0) {
                                case 'a':
                                    if (k == "addr:housenumber") housenumber = v;
                                    else if (k == "addr:place") addr_place = v;
                                    else if (k == "addr:streetnumber") street_number = v;
                                    else if (k == "addr:conscriptionnumber") conscription_number = v;
                                    else if (k == "addr:street") street = v;
                                    else if (k == "addr:postcode") postcode = v;
                                    else if (k == "addr:city") city = v;
                                    else if (k == "amenity") n_amenity = v;
                                    else if (k == "aeroway") n_aeroway = v;
                                    break;
                                case 'b':
                                    if (k == "building") n_building = v;
                                    else if (k == "boundary") n_boundary = v;
                                    break;
                                case 'c': if (k == "craft") n_craft = v; break;
                                case 'e':
                                    if (k == "ele") n_ele = v;
                                    else if (k == "emergency") n_emergency = v;
                                    break;
                                case 'h':
                                    if (k == "historic") n_historic = v;
                                    else if (k == "highway") n_highway = v;
                                    break;
                                case 'l':
                                    if (k == "leisure") n_leisure = v;
                                    else if (k == "landuse") n_landuse = v;
                                    break;
                                case 'm': if (k == "man_made") n_man_made = v; break;
                                case 'n':
                                    if (k == "name") n_name = v;
                                    else if (k == "name:en") n_name_en = v;
                                    else if (k == "natural") n_natural = v;
                                    break;
                                case 'o':
                                    if (k == "office") n_office = v;
                                    break;
                                case 'p':
                                    if (k == "place") n_place = v;
                                    else if ((k == "postal_code" || k == "postcode") && !postcode) postcode = v;
                                    else if (k == "power") n_power = v;
                                    break;
                                case 'r':
                                    if (k == "railway") n_railway = v;
                                    else if (k == "ref") n_ref = v;
                                    break;
                                case 's': if (k == "shop") n_shop = v; break;
                                case 't': if (k == "tourism") n_tourism = v; break;
                                case 'w':
                                    if (k == "waterway") n_waterway = v;
                                    else if (k == "wikipedia") n_wikipedia = v;
                                    else if (k == "wikidata") n_wikidata = v;
                                    break;
                            }
                        }
                        const auto each = tag_bundles::indexed_tags(tag_keys, tag_vals, ntags, st);
                        const auto key = pack_osm_id(gc::id_alloc::ObjectType::OSM_NODE, id);
                        if (host_data && !n_name && !n_name_en && has_numeric_ref(n_ref)) {
                            everything::Tags tags;
                            each([&](const auto& k, const auto& v) { tags.emplace_back(k, v); });
                            if (!everything::classify(tags, everything::Geometry::Point).empty())
                                tl_node_data->tags.numeric_refs.emplace_back(n_ref);
                        }
                        if (n_place) {
                            tl_node_data->tags.add(Use::Core, key, each);
                            tl_node_data->tags.add(Use::Wiki, key, each);
                        }
                        if ((housenumber || street || addr_place) && interpolation_refs.count(id)) {
                            tl_node_data->interpolation_members.emplace_back(id, InterpolationMember{
                                interpolation_number(housenumber ? housenumber : ""), street ? street : "", addr_place ? addr_place : "",
                                housenumber && postcode && *postcode ? static_cast<uint32_t>(tl_node_data->addr_coords.size()) : NO_DATA});
                        }
                        housenumber = address_number(housenumber, street_number, conscription_number);
                        if (!housenumber && postcode && *postcode)
                            tl_node_data->postcode_nodes.push_back({point_e7(lat, lng), tl_node_data->strings.add(postcode)});
                        if (housenumber) {
                            if (host_data) {
                                const bool member = roads->contains(id);
                                tl_node_data->tags.add(Use::Address, key, each, member);
                                if (!n_place) tl_node_data->tags.add(Use::Wiki, key, each);
                                if (member) tl_node_data->road_members.push_back(id);
                            }
                            // Nominatim's IsAddressPoint accepts any
                            // rank-30 row with a housenumber, even
                            // without addr:street — it resolves the
                            // street via parent_place_id. We index
                            // the node regardless of addr:street and
                            // backfill the street later via a
                            // nearest-named-street sweep. Empty
                            // street sentinel = "needs backfill".
                            tl_node_data->addr_coords.push_back({static_cast<float>(lat), static_cast<float>(lng)});
                            tl_node_data->addr_cells.push_back(point_to_cell(lat, lng).id());
                            auto& strs = tl_node_data->strings;
                            tl_node_data->addr_strings.push_back({strs.add(housenumber),
                                (street && street[0]) ? strs.add(street) : StringDict::kNone});
                            tl_node_data->addr_postcodes.push_back(
                                (postcode && postcode[0]) ? strs.add(postcode) : StringDict::kNone);
                            tl_node_data->addr_cities.push_back((city && city[0]) ? strs.add(city) : StringDict::kNone);
                            tl_node_data->addr_osm_node_ids.push_back(id);
                            tl_node_data->count++;
                        }

                        // Prefer name:en when present (user-facing English-only mode)
                        const char* best_name = (n_name_en && n_name_en[0]) ? n_name_en : n_name;

                        // POI node extraction.
                        {
                            auto cls = classify_poi(n_tourism, n_historic, n_boundary,
                                n_amenity, n_leisure, n_natural, n_railway, n_aeroway,
                                n_man_made, n_building, n_craft, n_power, n_place, n_waterway,
                                n_office,
                                n_wikipedia, n_wikidata,
                                n_highway, n_shop, n_landuse, n_emergency, /*footway=*/nullptr, /*area=*/false);
                            const char* name = poi_name(n_name_en, n_name);
                            if ((!cls || !name) && cfg.everything) {
                                for (size_t i = 0; i < ntags; ++i)
                                    if (tag_keys[i] < st.size() && everything::import_rules().count(st[tag_keys[i]])) {
                                        tl_node_data->everything_poi_nodes.push_back(id);
                                        break;
                                    }
                            }
                            if (cls && name) {
                                const bool member = host_data && roads->contains(id);
                                tl_node_data->tags.add_poi(key, each, cls->class_key, false, host_data, member);
                                if (member && !housenumber) tl_node_data->road_members.push_back(id);
                                PoiRecord pr{};
                                pr.lat = static_cast<float>(lat);
                                pr.lng = static_cast<float>(lng);
                                pr.vertex_offset = NO_DATA;
                                pr.vertex_count = 0;
                                pr.name_id = 0; // will be set during merge
                                pr.category = static_cast<uint8_t>(cls->category);
                                pr.tier = cls->tier;
                                pr.flags = cls->flags;
                                tl_node_data->poi_records.push_back(pr);
                                tl_node_data->poi_osm_node_ids.push_back(id);
                                tl_node_data->poi_names.push_back(tl_node_data->strings.add(name));
                                float ele_val = 0;
                                if (n_ele) { char* end; ele_val = std::strtof(n_ele, &end); if (end == n_ele) ele_val = 0; }
                                tl_node_data->poi_elevations.push_back(ele_val);
                                uint32_t qid = 0;
                                if (n_wikidata && n_wikidata[0] == 'Q') {
                                    qid = static_cast<uint32_t>(std::strtoul(n_wikidata + 1, nullptr, 10));
                                }
                                tl_node_data->poi_qids.push_back(qid);
                                tl_node_data->poi_count++;
                            }
                        }

                        // Place nodes (settlements). Nominatim uses `ref` as the
                        // display name when `name` is missing (see name_keys
                        // handling in icu_tokenizer output builders) — most
                        // commonly on numeric-ref quarter nodes like Moscow's
                        // place=quarter ref=18 node. Fall back to ref so these
                        // show up in the address walk.
                        const char* place_name = best_name;
                        if (!place_name && n_ref && n_ref[0]) place_name = n_ref;
                        if (n_place && place_name) {
                            // Settlement types that we store as searchable place_nodes
                            PlaceType settlement_pt = PlaceType::UNKNOWN;
                            if (std::strcmp(n_place, "city") == 0) settlement_pt = PlaceType::CITY;
                            else if (std::strcmp(n_place, "town") == 0) settlement_pt = PlaceType::TOWN;
                            else if (std::strcmp(n_place, "village") == 0) settlement_pt = PlaceType::VILLAGE;
                            else if (std::strcmp(n_place, "suburb") == 0) settlement_pt = PlaceType::SUBURB;
                            else if (std::strcmp(n_place, "hamlet") == 0) settlement_pt = PlaceType::HAMLET;
                            else if (std::strcmp(n_place, "neighbourhood") == 0) settlement_pt = PlaceType::NEIGHBOURHOOD;
                            else if (std::strcmp(n_place, "quarter") == 0) settlement_pt = PlaceType::QUARTER;
                            else if (std::strcmp(n_place, "locality") == 0) settlement_pt = PlaceType::LOCALITY;
                            else if (std::strcmp(n_place, "isolated_dwelling") == 0) settlement_pt = PlaceType::ISOLATED_DWELLING;
                            else if (std::strcmp(n_place, "farm") == 0) settlement_pt = PlaceType::FARM;
                            else if (std::strcmp(n_place, "square") == 0) settlement_pt = PlaceType::SQUARE;
                            else if (std::strcmp(n_place, "borough") == 0) settlement_pt = PlaceType::BOROUGH;

                            if (settlement_pt != PlaceType::UNKNOWN) {
                                PlaceNode pn{};
                                pn.lat = static_cast<float>(lat);
                                pn.lng = static_cast<float>(lng);
                                pn.place_type = static_cast<uint8_t>(settlement_pt);
                                // Its type's rank, which the rank pass promotes where a
                                // relation of that rank holds it; an extract without
                                // boundaries takes no pass.
                                pn.rank_address = place_node_rank(pn.place_type);
                                tl_node_data->place_nodes.push_back(pn);
                                tl_node_data->place_osm_node_ids.push_back(id);
                                tl_node_data->place_points.push_back(point_e7(lat, lng));
                                tl_node_data->place_names.push_back(tl_node_data->strings.add(place_name));
                            }
                        }

                        // Every place node a boundary or place area may link
                        // (find_linked_place): of any place value, named by its
                        // name tag, of a wikidata or a relation's label member.
                        if (n_place && n_place[0]) {
                            const bool named = n_name && n_name[0], of_wikidata = n_wikidata && n_wikidata[0];
                            if (named || of_wikidata || wanted_label_nodes.count(id) > 0)
                                tl_node_data->link_candidates.add(
                                    id, point_e7(lat, lng), static_cast<uint8_t>(place_value_of(n_place)),
                                    named ? lowercase_utf8(n_name) : std::string(), of_wikidata ? n_wikidata : "",
                                    n_name_en ? n_name_en : "", named ? n_name : "");
                        }
                    }
                });

                // Reset thread_local for next use
                roads.reset();
                if (host_data) {
                    roads = std::make_unique<SparseNodeIndex>(MAX_NODE_ID_DEFAULT);
                    for (const auto& local : ntld)
                        for (const auto id : local.road_members) roads->mark(id);
                }
                interpolation_refs = {};
                for (auto& local : ntld) data.search_tags->absorb(local.tags);
                tl_node_data = nullptr;
                uint64_t total_nodes = 0;
                for (const auto& local : ntld) total_nodes += local.nodes;
                std::cerr << "  Node index: kept " << index.marked() << " of "
                          << total_nodes << " nodes." << std::endl;
                log_phase("    Pass 2: node streaming", _st, _sc);

                // The address point and POI arrays, GiBs on planet, grow
                // while the strings merge: growing zero-fills on one core.
                const auto addr_at = local_offsets(ntld, [](const auto& l) { return l.addr_coords.size(); });
                const auto poi_at = local_offsets(ntld, [](const auto& l) { return l.poi_records.size(); });
                auto addrs_grown = std::async(std::launch::async, [&] { return grow_addr_points(data, addr_at.back()); });
                auto pois_grown = std::async(std::launch::async, [&] {
                    const size_t n = poi_at.back();
                    return std::array<size_t, 4>{grow_by(data.poi_records, n), grow_by(data.poi_osm_ids, n),
                                                 grow_by(poi_elevations, n), grow_by(poi_qids, n)};
                });

                // Pool ids per thread, interned in the order the merges
                // below meet each thread's strings: address points, POI
                // nodes, then place nodes, thread by thread.
                auto _mt = _st;
                auto _mc = _sc;
                const size_t n_tl = ntld.size();
                std::vector<const StringDict*> dicts;
                for (const auto& local : ntld) dicts.push_back(&local.strings);
                std::vector<uint32_t> run_dict(3 * n_tl);
                for (size_t r = 0; r < run_dict.size(); r++) run_dict[r] = static_cast<uint32_t>(r % n_tl);
                const auto name_ids = intern_dicts(dicts, run_dict, [&](uint32_t r, auto&& emit) {
                    const auto& local = ntld[r % n_tl];
                    if (r < n_tl) {
                        for (const auto& node : local.postcode_nodes) emit(node.code);
                        for (size_t j = 0; j < local.addr_strings.size(); j++) {
                            emit(local.addr_strings[j].second);
                            emit(local.addr_strings[j].first);
                            emit(local.addr_postcodes[j]);
                            emit(local.addr_cities[j]);
                        }
                    } else {
                        for (uint32_t code : r < 2 * n_tl ? local.poi_names : local.place_names) emit(code);
                    }
                }, data.string_pool);
                // The addresses' addr:city values go to a pool of their own
                // too, the postal cities' votes', which no file holds.
                std::vector<uint32_t> city_runs(n_tl);
                for (size_t r = 0; r < n_tl; r++) city_runs[r] = static_cast<uint32_t>(r);
                const auto city_ids = intern_dicts(dicts, city_runs, [&](uint32_t r, auto&& emit) {
                    for (uint32_t code : ntld[r].addr_cities) emit(code);
                }, data.postal_vote_pool);
                log_phase("      Node merge: strings", _mt, _mc);

                // Merge address points
                const size_t addr_base = addrs_grown.get();
                for (size_t k = 0; k < ntld.size(); ++k) {
                    for (auto node : ntld[k].postcode_nodes) {
                        node.code = name_ids[k](node.code);
                        data.postcode_nodes.push_back(node);
                    }
                    for (auto& [id, member] : ntld[k].interpolation_members) {
                        if (member.postcode_node != NO_DATA) member.postcode_node += addr_base + addr_at[k];
                        interpolation_members.emplace(id, std::move(member));
                    }
                }
                parallel_for_parts(addr_at, kMergeGrain, [&](size_t k, size_t begin, size_t end, size_t at) {
                    const auto& local = ntld[k];
                    const auto& ids = name_ids[k];
                    for (size_t j = begin; j < end; j++, at++) {
                        int64_t node_id = j < local.addr_osm_node_ids.size() ? local.addr_osm_node_ids[j] : 0;
                        put_addr_point(data, addr_base + at, local.addr_coords[j].lat, local.addr_coords[j].lng,
                                       ids(local.addr_strings[j].first), ids(local.addr_strings[j].second),
                                       ids(local.addr_postcodes[j]), ids(local.addr_cities[j]), local.addr_cells[j],
                                       pack_osm_id(gc::id_alloc::ObjectType::OSM_NODE, node_id), NO_DATA, 0,
                                       city_ids[k](local.addr_cities[j]));
                    }
                });
                uint64_t total_addrs = 0;
                for (const auto& local : ntld) total_addrs += local.count;
                log_phase("      Node merge: address points", _mt, _mc);

                // Merge POI node records
                const std::array<size_t, 4> poi_bases = pois_grown.get();
                const size_t poi_base = poi_bases[0];
                const size_t poi_osm_base = poi_bases[1];
                const size_t poi_ele_base = poi_bases[2];
                const size_t poi_qid_base = poi_bases[3];
                parallel_for_parts(poi_at, kMergeGrain, [&](size_t k, size_t begin, size_t end, size_t at) {
                    const auto& local = ntld[k];
                    for (size_t j = begin; j < end; j++, at++) {
                        auto pr = local.poi_records[j];
                        pr.name_id = name_ids[k](local.poi_names[j]);
                        data.poi_records[poi_base + at] = pr;
                        // Strategy-2 stable identity: node-sourced POI.
                        int64_t poi_node_id = j < local.poi_osm_node_ids.size() ? local.poi_osm_node_ids[j] : 0;
                        data.poi_osm_ids[poi_osm_base + at] =
                            pack_osm_id(gc::id_alloc::ObjectType::OSM_NODE, poi_node_id);
                        poi_elevations[poi_ele_base + at] = local.poi_elevations[j];
                        poi_qids[poi_qid_base + at] = local.poi_qids[j];
                    }
                });
                uint64_t total_poi_nodes = 0;
                for (const auto& local : ntld) total_poi_nodes += local.poi_count;
                if (cfg.everything) {
                    size_t total_member_nodes = total_poi_nodes;
                    for (const auto& local : ntld) total_member_nodes += local.everything_poi_nodes.size();
                    poi_nodes.reserve(total_member_nodes);
                    for (const auto& local : ntld) {
                        poi_nodes.insert(poi_nodes.end(), local.poi_osm_node_ids.begin(), local.poi_osm_node_ids.end());
                        poi_nodes.insert(poi_nodes.end(), local.everything_poi_nodes.begin(), local.everything_poi_nodes.end());
                    }
                    parallel_sort(poi_nodes.begin(), poi_nodes.end(), std::less<>(), num_threads);
                }
                log_phase("      Node merge: POI nodes", _mt, _mc);

                // Merge place nodes
                const auto place_at = local_offsets(ntld, [](const auto& l) { return l.place_nodes.size(); });
                const size_t place_base = grow_by(data.place_nodes, place_at.back());
                const size_t place_osm_base = grow_by(data.place_osm_ids, place_at.back());
                const size_t place_point_base = grow_by(data.place_points, place_at.back());
                parallel_for_parts(place_at, kMergeGrain, [&](size_t k, size_t begin, size_t end, size_t at) {
                    const auto& local = ntld[k];
                    for (size_t j = begin; j < end; j++, at++) {
                        auto pn = local.place_nodes[j];
                        pn.name_id = name_ids[k](local.place_names[j]);
                        data.place_nodes[place_base + at] = pn;
                        // Strategy-2 stable identity: place_nodes are always
                        // settlement nodes from the OSM node stream.
                        int64_t place_node_id = j < local.place_osm_node_ids.size() ? local.place_osm_node_ids[j] : 0;
                        data.place_osm_ids[place_osm_base + at] =
                            pack_osm_id(gc::id_alloc::ObjectType::OSM_NODE, place_node_id);
                        data.place_points[place_point_base + at] = local.place_points[j];
                    }
                });
                for (auto& local : ntld) data.link_candidates.append(std::move(local.link_candidates));
                std::cerr << "  Link candidates: " << data.link_candidates.nodes.size()
                          << " place nodes a boundary may link." << std::endl;
                std::cerr << "  Node processing complete: " << total_addrs
                          << " address points, " << total_poi_nodes
                          << " POI nodes, " << data.place_nodes.size()
                          << " place nodes collected." << std::endl;
                log_phase("    Pass 2: node merge", _st, _sc);
            }
            log_phase("Pass 2: node processing", _pt, _cpu);
            // Nodes with ids past MAX_NODE_ID_DEFAULT were silently dropped
            // (they'd resolve to lat/lng 0,0 in every way that references
            // them). Fail loudly the day OSM ids outgrow the index capacity —
            // the fix is bumping MAX_NODE_ID_DEFAULT.
            if (uint64_t oc = index.over_capacity()) {
                throw std::runtime_error("node index: " + std::to_string(oc) +
                    " node ids exceed MAX_NODE_ID_DEFAULT capacity — bump MAX_NODE_ID_DEFAULT");
            }

            std::vector<uint32_t> poi_node_buckets;
            if (!poi_nodes.empty()) {
                const auto n = uint64_t(poi_nodes.back()) >> POI_NODE_BUCKET_BITS;
                poi_node_buckets.resize(n + 2);
                size_t pos = 0;
                for (uint64_t bucket = 0; bucket <= n + 1; ++bucket) {
                    while (pos < poi_nodes.size() && poi_nodes[pos] < int64_t(bucket << POI_NODE_BUCKET_BITS)) ++pos;
                    poi_node_buckets[bucket] = pos;
                }
            }
            auto is_poi_node = [&](int64_t node) {
                const auto bucket = uint64_t(node) >> POI_NODE_BUCKET_BITS;
                return bucket + 1 < poi_node_buckets.size() &&
                       std::binary_search(poi_nodes.begin() + poi_node_buckets[bucket],
                                          poi_nodes.begin() + poi_node_buckets[bucket + 1], node);
            };

            // --- Pass 2b: Way processing (fully parallel) ---
            std::cerr << "  Processing ways with " << num_threads << " threads..." << std::endl;
            {
                // Thread-local data for parallel way processing
                struct ThreadLocalData {
                    tag_bundles::Collections tags;
                    std::vector<std::pair<int64_t, uint32_t>> poi_members;
                    std::vector<WayHeader> ways;
                    std::vector<int64_t> way_osm_ids;  // parallel to ways; stable identity for strategy-2 allocator
                    std::vector<NodeCoord> street_nodes;
                    std::vector<DeferredWay> deferred_ways;
                    std::vector<InterpWay> interp_ways;
                    std::vector<SectionPostcodeNodes> postcode_nodes;
                    std::vector<ParsedData::PostcodeNode> postcode_observations;
                    std::vector<NodeCoord> interp_nodes;
                    std::vector<DeferredInterp> deferred_interps;
                    std::vector<NodeCoord> building_addrs;  // centroids
                    std::vector<uint64_t> building_addr_cells;  // their street cells
                    // Flat polygon storage, parallel to building_addrs via
                    // (offset, count) into building_addr_poly_verts. Stored as
                    // NodeCoord (2× float = 8 bytes/vertex) instead of
                    // pair<double,double> (16 bytes/vertex), and flat rather
                    // than vector<vector<...>>, to keep thread-local peak
                    // memory bounded during parallel way parsing.
                    std::vector<NodeCoord> building_addr_poly_verts;
                    std::vector<uint32_t> building_addr_poly_off;   // NO_DATA = no polygon
                    std::vector<uint32_t> building_addr_poly_cnt;   // 0 = no polygon
                    std::vector<int64_t> building_addr_osm_way_ids; // parallel to building_addrs; strategy-2 stable identity
                    std::vector<int64_t> interp_osm_way_ids;        // parallel to interp_ways; strategy-2 stable identity
                    // Strings below are codes into `strings` (kNone: none).
                    StringDict strings;
                    std::vector<uint32_t> way_strings;      // way name (name:en ?: name)
                    std::vector<uint32_t> way_orig_names;   // way original name (always name tag)
                    std::vector<std::pair<uint32_t, uint32_t>> addr_strings; // building addr {hn, street}
                    std::vector<uint32_t> addr_postcodes; // parallel to addr_strings
                    std::vector<uint32_t> addr_cities;    // addr:city, parallel to addr_strings
                    std::vector<uint32_t> interp_strings;   // interp street name strings
                    uint64_t way_count = 0;
                    uint64_t building_addr_count = 0;
                    uint64_t interp_count = 0;
                    // Way geometries for parallel admin assembly. Locations
                    // stay packed (8 B, not 16) through ring assembly.
                    struct WayGeomEntry {
                        int64_t way_id;
                        std::vector<PackedLocation> locs;
                        int64_t first_node_id;
                        int64_t last_node_id;
                    };
                    std::vector<WayGeomEntry> way_geoms;
                    // Closed-way admin polygons (ways with boundary=administrative)
                    struct ClosedWayAdmin {
                        std::vector<PackedLocation> vertices;
                        std::string name;
                        uint8_t admin_level;
                        std::string country_code;
                        int64_t way_id;           // source closed-way id (strategy-2 stable identity)
                        uint8_t own_place_value;  // PlaceValue of its place tag (AdminPolygon's)
                        AdminTags tags;           // its name and wikidata tags, for the links
                    };
                    std::vector<ClosedWayAdmin> closed_way_admins;
                    // Named administrative ways that had a polygon in the previous build
                    // and are no closed way admin now (carry_admin_boundaries).
                    std::vector<CarryCandidate> carry_ways;
                    // Closed administrative ways of levels 2 to 4: kept for their country
                    // code, or dropped.
                    size_t country_ways = 0, dropped_ways = 0;
                    // POI way data
                    struct PoiWayEntry {
                        PoiRecord record;
                        uint32_t name;  // code into strings
                        std::vector<NodeCoord> vertices;
                        // The simplified quality's outline, empty where it
                        // stores the exact one (poi_outlines.h).
                        std::vector<NodeCoord> simplified;
                        float elevation;
                        uint32_t qid;
                        int64_t osm_way_id; // strategy-2 stable identity
                    };
                    std::vector<PoiWayEntry> poi_ways;
                    // POI way geometries for relation assembly
                    std::vector<WayGeomEntry> poi_way_geoms;
                    // The water layer's: its relations' member ways, its
                    // closed ways and the lines that name river areas.
                    std::vector<WayGeomEntry> water_way_geoms, island_geoms;
                    std::vector<water::ClosedWayArea> island_ways;
                    std::vector<land::CoastWay> coasts;
                    std::vector<water::ClosedWayArea> water_closed;
                    std::vector<water::LineIn> water_lines;
                };

                static thread_local ThreadLocalData* tl_way_data = nullptr;
                std::vector<ThreadLocalData> tld(num_threads);
                std::atomic<unsigned> next_tl_way{0};
                auto _st = std::chrono::steady_clock::now();
                auto _sc = CpuTicks::now();

                pbf.read_ways_streaming([&](int64_t way_id, const WayRefs& refs,
                    const uint32_t* tag_keys, const uint32_t* tag_vals, size_t ntags,
                    const std::vector<std::string>& st) {

                    if (!tl_way_data) {
                        unsigned idx = next_tl_way.fetch_add(1);
                        tl_way_data = &tld[idx % tld.size()];
                    }
                    auto& local = *tl_way_data;
                    const auto each = tag_bundles::indexed_tags(tag_keys, tag_vals, ntags, st);
                    const uint64_t key = way_boundary_id(way_id);

                    const WayTags t = parse_way_tags(tag_keys, tag_vals, ntags, st);
                    const char* t_best_name = t.best_name();
                    bool has_poi_tags = t.has_poi_tags();

                    // Early exit: if no relevant tags, skip expensive node resolution
                    bool relation_member = !refs.empty() && (is_admin_way(way_id) || is_poi_way(way_id));
                    const bool water_member = !refs.empty() && is_water_way(way_id);
                    const bool waterway_member = !refs.empty() && in_waterway(way_id);
                    const bool water_wanted = !refs.empty() &&
                        water_way_wanted(t, water_member, waterway_member, [&] {
                            const auto& r = refs.get();
                            return r.size() >= 4 && r.front() == r.back();
                        });
                    if (cfg.everything && !t_best_name && t.highway && is_unnamed_address_road(t.highway) && refs.get().size() >= 2)
                        for (auto ref : refs.get())
                            if (is_poi_node(ref)) local.poi_members.emplace_back(ref, NO_DATA);
                    const bool other_layers = way_needs_nodes(t, relation_member);
                    const bool coast_way = !refs.empty() && coastline(t);
                    const bool island_rel = !refs.empty() && island_member(way_id);
                    const bool island = !refs.empty() && island_way(t, refs);
                    if (!other_layers && !water_wanted && !coast_way && !island_rel && !island) return;
                    const std::vector<int64_t>& ref_list = refs.get();
                    const int64_t* refs_data = ref_list.data();
                    const size_t refs_size = ref_list.size();

                    // Pre-resolve all node locations
                    thread_local std::vector<PackedLocation> resolved_locs;
                    resolved_locs.clear();
                    resolved_locs.reserve(refs_size);
                    bool all_valid = true;
                    for (size_t ri = 0; ri < refs_size; ri++) {
                        auto loc = index.get(static_cast<uint64_t>(refs_data[ri]));
                        resolved_locs.push_back(loc);
                        if (!loc.valid()) all_valid = false;
                    }

                    // The water layer's ways. The other layers read only the
                    // ways way_needs_nodes resolves, as if the water layer
                    // weren't there. A node the input lacks joins nothing: a
                    // member way short of one is left out, so its relation
                    // is, as for a missing member, and a line breaks there.
                    if (all_valid && !resolved_locs.empty()) {
                        if (coast_way && refs_size > 1 &&
                            std::all_of(resolved_locs.begin(), resolved_locs.end(),
                                        [](auto p) { return p.lat_e7 < land::kTreatyLatitudeE7; }))
                            local.coasts.push_back({way_id, ref_list.front(), ref_list.back(), resolved_locs});
                        if (island_rel)
                            local.island_geoms.push_back({way_id, resolved_locs, ref_list.front(), ref_list.back()});
                        if (island) {
                            water::ObjectTags tags;
                            tags.name = t.best_name();
                            tags.code = land::island_kind(t.place);
                            local.island_ways.push_back({way_id, std::move(tags), resolved_locs});
                        }
                    }
                    if (water_wanted) {
                        if (water_member && all_valid)
                            local.water_way_geoms.push_back({way_id, std::vector<PackedLocation>(resolved_locs.begin(), resolved_locs.end()),
                                                             refs_data[0], refs_data[refs_size-1]});
                        if (refs_size >= 4 && refs_data[0] == refs_data[refs_size-1] && all_valid) {
                            water::ObjectTags wtags = water_way_tags(t);
                            if (water::in_scope(wtags))
                                local.water_closed.push_back({way_id, std::move(wtags),
                                                              std::vector<PackedLocation>(resolved_locs.begin(), resolved_locs.end())});
                        }
                        // A line's way tags; key_lines keys it once every
                        // input's waterway relations are in. A stream of a
                        // waterway relation is its river's line whatever
                        // its own waterway tag (a reach tagged as a stream).
                        if (waterway_member || water::is_naming_waterway(t.waterway)) {
                            water::LineIn line;
                            line.way = way_id;
                            if (t.name) line.name = t.name;
                            if (t.name_en) line.name_en = t.name_en;
                            line.way_qid = water::qid_of(t.wikidata);
                            uint32_t run = 0, longest = 0;
                            for (const auto& loc : resolved_locs) {
                                if (loc.valid()) {
                                    line.vertices.push_back(loc);
                                    longest = std::max(longest, ++run);
                                } else if (run) {
                                    line.runs.push_back(run);
                                    run = 0;
                                }
                            }
                            if (run && !line.runs.empty()) line.runs.push_back(run);
                            if (longest >= 2) local.water_lines.push_back(std::move(line));
                        }
                    }
                    if (!other_layers) return;

                    // Address interpolation
                    if (t.interpolation) {
                        if (!all_valid || refs_size < 2) return;
                        const char* street = t.street;
                        const char* place = t.addr_place;
                        if (!street && !place) {
                            for (int64_t ref : ref_list) {
                                const auto it = interpolation_members.find(ref);
                                if (it == interpolation_members.end()) continue;
                                const auto& member = it->second;
                                if (member.street.empty() && member.place.empty()) continue;
                                if (!member.street.empty()) street = member.street.c_str();
                                if (!member.place.empty()) place = member.place.c_str();
                                break;
                            }
                        }
                        for (auto& range : interpolation_ranges(ref_list, resolved_locs, interpolation_members, t.interpolation)) {
                            const uint32_t interp_id = static_cast<uint32_t>(local.interp_ways.size());
                            InterpWay iw{};
                            iw.node_offset = static_cast<uint32_t>(local.interp_nodes.size());
                            iw.node_count = static_cast<uint16_t>(range.nodes.size());
                            iw.interpolation = OSM_INTERPOLATION_FLAG | interpolation_step(t.interpolation);
                            iw.start_number = range.first;
                            iw.end_number = range.last;
                            local.interp_nodes.insert(local.interp_nodes.end(), range.nodes.begin(), range.nodes.end());
                            local.interp_ways.push_back(iw);
                            local.postcode_nodes.push_back(range.postcode_nodes);
                            // The origin way and first numbered member distinguish all its sections.
                            const int64_t segment_id = (way_id << INTERPOLATION_MEMBER_BITS) | range.member_index;
                            local.interp_osm_way_ids.push_back(segment_id);
                            local.interp_strings.push_back(street ? local.strings.add(street) : StringDict::kNone);
                            local.deferred_interps.push_back({interp_id, iw.node_offset, iw.node_count});
                            if (host_data) {
                                local.tags.add(Use::Interpolation, way_boundary_id(segment_id), [&](auto put) {
                                    put("addr:interpolation", t.interpolation);
                                    if (street) put("addr:street", street);
                                    if (place) put("addr:place", place);
                                });
                            }
                            local.interp_count++;
                        }
                        return;
                    }

                    if (!t.housenumber && t.postcode && all_valid && refs_size >= 2 &&
                        !(t.boundary && std::strcmp(t.boundary, "postal_code") == 0)) {
                        auto midpoint = postcode_way_centre(resolved_locs, refs_data[0] == refs_data[refs_size - 1] &&
                                                                              !(t.area && std::strcmp(t.area, "no") == 0));
                        local.postcode_observations.push_back({midpoint, local.strings.add(t.postcode)});
                    }

                    // Building addresses — index regardless of whether
                    // addr:street is present. Missing streets are
                    // backfilled via the nearest-named-street sweep
                    // after way indexing, matching Nominatim's
                    // parent_place_id resolution behaviour. A named water
                    // street is no address point, whatever its addr:* tags
                    // (poi_water_street), and is a polygon in Nominatim of
                    // area=yes alone (init.lua process_way): of none it is
                    // the line the street index holds, which its POI's
                    // polygon takes no highway flag beside. One whose street
                    // the build holds nowhere, as that polygon or as a line
                    // of the street index, which takes no
                    // highway=construction (is_included_highway), keeps its
                    // address.
                    const char* housenumber = t.housenumber;
                    const bool street_line = t.highway && is_included_highway_full(t.highway, t.footway) &&
                                             t_best_name && refs_size >= 2 && all_valid;
                    const bool water_street = t_best_name && refs_size >= 4 && refs_data[0] == refs_data[refs_size - 1] &&
                                              poi_water_street(t.natural, t.landuse, t.highway, t.footway, t.place);
                    const bool water_street_line = water_street && !(t.area && std::strcmp(t.area, "yes") == 0);
                    const bool water_street_held = water_street && all_valid && (!water_street_line || street_line);
                    if (housenumber && refs_size > 0 && !water_street_held) {
                        const char* street = t.street;
                        double sum_lat = 0, sum_lng = 0; int valid = 0;
                        for (const auto& loc : resolved_locs) {
                            if (loc.valid()) { sum_lat += loc.lat(); sum_lng += loc.lon(); valid++; }
                        }
                        if (valid > 0) {
                            double clat = sum_lat/valid, clng = sum_lng/valid;
                            NodeCoord centroid{static_cast<float>(clat), static_cast<float>(clng)};
                            local.building_addrs.push_back(centroid);
                            local.building_addr_cells.push_back(point_to_cell(centroid.lat, centroid.lng).id());
                            local.building_addr_osm_way_ids.push_back(way_id);
                            local.addr_strings.push_back({local.strings.add(housenumber),
                                (street && street[0]) ? local.strings.add(street) : StringDict::kNone});
                            local.addr_postcodes.push_back(
                                (t.postcode && t.postcode[0]) ? local.strings.add(t.postcode) : StringDict::kNone);
                            local.addr_cities.push_back((t.city && t.city[0]) ? local.strings.add(t.city) : StringDict::kNone);
                            // Polygon vertices for closed ways (buildings).
                            // Lets the server compute exact distance-to-
                            // polygon for Nominatim parity instead of the
                            // centroid-minus-10m approximation. Cap at 20
                            // vertices — addr-point distance only needs a
                            // coarse shape, and tight caps bound thread-
                            // local memory during parallel parse.
                            uint32_t poly_off = NO_DATA;
                            uint32_t poly_cnt = 0;
                            if (refs_size >= 4 && refs_data[0] == refs_data[refs_size-1] && all_valid) {
                                std::vector<std::pair<double,double>> poly_pts;
                                poly_pts.reserve(refs_size);
                                for (const auto& loc : resolved_locs)
                                    poly_pts.push_back({loc.lat(), loc.lon()});
                                constexpr size_t MAX_ADDR_POLY_VERTS = 20;
                                if (poly_pts.size() > MAX_ADDR_POLY_VERTS) {
                                    poly_pts = simplify_polygon(poly_pts, MAX_ADDR_POLY_VERTS);
                                }
                                poly_off = static_cast<uint32_t>(local.building_addr_poly_verts.size());
                                poly_cnt = static_cast<uint32_t>(poly_pts.size());
                                for (const auto& p : poly_pts)
                                    local.building_addr_poly_verts.push_back({static_cast<float>(p.first), static_cast<float>(p.second)});
                            }
                            local.building_addr_poly_off.push_back(poly_off);
                            local.building_addr_poly_cnt.push_back(poly_cnt);
                            if (host_data) {
                                local.tags.add(Use::Address, key, each);
                                local.tags.add(Use::Wiki, key, each);
                            }
                            local.building_addr_count++;
                        }
                    }

                    // Highway ways
                    if (street_line) {
                        uint32_t wid = static_cast<uint32_t>(local.ways.size());
                        uint32_t noff = static_cast<uint32_t>(local.street_nodes.size());
                        for (const auto& loc : resolved_locs)
                            local.street_nodes.push_back({static_cast<float>(loc.lat()), static_cast<float>(loc.lon())});
                        WayHeader header{}; header.node_offset = noff;
                        header.node_count = static_cast<uint16_t>(std::min(refs_size, size_t(MAX_NODE_COUNT)));
                        local.ways.push_back(header);
                        if (cfg.everything) {
                            for (size_t j = 0; j < refs_size; ++j)
                                if (is_poi_node(refs_data[j])) local.poi_members.emplace_back(refs_data[j], wid);
                            std::vector<tag_bundles::Pair> aliases;
                            each([&](std::string_view k, std::string_view v) {
                                if (k != "name" && k != "name:en" && tag_bundles::key_class(k) == tag_bundles::KeyClass::NAME)
                                    aliases.emplace_back(k, v);
                            });
                            local.tags.values[size_t(Use::RoadAliases)].add(key, tag_bundles::encode(aliases));
                        }
                        local.way_osm_ids.push_back(way_id);
                        const char* orig_name = t.name ? t.name : (t_best_name ? t_best_name : "");
                        local.way_strings.push_back(local.strings.add(t_best_name));
                        local.way_orig_names.push_back(orig_name[0] ? local.strings.add(orig_name) : StringDict::kNone);
                        local.deferred_ways.push_back({wid, noff, header.node_count});
                        if (host_data) {
                            local.tags.add(Use::Wiki, key, each);
                            auto members = [&](int64_t node) { return roads->contains(node); };
                            local.tags.values[size_t(Use::Street)].add(key, tag_bundles::street_bundle(each, refs_data, refs_size, members));
                        }
                        local.way_count++;
                    }

                    auto valid_locs = [&] {
                        std::vector<PackedLocation> geom;
                        geom.reserve(refs_size);
                        for (const auto& loc : resolved_locs)
                            if (loc.valid()) geom.push_back(loc);
                        return geom;
                    };

                    // Admin boundary member ways
                    if (refs_size > 0 && is_admin_way(way_id)) {
                        auto geom = valid_locs();
                        if (!geom.empty())
                            local.way_geoms.push_back({way_id, std::move(geom), refs_data[0], refs_data[refs_size-1]});
                    }

                    // POI way geometries for relation assembly
                    if (refs_size > 0 && is_poi_way(way_id)) {
                        auto geom = valid_locs();
                        if (!geom.empty())
                            local.poi_way_geoms.push_back({way_id, std::move(geom), refs_data[0], refs_data[refs_size-1]});
                    }

                    // Closed way POI polygons
                    if (has_poi_tags && t_best_name && refs_size >= 4 && refs_data[0] == refs_data[refs_size-1] && all_valid) {
                        auto cls = classify_poi(t.tourism, t.historic, t.boundary,
                            t.amenity, t.leisure, t.natural, t.railway, t.aeroway,
                            t.man_made, t.building, t.craft, t.power, t.place, t.waterway,
                            t.office,
                            t.wikipedia, t.wikidata,
                            t.highway, t.shop, t.landuse, t.emergency, t.footway, /*area=*/true);
                        if (cls) {
                            local.tags.add_poi(key, each, cls->class_key, true, host_data);
                            // Compute centroid
                            double sum_lat = 0, sum_lng = 0;
                            for (const auto& loc : resolved_locs) {
                                sum_lat += loc.lat(); sum_lng += loc.lon();
                            }
                            float clat = static_cast<float>(sum_lat / refs_size);
                            float clng = static_cast<float>(sum_lng / refs_size);

                            // Build polygon vertices
                            std::vector<std::pair<double,double>> poly_pts;
                            poly_pts.reserve(refs_size);
                            for (const auto& loc : resolved_locs)
                                poly_pts.push_back({loc.lat(), loc.lon()});

                            // The exact outline, and the simplified
                            // quality's beside it where that is another one.
                            std::vector<NodeCoord> verts;
                            verts.reserve(poly_pts.size());
                            for (const auto& [plat, plng] : poly_pts)
                                verts.push_back({static_cast<float>(plat), static_cast<float>(plng)});
                            std::vector<NodeCoord> simplified;
                            poi_outlines::Repair repair;
                            for (const auto& [plat, plng] : poi_outlines::simplified_outline(poly_pts, false, &repair))
                                simplified.push_back({static_cast<float>(plat), static_cast<float>(plng)});
                            count_repair(repair);

                            PoiRecord pr{};
                            pr.lat = clat;
                            pr.lng = clng;
                            pr.vertex_offset = 0; // set during merge
                            pr.vertex_count = static_cast<uint32_t>(verts.size());
                            pr.name_id = 0; // set during merge
                            pr.category = static_cast<uint8_t>(cls->category);
                            pr.tier = cls->tier;
                            pr.flags = cls->flags;
                            if (water_street_line) pr.flags &= static_cast<uint8_t>(~POI_FLAG_HIGHWAY);

                            float way_ele = 0;
                            if (t.ele) { char* end; way_ele = std::strtof(t.ele, &end); if (end == t.ele) way_ele = 0; }
                            uint32_t way_qid = 0;
                            if (t.wikidata && t.wikidata[0] == 'Q') {
                                way_qid = static_cast<uint32_t>(std::strtoul(t.wikidata + 1, nullptr, 10));
                            }
                            local.poi_ways.push_back({pr, local.strings.add(t_best_name), std::move(verts),
                                                      std::move(simplified), way_ele, way_qid, way_id});
                        }
                    }

                    // Closed way admin boundaries
                    const char* boundary = t.boundary;
                    if (boundary) {
                        bool is_admin = (std::strcmp(boundary, "administrative") == 0);
                        bool is_place_boundary = (std::strcmp(boundary, "place") == 0);
                        // A boundary=postal_code way is no postcode area:
                        // Nominatim's postcode_area makes one from relations
                        // only (init.lua process_tags).
                        // Nominatim's import makes a boundary of a named closed
                        // administrative way of any level, its place tag in its
                        // extratags (presets.lua MAIN_TAGS.all_boundaries, init.lua
                        // process_tags), and placex_insert drops one of level 4 or
                        // less (placex_triggers.sql:687-690): a boundary from level
                        // kMinBoundaryWayLevel, its level read as the import reads it
                        // (nominatim_admin_level). A level 2 way with a country code
                        // stays for the country alone, which the rank pass keeps out of
                        // every address.
                        // A boundary of a way as the import makes one, its level and
                        // whether its name and nodes make one today.
                        const uint8_t al = is_admin ? nominatim_admin_level(t.admin_level) : 0;
                        const char* iso = al == 2 ? t.iso : nullptr;
                        uint8_t level = 0;
                        if (al >= kMinBoundaryWayLevel && al <= kMaxBoundaryLevel) level = al;
                        else if (al == 2 && iso && iso[0]) level = 2;
                        if (level != 0 && kMaxAdminLevel > 0 && level > kMaxAdminLevel) level = 0;
                        const char* aname = t_best_name;
                        const bool closed = refs_size >= 4 && refs_data[0] == refs_data[refs_size-1];
                        const bool whole = aname && aname[0] && all_valid && resolved_locs.size() >= 3;
                        if (is_admin && closed) {
                            if (whole && al >= 2 && al < kMinBoundaryWayLevel) (level == 2 ? local.country_ways : local.dropped_ways)++;
                            if (level != 0 && whole) {
                                std::vector<PackedLocation> verts(resolved_locs.begin(), resolved_locs.end());
                                local.tags.add(Use::Core, key, each);
                                local.tags.add(Use::Wiki, key, each);
                                local.closed_way_admins.push_back({std::move(verts), std::string(aname), level,
                                                                   level == 2 ? std::string(iso) : std::string(), way_id,
                                                                   static_cast<uint8_t>(boundary_place_value(t.place)),
                                                                   way_link_tags(t, way_id)});
                            }
                        }
                        // A named one that builds none today (open now, or short of
                        // a node) but had a polygon in the previous build: a
                        // candidate to carry, its tags in the search tags as a
                        // closed way admin's are.
                        if (is_admin && level != 0 && aname && aname[0] && !(closed && whole) &&
                            carry_source.knows_previous() && carry_source.had(key)) {
                            if (carry_source.on()) {
                                local.tags.add(Use::Core, key, each);
                                local.tags.add(Use::Wiki, key, each);
                            }
                            CarryCandidate c;
                            c.boundary = key;
                            c.name = aname;
                            c.admin_level = level;
                            if (level == 2) c.country_code = iso;
                            const uint8_t own = static_cast<uint8_t>(boundary_place_value(t.place));
                            c.own_place_value = own;
                            c.place_type_override = static_cast<uint8_t>(place_label_of(static_cast<PlaceValue>(own)));
                            c.tags = way_link_tags(t, way_id);
                            local.carry_ways.push_back(std::move(c));
                        }
                        // Closed way boundary=place (e.g., Washington DC)
                        if (is_place_boundary && refs_size >= 4 && refs_data[0] == refs_data[refs_size-1]) {
                            const char* aname = t_best_name;
                            if (aname && t.place) {
                                AdminPlaceType pt = classify_place_override(t.place);
                                if (is_address_place_type(pt) && all_valid && resolved_locs.size() >= 3) {
                                    std::vector<PackedLocation> verts(resolved_locs.begin(), resolved_locs.end());
                                    local.tags.add(Use::Core, key, each);
                                    local.tags.add(Use::Wiki, key, each);
                                    local.closed_way_admins.push_back({std::move(verts), std::string(aname), uint8_t(15), std::string(), way_id,
                                                                       static_cast<uint8_t>(place_value_of(t.place)), way_link_tags(t, way_id)});
                                }
                            }
                        }
                    }

                    // Plain place=* closed ways (no boundary tag). OSM
                    // commonly tags neighbourhoods, quarters, and
                    // suburbs as closed ways with `place=*` + `name`
                    // rather than as `boundary=place` + `place=*`.
                    // nominatim indexes both forms via placex (class
                    // = 'place' at import). we miss them if we gate
                    // only on boundary=place. example: qasr al
                    // doubara in cairo is a landuse=residential way
                    // with place=neighbourhood + name:en, and nominatim
                    // returns it as neighbourhood for queries inside
                    // the polygon.
                    if (!boundary && t.place && t_best_name
                            && refs_size >= 4 && refs_data[0] == refs_data[refs_size-1]) {
                        if (is_place_area_way(t.place) && all_valid && resolved_locs.size() >= 3) {
                            std::vector<PackedLocation> verts(resolved_locs.begin(), resolved_locs.end());
                            local.tags.add(Use::Core, key, each);
                            local.tags.add(Use::Wiki, key, each);
                            local.closed_way_admins.push_back({std::move(verts), std::string(t_best_name), uint8_t(15), std::string(),
                                                               way_id, static_cast<uint8_t>(place_value_of(t.place)),
                                                               way_link_tags(t, way_id)});
                        }
                    }
                });
                roads.reset();
                free_storage(poi_nodes);
                free_storage(poi_node_buckets);
                for (auto& local : tld) data.search_tags->absorb(local.tags);
                tl_way_data = nullptr;
                std::cerr << "  Parallel way processing complete." << std::endl;
                if (uint64_t miss = index.unmarked_lookups()) {
                    throw std::runtime_error("node index: " + std::to_string(miss) +
                        " way node lookups of ids the pre-scan did not mark");
                }
                // The way stream was the last reader of node coordinates:
                // admin/POI ring assembly reads data.way_geometries. Free
                // the index before the merge below copies the thread-local
                // data into ParsedData.
                index.release();
                std::cerr << "Released node index." << std::endl;
                log_phase("    Pass 2b: way streaming", _st, _sc);

                // Process areas/multipolygons — sequential fallback path
                // Merge thread-local way/interp data into main ParsedData
                std::cerr << "  Merging thread-local data..." << std::endl;
                // The street nodes and building polygon vertices, ~10 GiB
                // each on planet, grow while the strings and ways merge.
                auto street_node_buffer = [](auto& l) -> auto& { return l.street_nodes; };
                auto building_vertex_buffer = [](auto& l) -> auto& { return l.building_addr_poly_verts; };
                auto street_nodes_grown = grow_beside(data.street_nodes, tld, street_node_buffer);
                auto addr_vertices_grown = grow_beside(data.addr_vertices, tld, building_vertex_buffer);
                const size_t node_base = street_nodes_grown.first;
                const size_t bldg_vert_base = addr_vertices_grown.first;
                // Pool ids per thread, interned in the order the merge below
                // meets each thread's strings: its ways, building addresses,
                // interpolations, then POI ways.
                auto _mt = _st;
                auto _mc = _sc;
                std::vector<const StringDict*> dicts;
                for (const auto& local : tld) dicts.push_back(&local.strings);
                std::vector<uint32_t> run_dict(4 * tld.size());
                for (size_t r = 0; r < run_dict.size(); r++) run_dict[r] = static_cast<uint32_t>(r / 4);
                const auto name_ids = intern_dicts(dicts, run_dict, [&](uint32_t r, auto&& emit) {
                    const auto& local = tld[r / 4];
                    switch (r % 4) {
                    case 0:
                        for (size_t i = 0; i < local.ways.size(); i++) {
                            emit(local.way_strings[i]);
                            emit(local.way_orig_names[i]);
                        }
                        break;
                    case 1:
                        for (const auto& node : local.postcode_observations) emit(node.code);
                        for (size_t i = 0; i < local.building_addrs.size(); i++) {
                            emit(local.addr_strings[i].second);
                            emit(local.addr_strings[i].first);
                            emit(local.addr_postcodes[i]);
                            emit(local.addr_cities[i]);
                        }
                        break;
                    case 2:
                        for (uint32_t code : local.interp_strings) emit(code);
                        break;
                    default:
                        for (const auto& pw : local.poi_ways) emit(pw.name);
                        break;
                    }
                }, data.string_pool);
                // The building addresses' addr:city values, to the postal
                // cities' own pool (the node merge's).
                std::vector<uint32_t> city_runs(tld.size());
                for (size_t r = 0; r < tld.size(); r++) city_runs[r] = static_cast<uint32_t>(r);
                const auto city_ids = intern_dicts(dicts, city_runs, [&](uint32_t r, auto&& emit) {
                    for (uint32_t code : tld[r].addr_cities) emit(code);
                }, data.postal_vote_pool);
                log_phase("      Way merge: strings", _mt, _mc);
                parallel_for_each(tld.size(), [&](size_t k, unsigned) { free_storage(tld[k].strings); });
                uint64_t total_ways = 0, total_building_addrs = 0, total_interps = 0;
                for (const auto& local : tld) {
                    total_ways += local.way_count;
                    total_building_addrs += local.building_addr_count;
                    total_interps += local.interp_count;
                }

                // Each thread's buffers are freed as soon as they are merged
                // rather than when tld goes out of scope after admin assembly:
                // they hold tens of GiB on planet. Closed-way admins are
                // merged below.

                // Merge street ways
                const auto way_at = local_offsets(tld, [](const auto& l) { return l.ways.size(); });
                const auto node_at = local_offsets(tld, [](const auto& l) { return l.street_nodes.size(); });
                const size_t way_base = grow_by(data.ways, way_at.back());
                for (size_t k = 0; k < tld.size(); ++k) {
                    for (auto [node, way] : tld[k].poi_members)
                        data.poi_member_ways.emplace_back(node, way == NO_DATA ? NO_DATA : uint32_t(way_base + way_at[k] + way));
                    free_storage(tld[k].poi_members);
                }
                const size_t way_osm_base = grow_by(data.way_osm_ids, way_at.back());
                const size_t way_orig_base = grow_by(data.way_orig_name_ids, way_at.back());
                parallel_for_parts(way_at, kMergeGrain, [&](size_t k, size_t begin, size_t end, size_t at) {
                    const auto& local = tld[k];
                    const auto& name_id = name_ids[k];
                    const uint32_t node_offset = static_cast<uint32_t>(node_base + node_at[k]);
                    for (size_t i = begin; i < end; i++, at++) {
                        auto h = local.ways[i];
                        h.node_offset += node_offset;
                        h.name_id = name_id(local.way_strings[i]);
                        data.ways[way_base + at] = h;
                        data.way_osm_ids[way_osm_base + at] = i < local.way_osm_ids.size() ? local.way_osm_ids[i] : 0;
                        // Store original name for token matching
                        data.way_orig_name_ids[way_orig_base + at] = name_id(local.way_orig_names[i]);
                    }
                });

                // Remap deferred ways
                const auto deferred_at = local_offsets(tld, [](const auto& l) { return l.deferred_ways.size(); });
                const size_t deferred_base = grow_by(data.deferred_ways, deferred_at.back());
                parallel_for_parts(deferred_at, kMergeGrain, [&](size_t k, size_t begin, size_t end, size_t at) {
                    const auto& local = tld[k];
                    const uint32_t way_offset = static_cast<uint32_t>(way_base + way_at[k]);
                    const uint32_t node_offset = static_cast<uint32_t>(node_base + node_at[k]);
                    for (size_t i = begin; i < end; i++, at++) {
                        auto dw = local.deferred_ways[i];
                        dw.way_id += way_offset;
                        dw.node_offset += node_offset;
                        data.deferred_ways[deferred_base + at] = dw;
                    }
                });
                parallel_for_each(tld.size(), [&](size_t k, unsigned) {
                    auto& local = tld[k];
                    free_storage(local.ways);
                    free_storage(local.way_osm_ids);
                    free_storage(local.way_strings);
                    free_storage(local.way_orig_names);
                    free_storage(local.deferred_ways);
                });
                street_nodes_grown.second.get();
                copy_locals(data.street_nodes, node_base, tld, street_node_buffer);
                log_phase("      Way merge: street ways", _mt, _mc);

                // Merge building addresses. A thread's building polygons sit
                // back to back in point order, as they do in addr_vertices.
                const auto bldg_at = local_offsets(tld, [](const auto& l) { return l.building_addrs.size(); });
                const auto bldg_vert_at = local_offsets(tld, [](const auto& l) { return l.building_addr_poly_verts.size(); });
                const size_t bldg_base = grow_addr_points(data, bldg_at.back());
                parallel_for_parts(bldg_at, kMergeGrain, [&](size_t k, size_t begin, size_t end, size_t at) {
                    const auto& local = tld[k];
                    const auto& name_id = name_ids[k];
                    for (size_t i = begin; i < end; i++, at++) {
                        uint32_t poly_off = local.building_addr_poly_off[i];
                        uint32_t poly_cnt = local.building_addr_poly_cnt[i];
                        bool has_poly = poly_cnt > 0 && poly_off != NO_DATA;
                        int64_t bldg_way_id = i < local.building_addr_osm_way_ids.size()
                            ? local.building_addr_osm_way_ids[i] : 0;
                        put_addr_point(data, bldg_base + at, local.building_addrs[i].lat, local.building_addrs[i].lng,
                                       name_id(local.addr_strings[i].first), name_id(local.addr_strings[i].second),
                                       name_id(local.addr_postcodes[i]), name_id(local.addr_cities[i]),
                                       local.building_addr_cells[i],
                                       pack_osm_id(gc::id_alloc::ObjectType::OSM_WAY, bldg_way_id),
                                       has_poly ? static_cast<uint32_t>(bldg_vert_base + bldg_vert_at[k] + poly_off) : NO_DATA,
                                       has_poly ? poly_cnt : 0, city_ids[k](local.addr_cities[i]));
                    }
                });
                parallel_for_each(tld.size(), [&](size_t k, unsigned) {
                    auto& local = tld[k];
                    free_storage(local.building_addrs);
                    free_storage(local.building_addr_cells);
                    free_storage(local.building_addr_poly_off);
                    free_storage(local.building_addr_poly_cnt);
                    free_storage(local.building_addr_osm_way_ids);
                    free_storage(local.addr_strings);
                    free_storage(local.addr_postcodes);
                    free_storage(local.addr_cities);
                });
                addr_vertices_grown.second.get();
                copy_locals(data.addr_vertices, bldg_vert_base, tld, building_vertex_buffer);
                log_phase("      Way merge: building addresses", _mt, _mc);

                // Merge interpolation ways
                for (size_t k = 0; k < tld.size(); k++) {
                    auto& local = tld[k];
                    const auto& name_id = name_ids[k];
                    uint32_t interp_base = static_cast<uint32_t>(data.interp_ways.size());
                    uint32_t interp_node_base = static_cast<uint32_t>(data.interp_nodes.size());
                    for (size_t i = 0; i < local.interp_ways.size(); i++) {
                        auto iw = local.interp_ways[i];
                        iw.node_offset += interp_node_base;
                        iw.street_id = name_id(local.interp_strings[i]);
                        data.interp_ways.push_back(iw);
                        // Strategy-2 stable identity: PBF-sourced interp_way is from a way.
                        int64_t iw_osm_id = i < local.interp_osm_way_ids.size() ? local.interp_osm_way_ids[i] : 0;
                        data.interp_osm_ids.push_back(
                            pack_osm_id(gc::id_alloc::ObjectType::OSM_WAY, iw_osm_id));
                    }
                    for (auto observation : local.postcode_observations) {
                        observation.code = name_id(observation.code);
                        data.postcode_nodes.push_back(observation);
                    }
                    section_postcode_nodes.insert(section_postcode_nodes.end(), local.postcode_nodes.begin(), local.postcode_nodes.end());
                    data.interp_nodes.insert(data.interp_nodes.end(),
                        local.interp_nodes.begin(), local.interp_nodes.end());

                    // Remap deferred interps
                    for (auto di : local.deferred_interps) {
                        di.interp_id += interp_base;
                        di.node_offset += interp_node_base;
                        data.deferred_interps.push_back(di);
                    }
                }

                // Merge POI ways (closed way polygons), a thread to a worker.
                const auto poi_way_at = local_offsets(tld, [](const auto& l) { return l.poi_ways.size(); });
                const auto poi_vert_at = local_offsets(tld, [](const auto& l) {
                    size_t n = 0;
                    for (const auto& pw : l.poi_ways) n += pw.vertices.size() + pw.simplified.size();
                    return n;
                });
                const size_t poi_base = grow_by(data.poi_records, poi_way_at.back());
                // The node POIs before them have no outline.
                data.poi_simplified_counts.resize(data.poi_records.size(), 0);
                const size_t poi_osm_base = grow_by(data.poi_osm_ids, poi_way_at.back());
                const size_t poi_ele_base = grow_by(poi_elevations, poi_way_at.back());
                const size_t poi_qid_base = grow_by(poi_qids, poi_way_at.back());
                const size_t poi_vert_base = grow_by(data.poi_vertices, poi_vert_at.back());
                parallel_for_each(tld.size(), [&](size_t k, unsigned) {
                    auto& local = tld[k];
                    const auto& name_id = name_ids[k];
                    size_t at = poi_way_at[k];
                    size_t vertex_offset = poi_vert_base + poi_vert_at[k];
                    for (auto& pw : local.poi_ways) {
                        // The exact outline, then the simplified one.
                        std::copy(pw.vertices.begin(), pw.vertices.end(), data.poi_vertices.begin() + vertex_offset);
                        std::copy(pw.simplified.begin(), pw.simplified.end(),
                                  data.poi_vertices.begin() + vertex_offset + pw.vertices.size());
                        data.poi_simplified_counts[poi_base + at] = static_cast<uint32_t>(pw.simplified.size());
                        pw.record.vertex_offset = static_cast<uint32_t>(vertex_offset);
                        pw.record.name_id = name_id(pw.name);
                        data.poi_records[poi_base + at] = pw.record;
                        // Strategy-2 stable identity: way-sourced POI.
                        data.poi_osm_ids[poi_osm_base + at] =
                            pack_osm_id(gc::id_alloc::ObjectType::OSM_WAY, pw.osm_way_id);
                        poi_elevations[poi_ele_base + at] = pw.elevation;
                        poi_qids[poi_qid_base + at] = pw.qid;
                        vertex_offset += pw.vertices.size() + pw.simplified.size();
                        at++;
                    }
                    free_storage(local.poi_ways);
                });
                log_phase("      Way merge: interpolations + POI ways", _mt, _mc);

                // Merge way geometries for admin and POI relation assembly.
                // Each thread's coordinates, its admin ways' then its POI
                // ways', land after the previous thread's.
                auto& geoms = data.way_geometries;
                const auto geom_at = local_offsets(tld, [](const auto& l) {
                    size_t n = 0;
                    for (const auto& wg : l.way_geoms) n += wg.locs.size();
                    for (const auto& wg : l.poi_way_geoms) n += wg.locs.size();
                    return n;
                });
                const size_t coord_base = grow_by(geoms.coords, geom_at.back());
                parallel_for_each(tld.size(), [&](size_t k, unsigned) {
                    size_t at = coord_base + geom_at[k];
                    for (const auto* list : {&tld[k].way_geoms, &tld[k].poi_way_geoms})
                        for (const auto& wg : *list)
                            at = std::copy(wg.locs.begin(), wg.locs.end(), geoms.coords.begin() + at) - geoms.coords.begin();
                });
                size_t n_geoms = geoms.ways.size();
                for (const auto& local : tld) n_geoms += local.way_geoms.size() + local.poi_way_geoms.size();
                geoms.ways.reserve(n_geoms);
                size_t geom_coord = coord_base;
                for (const auto& local : tld) {
                    for (const auto& wg : local.way_geoms) {
                        geoms.ways[wg.way_id] = {geom_coord, static_cast<uint32_t>(wg.locs.size()),
                                                 wg.first_node_id, wg.last_node_id};
                        geom_coord += wg.locs.size();
                    }
                    // Stored with the admin ones (no conflict since IDs differ)
                    for (const auto& wg : local.poi_way_geoms) {
                        geoms.ways.try_emplace(wg.way_id, WayGeometries::Way{geom_coord, static_cast<uint32_t>(wg.locs.size()),
                                                                            wg.first_node_id, wg.last_node_id});
                        geom_coord += wg.locs.size();
                    }
                }
                log_phase("      Way merge: way geometries", _mt, _mc);

                size_t country_ways = 0, dropped_ways = 0;
                for (const auto& local : tld) {
                    country_ways += local.country_ways;
                    dropped_ways += local.dropped_ways;
                }
                std::cerr << "  Named closed administrative ways below level " << int(kMinBoundaryWayLevel) << ": "
                          << country_ways << " kept for a country code, " << dropped_ways << " left out." << std::endl;

                // The water layer's ways, in a store of their own.
                {
                    for (auto& local : tld) {
                        auto collect_geometry = [](auto& wg, auto& geometries) {
                            for (auto& g : geometries) {
                                if (wg.ways.count(g.way_id)) continue;
                                const size_t at = wg.coords.size();
                                wg.coords.insert(wg.coords.end(), g.locs.begin(), g.locs.end());
                                wg.ways.emplace(g.way_id, WayGeometries::Way{at, static_cast<uint32_t>(g.locs.size()),
                                                                             g.first_node_id, g.last_node_id});
                            }
                            free_storage(geometries);
                        };
                        collect_geometry(water_collected.member_geometries, local.water_way_geoms);
                        collect_geometry(island_collected.member_geometries, local.island_geoms);
                        std::move(local.island_ways.begin(), local.island_ways.end(), std::back_inserter(island_collected.closed_ways));
                        std::move(local.coasts.begin(), local.coasts.end(), std::back_inserter(coast));

                        std::move(local.water_closed.begin(), local.water_closed.end(),
                                  std::back_inserter(water_collected.closed_ways));
                        free_storage(local.water_closed);
                        std::move(local.water_lines.begin(), local.water_lines.end(),
                                  std::back_inserter(water_collected.lines));
                        free_storage(local.water_lines);
                    }
                    log_phase("      Way merge: water ways", _mt, _mc);
                }

                parallel_for_each(tld.size(), [&](size_t k, unsigned) {
                    auto& local = tld[k];
                    auto closed_way_admins = std::move(local.closed_way_admins);
                    auto carry_ways = std::move(local.carry_ways);
                    local = ThreadLocalData{};
                    local.closed_way_admins = std::move(closed_way_admins);
                    local.carry_ways = std::move(carry_ways);
                });
                std::cerr << "  Merged: " << total_ways << " ways, "
                          << total_building_addrs << " building addrs, "
                          << total_interps << " interps from parallel processing." << std::endl;

                // --- Merge closed-way admin polygons ---
                {
                    uint64_t closed_way_admin_count = 0;
                    for (auto& local : tld) {
                        for (auto& cwa : local.closed_way_admins) {
                            // Its own place tag labels it until the links (place_links.h).
                            const char* cc = cwa.country_code.empty() ? nullptr : cwa.country_code.c_str();
                            const PlaceValue own = static_cast<PlaceValue>(cwa.own_place_value);
                            add_admin_polygon(data, cwa.vertices, cwa.name.c_str(), cwa.admin_level, cc,
                                              static_cast<uint8_t>(place_label_of(own)), cwa.way_id);
                            data.admin_polygons.back().own_place_value = cwa.own_place_value;
                            data.admin_tags.push_back(std::move(cwa.tags));
                            closed_way_admin_count++;
                        }
                        local.closed_way_admins.clear();
                        carry_candidates.insert(carry_candidates.end(), std::make_move_iterator(local.carry_ways.begin()),
                                                std::make_move_iterator(local.carry_ways.end()));
                        local.carry_ways.clear();
                    }
                    if (closed_way_admin_count > 0)
                        std::cerr << "  Added " << closed_way_admin_count << " admin polygons from closed ways." << std::endl;
                }

                log_phase("    Pass 2b: way merge", _st, _sc);

                // --- Parallel admin boundary assembly ---
                {
                    log_phase("Pass 2b: way processing", _pt, _cpu);
                    std::cerr << "  Assembling admin polygons in parallel ("
                              << data.collected_relations.size() << " relations, "
                              << data.way_geometries.ways.size() << " way geometries)..." << std::endl;

                    // Thread-local admin results (to avoid locking add_admin_polygon)
                    struct AdminResult {
                        std::vector<PackedLocation> vertices;
                        // The relation's inner rings inside this outer ring.
                        std::vector<std::vector<PackedLocation>> holes;
                        // The member ways along the outer ring's edges and each hole's (WayRun).
                        std::vector<WayRun> runs;
                        std::vector<std::vector<WayRun>> hole_runs;
                        std::string name;
                        uint8_t admin_level;
                        std::string country_code;
                        uint8_t place_type_override;
                        uint8_t own_place_value = 0;
                        uint8_t flags = 0;  // ADMIN_FLAG_*
                        // Strategy-2 stable identity. Together (relation_id,
                        // ring_index) uniquely identifies one polygon ring
                        // across builds: a relation can produce multiple
                        // outer rings, and OSM ring order is deterministic.
                        int64_t relation_id;
                        uint16_t ring_index;
                    };

                    std::vector<std::vector<AdminResult>> thread_admin_results(num_threads);
                    // The boundaries that build no area (carry_admin_boundaries).
                    std::vector<std::vector<CarryCandidate>> thread_carry(num_threads);
                    // Relations are handed out largest first: the biggest
                    // take a second or more, and started last they would
                    // leave one core working alone.
                    auto member_coords = [&](const auto& rel) {
                        size_t n = 0;
                        for (const auto& [way_id, role] : rel.members)
                            if (const auto* way = data.way_geometries.find(way_id)) n += way->count;
                        return n;
                    };
                    const std::vector<uint32_t> relations_largest_first = costliest_first(
                        data.collected_relations.size(),
                        [&](size_t i) { return member_coords(data.collected_relations[i]); }, num_threads);
                    std::atomic<size_t> rel_idx{0};
                    std::atomic<uint64_t> assembled_count{0};
                    // How the rings nested (logged), and where that disagrees
                    // with the member roles.
                    struct RingNesting {
                        std::atomic<uint64_t> rings{0}, holes{0}, islands_in_holes{0}, inner_ways_outer{0},
                            outer_ways_hole{0}, mixed_roles{0}, cancelled{0}, open{0}, touching{0}, crossing{0},
                            re_paired{0};
                        void count(const AreaRings& a, const std::vector<int>& depth) {
                            for (size_t r = 0; r < depth.size(); r++) {
                                const bool hole = depth[r] % 2;
                                const uint8_t roles = a.roles[r];
                                rings++;
                                holes += hole;
                                islands_in_holes += !hole && depth[r] > 0;
                                inner_ways_outer += !hole && roles == kRoleInner;
                                outer_ways_hole += hole && roles == kRoleOuter;
                                mixed_roles += (roles & (roles - 1)) != 0;
                            }
                            cancelled += a.cancelled_sub_ways;
                            open += a.failure == AreaFailure::OpenRing;
                            touching += a.failure == AreaFailure::TooManyTouches;
                            crossing += a.failure == AreaFailure::Crossing;
                            re_paired += a.crossing_coordinates > 0 && a.failure == AreaFailure::None;
                        }
                    } nesting;

                    std::vector<std::thread> admin_workers;
                    for (unsigned int t = 0; t < num_threads; t++) {
                        admin_workers.emplace_back([&, t]() {
                            auto& local_results = thread_admin_results[t];
                            // A boundary=administrative relation that builds no polygon
                            // but had some in the previous build: a candidate to carry.
                            auto unbuilt = [&](const CollectedRelation& rel) {
                                if (rel.is_postal || rel.admin_level < 2 || rel.admin_level > kMaxBoundaryLevel) return;
                                const uint64_t boundary = relation_boundary_id(rel.id);
                                if (!carry_source.knows_previous() || !carry_source.had(boundary)) return;
                                CarryCandidate c;
                                c.boundary = boundary;
                                c.name = rel.name;
                                c.admin_level = rel.admin_level;
                                c.country_code = rel.country_code;
                                c.place_type_override = static_cast<uint8_t>(
                                    place_label_of(static_cast<PlaceValue>(rel.own_place_value)));
                                c.own_place_value = rel.own_place_value;
                                c.flags = rel.boundary_category ? ADMIN_FLAG_BOUNDARY : 0;
                                thread_carry[t].push_back(std::move(c));
                            };
                            while (true) {
                                size_t k = rel_idx.fetch_add(1);
                                if (k >= data.collected_relations.size()) break;
                                size_t i = relations_largest_first[k];

                                const auto& rel = data.collected_relations[i];

                                // Skip level 2 border-line relations — these have names like
                                // "Deutschland - Österreich" (two countries separated by
                                // " - " or " — "). They are boundary lines, not country
                                // polygons, and produce self-intersecting geometry.
                                if (rel.admin_level == 2 && rel.country_code.empty() &&
                                    (rel.name.find(" - ") != std::string::npos ||
                                     rel.name.find(" \xe2\x80\x94 ") != std::string::npos)) { // " — " (em dash)
                                    assembled_count.fetch_add(1);
                                    continue;
                                }

                                // Skip relations with missing member ways —
                                // these cross the extract boundary and would produce
                                // incorrect partial polygons
                                bool has_missing = false;
                                for (const auto& [way_id, role] : rel.members) {
                                    if (!data.way_geometries.find(way_id)) {
                                        has_missing = true;
                                        break;
                                    }
                                }
                                // No way member (kept only to carry) or one missing: no area.
                                if (has_missing || rel.members.empty()) {
                                    unbuilt(rel);
                                    assembled_count.fetch_add(1);
                                    continue;
                                }

                                // Rings from every member way and nested by geometry,
                                // as osmium builds Nominatim's boundaries: roles play
                                // no part, a ring inside an odd number of others is a
                                // hole, an island in a hole an outer ring again.
                                AreaRings assembled = assemble_area_rings(rel.members, data.way_geometries);
                                const std::vector<int> around = enclosing_rings(assembled.rings);
                                const std::vector<int> depth = ring_depths(around);
                                nesting.count(assembled, depth);
                                if (assembled.crossing_coordinates > 0) {
                                    std::cerr << ("  Rings crossing at shared nodes: relation " + std::to_string(rel.id) +
                                                  " '" + rel.name + "' (level " + std::to_string(rel.admin_level) + "), " +
                                                  std::to_string(assembled.crossing_coordinates) + " nodes, " +
                                                  (assembled.failure == AreaFailure::None ? "re-paired" : "no area") + "\n");
                                }
                                std::vector<NestedPolygon<PackedLocation>> polygons =
                                    nest_rings(std::move(assembled.rings), around, depth);
                                // Each ring's way runs, nested as it is.
                                std::vector<NestedPolygon<WayRun>> polygon_runs =
                                    nest_rings(std::move(assembled.runs), around, depth);

                                // Diagnostic: log relations with 0 rings produced
                                if (polygons.empty() && !rel.members.empty()) {
                                    int total_ways = 0, found = 0, missing = 0;
                                    for (const auto& [way_id, role] : rel.members) {
                                        total_ways++;
                                        const auto* way = data.way_geometries.find(way_id);
                                        if (way && way->count > 0) {
                                            found++;
                                        } else {
                                            missing++;
                                        }
                                    }
                                    // Each line in one write, so lines of other threads can't
                                    // land inside it.
                                    if (missing == 0 && found > 0) {
                                        std::string detail = "  DEBUG relation " + std::to_string(rel.id) + " '" + rel.name + "': ways:";
                                        for (const auto& [way_id, role] : rel.members) {
                                            const auto* way = data.way_geometries.find(way_id);
                                            if (!way) continue;
                                            detail += " [w" + std::to_string(way_id) +
                                                      " first=" + std::to_string(way->first_node_id) +
                                                      " last=" + std::to_string(way->last_node_id) +
                                                      " n=" + std::to_string(way->count) + "]";
                                        }
                                        std::cerr << detail + "\n";
                                    }
                                    std::cerr << ("  WARN: relation " + std::to_string(rel.id) + " '" + rel.name +
                                                  "' (level " + std::to_string(rel.admin_level) + ", " +
                                                  std::to_string(rel.members.size()) + " members): 0 rings from " +
                                                  std::to_string(total_ways) + " ways (" + std::to_string(found) +
                                                  " found, " + std::to_string(missing) + " missing)\n");
                                }

                                // Its own place tag labels it until the links (place_links.h);
                                // a postal area has none.
                                const uint8_t pto = static_cast<uint8_t>(place_label_of(static_cast<PlaceValue>(rel.own_place_value)));
                                const uint8_t flags = rel.boundary_category ? ADMIN_FLAG_BOUNDARY : 0;

                                uint16_t ring_idx = 0;
                                const size_t results_before = local_results.size();
                                for (size_t k = 0; k < polygons.size(); k++) {
                                    auto& polygon = polygons[k];
                                    if (polygon.outer.size() >= 3) {
                                        AdminResult ar;
                                        ar.vertices = std::move(polygon.outer);
                                        ar.holes = std::move(polygon.holes);
                                        ar.runs = std::move(polygon_runs[k].outer);
                                        ar.hole_runs = std::move(polygon_runs[k].holes);
                                        // Each ring rotated as canonicalize_ring_rotation puts
                                        // it, its runs with it, here on the assembly's cores.
                                        canonicalize_ring_rotation(ar.vertices, ar.runs);
                                        for (size_t h = 0; h < ar.holes.size(); h++)
                                            canonicalize_ring_rotation(ar.holes[h], ar.hole_runs[h]);
                                        ar.name = rel.name;
                                        ar.admin_level = rel.admin_level;
                                        ar.country_code = rel.country_code;
                                        ar.place_type_override = pto;
                                        ar.own_place_value = rel.own_place_value;
                                        ar.flags = flags;
                                        ar.relation_id = rel.id;
                                        ar.ring_index = ring_idx;
                                        local_results.push_back(std::move(ar));
                                    }
                                    ring_idx++;
                                }
                                if (local_results.size() == results_before) unbuilt(rel);

                                uint64_t done = assembled_count.fetch_add(1) + 1;
                                if (done % 10000 == 0) {
                                    std::cerr << "  Assembled " << done / 1000
                                              << "K admin relations..." << std::endl;
                                }
                            }
                        });
                    }
                    for (auto& w : admin_workers) w.join();
                    for (auto& local : thread_carry)
                        carry_candidates.insert(carry_candidates.end(), std::make_move_iterator(local.begin()),
                                                std::make_move_iterator(local.end()));
                    std::cerr << "  Ring nesting: " << nesting.rings << " rings, " << nesting.holes << " holes, "
                              << nesting.islands_in_holes << " islands in holes; " << nesting.inner_ways_outer
                              << " rings of inner ways are outer, " << nesting.outer_ways_hole
                              << " rings of outer ways are holes, " << nesting.mixed_roles
                              << " mix roles; " << nesting.cancelled << " duplicate sub-ways dropped; relations"
                              << " without an area as osmium: " << nesting.open << " open, " << nesting.touching
                              << " touching over " << MAX_TOUCHING_LOCATIONS << " times, " << nesting.crossing
                              << " crossing; " << nesting.re_paired
                              << " with rings crossing at shared nodes re-paired by turn order" << std::endl;
                    // What each relation links a place node by (place_links.h).
                    for (CollectedRelation& rel : data.collected_relations) {
                        if (rel.is_postal) continue;
                        AdminTags tags;
                        tags.boundary = relation_boundary_id(rel.id);
                        tags.labels = std::move(rel.label_node_ids);
                        tags.name = lowercase_utf8(rel.name_tag);
                        tags.wikidata = std::move(rel.wikidata);
                        tags.name_en = rel.name_en;
                        data.admin_tags.push_back(std::move(tags));
                    }
                    log_phase("    Admin: ring assembly", _pt, _cpu);

                    // Flatten all admin results into a single vector for parallel processing
                    std::vector<AdminResult> all_admin_results;
                    for (auto& local_results : thread_admin_results) {
                        all_admin_results.insert(all_admin_results.end(),
                            std::make_move_iterator(local_results.begin()),
                            std::make_move_iterator(local_results.end()));
                        local_results.clear();
                    }
                    uint64_t total_admin_rings = all_admin_results.size();

                    // Append every assembled polygon, in order, with its exact rings
                    // (each rotated as canonicalize_ring_rotation puts it) and their
                    // way runs, on every core: a loop appending them one by one took
                    // one core seconds.
                    std::vector<std::string_view> names(all_admin_results.size());
                    for (size_t k = 0; k < all_admin_results.size(); k++) names[k] = all_admin_results[k].name;
                    const std::vector<uint32_t> name_ids = data.string_pool.intern_all(names, num_threads);
                    const std::vector<size_t> ring_at = parallel_offsets<size_t>(all_admin_results.size(),
                        [&](size_t k) { return 1 + all_admin_results[k].holes.size(); }, num_threads);
                    const std::vector<size_t> exact_at = parallel_offsets<size_t>(all_admin_results.size(), [&](size_t k) {
                        const auto& ar = all_admin_results[k];
                        size_t n = ar.vertices.size();
                        for (const auto& h : ar.holes) n += h.size();
                        return n;
                    }, num_threads);
                    const std::vector<size_t> run_at = parallel_offsets<size_t>(all_admin_results.size(), [&](size_t k) {
                        const auto& ar = all_admin_results[k];
                        size_t n = ar.runs.size();
                        for (const auto& h : ar.hole_runs) n += h.size();
                        return n;
                    }, num_threads);
                    AdminExactRings& exact = data.admin_exact_rings;
                    if (exact.polygons.size() != data.admin_polygons.size() || exact.first_run.size() != exact.rings.size())
                        throw std::logic_error("admin exact rings out of step with the polygons");
                    if (exact.vertices.size() + exact_at.back() > UINT32_MAX || exact.rings.size() + ring_at.back() > UINT32_MAX ||
                        exact.runs.size() + run_at.back() > UINT32_MAX)
                        throw std::length_error("admin exact rings past 2^32 vertices, rings or way runs");
                    const size_t poly_base = grow_by(data.admin_polygons, all_admin_results.size());
                    grow_by(data.admin_osm_ids, all_admin_results.size());
                    grow_by(exact.polygons, all_admin_results.size());
                    const size_t ring_base = grow_by(exact.rings, ring_at.back());
                    grow_by(exact.first_run, ring_at.back());
                    const size_t exact_base = grow_by(exact.vertices, exact_at.back());
                    const size_t run_base = grow_by(exact.runs, run_at.back());
                    parallel_for(all_admin_results.size(), [&](size_t begin, size_t end, unsigned) {
                        for (size_t k = begin; k < end; k++) {
                            auto& pp = all_admin_results[k];
                            uint32_t ring = static_cast<uint32_t>(ring_base + ring_at[k]);
                            size_t at = exact_base + exact_at[k], run = run_base + run_at[k];
                            exact.polygons[poly_base + k] = {ring, static_cast<uint32_t>(1 + pp.holes.size())};
                            auto put = [&](std::vector<PackedLocation>& r, std::vector<WayRun>& runs) {
                                exact.first_run[ring] = static_cast<uint32_t>(run);
                                exact.rings[ring++] = {static_cast<uint32_t>(at), static_cast<uint32_t>(r.size())};
                                at = std::copy(r.begin(), r.end(), exact.vertices.begin() + at) - exact.vertices.begin();
                                run = std::copy(runs.begin(), runs.end(), exact.runs.begin() + run) - exact.runs.begin();
                                std::vector<PackedLocation>().swap(r);
                                std::vector<WayRun>().swap(runs);
                            };
                            put(pp.vertices, pp.runs);
                            for (size_t h = 0; h < pp.holes.size(); h++) put(pp.holes[h], pp.hole_runs[h]);

                            AdminPolygon poly{};
                            poly.name_id = name_ids[k];
                            poly.admin_level = pp.admin_level;
                            poly.place_type_override = pp.place_type_override;
                            poly.own_place_value = pp.own_place_value;
                            poly.flags = pp.flags;
                            poly.area = exact.area(static_cast<uint32_t>(poly_base + k));
                            const char* cc = pp.country_code.empty() ? nullptr : pp.country_code.c_str();
                            poly.country_code = (cc && cc[0] && cc[1])
                                ? pack_tag_country_code(cc[0], cc[1]) : 0;
                            data.admin_polygons[poly_base + k] = poly;
                            // Strategy-2 stable identity, packed like addr/poi:
                            // top 8 bits = ObjectType, bottom 56 bits = the
                            // stable id. For relation-sourced admin polygons the
                            // stable id is (relation_id<<16 | ring_index) — ring
                            // in the low 16 bits, relation_id above (OSM has
                            // ~20M relations, so this fits 56 bits comfortably).
                            // The type byte keeps relation ids from colliding
                            // with closed-way ids (which use OSM_WAY + way_id).
                            data.admin_osm_ids[poly_base + k] = admin_ring_id(pp.relation_id, pp.ring_index);
                        }
                    }, num_threads);
                    all_admin_results.clear();

                    std::cerr << "  Parallel admin assembly complete: "
                              << total_admin_rings << " polygon rings from "
                              << data.collected_relations.size() << " relations." << std::endl;
                    log_phase("    Admin: append", _pt, _cpu);

                    // Free collected admin data
                    data.collected_relations.clear();
                    data.collected_relations.shrink_to_fit();

                    // --- Parallel POI relation assembly ---
                    if (!data.collected_poi_relations.empty()) {
                        std::cerr << "  Assembling POI polygons in parallel ("
                                  << data.collected_poi_relations.size() << " relations)..." << std::endl;

                        struct PoiResult {
                            // The exact ring, and the simplified quality's
                            // where that is another one (poi_outlines.h).
                            std::vector<std::pair<double,double>> vertices, simplified;
                            std::string name;
                            PoiCategory category;
                            uint8_t tier;
                            uint8_t flags;
                            uint32_t qid;
                            // Relation-level addr tags carried through for
                            // AddrPoint emission alongside the POI record.
                            std::string addr_housenumber;
                            std::string addr_street;
                            std::string addr_postcode;
                            std::string addr_city;
                            // Strategy-2 stable identity: relation_id +
                            // ring_index. A multi-ring POI relation produces
                            // one PoiResult per ring; ring_index makes them
                            // distinguishable across builds.
                            int64_t relation_id;
                            uint16_t ring_index;
                        };

                        struct RelationAddress {
                            size_t relation;
                            LatLng point;
                            std::vector<NodeCoord> footprint;
                        };
                        std::vector<std::vector<RelationAddress>> addresses(num_threads);
                        std::vector<std::vector<std::pair<size_t, PackedLocation>>> postcodes(num_threads);
                        std::vector<std::vector<PoiResult>> thread_poi_results(num_threads);
                        const std::vector<uint32_t> poi_relations_largest_first = costliest_first(
                            data.collected_poi_relations.size(),
                            [&](size_t i) { return member_coords(data.collected_poi_relations[i]); }, num_threads);
                        std::atomic<size_t> poi_rel_idx{0};
                        std::atomic<uint64_t> poi_assembled_count{0};

                        std::vector<std::thread> poi_workers;
                        for (unsigned int t = 0; t < num_threads; t++) {
                            poi_workers.emplace_back([&, t]() {
                                auto& local_results = thread_poi_results[t];
                                while (true) {
                                    size_t k = poi_rel_idx.fetch_add(1);
                                    if (k >= data.collected_poi_relations.size()) break;
                                    size_t i = poi_relations_largest_first[k];

                                    const auto& rel = data.collected_poi_relations[i];

                                    // Skip relations with missing member ways
                                    bool has_missing = false;
                                    for (const auto& [way_id, role] : rel.members) {
                                        if (!data.way_geometries.find(way_id)) {
                                            has_missing = true;
                                            break;
                                        }
                                    }
                                    if (has_missing) {
                                        poi_assembled_count.fetch_add(1);
                                        continue;
                                    }

                                    if (!rel.addr_postcode.empty() && rel.addr_housenumber.empty()) {
                                        std::optional<PackedLocation> centre;
                                        if (rel.postcode_line) {
                                            PostcodeLineCentre line;
                                            for (const auto& [way, role] : rel.members)
                                                line.add(data.way_geometries.coords_of(*data.way_geometries.find(way)));
                                            centre = line.point();
                                        } else {
                                            auto area = assemble_area_rings(rel.members, data.way_geometries);
                                            const auto around = enclosing_rings(area.rings);
                                            centre = postcode_relation_centre(
                                                nest_rings(std::move(area.rings), around, ring_depths(around)));
                                        }
                                        if (centre) postcodes[t].emplace_back(i, *centre);
                                        if (rel.category == PoiCategory::UNKNOWN) continue;
                                    }

                                    if (rel.category == PoiCategory::UNKNOWN) {
                                        auto area = assemble_area_rings(rel.members, data.way_geometries);
                                        const auto around = enclosing_rings(area.rings);
                                        auto polygons = nest_rings(std::move(area.rings), around, ring_depths(around));
                                        RelationAddress address{i, {}, {}};
                                        double widest = -1;
                                        for (auto& polygon : polygons) {
                                            auto& vertices = polygon.outer;
                                            std::vector<RingSpan> spans{{0, static_cast<uint32_t>(vertices.size())}};
                                            for (const auto& hole : polygon.holes) {
                                                spans.push_back({static_cast<uint32_t>(vertices.size()), static_cast<uint32_t>(hole.size())});
                                                vertices.insert(vertices.end(), hole.begin(), hole.end());
                                            }
                                            const auto [point, width] = interior_point_and_width(vertices.data(), spans.data(), spans.size());
                                            if (width <= widest) continue;
                                            widest = width;
                                            address.point = point;
                                            // A single footprint cannot represent holes or disjoint polygons.
                                            if (polygons.size() == 1 && spans.size() == 1) {
                                                for (const auto& vertex : vertices)
                                                    address.footprint.push_back({static_cast<float>(vertex.lat()), static_cast<float>(vertex.lon())});
                                            }
                                        }
                                        if (widest >= 0) addresses[t].push_back(std::move(address));
                                        poi_assembled_count.fetch_add(1);
                                        continue;
                                    }

                                    auto rings = assemble_outer_rings(rel.members, data.way_geometries);
                                    if (rings.empty()) {
                                        auto retry = assemble_outer_rings(rel.members, data.way_geometries, true);
                                        for (auto& ring : retry) {
                                            if (!ring_has_duplicate_coords(ring))
                                                rings.push_back(std::move(ring));
                                        }
                                    }

                                    uint16_t poi_ring_idx = 0;
                                    for (auto& ring : rings) {
                                        if (ring.size() >= 3) {
                                            // Normalize ring rotation
                                            canonicalize_ring_rotation(ring);

                                            {
                                                PoiResult pr;
                                                pr.vertices = unpack_ring(ring);
                                                poi_outlines::Repair repair;
                                pr.simplified = poi_outlines::simplified_outline(pr.vertices, true, &repair);
                                count_repair(repair);
                                                pr.name = rel.name;
                                                pr.category = rel.category;
                                                pr.tier = rel.tier;
                                                pr.flags = rel.flags;
                                                pr.qid = rel.qid;
                                                pr.addr_housenumber = rel.addr_housenumber;
                                                pr.addr_street = rel.addr_street;
                                                pr.addr_postcode = rel.addr_postcode;
                                                pr.addr_city = rel.addr_city;
                                                pr.relation_id = rel.id;
                                                pr.ring_index = poi_ring_idx;
                                                local_results.push_back(std::move(pr));
                                            }
                                        }
                                        poi_ring_idx++;
                                    }

                                    poi_assembled_count.fetch_add(1);
                                }
                            });
                        }
                        for (auto& w : poi_workers) w.join();
                        log_phase("    POI: ring assembly", _pt, _cpu);

                        for (const auto& part : postcodes) {
                            for (const auto& [i, point] : part) {
                                const auto& code = data.collected_poi_relations[i].addr_postcode;
                                data.postcode_nodes.push_back({point, data.string_pool.intern(code)});
                            }
                        }
                        uint64_t address_count = 0;
                        for (const auto& part : addresses) {
                            for (const auto& address : part) {
                                const auto& rel = data.collected_poi_relations[address.relation];
                                add_addr_point(data, address.point.first, address.point.second, rel.addr_housenumber.c_str(),
                                               rel.addr_street.c_str(), rel.addr_postcode.c_str(), rel.addr_city.c_str(),
                                               address_count, relation_boundary_id(rel.id), address.footprint.data(),
                                               static_cast<uint32_t>(address.footprint.size()));
                            }
                        }

                        // Merge POI relation results
                        uint64_t total_poi_rings = 0;
                        data.poi_simplified_counts.resize(data.poi_records.size(), 0);
                        for (auto& local_results : thread_poi_results) {
                            for (auto& pr : local_results) {
                                // The outline the record's centroid and its
                                // address's footprint come from: the
                                // simplified quality's, as they always have.
                                const auto& outline = pr.simplified.empty() ? pr.vertices : pr.simplified;
                                // Compute centroid
                                double sum_lat = 0, sum_lng = 0;
                                for (const auto& [lat, lng] : outline) {
                                    sum_lat += lat; sum_lng += lng;
                                }
                                float clat = static_cast<float>(sum_lat / outline.size());
                                float clng = static_cast<float>(sum_lng / outline.size());

                                // The exact ring, then the simplified one.
                                uint32_t vertex_offset = static_cast<uint32_t>(data.poi_vertices.size());
                                for (const auto& [lat, lng] : pr.vertices)
                                    data.poi_vertices.push_back({static_cast<float>(lat), static_cast<float>(lng)});
                                for (const auto& [lat, lng] : pr.simplified)
                                    data.poi_vertices.push_back({static_cast<float>(lat), static_cast<float>(lng)});
                                data.poi_simplified_counts.push_back(static_cast<uint32_t>(pr.simplified.size()));

                                PoiRecord rec{};
                                rec.lat = clat;
                                rec.lng = clng;
                                rec.vertex_offset = vertex_offset;
                                rec.vertex_count = static_cast<uint32_t>(pr.vertices.size());
                                rec.name_id = data.string_pool.intern(pr.name);
                                rec.category = static_cast<uint8_t>(pr.category);
                                rec.tier = pr.tier;
                                rec.flags = pr.flags;
                                data.poi_records.push_back(rec);
                                // Strategy-2 stable identity: pack
                                // (relation_id<<16 | ring_index) into the
                                // 56-bit id payload, type=OSM_RELATION.
                                uint64_t rel_payload =
                                    (static_cast<uint64_t>(pr.relation_id) << 16) |
                                    static_cast<uint64_t>(pr.ring_index);
                                data.poi_osm_ids.push_back(
                                    pack_osm_id(gc::id_alloc::ObjectType::OSM_RELATION,
                                                static_cast<int64_t>(rel_payload)));
                                poi_elevations.push_back(0); // relations don't have ele
                                poi_qids.push_back(pr.qid);
                                total_poi_rings++;

                                // Relation-level AddrPoint. Mirrors Nominatim's rank-30
                                // placex row for relations carrying addr:housenumber
                                // (e.g. White House R19761182). Without this, even though
                                // the POI wins as primary the road/house_number fields
                                // would reflect the POI name, not the addr:street tag.
                                if (!pr.addr_housenumber.empty()) {
                                    uint64_t dummy = 0;
                                    const char* bpc_ptr = pr.addr_postcode.empty() ? nullptr : pr.addr_postcode.c_str();
                                    const char* city_ptr = pr.addr_city.empty() ? nullptr : pr.addr_city.c_str();
                                    std::vector<NodeCoord> poly_verts;
                                    poly_verts.reserve(outline.size());
                                    for (const auto& [vlat, vlng] : outline) {
                                        poly_verts.push_back({static_cast<float>(vlat), static_cast<float>(vlng)});
                                    }
                                    // Stable identity: this addr point is emitted by
                                    // a POI RELATION, so reuse the relation's
                                    // (relation_id<<16 | ring_index) key with type
                                    // OSM_RELATION — the SAME scheme the POI record
                                    // above uses. The previous synthetic 56-bit hash of
                                    // (lat,lng,housenumber,street) COLLIDED for two
                                    // relations sharing those fields but with different
                                    // geometry; strategy-2 (which matches addr points by
                                    // osm_id) then slotted the colliding pair non-
                                    // deterministically — moving one record to the end
                                    // and leaving a tombstone — which shifted
                                    // addr_vertices packing and cascaded ~52M
                                    // vertex_offset fixups (98.9 MiB) into the planet
                                    // same-PBF patch. rel_payload is unique per
                                    // (relation, ring), and addr_osm_ids is a separate
                                    // sidecar from poi_osm_ids so sharing the key is safe.
                                    add_addr_point(data, clat, clng,
                                                   pr.addr_housenumber.c_str(),
                                                   pr.addr_street.c_str(),
                                                   bpc_ptr, city_ptr, dummy,
                                                   pack_osm_id(gc::id_alloc::ObjectType::OSM_RELATION,
                                                               static_cast<int64_t>(rel_payload)),
                                                   poly_verts.data(),
                                                   static_cast<uint32_t>(poly_verts.size()));
                                }
                            }
                            local_results.clear();
                        }
                        std::cerr << "  POI relation assembly complete: "
                                  << total_poi_rings << " polygon rings from "
                                  << data.collected_poi_relations.size() << " relations." << std::endl;
                        log_phase("    POI: merge results", _pt, _cpu);
                    }
                    data.collected_poi_relations.clear();
                    data.collected_poi_relations.shrink_to_fit();

                    // Each input's relations assemble from its own ways only.
                    spent_geometries = std::exchange(data.way_geometries, {});
                }
            }
        }
        // Every input's boundaries in: those that built no area keep the
        // previous build's polygons (admin_carry.h).
        carry_admin_boundaries(data, carry_source, std::move(carry_candidates), output_dir, build_date);
        log_phase("Admin carry", _pt, _cpu);
        // The water member ways' marks, read by every input's way passes.
        water_way_bits = PagedBits(0);
        std::unordered_set<int64_t>().swap(water_ways_past);

        island_way_bits = PagedBits(0);
        land::write_regions(land::assemble_islands(island_collected, num_threads), "islands", output_dir, prev_output_dir,
                            generate_continents, multi_output, num_threads, multi_output ? &island_source : nullptr);
        land::write_regions(land::assemble_coast(std::move(coast)), "antarctic-land", output_dir, prev_output_dir,
                            generate_continents, multi_output, num_threads);

        // The way geometries ring assembly read, a hash node per way, take
        // one core a second to free. Then the parse threads' freed buffers
        // sit in free chunks of their malloc arenas, between live chunks,
        // where free() never hands the pages back; malloc_trim returns them
        // to the OS for later phases, walking every arena on one core for
        // seconds. Both run beside the admin sorting and linking below,
        // which allocate little.
#ifdef __GLIBC__
        const long rss_before_trim = get_rss_mb();
#endif
        auto arenas_trimmed = std::async(std::launch::async,
            [geometries = std::move(spent_geometries)]() mutable {
                free_storage(geometries);
#ifdef __GLIBC__
                malloc_trim(0);
#endif
            });

        // Memory breakdown — what's holding RSS now (before the strategy-2
        // and deterministic-ordering passes that follow). Identifies the
        // structures to target for further reduction. Approximate sizes
        // (vector capacity * sizeof(T), an upper bound: capacity past the
        // size was never written, so it costs no RSS); not exact for
        // unordered_maps.
        log_mem("data.ways (capacity)",              vec_bytes(data.ways));
        log_mem("data.way_osm_ids",                  vec_bytes(data.way_osm_ids));
        log_mem("data.way_orig_name_ids",            vec_bytes(data.way_orig_name_ids));
        log_mem("data.street_nodes",                 vec_bytes(data.street_nodes));
        log_mem("data.way_parent_ids",               vec_bytes(data.way_parent_ids));
        log_mem("data.way_postcode_ids",             vec_bytes(data.way_postcode_ids));
        log_mem("data.addr_points",                  vec_bytes(data.addr_points));
        log_mem("data.addr_osm_ids",                 vec_bytes(data.addr_osm_ids));
        log_mem("data.addr_vertices",                vec_bytes(data.addr_vertices));
        log_mem("data.addr_postcode_ids",            vec_bytes(data.addr_postcode_ids));
        log_mem("data.addr_city_ids",                vec_bytes(data.addr_city_ids));
        log_mem("data.addr_vote_city_ids",           vec_bytes(data.addr_vote_city_ids));
        log_mem("data.addr_cells",                   vec_bytes(data.addr_cells));
        log_mem("data.admin_polygons",               vec_bytes(data.admin_polygons));
        log_mem("data.admin_osm_ids",                vec_bytes(data.admin_osm_ids));
        log_mem("data.admin_exact_rings.vertices",   vec_bytes(data.admin_exact_rings.vertices));
        log_mem("data.admin_exact_rings.runs",       vec_bytes(data.admin_exact_rings.runs));
        log_mem("data.admin_parent_ids",             vec_bytes(data.admin_parent_ids));
        log_mem("data.poi_records",                  vec_bytes(data.poi_records));
        log_mem("data.poi_osm_ids",                  vec_bytes(data.poi_osm_ids));
        log_mem("data.poi_vertices",                 vec_bytes(data.poi_vertices));
        log_mem("data.place_nodes",                  vec_bytes(data.place_nodes));
        log_mem("data.place_osm_ids",                vec_bytes(data.place_osm_ids));
        log_mem("data.interp_ways",                  vec_bytes(data.interp_ways));
        log_mem("data.interp_osm_ids",               vec_bytes(data.interp_osm_ids));
        log_mem("data.interp_nodes",                 vec_bytes(data.interp_nodes));
        log_mem("data.deferred_ways",                vec_bytes(data.deferred_ways));
        log_mem("data.deferred_interps",             vec_bytes(data.deferred_interps));
        log_mem("data.collected_relations",          vec_bytes(data.collected_relations));
        log_mem("data.collected_poi_relations",      vec_bytes(data.collected_poi_relations));
        log_mem("data.string_pool",                  data.string_pool.data().size());

        std::cerr << "Done reading:" << std::endl;
        std::cerr << "  " << data.ways.size() << " street ways" << std::endl;
        std::cerr << "  " << data.addr_points.size() << " address points" << std::endl;
        std::cerr << "  " << data.interp_ways.size() << " interpolation ways" << std::endl;
        std::cerr << "  " << data.admin_polygons.size() << " admin polygon rings" << std::endl;
        std::cerr << "  " << data.poi_records.size() << " POI records ("
                  << data.poi_vertices.size() << " polygon vertices)" << std::endl;
        std::cerr << "  " << data.place_nodes.size() << " place nodes" << std::endl;

        data.search_tags->sort(num_threads);
        log_phase("    Release + shrink parsed data", _pt, _cpu);
        auto& wiki_tags = data.search_tags->stores[size_t(Use::Wiki)];
        data.search_importance->load_wiki(wikimedia_importance_path, wiki_tags, num_threads);
        wiki_tags = {};
        if (!wikimedia_importance_path.empty()) log_phase("    Wikimedia importance", _pt, _cpu);

        // The arcs, which every admin dir's geometry is, and the full set's
        // admin cell index over their tiers, which the links and the ranks
        // read. Admin-minimal's set, which keeps polygons by the field they
        // fill, waits for the ranks (below), and so does the arcs' encoding.
        const std::string prev_planet = cfg.prev_output_dir.empty() ? "" : cfg.prev_output_dir + "/planet";
        std::optional<AdminArcs> arcs;
        if (!data.admin_polygons.empty()) {
            arcs = build_full_admin_arcs(data.admin_exact_rings, prev_planet, num_threads);
            data.admin_exact_rings.drop_way_runs();  // the topology was their last use
            log_phase("    Admin: full arcs", _pt, _cpu);
            compute_full_admin_index_cells(data, *arcs, num_threads);
            log_phase("    Admin: full index cells", _pt, _cpu);
            link_admin_polygons(data, num_threads, _pt, _cpu);
        }

        // The water layer (water_layer.h): its objects and names, arcs, cells
        // and major tier, beside nothing else of the build's.
        {
            auto sitelinks_of = [&sitelinks_data](uint32_t qid) -> uint32_t {
                auto it = std::lower_bound(sitelinks_data.begin(), sitelinks_data.end(), qid,
                                           [](const QidSitelinks& s, uint32_t q) { return s.qid < q; });
                return it != sitelinks_data.end() && it->qid == qid ? it->count : 0;
            };
            if (!marine_path.empty()) {
                auto _mt = std::chrono::steady_clock::now();
                auto _mc = CpuTicks::now();
                water_collected.marine = marine::read_areas(marine_path);
                size_t polygons = 0, rings = 0, vertices = 0;
                for (const marine::Area& a : water_collected.marine)
                    for (const auto& p : a.polygons) {
                        polygons++;
                        rings += p.size();
                        for (const auto& r : p) vertices += r.size() - 1;
                    }
                std::cerr << "  Marine: " << water_collected.marine.size() << " areas, " << polygons << " polygons, "
                          << rings << " rings, " << vertices << " vertices from " << marine_path << std::endl;
                log_phase("    Water: marine areas", _mt, _mc);
            }
            water::key_lines(water_collected);
            data.water = water::build_layer(water_collected, cfg.prev_output_dir.empty() ? "" : cfg.prev_output_dir + "/planet",
                                            sitelinks_of, num_threads);
            log_phase("    Water: layer", _pt, _cpu);
        }

        // Sort admin polygons largest-first (by their exact rings' vertex
        // occurrences, descending). This ensures the work-stealing loops of
        // the links process expensive polygons first, avoiding stragglers at
        // the end.
        {
            size_t n = data.admin_polygons.size();
            std::vector<uint64_t> occurrences(n);
            parallel_for(n, [&](size_t b, size_t e, unsigned) {
                for (size_t p = b; p < e; p++) occurrences[p] = data.admin_exact_rings.occurrences(static_cast<uint32_t>(p));
            }, num_threads);
            std::vector<uint32_t> order(n);
            std::iota(order.begin(), order.end(), 0u);
            std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) { return occurrences[a] > occurrences[b]; });

            // Reorder polygons, their exact rings, cell index entries, the
            // arcs' polygon state (their rings keep their numbers) and
            // admin_osm_ids in lockstep. admin_osm_ids is a parallel array
            // (slot i is the stable osm-id of admin_polygons[i]); failing to
            // permute it here leaves the sidecar misaligned from the polygon
            // array, so the canonical sort below and strategy-2 (which match by
            // osm-id) attach the wrong stable id to each polygon →
            // non-deterministic sidecar + massive admin churn on chained builds.
            // (admin_parent_ids / way_parent_ids / poi+place parent_poly_id
            // are all computed AFTER this sort, so they need no remap here.)
            permute_admin_polygons(data, order, num_threads);
            if (arcs) permute_arc_polygons(*arcs, order);
            std::cerr << "Sorted admin polygons largest-first (" << n << " polygons)." << std::endl;
        }

        log_phase("Admin polygon order", _pt, _cpu);

        if (!data.admin_polygons.empty()) {
            const AdminRings countries = border_country_rings(data, num_threads);
            hide_linked_place_nodes(data, countries, num_threads);
            {
                const AdminRings rings(data.admin_exact_rings, num_threads);
                flag_secondary_parts(data, rings);
                rank_admin_polygons(data, rings, countries, num_threads, cfg.rank_dump, cfg.rank_dump_fd, _pt, _cpu);
            }

            // Admin-minimal's set, picked by the field each polygon fills
            // now that they are linked and ranked, its arcs, both sets'
            // encoding and its admin cell index.
            const std::vector<bool> in_minimal = pick_admin_minimal(data);
            build_minimal_admin_arcs(*arcs, data.admin_exact_rings, in_minimal, prev_planet, num_threads);
            data.admin_arcs = encode_admin_arcs(*arcs, data.admin_exact_rings, num_threads);
            log_phase("    Admin: minimal arcs", _pt, _cpu);
            compute_minimal_admin_index_cells(data, *arcs, num_threads);
            if (multi_output && !island_source.build.rings.polygons.empty()) {
                island_source.minimal_selection = land::build_island_selection(*arcs, data.admin_exact_rings, num_threads);
                log_phase("    Admin: island selection", _pt, _cpu);
            }
            arcs.reset();
            log_phase("    Admin: minimal index cells", _pt, _cpu);
        } else if (cfg.rank_dump_fd >= 0) {
            write_rank_dump(cfg.rank_dump_fd, cfg.rank_dump, {});
            std::cerr << "Ranks: wrote 0 rows to " << cfg.rank_dump << std::endl;
        }
        std::vector<PackedLocation>().swap(data.place_points);

        // TIGER and GeoNames write only the string pool, interpolations and
        // postcode centroids, none of which the admin parent chain reads, so
        // they load alongside it. The streets' pass reads the postal areas'
        // postcodes from the pool, which interning grows and moves, so it
        // waits for them. The GeoNames file is read meanwhile; its rows go in
        // after TIGER's, as they always have.
        std::future<ExternalPostcodes> external_postcodes;
        if (!external_postcodes_path.empty())
            external_postcodes = std::async(std::launch::async, read_external_postcodes, external_postcodes_path);
        auto external_data = std::async(std::launch::async, [&] {
            std::future<void> tiger_freed;
            if (!tiger_data_path.empty()) {
                tiger_freed = load_tiger_data(data, tiger_data_path, std::move(tiger_csvs));
            }
            if (!external_postcodes_path.empty()) {
                load_external_postcodes(data, external_postcodes_path, std::move(external_postcodes));
            }
            return tiger_freed;
        });

        compute_admin_parent_chain(data, num_threads);

        std::future<void> tiger_freed = external_data.get();
        compute_way_parent_polygons(data, num_threads);
        timed_phase("    Addr: house postcodes", [&] { normalise_addr_postcodes(data, num_threads); });
        // Use the same country-normalised postcode as each numbered address node.
        // Sections are still in member order here, before the cell-index sort.
        data.interp_postcode_ids.resize(data.interp_ways.size(), NO_DATA);
        for (size_t i = 0; i < section_postcode_nodes.size(); ++i) {
            const auto [start, end] = section_postcode_nodes[i];
            uint32_t pc = start == NO_DATA ? NO_DATA : data.addr_postcode_ids[start];
            if (pc == NO_DATA && end != NO_DATA) pc = data.addr_postcode_ids[end];
            if (pc == NO_DATA && i && (data.interp_osm_ids[i] >> INTERPOLATION_MEMBER_BITS) ==
                                      (data.interp_osm_ids[i - 1] >> INTERPOLATION_MEMBER_BITS))
                pc = data.interp_postcode_ids[i - 1];
            data.interp_postcode_ids[i] = pc;
        }
        free_storage(section_postcode_nodes);
        if (std::none_of(data.interp_postcode_ids.begin(), data.interp_postcode_ids.end(), [](uint32_t pc) { return pc != NO_DATA; }))
            free_storage(data.interp_postcode_ids);
        arenas_trimmed.get();
#ifdef __GLIBC__
        std::cerr << "Trimmed malloc arenas: " << rss_before_trim << " -> "
                  << get_rss_mb() << " MiB resident." << std::endl;
#endif
        // The loaders above made the last intern; the lookup table would
        // otherwise ride through ordering and the write phase. Freeing its
        // planet's worth of nodes takes one core many seconds, so that runs
        // beside the S2 pass.
        auto index_freed = std::async(std::launch::async,
            [index = data.string_pool.release_index()]() mutable { for (auto& shard : index) release_gently(shard); });

        compute_s2_and_poi_cells(data, cfg, _pt, _cpu);
        index_freed.get();
        if (tiger_freed.valid()) tiger_freed.get();

        // Deduplicate + convert to sorted pairs for fast writing
        log_phase("S2 cell computation", _pt, _cpu);
        std::cerr << "Deduplicating + sorting for write..." << std::endl;
        {
            auto _dt = std::chrono::steady_clock::now();
            auto _dc = CpuTicks::now();
            data.sorted_addr_cells = sorted_item_cells(data.addr_cells);
            std::vector<uint64_t>().swap(data.addr_cells);
            log_phase("    Sort: addr cell pairs", _dt, _dc);
        }
    }

    // --- Deterministic ordering ---
    reorder_deterministically(data, std::move(poi_elevations), std::move(poi_qids), std::move(sitelinks_data),
                              island_source.minimal_selection.cells);

    // --- Write index files ---
    write_all_index_files(data, cfg, generate_continents, everything_count, multi_output ? &island_source : nullptr, _pt, _cpu);

    auto chains = [&](const std::string& region) {
        timed_phase(region + ": search chains", [&] {
            write_search_chains(std::filesystem::path(output_dir) / region, multi_output, num_threads,
                                kStreetCellLevel, kAdminCellLevel, region == "planet" && cfg.everything, host_data);
        });
    };
    chains("planet");
    if (generate_continents)
        for (size_t i = 0; i < kContinentCount; ++i) chains(kContinents[i].name);

    std::cerr << "Done." << std::endl;
    return 0;
}

// The one error edge: a throw anywhere in run() unwinds its scratch dirs.
int main(int argc, char* argv[]) {
    // libabsl built without NDEBUG, as Debian and Ubuntu ship it, enters
    // every Mutex lock in a deadlock graph behind one process-wide spinlock,
    // and S2 locks a Mutex for every shape index it builds: the threads
    // covering POI polygons spent half their time queued on it.
    absl::SetMutexDeadlockDetectionMode(absl::OnDeadlockCycle::kIgnore);
    try {
        return run(argc, argv);
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }
}
