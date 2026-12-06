#pragma once

#include <cstdint>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <s2/s2cell_id.h>

#include "packed_location.h"
#include "types.h"
#include "geometry.h"
#include "parsed_data.h"

// --- S2 cell level globals (set by main arg parsing) ---

extern int kStreetCellLevel;
extern int kAdminCellLevel;
extern int kMaxAdminLevel;

// --- S2 helpers ---

// The street-level cells the edge from (lat1, lng1) to (lat2, lng2) crosses.
// c1 and c2 are its ends' cells, point_to_cell of each: a polyline's inner
// nodes end two edges, so callers compute each once.
void cover_edge(S2CellId c1, S2CellId c2, double lat1, double lng1, double lat2, double lng2,
                std::vector<S2CellId>& out);


S2CellId point_to_cell(double lat, double lng);

// The kAdminCellLevel cells covering the closed ring `vertices`, each
// flagged when it lies wholly inside: S2's covering of the ring, or for a
// ring S2 refuses (it crosses or touches itself, or has under 3 distinct
// vertices) the admin covering of its straight edges, inside as the server's
// even-odd ray cast puts it (s2_helpers.cpp straight_edge_cells). Ascending
// by cell, each once, and never empty for a ring of 1+ vertices. *by_edges,
// when given, says whether the straight edges gave the cells.
std::vector<std::pair<S2CellId, bool>> cover_polygon(const std::vector<std::pair<double,double>>& vertices,
                                                     int level = kAdminCellLevel, bool* by_edges = nullptr);

// cover_polygon's cells for a POI outline as OSM has it, which the files
// store in two forms: the exact dirs' (plan_polygon_exact, every vertex as it
// is) and, where the record has no simplified outline, the simplified dirs'
// (plan_polygon, on the grid its span takes). A ring S2 accepts keeps S2's
// covering; for one it refuses, the straight-edge cells of both forms: every
// cell either lists, flagged where both flag it.
std::vector<std::pair<S2CellId, bool>> cover_exact_outline(const std::vector<std::pair<double,double>>& vertices,
                                                           int level = kAdminCellLevel, bool* by_edges = nullptr);

// --- Helper functions that depend on S2 ---

// Interns the address strings (street, housenumber, postcode, city, in that
// order) and appends the point via append_addr_point.
void add_addr_point(ParsedData& data, double lat, double lng,
                    const char* housenumber, const char* street,
                    const char* postcode, const char* city,
                    uint64_t& addr_count_total,
                    uint64_t osm_id_packed,
                    const NodeCoord* polygon_vertices = nullptr,
                    uint32_t polygon_vertex_count = 0);

// Appends one address point whose strings are already interned (NO_DATA
// for a missing street, postcode or city; vote_city_id the city again, an
// offset in data.postal_vote_pool); `cell` is point_to_cell() of its
// location (lat/lng are stored as float).
void append_addr_point(ParsedData& data, double lat, double lng,
                       uint32_t housenumber_id, uint32_t street_id, uint32_t postcode_id,
                       uint32_t city_id, S2CellId cell, uint64_t osm_id_packed,
                       const NodeCoord* polygon_vertices = nullptr,
                       uint32_t polygon_vertex_count = 0,
                       uint32_t vote_city_id = NO_DATA);

// Appends the admin polygon of a closed way's ring, with the ring itself to
// the exact rings and their area as the polygon's.
void add_admin_polygon(ParsedData& data,
                       const std::vector<PackedLocation>& ring,
                       const char* name, uint8_t admin_level,
                       const char* country_code,
                       uint8_t place_type_override = 0,
                       int64_t osm_way_id = 0);
