#pragma once

#include "polygon_rings.h"

namespace everything {
using Polygons = std::vector<NestedPolygon<PackedLocation>>;

bool large_polygon(size_t rings, size_t points);
bool simplify_large_polygons(Polygons& polygons);
}
