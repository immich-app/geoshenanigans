#!/usr/bin/env python3
"""Nominatim's importance inputs, as Update Importance Inputs (geocoder-importance.yml) checks them before it
mirrors them: wikimedia-importance.csv.gz, the Wikipedia importance table build-index reads with
--wikimedia-importance, and wikimedia-secondary-importance.sql.gz, the secondary importance raster it reads with
--host-data --secondary-importance (builder/src/search_importance.cpp). Each file is mirrored as nominatim.org
publishes it, gzip or not, as the builder reads both forms.

A file passes only in the form the builder reads, so a format change upstream stops the mirror rather than the
night:
- the table: its exact header, then rows of five tab-separated fields, a field that opens with | quoted up to its
  closing | (|| for one |, across lines), each row of a language, an article (a) or redirect (r), a title, an
  importance in Nominatim's range 0 to 1 and an empty or Q-number Wikidata item, at least --min-rows of them;
- the raster: COPY blocks of the secondary_importance table, each tile one band of 16-bit unsigned cells on one
  aligned WGS84 grid, at least --min-tiles of them.
A gzip cut short fails either.

Usage: importance_inputs.py --wikimedia FILE --secondary FILE [--min-rows N] [--min-tiles N]
Prints a JSON summary: {"wikimedia": {"rows", "size", "sha256"}, "secondary": {"tiles", "size", "sha256"}}."""
import argparse
import gzip
import hashlib
import json
import math
import os
import re
import struct
import sys

WIKIMEDIA_HEADER = b"language\ttype\ttitle\timportance\twikidata_id"
WIKIMEDIA_FIELDS = 5
WIKIMEDIA_TYPES = (b"a", b"r")
# Digits with an optional fraction and exponent: what strtod reads, less its inf, nan and hex forms.
IMPORTANCE = re.compile(rb"(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][-+]?[0-9]+)?")
MAX_IMPORTANCE = 1.0
WIKIDATA_ITEM = re.compile(rb"Q[0-9]+")
HEX = re.compile(rb"[0-9A-Fa-f]*")
RASTER_COPY = b'COPY "public"."secondary_importance" ("rast") FROM stdin;'
RASTER_COPY_END = b"\\."
# Byte order, version, band count, scale, origin and skew, SRID, width and height (search_importance.cpp).
RASTER_HEADER = "BHHddddddIHH"
RASTER_HEADER_BYTES = 61
RASTER_U16_BAND = 6
RASTER_HAS_NODATA = 0x40
RASTER_IS_NODATA = 0x20
RASTER_WGS84 = 4326
GZIP_MAGIC = b"\x1f\x8b"
READ_CHUNK = 1 << 20


class Refused(Exception):
    pass


def open_input(path):
    """The file at path, decompressed if it is a gzip, as the builder's gzopen reads it."""
    with open(path, "rb") as f:
        magic = f.read(len(GZIP_MAGIC))
    return gzip.open(path, "rb") if magic == GZIP_MAGIC else open(path, "rb")


def lines_of(path):
    """Each line of the file at path without its line end (\\n, or \\r\\n)."""
    try:
        with open_input(path) as f:
            for line in f:
                if line.endswith(b"\n"):
                    line = line[:-1]
                    if line.endswith(b"\r"):
                        line = line[:-1]
                yield line
    except (OSError, EOFError) as e:
        raise Refused(f"{path}: {e}") from None


def size_and_sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(READ_CHUNK):
            digest.update(chunk)
    return {"size": os.path.getsize(path), "sha256": digest.hexdigest()}


def split_row(line, lines, path):
    """The five fields of the table row that starts with line, reading on through `lines` while a quoted field
    spans them, as the builder splits it (search_importance.cpp split_wikimedia_row)."""
    fields, at = [], 0
    for n in range(WIKIMEDIA_FIELDS):
        if at < len(line) and line[at:at + 1] == b"|":
            at += 1
            field = b""
            while True:
                quote = line.find(b"|", at)
                if quote < 0:
                    field += line[at:] + b"\n"
                    line = next(lines, None)
                    if line is None:
                        raise Refused(f"{path}: unterminated quoted field")
                    at = 0
                    continue
                field += line[at:quote]
                at = quote + 1
                if at == len(line) or line[at:at + 1] != b"|":
                    break
                field += b"|"
                at += 1
        else:
            end = line.find(b"\t", at)
            field = line[at:] if end < 0 else line[at:end]
            at = len(line) if end < 0 else end
        fields.append(field)
        if n == WIKIMEDIA_FIELDS - 1:
            if at != len(line):
                raise Refused(f"{path}: too many columns")
        elif at == len(line) or line[at:at + 1] != b"\t":
            raise Refused(f"{path}: missing column")
        else:
            at += 1
    return fields


def check_wikimedia(path, min_rows):
    """The table's row count, size and sha256; Refused unless it is in the builder's form with min_rows rows."""
    lines = lines_of(path)
    if next(lines, None) != WIKIMEDIA_HEADER:
        raise Refused(f"{path}: not the Wikimedia importance header {WIKIMEDIA_HEADER.decode()!r}")
    rows = 0
    for line in lines:
        language, kind, title, importance, item = split_row(line, lines, path)
        rows += 1
        where = f"{path}: row {rows}"
        if not language:
            raise Refused(f"{where}: no language")
        if kind not in WIKIMEDIA_TYPES:
            raise Refused(f"{where}: type {kind!r} is neither an article nor a redirect")
        if not title:
            raise Refused(f"{where}: no title")
        value = float(importance) if IMPORTANCE.fullmatch(importance) else math.nan
        if not 0 <= value <= MAX_IMPORTANCE:
            raise Refused(f"{where}: importance {importance!r} is not a number from 0 to {MAX_IMPORTANCE:g}")
        if item and not WIKIDATA_ITEM.fullmatch(item):
            raise Refused(f"{where}: Wikidata item {item!r} is not a Q number")
    if rows < min_rows:
        raise Refused(f"{path}: {rows} rows, fewer than {min_rows}")
    return {"rows": rows, **size_and_sha256(path)}


class Grid:
    """The raster's grid, which its first tile sets and every tile must lie on (search_importance.cpp
    Raster::load)."""

    def __init__(self, path):
        self.path = path
        self.first = None
        self.tiles = set()

    def add(self, hex_text):
        path = self.path
        if len(hex_text) % 2 or len(hex_text) < 2 * RASTER_HEADER_BYTES:
            raise Refused(f"{path}: truncated raster WKB")
        if not HEX.fullmatch(hex_text):
            raise Refused(f"{path}: invalid raster hex digit")
        wkb = bytes.fromhex(hex_text.decode("ascii"))
        if wkb[0] > 1:
            raise Refused(f"{path}: invalid raster byte order")
        order = "<" if wkb[0] == 1 else ">"
        (_, version, bands, dx, dy, lon, lat, skew_x, skew_y, srid, width, height) = struct.unpack_from(
            order + RASTER_HEADER, wkb)
        if version != 0 or bands != 1:
            raise Refused(f"{path}: expected one raster band")
        finite = all(math.isfinite(v) for v in (dx, dy, lon, lat))
        if not (finite and dx > 0 and dy < 0 and skew_x == 0 and skew_y == 0 and srid == RASTER_WGS84 and width
                and height):
            raise Refused(f"{path}: expected an aligned WGS84 raster")
        if len(wkb) < RASTER_HEADER_BYTES + 3:
            raise Refused(f"{path}: truncated raster WKB")
        band = wkb[RASTER_HEADER_BYTES]
        if band & ~(RASTER_HAS_NODATA | RASTER_IS_NODATA) != RASTER_U16_BAND:
            raise Refused(f"{path}: expected an inline 16-bit unsigned raster band")
        if len(wkb) - RASTER_HEADER_BYTES - 3 != width * height * 2:
            raise Refused(f"{path}: invalid raster cell count")
        if self.first is None:
            self.first = (lon, lat, dx, dy, width, height)
        lon0, lat0, dx0, dy0, width0, height0 = self.first
        x, y = (lon - lon0) / (dx0 * width0), (lat - lat0) / (dy0 * height0)
        if (dx, dy, width, height) != (dx0, dy0, width0, height0) or x != round(x) or y != round(y):
            raise Refused(f"{path}: inconsistent raster grid")
        if (round(x), round(y)) in self.tiles:
            raise Refused(f"{path}: duplicate raster tile")
        self.tiles.add((round(x), round(y)))


def check_secondary(path, min_tiles):
    """The raster's tile count, size and sha256; Refused unless it is in the builder's form with min_tiles
    tiles."""
    grid = Grid(path)
    lines = lines_of(path)
    for line in lines:
        if line != RASTER_COPY:
            continue
        for line in lines:
            if line == RASTER_COPY_END:
                break
            grid.add(line)
        else:
            raise Refused(f"{path}: incomplete secondary importance COPY data")
    if not grid.tiles:
        raise Refused(f"{path}: missing secondary importance COPY data")
    if len(grid.tiles) < min_tiles:
        raise Refused(f"{path}: {len(grid.tiles)} tiles, fewer than {min_tiles}")
    return {"tiles": len(grid.tiles), **size_and_sha256(path)}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--wikimedia", required=True)
    parser.add_argument("--secondary", required=True)
    parser.add_argument("--min-rows", type=int, default=1)
    parser.add_argument("--min-tiles", type=int, default=1)
    args = parser.parse_args(argv)
    try:
        summary = {"wikimedia": check_wikimedia(args.wikimedia, args.min_rows),
                   "secondary": check_secondary(args.secondary, args.min_tiles)}
    except Refused as e:
        print(f"importance_inputs: {e}", file=sys.stderr)
        return 1
    print(json.dumps(summary))
    return 0


if __name__ == "__main__":
    sys.exit(main())
