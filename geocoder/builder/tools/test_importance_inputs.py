#!/usr/bin/env python3
"""Tests for importance_inputs.py: Nominatim's Wikipedia importance table and secondary importance raster
pass the check only in the forms build-index reads (search_importance.cpp), with at least the rows and tiles
asked, and its summary gives each file's count, size and sha256.
Run: python3 -m unittest discover -s geocoder/builder/tools"""
import contextlib
import gzip
import hashlib
import io
import json
import os
import struct
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import importance_inputs as sut  # noqa: E402

HEADER = "language\ttype\ttitle\timportance\twikidata_id\n"
ROWS = ("en\ta\tMain_Article\t0.41523351747267634\tQ371\n"
        "de\tr\tUmleitung\t1e-10\tQ371\n"
        "en\ta\t|A||B|\t1.0\tQ8\n"
        "cs\ta\t|Two\nlines|\t0\t\n")


def tile(west=-3.0, north=1.0, band=0x46, srid=4326, width=2, height=2, cells=(99, 200, 450, 500), dx=1.0, dy=-1.0,
         little=True, version=0, bands=1):
    """A secondary importance tile as its COPY line: raster WKB in hex, as raster2pgsql writes it."""
    order = "<" if little else ">"
    head = struct.pack(order + "BHHddddddIHH", 1 if little else 0, version, bands, dx, dy, west, north, 0.0, 0.0,
                       srid, width, height)
    body = struct.pack(order + "BH", band, 0) + struct.pack(order + f"{len(cells)}H", *cells)
    return (head + body).hex().upper()


def dump(*tiles):
    """A secondary importance SQL dump of `tiles`, each in its own COPY block, as Nominatim publishes it."""
    out = ['BEGIN;\nDROP TABLE IF EXISTS "public"."secondary_importance";\n'
           'CREATE TABLE "public"."secondary_importance" ("rid" serial PRIMARY KEY,"rast" raster);\n']
    for t in tiles:
        out.append(f'COPY "public"."secondary_importance" ("rast") FROM stdin;\n{t}\n\\.\n')
    out.append("COMMIT;\n")
    return "".join(out)


class ImportanceInputsTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)

    def write(self, name, text, compress=True):
        path = os.path.join(self.dir.name, name)
        data = text.encode() if isinstance(text, str) else text
        with open(path, "wb") as f:
            f.write(gzip.compress(data) if compress else data)
        return path

    def wiki(self, text=HEADER + ROWS, **kw):
        return self.write("wikimedia-importance.csv.gz", text, **kw)

    def raster(self, text=None, **kw):
        return self.write("wikimedia-secondary-importance.sql.gz",
                          text if text is not None else dump(tile(), tile(west=-1.0)), **kw)

    def refused(self, call, why):
        with self.assertRaises(sut.Refused) as caught:
            call()
        self.assertIn(why, str(caught.exception))

    def test_a_table_in_the_builders_form_passes_with_its_rows_counted(self):
        path = self.wiki()
        with open(path, "rb") as f:
            data = f.read()
        self.assertEqual(sut.check_wikimedia(path, min_rows=4),
                         {"rows": 4, "size": len(data), "sha256": hashlib.sha256(data).hexdigest()})
        # The builder reads the decompressed table too.
        self.assertEqual(sut.check_wikimedia(self.wiki(compress=False), min_rows=1)["rows"], 4)
        # And a CRLF line end, which it strips.
        self.assertEqual(sut.check_wikimedia(self.wiki(HEADER + ROWS.replace("Q371\n", "Q371\r\n")), 1)["rows"], 4)

    def test_a_table_of_fewer_rows_than_asked_is_refused(self):
        self.refused(lambda: sut.check_wikimedia(self.wiki(), min_rows=5), "4 rows, fewer than 5")
        self.refused(lambda: sut.check_wikimedia(self.wiki(HEADER), min_rows=1), "0 rows, fewer than 1")

    def test_a_table_of_another_header_is_refused(self):
        for header in ("", "language\ttitle\timportance\twikidata_id\n", HEADER.upper(), "\n"):
            self.refused(lambda: sut.check_wikimedia(self.wiki(header + ROWS), 1), "header")

    def test_a_row_the_builder_cannot_split_is_refused(self):
        for row, why in (("en\ta\tTitle\t0.5\n", "missing column"),
                         ("en\ta\tTitle\t0.5\tQ1\textra\n", "too many columns"),
                         ("en\ta\t|Open\t0.5\tQ1\n", "unterminated quoted field"),
                         ("en\ta\t|Shut|x\t0.5\tQ1\n", "missing column")):
            self.refused(lambda: sut.check_wikimedia(self.wiki(HEADER + row), 1), why)

    def test_a_row_of_values_outside_nominatims_is_refused(self):
        for row, why in (("en\ta\tTitle\t1.5\tQ1\n", "importance"),
                         ("en\ta\tTitle\t-0.1\tQ1\n", "importance"),
                         ("en\ta\tTitle\tnan\tQ1\n", "importance"),
                         ("en\ta\tTitle\tinf\tQ1\n", "importance"),
                         ("en\ta\tTitle\t1_0\tQ1\n", "importance"),
                         ("en\ta\tTitle\t\tQ1\n", "importance"),
                         ("en\tx\tTitle\t0.5\tQ1\n", "type"),
                         ("\ta\tTitle\t0.5\tQ1\n", "language"),
                         ("en\ta\t\t0.5\tQ1\n", "title"),
                         ("en\ta\tTitle\t0.5\t371\n", "Wikidata"),
                         ("en\ta\tTitle\t0.5\tQ\n", "Wikidata")):
            self.refused(lambda: sut.check_wikimedia(self.wiki(HEADER + row), 1), why)

    def test_a_table_cut_short_is_refused(self):
        whole = gzip.compress((HEADER + ROWS).encode())
        self.refused(lambda: sut.check_wikimedia(self.write("cut.csv.gz", whole[:-12], compress=False), 1), "cut.csv.gz")

    def test_a_raster_in_the_builders_form_passes_with_its_tiles_counted(self):
        path = self.raster()
        with open(path, "rb") as f:
            data = f.read()
        self.assertEqual(sut.check_secondary(path, min_tiles=2),
                         {"tiles": 2, "size": len(data), "sha256": hashlib.sha256(data).hexdigest()})
        # Big-endian WKB, a band of no nodata value and one whose every cell is nodata read alike.
        text = dump(tile(little=False), tile(west=-1.0, band=0x06), tile(west=1.0, band=0x66))
        self.assertEqual(sut.check_secondary(self.raster(text, compress=False), min_tiles=3)["tiles"], 3)

    def test_a_raster_of_fewer_tiles_than_asked_is_refused(self):
        self.refused(lambda: sut.check_secondary(self.raster(), min_tiles=3), "2 tiles, fewer than 3")
        self.refused(lambda: sut.check_secondary(self.raster(dump()), min_tiles=1), "missing secondary importance COPY data")

    def test_a_tile_the_builder_cannot_read_is_refused(self):
        for bad, why in ((tile(band=0x44), "16-bit unsigned"),
                         (tile(band=0xC6), "16-bit unsigned"),
                         (tile(srid=3857), "aligned WGS84"),
                         (tile(dx=-1.0), "aligned WGS84"),
                         (tile(dy=1.0), "aligned WGS84"),
                         (tile(width=0, cells=()), "aligned WGS84"),
                         (tile(cells=(1, 2, 3)), "cell count"),
                         (tile(version=1), "one raster band"),
                         (tile(bands=2), "one raster band"),
                         (tile()[:100], "truncated"),
                         (tile()[:-1], "truncated"),
                         ("02" + tile()[2:], "byte order"),
                         ("ZZ" + tile()[2:], "hex")):
            self.refused(lambda: sut.check_secondary(self.raster(dump(tile(west=5.0), bad)), 1), why)

    def test_tiles_off_one_grid_are_refused(self):
        for other, why in ((tile(west=-2.5), "inconsistent raster grid"),
                           (tile(west=-1.0, dx=0.5, width=4, cells=(0,) * 8), "inconsistent raster grid"),
                           (tile(), "duplicate raster tile")):
            self.refused(lambda: sut.check_secondary(self.raster(dump(tile(), other)), 1), why)

    def test_an_unterminated_copy_block_is_refused(self):
        text = dump(tile()).replace("\\.\nCOMMIT;\n", "")
        self.refused(lambda: sut.check_secondary(self.raster(text), 1), "incomplete secondary importance COPY data")

    def test_the_command_prints_both_files_summaries_and_fails_on_a_refused_one(self):
        wiki, raster = self.wiki(), self.raster()

        def run(*args):
            out, err = io.StringIO(), io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = sut.main(["--wikimedia", wiki, "--secondary", raster, *args])
            return rc, out.getvalue(), err.getvalue()

        rc, out, _ = run("--min-rows", "4", "--min-tiles", "2")
        self.assertEqual(rc, 0)
        summary = json.loads(out)
        self.assertEqual(summary["wikimedia"]["rows"], 4)
        self.assertEqual(summary["secondary"]["tiles"], 2)
        self.assertEqual(summary["wikimedia"], sut.check_wikimedia(wiki, 1))
        rc, out, err = run("--min-rows", "5", "--min-tiles", "2")
        self.assertEqual((rc, out), (1, ""))
        self.assertIn("4 rows, fewer than 5", err)
        rc, out, err = run("--min-rows", "1", "--min-tiles", "3")
        self.assertEqual((rc, out), (1, ""))
        self.assertIn("2 tiles, fewer than 3", err)


if __name__ == "__main__":
    unittest.main()
