#!/usr/bin/env python3
"""Tests for admin_gate.py, the publish gate of the admin boundary carry-over: a level 2-4 relation of the last
published build with no polygons tonight holds the publish unless accepted; a carried one doesn't; without a published
carried.json the gate passes; a carried.json that can't be read, or an --accept of other than ids, holds.
Run: python3 -m unittest discover -s geocoder/builder/tools"""
import contextlib
import io
import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import admin_gate  # noqa: E402

ARGENTINA = {"id": 286393, "level": 2, "country": "AR", "name": "Argentina"}
SALTA = {"id": 2405180, "level": 4, "country": "AR", "name": "Salta"}
KYIV = {"id": 421866, "level": 4, "country": "UA", "name": "Kyiv"}


def carried_json(boundaries, carried=()):
    return {"build_date": "2026-10-19", "assembly_version": 1, "carry": "on", "status": "on",
            "carried": list(carried), "lost": [], "boundaries": list(boundaries)}


class AdminGateTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def write(self, name, data):
        path = os.path.join(self.tmp.name, name)
        with open(path, "w", encoding="utf-8") as f:
            f.write(data if isinstance(data, str) else json.dumps(data))
        return path

    def run_gate(self, today, published=None, accept="", date="2026-10-18"):
        args = [self.write("today.json", today), "--result", os.path.join(self.tmp.name, "result.json"),
                "--accept", accept, "--published-date", date]
        if published is not None:
            args += ["--published", self.write("published.json", published)]
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            status = admin_gate.main(args)
        with open(os.path.join(self.tmp.name, "result.json"), encoding="utf-8") as f:
            return status, out.getvalue(), json.load(f)

    def test_a_relation_tonight_has_polygons_for_passes_built_or_carried(self):
        carried = [{"type": "relation", "id": 286393, "name": "Argentina", "level": 2, "country": "AR",
                    "polygons": 96, "carried_since": "2026-10-19", "days": 1, "osm": "x"}]
        status, out, result = self.run_gate(carried_json([ARGENTINA, SALTA], carried), carried_json([ARGENTINA, SALTA]))
        self.assertEqual(status, 0, out)
        self.assertIn('carried relation 286393 "Argentina" (level 2) for 1 days since 2026-10-19', out)
        self.assertIn("every level 2-4 relation of the last published build (2026-10-18) has polygons tonight", out)
        self.assertEqual(result, {"held": False, "lost": [], "accepted": [], "carried": 1, "published": "2026-10-18"})

    def test_a_lost_relation_holds_the_publish(self):
        status, out, result = self.run_gate(carried_json([ARGENTINA]), carried_json([ARGENTINA, SALTA, KYIV]))
        self.assertEqual(status, 1, out)
        self.assertIn('LOST relation 2405180 "Salta" (level 4, AR): https://www.openstreetmap.org/relation/2405180', out)
        self.assertIn('LOST relation 421866 "Kyiv" (level 4, UA)', out)
        self.assertIn("2 level 2-4 relations of the last published build (2026-10-18) have no polygons tonight", out)
        self.assertTrue(result["held"])
        self.assertEqual([b["id"] for b in result["lost"]], [2405180, 421866])

    def test_an_accepted_loss_passes_and_the_others_still_hold(self):
        status, out, result = self.run_gate(carried_json([ARGENTINA]), carried_json([ARGENTINA, SALTA, KYIV]),
                                            accept="421866, r2405180")
        self.assertEqual(status, 0, out)
        self.assertIn('accepted loss of relation 421866 "Kyiv"', out)
        self.assertEqual(sorted(b["id"] for b in result["accepted"]), [421866, 2405180])
        status, out, result = self.run_gate(carried_json([ARGENTINA]), carried_json([ARGENTINA, SALTA, KYIV]),
                                            accept="421866")
        self.assertEqual(status, 1, out)
        self.assertEqual([b["id"] for b in result["lost"]], [2405180])

    def test_a_relation_new_tonight_is_no_concern(self):
        status, out, _ = self.run_gate(carried_json([ARGENTINA, SALTA]), carried_json([ARGENTINA]))
        self.assertEqual(status, 0, out)

    def test_without_a_published_list_the_gate_passes(self):
        status, out, result = self.run_gate(carried_json([ARGENTINA]))
        self.assertEqual(status, 0, out)
        self.assertIn("no carried.json of the last published build to compare with", out)
        self.assertFalse(result["held"])

    def test_a_carried_json_that_cant_be_read_or_ids_that_arent_hold(self):
        for today, published, accept in [
            ("{not json", carried_json([ARGENTINA]), ""),
            ({"boundaries": "none"}, carried_json([ARGENTINA]), ""),
            (carried_json([ARGENTINA]), {"carried": [], "boundaries": [{"name": "no id"}]}, ""),
            (carried_json([ARGENTINA]), carried_json([ARGENTINA]), "Argentina"),
        ]:
            with self.subTest(today=today, published=published, accept=accept):
                status, out, result = self.run_gate(today, published, accept)
                self.assertEqual(status, 2, out)
                self.assertTrue(result["held"])

    def test_ids_are_read_from_commas_and_white_space(self):
        self.assertEqual(admin_gate.parse_ids(" 1, 2\n3 r4 "), {1, 2, 3, 4})
        self.assertEqual(admin_gate.parse_ids(""), set())
        self.assertEqual(admin_gate.parse_ids(None), set())


if __name__ == "__main__":
    unittest.main()
