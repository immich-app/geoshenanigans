#!/usr/bin/env python3
"""Tests for admin_gate.py, the publish gate of the admin boundary carry-over: a level 2-4 relation of the last
published build with no polygons tonight holds the publish unless accepted; a carried one doesn't; a published build
without carried.json is checked through the lost level 2-4 relations of tonight's build and of those held since, each
of which must have read the build before it; with nothing published the gate passes; a baseline that couldn't be
established, a carried.json that can't be read, or an --accept of other than ids, holds.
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


def carried_json(boundaries, carried=(), lost=(), previous_known=True, date="2026-10-19"):
    return {"build_date": date, "assembly_version": 1, "carry": "on", "status": "on",
            "previous_known": previous_known, "carried": list(carried), "lost": list(lost),
            "boundaries": list(boundaries)}


def lost_entry(boundary, type_="relation", reason="uncarried"):
    return {"type": type_, **boundary, "reason": reason, "osm": f"https://www.openstreetmap.org/{type_}/{boundary['id']}"}


class AdminGateTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def write(self, name, data):
        path = os.path.join(self.tmp.name, name)
        with open(path, "w", encoding="utf-8") as f:
            f.write(data if isinstance(data, str) else json.dumps(data))
        return path

    def run_gate(self, today, published=None, accept="", date="2026-10-18", held=(), baseline=None):
        """The gate on tonight's carried.json against the published one, or (published None) through the losses of
        tonight's and the held builds' (--own-losses); baseline: other arguments instead."""
        args = [self.write("today.json", today), "--result", os.path.join(self.tmp.name, "result.json"),
                "--accept", accept, "--published-date", date]
        if baseline is not None:
            args += baseline
        elif published is not None:
            args += ["--published", self.write("published.json", published)]
        else:
            args += ["--own-losses"]
            for k, h in enumerate(held):
                args += ["--held", self.write(f"held-{k}.json", h)]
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

    def test_a_published_build_without_carried_json_and_no_loss_since_passes(self):
        status, out, result = self.run_gate(carried_json([ARGENTINA]))
        self.assertEqual(status, 0, out)
        self.assertIn("the last published build (2026-10-18) has no carried.json", out)
        self.assertIn("every level 2-4 relation lost since the last published build (2026-10-18) has polygons "
                      "tonight", out)
        self.assertFalse(result["held"])

    # A published build without carried.json (the first night of the carry-over, whose build before has no carry
    # record) never lets a lost country through: tonight's own losses against the build before hold, the level 2-4
    # relations among them, whatever the reason.
    def test_without_a_published_list_tonights_lost_level_2_to_4_relations_hold(self):
        district = {"id": 3059846, "level": 5, "country": "AR", "name": "General San Martín"}
        way = {"id": 41, "level": 2, "country": "XK", "name": "a country way"}
        lost = [lost_entry(ARGENTINA), lost_entry(KYIV, reason="gone"), lost_entry(district),
                lost_entry(way, type_="way")]
        status, out, result = self.run_gate(carried_json([SALTA], lost=lost))
        self.assertEqual(status, 1, out)
        self.assertIn('LOST relation 286393 "Argentina" (level 2, AR)', out)
        self.assertIn('LOST relation 421866 "Kyiv" (level 4, UA)', out)
        self.assertIn("2 level 2-4 relations lost since the last published build (2026-10-18) have no polygons tonight", out)
        self.assertNotIn("3059846", out)
        self.assertTrue(result["held"])
        self.assertEqual([b["id"] for b in result["lost"]], [286393, 421866])
        status, out, result = self.run_gate(carried_json([SALTA], lost=lost), accept="286393 421866")
        self.assertEqual(status, 0, out)
        self.assertEqual([b["id"] for b in result["accepted"]], [286393, 421866])

    # With a published list, tonight's lost list plays no part: the published build is what clients have.
    def test_with_a_published_list_tonights_lost_list_plays_no_part(self):
        status, out, _ = self.run_gate(carried_json([SALTA], lost=[lost_entry(ARGENTINA)]), carried_json([SALTA]))
        self.assertEqual(status, 0, out)

    # Two nights after an unaccepted loss (the published build without carried.json): yesterday's held build
    # already lacks the relation, so tonight's lost list doesn't name it, but the held build's does.
    def test_a_loss_held_on_an_earlier_night_still_holds(self):
        held = [carried_json([SALTA], lost=[lost_entry(ARGENTINA, reason="gone")], date="2026-10-18")]
        status, out, result = self.run_gate(carried_json([SALTA]), held=held, date="2026-10-17")
        self.assertEqual(status, 1, out)
        self.assertIn('LOST relation 286393 "Argentina" (level 2, AR)', out)
        self.assertEqual([b["id"] for b in result["lost"]], [286393])
        self.assertEqual(self.run_gate(carried_json([SALTA]), held=held, date="2026-10-17", accept="286393")[0], 0)
        # Back tonight: nothing lost; lost twice: named once.
        self.assertEqual(self.run_gate(carried_json([SALTA, ARGENTINA]), held=held, date="2026-10-17")[0], 0)
        status, out, result = self.run_gate(carried_json([SALTA], lost=[lost_entry(ARGENTINA)]), held=held)
        self.assertEqual([b["id"] for b in result["lost"]], [286393])

    # A loss list is whole only when its build read the build before: tonight's or a held one's that didn't
    # (no previous build, or its exact tier didn't come down) can't decide.
    def test_a_build_that_didnt_read_the_build_before_cant_decide(self):
        for today, held in ((carried_json([SALTA], previous_known=False), ()),
                            (carried_json([SALTA]), (carried_json([SALTA], previous_known=False),)),
                            ({k: v for k, v in carried_json([SALTA]).items() if k != "previous_known"}, ())):
            with self.subTest(today=today, held=held):
                status, out, result = self.run_gate(today, held=held)
                self.assertEqual(status, 2, out)
                self.assertIn("UNDECIDED", out)
                self.assertTrue(result["held"])

    def test_nothing_published_passes_and_an_unavailable_baseline_holds(self):
        status, out, result = self.run_gate(carried_json([SALTA], lost=[lost_entry(ARGENTINA)], previous_known=False),
                                            baseline=["--nothing-published"])
        self.assertEqual(status, 0, out)
        self.assertFalse(result["held"])
        status, out, result = self.run_gate(carried_json([SALTA, ARGENTINA]),
                                            baseline=["--unavailable", "latest.json didn't come down"])
        self.assertEqual(status, 2, out)
        self.assertIn("UNDECIDED no baseline to compare with: latest.json didn't come down", out)
        self.assertTrue(result["held"])

    def test_a_carried_json_that_cant_be_read_or_ids_that_arent_hold(self):
        missing = os.path.join(self.tmp.name, "none.json")
        status, out, result = self.run_gate(carried_json([SALTA]), baseline=["--published", missing])
        self.assertEqual(status, 2, out)
        self.assertTrue(result["held"])
        for today, published, accept in [
            ("{not json", carried_json([ARGENTINA]), ""),
            ({"boundaries": "none"}, carried_json([ARGENTINA]), ""),
            (carried_json([ARGENTINA]), {"carried": [], "lost": [], "boundaries": [{"name": "no id"}]}, ""),
            ({"carried": [], "boundaries": []}, None, ""),
            (carried_json([ARGENTINA], lost=[{"id": 1, "name": "no level"}]), None, ""),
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
