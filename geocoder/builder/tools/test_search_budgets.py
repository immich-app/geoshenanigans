import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import search_budgets as sut


class SearchBudgetsTest(unittest.TestCase):
    def test_bad_or_incomplete_measurements_fail_publication(self):
        for bad in [None, [], {}, {"search_bytes": 0}, {"search_bytes": True, "search_scratch": 0},
                    {"search_bytes": 0, "search_scratch": -1}, {"search_bytes": 2**53 + 1, "search_scratch": 0}]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                sut.checked(bad)

    def test_a_stale_or_malformed_budget_table_is_rejected(self):
        for table in [[], {"planet/admin": {"search_bytes": 4, "search_scratch": 8}},
                      {"planet/admin/exact/major/all": {"search_scratch": "8", "search_bytes": 4}}]:
            with self.subTest(table=table), self.assertRaises(ValueError):
                sut.validate(table)

    def test_regional_projection_uses_the_largest_share_and_rounds_up(self):
        unit = sut.REGIONAL_SHARE_OFFSET
        whole = {"place_nodes.bin": 100 * unit, "strings_tags_poi.bin": 200 * unit}
        part = {"place_nodes.bin": 10 * unit, "strings_tags_poi.bin": 71 * unit}
        numerator, denominator = 10001 * 71 * 5, 201 * 4
        self.assertNotEqual(numerator % denominator, 0)
        self.assertEqual(sut.project(10001, whole, part), sut.REGIONAL_FIXED_BYTES + numerator // denominator + 1)
        self.assertGreater(sut.project(10001, whole, part), sut.project(10001, whole, {"place_nodes.bin": 10 * unit}))
        # An empty, 33-byte name dictionary is common to every region, including Cities in Europe.
        with_header = dict(whole, empty=33)
        self.assertEqual(sut.project(10001, with_header, dict(part, empty=33)), sut.project(10001, whole, part))
        self.assertGreater(sut.project(10001, whole, {}), 0)
        with self.assertRaises(ValueError):
            sut.project(10001, {"poi_records.bin": 0}, {"poi_records.bin": 9})

    def test_a_core_reads_the_directory_of_every_loaded_string_tier_when_sizing_sort_runs(self):
        files = {p: {"sha256": p} for p in ("world/search_chains.bin", "full/strings_addr.bin", "world/place_nodes.bin")}
        base = ["world/place_nodes.bin"]
        full = base + ["full/strings_addr.bin"]
        self.assertEqual(sut.identity(base, files), sut.identity(full, files))
        self.assertNotEqual(sut.identity(base + ["world/search_chains.bin"], files),
                            sut.identity(full + ["world/search_chains.bin"], files))

    def test_asian_native_polygon_names_cover_the_english_places_only_build(self):
        # Planet-c, Full/exact/none/en: primary strings and rows alone miss both device measurements.
        inputs = {"strings_core.bin": (33_796_067, 10_417_934), "place_nodes.bin": (49_285_349, 12_794_735),
                  "admin_polygons.bin": (11_208_684, 3_309_170), "admin_own_names.bin": (243_400, 180_416)}
        planet, asia = ({k: sizes[i] for k, sizes in inputs.items() if k in sut.REGIONAL_INPUTS} for i in (0, 1))
        for whole, measured in [(64_056_443, 26_494_556), (98_311_684, 41_128_935)]:
            self.assertGreaterEqual(sut.project(whole, planet, asia), measured)

    def test_portable_core_replaces_only_host_diagnostics(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            core = {"entities": 3, "terms": 5, "postings": 7, "bytes": {"core.ent": 4}, "dataset": {"a": "123"}}
            portable = {"core": core.copy(), "format": 5, "profile": "immich", "poi_max_tier": 3}
            expected = len(json.dumps(portable, indent=2, sort_keys=True).encode()) + 4
            core["sort_runs"] = 567
            (directory / "core.ent").write_bytes(b"data")
            (directory / "search_meta.json").write_text(json.dumps(dict(portable, core=core)))
            self.assertEqual(sut.portable_bytes(directory, ["search_meta.json", "core.ent"]), expected)
            core["bytes"]["core.ent"] = 5
            (directory / "search_meta.json").write_text(json.dumps(dict(portable, core=core)))
            with self.assertRaises(ValueError):
                sut.portable_bytes(directory, ["search_meta.json", "core.ent"])

    def test_measures_each_aggregate_input_once_and_projects_each_available_selection(self):
        from unittest import mock
        axes = {"mode": ["admin", "full"], "region": ["planet", "europe", "copy", "empty"], "quality": ["exact"],
                "poi_tier": ["major"], "names": ["en", "all"]}
        cfg = {"axes": {a: {"values": dict.fromkeys(v, {})} for a, v in axes.items()},
               "components": {"mode.admin": {"files": ["{region}/admin/place_nodes.bin"]},
                              "mode.full": {"files": ["{region}/full/place_nodes.bin", "{region}/full/addr_points.bin"]},
                              "names.all": {"files": ["{region}/all/place_tags.bin"]},
                              "names.en": {"files": ["{region}/en/place_tags.bin"]}},
               "constraints": [], "search_index": {"shipped": []}, "files": {}}
        for region in ("planet", "europe", "copy"):
            for name in ("admin/place_nodes.bin", "full/place_nodes.bin", "full/addr_points.bin", "all/place_tags.bin",
                         "en/place_tags.bin"):
                digest = name if "place_tags" in name else Path(name).name
                cfg["files"][f"{region}/{name}"] = {"size_raw": 20 if region == "europe" else 100,
                                                          "sha256": ("planet" if region == "copy" else region) + digest}
        def fake(out, binary, files):
            self.assertTrue(all(p.startswith("planet/") for p in files))
            return {"search_bytes": 21 if "planet/en/place_tags.bin" in files else 56, "search_scratch": 64}
        with mock.patch.object(sut, "measure", side_effect=fake) as measure:
            got = sut.publish(cfg, ".", "planet", "place-search", 1)
        self.assertEqual(measure.call_count, 2)
        self.assertEqual(len(got), 12)
        self.assertEqual(got["copy/admin/exact/major/en"], got["planet/admin/exact/major/en"])
        for axis in ("admin", "full"):
            self.assertEqual(got[f"planet/{axis}/exact/major/all"]["search_bytes"], 56)
            self.assertEqual(got[f"planet/{axis}/exact/major/en"]["search_bytes"], 21)
            self.assertEqual(got[f"europe/{axis}/exact/major/en"]["search_bytes"], sut.project(
                21, {"place_nodes.bin": 100}, {"place_nodes.bin": 20}))

    def test_measurements_from_the_raw_build_match_only_its_final_content(self):
        from unittest import mock
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            raw = out / "planet" / "place_nodes.bin"
            raw.parent.mkdir()
            raw.write_bytes(b"places")
            axes = {"mode": ["admin"], "quality": ["exact"], "names": ["en"], "poi_tier": ["none"], "region": ["planet"]}
            cfg = {"axes": {k: {"values": dict.fromkeys(v)} for k, v in axes.items()},
                   "components": {"mode.admin": {"files": ["{region}/place_nodes.bin"]}}, "search_index": {"shipped": []}}
            files = sut.aggregate_files(cfg, out, "planet", 1)
            cfg["files"] = files
            budget = {"search_bytes": 200, "search_scratch": 400}
            with mock.patch.object(sut, "measure", return_value=budget) as build:
                measured = sut.measure_aggregate(cfg, out, "planet", "binary", 1)
                table = sut.publish(cfg, out, "planet", None, 1, measured=measured)
                self.assertEqual(build.call_count, 1)
            self.assertEqual(list(table.values()), [budget])
            for bad in ({}, {"obsolete": budget}, {k: {} for k in measured}):
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    sut.publish(cfg, out, "planet", None, 1, measured=bad)
            raw.write_bytes(b"change")
            cfg["files"] = sut.aggregate_files(cfg, out, "planet", 1)
            with self.assertRaises(ValueError):
                sut.publish(cfg, out, "planet", None, 1, measured=measured)

    def test_device_and_foreground_share_the_available_quota(self):
        from search_cpus import partition
        for quota in (1, 4, 8, 9, 36, 64):
            with self.subTest(quota=quota):
                foreground, device = partition(list(range(12, 100)), quota)
                self.assertTrue(device and foreground)
                self.assertEqual(len(set(foreground) | set(device)), quota)
                self.assertGreaterEqual(len(foreground), min(8, quota))
                if quota > 8:
                    self.assertFalse(set(foreground) & set(device))
