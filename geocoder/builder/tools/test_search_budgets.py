import json
import os
import subprocess
import sys
import tempfile
import time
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
            self.assertEqual(sut.portable_bytes(directory, ["search_meta.json", "core.ent"], {"a": "123"}), expected)
            core["bytes"]["core.ent"] = 5
            (directory / "search_meta.json").write_text(json.dumps(dict(portable, core=core)))
            with self.assertRaises(ValueError):
                sut.portable_bytes(directory, ["search_meta.json", "core.ent"], {"a": "123"})

    def test_measures_each_distinct_input_once_and_every_regions_rows_come_from_measurements(self):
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
        built = []

        def fake(out, binary, tasks, slots, ledger, widest=None, **_):
            built.extend(tasks)
            return {t.key: {"search_bytes": (21 if any(p.endswith("/en/place_tags.bin") for p in t.paths) else 56)
                            + (100 if t.paths[0].startswith("europe/") else 0), "search_scratch": 64}
                    for t in tasks}
        with mock.patch.object(sut, "measure_all", side_effect=fake):
            got = sut.publish(cfg, ".", "planet", "place-search", 1)
        # The planet's two and Europe's two; the copy's inputs are the planet's.
        self.assertEqual(len({t.key[0] for t in built}), 4)
        self.assertEqual(len(got), 12)
        self.assertEqual(got["copy/admin/exact/major/en"], got["planet/admin/exact/major/en"])
        for axis in ("admin", "full"):
            self.assertEqual(got[f"planet/{axis}/exact/major/all"]["search_bytes"], 56)
            self.assertEqual(got[f"planet/{axis}/exact/major/en"]["search_bytes"], 21)
            self.assertEqual(got[f"europe/{axis}/exact/major/all"], {"search_bytes": 156, "search_scratch": 64})
            self.assertEqual(got[f"europe/{axis}/exact/major/en"], {"search_bytes": 121, "search_scratch": 64})

    # Long single-threaded cores go first, whatever their region, so that none forms a tail behind short builds.
    def test_one_queue_for_every_region_starts_the_longest_build_first(self):
        from unittest import mock
        axes = {"mode": ["core", "plain"], "region": ["planet", "europe", "antarctica"], "quality": ["exact"],
                "poi_tier": ["major"], "names": ["en"]}
        cfg = {"axes": {a: {"values": dict.fromkeys(v, {})} for a, v in axes.items()},
               "components": {"mode.core": {"files": ["{region}/core/place_nodes.bin", "{region}/core/search_chains.bin"]},
                              "mode.plain": {"files": ["{region}/plain/place_nodes.bin"]}},
               "constraints": [], "search_index": {"shipped": []}, "files": {}}
        # Place rows a core and a format 3 build read: a core takes CORE_COST_FACTOR times as long per byte.
        for region, core, plain in (("planet", 1000, 1000), ("europe", 500, 900), ("antarctica", 10, 5)):
            cfg["files"][f"{region}/core/place_nodes.bin"] = {"size_raw": core, "sha256": region + "core"}
            cfg["files"][f"{region}/core/search_chains.bin"] = {"size_raw": 1, "sha256": region + "chains"}
            cfg["files"][f"{region}/plain/place_nodes.bin"] = {"size_raw": plain, "sha256": region + "plain"}
        queued = []

        def fake(out, binary, tasks, slots, ledger, widest=None, **_):
            queued.extend(t.label.split(" ")[0] for t in tasks)
            return {t.key: {"search_bytes": 1, "search_scratch": 1} for t in tasks}
        with mock.patch.object(sut, "measure_all", side_effect=fake):
            sut.measure_catalog(cfg, ".", "planet", "place-search", 1)
        self.assertEqual(sut.CORE_COST_FACTOR, 3)
        self.assertEqual(queued, ["planet/core/exact/major/en", "europe/core/exact/major/en",
                                  "planet/plain/exact/major/en", "planet/plain/exact/major/en",
                                  "europe/plain/exact/major/en", "europe/plain/exact/major/en",
                                  "antarctica/core/exact/major/en",
                                  "antarctica/plain/exact/major/en", "antarctica/plain/exact/major/en"])

    def test_regional_measurements_leave_the_planet_rows_as_they_were(self):
        axes = {"mode": ["admin", "full"], "region": ["planet", "europe"], "quality": ["exact"], "poi_tier": ["major"],
                "names": ["en"]}
        cfg = {"axes": {a: {"values": dict.fromkeys(v, {})} for a, v in axes.items()},
               "components": {f"mode.{m}": {"files": [f"{{region}}/{m}/place_nodes.bin"]} for m in axes["mode"]},
               "constraints": [], "search_index": {"shipped": []},
               "files": {f"{r}/{m}/place_nodes.bin": {"size_raw": 100 if r == "planet" else 30, "sha256": r + m}
                         for r in axes["region"] for m in axes["mode"]}}

        def sig(region, mode):
            return sut.signature([f"{region}/{mode}/place_nodes.bin"], cfg["files"])
        planet = {sig("planet", "admin"): {"search_bytes": 7 << 20, "search_scratch": 9 << 20},
                  sig("planet", "full"): {"search_bytes": 11 << 20, "search_scratch": 13 << 20}}
        europe = {sig("europe", m): {"search_bytes": 2, "search_scratch": 3} for m in axes["mode"]}
        before = sut.publish(cfg, ".", "planet", None, 1, measured=planet)
        after = sut.publish(cfg, ".", "planet", None, 1, measured={**planet, **europe})
        rows = {f"planet/{m}/exact/major/en": planet[sig("planet", m)] for m in axes["mode"]}
        self.assertEqual({k: v for k, v in before.items() if k.startswith("planet/")}, rows)
        self.assertEqual({k: v for k, v in after.items() if k.startswith("planet/")}, rows)
        self.assertEqual({k: v for k, v in after.items() if k.startswith("europe/")},
                         {f"europe/{m}/exact/major/en": {"search_bytes": 2, "search_scratch": 3} for m in axes["mode"]})

    def test_format_3_scratch_covers_the_least_sort_budget_a_device_picks(self):
        from unittest import mock
        axes = {"mode": ["core", "plain"], "region": ["planet"], "quality": ["exact"], "poi_tier": ["major"],
                "names": ["en"]}
        cfg = {"axes": {a: {"values": dict.fromkeys(v, {})} for a, v in axes.items()},
               "components": {"mode.core": {"files": ["{region}/core/place_nodes.bin", "{region}/core/search_chains.bin"]},
                              "mode.plain": {"files": ["{region}/plain/place_nodes.bin"]}},
               "constraints": [], "search_index": {"shipped": []},
               "files": {f"planet/{m}/{n}": {"size_raw": 100, "sha256": m + n}
                         for m, n in [("core", "place_nodes.bin"), ("core", "search_chains.bin"),
                                      ("plain", "place_nodes.bin")]}}
        caps = {}

        def fake(out, binary, tasks, slots, ledger, widest=None, **_):
            for t in tasks:
                caps.setdefault(t.label.split(" ")[0], []).append(t.memory_cap)
            return {t.key: {"search_bytes": 10, "search_scratch": 150 if t.memory_cap else 100} for t in tasks}
        with mock.patch.object(sut, "measure_all", side_effect=fake):
            got = sut.publish(cfg, ".", "planet", "place-search", 1)
        self.assertEqual(caps, {"planet/core/exact/major/en": [None],
                                "planet/plain/exact/major/en": [None, sut.LEAN_DEVICE_CAP_BYTES]})
        self.assertEqual(got["planet/plain/exact/major/en"], {"search_bytes": 10, "search_scratch": 150})
        self.assertEqual(got["planet/core/exact/major/en"], {"search_bytes": 10, "search_scratch": 100})

    def test_measurements_from_the_raw_build_match_only_its_final_content(self):
        from unittest import mock
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            raw, regional = out / "planet" / "place_nodes.bin", out / "europe" / "place_nodes.bin"
            for path, data in ((raw, b"places"), (regional, b"lieux")):
                path.parent.mkdir()
                path.write_bytes(data)
            axes = {"mode": ["admin"], "quality": ["exact"], "names": ["en"], "poi_tier": ["none"],
                    "region": ["planet", "europe"]}
            cfg = {"axes": {k: {"values": dict.fromkeys(v)} for k, v in axes.items()},
                   "components": {"mode.admin": {"files": ["{region}/place_nodes.bin"]}}, "search_index": {"shipped": []}}
            files = sut.search_files(cfg, out, 1)
            self.assertEqual(sorted(files), ["europe/place_nodes.bin", "planet/place_nodes.bin"])
            cfg["files"] = files
            budget = {"search_bytes": 200, "search_scratch": 400}
            with mock.patch.object(sut, "measure_all", side_effect=lambda o, b, tasks, *_, **__: {
                    t.key: budget for t in tasks}) as build:
                measured = sut.measure_catalog(cfg, out, "planet", "binary", 1)
                table = sut.publish(cfg, out, "planet", None, 1, measured=measured)
                self.assertEqual(build.call_count, 1)
            self.assertEqual(table, {"planet/admin/exact/none/en": budget, "europe/admin/exact/none/en": budget})
            for bad in ({}, {"obsolete": budget}, {k: {} for k in measured}, dict(measured, obsolete=budget)):
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    sut.publish(cfg, out, "planet", None, 1, measured=bad)
            # A regional input whose content changed since its measurement keeps the projection.
            regional.write_bytes(b"orte")
            cfg["files"] = sut.search_files(cfg, out, 1)
            projected = sut.publish(cfg, out, "planet", None, 1, measured={
                k: v for k, v in measured.items() if k in {sut.signature(["planet/place_nodes.bin"], cfg["files"])}})
            self.assertEqual(projected["europe/admin/exact/none/en"], {
                f: sut.project(budget[f], {"place_nodes.bin": len(b"places")}, {"place_nodes.bin": len(b"orte")})
                for f in sut.FIELDS})
            raw.write_bytes(b"change")
            cfg["files"] = sut.search_files(cfg, out, 1)
            with self.assertRaises(ValueError):
                sut.publish(cfg, out, "planet", None, 1, measured=measured)


FAKE_PLACE_SEARCH = """#!/bin/sh
# measure-device DATASET INDEX [--memory-cap BYTES]: the content of the dataset's one file names the behaviour. A
# "wide" one spills 200 runs of a 64 fan-in at a 32 MiB cap and peaks at a 48 MiB one.
name=$(ls "$2")
what=$(cat "$2/$name")
echo "start $$ $name $(date +%s.%N) ${5:-none}" >> "$FAKE_LOG"
echo "group $$ $(ps -o pgid= -p $$ | tr -d ' ')" >> "$FAKE_LOG"
echo "policy $$ $(chrt -p $$ | head -1 | awk '{print $NF}')" >> "$FAKE_LOG"
echo "oom $$ $(cat /proc/$$/oom_score_adj)" >> "$FAKE_LOG"
case "$what" in
  stall*) exec sleep 60 ;;
  fail*) exit 1 ;;
esac
sleep "${FAKE_DELAY:-0}"
runs=30 scratch=2
case "$what:${5:-}" in
  wide*:33554432) runs=200 ;;
  wide*:50331648) scratch=9 ;;
esac
echo "sort places: $runs runs (fan-in 64), 1 passes, 0 bytes rewritten" >&2
echo "end $$ $name $(date +%s.%N)" >> "$FAKE_LOG"
echo "{\\"search_bytes\\": 1, \\"search_scratch\\": $scratch}"
"""

# A CPU of this process's busy for SECONDS seconds at its priority.
CPU_HOG = """import os, sys, time
os.sched_setaffinity(0, {int(sys.argv[1])})
end = time.monotonic() + float(sys.argv[2])
while time.monotonic() < end:
    pass
"""
# measure-device as a device build at idle priority on CPU {cpu}: it ends after {seconds}s of CPU time.
STARVED_PLACE_SEARCH = """#!{python}
import os, time
os.sched_setaffinity(0, {{{cpu}}})
os.sched_setscheduler(0, os.SCHED_IDLE, os.sched_param(0))
while time.process_time() < {seconds}:
    pass
print('{{"search_bytes": 1, "search_scratch": 2}}')
"""


class DeviceRunnerTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(__import__("shutil").rmtree, self.root)
        self.binary = self.root / "place-search"
        self.binary.write_text(FAKE_PLACE_SEARCH)
        self.binary.chmod(0o755)
        self.log = self.root / "log"
        self.log.touch()

    def catalog(self, names, regions=("planet",), contents=None):
        """A mode per name, in each region; a mode's file holds its name, or contents[(region, name)]: what its fake
        build does."""
        out = self.root / "out"
        axes = {"mode": names, "quality": ["exact"], "poi_tier": ["none"], "names": ["en"], "region": list(regions)}
        cfg = {"axes": {a: {"values": dict.fromkeys(v, {})} for a, v in axes.items()},
               "components": {f"mode.{n}": {"files": [f"{{region}}/{n}/{n}.bin"]} for n in names},
               "constraints": [], "search_index": {"shipped": []}, "files": {}}
        for region in regions:
            for n in names:
                data = (contents or {}).get((region, n), n)
                path = out / region / n / f"{n}.bin"
                path.parent.mkdir(parents=True)
                path.write_bytes(data.encode())
                cfg["files"][f"{region}/{n}/{n}.bin"] = {"size_raw": len(data), "sha256": f"{region}/{n}/{data}"}
        return cfg, out

    def lines(self, kind):
        return [line.split() for line in self.log.read_text().splitlines() if line.startswith(kind)]

    def publish(self, names, jobs, seconds=60, delay="0", **measure):
        """Publishes in a thread; the exception it raised, None, or the thread if it is still running after `seconds`."""
        import threading
        from unittest import mock
        cfg, out = self.catalog(names)
        outcome = []

        def run():
            try:
                sut.measure_catalog(cfg, out, "planet", str(self.binary), jobs, **measure)
                outcome.append(None)
            except Exception as error:
                outcome.append(error)
        with mock.patch.dict(os.environ, FAKE_LOG=str(self.log), FAKE_DELAY=delay):
            thread = threading.Thread(target=run, daemon=True)
            thread.start()
            thread.join(seconds)
        return outcome[0] if outcome else thread

    def test_a_stalled_build_is_killed_at_its_deadline_and_fails_publication_by_name(self):
        from unittest import mock
        with mock.patch.object(sut, "deadline_seconds", create=True, return_value=0.5):
            start = time.monotonic()
            error = self.publish(["stall", "ok1"], jobs=1, seconds=20)
        self.assertIsInstance(error, ValueError)
        self.assertLess(time.monotonic() - start, 15)
        self.assertIn("planet/stall/exact/none/en", str(error))
        self.assertIn("killed", str(error))
        (_, pid, name, _, _), = self.lines("start")
        self.assertEqual(name, "stall.bin")
        self.assertFalse(os.path.exists(f"/proc/{pid}"))

    # The builds run at idle priority while the night's other work holds the CPUs: the time a build spends waiting
    # for a CPU never counts toward its deadline.
    def test_a_build_that_waits_for_a_cpu_past_its_deadline_is_not_killed(self):
        from unittest import mock
        cpu = min(os.sched_getaffinity(0))
        hog = subprocess.Popen([sys.executable, "-c", CPU_HOG, str(cpu), "4"])
        self.addCleanup(hog.wait)
        self.addCleanup(hog.kill)
        self.binary.write_text(STARVED_PLACE_SEARCH.format(python=sys.executable, cpu=cpu, seconds=0.5))
        start = time.monotonic()
        with mock.patch.object(sut, "deadline_seconds", return_value=1.5):
            self.assertIsNone(self.publish(["starved"], jobs=1, seconds=60))
        self.assertGreater(time.monotonic() - start, 1.5)

    # The builds take only the CPU time the night's other work leaves, as does the hashing of their inputs, but the
    # process that schedules them takes the scratch ledger's lock, which the patch scheduler waits for: it keeps its
    # priority, or the patches would wait on a process the CPUs serve last.
    def test_builds_and_hashing_run_at_idle_priority_and_their_scheduler_does_not(self):
        from unittest import mock
        cfg, out = self.catalog(["ok1", "ok2"])
        hashed = []

        def sha256(path):
            hashed.append(os.sched_getscheduler(0))
            return path.name
        with mock.patch.object(sut, "sha256", side_effect=sha256):
            files = sut.search_files(cfg, out, 2)
        self.assertEqual(sorted(files), ["planet/ok1/ok1.bin", "planet/ok2/ok2.bin"])
        self.assertEqual(hashed, [os.SCHED_IDLE, os.SCHED_IDLE])
        self.assertEqual(os.sched_getscheduler(0), os.SCHED_OTHER)

        with mock.patch.dict(os.environ, FAKE_LOG=str(self.log)):
            sut.measure_catalog(cfg, out, "planet", str(self.binary), 2)
        self.assertEqual([line[2] for line in self.lines("policy")], ["SCHED_IDLE"] * 4)
        self.assertEqual(os.sched_getscheduler(0), os.SCHED_OTHER)

    # Should memory run out, a build whose memory ran away is the process the kernel ends, not a patch job beside it:
    # the build then fails as any other (a regional one keeps the projection). Its scheduler stays as it was.
    def test_a_build_is_the_first_process_the_kernel_ends_should_memory_run_out(self):
        own = Path("/proc/self/oom_score_adj").read_text()
        self.assertIsNone(self.publish(["ok1"], jobs=2))
        self.assertEqual([line[2] for line in self.lines("oom")], [str(sut.OOM_SCORE_ADJ_MAX)] * 2)
        self.assertEqual(Path("/proc/self/oom_score_adj").read_text(), own)

    # place_search_indexes.sh ends the measurements' process group once search_budgets.py ends, whatever ended it:
    # a build must be in it.
    def test_builds_stay_in_the_publishers_process_group(self):
        self.assertIsNone(self.publish(["ok1"], jobs=2))
        for _, pid, group in self.lines("group"):
            self.assertEqual(int(group), os.getpgid(0), pid)

    def test_a_failed_build_leaves_the_queued_builds_unstarted(self):
        error = self.publish(["fail", "ok1", "ok2"], jobs=1, seconds=30, delay="1")
        self.assertIsInstance(error, ValueError)
        self.assertIn("planet/fail/exact/none/en", str(error))
        self.assertEqual([line[2] for line in self.lines("start")], ["fail.bin"])

    def test_a_failed_build_kills_and_reaps_the_running_ones(self):
        start = time.monotonic()
        # The two builds of "stall" (with no memory cap and the lean one) run beside the first of "fail".
        error = self.publish(["stall", "fail", "ok1"], jobs=3, seconds=30)
        self.assertIsInstance(error, ValueError)
        self.assertLess(time.monotonic() - start, 15)
        self.assertIn("planet/fail/exact/none/en", str(error))
        started = self.lines("start")
        self.assertEqual(sorted(line[2] for line in started), ["fail.bin", "stall.bin", "stall.bin"])
        for _, pid, *_ in started:
            self.assertFalse(os.path.exists(f"/proc/{pid}"))

    # A region never withholds the catalog: a selection whose build fails takes the projection from the planet's
    # figure, in its rows alone, and the other builds run on. Only the planet's own builds have no fallback.
    def test_a_failed_regional_build_falls_back_to_the_projection_for_its_row_alone(self):
        import contextlib
        import io
        from unittest import mock
        cfg, out = self.catalog(["ok1", "ok2"], regions=("planet", "europe"), contents={("europe", "ok2"): "fail"})
        printed = io.StringIO()
        with mock.patch.dict(os.environ, FAKE_LOG=str(self.log), FAKE_DELAY="0"), contextlib.redirect_stdout(printed):
            table = sut.publish(cfg, out, "planet", str(self.binary), 1)
        measured = {"search_bytes": 1, "search_scratch": 2}
        projected = {field: sut.project(measured[field], {}, {}) for field in sut.FIELDS}
        self.assertNotEqual(projected, measured)
        self.assertEqual(table, {"planet/ok1/exact/none/en": measured, "planet/ok2/exact/none/en": measured,
                                 "europe/ok1/exact/none/en": measured, "europe/ok2/exact/none/en": projected})
        self.assertEqual(len(self.lines("start")), 8)
        self.assertRegex(printed.getvalue(), r"Could not measure device search for europe/ok2/exact/none/en")
        # The build's failure names one region of those that share its selection; the publication names each row.
        self.assertRegex(printed.getvalue(), r"(?m)^europe/ok2/exact/none/en: no device measurement; its figures are a "
                                             r"projection from planet's$")
        self.assertRegex(printed.getvalue(), r"(?m)^Published 4 device search budgets, 1 of them projected, in ")
        self.assertNotRegex(printed.getvalue(), r"europe/ok1/exact/none/en: .*project")

    # While compression runs, the builds take a quarter of the budget's CPUs; once only they are left (compress_index.py
    # writes --wide-after's file), one per CPU.
    def test_builds_widen_to_one_per_cpu_once_compression_has_ended(self):
        import threading
        marker = self.root / "device-budgets.waiting"
        slots = sut.device_slots(8, str(marker))
        self.assertEqual(slots(), 2)
        timer = threading.Timer(1.2, marker.touch)
        start = time.time()
        timer.start()
        self.addCleanup(timer.cancel)
        self.assertIsNone(self.publish(["ok1", "ok2", "ok3", "ok4", "ok5"], jobs=slots, delay="0.5"))
        self.assertEqual(slots(), 8)
        ended = {pid: float(at) for _, pid, _, at in self.lines("end")}
        spans = [(float(at), ended[pid]) for _, pid, _, at, _ in self.lines("start")]

        def most_at_once(after, before):
            return max(sum(a <= t < b for a, b in spans) for t, _ in spans if after <= t < before)
        self.assertLessEqual(most_at_once(start, start + 1.2), 2)
        self.assertGreater(most_at_once(start + 1.2, float("inf")), 2)

    def test_builds_whose_scratch_does_not_fit_together_run_one_after_the_other(self):
        from scratch_ledger import Ledger
        previous = {f"planet/{n}/exact/none/en": {"search_bytes": 4 << 20, "search_scratch": 0} for n in ("ok1", "ok2")}
        need = sut.previous_need_kib(previous, "planet/ok1/exact/none/en")
        self.assertEqual(need, 5 << 10)
        ledger = Ledger(None, "device", str(self.root), free=lambda _: 2 * need - 1)
        self.assertIsNone(self.publish(["ok1", "ok2"], jobs=2, delay="0.3", ledger=ledger, previous=previous))
        starts, ends = self.lines("start"), self.lines("end")
        self.assertEqual(len(starts), 4)
        for started, ended in zip(starts[1:], ends):
            self.assertGreaterEqual(float(started[3]), float(ended[3]))
        self.assertEqual(ledger.held_kib, 0)

    def test_a_build_waits_for_the_patch_jobs_claim_and_fails_by_name_without_room(self):
        from scratch_ledger import Ledger
        claims = self.root / "claims"
        claims.mkdir()
        patches = claims / "patches.claim"
        patches.write_text(f"{os.getpid()} {1 << 20}\n")
        ledger = Ledger(str(claims), "device", str(self.root), free=lambda _: sut.DEVICE_BUILD_BOUND_KIB + (1 << 20) - 1)
        import threading
        timer = threading.Timer(1.0, patches.unlink)
        timer.start()
        self.addCleanup(timer.cancel)
        start = time.time()
        self.assertIsNone(self.publish(["ok1"], jobs=1, ledger=ledger))
        self.assertGreaterEqual(min(float(line[3]) for line in self.lines("start")), start + 1.0)
        self.assertFalse((claims / "device.claim").exists() and (claims / "device.claim").read_text().split()[1] != "0")

        tight = Ledger(str(claims), "device", str(self.root), free=lambda _: sut.DEVICE_BUILD_BOUND_KIB - 1)
        error = self.publish(["ok2"], jobs=1, seconds=10, ledger=tight)
        self.assertIsInstance(error, ValueError)
        self.assertIn("planet/ok2/exact/none/en", str(error))
        self.assertEqual(len(self.lines("start")), 2)

    # Compression waits a fixed time for the measurements once it has ended, then writes the catalog without any:
    # however many regional builds hang, they stop a while after it ended, running or queued, and keep the projection.
    # The planet's builds run on past that.
    def test_regional_builds_out_of_time_after_compression_keep_the_projection(self):
        import contextlib
        import io
        import re
        import threading
        from unittest import mock
        marker = self.root / "device-budgets.waiting"
        out_of_time = sut.regional_deadline(str(marker), 1.0)
        self.assertFalse(out_of_time())
        marker.touch()
        self.assertFalse(out_of_time())
        long_ago = time.time() - 2
        os.utime(marker, (long_ago, long_ago))
        self.assertTrue(out_of_time())

        cfg, out = self.catalog(["ok1", "ok2"], regions=("planet", "europe"),
                                contents={("europe", "ok1"): "stall", ("europe", "ok2"): "stall"})
        marker.touch()
        printed = io.StringIO()
        outcome = []

        def run():
            # The planet's four builds and Europe's first two start at once; the two left wait in the queue.
            outcome.append(sut.measure_catalog(cfg, out, "planet", str(self.binary), 6, out_of_time=out_of_time))
        start = time.monotonic()
        with mock.patch.dict(os.environ, FAKE_LOG=str(self.log), FAKE_DELAY="2"), contextlib.redirect_stdout(printed):
            thread = threading.Thread(target=run, daemon=True)
            thread.start()
            thread.join(30)
        self.assertEqual(len(outcome), 1, "still running")
        self.assertLess(time.monotonic() - start, 15)
        measured, = outcome
        self.assertEqual(set(measured), {sut.signature([f"planet/{n}/{n}.bin"], cfg["files"]) for n in ("ok1", "ok2")})
        started = self.lines("start")
        self.assertEqual(sorted(line[2] for line in started), ["ok1.bin"] * 4 + ["ok2.bin"] * 2)
        for _, pid, *_ in started:
            self.assertFalse(os.path.exists(f"/proc/{pid}"))
        log = printed.getvalue()
        self.assertEqual(len(re.findall(r"(?m)^Could not measure device search for europe/ok1/exact/none/en.*: out of "
                                        r"time, killed; its rows keep the projection$", log)), 2, log)
        self.assertEqual(len(re.findall(r"(?m)^Could not measure device search for europe/ok2/exact/none/en.*: out of "
                                        r"time, not started; its rows keep the projection$", log)), 2, log)
        table = sut.publish(cfg, out, "planet", None, 1, measured=measured)
        built = {"search_bytes": 1, "search_scratch": 2}
        projected = {f: sut.project(built[f], {}, {}) for f in sut.FIELDS}
        self.assertEqual(table, {"planet/ok1/exact/none/en": built, "planet/ok2/exact/none/en": built,
                                 "europe/ok1/exact/none/en": projected, "europe/ok2/exact/none/en": projected})

    # A regional build that cannot start (no room for its links on a full volume, no process under a pids limit)
    # keeps the projection and releases its claim; a planet build that cannot start still fails the run.
    def test_a_regional_build_that_cannot_start_keeps_the_projection(self):
        import contextlib
        import errno
        import io
        from unittest import mock
        from scratch_ledger import Ledger
        cfg, out = self.catalog(["ok1"], regions=("planet", "europe"))
        link_set = sut.indexes.link_set

        def full_for(region):
            def links(out, paths, optional, set_dir):
                if paths[0].startswith(f"{region}/"):
                    raise OSError(errno.ENOSPC, "No space left on device")
                return link_set(out, paths, optional, set_dir)
            return links
        ledger = Ledger(None, "device", str(self.root), free=lambda _: 1 << 40)
        printed = io.StringIO()
        with mock.patch.dict(os.environ, FAKE_LOG=str(self.log), FAKE_DELAY="0"), contextlib.redirect_stdout(printed), \
                mock.patch.object(sut.indexes, "link_set", side_effect=full_for("europe")):
            measured = sut.measure_catalog(cfg, out, "planet", str(self.binary), 1, ledger=ledger)
        self.assertEqual(set(measured), {sut.signature(["planet/ok1/ok1.bin"], cfg["files"])})
        self.assertEqual(len(self.lines("start")), 2)
        self.assertRegex(printed.getvalue(), r"Could not measure device search for europe/ok1/exact/none/en: .*No space "
                                             r"left on device; its rows keep the projection")
        self.assertEqual(ledger.held_kib, 0)
        with mock.patch.dict(os.environ, FAKE_LOG=str(self.log), FAKE_DELAY="0"), contextlib.redirect_stdout(printed), \
                mock.patch.object(sut.indexes, "link_set", side_effect=full_for("planet")), self.assertRaises(OSError):
            sut.measure_catalog(cfg, out, "planet", str(self.binary), 1, ledger=ledger)
        self.assertEqual(ledger.held_kib, 0)

    # A regional selection whose scratch the volume can never hold keeps the projection; the planet's builds run.
    def test_a_regional_build_with_no_room_for_its_scratch_keeps_the_projection(self):
        import contextlib
        import io
        from unittest import mock
        from scratch_ledger import Ledger
        cfg, out = self.catalog(["ok1"], regions=("planet", "europe"))
        # Europe has no previous figure: it is admitted at the planet bound, more than the volume has free.
        previous = {"planet/ok1/exact/none/en": {"search_bytes": 4 << 20, "search_scratch": 0}}
        free = sut.DEVICE_BUILD_BOUND_KIB - 1
        self.assertLess(sut.previous_need_kib(previous, "planet/ok1/exact/none/en"), free)
        ledger = Ledger(None, "device", str(self.root), free=lambda _: free)
        printed = io.StringIO()
        with mock.patch.dict(os.environ, FAKE_LOG=str(self.log), FAKE_DELAY="0"), contextlib.redirect_stdout(printed):
            measured = sut.measure_catalog(cfg, out, "planet", str(self.binary), 1, ledger=ledger, previous=previous)
            table = sut.publish(cfg, out, "planet", None, 1, measured=measured)
        built = {"search_bytes": 1, "search_scratch": 2}
        self.assertEqual(table, {"planet/ok1/exact/none/en": built,
                                 "europe/ok1/exact/none/en": {f: sut.project(built[f], {}, {}) for f in sut.FIELDS}})
        self.assertEqual([line[2] for line in self.lines("start")], ["ok1.bin", "ok1.bin"])
        self.assertRegex(printed.getvalue(), r"europe/ok1/exact/none/en: it needs \d+ KiB of scratch, more than the "
                                             r"volume has free.*; its rows keep the projection")
        self.assertEqual(ledger.held_kib, 0)

    def test_runs_past_twice_the_fan_in_at_the_least_budget_measure_every_budget(self):
        from unittest import mock
        cfg, out = self.catalog(["wide", "narrow"])
        with mock.patch.dict(os.environ, FAKE_LOG=str(self.log), FAKE_DELAY="0"):
            got = sut.measure_catalog(cfg, out, "planet", str(self.binary), 4)
        caps = sorted((line[2], line[4]) for line in self.lines("start"))
        lean = str(sut.LEAN_DEVICE_CAP_BYTES)
        self.assertEqual([cap for name, cap in caps if name == "narrow.bin"], [lean, "none"])
        self.assertEqual(sorted(cap for name, cap in caps if name == "wide.bin"),
                         sorted([lean, "none"] + [str(c) for c in sut.INTERMEDIATE_DEVICE_CAPS]))
        scratch = {sut.signature([f"planet/{n}/{n}.bin"], cfg["files"]): s for n, s in (("wide", 9), ("narrow", 2))}
        self.assertEqual({k: v["search_scratch"] for k, v in got.items()}, scratch)

    def test_a_dead_holders_claim_leaves_its_room_free(self):
        from scratch_ledger import Admission, Ledger
        claims = self.root / "claims"
        claims.mkdir()
        dead = subprocess.Popen(["true"])
        dead.wait()
        (claims / "patches.claim").write_text(f"{dead.pid} 100\n")
        ledger = Ledger(str(claims), "device", str(self.root), free=lambda _: 100)
        self.assertIs(ledger.claim(100), Admission.FITS)


# What Europe's shipped core was built from: its current inputs.
SHIPPED_DATASET = {"place_nodes.bin": "europeplace_nodes.bin", "search_chains.bin": "europesearch_chains.bin"}


class RegionalEstimateTest(unittest.TestCase):
    def test_hidden_place_rows_count_toward_a_regions_share(self):
        files = {f"{r}/full/{n}": {"size_raw": size, "sha256": r + n}
                 for r, n, size in [("planet", "place_nodes.bin", 100 << 20), ("planet", "place_hidden.bin", 100 << 20),
                                    ("europe", "place_nodes.bin", 10 << 20), ("europe", "place_hidden.bin", 90 << 20)]}
        planet = sut.weights([p for p in files if p.startswith("planet/")], files)
        europe = sut.weights([p for p in files if p.startswith("europe/")], files)
        self.assertGreater(sut.project(1 << 30, planet, europe),
                           sut.project(1 << 30, {"place_nodes.bin": 100 << 20}, {"place_nodes.bin": 10 << 20}))

    def shipped(self, out, dataset):
        """Planet and Europe full/exact/all/all, each a core, and Europe's shipped core in `out` (8 payload bytes),
        built from `dataset`: the catalog, and the planet's and Europe's inputs."""
        axes = {"mode": ["full"], "quality": ["exact"], "poi_tier": ["all"], "names": ["all"],
                "region": ["planet", "europe"]}
        cfg = {"axes": {a: {"values": dict.fromkeys(v, {})} for a, v in axes.items()},
               "components": {"mode.full": {"files": ["{region}/full/place_nodes.bin", "{region}/full/search_chains.bin"]}},
               "constraints": [],
               "search_index": {"dir": "{region}/search/{mode}", "files": ["core.ent", "search_meta.json"],
                                "shipped": [{"mode": "full", "quality": "exact", "poi_tier": "all", "names": "all"}]},
               "files": {}}
        for region, size in (("planet", 1000), ("europe", 100)):
            for name in ("place_nodes.bin", "search_chains.bin"):
                cfg["files"][f"{region}/full/{name}"] = {"size_raw": size, "sha256": region + name}
        core = out / "europe" / "search" / "full"
        core.mkdir(parents=True, exist_ok=True)
        (core / "core.ent").write_bytes(b"entities")
        for path in ("europe/search/full/core.ent", "europe/search/full/search_meta.json"):
            cfg["files"][path] = {"size_raw": 1, "sha256": path}
        meta = {"core": {"entities": 1, "terms": 1, "postings": 1, "bytes": {"core.ent": 8}, "dataset": dataset},
                "format": 14}
        (core / "search_meta.json").write_text(json.dumps(meta))
        return cfg, *([f"{region}/full/{name}" for name in ("place_nodes.bin", "search_chains.bin")]
                      for region in ("planet", "europe"))

    def test_a_shipped_core_built_from_other_files_keeps_the_projection(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)

            def published(dataset):
                cfg, planet, _ = self.shipped(out, dataset)
                measured = {sut.signature(planet, cfg["files"]): {"search_bytes": 1 << 20, "search_scratch": 1 << 21}}
                return sut.publish(cfg, out, "planet", None, 1, measured=measured)["europe/full/exact/all/all"]["search_bytes"]
            self.assertLess(published(SHIPPED_DATASET), 1 << 10)
            projected = sut.project(1 << 20, {"place_nodes.bin": 1000}, {"place_nodes.bin": 100})
            self.assertEqual(published(dict(SHIPPED_DATASET, **{"place_nodes.bin": "yesterday"})), projected)

    # Its installed bytes stay exact, whatever the device build of its inputs gave; its scratch is the build's.
    def test_a_shipped_regional_core_keeps_its_exact_bytes_and_takes_the_measured_scratch(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            cfg, planet, europe = self.shipped(out, SHIPPED_DATASET)
            measured = {sut.signature(planet, cfg["files"]): {"search_bytes": 1 << 20, "search_scratch": 1 << 21}}
            alone = sut.publish(cfg, out, "planet", None, 1, measured=measured)["europe/full/exact/all/all"]
            measured[sut.signature(europe, cfg["files"])] = {"search_bytes": 3 << 20, "search_scratch": 5 << 20}
            got = sut.publish(cfg, out, "planet", None, 1, measured=measured)["europe/full/exact/all/all"]
            self.assertLess(alone["search_bytes"], 1 << 10)
            self.assertEqual(got, {"search_bytes": alone["search_bytes"], "search_scratch": 5 << 20})
