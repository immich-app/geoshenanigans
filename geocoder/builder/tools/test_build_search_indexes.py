#!/usr/bin/env python3
"""Tests for build_search_indexes.py. Run: python3 -m unittest discover -s geocoder/builder/tools"""
import contextlib
import io
import itertools
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import build_search_indexes as sut  # noqa: E402
from test_cpu_budget import fake_cpus  # noqa: E402

TEMPLATE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "configurations.template.json")
PORTAL = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "test-portal")
SERVER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "server")
SEARCH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "search")
# The files a dir's admin geometry is read from (server/src/admin_geometry.rs, ADMIN_GEOMETRY_FILES).
ADMIN_GEOMETRY = ["admin_polygons.bin", "admin_ring_index.bin", "admin_rings.bin", "arc_index.bin", "arc_vertices.bin"]

# Stands in for place-search: `build <set> <out> ...` records its arguments and what the set dir
# held (name -> link target) and writes the index files, then fails for a set path containing
# $FAIL_SET, hangs for one containing $HANG_SET, and for one containing $KILL_SET kills the
# build_search_indexes.py that runs it (SIGTERM, half a second in). For a set path containing
# $LATE_SET it first waits for that build_search_indexes.py to end, and a second more.
FAKE = """#!{python}
import json, os, sys
supervisor = os.getppid()
_, cmd, set_dir, out, *rest = sys.argv
if os.environ.get("LATE_SET") and os.environ["LATE_SET"] in set_dir:
    import time
    while os.getppid() == supervisor:
        time.sleep(0.05)
    time.sleep(1)
os.makedirs(out)
held = {{n: os.readlink(os.path.join(set_dir, n)) for n in os.listdir(set_dir)}}
with open(os.path.join(out, "call.json"), "w") as f:
    json.dump({{"cmd": cmd, "rest": rest, "held": held}}, f)
for name in {files}:
    open(os.path.join(out, name), "w").close()
if os.environ.get("FAIL_SET") and os.environ["FAIL_SET"] in set_dir:
    sys.exit(3)
if os.environ.get("HANG_SET") and os.environ["HANG_SET"] in set_dir:
    import time
    time.sleep(600)
if os.environ.get("KILL_SET") and os.environ["KILL_SET"] in set_dir and supervisor > 1:
    import signal, time
    time.sleep(0.5)
    try:
        os.kill(supervisor, signal.SIGTERM)
    except ProcessLookupError:
        pass
"""
JOB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "place_search_indexes.sh")


class BuildSearchIndexesTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.out = os.path.join(self.tmp.name, "output")
        with open(TEMPLATE) as f:
            self.cfg = json.load(f)
        self.binary = os.path.join(self.tmp.name, "place-search")
        with open(self.binary, "w") as f:
            f.write(FAKE.format(python=sys.executable,
                                files=self.cfg["search_index"]["files"] + self.cfg["search_index"]["full"]["files"]
                                + [sut.FULL_HASH_CACHE]))
        os.chmod(self.binary, 0o755)

    def test_each_search_file_has_one_destination_in_every_selection(self):
        for sel in selections(self.cfg):
            paths, _ = sut.resolve(self.cfg, sel)
            names = [os.path.basename(path) for path in paths]
            self.assertEqual(len(names), len(set(names)), sel)
            for kind in ("place", "admin", "poi"):
                included = kind != "poi" or sel["poi_tier"] != "none"
                self.assertEqual(f"{kind}_tags.bin" in names, included, sel)
                # Only the immich-profile core and the full index read importance, and a dir ships it where a
                # selection of either reads the dir: every mode's but admin-minimal's, poi/all and poi/everything.
                read = sel["mode"] != "admin-minimal" if kind != "poi" else sel["poi_tier"] in ("all", "everything")
                self.assertEqual(f"{kind}_imp.bin" in names, read, sel)
            self.assertIn("strings_tags_core.bin", names)
            self.assertEqual("strings_tags_poi.bin" in names, sel["poi_tier"] != "none", sel)

    def test_switching_names_changes_only_the_tag_files(self):
        # Each selection of en names beside its twin of all names (the everything tier takes all alone).
        for sel in (s for s in selections(self.cfg) if s["names"] == "en"):
            all_paths = set(sut.resolve(self.cfg, dict(sel, names="all"))[0])
            en_paths = set(sut.resolve(self.cfg, dict(sel, names="en"))[0])
            changed = {"place_tags.bin", "admin_tags.bin", "strings_tags_core.bin"}
            if sel["poi_tier"] != "none":
                changed.update(("poi_tags.bin", "strings_tags_poi.bin"))
            self.assertEqual({os.path.basename(p) for p in all_paths - en_paths}, changed, sel)
            self.assertEqual(en_paths - all_paths, {
                os.path.join(os.path.dirname(os.path.dirname(p)), "names-en", os.path.basename(p)) for p in all_paths - en_paths
            }, sel)

    def write_output(self, regions):
        """Every file of every component in `regions`, as the builder writes them: all but the full index's."""
        os.makedirs(self.out)
        with open(os.path.join(self.out, "configurations.json"), "w") as f:
            json.dump(self.cfg, f)
        for region in regions:
            for cid, component in self.cfg["components"].items():
                axis, value = cid.split(".", 1)
                if axis == "full-search":
                    continue
                sel = {"region": region, axis: value}
                for path in component.get("files", []):
                    path = os.path.join(self.out, sut.substitute(path, sel))
                    os.makedirs(os.path.dirname(path), exist_ok=True)
                    with open(path, "w") as f:
                        f.write(path)

    def run_main(self, *args, env=None):
        argv = ["build_search_indexes.py", self.out, self.binary, "--jobs", "2", *args]
        with mock.patch.object(sys, "argv", argv), mock.patch.dict(os.environ, {"TMPDIR": self.tmp.name, **(env or {})}):
            with self.assertRaises(SystemExit) as exit_:
                sut.main()
        return exit_.exception.code

    # The CPUs of the budget (cpu_budget.sh), a cgroup's quota under the CPUs the process may run on, over the
    # threads a build.
    def test_by_default_as_many_build_at_once_as_the_cpu_budget_has_threads_for(self):
        self.write_output(["planet"])
        for cpus, quotas, expected in ((8, None, 4), (8, {"/job": "400000 100000"}, 2), (1, None, 1)):
            argv = ["build_search_indexes.py", self.out, self.binary, "--threads", "2"]
            printed = io.StringIO()
            with mock.patch.object(sys, "argv", argv), contextlib.redirect_stdout(printed), \
                    mock.patch.dict(os.environ, {"TMPDIR": self.tmp.name, **fake_cpus(self, cpus, "/job", quotas)}), \
                    mock.patch.object(sut, "ThreadPoolExecutor", wraps=sut.ThreadPoolExecutor) as pool:
                with self.assertRaises(SystemExit) as exit_:
                    sut.main()
            self.assertEqual(exit_.exception.code, 0)
            self.assertRegex(printed.getvalue(), rf"place search indexes, {expected} at once\.\.\.", (cpus, quotas))
            # The builds run on that many workers, not only say so.
            self.assertEqual([call.kwargs["max_workers"] for call in pool.call_args_list], [expected], (cpus, quotas))
            shutil.rmtree(os.path.join(self.out, "planet", "search"), ignore_errors=True)

    def call(self, region, sel):
        index_dir = os.path.join(self.out, sut.substitute(self.cfg["search_index"]["dir"], dict(sel, region=region)))
        with open(os.path.join(index_dir, "call.json")) as f:
            return json.load(f)

    def test_builds_each_shipped_selection_in_every_region_from_its_files(self):
        self.write_output(["planet", "europe"])

        code = self.run_main("--threads", "3")

        self.assertEqual(code, 0)
        for region in ("planet", "europe"):
            for sel in self.cfg["search_index"]["shipped"]:
                call = self.call(region, sel)
                paths, optional = sut.resolve(self.cfg, dict(sel, region=region))
                self.assertEqual(call["cmd"], "build")
                self.assertEqual(call["rest"][:6], ["--profile", "immich", "--threads", "3", "--mem-mb", "1024"])
                # The fixture writes no optional file.
                self.assertEqual(sorted(call["held"]), sorted({os.path.basename(p) for p in paths if p not in optional}))
                self.assertEqual(call["held"]["arc_vertices.bin"],
                                 os.path.join(self.out, region, "quality", sel["quality"], "arc_vertices.bin"))
                # Exact boundaries take the tier's exact outlines (poi/<tier>/exact).
                outlines = ("exact",) if sel["quality"] == "exact" else ()
                self.assertEqual(call["held"]["poi_records.bin"],
                                 os.path.join(self.out, region, "poi", sel["poi_tier"], *outlines, "poi_records.bin"))
        self.assertFalse([d for d in os.listdir(self.tmp.name) if d.startswith("search-indexes-")])

    def test_a_failed_build_fails_the_run_and_the_others_still_build(self):
        self.write_output(["planet", "europe"])

        code = self.run_main(env={"FAIL_SET": "/europe/"})

        self.assertEqual(code, 1)
        for sel in self.cfg["search_index"]["shipped"]:
            self.assertEqual(self.call("planet", sel)["cmd"], "build")
            failed = sut.substitute(self.cfg["search_index"]["dir"], dict(sel, region="europe"))
            self.assertFalse(os.path.exists(os.path.join(self.out, failed)))

    def test_a_missing_file_of_the_selection_fails_its_build(self):
        self.write_output(["planet"])
        os.remove(os.path.join(self.out, "planet", "poi", "all", "strings_poi.bin"))

        self.assertEqual(self.run_main(), 1)

    def full_index_dir(self, sel):
        return os.path.join(self.out, sut.substitute(self.cfg["search_index"]["dir"], sel))

    def test_index_sizes_exclude_build_workspace_directories(self):
        self.write_output(["planet"])
        with open(self.binary, "a") as f:
            f.write('\nfor name in (".scratch", ".stage", ".core-rebuild"):\n    os.mkdir(os.path.join(out, name))\n')
        with mock.patch.object(sut.os.path, "getsize", wraps=os.path.getsize) as getsize:
            self.assertEqual(self.run_main(), 0)
        self.assertTrue(getsize.call_args_list)
        self.assertTrue(all(os.path.isfile(call.args[0]) for call in getsize.call_args_list))

    def test_with_full_it_builds_the_full_index_of_the_everything_selection_from_its_files_and_host_files(self):
        self.write_output(["planet", "europe"])

        code = self.run_main("--full", "--threads", "3")

        self.assertEqual(code, 0)
        (sel,) = self.cfg["search_index"]["full"]["shipped"]
        index_dir = self.full_index_dir(sel)
        with open(os.path.join(index_dir, "call.json")) as f:
            call = json.load(f)
        paths, optional = sut.resolve(self.cfg, sel)
        self.assertEqual(call["rest"][:6], ["--profile", "full", "--threads", "3", "--mem-mb", "1024"])
        self.assertEqual(sorted(call["held"]), sorted({os.path.basename(p) for p in paths if p not in optional}))
        for name, dir_ in (("street_tags.host", "full"), ("poi_rows.osm_ids", "poi/everything"),
                           ("admin_polygons.osm_ids", "quality/exact"), ("poi_records.bin", "poi/everything"),
                           ("strings_poi.bin", "poi/all"), ("strings_layout.json", "poi/everything")):
            self.assertEqual(call["held"][name], os.path.join(self.out, "planet", dir_, name), name)
        # The dataset hashes the build caches are no file of the index.
        self.assertFalse(os.path.exists(os.path.join(index_dir, sut.FULL_HASH_CACHE)))
        # The planet's alone, and the immich-profile cores as without it.
        self.assertFalse(os.path.exists(self.full_index_dir(dict(sel, region="europe"))))
        for region in ("planet", "europe"):
            for shipped in self.cfg["search_index"]["shipped"]:
                self.assertEqual(self.call(region, shipped)["rest"][:2], ["--profile", "immich"])

    def test_without_full_it_builds_no_full_index(self):
        self.write_output(["planet"])
        (sel,) = self.cfg["search_index"]["full"]["shipped"]

        self.assertEqual(self.run_main(), 0)

        self.assertFalse(os.path.exists(self.full_index_dir(sel)))

    def test_a_full_index_lacking_a_file_fails_the_run(self):
        self.write_output(["planet"])
        (sel,) = self.cfg["search_index"]["full"]["shipped"]
        with open(self.binary, "w") as f:
            f.write(FAKE.format(python=sys.executable, files=self.cfg["search_index"]["files"]))

        self.assertEqual(self.run_main("--full"), 1)
        self.assertFalse(os.path.exists(self.full_index_dir(sel)))

    def test_a_full_selection_holds_the_addresses_cities_where_the_region_has_them(self):
        # The builder writes addr_cities.bin beside a region's address points, an optional file
        # of the full mode, which every shipped selection is.
        self.write_output(["planet"])
        cities = os.path.join(self.out, "planet", "full", "addr_cities.bin")
        with open(cities, "w") as f:
            f.write(cities)

        self.assertEqual(self.run_main(), 0)
        shipped = self.cfg["search_index"]["shipped"]
        self.assertTrue(shipped)
        for sel in shipped:
            self.assertEqual(sel["mode"], "full")
            self.assertEqual(self.call("planet", sel)["held"]["addr_cities.bin"], cities)


class PlaceSearchJobTest(unittest.TestCase):
    """place_search_indexes.sh, which the nightly runs in the background from build-index's exit: compression
    waits for its exit status, so it must end, whatever place-search's build or the indexes do."""

    setUp = BuildSearchIndexesTest.setUp
    write_output = BuildSearchIndexesTest.write_output
    call = BuildSearchIndexesTest.call

    def run_job(self, build_status, limit=600, env=None, write_status_after=None, options=()):
        status = os.path.join(self.tmp.name, "search.status")
        if build_status is not None and write_status_after is None:
            with open(status, "w") as f:
                f.write(build_status)
        # In a session of its own, so that a job past the test's wait ends whole, timeout's process group and
        # place-search's too, before the test's dir goes.
        job = subprocess.Popen(["bash", JOB, self.out, self.binary, status, str(limit), *options],
                               env={**os.environ, "TMPDIR": self.tmp.name, **(env or {})},
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True)
        if write_status_after is not None:
            time.sleep(write_status_after)
            with open(status, "w") as f:
                f.write(build_status)
        start = time.time()
        try:
            out, _ = job.communicate(timeout=120)
        except subprocess.TimeoutExpired:
            subprocess.run(["pkill", "-KILL", "-s", str(job.pid)])
            out, _ = job.communicate()
            self.fail(f"the job ran past 120 s and was ended: {out}")
        return job.returncode, out, time.time() - start

    def index_dir(self, region, sel):
        return os.path.join(self.out, sut.substitute(self.cfg["search_index"]["dir"], dict(sel, region=region)))

    def scratch_left(self):
        """What the job left in its TMPDIR beside the test's own files."""
        return sorted(set(os.listdir(self.tmp.name)) - {"output", "place-search", "search.status"})

    def test_builds_the_indexes_once_place_search_is_built(self):
        self.write_output(["planet", "europe"])

        code, out, _ = self.run_job("0\n", write_status_after=1.5)

        self.assertEqual(code, 0, out)
        for region in ("planet", "europe"):
            for sel in self.cfg["search_index"]["shipped"]:
                self.assertEqual(self.call(region, sel)["cmd"], "build")
        self.assertRegex(out, r"Place search indexes done in \d+s")
        self.assertEqual(self.scratch_left(), [])

    def test_without_place_search_it_builds_nothing_and_fails(self):
        self.write_output(["planet"])

        code, out, _ = self.run_job("101\n")

        self.assertEqual(code, 1)
        self.assertIn("Building place-search failed", out)
        self.assertFalse(os.path.exists(os.path.join(self.out, "planet", "search")))

    def test_a_failed_index_fails_it_and_leaves_the_others(self):
        self.write_output(["planet", "europe"])

        code, _, _ = self.run_job("0\n", env={"FAIL_SET": "/europe/"})

        self.assertEqual(code, 1)
        for sel in self.cfg["search_index"]["shipped"]:
            self.assertTrue(os.path.isdir(self.index_dir("planet", sel)))
            self.assertFalse(os.path.exists(self.index_dir("europe", sel)))

    # The nightly's device measurements run with no limit: their builds have deadlines of their own.
    def test_a_limit_of_zero_sets_none(self):
        self.write_output(["planet", "europe"])

        code, out, _ = self.run_job("0\n", limit=0)

        self.assertEqual(code, 0, out)
        for sel in self.cfg["search_index"]["shipped"]:
            self.assertTrue(os.path.isdir(self.index_dir("europe", sel)))

    def test_timed_out_measurements_release_scratch_and_keep_shipped_indexes(self):
        self.write_output(["planet"])
        with open(self.binary, "w") as f:
            f.write("#!/bin/sh\nexec sleep 120\n")
        shipped = self.index_dir("planet", self.cfg["search_index"]["shipped"][0])
        os.makedirs(shipped)
        result = os.path.join(self.tmp.name, "device.json")
        code, out, _ = self.run_job("0\n", limit=2, options=("--device-budgets", result))
        self.assertEqual(code, 124, out)
        self.assertTrue(os.path.isdir(shipped))
        self.assertFalse(os.path.exists(result))
        self.assertEqual(self.scratch_left(), [])

    # A build that hangs is stopped at the limit, and the indexes it may have left half-written go with it: their
    # clients build theirs on the device. Its scratch goes too, though the stopped build_search_indexes.py removes
    # none: the patch jobs beside it start only in the free space it would hold.
    def test_a_build_past_the_limit_is_stopped_and_leaves_no_index(self):
        self.write_output(["planet", "europe"])

        code, out, took = self.run_job("0\n", limit=2, env={"HANG_SET": "/europe/"})

        self.assertEqual(code, 124, out)
        self.assertLess(took, 60)
        self.assertIn("were stopped", out)
        for region in ("planet", "europe"):
            self.assertFalse(os.path.exists(os.path.join(self.out, region, "search")), region)
        self.assertEqual(self.scratch_left(), [])

    # So does one a signal ended within the limit: compression takes whatever search files there are on any status.
    # One build at a time (a CPU), so that none runs on once the signal has ended the rest.
    def test_a_build_a_signal_ended_leaves_no_index(self):
        self.write_output(["planet", "europe"])

        code, out, _ = self.run_job("0\n", env={**fake_cpus(self, 1), "KILL_SET": "/europe/"})

        self.assertEqual(code, 128 + 15, out)
        self.assertIn("ended by signal 15", out)
        for region in ("planet", "europe"):
            self.assertFalse(os.path.exists(os.path.join(self.out, region, "search")), region)
        self.assertEqual(self.scratch_left(), [])

    # Nor does one of two builds at once that outlives it: timeout signals its process group only when its own
    # limit passes, and a build_search_indexes.py that ended by itself leaves the place-search builds it started
    # running. The second here writes its index a second after the first's signal ended the script.
    def test_a_build_that_outlives_a_signal_ended_script_leaves_no_index(self):
        self.write_output(["planet", "europe"])

        code, out, _ = self.run_job("0\n", env={**fake_cpus(self, 8), "KILL_SET": "/planet/full/simplified/",
                                               "LATE_SET": "/planet/full/exact/"})
        time.sleep(2)

        self.assertEqual(code, 128 + 15, out)
        for region in ("planet", "europe"):
            self.assertFalse(os.path.exists(os.path.join(self.out, region, "search")), region)
        self.assertEqual(self.scratch_left(), [])


def load_template():
    with open(TEMPLATE) as f:
        return json.load(f)


def allowed(cfg, sel):
    """Whether `sel` keeps the template's constraints: a selection with every value a constraint's
    `when` names has every value its `requires` names."""
    def has(values):
        return all(sel.get(axis) == value for axis, value in values.items())
    return all(not has(c["when"]) or has(c["requires"]) for c in cfg["constraints"])


def selections(cfg, region="planet"):
    """Every mode × quality × poi_tier × names the template's constraints allow, in `region`."""
    axes = [list(cfg["axes"][axis]["values"]) for axis in sut.AXES]
    every = (dict(zip(sut.AXES, values), region=region) for values in itertools.product(*axes))
    return [sel for sel in every if allowed(cfg, sel)]


def flat(paths):
    """The dir a flat download takes each file name from: the last path of that name, as a client
    downloads in path order."""
    return {os.path.basename(p): os.path.dirname(p) for p in sorted(paths)}


def ships_core(cfg, sel):
    """Whether the selection's mode, quality and POI tier are those of a selection that ships the immich-profile
    core: its names value changes the core's bytes, not which engine reads them."""
    return any(all(sel[axis] == s[axis] for axis in ("mode", "quality", "poi_tier")) for s in cfg["search_index"]["shipped"])


def builds_core(sel):
    """Whether the selection's device build makes the immich-profile core: a mode dir beside every POI, which takes
    the chain files that build reads. The rest build the format 3 index."""
    return sel["mode"] in ("full", "no-addresses", "admin") and sel["poi_tier"] == "all"


def crate_constant(name):
    """A string constant, or a list of them, of the search crate's constants file; a list item that names
    another such constant is that one's value."""
    with open(os.path.join(SEARCH, "src", "constants.rs")) as f:
        text = f.read()
    value = re.search(rf"pub const {name}: [^=]+=\s*(.*?);", text, re.S).group(1)
    items = re.findall(r'"([^"]+)"|\b([A-Z][A-Z0-9_]+)\b', value)
    return [quoted or crate_constant(constant)[0] for quoted, constant in items]


class TemplateTest(unittest.TestCase):
    MINIMAL_FILES = ["admin_cells.bin", "admin_entries.bin", "admin_kept_parts.bin", "admin_own_names.bin",
                     "admin_polygons.bin", "admin_ring_index.bin", "admin_rings.bin", "admin_tags.bin", "arc_index.bin",
                     "arc_vertices.bin", "attribution.json",
                     "place_cells.bin", "place_hidden.bin", "place_nodes.bin", "place_tags.bin",
                     "strings_core.bin", "strings_layout.json", "strings_tags_core.bin"]

    # The landmarks tier's, in admin-minimal/poi/: admin-minimal's strings_layout.json serves it.
    LANDMARKS_FILES = ["poi_attribution.json", "poi_cells.bin", "poi_entries.bin", "poi_meta.json", "poi_radius.bin",
                       "poi_records.bin", "poi_tags.bin", "poi_vertices.bin", "strings_poi.bin", "strings_tags_poi.bin"]

    def test_admin_minimal_takes_its_own_dir_with_the_landmarks_tier(self):
        # admin-minimal/ holds polygon slots and strings of its own, which no shared POI tier's parent polygons
        # and names point into: the mode takes the landmarks tier, admin-minimal/poi/, whose do.
        cfg = load_template()
        minimal = [sel for sel in selections(cfg) if sel["mode"] == "admin-minimal"]
        self.assertEqual(len(minimal), len(cfg["axes"]["names"]["values"]))
        for sel in minimal:
            paths, _ = sut.resolve(cfg, sel)

            self.assertEqual(sel["poi_tier"], "landmarks")
            own = [p for p in paths if p.startswith("planet/admin-minimal/") and "/poi/" not in p]
            self.assertEqual(sorted(os.path.basename(p) for p in own), self.MINIMAL_FILES, sel)
            landmarks = [p for p in paths if p.startswith("planet/admin-minimal/poi/")]
            self.assertEqual(sorted(os.path.basename(p) for p in landmarks), self.LANDMARKS_FILES, sel)
            self.assertEqual([p for p in paths if p.startswith("planet/quality/") or
                              ("/poi/" in p and not p.startswith("planet/admin-minimal/poi/"))], [], sel)
            # Downloads land flat by name: none of the two dirs' names twice.
            names = [os.path.basename(p) for p in paths]
            self.assertEqual(len(names), len(set(names)), sel)

    def test_every_selection_takes_each_admin_geometry_file_once_from_its_dir(self):
        # Downloads land flat by name: a second copy of an admin geometry file, or a .bin name twice,
        # would mix two sets of arcs, and a sidecar name twice would keep one dir's sidecar alone.
        cfg = load_template()
        presets = [p["selections"] for p in cfg["presets"]]
        for sel in selections(cfg) + presets:
            paths, _ = sut.resolve(cfg, sel)
            if sel["mode"] == "admin-minimal":
                dir_ = "planet/admin-minimal"
            else:
                dir_ = f"planet/quality/{sel['quality']}"
            names = [os.path.basename(p) for p in paths]

            # The boundaries' own names and kept parts are read by slot beside their records.
            for name in ADMIN_GEOMETRY + ["admin_own_names.bin", "admin_kept_parts.bin"]:
                self.assertEqual([p for p in paths if os.path.basename(p) == name], [f"{dir_}/{name}"], sel)
            bins = [n for n in names if n.endswith(".bin")]
            self.assertEqual(len(bins), len(set(bins)), sel)
            # Every dir holds the same strings_layout.json; any other JSON name is one file's.
            sidecars = [n for n in names if n.endswith(".json") and n != "strings_layout.json"]
            self.assertEqual(len(sidecars), len(set(sidecars)), sel)
            # The keyhole geometry files arcs replaced.
            gone = {"admin_vertices.bin", "postal_polygons.bin", "postal_vertices.bin"}
            self.assertEqual([n for n in names if n in gone], [], sel)

    def test_only_a_selection_of_the_core_or_the_everything_tier_takes_the_chains_its_build_reads(self):
        # The admin dir's place rows are its own, so it takes chains of its own beside each boundary tier.
        cfg = load_template()
        for sel in selections(cfg):
            geometry = ("admin-" if sel["mode"] == "admin" else "") + sel["quality"]
            directory = f"planet/chains/{geometry}/{sel['poi_tier']}"
            paths, optional = sut.resolve(cfg, sel)
            reads = builds_core(sel) or sel["poi_tier"] == "everything"
            names = ["search", "place", "admin", "poi"] if reads else []
            self.assertEqual({p for p in paths if p.endswith("_chains.bin")},
                             {f"{directory}/{name}_chains.bin" for name in names}, sel)
            self.assertFalse(any(p.endswith("_chains.bin") for p in optional), sel)

    def test_the_presets_ship_each_engine_where_it_is_used(self):
        # addresses and max download the immich-profile core and the chains its rebuild after a patch reads; cities,
        # standard and streets build the format 3 index on the device and take no chains; everything downloads the
        # full index and the files it was built from. A preset whose core is not published takes the chains to build
        # it on the device.
        cfg = load_template()
        core = {p["id"]: ships_core(cfg, p["selections"]) for p in cfg["presets"]}
        self.assertEqual(core, {"cities": False, "standard": False, "streets": False, "addresses": True,
                                "max": True, "everything": False})
        full = {p["id"]: {k: p["selections"][k] for k in ("region",) + sut.AXES} in cfg["search_index"]["full"]["shipped"]
                for p in cfg["presets"]}
        self.assertEqual([p for p, ships in full.items() if ships], ["everything"])
        for preset in cfg["presets"]:
            sel = preset["selections"]
            names = {os.path.basename(p) for p in sut.resolve(cfg, sel)[0]}
            chains = {n for n in names if n.endswith("_chains.bin")}
            self.assertEqual(bool(chains), builds_core(sel) or full[preset["id"]], preset["id"])
            self.assertTrue(builds_core(sel) or not core[preset["id"]], preset["id"])
            published = {k: sel[k] for k in sut.AXES} in cfg["search_index"]["shipped"]
            self.assertEqual(published, core[preset["id"]], preset["id"])
        self.assertTrue(all(s["mode"] == "full" and s["poi_tier"] == "all" for s in cfg["search_index"]["shipped"]))

    def test_the_full_index_is_the_full_profile_the_crate_writes(self):
        files = crate_constant("CORE_FILES") + crate_constant("ADDR_FILES") + crate_constant("META_FILE")
        self.assertEqual(load_template()["search_index"]["full"]["files"], files)
        self.assertEqual(crate_constant("FULL_HASH_CACHE_FILE"), [sut.FULL_HASH_CACHE])

    def test_the_published_index_is_the_immich_profile_core_the_crate_writes(self):
        files = (crate_constant("CORE_FILES") + crate_constant("POINT_BOUNDS_FILE")
                 + crate_constant("MEMBERS_FILE")
                 + crate_constant("MEMBER_IDS_FILE") + crate_constant("META_FILE"))
        self.assertEqual(load_template()["search_index"]["files"], files)
        self.assertNotIn("optional_files", load_template()["search_index"])

    def test_presets_take_their_boundaries_from_the_tier_they_name(self):
        # cities: admin-minimal's own; standard, streets and addresses: simplified; max: exact.
        cfg = load_template()
        expected = {"cities": "planet/admin-minimal", "standard": "planet/quality/simplified",
                    "streets": "planet/quality/simplified", "addresses": "planet/quality/simplified",
                    "max": "planet/quality/exact",
                    "everything": "planet/quality/exact"}
        got = {p["id"]: flat(sut.resolve(cfg, p["selections"])[0])["arc_vertices.bin"] for p in cfg["presets"]}

        self.assertEqual(got, expected)


class TestPortalTest(unittest.TestCase):
    """The test portal's image runs query-portal (server/src/portal.rs), which syncs the whole planet
    build, decoding its transport units in-process, and serves every selection of it."""

    # The portal syncs and serves only builds of the version whose files it reads: the template's.
    def test_the_build_version_it_syncs_is_the_templates(self):
        with open(os.path.join(SERVER, "src", "portal.rs")) as f:
            versions = re.findall(r"^pub const BUILD_VERSION: u32 = (\d+);$", f.read(), re.M)
        self.assertEqual(versions, [str(load_template()["build"]["version"])])

    # The bucket holds a unit's files only in the unit, which the portal fetches and decodes itself:
    # the image builds and ships it, and starts its entrypoint, which runs it.
    def test_the_image_runs_query_portal(self):
        with open(os.path.join(PORTAL, "Dockerfile")) as f:
            image = f.read()
        self.assertIn("COPY server/ server/\nCOPY search/ search/\n", image)
        self.assertIn("RUN cargo build --release --locked --manifest-path search/Cargo.toml --features portal --bin query-portal\n", image)
        self.assertIn("COPY --from=builder /src/search/target/release/query-portal /usr/local/bin/\n", image)
        self.assertIn("COPY test-portal/entrypoint.sh /usr/local/bin/entrypoint.sh\n", image)
        self.assertEqual(re.findall(r"(?m)^(?:ENTRYPOINT|CMD)\b.*$", image), ['ENTRYPOINT ["entrypoint.sh"]'])
        with open(os.path.join(PORTAL, "entrypoint.sh")) as f:
            self.assertRegex(f.read(), r'(?m)^exec query-portal "\$DATA_DIR" 0\.0\.0\.0:3000$')

    # One service serves every dataset on :3002 (the minimal server of :3001 is a column of the page), init
    # passing query-portal the stop signal, set only by what query-portal and the entrypoint read: its
    # environment as a mapping (NAME: value) or a list (- NAME=value, - NAME).
    def test_compose_runs_one_portal_on_3002(self):
        with open(os.path.join(PORTAL, "docker-compose.yml")) as f:
            services = f.read().split("\nvolumes:\n")[0]
        self.assertEqual(re.findall(r"(?m)^  ([\w-]+):$", services), ["geocoder-portal"])
        self.assertEqual(re.findall(r'(?m)^      - "(\d+):3000"$', services), ["3002"])
        self.assertRegex(services, r"(?m)^    init: true$")
        mapped = re.findall(r"(?m)^      ([A-Z][A-Z_]*):", services)
        listed = re.findall(r'(?m)^      - "?([A-Z][A-Z_]*)(?:=|"?$)', services)
        self.assertLessEqual(set(mapped + listed), {"DATA_DIR", "PORTAL_BASE_URL", "PORTAL_SYNC_SECONDS", "PORTAL_SEARCH_JOBS"})


class ResolveTest(unittest.TestCase):
    CFG = {"components": {
        "mode.small": {"files": ["{region}/small/a.bin", "{region}/small/shared.json"],
                       "optional_files": ["{region}/small/opt.bin"],
                       "replaces": ["{region}/quality/{quality}/q.bin"]},
        "quality.simplified": {"extends": "quality.base", "files": ["{region}/quality/simplified/q.bin"]},
        "quality.base": {"files": ["{region}/quality/base.bin"]},
        "poi_tier.none": {"files": []},
    }}
    SEL = {"region": "planet", "mode": "small", "quality": "simplified", "poi_tier": "none", "names": "all"}

    def test_takes_extended_and_optional_files_minus_the_replaced(self):
        paths, optional = sut.resolve(self.CFG, self.SEL)

        self.assertEqual(paths, ["planet/quality/base.bin", "planet/small/a.bin", "planet/small/opt.bin",
                                 "planet/small/shared.json"])
        self.assertEqual(optional, {"planet/small/opt.bin"})

    def test_takes_the_first_variant_the_selection_matches(self):
        cfg = {"components": {
            "mode.small": {"files": ["{region}/small/a.bin"],
                           "variants": [{"when": {"mode": "small", "poi_tier": "none"}, "component": "small/alone"},
                                        {"component": "small/beside"},
                                        {"component": "small/never"}]},
            "small/alone": {"files": ["{region}/small/b.bin"]},
            "small/beside": {"files": ["{region}/small-poi/b.bin"], "replaces": ["{region}/small/a.bin"]},
            "small/never": {"files": ["{region}/never.bin"]},
            "poi_tier.major": {"files": ["{region}/poi/{poi_tier}/p.bin"]},
        }}

        alone, _ = sut.resolve(cfg, dict(self.SEL, poi_tier="none"))
        beside, _ = sut.resolve(cfg, dict(self.SEL, poi_tier="major"))

        self.assertEqual(alone, ["planet/small/a.bin", "planet/small/b.bin"])
        self.assertEqual(beside, ["planet/poi/major/p.bin", "planet/small-poi/b.bin"])

    def test_links_a_set_without_a_missing_optional_file_but_not_without_a_required_one(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = os.path.join(tmp, "out")
            for rel in ("planet/quality/base.bin", "planet/small/a.bin", "planet/small/shared.json"):
                os.makedirs(os.path.dirname(os.path.join(out, rel)), exist_ok=True)
                open(os.path.join(out, rel), "w").close()
            paths, optional = sut.resolve(self.CFG, self.SEL)

            sut.link_set(out, paths, optional, os.path.join(tmp, "set"))
            os.remove(os.path.join(out, "planet/small/a.bin"))

            self.assertEqual(sorted(os.listdir(os.path.join(tmp, "set"))), ["a.bin", "base.bin", "shared.json"])
            with self.assertRaises(FileNotFoundError):
                sut.link_set(out, paths, optional, os.path.join(tmp, "set2"))


if __name__ == "__main__":
    unittest.main()
