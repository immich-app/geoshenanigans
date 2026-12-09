#!/usr/bin/env python3
"""Check the published fixture and its relocated, offline Cities seed."""
import argparse
import csv
from datetime import date, timedelta
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

HERE = Path(__file__).resolve().parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(HERE))
from build import CORE_BUILD_METRICS, PRESETS, SORT_MEMORY_MIB, copy_selection, read_json, sha256, verify_patches

PLACE_TOLERANCE_DEGREES = 0.04
BUNDLE_LIMIT = 10_000_000
# One of Cities' landmarks on this extract (a point; Alcatraz Island is the other, a circle), which its format 3
# index finds by name.
LANDMARK = {"query": "Gamla stan", "latitude": "59.3249512", "longitude": "18.0706425", "country_code": "SE", "rank": "1"}
# Opens the dataset in argv[-2] through the node binding at argv[-3] and opens place search into the index dir
# argv[-1] with each build policy in turn, as Immich does for its seed: prints what each open resolved to or its error.
OPEN_PLACE_SEARCH = """
const [binding, dataset, indexDir] = process.argv.slice(-3);
const addon = { exports: {} };
process.dlopen(addon, binding);
const api = addon.exports.geocoder ?? addon.exports;
const handle = await api.open(dataset);
const opened = [];
for (const build of ['never', 'ifStale', 'never']) {
  opened.push(await handle.openPlaceSearch({ build, indexDir }).catch((e) => e.message));
}
await handle.close();
console.log(JSON.stringify(opened));
"""
# Searches a preset of the manifest on stdin as Immich does, through the node binding at argv[-3]: resolves it for
# Immich, assembles its files and any search index the manifest ships for it from the decoded day argv[-2] into
# argv[-1], opens place search and runs each [query, options] of stdin. Prints the open, the engine and each query's
# first hit as [name, country_code], or its error.
SEARCH_PRESET = """
import { readFileSync } from 'node:fs';
const [binding, raw, stage] = process.argv.slice(-3);
const addon = { exports: {} };
process.dlopen(addon, binding);
const api = addon.exports.geocoder ?? addon.exports;
const { manifest, preset, queries } = JSON.parse(readFileSync(0, 'utf8'));
await api.assemble(raw, stage, api.resolveFiles(manifest, api.resolveSelection(manifest, preset, {}, 'immich'), true));
const handle = await api.open(stage);
const opened = await handle.openPlaceSearch({ build: 'ifStale' });
const hits = [];
for (const [query, options] of queries) {
  hits.push(await handle.searchPlaces(query, 1, options ?? undefined)
    .then((found) => JSON.parse(found).map((p) => [p.name, p.country_code]), (e) => e.message));
}
console.log(JSON.stringify({ opened, engine: handle.info().searchEngine, hits }));
await handle.close();
"""
# Bias towards Rome, New York, over Rome, Italy.
ROME_NY = {"lat": 43.21, "lon": -75.46, "zoom": 10}
# Immich passes language and location only to the v3 engine: the immich-profile core Maximum quality ships, or
# builds on the device when its pack is missing. The other presets ship no pack and build the format 3 index on the
# device, which rejects every option. Per preset and its pack: how place search opens, its engine, and each query's
# options with its first hit, or the error the options get.
MAX_QUERIES = [
    ("Tokyo", {"lang": "ja"}, [["東京都", "JP"]]),
    ("Tokyo", {"lang": "de"}, [["Tokio", "JP"]]),
    ("Tokyo", {"lang": "en"}, [["Tokyo", "JP"]]),
    ("Rome", {"lang": "en", **ROME_NY}, [["Rome", "US"]]),
    ("Rome", {"lang": "en"}, [["Rome", "IT"]]),
]
PRESET_SEARCHES = {
    ("max", "shipped"): ("current", "v3", MAX_QUERIES),
    ("max", "missing"): ("built", "v3", MAX_QUERIES),
    **{(name, "none"): ("built", "v2", [
        ("Tokyo", None, [["Tokyo", "JP"]]),
        ("Rome", None, [["Rome", "IT"]]),
        ("Rome", ROME_NY, "Option not supported: bias"),
    ]) for name in ("standard", "streets")},
}


def rows(name):
    with (HERE / name).open(encoding="utf-8") as stream:
        return list(csv.DictReader(stream, delimiter="\t"))


def command(*args, stdin=None):
    return subprocess.check_output(args, input=stdin)


def presets(manifest):
    return {preset["id"]: preset["selections"] for preset in manifest["presets"]}


def without_search_pack(manifest, preset):
    """The manifest of a nightly whose search build failed: it still advertises the preset's pack, without its
    files, and its clients build theirs on the device."""
    pack = manifest["search_index"]["dir"].format(**presets(manifest)[preset]) + "/"
    return dict(manifest, files={rel: info for rel, info in manifest["files"].items() if not rel.startswith(pack)})


class Fixture(unittest.TestCase):
    def test_mirror(self):
        builds = self.bundle / "mirror/builds"
        latest = read_json(builds / "latest.json")
        first = latest["previous"]
        second = latest["latest"]
        self.assertEqual(latest["oldest_indexes"], first)
        self.assertEqual(latest["oldest_patches"], first)
        self.assertEqual(date.fromisoformat(second) - date.fromisoformat(first), timedelta(days=1))

        with TemporaryDirectory(dir=self.scratch) as work:
            work = Path(work)
            for day, previous in [(first, None), (second, first)]:
                with self.subTest(day=day):
                    root = builds / day
                    manifest = read_json(root / "configurations.json")
                    self.assertEqual(manifest["build"]["date"], day)
                    self.assertEqual(manifest["build"]["previous"], previous)
                    self.assertEqual(manifest["build"]["version"], latest["build_version"])
                    self.assertEqual(manifest["build"]["patch_version"], latest["patch_version"])
                    self.assertEqual(set(manifest["axes"]["region"]["values"]), {"test"})
                    poi = manifest["axes"]["poi_tier"]["values"]
                    self.assertEqual(poi["landmarks"]["count"], 2)
                    self.assertEqual(poi["landmarks"]["count_by_region"], {"test": 2})
                    water = manifest["axes"]["water"]["values"]
                    self.assertGreater(water["all"]["count"], 0)
                    self.assertEqual(water["all"]["count"], water["all-exact"]["count"])
                    self.assertEqual(set(presets(manifest)), PRESETS)
                    self.assertEqual({p["region"] for p in presets(manifest).values()}, {"test"})
                    self.assertTrue(manifest["units"])
                    raw_sizes = manifest["patch_raw_sizes"]
                    self.assertEqual(set(raw_sizes), {str(p.relative_to(root)) for p in root.rglob("*.gcpatch")})
                    self.assertEqual(set(raw_sizes), set(manifest["patch_scratch_sizes"]))
                    for name, size in raw_sizes.items():
                        self.assertGreaterEqual(manifest["patch_scratch_sizes"][name], size)
                        self.assertEqual(size, len(command("zstd", "-dc", root / name)))
                    subprocess.run(["sha256sum", "--quiet", "--strict", "-c", "checksums.sha256"],
                                   cwd=root, check=True)
                    raw = work / day
                    self.decode(root, raw, manifest)
                    self.assertEqual(bool(list(root.rglob("patch.gcpatch"))), previous is not None)
                    self.check_day(work, raw, manifest, previous is None)
            old = read_json(builds / first / "configurations.json")
            new = read_json(builds / second / "configurations.json")
            rel = "test/admin-minimal/strings_core.bin"
            self.assertNotEqual(old["files"][rel]["sha256"], new["files"][rel]["sha256"])
            self.assertTrue((builds / second / "test/admin-minimal/patch.gcpatch").is_file())

    def decode(self, root, raw, manifest):
        for rel, info in manifest["units"].items():
            wire = root / rel
            self.assertEqual(wire.stat().st_size, info["size"])
            dest = raw / Path(rel).parent
            dest.mkdir(parents=True, exist_ok=True)
            command("geocoder-transport", "decode", wire, dest)
        for rel, info in manifest["files"].items():
            file = raw / rel
            if "unit" not in info:
                wire = root / f"{rel}.zst"
                self.assertEqual(wire.stat().st_size, info["size_zst"])
                file.parent.mkdir(parents=True, exist_ok=True)
                file.write_bytes(command("zstd", "-dc", wire))
            self.assertEqual(file.stat().st_size, info["size_raw"], rel)
            self.assertEqual(sha256(file), info["sha256"], rel)
        print(f"{root.name}: decoded {len(manifest['files'])} files from {len(manifest['units'])} units "
              "and individually compressed files")

    def check_day(self, work, raw, manifest, first_day):
        for name, selection in presets(manifest).items():
            with self.subTest(preset=name):
                dataset = work / f"{raw.name}-{name}"
                copy_selection(raw, dataset, manifest, selection)
                if name in {"standard", "streets"}:
                    index = dataset / "search"
                    command("place-search", "build", dataset, index,
                            "--threads", "1", "--mem-mb", str(SORT_MEMORY_MIB), "--tmp", work / "sort")
                    self.check_search(dataset, index, rows("cities.tsv") + rows("names.tsv"))
                if name == "max":
                    index = raw / manifest["search_index"]["dir"].format(**selection)
                    meta = read_json(index / "search_meta.json")["core"]
                    self.assertFalse(CORE_BUILD_METRICS & meta.keys())
                    for file, digest in meta["dataset"].items():
                        self.assertEqual(sha256(dataset / file), digest, file)
                    query = rows("cities.tsv")[0]
                    self.check_search(dataset, index, [query], "--profile", "immich")
                self.check_reverse(dataset, name, first_day)

        for tier in ("all", "all-exact"):
            with self.subTest(water=tier):
                water = work / f"{raw.name}-water-{tier}"
                copy_selection(raw, water, manifest, dict(presets(manifest)["max"], water=tier))
                answer, = self.reverse(water, [{"latitude": "51.5052", "longitude": "-0.1658"}])
                self.assertEqual(answer["water"]["name"], "The Serpentine")

    def test_seed(self):
        seed = self.bundle / "seed/cities"
        stamp = read_json(seed / "seed-manifest.json")
        builds = self.bundle / "mirror/builds"
        latest = read_json(builds / "latest.json")
        config = builds / latest["previous"] / "configurations.json"
        manifest = read_json(config)
        self.assertEqual(stamp["build"], manifest["build"])
        self.assertEqual(stamp["selection"], presets(manifest)["cities"])
        self.assertEqual(stamp["manifest_sha256"], sha256(config))
        self.assertNotIn("search_format", stamp)
        files = {str(p.relative_to(seed)): p for p in seed.rglob("*") if p.is_file()}
        self.assertEqual(set(files) - {"seed-manifest.json", ".generation.json"}, set(stamp["files"]))
        generation = read_json(seed / ".generation.json")
        self.assertEqual(generation["buildDate"], latest["previous"])
        self.assertEqual(generation["buildVersion"], manifest["build"]["version"])
        self.assertEqual(generation["patchVersion"], manifest["build"]["patch_version"])
        self.assertEqual((generation["preset"], generation["selection"]), ("cities", stamp["selection"]))
        self.assertEqual(generation["files"], {name: {"size": path.stat().st_size, "sha256": sha256(path)}
                                              for name, path in files.items() if name != ".generation.json"})
        for source, name in generation["sources"].items():
            self.assertEqual(manifest["files"][source]["sha256"], generation["files"][name]["sha256"])
        for path in [seed, *seed.rglob("*")]:
            self.assertFalse(path.stat().st_mode & 0o222, path)
        for name, info in stamp["files"].items():
            file = files[name]
            self.assertEqual(info, {"size": file.stat().st_size, "sha256": sha256(file)}, name)
        self.assertFalse((seed / "search").exists())

        # The stamped seed holds no index and takes none: the binding builds it outside, once.
        with TemporaryDirectory(dir=self.scratch) as work:
            relocated, index = Path(work) / "relocated", Path(work) / "seed-search"
            shutil.copytree(seed, relocated)
            opened = command("node", "--input-type=module", "-e", OPEN_PLACE_SEARCH, "--",
                             os.environ["GEOCODER_NODE"], relocated, index)
            never, built, current = json.loads(opened)
            self.assertIn("missing search index", never)
            self.assertEqual((built, current), ("built", "current"))
            self.assertFalse((relocated / "search").exists())
            selection = stamp["selection"]
            key = "/".join(selection[a] for a in ("region", "mode", "quality", "poi_tier", "names"))
            self.assertEqual(sum(p.stat().st_size for p in index.iterdir()), manifest["search_budgets"][key]["search_bytes"])
            self.check_search(relocated, index, rows("cities.tsv") + [LANDMARK])
            self.check_reverse(relocated, "cities", True)

    def test_preset_search(self):
        builds = self.bundle / "mirror/builds"
        root = builds / read_json(builds / "latest.json")["latest"]
        manifest = read_json(root / "configurations.json")
        with TemporaryDirectory(dir=self.scratch) as work:
            raw = Path(work) / "raw"
            self.decode(root, raw, manifest)
            for (preset, pack), (opened, engine, cases) in PRESET_SEARCHES.items():
                with self.subTest(preset=preset, pack=pack):
                    published = without_search_pack(manifest, preset) if pack == "missing" else manifest
                    request = {"manifest": published, "preset": preset, "queries": [case[:2] for case in cases]}
                    found = json.loads(command("node", "--input-type=module", "-e", SEARCH_PRESET, "--",
                                               os.environ["GEOCODER_NODE"], raw, Path(work) / f"{preset}-{pack}",
                                               stdin=json.dumps(request).encode()))
                    self.assertEqual((found["opened"], found["engine"]), (opened, engine))
                    for (query, options, hit), got in zip(cases, found["hits"], strict=True):
                        with self.subTest(query=query, options=options):
                            self.assertEqual(got, hit)

    def check_search(self, dataset, index, cases, *options):
        queries = "".join(f"{case['query']}\n" for case in cases).encode()
        ranks = [int(case["rank"]) for case in cases]
        results = command("place-search", "query", dataset, index, "--limit", str(max(ranks)),
                          *options, stdin=queries)
        hits = [json.loads(line)["results"] for line in results.splitlines()]
        self.assertEqual(len(hits), len(cases))
        for case, rank, found in zip(cases, ranks, hits, strict=True):
            with self.subTest(query=case["query"]):
                self.assertGreaterEqual(len(found), rank)
                hit = found[rank - 1]
                self.assertEqual(hit["country_code"], case["country_code"])
                dist = math.hypot(hit["latitude"] - float(case["latitude"]), hit["longitude"] - float(case["longitude"]))
                self.assertLess(dist, PLACE_TOLERANCE_DEGREES, hit)

    def reverse(self, dataset, cases):
        points = "".join(f"{case['latitude']} {case['longitude']}\n" for case in cases).encode()
        replies = command("grid_query", dataset, stdin=points).splitlines()
        self.assertEqual(len(replies), len(cases))
        return [json.loads(line.split(maxsplit=2)[2]) for line in replies]

    def check_reverse(self, dataset, preset, first_day):
        cases = rows("reverse.tsv")
        answers = self.reverse(dataset, cases)
        for case, answer in zip(cases, answers, strict=True):
            with self.subTest(case=case["case"]):
                self.assertEqual(answer["address"].get("country_code", ""), case["country_code"])
                if preset == "cities":
                    expected = json.loads(case["cities_address"])
                    if not first_day and "Fixture Crossing" in expected.values():
                        expected["village"] = "Fixture Junction"
                    self.assertEqual(answer["address"], expected)
        photo = answers[1]
        if preset == "streets":
            self.assertEqual(photo["address"]["road"], "Fixture Lane")
            self.assertNotIn("house_number", photo["address"])
        if preset == "max":
            self.assertEqual(photo["address"]["road"], "Fixture Lane")
            self.assertEqual(photo["address"]["house_number"], "17")
        # Alcatraz lies near a city. Lundy is sparse enough for the island to
        # be a landmark in both the Cities outline and the full island layer.
        self.assertEqual(answers[-1]["island"]["name"], "Lundy")
        self.assertTrue(answers[-1]["island"]["landmark"])

    def test_unverified_patches_are_rejected(self):
        with TemporaryDirectory(dir=self.scratch) as work:
            root = Path(work)
            variant = Path("planet/admin-minimal")
            fresh, second, reports = (root / name for name in ("fresh", "second", "reports"))
            (fresh / variant).mkdir(parents=True)
            (fresh / variant / "place_nodes.bin").touch()
            (second / variant).mkdir(parents=True)
            reports.mkdir()
            report = reports / "planet_admin-minimal"
            report.write_text("PASS 1 0\n")
            with self.assertRaisesRegex(RuntimeError, "admin-minimal"):
                verify_patches(fresh, second, reports)
            (second / variant / "patch.gcpatch").touch()
            report.write_text("FAIL 1 0 0\n")
            with self.assertRaisesRegex(RuntimeError, "admin-minimal"):
                verify_patches(fresh, second, reports)

    def test_size(self):
        self.assertLessEqual(sum(p.stat().st_size for p in self.bundle.rglob("*") if p.is_file()), BUNDLE_LIMIT)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("scratch", type=Path)
    args = parser.parse_args()
    Fixture.bundle = args.bundle.resolve()
    Fixture.scratch = args.scratch.resolve()
    unittest.main(argv=[__file__], verbosity=2)
