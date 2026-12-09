#!/usr/bin/env python3
"""Tests of configurations.template.json: its water axis and components, and the credit of its data. Run:
python3 -m unittest discover -s geocoder/builder/tools"""
import fnmatch
import itertools
import json
import os
import re
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
TEMPLATE = os.path.join(HERE, "..", "configurations.template.json")
# The major tier's thresholds (water_classify.h) and the client's guide to the water dirs.
WATER_CLASSIFY = os.path.join(HERE, "..", "src", "water_classify.h")
PATCHING = os.path.join(HERE, "..", "..", "PATCHING.md")
# A water dir holding a sea as the water layer writes it (the builder's s2 tests check it is).
WATER_DIR_WITH_A_SEA = os.path.join(HERE, "..", "..", "testdata", "water_dir", "day3")

# The client files of a water dir, as the builder writes them (water_layer.h).
WATER_DIR_FILES = ["admin_cells.bin", "admin_entries.bin", "admin_polygons.bin", "admin_ring_index.bin", "admin_rings.bin", "arc_index.bin",
                   "arc_vertices.bin", "strings_core.bin", "strings_layout.json", "water_cut_arcs.bin", "water_meta.json",
                   "attribution.json"]
WATER_DIRS = {"major": "water/major/simplified", "all": "water/all/simplified", "all-exact": "water/all/exact"}


def load_template():
    with open(TEMPLATE) as f:
        return json.load(f)


class UpdateEstimatesTest(unittest.TestCase):
    def test_nightly_wall_times_in_seconds(self):
        measured = {p["id"]: p["update_estimates"] for p in load_template()["presets"] if "update_estimates" in p}
        self.assertEqual({key: (value["ssd_seconds"], value["hdd_seconds"]) for key, value in measured.items()}, {
            "cities": ([15, 15], [29, 29]),
            "standard": ([47, 47], [102, 102]),
            "streets": ([115, 115], [235, 913]),
            "addresses": ([606, 606], [1953, 8425]),
            "max": ([657, 657], [1953, 8425]),
        })


class RecommendedMemoryTest(unittest.TestCase):
    def test_free_memory_recommendations_in_bytes(self):
        mib = 1024 ** 2
        gib = 1024 ** 3
        recommended = {p["id"]: p["recommended_memory_bytes"] for p in load_template()["presets"]
                       if "recommended_memory_bytes" in p}
        self.assertEqual(recommended, {
            "standard": 512 * mib, "streets": 512 * mib, "addresses": 2 * gib, "max": 2 * gib,
        })
        for value in recommended.values():
            self.assertIs(type(value), int)


class NamesAxisTest(unittest.TestCase):
    def test_presets_choose_a_name_tier(self):
        cfg = load_template()
        self.assertEqual(list(cfg["axes"]["names"]["values"]), ["en", "all"])
        self.assertEqual({p["id"]: p["selections"]["names"] for p in cfg["presets"]}, {
            "cities": "en", "standard": "all", "streets": "all", "addresses": "all", "max": "all",
            "everything": "all",
        })


class AudienceTest(unittest.TestCase):
    def test_each_preset_is_for_immich_or_for_hosts(self):
        cfg = load_template()
        self.assertEqual({p["id"]: p["audience"] for p in cfg["presets"]}, {
            "cities": ["host", "immich"], "standard": "immich", "streets": "immich", "addresses": "immich", "max": "immich",
            "everything": "host",
        })

    def test_the_default_preset_is_one_immich_offers(self):
        defaults = [p for p in load_template()["presets"] if p.get("default")]
        self.assertEqual([p["id"] for p in defaults], ["cities"])
        self.assertIn("immich", defaults[0]["audience"])


class WaterAxisTest(unittest.TestCase):
    def test_water_is_an_axis_of_its_own_that_only_the_everything_preset_takes(self):
        cfg = load_template()
        self.assertEqual(list(cfg["axes"]["water"]["values"]), ["none", "major", "all", "all-exact"])
        for preset in cfg["presets"]:
            self.assertEqual(sorted(preset["selections"]), sorted(cfg["axes"]), preset["id"])
            self.assertEqual(preset["selections"]["water"], "all-exact" if preset["id"] == "everything" else "none",
                             preset["id"])
            # Water adds files to any selection, so a preset without it is never the largest.
            self.assertNotIn("largest", preset["description"].lower(), preset["id"])

    def test_exact_shores_go_with_exact_boundaries_and_any_boundaries_take_the_other_water(self):
        cfg = load_template()
        naming = [c for c in cfg["constraints"] if "water" in c["when"] or "water" in c["requires"]]
        self.assertEqual([(c["id"], c["when"], c["requires"]) for c in naming],
                         [("all-exact-water-needs-exact", {"water": "all-exact"}, {"quality": "exact"})])
        sel = {"region": "planet", "mode": "full", "poi_tier": "all", "names": "all"}
        for quality in cfg["axes"]["quality"]["values"]:
            for water in cfg["axes"]["water"]["values"]:
                self.assertEqual(allowed(cfg, dict(sel, quality=quality, water=water)),
                                 water != "all-exact" or quality == "exact", (quality, water))

    def test_each_water_value_takes_one_water_dir_into_the_datasets_water_dir(self):
        cfg = load_template()
        self.assertEqual(cfg["components"]["water.none"]["files"], [])
        for value, d in WATER_DIRS.items():
            component = cfg["components"][f"water.{value}"]
            self.assertEqual(component["dir"], "water", value)
            self.assertEqual(component["files"], [f"{{region}}/{d}/{name}" for name in WATER_DIR_FILES], value)
            self.assertNotIn("variants", component, value)
        # Geometry layers have their own arcs and names, and the full place search its own index.
        for cid, component in cfg["components"].items():
            if not cid.startswith(("water.", "islands.", "antarctic-land.", "full-search.")):
                self.assertNotIn("dir", component, cid)

    def test_each_boundary_precision_installs_both_land_layers_in_their_own_dirs(self):
        cfg = load_template()
        land_files = [name for name in WATER_DIR_FILES if name not in ("water_meta.json", "water_cut_arcs.bin")]
        for quality in cfg["axes"]["quality"]["values"]:
            islands = cfg["components"]["quality." + quality]["extends"]
            self.assertEqual(islands, f"islands.{quality}")
            land = cfg["components"][islands]["extends"]
            self.assertEqual(land, f"antarctic-land.{quality}")
            component = cfg["components"][land]
            self.assertEqual(component["dir"], "antarctic-land")
            self.assertEqual(component["files"], [f"{{region}}/antarctic-land/{quality}/{name}" for name in land_files])
        exact = cfg["components"]["islands.exact"]
        self.assertEqual(exact["dir"], "islands")
        self.assertEqual(exact["files"], [f"{{region}}/islands/exact/{name}" for name in land_files])

    def test_simplified_boundaries_take_the_island_layer_of_their_mode(self):
        cfg = load_template()
        chooser = cfg["components"]["islands.simplified"]
        self.assertNotIn("files", chooser)
        self.assertNotIn("dir", chooser)
        land_files = [name for name in WATER_DIR_FILES if name not in ("water_meta.json", "water_cut_arcs.bin")]
        # admin's islands are those its answers beside the major POI tier name: without POIs it takes every island.
        expected = {("admin-minimal", "landmarks"): "admin-minimal",
                    ("admin", "major"): "admin", ("admin", "all"): "admin", ("admin", "none"): "simplified",
                    ("full", "all"): "simplified", ("no-addresses", "none"): "simplified"}
        for (mode, poi), d in expected.items():
            sel = {"mode": mode, "poi_tier": poi}
            variant = next(v for v in chooser["variants"] if all(sel.get(k) == x for k, x in v.get("when", {}).items()))
            component = cfg["components"][variant["component"]]
            self.assertEqual(component["dir"], "islands", mode)
            self.assertEqual(component["files"], [f"{{region}}/islands/{d}/{name}" for name in land_files], mode)
        # The presets: the small ones take their modes' islands, the big ones every island.
        presets = {p["id"]: p["selections"] for p in cfg["presets"]}
        self.assertEqual((presets["cities"]["mode"], presets["cities"]["quality"]), ("admin-minimal", "simplified"))
        self.assertEqual((presets["standard"]["mode"], presets["standard"]["quality"]), ("admin", "simplified"))
        self.assertEqual((presets["addresses"]["mode"], presets["addresses"]["quality"]), ("full", "simplified"))
        self.assertEqual(presets["max"]["quality"], "exact")

    def test_the_water_axis_offers_its_dirs_files_answered_in_a_water_field(self):
        description = load_template()["axes"]["water"]["description"]
        self.assertIn("`<dataset>/water/`", description)
        self.assertNotIn("beside the dataset", description)
        self.assertIn("in a `water` field without changing the address", description)
        self.assertNotIn("yet", description)

    def test_the_seas_and_oceans_are_offered_as_in_builds_that_pin_the_marine_areas(self):
        axis = load_template()["axes"]["water"]
        with open(PATCHING) as f:
            rows = [line for line in f if line.startswith(("| `water/major/", "| `water/all/simplified/"))]
        self.assertEqual(len(rows), 2)
        for text in [axis["description"], axis["values"]["major"]["description"],
                     axis["values"]["all"]["description"]] + rows:
            self.assertIn("seas and oceans", text.lower(), text)
            self.assertIn("in builds that pin the marine areas", text, text)

    def test_the_major_value_gives_the_thresholds_to_enter_it_and_to_stay_in_it(self):
        with open(WATER_CLASSIFY) as f:
            header = f.read()

        def constant(name):
            return float(re.search(rf"inline constexpr double {name} = ([0-9.]+);", header).group(1))

        keep = constant("kMajorKeepPercent") / 100
        km2 = [constant("kMajorAreaKm2"), constant("kMajorCoastalKm2"), constant("kMajorWikidataRiverKm2")]
        with open(PATCHING) as f:
            row = next(line for line in f if line.startswith("| `water/major/"))
        for text in (load_template()["axes"]["water"]["values"]["major"]["description"], row):
            for v in km2 + [k * keep for k in km2]:
                self.assertIn(f"{v:g} km²", text, text)

    def test_the_water_values_say_how_precise_their_shores_are(self):
        values = load_template()["axes"]["water"]["values"]
        self.assertEqual({v: values[v].get("precision_m") for v in WATER_DIRS}, {"major": 37.5, "all": 37.5, "all-exact": 0})


def substitute(path, sel):
    for axis, value in sel.items():
        path = path.replace("{" + axis + "}", value)
    return path


def resolve(cfg, sel):
    """The selection's files as the region downloader resolves them (downloader::resolve_files): each axis
    component's files and optional files, after those of the component it extends and before those of the first
    of its variants whose `when` the selection matches, minus every path a component replaces; each by where it
    goes in the dataset dir, under its component's `dir` or by its name."""
    files, replaced = {}, set()

    def visit(cid, seen):
        if cid in seen:
            return
        seen.add(cid)
        component = cfg["components"][cid]
        if component.get("extends"):
            visit(component["extends"], seen)
        for f in component.get("files", []) + component.get("optional_files", []):
            path = substitute(f, sel)
            name = os.path.basename(path)
            files.setdefault(path, f"{component['dir']}/{name}" if component.get("dir") else name)
        replaced.update(substitute(r, sel) for r in component.get("replaces", []))
        for variant in component.get("variants", []):
            if all(sel.get(axis) == value for axis, value in variant.get("when", {}).items()):
                visit(variant["component"], seen)
                break

    for axis in ("mode", "quality", "poi_tier", "water", "names"):
        visit(f"{axis}.{sel[axis]}", set())
    return {path: dest for path, dest in files.items() if path not in replaced}


def allowed(cfg, sel):
    def has(values):
        return all(sel.get(axis) == value for axis, value in values.items())
    return all(not has(c["when"]) or has(c["requires"]) for c in cfg["constraints"])


def selections(cfg):
    """Every selection of every region the constraints allow."""
    axes = ("region", "mode", "quality", "poi_tier", "water", "names")
    every = itertools.product(*(cfg["axes"][axis]["values"] for axis in axes))
    return [sel for sel in (dict(zip(axes, values)) for values in every) if allowed(cfg, sel)]


def taken(cfg, sel):
    """The ids of the components the selection takes, as resolve visits them."""
    seen = set()

    def visit(cid):
        if cid in seen:
            return
        seen.add(cid)
        component = cfg["components"][cid]
        if component.get("extends"):
            visit(component["extends"])
        for variant in component.get("variants", []):
            if all(sel.get(axis) == value for axis, value in variant.get("when", {}).items()):
                visit(variant["component"])
                break

    for axis in ("mode", "quality", "poi_tier", "water", "names"):
        visit(f"{axis}.{sel[axis]}")
    return seen


class ConstraintsTest(unittest.TestCase):
    def test_exact_boundaries_stay_open_to_every_mode_but_admin_minimal(self):
        cfg = load_template()
        self.assertEqual([c["id"] for c in cfg["constraints"]], [
            "admin-minimal-needs-simplified", "admin-minimal-needs-landmarks", "landmarks-needs-admin-minimal",
            "everything-needs-planet",
            "everything-needs-full", "everything-needs-exact", "everything-needs-all-names",
            "all-exact-water-needs-exact",
        ])
        exact = {sel["mode"] for sel in selections(cfg) if sel["quality"] == "exact"}
        self.assertEqual(exact, set(cfg["axes"]["mode"]["values"]) - {"admin-minimal"})

    def test_every_component_is_taken_by_a_selection_the_constraints_allow(self):
        cfg = load_template()
        used = set().union(*(taken(cfg, sel) for sel in selections(cfg)))
        self.assertEqual(sorted(set(cfg["components"]) - used), [])

    def test_admin_minimal_takes_the_landmarks_tier_and_dirs_of_its_own(self):
        # admin-minimal and the landmarks tier go together, and nothing else takes either: the tier's dir is
        # admin-minimal/poi/, in its slots and strings.
        cfg = load_template()
        minimal = [sel for sel in selections(cfg) if sel["mode"] == "admin-minimal"]
        self.assertTrue(minimal)
        self.assertEqual({(sel["quality"], sel["poi_tier"]) for sel in minimal}, {("simplified", "landmarks")})
        self.assertEqual([sel for sel in selections(cfg) if sel["poi_tier"] == "landmarks"], minimal)
        for sel in minimal:
            files = resolve(cfg, sel)
            dirs = {os.path.dirname(p) for p in files if "/admin-minimal" in p}
            names = sel["names"]
            self.assertEqual(dirs, {f"{sel['region']}/{d}" for d in ("admin-minimal", f"admin-minimal/names-{names}",
                                                                      "admin-minimal/poi", f"admin-minimal/poi/names-{names}",
                                                                      "islands/admin-minimal")}, sel)
            self.assertFalse([p for p in files if "/poi/" in p and "/admin-minimal/poi/" not in p], sel)
            # Flat in the dataset dir: admin-minimal/'s strings_layout.json serves both dirs.
            self.assertEqual(len(set(files.values())), len(files), sel)
            poi = sorted(os.path.basename(p) for p in files if os.path.dirname(p) == f"{sel['region']}/admin-minimal/poi")
            self.assertEqual(poi, ["poi_attribution.json", "poi_cells.bin", "poi_entries.bin", "poi_meta.json",
                                   "poi_radius.bin", "poi_records.bin", "poi_vertices.bin", "strings_poi.bin"], sel)

    def test_the_cities_preset_resolves_to_admin_minimal_with_its_landmarks(self):
        cfg = load_template()
        cities = next(p for p in cfg["presets"] if p["id"] == "cities")
        sel = cities["selections"]
        self.assertEqual((sel["mode"], sel["quality"], sel["poi_tier"]), ("admin-minimal", "simplified", "landmarks"))
        self.assertTrue(allowed(cfg, sel))
        self.assertIn("landmarks", cities["description"])
        self.assertIn("planet/admin-minimal/poi/poi_radius.bin", resolve(cfg, sel))
        # Its POI data is credited to Wikidata, whose sitelinks pick the landmarks.
        wikidata = next(a for a in cfg["attribution"] if a["id"] == "wikidata")
        self.assertIn("poi_tier.landmarks", wikidata["applies_to"])

    def test_each_constraint_rules_out_what_it_names_and_nothing_else(self):
        cfg = load_template()
        for c in cfg["constraints"]:
            others = dict(cfg, constraints=[x for x in cfg["constraints"] if x is not c])
            gone = [sel for sel in selections(others) if not allowed(cfg, sel)]
            self.assertTrue(gone, c["id"])
            for sel in gone:
                self.assertTrue(all(sel[axis] == value for axis, value in c["when"].items()), (c["id"], sel))
                self.assertFalse(all(sel[axis] == value for axis, value in c["requires"].items()), (c["id"], sel))

# What the everything selection takes beyond its parts: the host files of the full mode, of the everything tier
# and of the exact boundaries, which the full place search reads, and that index in its own dir.
HOST_SUFFIXES = (".host", ".osm_ids")
FULL_SEARCH = "planet/search/full/exact/everything"


class EverythingTest(unittest.TestCase):
    def test_the_everything_preset_takes_the_largest_value_of_every_axis_on_the_planet(self):
        cfg = load_template()
        preset = next(p for p in cfg["presets"] if p["id"] == "everything")
        self.assertEqual(preset["selections"], {"region": "planet", "mode": "full", "quality": "exact",
                                                "poi_tier": "everything", "water": "all-exact", "names": "all"})
        self.assertEqual(list(cfg["axes"]["poi_tier"]["values"])[-1], "everything")
        self.assertNotIn("default", preset)
        self.assertIn("Planet only", preset["description"])

    def test_the_everything_tier_is_built_for_the_planet_beside_full_coverage_exact_boundaries_and_all_names(self):
        cfg = load_template()
        everything = [sel for sel in selections(cfg) if sel["poi_tier"] == "everything"]
        self.assertTrue(everything)
        self.assertEqual({(sel["region"], sel["mode"], sel["quality"], sel["names"]) for sel in everything},
                         {("planet", "full", "exact", "all")})
        self.assertIn("Planet only", cfg["axes"]["poi_tier"]["values"]["everything"]["description"])

    def test_the_everything_selection_takes_its_parts_its_host_files_and_the_full_index(self):
        cfg = load_template()
        preset = next(p for p in cfg["presets"] if p["id"] == "everything")["selections"]
        got = resolve(cfg, preset)
        parts = {}
        for sel in (dict(preset, poi_tier="none", water="none"), dict(preset, poi_tier="all", water="none"),
                    dict(preset, poi_tier="none")):
            parts.update(resolve(cfg, sel))
        own = {p for p in got if p not in parts}
        poi = {f"planet/poi/everything/{n}" for n in
               ["poi_records.bin", "poi_vertices.bin", "poi_cells.bin", "poi_entries.bin", "poi_imp.bin",
                "strings_poi_everything.bin", "poi_meta.json", "strings_layout.json", "names-all/poi_tags.bin",
                "names-all/strings_tags_poi.bin"]}
        chains = {f"planet/chains/exact/everything/{n}_chains.bin" for n in ("search", "place", "admin", "poi")}
        host = {p for p in own if p.endswith(HOST_SUFFIXES)}
        index = {p for p in own if p.startswith(FULL_SEARCH + "/")}
        # Its parts take the all tier's exact dir, a whole POI dir, in place of poi/all.
        curated = {"planet/poi/all/strings_poi.bin", "planet/poi/all/poi_attribution.json"}
        self.assertEqual(own - host - index, poi | chains | curated)
        self.assertEqual({os.path.dirname(p) for p in host},
                         {"planet/full", "planet/poi/everything", "planet/quality/exact"})
        self.assertEqual(sorted(os.path.basename(p) for p in index), sorted(cfg["search_index"]["full"]["files"]))
        self.assertEqual({got[p] for p in index}, {f"full-search/{os.path.basename(p)}" for p in index})
        # poi/all's strings name the curated rows and its credit is theirs; the everything dir's layout lists its
        # own name tier in place of the full mode's.
        self.assertIn("planet/poi/all/strings_poi.bin", got)
        self.assertIn("planet/poi/all/poi_attribution.json", got)
        self.assertNotIn("planet/full/strings_layout.json", got)
        self.assertEqual([p for p in got if p.startswith("planet/poi/all/") and not p.endswith(("strings_poi.bin", "poi_attribution.json"))], [])

    def test_no_other_selection_takes_a_host_file_the_everything_tier_or_a_full_index(self):
        cfg = load_template()
        for sel in selections(cfg):
            got = resolve(cfg, sel)
            theirs = [p for p in got if p.endswith(HOST_SUFFIXES) or "/everything/" in p or "/search/" in p]
            if sel["poi_tier"] != "everything":
                self.assertEqual(theirs, [], sel)

    def test_no_two_files_of_a_selection_go_to_one_place(self):
        cfg = load_template()
        for sel in selections(cfg):
            dests = list(resolve(cfg, sel).values())
            self.assertEqual(len(dests), len(set(dests)), sel)

    def test_the_full_index_is_published_for_the_everything_selection_under_the_search_index_dir(self):
        cfg = load_template()
        full = cfg["search_index"]["full"]
        preset = next(p for p in cfg["presets"] if p["id"] == "everything")["selections"]
        self.assertEqual(full["shipped"], [{k: v for k, v in preset.items() if k != "water"}])
        component = cfg["components"]["full-search.everything"]
        self.assertEqual(component["dir"], "full-search")
        self.assertEqual(component["optional_files"], [f"{{region}}/search/full/exact/everything/{n}" for n in full["files"]])
        self.assertNotIn("files", component)
        self.assertEqual(substitute(cfg["search_index"]["dir"], full["shipped"][0]), FULL_SEARCH)


def by_dir(paths):
    dirs = {}
    for path in paths:
        dirs.setdefault(os.path.dirname(path), set()).add(os.path.basename(path))
    return dirs


class PatchedDirsTest(unittest.TestCase):
    """A client patches each dir it holds files of with that dir's patch (client/src/plan.rs), which reads every old
    file the dir had when the patch was made. So a selection holds all of a dir's files or none. The everything
    tier aside: the nightly builds none of it and no patch covers it (PATCHING.md), and its selection takes poi/all's
    strings and credit alone."""

    def patched(self, cfg):
        return [sel for sel in selections(cfg) if sel["poi_tier"] != "everything"]

    def test_each_selection_holds_every_file_of_each_dir_it_holds_files_of(self):
        cfg = load_template()
        chosen = self.patched(cfg)
        whole = {}
        for sel in chosen:
            for d, names in by_dir(resolve(cfg, sel)).items():
                whole.setdefault(d, set()).update(names)
        for sel in chosen:
            for d, names in by_dir(resolve(cfg, sel)).items():
                self.assertEqual(sorted(whole[d] - names), [], (sel, d))

    def test_exact_boundaries_take_a_poi_tiers_exact_dir_in_place_of_the_tier_dir(self):
        cfg = load_template()
        for sel in self.patched(cfg):
            # Cities' landmarks are admin-minimal/poi/, of simplified boundaries alone (its own test).
            if sel["poi_tier"] in ("none", "landmarks"):
                continue
            dirs = by_dir(resolve(cfg, sel))
            tier, exact = f"{sel['region']}/poi/{sel['poi_tier']}", f"{sel['region']}/poi/{sel['poi_tier']}/exact"
            held, other = (exact, tier) if sel["quality"] == "exact" else (tier, exact)
            self.assertNotIn(other, dirs, sel)
            self.assertTrue({"poi_records.bin", "poi_vertices.bin", "poi_cells.bin", "poi_entries.bin",
                             "strings_poi.bin", "poi_meta.json"} <= dirs[held], sel)


class AttributionTest(unittest.TestCase):
    def test_every_component_of_data_is_credited(self):
        cfg = load_template()
        entries = cfg["attribution"]
        for cid, component in cfg["components"].items():
            if not component.get("files") and not component.get("variants"):
                continue
            credited = [e["id"] for e in entries if any(fnmatch.fnmatchcase(cid, p) for p in e["applies_to"])]
            self.assertIn("osm", credited, cid)

    def test_marine_regions_is_credited_wherever_water_is_taken(self):
        entries = {e["id"]: e for e in load_template()["attribution"]}
        marine = entries["marine-regions"]
        self.assertEqual(marine["licence"], "CC BY 4.0")
        self.assertEqual(marine["licence_url"], "https://creativecommons.org/licenses/by/4.0/")
        self.assertIn("The intersect of the Exclusive Economic Zones and IHO sea areas, version 5", marine["text"])
        self.assertIn("https://doi.org/10.14284/699", marine["text"])
        self.assertTrue(any(n.startswith("Changes: ") for n in marine["notices"]))
        for value in WATER_DIRS:
            self.assertTrue(any(fnmatch.fnmatchcase(f"water.{value}", p) for p in marine["applies_to"]), value)
        self.assertFalse(any(fnmatch.fnmatchcase("water.none", p) for p in marine["applies_to"]))
        self.assertFalse(any(fnmatch.fnmatchcase("mode.full", p) for p in marine["applies_to"]))

    def test_the_marine_regions_changes_tell_where_the_water_they_leave_out_goes(self):
        marine = {e["id"]: e for e in load_template()["attribution"]}["marine-regions"]
        (changes,) = [n for n in marine["notices"] if n.startswith("Changes: ")]
        self.assertIn("coastal water the sea areas leave out given to the nearest sea area", changes)

    def test_a_water_dir_credits_marine_regions_as_the_template_does(self):
        with open(os.path.join(WATER_DIR_WITH_A_SEA, "attribution.json")) as f:
            written = {e["id"]: e for e in json.load(f)}
        marine = {e["id"]: e for e in load_template()["attribution"]}["marine-regions"]
        self.assertEqual(written["marine-regions"], {k: v for k, v in marine.items() if k != "applies_to"})

    def test_each_entry_has_what_a_credit_shows(self):
        for e in load_template()["attribution"]:
            for key in ("id", "text", "url", "licence", "notices", "applies_to"):
                self.assertIn(key, e, e.get("id"))


if __name__ == "__main__":
    unittest.main()
