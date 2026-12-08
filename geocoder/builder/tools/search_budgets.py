"""Device search footprints in logical bytes, keyed by region/mode/quality/poi_tier/names.

Only the aggregate extract gets extra index builds. Water lives outside either search engine's
inputs. Format 3 writes places and POI outputs separately, but holds both sets of sort runs during
the places merge. A core shares its entity, dictionary, postings and membership tables. Therefore
measure the combination for Custom as well. Identical effective search files share one measurement.
"""
import argparse
import hashlib
import itertools
import json
import os
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_search_indexes as indexes
from compress_index import index_files, sha256

FIELDS = ("search_bytes", "search_scratch")
JS_INTEGER_LIMIT = 1 << 53
CORE_CHAINS = "search_chains.bin"

# Format 3 reads place/admin/POI records. These reverse-only files never enter its sources or
# its dataset fingerprint. Keep unknown files in the identity.
REVERSE_ONLY = {"geo_cells.bin", "geo_entries.bin", "street_ways.bin", "street_nodes.bin", "way_parents.bin",
                "way_postcodes.bin", "strings_street.bin", "strings_addr.bin", "strings_postcode.bin", "attribution.json",
                "addr_points.bin", "addr_vertices.bin", "addr_index.bin", "addr_postcodes.bin", "addr_cities.bin",
                "interp_nodes.bin", "interp_ways.bin", "interp_postcodes.bin", "postcode_centroids.bin",
                "postcode_centroid_cells.bin", "postcode_grid.bin", "postal_cities.bin"}
# Features, primary names and alternate-name bundles can have very different geographic densities.
REGIONAL_INPUTS = {"place_nodes.bin", "admin_polygons.bin", "admin_own_names.bin", "poi_records.bin", "strings_core.bin",
                   "strings_poi.bin", "strings_tags_core.bin", "strings_tags_poi.bin"}
REGIONAL_FIXED_BYTES = 1 << 20
# Damp shared headers while preserving the geographic signal in sparse polygon name tables.
REGIONAL_SHARE_OFFSET = 256 << 10
REGIONAL_MARGIN_NUMERATOR = 5
REGIONAL_MARGIN_DENOMINATOR = 4
PORTABLE_CORE_FIELDS = ("entities", "terms", "postings", "bytes", "dataset")
# Background measurements take the CPU time the night's other work leaves (idle priority on the job's
# CPUs), one build per DEVICE_JOB_DIVISOR CPUs of its budget at once.
DEVICE_JOB_DIVISOR = 4


def checked(value):
    if not isinstance(value, dict) or set(value) != set(FIELDS) or any(
            type(value[k]) != int or not 0 <= value[k] <= JS_INTEGER_LIMIT for k in FIELDS):
        raise ValueError(f"Invalid device search budget: {value!r}")
    return value


def validate(table):
    if not isinstance(table, dict):
        raise ValueError("Invalid search_budgets")
    for key, budget in table.items():
        axes = key.split("/")
        if len(axes) != len(indexes.AXES) + 1 or not all(axes):
            raise ValueError(f"Invalid search budget key: {key}")
        checked(budget)


def project(whole_bytes, whole_inputs, regional_inputs):
    scaled = 0
    for name, size in regional_inputs.items():
        if size:
            total = whole_inputs.get(name, 0)
            if not total:
                raise ValueError(f"Missing aggregate search input {name}")
            numerator = whole_bytes * size * REGIONAL_MARGIN_NUMERATOR
            denominator = (total + REGIONAL_SHARE_OFFSET) * REGIONAL_MARGIN_DENOMINATOR
            scaled = max(scaled, (numerator + denominator - 1) // denominator)
    return scaled + REGIONAL_FIXED_BYTES


def portable_bytes(directory, files):
    meta = json.loads((directory / "search_meta.json").read_bytes())
    core = meta["core"]
    meta["core"] = {k: core[k] for k in PORTABLE_CORE_FIELDS}
    sizes = {f: (directory / f).stat().st_size for f in files if f != "search_meta.json"}
    if sizes != core["bytes"]:
        raise ValueError(f"Shipped core size mismatch in {directory}")
    return sum(sizes.values()) + len(json.dumps(meta, indent=2, sort_keys=True, ensure_ascii=False).encode())


def identity(paths, files):
    named = [(os.path.basename(p), files[p]["sha256"]) for p in paths]
    # CoreRecords::string_directory_bytes includes the reverse string tiers in the device sort
    # budget. Match the complete flat set for a core, even when two finished indexes are identical.
    if any(name == CORE_CHAINS for name, _ in named):
        return tuple(sorted(named))
    return tuple(sorted(pair for pair in named if pair[0] not in REVERSE_ONLY))


def selections(cfg, region, files):
    for values in itertools.product(*(cfg["axes"][axis]["values"] for axis in indexes.AXES)):
        sel = dict(zip(indexes.AXES, values), region=region, water="none")

        def matches(when):
            return all(sel[k] == v for k, v in when.items())

        if any(matches(c["when"]) and not matches(c["requires"]) for c in cfg.get("constraints", [])):
            continue
        paths, optional = indexes.resolve(cfg, sel)
        if not paths or any(p not in files for p in paths if p not in optional):
            continue  # Regional extracts need not contain every component.
        yield sel, [p for p in paths if p in files]


def measure(out, binary, paths):
    with tempfile.TemporaryDirectory(prefix="device-search-") as directory:
        root = Path(directory)
        indexes.link_set(out, paths, (), root / "dataset")
        result = subprocess.run([binary, "measure-device", root / "dataset", root / "index"],
                                check=True, stdout=subprocess.PIPE, text=True)
        return checked(json.loads(result.stdout))


def weights(paths, files):
    return {os.path.basename(p): files[p]["size_raw"] for p in paths if os.path.basename(p) in REGIONAL_INPUTS}


def signature(paths, files):
    return hashlib.sha256(json.dumps(identity(paths, files), separators=(",", ":")).encode()).hexdigest()


def aggregate_files(cfg, out, aggregate, jobs):
    # Only immutable aggregate inputs enter the background read; shipped cores are still being written.
    paths = {str(Path(p).relative_to(out)) for p in index_files(Path(out) / aggregate, search=False)}
    needed = sorted({p for _, selected in selections(cfg, aggregate, paths) for p in selected})

    def describe(path):
        src = Path(out) / path
        return {"size_raw": src.stat().st_size, "sha256": sha256(src)}

    with ThreadPoolExecutor(max_workers=jobs) as pool:
        return dict(zip(needed, pool.map(describe, needed)))


def measure_aggregate(cfg, out, aggregate, binary, jobs):
    files = cfg["files"]
    unique = {signature(paths, files): (sel, paths) for sel, paths in selections(cfg, aggregate, files)}

    def build(job):
        sel, paths = job
        label = "/".join(sel[a] for a in ("region",) + indexes.AXES)
        try:
            return measure(out, binary, paths)
        except (ValueError, OSError, subprocess.CalledProcessError) as error:
            raise ValueError(f"Could not measure device search for {label}: {error}") from error

    # Start long single-threaded cores first so they do not form a tail behind short format 3 builds.
    def build_cost(key):
        paths = unique[key][1]
        uses_core = any(os.path.basename(p) == CORE_CHAINS for p in paths)
        return uses_core, sum(weights(paths, files).values())

    order = sorted(unique, key=build_cost, reverse=True)
    print(f"Measuring {len(unique)} device search indexes for {aggregate}", flush=True)
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        return dict(zip(order, pool.map(build, (unique[key] for key in order))))


def publish(cfg, out, aggregate, binary, jobs, *, measured=None):
    start = time.monotonic()
    files = cfg["files"]
    aggregate_rows = list(selections(cfg, aggregate, files))
    if measured is None:
        measured = measure_aggregate(cfg, out, aggregate, binary, jobs)
    expected = {signature(paths, files) for _, paths in aggregate_rows}
    if not isinstance(measured, dict) or measured.keys() != expected:
        raise ValueError("Device measurements do not match the complete aggregate input")
    for budget in measured.values():
        checked(budget)
    sources = {}
    table = {}
    for sel, paths in aggregate_rows:
        key = "/".join(sel[a] for a in indexes.AXES)
        budget = measured[signature(paths, files)]
        sources[key] = (budget, weights(paths, files))
        table[f"{aggregate}/{key}"] = budget

    search = cfg["search_index"]
    for region in cfg["axes"]["region"]["values"]:
        if region == aggregate:
            continue
        for sel, paths in selections(cfg, region, files):
            key = "/".join(sel[a] for a in indexes.AXES)
            exact = measured.get(signature(paths, files))
            if exact is not None:
                table[f"{region}/{key}"] = exact
                continue
            base, inputs = sources[key]
            regional = weights(paths, files)
            budget = {field: project(base[field], inputs, regional) for field in FIELDS}
            if any(all(sel[k] == v for k, v in spec.items()) for spec in search["shipped"]):
                directory = indexes.substitute(search["dir"], sel)
                if all(f"{directory}/{name}" in files for name in search["files"]):
                    budget["search_bytes"] = portable_bytes(Path(out) / directory, search["files"])
            table[f"{region}/{key}"] = checked(budget)
    print(f"Published {len(table)} device search budgets in {time.monotonic() - start:.1f}s", flush=True)
    return dict(sorted(table.items()))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Measure device indexes from a completed raw build")
    parser.add_argument("out", type=Path)
    parser.add_argument("binary")
    parser.add_argument("result", type=Path)
    parser.add_argument("--aggregate-region", default="planet")
    args = parser.parse_args()
    cfg = json.loads((args.out / "configurations.json").read_bytes())
    cpus = indexes.cpu_budget()
    cfg["files"] = aggregate_files(cfg, args.out, args.aggregate_region, cpus)
    result = measure_aggregate(cfg, args.out, args.aggregate_region, args.binary, max(1, cpus // DEVICE_JOB_DIVISOR))
    partial = Path(str(args.result) + ".part")
    partial.write_text(json.dumps(result))
    partial.replace(args.result)
