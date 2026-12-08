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
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_search_indexes as indexes
from compress_index import child_seconds, index_files, sha256
from scratch_ledger import Admission, Ledger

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
REGIONAL_INPUTS = {"place_nodes.bin", "place_hidden.bin", "admin_polygons.bin", "admin_own_names.bin", "poi_records.bin",
                   "strings_core.bin", "strings_poi.bin", "strings_tags_core.bin", "strings_tags_poi.bin"}
REGIONAL_FIXED_BYTES = 1 << 20
# Damp shared headers while preserving the geographic signal in sparse polygon name tables.
REGIONAL_SHARE_OFFSET = 256 << 10
REGIONAL_MARGIN_NUMERATOR = 5
REGIONAL_MARGIN_DENOMINATOR = 4
PORTABLE_CORE_FIELDS = ("entities", "terms", "postings", "bytes", "dataset")

# Background measurements take the CPU time the night's other work leaves (idle priority on the job's
# CPUs), one build per DEVICE_JOB_DIVISOR CPUs of its budget at once.
DEVICE_JOB_DIVISOR = 4
# A build holds its staged index and its sort files until it ends. A selection without a figure in the
# previous catalog is admitted at the largest planet build's, with headroom: planet Max measured
# 1,544,153,827 index and 3,739,899,399 scratch bytes on 2026-10-19.
DEVICE_BUILD_BOUND_KIB = 6 << 20
# A previous night's figure, grown by a quarter for data added since.
PREVIOUS_MARGIN_NUMERATOR = 5
PREVIOUS_MARGIN_DENOMINATOR = 4
POLL_SECONDS = 0.2
LEDGER_HOLDER = "device"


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


def portable_bytes(directory, files, dataset):
    """Installed bytes of a shipped core in its device form, or None when it was built from other files than
    `dataset` (basename -> sha256 of the selection's flat set)."""
    meta = json.loads((directory / "search_meta.json").read_bytes())
    core = meta["core"]
    built_from = core.get("dataset")
    if not isinstance(built_from, dict) or any(dataset.get(name) != digest for name, digest in built_from.items()):
        return None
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


class Task:
    """One device build of a selection's flat input set."""

    def __init__(self, key, label, paths, need_kib, limit):
        self.key = key
        self.label = label
        self.paths = paths
        self.need_kib = need_kib
        self.limit = limit


class Child:
    """A running measure-device process in a session of its own, with its private dataset links and index."""

    def __init__(self, out, binary, task):
        self.task = task
        self.directory = Path(tempfile.mkdtemp(prefix="device-search-"))
        self.stdout = tempfile.TemporaryFile()
        try:
            indexes.link_set(out, task.paths, (), self.directory / "dataset")
            cmd = [binary, "measure-device", self.directory / "dataset", self.directory / "index"]
            self.proc = subprocess.Popen(cmd, stdout=self.stdout, start_new_session=True)
        except BaseException:
            self.close()
            raise
        self.deadline = time.monotonic() + task.limit

    def fail(self, why):
        return ValueError(f"Could not measure device search for {self.task.label}: {why}")

    def poll(self):
        """The measurement once the build ends, None while it runs. A failed build, or one past its deadline (killed
        and reaped), raises ValueError."""
        status = self.proc.poll()
        if status is None:
            if time.monotonic() < self.deadline:
                return None
            self.kill()
            raise self.fail(f"still running after {self.task.limit:.0f}s, killed")
        if status != 0:
            raise self.fail(f"exit status {status}")
        self.stdout.seek(0)
        try:
            return checked(json.loads(self.stdout.read()))
        except ValueError as error:
            raise self.fail(error) from error

    def kill(self):
        try:
            os.killpg(self.proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        self.proc.wait()

    def close(self):
        self.stdout.close()
        shutil.rmtree(self.directory, ignore_errors=True)


def measure_all(out, binary, tasks, slots, ledger, poll=POLL_SECONDS):
    """Each task's measurement, keyed by task.key. Up to `slots` builds run at once, each only while the ledger
    admits its scratch. The first failure kills and reaps the running builds and leaves the queued ones unstarted."""
    queued = list(tasks)
    running = []
    results = {}
    try:
        while queued or running:
            while queued and len(running) < slots:
                task = queued[0]
                verdict = ledger.claim(task.need_kib)
                if verdict is Admission.NEVER:
                    raise ValueError(f"Could not measure device search for {task.label}: it needs {task.need_kib} KiB "
                                     f"of scratch, more than the volume has free less a reserve of {ledger.reserve_kib} KiB")
                if verdict is Admission.WAIT:
                    break
                queued.pop(0)
                try:
                    running.append(Child(out, binary, task))
                except BaseException:
                    ledger.release(task.need_kib)
                    raise
            for child in list(running):
                result = child.poll()
                if result is None:
                    continue
                running.remove(child)
                child.close()
                ledger.release(child.task.need_kib)
                results[child.task.key] = result
            if queued or running:
                time.sleep(poll)
    finally:
        for child in running:
            child.kill()
            child.close()
            ledger.release(child.task.need_kib)
    return results


def deadline_seconds(paths, files):
    """How long a build of these inputs runs before it counts as stalled: the compressor's child deadline for the
    bytes the search reads."""
    return child_seconds(sum(files[p]["size_raw"] for p in paths if os.path.basename(p) not in REVERSE_ONLY))


def previous_need_kib(previous, key):
    """KiB a build holds at its peak, from the previous catalog's figure for the selection or the planet bound."""
    try:
        budget = checked(previous[key])
    except (KeyError, TypeError, ValueError):
        return DEVICE_BUILD_BOUND_KIB
    total = (budget["search_bytes"] + budget["search_scratch"]) * PREVIOUS_MARGIN_NUMERATOR
    return -(-total // (PREVIOUS_MARGIN_DENOMINATOR * 1024))


def previous_budgets(path):
    """The search_budgets table of the previous night's catalog, or none."""
    try:
        table = json.loads(Path(path).read_bytes()).get("search_budgets")
        validate(table)
        return table
    except (OSError, AttributeError, ValueError):
        return {}


def measure_aggregate(cfg, out, aggregate, binary, jobs, ledger=None, previous=None):
    files = cfg["files"]
    previous = previous or {}
    ledger = ledger or Ledger(None, LEDGER_HOLDER, tempfile.gettempdir())
    unique = {signature(paths, files): (sel, paths) for sel, paths in selections(cfg, aggregate, files)}

    def task(key):
        sel, paths = unique[key]
        label = "/".join(sel[a] for a in ("region",) + indexes.AXES)
        return Task(key, label, paths, previous_need_kib(previous, label), deadline_seconds(paths, files))

    # Start long single-threaded cores first so they do not form a tail behind short format 3 builds.
    def build_cost(key):
        paths = unique[key][1]
        uses_core = any(os.path.basename(p) == CORE_CHAINS for p in paths)
        return uses_core, sum(weights(paths, files).values())

    order = sorted(unique, key=build_cost, reverse=True)
    print(f"Measuring {len(unique)} device search indexes for {aggregate}", flush=True)
    measured = measure_all(out, binary, [task(key) for key in order], jobs, ledger)
    return {key: measured[key] for key in order}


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
                    # A later path's file takes a shared name, as on the device (link_set).
                    dataset = {os.path.basename(p): files[p]["sha256"] for p in paths}
                    shipped = portable_bytes(Path(out) / directory, search["files"], dataset)
                    if shipped is not None:
                        budget["search_bytes"] = shipped
            table[f"{region}/{key}"] = checked(budget)
    print(f"Published {len(table)} device search budgets in {time.monotonic() - start:.1f}s", flush=True)
    return dict(sorted(table.items()))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Measure device indexes from a completed raw build")
    parser.add_argument("out", type=Path)
    parser.add_argument("binary")
    parser.add_argument("result", type=Path)
    parser.add_argument("--aggregate-region", default="planet")
    parser.add_argument("--scratch-ledger", default="", help="claims shared with the patch scheduler")
    parser.add_argument("--scratch-reserve-kib", type=int, default=0, help="room other writers may still take")
    parser.add_argument("--previous-catalog", default="", help="the previous night's configurations.json")
    args = parser.parse_args()
    cfg = json.loads((args.out / "configurations.json").read_bytes())
    cpus = indexes.cpu_budget()
    cfg["files"] = aggregate_files(cfg, args.out, args.aggregate_region, cpus)
    ledger = Ledger(args.scratch_ledger, LEDGER_HOLDER, tempfile.gettempdir(), args.scratch_reserve_kib)
    try:
        result = measure_aggregate(cfg, args.out, args.aggregate_region, args.binary,
                                   max(1, cpus // DEVICE_JOB_DIVISOR), ledger, previous_budgets(args.previous_catalog))
    finally:
        ledger.close()
    partial = Path(str(args.result) + ".part")
    partial.write_text(json.dumps(result))
    partial.replace(args.result)
