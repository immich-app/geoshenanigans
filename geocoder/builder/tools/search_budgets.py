"""Device search footprints in logical bytes, keyed by region/mode/quality/poi_tier/names.

Every region's selections are built as on a device, the aggregate extract's with the rest. Water lives
outside either search engine's inputs. Format 3 writes places and POI outputs separately, but holds
both sets of sort runs during the places merge. A core shares its entity, dictionary, postings and
membership tables. Therefore measure the combination for Custom as well. Identical effective search
files share one measurement. A regional selection whose build fails, or has not ended a while after
compression (REGIONAL_SECONDS_AFTER_COMPRESSION), keeps a projection from the aggregate's figure; the
aggregate's own have none, so their failure fails the publication.
"""
import argparse
import hashlib
import itertools
import json
import os
import re
import shutil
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

# Background measurements take the CPU time the night's other work leaves (their builds and the hashing of their
# inputs at idle priority on the job's CPUs), one build per DEVICE_JOB_DIVISOR CPUs of its budget at once while
# compression runs, then one per CPU. Fewer at once while the night's foreground holds the CPUs keeps the long
# cores ahead of the many short builds that would otherwise share the CPU time it leaves.
DEVICE_JOB_DIVISOR = 4
# Once compression has ended it waits for the measurements up to its --late-search-timeout (3600 s in the nightly),
# then writes the catalog without any. The regional builds stop half that after it ended, their rows keeping the
# projection, so that however many of them hang, the aggregate's builds and the publication end inside the wait.
REGIONAL_SECONDS_AFTER_COMPRESSION = 1800
# Per byte of REGIONAL_INPUTS a core takes about three times a format 3 build's CPU time: a median 319 against
# 111 s/GB over every regional build of 2026-10-20.
CORE_COST_FACTOR = 3
# A build holds its staged index and its sort files until it ends. A selection without a figure in the
# previous catalog is admitted at the largest planet build's, with headroom: planet Max measured
# 1,544,153,827 index and 3,739,899,399 scratch bytes on 2026-10-19.
DEVICE_BUILD_BOUND_KIB = 6 << 20
# A previous night's figure, grown by a quarter for data added since.
PREVIOUS_MARGIN_NUMERATOR = 5
PREVIOUS_MARGIN_DENOMINATOR = 4
POLL_SECONDS = 0.2
CLOCK_TICKS = os.sysconf("SC_CLK_TCK")
IDLE_PRIORITY = os.sched_param(0)
LEDGER_HOLDER = "device"
# The kernel's highest oom_score_adj (OOM_SCORE_ADJ_MAX, linux/oom.h): a process that has it is the first the kernel
# ends when memory runs out. Any process may raise its own.
OOM_SCORE_ADJ_MAX = 1000
# Format 3 sizes its sort runs by the device's memory cap: a quarter of a cap of 64 MiB or less, down to
# place-search's LEAN_MIN_RUN_BUDGET_MB (8 MiB) at 32 MiB. Smaller runs can cross the merge's fan-in and add a
# merge pass while their inputs are still on disk. Its scratch is measured with no cap and at 32 MiB; a core
# ignores the cap. While no sort spills over twice its fan-in at 32 MiB, a merge pass at a larger budget
# rewrites a smaller share of fewer runs, so those two bound every budget. Past that, a larger budget can
# rewrite more, and each whole-MiB budget between is measured too.
LEAN_DEVICE_CAP_BYTES = 32 << 20
WIDE_MERGE_RATIO = 2
INTERMEDIATE_DEVICE_CAPS = tuple(mib << 20 for mib in range(36, 65, 4))
MERGE_PLAN = re.compile(r"sort \S+: (\d+) runs \(fan-in (\d+)\)")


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


def idle():
    """Moves the calling thread to idle priority (SCHED_IDLE), where it runs only on CPU time no other work wants. The
    thread that takes the scratch ledger's lock, which the patch scheduler waits for, stays where it is."""
    os.sched_setscheduler(0, os.SCHED_IDLE, IDLE_PRIORITY)


def build_process():
    """Readies a device build before it starts: idle priority, and the first process the kernel ends should memory
    run out. A build whose memory runs away then fails as any other (a regional one keeps the projection), rather than
    a patch job beside it, which would hold far more."""
    idle()
    with open("/proc/self/oom_score_adj", "w") as f:
        f.write(str(OOM_SCORE_ADJ_MAX))


def search_files(cfg, out, jobs):
    """The size and SHA-256 of every file a region's selection reads."""
    # Only immutable inputs enter the background read; shipped cores are still being written.
    paths = {str(Path(p).relative_to(out)) for p in index_files(Path(out), search=False)}
    needed = sorted({p for region in cfg["axes"]["region"]["values"]
                     for _, selected in selections(cfg, region, paths) for p in selected})

    def describe(path):
        src = Path(out) / path
        return {"size_raw": src.stat().st_size, "sha256": sha256(src)}

    with ThreadPoolExecutor(max_workers=jobs, initializer=idle) as pool:
        return dict(zip(needed, pool.map(describe, needed)))


class Task:
    """One device build of a selection's flat input set, as on a device with `memory_cap` (None: no cap). A failed
    build that is not `required` leaves its selection to a fallback; a required one fails the run."""

    def __init__(self, key, label, paths, need_kib, limit, memory_cap=None, required=True):
        self.key = key
        self.label = label if memory_cap is None else f"{label} under a {memory_cap >> 20} MiB cap"
        self.paths = paths
        self.need_kib = need_kib
        self.limit = limit
        self.memory_cap = memory_cap
        self.required = required


class Slots:
    """How many builds may run at once: `narrow`, or `wide` once the file `wide_after` exists."""

    def __init__(self, narrow, wide, wide_after):
        self.narrow = narrow
        self.wide = wide
        self.wide_after = wide_after

    def __call__(self):
        return self.wide if self.wide_after and os.path.exists(self.wide_after) else self.narrow


def device_slots(cpus, wide_after):
    """A build per DEVICE_JOB_DIVISOR CPUs of the budget, and one per CPU once `wide_after` exists: compression has
    ended (compress_index.py --late-budgets)."""
    return Slots(max(1, cpus // DEVICE_JOB_DIVISOR), cpus, wide_after)


def regional_deadline(marker, seconds=None):
    """Whether the builds that are not required are out of time: `seconds` (REGIONAL_SECONDS_AFTER_COMPRESSION) have
    passed since compression wrote the file `marker` as it ended (compress_index.py --late-budgets)."""
    def passed():
        try:
            written = os.stat(marker).st_mtime
        except OSError:
            return False
        return time.time() - written >= (REGIONAL_SECONDS_AFTER_COMPRESSION if seconds is None else seconds)
    return passed


def usage(pid):
    """Process `pid`'s CPU seconds, its ended threads' included, and whether a thread of it is runnable: running or
    waiting for a CPU."""
    with open(f"/proc/{pid}/stat") as f:
        fields = f.read().rsplit(")", 1)[1].split()
    cpu = (int(fields[11]) + int(fields[12])) / CLOCK_TICKS
    for tid in os.listdir(f"/proc/{pid}/task"):
        try:
            with open(f"/proc/{pid}/task/{tid}/stat") as f:
                if f.read().rsplit(")", 1)[1].split()[0] == "R":
                    return cpu, True
        except OSError:
            continue
    return cpu, False


class Child:
    """A running measure-device process with its private dataset links and index. It stays in this process's group,
    which place_search_indexes.sh ends once this process has ended."""

    def __init__(self, out, binary, task):
        self.task = task
        self.directory = Path(tempfile.mkdtemp(prefix="device-search-"))
        self.stdout = tempfile.TemporaryFile()
        self.stderr = tempfile.TemporaryFile()
        try:
            indexes.link_set(out, task.paths, (), self.directory / "dataset")
            cmd = [binary, "measure-device", self.directory / "dataset", self.directory / "index"]
            if task.memory_cap is not None:
                cmd += ["--memory-cap", str(task.memory_cap)]
            self.proc = subprocess.Popen(cmd, stdout=self.stdout, stderr=self.stderr, preexec_fn=build_process)
        except BaseException:
            self.close()
            raise
        self.looked = time.monotonic()
        self.cpu = 0.0
        self.ran = 0.0

    def ran_seconds(self):
        """Seconds the build has run or been blocked, as of this look; those it was runnable but waiting for a CPU,
        which the night's other work holds ahead of it, do not count. Between two looks it ran its CPU time while a
        thread is runnable at the second, else it was blocked throughout (a stall counts)."""
        now = time.monotonic()
        try:
            cpu, runnable = usage(self.proc.pid)
        except OSError:
            cpu, runnable = self.cpu, False
        self.ran += min(now - self.looked, cpu - self.cpu) if runnable else now - self.looked
        self.looked, self.cpu = now, cpu
        return self.ran

    def fail(self, why):
        return ValueError(f"Could not measure device search for {self.task.label}: {why}")

    def poll(self):
        """The measurement once the build ends, None while it runs. A failed build, or one past its deadline in
        ran_seconds (killed and reaped), raises ValueError."""
        status = self.proc.poll()
        if status is None:
            if self.ran_seconds() < self.task.limit:
                return None
            self.kill()
            raise self.fail(f"still running after {self.task.limit:.0f}s, waits for a CPU aside, killed")
        self.stderr.seek(0)
        report = self.stderr.read().decode(errors="replace").strip()
        if status != 0:
            raise self.fail(f"exit status {status}: {report[-1000:]}")
        print(f"{self.task.label}: {'; '.join(report.splitlines())}", flush=True)
        # The most runs any sort spilled, as a multiple of its merge's fan-in.
        self.widest = max((int(runs) / int(fan_in) for runs, fan_in in MERGE_PLAN.findall(report)), default=0)
        self.stdout.seek(0)
        try:
            return checked(json.loads(self.stdout.read()))
        except ValueError as error:
            raise self.fail(error) from error

    def kill(self):
        self.proc.kill()
        self.proc.wait()

    def close(self):
        self.stdout.close()
        self.stderr.close()
        shutil.rmtree(self.directory, ignore_errors=True)


def fall_back(task, error):
    """Logs a failed build that is not required, whose selection keeps the projection; raises a required one's error."""
    if task.required:
        raise error
    print(f"{error}; its rows keep the projection", flush=True)


def measure_all(out, binary, tasks, slots, ledger, widest=None, poll=POLL_SECONDS, out_of_time=None):
    """Each task's measurement, keyed by task.key, and in `widest` the most runs a sort of it spilled as a multiple of
    its fan-in. Up to `slots` builds run at once (a number, or a callable asked each time a build could start), each
    only while the ledger admits its scratch. A build that is not required and fails, cannot start or can never have
    its scratch is logged and left out, as is every one still running or queued once `out_of_time` (a callable) says
    so: those running are killed and reaped. The first failure of a required one kills and reaps the running builds
    and leaves the queued ones unstarted."""
    widest = {} if widest is None else widest
    queued = list(tasks)
    running = []
    results = {}
    try:
        while queued or running:
            if out_of_time is not None and out_of_time():
                for task in [t for t in queued if not t.required]:
                    queued.remove(task)
                    fall_back(task, ValueError(f"Could not measure device search for {task.label}: out of time, "
                                               "not started"))
                for child in [c for c in running if not c.task.required]:
                    running.remove(child)
                    child.kill()
                    child.close()
                    ledger.release(child.task.need_kib)
                    fall_back(child.task, child.fail("out of time, killed"))
            while queued and len(running) < (slots() if callable(slots) else slots):
                task = queued[0]
                verdict = ledger.claim(task.need_kib)
                if verdict is Admission.NEVER:
                    queued.pop(0)
                    fall_back(task, ValueError(
                        f"Could not measure device search for {task.label}: it needs {task.need_kib} KiB of scratch, "
                        f"more than the volume has free less a reserve of {ledger.reserve_kib} KiB"))
                    continue
                if verdict is Admission.WAIT:
                    break
                queued.pop(0)
                try:
                    running.append(Child(out, binary, task))
                except BaseException as error:
                    ledger.release(task.need_kib)
                    if task.required or not isinstance(error, OSError):
                        raise
                    fall_back(task, ValueError(f"Could not measure device search for {task.label}: {error}"))
            for child in list(running):
                try:
                    result = child.poll()
                except ValueError as error:
                    running.remove(child)
                    child.close()
                    ledger.release(child.task.need_kib)
                    fall_back(child.task, error)
                    continue
                if result is None:
                    continue
                running.remove(child)
                child.close()
                ledger.release(child.task.need_kib)
                results[child.task.key] = result
                widest[child.task.key] = child.widest
            if queued or running:
                time.sleep(poll)
    finally:
        for child in running:
            child.kill()
            child.close()
            ledger.release(child.task.need_kib)
    return results


def deadline_seconds(paths, files):
    """How long a build of these inputs runs, waits for a CPU aside, before it counts as stalled: the compressor's
    child deadline for the bytes the search reads."""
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


def measure_catalog(cfg, out, aggregate, binary, slots, ledger=None, previous=None, out_of_time=None):
    """The measurement of each distinct selection of every region, keyed by its signature. A regional selection a
    build of failed, or had not ended once `out_of_time` (regional_deadline's) said so, is left out; a failed build of
    the aggregate's raises ValueError."""
    files = cfg["files"]
    previous = previous or {}
    ledger = ledger or Ledger(None, LEDGER_HOLDER, tempfile.gettempdir())
    regions = [aggregate] + [r for r in cfg["axes"]["region"]["values"] if r != aggregate]
    unique = {}
    for region in regions:
        for sel, paths in selections(cfg, region, files):
            unique.setdefault(signature(paths, files), (sel, paths))
    required = {signature(paths, files) for _, paths in selections(cfg, aggregate, files)}

    def uses_core(key):
        return any(os.path.basename(p) == CORE_CHAINS for p in unique[key][1])

    def tasks(key):
        sel, paths = unique[key]
        label = "/".join(sel[a] for a in ("region",) + indexes.AXES)
        caps = (None,) if uses_core(key) else (None, LEAN_DEVICE_CAP_BYTES)
        return [Task((key, cap), label, paths, previous_need_kib(previous, label), deadline_seconds(paths, files), cap,
                     key in required) for cap in caps]

    # One queue for every region, the longest build first, so that no long single-threaded core forms a tail
    # behind the short format 3 builds.
    def build_cost(key):
        return sum(weights(unique[key][1], files).values()) * (CORE_COST_FACTOR if uses_core(key) else 1)

    order = sorted(unique, key=build_cost, reverse=True)
    queue = [t for key in order for t in tasks(key)]
    print(f"Measuring {len(unique)} device search indexes for {len({sel['region'] for sel, _ in unique.values()})} "
          f"regions in {len(queue)} builds", flush=True)
    widest = {}
    measured = measure_all(out, binary, queue, slots, ledger, widest, out_of_time=out_of_time)
    wide = [t for t in queue if t.memory_cap == LEAN_DEVICE_CAP_BYTES and widest.get(t.key, 0) > WIDE_MERGE_RATIO]
    if wide:
        print(f"Measuring every budget of {len(wide)} selections whose runs exceed {WIDE_MERGE_RATIO}x the fan-in",
              flush=True)
        wide = [Task((t.key[0], cap), t.label.split(" ")[0], t.paths, t.need_kib, t.limit, cap, t.required)
                for t in wide for cap in INTERMEDIATE_DEVICE_CAPS]
        measured.update(measure_all(out, binary, wide, slots, ledger, out_of_time=out_of_time))
    # The figures cover every device: the largest of each field over the caps a selection was built under. A
    # selection with a build missing has none.
    builds = {}
    for task in queue + wide:
        builds.setdefault(task.key[0], []).append(measured.get(task.key))
    return {key: {field: max(budget[field] for budget in builds[key]) for field in FIELDS}
            for key in order if None not in builds[key]}


def publish(cfg, out, aggregate, binary, jobs, *, measured=None):
    """Every region's search_budgets rows from `measured` (measure_catalog's), measured here when None. A regional
    row without a measurement is projected from the aggregate's figure, and logged. A shipped regional core gives
    its exact installed bytes."""
    start = time.monotonic()
    files = cfg["files"]
    rows = {region: list(selections(cfg, region, files)) for region in cfg["axes"]["region"]["values"]}
    if measured is None:
        measured = measure_catalog(cfg, out, aggregate, binary, jobs)
    required = {signature(paths, files) for _, paths in rows[aggregate]}
    known = {signature(paths, files) for region_rows in rows.values() for _, paths in region_rows}
    if not isinstance(measured, dict) or not required <= measured.keys() <= known:
        raise ValueError("Device measurements do not match the complete aggregate input and this build's regions")
    for budget in measured.values():
        checked(budget)
    sources = {}
    table = {}
    for sel, paths in rows[aggregate]:
        key = "/".join(sel[a] for a in indexes.AXES)
        budget = measured[signature(paths, files)]
        sources[key] = (budget, weights(paths, files))
        table[f"{aggregate}/{key}"] = budget

    search = cfg["search_index"]
    projected = []
    for region, region_rows in rows.items():
        if region == aggregate:
            continue
        for sel, paths in region_rows:
            key = "/".join(sel[a] for a in indexes.AXES)
            budget = measured.get(signature(paths, files))
            if budget is None:
                base, inputs = sources[key]
                budget = {field: project(base[field], inputs, weights(paths, files)) for field in FIELDS}
                projected.append(f"{region}/{key}")
            else:
                budget = dict(budget)
            if any(all(sel[k] == v for k, v in spec.items()) for spec in search["shipped"]):
                directory = indexes.substitute(search["dir"], sel)
                if all(f"{directory}/{name}" in files for name in search["files"]):
                    # A later path's file takes a shared name, as on the device (link_set).
                    dataset = {os.path.basename(p): files[p]["sha256"] for p in paths}
                    shipped = portable_bytes(Path(out) / directory, search["files"], dataset)
                    if shipped is not None:
                        budget["search_bytes"] = shipped
            table[f"{region}/{key}"] = checked(budget)
    for row in projected:
        print(f"{row}: no device measurement; its figures are a projection from {aggregate}'s", flush=True)
    print(f"Published {len(table)} device search budgets, {len(projected)} of them projected, in "
          f"{time.monotonic() - start:.1f}s", flush=True)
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
    parser.add_argument("--wide-after", default="", help="a build per CPU at once from when this file exists, and "
                        f"no regional build {REGIONAL_SECONDS_AFTER_COMPRESSION}s after it was written")
    args = parser.parse_args()
    cfg = json.loads((args.out / "configurations.json").read_bytes())
    cpus = indexes.cpu_budget()
    cfg["files"] = search_files(cfg, args.out, cpus)
    ledger = Ledger(args.scratch_ledger, LEDGER_HOLDER, tempfile.gettempdir(), args.scratch_reserve_kib)
    try:
        result = measure_catalog(cfg, args.out, args.aggregate_region, args.binary, device_slots(cpus, args.wide_after),
                                 ledger, previous_budgets(args.previous_catalog), regional_deadline(args.wide_after))
    finally:
        ledger.close()
    partial = Path(str(args.result) + ".part")
    partial.write_text(json.dumps(result))
    partial.replace(args.result)
