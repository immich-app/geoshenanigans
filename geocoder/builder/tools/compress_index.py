#!/usr/bin/env python3
"""Compresses a build's index files for publishing.

Usage: compress_index.py <output dir> --transport-bin PATH [--upload DEST --upload-cmd CMD [--upload-after FILE]]
           [--late-search STATUS [--late-search-timeout SECONDS] [--late-search-taken FILE]]
           [--late-budgets PREFIX] [--host-files]

Writes <file>.zst next to every .bin file and load sidecar under the output
dir (files with identical content share one .zst through hard links) and
records each one's raw size, compressed size and raw sha256 in
configurations.json["files"]. The .bin files stay: patch generation may still
be reading them, so the caller removes them.

Transport units (configurations.json["transport"], query_server::transport):
every dir that holds all of a unit's files gets <dir>/<unit>, the stream
`geocoder-transport encode` (--transport-bin) writes of them through zstd at
the same level, which `geocoder-transport verify` then checks decodes to
them. A unit is the only published form of its files: they get no .zst,
their entries in "files" name the unit instead of a size_zst, and
configurations.json["units"] gives each unit's kind, transport version, size
on the wire and files. A unit of files another dir holds alike is that dir's,
hard-linked. A unit that fails (its encode, its zstd or its verify) is not
published: its files go as .zst like any other, and the script exits
UNIT_FAILED once all else is done, for the caller to fail the run at its end.

configurations.json["component_sizes"] gives, per region, each component's
bytes: "raw", its files on disk, and "wire", what downloading them costs (a
unit's size once; each other file's .zst). A component that holds only some
of a unit's files has a share of the unit's size by their raw bytes, an
estimate: a download of them takes the whole unit. A component counts only
the files the region has, and a region lists only the components it has a
file of. Each is that component's own files alone, so a selection's bytes
are not the sum of its axes' components: one of variants alone
(names.en) has none, and the files a variant replaces stay in
the sizes of the components that list them. A selection's wire bytes,
exactly, come from configurations.json["files"] and ["units"]: resolve its
variants and the files they replace, as a download does, and take each
file once; then count each unit they name once, at its size, and each
other file at its size_zst.

Each region's tier-counts.tsv holds distinct live POI features and water
objects from its layers. The aggregate region supplies the whole-world counts.

configurations.json["presets"] keeps the presets whose selection the build
holds every file of, as a client resolves it (each axis component's files,
those of the component it extends and of the first variant its selection
matches, minus the paths a component replaces; optional files aside): a
build without a tier (the nightly makes no everything tier) offers no preset
of it.

--upload streams each .zst and unit to DEST/<path> as soon as it exists,
through one long-running CMD (an `s5cmd ... run` reading cp commands on
stdin): the upload is network-bound and compression CPU-bound, so they
overlap instead of the upload waiting for the last file. Upload failures,
a CMD that ends before it has read every command among them, only warn; the
caller re-uploads whatever is missing.
--upload-after FILE holds the upload back until FILE exists, the caller's
word that DEST may be written: compression goes on, the commands wait (FILE
is looked for every half second), and the run's end waits for FILE, so that
every file still goes up (a run that fails sends none of them). The
nightly's patch step compresses before yesterday's files are down, and gives
it once they are and DEST is cleared: until then a build published under
DEST stays as it is.

--host-files: the host files (*.host, and the row maps among the *.osm_ids)
that a component of configurations.json lists, which a build with
--host-data writes, are published like the .bin files: the everything
selection takes them. Without it no host file nor *.osm_ids is published,
and the other *.osm_ids (the strategy-2 sidecars the next build reads) never
are.

--late-budgets takes PREFIX.json only after PREFIX.status reports success. Those
measurements run at idle priority, beside this run and the place search, so the
wait for them, --late-search-timeout seconds, starts once everything else is
compressed. PREFIX.waiting is written then: from it the measurements take a
build per CPU (search_budgets.py --wide-after). On failure, timeout, a
malformed result or a mismatch with the compressed inputs the catalog is
written without search_budgets and the status is 4 (ahead of 3): the nightly
then publishes the build but holds it.

--late-search: the place search indexes (every file under a region's
search/ dir) are still being built beside this run. Everything else is
compressed first; the search files are taken once STATUS (the place search
job's exit status, written last) exists, whatever it says: a failed index
leaves no files. STATUS is looked for every half second and as items end;
the first look past --late-search-timeout seconds is the last: a STATUS there
then is taken, and none leaves the search files out, with a warning.
configurations.json is written last either way, so the place search reads it
as the build left it, and its tables are those of a run that had every file
from the start.
--late-search-taken FILE gets the status the search files were taken on, or
"none" when they were left out: the caller goes by it, since a status the
place search writes after the wait came too late for its files.

zstd level 18 compresses our structured binary data to within 0.3% of
level 19 (itself within ~2% of --ultra -22) at 21% less CPU. Level 17 costs
about 0.9% over a planet build (the big classes under 1%, a few small ones
up to +93%: way_postcodes, poi_cells, admin_cells) for 12% less CPU. It runs
the zstd first on PATH; the nightly puts 1.5.7 there (tools/build_zstd.sh),
which at -18 is smaller and faster than Ubuntu 24.04's 1.5.5.

Scheduling: zstd -18 cuts a file into 32 MiB jobs (4 x its 8 MiB window)
that its threads take in turn, and its output is the same at any -T >= 1, a
unit's stream through the pipe included. So each file gets a thread per job,
at most 8 (more leave most of a big file's threads idle on its last jobs),
and the files share a budget of one thread per CPU (cpu_budget.sh: the
CPUs this process may run on, or fewer under its cgroup's CPU quota, the
runner's 64 of its 88): they take their threads in submission order,
largest first, each once its threads are free. On the build-24 planet tree
(64 CPUs) this took 310 s against 417 s for a thread per 256 MiB on one
worker a CPU, whose tail was one 427 MB file on one thread, with half the
memory; and every output byte was the same. Each item prints its start and
end, in seconds from the run's start, and its threads.

A child that stalls (CHILD_SECONDS) is killed and fails its item: a unit's
goes as .zst, and a file's ends the run with the error, for the caller to
compress again, rather than holding its threads, and every item behind them,
until the job's timeout. An error that ends the run ends it once the children
still running end: no item still waiting for its threads starts one.
"""
import argparse
import hashlib
import json
import math
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import FIRST_COMPLETED, CancelledError, ThreadPoolExecutor, wait
from itertools import count

LEVEL = "-18"
BYTES_PER_THREAD = 32 << 20
MAX_THREADS_PER_FILE = 8
CPUS_PER_DEVICE_BUILD = 4

# A child (a file's zstd, a unit's encode and its zstd, its verify) still running past CHILD_SECONDS and a second
# per CHILD_BYTES_PER_SECOND of its item has stalled: it is killed and waited for, and its item fails. Far past a
# slow night's: at nice 10 beside the patch jobs a zstd thread can get a tenth of a core, a few hundred KB/s at
# -18, and an item has a thread per 32 MiB, up to 8.
CHILD_SECONDS = 900
CHILD_BYTES_PER_SECOND = 1 << 20

# The exit status when a transport unit failed and its files went as .zst.
UNIT_FAILED = 3
DEVICE_BUDGET_FAILED = 4

# Prints the CPUs the nightly's tools size their threads by.
CPU_BUDGET = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cpu_budget.sh")

# The JSON files a dataset holds beside its .bin files: the sidecars the
# server's Index::load reads, a water dir's kinds, each mode dir's and water
# dir's credit of its data, and a POI tier dir's credit of the Wikidata
# sitelinks that rank its POIs. They go into configurations.files like any
# index file so the region downloader can fetch them; the raw copy stays for
# clients that read it directly (test-portal).
JSON_FILES = {"strings_layout.json", "poi_meta.json", "water_meta.json", "attribution.json", "poi_attribution.json"}

# Every file under a region's search/ dir is a place search index file
# (build_search_indexes.py), published like the .bin files.
SEARCH_DIR = "search"

# The suffixes of the files a build with --host-data writes for the host's search, and of the row maps and
# strategy-2 sidecars: none is published but with --host-files.
HOST_SUFFIXES = (".host", ".osm_ids")

# How often a late search's status, and the upload's --upload-after file, are looked for.
LATE_SEARCH_POLL_SECONDS = 0.5


def host_files(cfg):
    """The paths of the host files (HOST_SUFFIXES) the components of configurations.json list, in every region of
    its region axis."""
    regions = cfg.get("axes", {}).get("region", {}).get("values", {})
    return {path.replace("{region}", region)
            for component in cfg.get("components", {}).values()
            for path in component.get("files", []) + component.get("optional_files", [])
            if path.endswith(HOST_SUFFIXES) for region in regions}


def index_files(out, search=None, host=frozenset()):
    """The files to publish, largest first: all of them, or (search True/False) only those under / outside the
    search dirs. Of the host files, only those at a path of `host` (host_files)."""
    found = []
    for root, _, names in os.walk(out):
        in_search = SEARCH_DIR in os.path.relpath(root, out).split(os.sep)
        if search is not None and in_search != search:
            continue
        for name in names:
            # Strategy-2 sidecars (*.osm_ids) stay uncompressed: they're cached
            # only and the next build's IdAllocator reads them directly.
            if name.endswith(HOST_SUFFIXES):
                if os.path.relpath(os.path.join(root, name), out) in host:
                    found.append(os.path.join(root, name))
                continue
            if name.endswith(".bin") or name in JSON_FILES or (in_search and not name.endswith(".zst")):
                found.append(os.path.join(root, name))
    return sorted(found, key=lambda p: (-os.path.getsize(p), p))


def sha256(path):
    sha = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            sha.update(chunk)
    return sha.hexdigest()


def cpu_budget():
    """The CPUs the zstd processes share (cpu_budget.sh)."""
    return int(subprocess.run([CPU_BUDGET], check=True, capture_output=True, text=True).stdout)


def threads_for(size, cpus):
    return max(1, min(MAX_THREADS_PER_FILE, -(-size // BYTES_PER_THREAD), cpus))


class Cpus:
    """The thread slots the zstd processes share, one a CPU. Jobs queue for theirs in submission order (a ticket
    each) and take them once they are free, so no more zstd threads run than there are CPUs and a big job is never
    passed by the smaller ones behind it. Once stopped, a job waiting for its threads, or asking for them later, gets
    CancelledError instead."""

    def __init__(self, n):
        self.free, self.turn, self.cv = n, 0, threading.Condition()
        self.numbers = count()
        self.stopped = False

    def ticket(self):
        return Ticket(self, next(self.numbers))

    def take(self, number, n):
        with self.cv:
            self.cv.wait_for(lambda: self.stopped or self.turn == number and self.free >= n)
            if self.stopped:
                raise CancelledError("the run ended before this job's turn")
            self.free -= n
            self.turn += 1
            self.cv.notify_all()

    def skip(self, number):
        with self.cv:
            self.cv.wait_for(lambda: self.stopped or self.turn == number)
            self.turn += 1
            self.cv.notify_all()

    def stop(self):
        with self.cv:
            self.stopped = True
            self.cv.notify_all()

    def give(self, n):
        with self.cv:
            self.free += n
            self.cv.notify_all()


class Ticket:
    """A job's place in the queue for thread slots, and what it holds; its start and end times and its threads."""

    def __init__(self, cpus, number):
        self.cpus, self.number = cpus, number
        self.taken, self.held, self.threads = False, 0, 0
        self.started = self.ended = None

    def take(self, n):
        self.cpus.take(self.number, n)
        self.taken, self.held, self.threads, self.started = True, n, n, time.monotonic()

    def give(self, n):
        n = min(n, self.held)
        self.held -= n
        self.cpus.give(n)

    def close(self):
        """Gives back what the job still holds and, for a job that ended before its turn (an error first), passes
        the turn on: every job behind it waits for that turn."""
        if not self.taken:
            self.taken = True
            self.cpus.skip(self.number)
        self.give(self.held)
        self.ended = time.monotonic()


def job(ticket, fn, *args):
    """fn(ticket, *args), its ticket closed however it ends."""
    try:
        return fn(ticket, *args)
    finally:
        ticket.close()


def child_seconds(size):
    """How long a child working through an item of `size` bytes runs before it counts as stalled."""
    return CHILD_SECONDS + size / CHILD_BYTES_PER_SECOND


def compress(ticket, path, threads):
    ticket.take(threads)
    # A zstd past its time is killed and waited for, and this raises: the run fails, for the caller to run again.
    subprocess.run(["zstd", LEVEL, f"-T{threads}", "-f", "--quiet", path], check=True,
                   timeout=child_seconds(os.path.getsize(path)))


MAX_SCRATCH_BYTES = (1 << 64) - 1


class Unit:
    """A transport unit a dir publishes: its path, kind and files, relative to the output dir."""

    def __init__(self, path, kind, files):
        self.path, self.kind, self.files = path, kind, files
        self.decode_scratch = None


def units_of(cfg, rels):
    """The units of configurations.json's transport table that the output's dirs hold all the
    files of, dir by dir."""
    held = set(rels)
    units = []
    for d in sorted({os.path.dirname(r) for r in rels}):
        for u in cfg.get("transport", {}).get("units", []):
            files = [os.path.join(d, f) for f in u["files"]]
            if all(f in held for f in files):
                units.append(Unit(os.path.join(d, u["unit"]), u["kind"], files))
    return units


def component_sizes(cfg, files, units):
    """Per region, each component's raw and wire bytes (the module's doc), from configurations.json's
    axes and components and the build's `files` and `units` tables."""
    out = {}
    for region in cfg.get("axes", {}).get("region", {}).get("values", {}):
        sizes = {}
        for cid, component in cfg.get("components", {}).items():
            paths = [p.replace("{region}", region) for p in component.get("files", []) + component.get("optional_files", [])]
            held = [p for p in dict.fromkeys(paths) if p in files]
            if not held:
                continue
            raw = sum(files[p]["size_raw"] for p in held)
            wire = sum(files[p]["size_zst"] for p in held if "unit" not in files[p])
            for u in dict.fromkeys(files[p]["unit"] for p in held if "unit" in files[p]):
                mine = sum(files[p]["size_raw"] for p in held if files[p].get("unit") == u)
                whole = sum(files[p]["size_raw"] for p in units[u]["files"])
                wire += units[u]["size"] if mine == whole else round(units[u]["size"] * mine / whole)
            sizes[cid] = {"raw": raw, "wire": wire}
        if sizes:
            out[region] = dict(sorted(sizes.items()))
    return out


# The axes a selection takes one component of, `<axis>.<value>` (the region downloader's COMPONENT_AXES).
COMPONENT_AXES = ("mode", "quality", "poi_tier", "water", "names")


def substitute(path, sel):
    for axis, value in sel.items():
        path = path.replace("{" + axis + "}", value)
    return path


def required_files(cfg, sel):
    """The paths a client of the selection `sel` must download, as the region downloader resolves them; None
    where it names a component configurations.json doesn't have."""
    files, replaced, missing = set(), set(), []

    def visit(cid, seen):
        if cid in seen:
            return
        seen.add(cid)
        component = cfg.get("components", {}).get(cid)
        if component is None:
            missing.append(cid)
            return
        if component.get("extends"):
            visit(component["extends"], seen)
        files.update(substitute(f, sel) for f in component.get("files", []))
        replaced.update(substitute(r, sel) for r in component.get("replaces", []))
        for variant in component.get("variants", []):
            if all(sel.get(axis) == value for axis, value in variant.get("when", {}).items()):
                visit(variant["component"], seen)
                break

    for axis in COMPONENT_AXES:
        visit(f"{axis}.{sel[axis]}", set())
    return None if missing else files - replaced


def validate_preset_figures(presets):
    def unsigned(n, bits):
        return type(n) is int and 0 <= n < 1 << bits

    for preset in presets:
        if "recommended_memory_bytes" in preset and not unsigned(preset["recommended_memory_bytes"], 64):
            raise ValueError(f"Invalid recommended_memory_bytes for {preset['id']}")
        if "update_estimates" in preset:
            estimates = preset["update_estimates"]
            for key in ("ssd_seconds", "hdd_seconds"):
                bounds = estimates.get(key) if isinstance(estimates, dict) else None
                if not (isinstance(bounds, list) and len(bounds) == 2 and
                        all(unsigned(n, 32) for n in bounds) and bounds[0] <= bounds[1]):
                    raise ValueError(f"Invalid update_estimates.{key} for {preset['id']}")


def add_tier_counts(cfg, out, aggregate_region):
    axes = cfg.get("axes", {})
    counted = ("poi_tier", "water")
    if not any(axis in axes for axis in counted):
        return
    regions = axes["region"]["values"]
    by_region = {}
    for region in regions:
        if region != aggregate_region and not os.path.isdir(os.path.join(out, region)):
            continue
        counts = {}
        with open(os.path.join(out, region, "tier-counts.tsv")) as f:
            for line in f:
                axis, tier, raw = line.split()
                n = int(raw)
                if not 0 <= n < 1 << 64 or (axis, tier) in counts:
                    raise ValueError(f"Invalid count for {region}/{axis}/{tier}")
                counts[axis, tier] = n
        by_region[region] = counts
    if aggregate_region not in by_region:
        raise ValueError(f"Missing aggregate region {aggregate_region}")
    for axis in counted:
        for tier, value in axes.get(axis, {}).get("values", {}).items():
            regional = {}
            for region, counts in by_region.items():
                if axis == "poi_tier" and tier == "everything" and (axis, tier) not in counts:
                    continue  # This planet-only extraction is optional.
                regional[region] = 0 if tier == "none" else counts[axis, tier]
            value["count_by_region"] = regional
            if aggregate_region in regional:
                value["count"] = regional[aggregate_region]
            elif type(value.get("count")) is not int or not 0 <= value["count"] < 1 << 64:
                raise ValueError(f"Missing or invalid aggregate estimate for {axis}/{tier}")


def published_presets(cfg, files):
    """Keep complete presets, including their audience and default, whenever all required files are present."""
    def held(preset):
        required = required_files(cfg, preset["selections"])
        return required is not None and required <= files.keys()
    return [p for p in cfg.get("presets", []) if held(p)]


def run_logged(cmd, **kw):
    """cmd's exit status and what it wrote to stderr, or the reason it couldn't start. Past a `timeout` it is killed
    and waited for, and subprocess.TimeoutExpired raised."""
    with tempfile.TemporaryFile() as err:
        try:
            status = subprocess.run(cmd, stderr=err, **kw).returncode
        except OSError as e:
            return 1, str(e)
        err.seek(0)
        return status, err.read().decode(errors="replace").strip()


def encode_unit(ticket, transport, out, unit, threads):
    """Writes the unit: the stream `geocoder-transport encode` gives of its files, through zstd,
    then checks it decodes to them. What failed, or None; a unit that failed is removed. The
    encode and its zstd, then the verify, have child_seconds of the unit's bytes: past it they
    are killed, and the unit fails. However this ends, neither outlives it."""
    path = os.path.join(out, unit.path)
    d = os.path.dirname(path)
    cmd = [transport, "encode", unit.kind, d] + ([os.path.basename(unit.files[0])] if unit.kind == "cols" else [])
    limit = child_seconds(sum(os.path.getsize(os.path.join(out, f)) for f in unit.files))
    stalled = f"still running after {limit:.0f}s, killed"
    why = None
    ticket.take(threads)
    with tempfile.TemporaryFile() as err:
        try:
            enc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=err)
        except OSError as e:
            why = f"encode: {e}"
        else:
            try:
                end = time.monotonic() + limit
                try:
                    zstd, zstd_err = run_logged(["zstd", LEVEL, f"-T{threads}", "-f", "--quiet", "-o", path],
                                                stdin=enc.stdout, timeout=limit)
                except subprocess.TimeoutExpired:
                    zstd = None
                # The pipe's read end is zstd's alone now: an encode still writing to it gets EPIPE.
                enc.stdout.close()
                try:
                    enc.wait(timeout=max(0.0, end - time.monotonic()))
                except subprocess.TimeoutExpired:
                    pass
                if zstd is None:
                    why = f"encode and zstd: {stalled}"
                elif enc.returncode is None:
                    why = f"encode: {stalled}"
                elif enc.returncode != 0:
                    err.seek(0)
                    why = f"encode: {err.read().decode(errors='replace').strip() or f'exit status {enc.returncode}'}"
                elif zstd != 0:
                    why = f"zstd: {zstd_err or f'exit status {zstd}'}"
            finally:
                enc.stdout.close()
                if enc.poll() is None:
                    enc.kill()
                enc.wait()
    # A killed verify can leave sort runs and member tables. Its private scratch directory
    # lets the publisher reclaim them without disturbing other units.
    ticket.give(threads - 1)
    if why is None:
        with tempfile.TemporaryDirectory() as scratch, tempfile.TemporaryFile() as output:
            verify = [transport, "verify", path, d]
            if unit.kind == "places":
                verify.append("--scratch-bytes")
            try:
                status, verify_err = run_logged(verify, stdout=output,
                                                timeout=limit, env={**os.environ, "TMPDIR": scratch})
            except subprocess.TimeoutExpired:
                status, verify_err = None, stalled
            if status == 0 and unit.kind == "places":
                output.seek(0)
                digits = len(str(MAX_SCRATCH_BYTES))
                bound = output.read(digits + 2).removesuffix(b"\n")
                if not bound.isdigit() or len(bound) > digits or int(bound) > MAX_SCRATCH_BYTES:
                    status, verify_err = 1, "invalid decode scratch size"
                else:
                    unit.decode_scratch = int(bound)
        if status != 0:
            why = f"verify: {verify_err or f'exit status {status}'}"
    if why is not None and os.path.exists(path):
        os.remove(path)
    return why


def link(source, path):
    if os.path.exists(path):
        os.remove(path)
    os.link(source, path)


class Uploader:
    """Feeds `cp <file> <dest>/<path>` lines to a running `s5cmd run`; with `after`, none until that file exists:
    the lines sent before then wait for it (a thread looks for it), and finish() waits for it too, but for a run that
    failed. A command that ended before it read them all fails the uploads alone."""

    def __init__(self, out, dest, cmd, after=""):
        self.out, self.dest, self.after = out, dest.rstrip("/"), after
        self.proc = subprocess.Popen(shlex.split(cmd), stdin=subprocess.PIPE, text=True) if dest else None
        self.lock, self.opened, self.broken = threading.Lock(), threading.Event(), False
        # The lines that wait for `after`; None once they may go.
        self.held = [] if self.proc and after else None
        if self.held is None:
            self.opened.set()
        else:
            threading.Thread(target=self.open_after, daemon=True).start()

    def open_after(self):
        try:
            while not os.path.exists(self.after):
                time.sleep(LATE_SEARCH_POLL_SECONDS)
            with self.lock:
                held, self.held = self.held, None
                if held is not None:
                    self.write("".join(held))
        finally:
            self.opened.set()

    def write(self, lines):
        if lines and not self.broken:
            try:
                self.proc.stdin.write(lines)
                self.proc.stdin.flush()
            except BrokenPipeError:
                self.broken = True

    def send(self, path):
        if self.proc:
            line = f"cp {path} {self.dest}/{os.path.relpath(path, self.out)}\n"
            with self.lock:
                if self.held is not None:
                    self.held.append(line)
                else:
                    self.write(line)

    def finish(self, failed=False):
        """Ends the upload once every line has gone; a run that failed sends none of those still held."""
        if not self.proc:
            return
        if failed:
            with self.lock:
                if self.held is not None:
                    self.held, self.broken = None, True
        elif not self.opened.is_set():
            print(f"Compressed: the uploads wait for {self.after}", flush=True)
            self.opened.wait()
        with self.lock:
            try:
                self.proc.stdin.close()
            except BrokenPipeError:
                self.broken = True
        if self.proc.wait() != 0 or self.broken:
            print("Warning: some streamed uploads failed; the caller re-uploads them", flush=True)


def seconds(text):
    """A wait in seconds: finite and 0 or more, since no time is past nan or inf."""
    value = float(text)
    if not math.isfinite(value) or value < 0:
        raise argparse.ArgumentTypeError(f"{text!r} is not a finite number of seconds, 0 or more")
    return value


def main():
    args = argparse.ArgumentParser()
    args.add_argument("out")
    args.add_argument("--search-budget-bin", help="place-search executable (default: beside geocoder-transport)")
    args.add_argument("--aggregate-region", default="planet", help="published directory of the whole input extract")
    args.add_argument("--transport-bin", required=True, help="geocoder-transport, which encodes and verifies the units")
    args.add_argument("--upload", default="")
    args.add_argument("--upload-cmd", default="s5cmd run")
    args.add_argument("--upload-after", default="", help="the upload starts once this file exists")
    args.add_argument("--late-budgets", help="prefix of the background device measurements (.json and .status)")
    args.add_argument("--late-search", default="", help="the place search job's status file: its files come late")
    args.add_argument("--late-search-timeout", type=seconds, default=3600)
    args.add_argument("--late-search-taken", default="", help="gets the status the place search files were taken on")
    args.add_argument("--host-files", action="store_true", help="publish the host files the components list")
    opts = args.parse_args()
    out = opts.out
    cpath = os.path.join(out, "configurations.json")
    with open(cpath) as f:
        cfg = json.load(f)
    validate_preset_figures(cfg.get("presets", []))
    add_tier_counts(cfg, out, opts.aggregate_region)
    at = lambda rel: os.path.join(out, rel)  # noqa: E731
    start = time.monotonic()
    budget = cpu_budget()
    cpus = Cpus(budget)
    host = host_files(cfg) if opts.host_files else frozenset()

    # Everything compressed or linked, as files come in: the files and their hashes, the units and the key a unit
    # of files alike shares, each content's and each unit key's first file or unit.
    rels, hashes, units, key, first_unit, plain, first = [], {}, [], {}, {}, [], {}
    compressed, failed = set(), set()
    running = {}

    def submit(ex, fn, rel, unit, size, *fn_args):
        ticket = cpus.ticket()
        running[ex.submit(job, ticket, fn, *fn_args, threads_for(size, budget))] = (rel, unit, ticket)

    def add(ex, new_rels, what):
        """Takes in new_rels: hashes them, then submits each content and each unit not compressed yet, largest
        first, as later tickets than any before."""
        with ThreadPoolExecutor(max_workers=budget) as hasher:
            hashes.update(zip(new_rels, hasher.map(sha256, map(at, new_rels))))
        rels.extend(new_rels)
        new_units = units_of(cfg, new_rels)
        # A unit of files alike (names and contents) to an earlier unit's is that unit, linked.
        for u in new_units:
            key[u.path] = (u.kind, tuple((os.path.basename(f), hashes[f]) for f in u.files))
            first_unit.setdefault(key[u.path], u)
        units.extend(new_units)
        in_unit = {f for u in new_units for f in u.files}
        # Variants share byte-identical files (e.g. full and no-addresses have
        # the same street files, ~18% of a planet build): compress each content
        # once and hard-link the copies' .zst to it.
        new_plain = [r for r in new_rels if r not in in_unit]
        plain.extend(new_plain)
        distinct = [r for r in new_plain if first.setdefault(hashes[r], r) == r]
        compressed.update(distinct)
        distinct_units = [u for u in new_units if first_unit[key[u.path]] is u]
        print(f"Compressing {len(distinct)} distinct of {len(new_plain)} {what} and {len(distinct_units)} distinct of "
              f"{len(new_units)} transport units with zstd {LEVEL} on {budget} threads...", flush=True)
        work = [(os.path.getsize(at(r)), r, None) for r in distinct]
        work += [(sum(os.path.getsize(at(f)) for f in u.files), u.path, u) for u in distinct_units]
        work.sort(key=lambda w: -w[0])
        for size, r, u in work:
            if u:
                submit(ex, encode_unit, r, u, size, opts.transport_bin, out, u)
            else:
                submit(ex, compress, r, None, size, at(r))

    def done(future, uploader):
        """A finished item: its line, its upload, or its unit's failure. Raises what the job raised."""
        r, u, ticket = running.pop(future)
        why = future.result()
        print(f"  [{ticket.started - start:6.1f}s -> {ticket.ended - start:6.1f}s -T{ticket.threads}] {r}", flush=True)
        if u is None:
            uploader.send(at(r) + ".zst")
        elif why is None:
            uploader.send(at(u.path))
        else:
            print(f"  {u.path}: {why}; its files go as .zst", flush=True)
            failed.add(key[u.path])

    uploader = Uploader(out, opts.upload, opts.upload_cmd, opts.upload_after)
    failed_run = True
    try:
        with ThreadPoolExecutor(max_workers=budget) as ex:
            try:
                late = opts.late_search
                pending_budgets = opts.late_budgets
                budgets_deadline = None
                device_status = None
                add(ex, [os.path.relpath(p, out) for p in index_files(out, search=False if late else None, host=host)],
                    "files")
                deadline = time.monotonic() + opts.late_search_timeout
                while running or late or pending_budgets:
                    if pending_budgets:
                        status_path = pending_budgets + ".status"
                        if budgets_deadline is None and not running and not late:
                            budgets_deadline = time.monotonic() + opts.late_search_timeout
                            # The measurements may take every CPU now (search_budgets.py --wide-after).
                            open(pending_budgets + ".waiting", "w").close()
                        if os.path.isfile(status_path) and os.path.getsize(status_path):
                            with open(status_path) as f:
                                device_status = f.read().strip()
                            pending_budgets = None
                        elif budgets_deadline is not None and time.monotonic() >= budgets_deadline:
                            device_status = "none"
                            pending_budgets = None
                    if late and (os.path.exists(late) and os.path.getsize(late) or time.monotonic() > deadline):
                        if os.path.exists(late) and os.path.getsize(late):
                            with open(late) as f:
                                status = f.read().strip()
                            print(f"Place search ended (status {status}): compressing its files", flush=True)
                            add(ex, [os.path.relpath(p, out) for p in index_files(out, search=True)],
                                "place search files")
                        else:
                            status = "none"
                            print(f"Warning: no place search status in {late} after {opts.late_search_timeout:.0f}s; "
                                  "its files are left out", flush=True)
                        if opts.late_search_taken:
                            with open(opts.late_search_taken + ".part", "w") as f:
                                f.write(status + "\n")
                            os.replace(opts.late_search_taken + ".part", opts.late_search_taken)
                        late = ""
                    if not running:
                        time.sleep(LATE_SEARCH_POLL_SECONDS)
                        continue
                    finished, _ = wait(list(running), timeout=LATE_SEARCH_POLL_SECONDS if late or pending_budgets else None,
                                       return_when=FIRST_COMPLETED)
                    for future in finished:
                        done(future, uploader)
                # The files of a unit that failed go as .zst, alike ones once.
                for u in units:
                    if key[u.path] in failed:
                        plain += u.files
                more = [r for r in plain if first.setdefault(hashes[r], r) == r and r not in compressed]
                for r in more:
                    submit(ex, compress, r, None, os.path.getsize(at(r)), at(r))
                while running:
                    finished, _ = wait(list(running), return_when=FIRST_COMPLETED)
                    for future in finished:
                        done(future, uploader)
            except BaseException:
                # The run ends with this once the children running end: the jobs still queued, and those the
                # workers hold as they wait for their threads, start none.
                cpus.stop()
                raise
        for r in plain:
            source = first[hashes[r]]
            if source != r:
                link(at(source) + ".zst", at(r) + ".zst")
                uploader.send(at(r) + ".zst")
        for u in units:
            if key[u.path] in failed:
                if os.path.exists(at(u.path)):
                    os.remove(at(u.path))
                continue
            source = first_unit[key[u.path]]
            if source is not u:
                link(at(source.path), at(u.path))
                uploader.send(at(u.path))
            # A unit is its files' only form: a .zst an earlier run left goes.
            for f in u.files:
                if os.path.exists(at(f) + ".zst"):
                    os.remove(at(f) + ".zst")
        failed_run = False
    finally:
        uploader.finish(failed=failed_run)

    published = [u for u in units if key[u.path] not in failed]
    unit_of = {f: u for u in published for f in u.files}
    files = {}
    for r in rels:
        if r in unit_of:
            files[r] = {"size_raw": os.path.getsize(at(r)), "sha256": hashes[r], "unit": unit_of[r].path}
        else:
            files[r] = {"size_zst": os.path.getsize(at(r) + ".zst"), "size_raw": os.path.getsize(at(r)), "sha256": hashes[r]}
            pct = 100 * files[r]["size_zst"] / files[r]["size_raw"] if files[r]["size_raw"] else 0
            print(f"  {r}: {files[r]['size_raw'] / 1e6:.0f} -> {files[r]['size_zst'] / 1e6:.0f} MB ({pct:.0f}%)")
    version = cfg.get("transport", {}).get("version")
    table = {}
    for u in published:
        table[u.path] = {"kind": u.kind, "transport_version": version, "size": os.path.getsize(at(u.path)), "files": u.files}
        if u.kind == "places":
            table[u.path]["decode_scratch"] = first_unit[key[u.path]].decode_scratch
        raw = sum(files[f]["size_raw"] for f in u.files)
        pct = 100 * table[u.path]["size"] / raw if raw else 0
        print(f"  {u.path}: {raw / 1e6:.0f} -> {table[u.path]['size'] / 1e6:.0f} MB ({pct:.0f}%)")

    # Stable ordering for deterministic diffs.
    cfg["files"] = dict(sorted(files.items()))
    cfg["units"] = dict(sorted(table.items()))
    measured = None
    budgets_failed = False
    if opts.late_budgets:
        if device_status != "0":
            print(f"::error::Device search measurements failed (status {device_status})")
            budgets_failed = True
        else:
            try:
                with open(opts.late_budgets + ".json") as f:
                    measured = json.load(f)
                if not isinstance(measured, dict):
                    raise ValueError("expected a mapping of measured inputs")
            except (OSError, ValueError) as error:
                print(f"::error::Could not read device search measurements: {error}")
                budgets_failed = True
    if "search_index" in cfg and not budgets_failed:
        # Standalone publishers run Python in isolated mode; import this sibling from the tools directory.
        sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
        from search_budgets import publish, validate
        if "search_budgets" in cfg:
            validate(cfg["search_budgets"])
        transport = shutil.which(opts.transport_bin) or opts.transport_bin
        binary = opts.search_budget_bin or os.path.join(os.path.dirname(transport), "place-search")
        try:
            cfg["search_budgets"] = publish(cfg, out, opts.aggregate_region, binary,
                                            max(1, budget // CPUS_PER_DEVICE_BUILD), measured=measured)
        except ValueError as error:
            if not opts.late_budgets:
                raise
            print(f"::error::Invalid background device measurements: {error}")
            budgets_failed = True
    if budgets_failed:
        cfg.pop("search_budgets", None)
    cfg["component_sizes"] = component_sizes(cfg, cfg["files"], cfg["units"])
    if "presets" in cfg:
        published = published_presets(cfg, cfg["files"])
        for p in cfg["presets"]:
            if p not in published:
                print(f"Preset {p['id']} is not published: the build lacks files of its selection", flush=True)
        cfg["presets"] = published
    with open(cpath, "w") as f:
        json.dump(cfg, f, indent=2)

    total_raw = sum(e["size_raw"] for e in files.values())
    total_zst = sum(e.get("size_zst", 0) for e in files.values()) + sum(e["size"] for e in table.values())
    if total_raw:
        print(f"Total: {total_raw / 1e9:.2f} GB raw -> {total_zst / 1e9:.2f} GB compressed ({100 * total_zst / total_raw:.0f}%)")
    if failed:
        print(f"{len(failed)} transport unit(s) failed; their files went as .zst", flush=True)
    if budgets_failed:
        return DEVICE_BUDGET_FAILED
    return UNIT_FAILED if failed else 0


if __name__ == "__main__":
    sys.exit(main())
