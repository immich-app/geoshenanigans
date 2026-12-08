#!/usr/bin/env python3
"""Builds the place search index of each shipped selection, in every region of a build.

Usage: build_search_indexes.py <output dir> <place-search binary> [--jobs N] [--threads T] [--mem-mb M] [--full]

configurations.json's search_index block names the selections whose packs ship the index
(`shipped`) and where it goes (`dir`). For each region of the output, a shipped selection's
files (its mode, quality, POI tier and names components, as a client resolves them) are linked into
one flat dir, the way a client holds them, and `place-search build --profile immich` writes the
immich-profile core of that dir into `dir`. compress_index.py then publishes it with the rest. A
client of the selection downloads it; any other selection builds its index on the device. The index
records the sha256 of every file it was built from (search_meta.json), so a client never reads it
beside others.

--full (a host build's, with --host-data and --poi-everything) builds besides them the full-profile
index of the selections search_index.full ships (`shipped`, each naming its region), from their files,
the host files among them, into the same `dir`; the nightly passes none and builds none.

A failed build leaves no index dir behind (its clients build theirs on the device) and makes
the exit status non-zero.
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

AXES = ("mode", "quality", "poi_tier", "names")

# The profile of the published index: Immich's, and with --full the full one of search_index.full.
PROFILE = "immich"
FULL_PROFILE = "full"
# The dataset hashes a full build caches beside its index (the crate's FULL_HASH_CACHE_FILE), which no
# client reads: never published.
FULL_HASH_CACHE = "dataset_hashes_full.json"
# Sort memory of each build in MiB. The index is the same at any budget; this one keeps the planet's
# full selections near 160 s on four threads.
SORT_MEMORY_MB = 1024

# Prints the CPUs the nightly's tools size their threads by.
CPU_BUDGET = os.path.join(os.path.dirname(os.path.abspath(__file__)), "cpu_budget.sh")


def cpu_budget():
    """The CPUs the builds share (cpu_budget.sh): those this process may run on, or fewer under its cgroup's CPU
    quota."""
    return int(subprocess.run([CPU_BUDGET], check=True, capture_output=True, text=True).stdout)


def substitute(path, sel):
    for key, value in sel.items():
        path = path.replace("{" + key + "}", value)
    return path


def resolve(cfg, sel):
    """The selection's paths (sorted) and which of them are optional, as the region downloader
    resolves them: each axis component's files and optional files, after those of the component
    it extends and before those of the first of its variants whose `when` the selection matches,
    minus every path a component replaces."""
    files, optional, replaced = [], set(), set()

    def visit(cid, seen):
        component = cfg["components"].get(cid)
        if cid in seen or component is None:
            return
        seen.add(cid)
        if component.get("extends"):
            visit(component["extends"], seen)
        # Reverse-only layers live in separate directories and do not feed place search.
        if component.get("dir"):
            return
        files.extend(substitute(f, sel) for f in component.get("files", []))
        for f in component.get("optional_files", []):
            optional.add(substitute(f, sel))
            files.append(substitute(f, sel))
        replaced.update(substitute(r, sel) for r in component.get("replaces", []))
        for variant in component.get("variants", []):
            if all(sel.get(axis) == value for axis, value in variant.get("when", {}).items()):
                visit(variant["component"], seen)
                break

    for axis in AXES:
        visit(f"{axis}.{sel[axis]}", set())
    paths = sorted(set(files) - replaced)
    return paths, optional & set(paths)


def link_set(out, paths, optional, set_dir):
    """Links the selection's files flat into set_dir, a later path's file taking a shared name
    (a client downloads in path order). An optional file may be missing, no other."""
    os.makedirs(set_dir)
    for rel in paths:
        src = os.path.join(out, rel)
        if not os.path.exists(src):
            if rel in optional:
                continue
            raise FileNotFoundError(f"{rel} is missing")
        dst = os.path.join(set_dir, os.path.basename(rel))
        if os.path.lexists(dst):
            os.remove(dst)
        os.symlink(os.path.abspath(src), dst)


def selections_of(out, cfg, full=False):
    """Every shipped selection in every region dir of the output, largest region first (planet
    holds all the others), with its profile; with `full`, then each selection search_index.full
    ships whose region dir the output has."""
    regions = [r for r in cfg["axes"]["region"]["values"] if os.path.isdir(os.path.join(out, r))]
    regions.sort(key=lambda r: (r != "planet", r))
    immich = [(dict(sel, region=region), PROFILE) for region in regions for sel in cfg["search_index"]["shipped"]]
    if not full:
        return immich
    return immich + [(sel, FULL_PROFILE) for sel in cfg["search_index"]["full"]["shipped"] if sel["region"] in regions]


def build_one(out, cfg, sel, profile, binary, threads, mem_mb, scratch):
    """Builds one selection's index of `profile`; returns its label and the error, None when built."""
    search = cfg["search_index"]
    files = search["full"]["files"] if profile == FULL_PROFILE else search["files"]
    label = "/".join(sel[k] for k in ("region",) + AXES)
    set_dir = os.path.join(scratch, "sets", label)
    tmp_dir = os.path.join(scratch, "tmp", label)
    index_dir = os.path.join(out, substitute(search["dir"], sel))
    shutil.rmtree(index_dir, ignore_errors=True)
    start = time.time()
    try:
        link_set(out, *resolve(cfg, sel), set_dir)
        run = subprocess.run([binary, "build", set_dir, index_dir, "--profile", profile, "--threads", str(threads),
                              "--mem-mb", str(mem_mb), "--tmp", tmp_dir], capture_output=True, text=True)
        if os.path.exists(os.path.join(index_dir, FULL_HASH_CACHE)):
            os.remove(os.path.join(index_dir, FULL_HASH_CACHE))
        missing = [f for f in files if not os.path.exists(os.path.join(index_dir, f))]
        error = (f"place-search exited {run.returncode}: {run.stderr.strip()[-2000:]}" if run.returncode
                 else f"no {', '.join(missing)}" if missing else None)
    except OSError as e:
        error = str(e)
    finally:
        shutil.rmtree(set_dir, ignore_errors=True)
        shutil.rmtree(tmp_dir, ignore_errors=True)
    if error:
        shutil.rmtree(index_dir, ignore_errors=True)
        return label, error
    with os.scandir(index_dir) as entries:
        size = sum(os.path.getsize(entry.path) for entry in entries if entry.is_file())
    print(f"  {label}: {size / 1e6:.1f} MB in {time.time() - start:.0f}s", flush=True)
    return label, None


def main():
    args = argparse.ArgumentParser()
    args.add_argument("out")
    args.add_argument("binary")
    args.add_argument("--threads", type=int, default=4)
    args.add_argument("--mem-mb", type=int, default=SORT_MEMORY_MB, help="sort memory of each build")
    args.add_argument("--jobs", type=int, default=0, help="builds at once (default: the CPU budget / threads)")
    args.add_argument("--full", action="store_true", help="also build the full-profile index search_index.full ships")
    opts = args.parse_args()
    with open(os.path.join(opts.out, "configurations.json")) as f:
        cfg = json.load(f)
    selections = selections_of(opts.out, cfg, opts.full)
    workers = opts.jobs or max(1, cpu_budget() // opts.threads)
    scratch = os.path.join(os.environ.get("TMPDIR", "/tmp"), f"search-indexes-{os.getpid()}")
    print(f"Building {len(selections)} place search indexes, {workers} at once...", flush=True)
    try:
        with ThreadPoolExecutor(max_workers=workers) as ex:
            results = list(ex.map(lambda job: build_one(opts.out, cfg, *job, opts.binary, opts.threads, opts.mem_mb, scratch),
                                  selections))
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    failed = [(label, err) for label, err in results if err]
    for label, err in failed:
        print(f"::error::place search index {label}: {err}", flush=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
