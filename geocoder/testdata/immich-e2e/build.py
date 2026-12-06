#!/usr/bin/env python3
"""Build the two-day mirror and offline Cities seed from the pinned PBF."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent
BUILDER = HERE.parents[1] / "builder"
TOOLS = BUILDER / "tools"
sys.dont_write_bytecode = True
sys.path.insert(0, str(TOOLS))
from build_search_indexes import resolve as resolve_search_files
from compress_index import required_files
from patch_sizes import manifest_sizes

DAY_ONE = "2026-12-02"
DAY_TWO = "2026-12-03"
REGION = "test"
PRESETS = {"cities", "standard", "streets", "addresses"}
SEED_SEARCH_FORMAT = 2
SORT_MEMORY_MIB = 32
CORE_BUILD_METRICS = {"chain_s", "emit_s", "fst_s", "members_s", "merge_s", "prefix_s", "sort_s", "vm_hwm_kb", "wall_s"}


def run(*command, **options):
    subprocess.run(command, check=True, **options)


def tool(name, *args, **options):
    path = TOOLS / name
    command = [sys.executable, "-I", path] if path.suffix == ".py" else [path]
    run(*command, *args, **options)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fixture_template():
    config = read_json(BUILDER / "configurations.template.json")
    config["axes"]["region"]["values"] = {REGION: {"label": "Immich test fixture", "order": 1}}
    config["presets"] = [p for p in config["presets"] if p["id"] in PRESETS]
    for preset in config["presets"]:
        preset["selections"]["region"] = REGION
    # Only the simplified Addresses selection ships here. The host profile has
    # no fixture selection.
    config["search_index"]["shipped"] = [
        s for s in config["search_index"]["shipped"] if s["quality"] == "simplified"
    ]
    config["search_index"]["full"]["shipped"] = []
    config["attribution"] = [a for a in config["attribution"] if a["id"] == "osm"]
    return config


def build_dataset(raw, pbf, *options):
    run("build-index", raw, pbf, "--multi-output", "--multi-quality", *options)


def publish_day(raw, dest, config, day, previous, scratch, patch_sizes):
    # build-index calls its aggregate region planet, whatever the PBF covers.
    (raw / "planet").rename(raw / REGION)
    write_json(raw / "configurations.json", config)
    tool("build_search_indexes.py", raw, shutil.which("place-search"),
         "--jobs", "1", "--threads", "1", "--mem-mb", str(SORT_MEMORY_MIB))
    # Wall time and RSS are diagnostics from this run, outside the index format.
    for path in (raw / REGION / "search").rglob("search_meta.json"):
        meta = read_json(path)
        for field in CORE_BUILD_METRICS:
            del meta["core"][field]
        write_json(path, meta)
    tool("compress_index.py", raw, "--transport-bin", shutil.which("geocoder-transport"))

    manifest = read_json(raw / "configurations.json")
    manifest.update(patch_sizes)
    manifest["build"].update(
        date=day, previous=previous, built_at=f"{day}T00:00:00Z",
        wikidata_date=None, postal_cities_previous=None, postal_cities_previous_sha256=None,
    )
    write_json(raw / "configurations.json", manifest)
    for exported in sorted(raw.rglob("*")):
        if exported.suffix in {".zst", ".gcpatch", ".json"}:
            output = dest / exported.relative_to(raw)
            output.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(exported, output)
    wire_checksums = scratch / "wire.sha256"
    with wire_checksums.open("w") as stream:
        tool("checksums.sh", "zst", dest, stdout=stream)
    with (dest / "checksums.sha256").open("w") as stream:
        tool("checksums.sh", "all", dest, wire_checksums, stdout=stream)
    return manifest


def copy_selection(raw, dataset, manifest, selection):
    flat, _ = resolve_search_files(manifest, selection)
    side = required_files(manifest, selection) - set(flat)
    sources = {}
    for rel in sorted((set(flat) | side) & manifest["files"].keys()):
        source = raw / rel
        # Reverse-only components keep their files in layer dirs. The search
        # builder's flat selection skips those layers.
        out = dataset / source.name if rel not in side else dataset / Path(rel).parts[1] / source.name
        out.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, out)
        sources[rel] = out.relative_to(dataset).as_posix()
    return sources


def build_seed(raw, day, manifest, seed, scratch):
    cities = next(p["selections"] for p in manifest["presets"] if p["id"] == "cities")
    sources = copy_selection(raw, seed, manifest, cities)
    run("place-search", "build", seed, seed / "search", "--threads", "1",
        "--mem-mb", str(SORT_MEMORY_MIB), "--tmp", scratch / "v2-sort")
    # The CLI records build duration and RSS in these diagnostics blocks: the
    # places' and, with Cities' landmarks, the POIs'.
    meta_path = seed / "search/search_meta.json"
    meta = read_json(meta_path)
    del meta["places"]
    meta.pop("poi", None)
    write_json(meta_path, meta)
    shutil.copyfile(HERE / "ODbL-1.0.txt", seed / "ODbL-1.0.txt")
    files = {
        p.relative_to(seed).as_posix(): {"size": p.stat().st_size, "sha256": sha256(p)}
        for p in sorted(seed.rglob("*")) if p.is_file()
    }
    write_json(seed / "seed-manifest.json", {
        "preset": "cities",
        "selection": cities,
        "build": manifest["build"],
        "manifest_sha256": sha256(day / "configurations.json"),
        "attribution": manifest["attribution"],
        "search_format": SEED_SEARCH_FORMAT,
        "files": files,
    })
    # The publisher may prune this date before the first patch from the image.
    hashes = dict(files)
    seed_manifest = seed / "seed-manifest.json"
    hashes["seed-manifest.json"] = {"size": seed_manifest.stat().st_size, "sha256": sha256(seed_manifest)}
    write_json(seed / ".generation.json", {
        "buildDate": manifest["build"]["date"],
        "buildVersion": manifest["build"]["version"],
        "patchVersion": manifest["build"]["patch_version"],
        "preset": "cities", "selection": cities, "files": hashes, "sources": sources,
    })
    for p in [seed, *seed.rglob("*")]:
        p.chmod(0o555 if p.is_dir() else 0o444)


def verify_patches(fresh, second, results):
    variants = sorted({p.parent.relative_to(fresh) for p in fresh.rglob("*.bin")})
    reports = [(results / str(d).replace("/", "_")).read_text().split() for d in variants]
    failed = [d for d, report in zip(variants, reports, strict=True)
              if report[0] != "PASS" or not (second / d / "patch.gcpatch").is_file()]
    if not variants or failed:
        for detail in results.glob("*.mismatches"):
            print(f"{detail.name}: {detail.read_text()}", file=sys.stderr)
        raise RuntimeError(f"fixture variants missing a verified patch: {failed}")
    for variant in variants:
        tool("verify_patch.sh", fresh / variant, second / variant)
    print(f"Verified {len(reports)} patch variants against a fresh rebuild, "
          f"{sum(int(v[1]) for v in reports)} client files", flush=True)


def build(bundle, scratch):
    run("sha256sum", "--quiet", "--strict", "-c", "inputs.sha256", cwd=HERE)
    first_pbf = HERE / "day-one.osm.pbf"
    second_pbf = scratch / "day-two.osm.pbf"
    run("pbf-apply", first_pbf, HERE / "day-two.osc", "-o", second_pbf,
        "--replication-timestamp", f"{DAY_TWO}T00:00:00Z")
    first, second, fresh = (scratch / name for name in ("first", "second", "fresh"))
    build_dataset(first, first_pbf)
    build_dataset(second, second_pbf, "--prev-output", first)
    build_dataset(fresh, second_pbf)
    results = scratch / "patch-results"
    tool("generate_patches.sh", first, second, results, scratch / "patch-logs")
    verify_patches(fresh, second, results)
    builds = bundle / "mirror/builds"
    config = fixture_template()
    old = publish_day(first, builds / DAY_ONE, config, DAY_ONE, None, scratch, manifest_sizes(scratch / "no-patches"))
    # The fixture publishes the builder's planet region under its own name.
    sizes = {field: {f"{REGION}/{name.removeprefix('planet/')}": size for name, size in dirs.items()}
             for field, dirs in manifest_sizes(scratch / "patch-logs").items()}
    new = publish_day(second, builds / DAY_TWO, config, DAY_TWO, DAY_ONE, scratch, sizes)
    write_json(builds / "latest.json", {
        "build_version": new["build"]["version"],
        "patch_version": new["build"]["patch_version"],
        "latest": DAY_TWO,
        "previous": DAY_ONE,
        "oldest_indexes": DAY_ONE,
        "oldest_patches": DAY_ONE,
        "updated_at": new["build"]["built_at"],
    })
    build_seed(first, builds / DAY_ONE, old, bundle / "seed/cities", scratch)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path, help="new output directory")
    parser.add_argument("scratch", type=Path, help="existing directory for temporary files")
    args = parser.parse_args()
    bundle = args.bundle.resolve()
    bundle.mkdir(parents=True)
    os.environ.update(LC_ALL="C", TZ="UTC")
    with TemporaryDirectory(dir=args.scratch.resolve(), prefix="immich-fixture-") as work:
        os.environ["TMPDIR"] = work
        build(bundle, Path(work))


if __name__ == "__main__":
    main()
