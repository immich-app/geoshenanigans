"""Per-directory byte counts from diff and verification, keyed by patch path."""
import json
from pathlib import Path
import sys


def sizes(log_dir, name):
    try:
        lines = (log_dir / f"patch-{name}-sizes.tsv").read_text().splitlines()
    except FileNotFoundError:
        return {}
    return {path: int(size) for path, size in (line.split("\t") for line in sorted(lines))}


def manifest_sizes(log_dir):
    return {f"patch_{kind}_sizes": sizes(log_dir, kind) for kind in ("raw", "scratch")}


if __name__ == "__main__":
    print(json.dumps(manifest_sizes(Path(sys.argv[1]))))
