"""Raw patch lengths from the diff, retained with the build manifest."""
import json
from pathlib import Path
import sys


def raw_sizes(log_dir):
    try:
        lines = (log_dir / "patch-raw-sizes.tsv").read_text().splitlines()
    except FileNotFoundError:
        return {}
    return {path: int(size) for path, size in (line.split("\t") for line in sorted(lines))}


if __name__ == "__main__":
    print(json.dumps(raw_sizes(Path(sys.argv[1]))))
