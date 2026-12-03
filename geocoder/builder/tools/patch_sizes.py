"""Raw patch lengths from the diff, retained with the build manifest."""
import json
from pathlib import Path
import sys


def raw_sizes(root):
    return {(p.parent.relative_to(root) / "patch.gcpatch").as_posix(): int(p.read_text())
            for p in sorted(root.rglob(".patch-raw-size"))}


if __name__ == "__main__":
    print(json.dumps(raw_sizes(Path(sys.argv[1]))))
