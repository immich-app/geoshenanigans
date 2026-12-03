"""Exercise the nightly's latest.json publication and cleanup against a local bucket."""
from datetime import date, timedelta
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from test_nightly_steps import NIGHTLY, REPO, step_script, workflow_yaml


TODAY = date(2026, 1, 5)
BUILD_VERSION = json.loads((Path(REPO) / "geocoder/builder/configurations.template.json").read_text())["build"]["version"]
MANIFEST = "configurations.json"
CHECKSUMS = "checksums.sha256"
PATCHES = ("planet/admin-minimal/patch.gcpatch", "antarctica/full/patch.gcpatch")
FULL_ONLY = ("planet/admin-minimal/cells.bin.zst", "planet/admin-minimal/attribution.json",
             "planet/admin-minimal/checksums.sha256", "configurations-json", "planet-not-a-gcpatch")
FAKE_S5 = r'''
s5cmd() {
    shift 6
    local url=${2:-}
    local dest=${url#s3://bucket/geocoder/builds}
    case "$1:$dest" in
        ls:/) find "$BUCKET" -mindepth 1 -maxdepth 1 -type d -printf 'DIR %f/\n' ;;
        ls:/*/\*)
            test "${dest%/*}" != "/${FAILED_LISTING:-}" || return 1
            find "$BUCKET/${dest%/*}" -type f -printf '2026/01/01 00:00:00 1 %P\n' ;;
        ls:/*/) test -d "$BUCKET/$dest" ;;
        cat:/*) cat "$BUCKET/$dest" ;;
        pipe:/latest.json) cat > "$BUCKET/$dest" ;;
        rm:/*/\*) rm -r "$BUCKET/${dest%/*}" ;;
        run:)
            while read -r cmd key; do
                test "$cmd" = rm
                rm "$BUCKET/${key#s3://bucket/geocoder/builds/}"
            done ;;
        *) echo "Unexpected s5cmd call: $*" >&2; return 1 ;;
    esac
}
S5='s5cmd --endpoint-url local --retry-count 5 --numworkers 32'
'''


def days_ago(days):
    return str(TODAY - timedelta(days=days))


class BuildRetentionTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.bucket = Path(scratch.name) / "builds"
        self.bucket.mkdir()

    def build(self, days, previous_days=None):
        root = self.bucket / days_ago(days)
        root.mkdir()
        previous = None if previous_days is None else days_ago(previous_days)
        (root / MANIFEST).write_text(json.dumps({"build": {"version": BUILD_VERSION, "previous": previous}}))
        for key in FULL_ONLY + (() if previous is None else PATCHES):
            path = root / key
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(f"{root.name}/{key}\n")
        keys = sorted(path.relative_to(root) for path in root.rglob("*") if path.is_file())
        (root / CHECKSUMS).write_text("".join(f"{self.digest(root / key)}  ./{key}\n" for key in keys))

    @staticmethod
    def digest(path):
        return hashlib.sha256(path.read_bytes()).hexdigest()

    def publish_and_prune(self, previous_days=None, *, failed_listing=None):
        self.build(0, previous_days)
        finalize = step_script("Finalize upload and configurations.json")
        publish = finalize.split("# ── Update latest.json ──\n")[1].split('echo "Upload complete."')[0]
        cleanup = step_script("Cleanup old Tigris builds").split("# memwatch logs are keyed")[0]
        env = dict(os.environ, BUCKET=str(self.bucket), GITHUB_WORKSPACE=REPO,
                   WORKDIR=str(self.bucket.parent), NEW_DATE=str(TODAY),
                   S3_BUCKET="bucket", S3_PREFIX="geocoder", S3_ENDPOINT="local",
                   FAILED_LISTING="" if failed_listing is None else days_ago(failed_listing),
                   HAS_PREVIOUS="false" if previous_days is None else "true",
                   OLD_DATE="" if previous_days is None else days_ago(previous_days))
        settings = workflow_yaml(NIGHTLY)["env"]
        for key in ("KEEP_FULL_DAYS", "KEEP_PATCH_DAYS"):
            env[key] = str(settings[key])
        (self.bucket.parent / "output").symlink_to(self.bucket / str(TODAY), target_is_directory=True)
        result = subprocess.run(["bash", "-euo", "pipefail", "-c", FAKE_S5 + publish + cleanup],
                                env=env, capture_output=True, text=True, cwd=REPO, timeout=15)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        return json.loads((self.bucket / "latest.json").read_text())

    def assert_hops(self, latest, expected_days, oldest_days):
        self.assertEqual(latest["oldest_patches"], days_ago(oldest_days))
        current = latest["latest"]
        hops = []
        while current != latest["oldest_patches"]:
            self.assertNotIn(current, hops)
            hops.append(current)
            root = self.bucket / current
            checksums = dict(line.split()[::-1] for line in (root / CHECKSUMS).read_text().splitlines())
            for key in (MANIFEST, *PATCHES):
                self.assertTrue((root / key).is_file(), f"{current}/{key}")
                self.assertEqual(self.digest(root / key), checksums[f"./{key}"])
            current = json.loads((root / MANIFEST).read_text())["build"]["previous"]
        self.assertEqual(hops, [days_ago(days) for days in expected_days])

    def test_both_cutoffs_include_their_boundary_date(self):
        self.build(15)
        for days in range(14, 0, -1):
            self.build(days, days + 1)
        latest = self.publish_and_prune(1)
        for days in (0, 2):
            for key in FULL_ONLY:
                self.assertTrue((self.bucket / days_ago(days) / key).is_file())
        for days in (3, 13):
            root = self.bucket / days_ago(days)
            self.assertEqual({str(path.relative_to(root)) for path in root.rglob("*") if path.is_file()},
                             {MANIFEST, CHECKSUMS, *PATCHES})
        self.assertFalse((self.bucket / days_ago(14)).exists())
        self.assertFalse((self.bucket / days_ago(15)).exists())
        self.assertEqual(latest["oldest_indexes"], days_ago(2))
        self.assert_hops(latest, range(14), 14)

    def test_a_skipped_nightly_uses_the_manifest_predecessor(self):
        self.build(6)
        self.build(4, 6)
        self.build(1, 4)
        latest = self.publish_and_prune(1)
        self.assertFalse((self.bucket / days_ago(2)).exists())
        self.assert_hops(latest, [0, 1, 4], 6)

    def test_a_fresh_build_breaks_the_chain_even_with_older_patches(self):
        self.build(6)
        self.build(5, 6)
        self.build(3)
        self.build(1, 3)
        latest = self.publish_and_prune(1)
        self.assertTrue((self.bucket / days_ago(5) / PATCHES[0]).is_file())
        self.assert_hops(latest, [0, 1], 3)

    def test_a_missing_chain_object_stops_advertising_at_that_build(self):
        for key in (MANIFEST, CHECKSUMS, *PATCHES):
            with self.subTest(key=key), tempfile.TemporaryDirectory() as scratch:
                self.bucket = Path(scratch) / "builds"
                self.bucket.mkdir()
                self.build(4)
                self.build(3, 4)
                self.build(1, 3)
                (self.bucket / days_ago(3) / key).unlink()
                latest = self.publish_and_prune(1)
                self.assert_hops(latest, [0, 1], 3)

    def test_a_patch_without_its_checksum_stops_the_chain(self):
        self.build(2)
        self.build(1, 2)
        checksums = self.bucket / days_ago(1) / CHECKSUMS
        lines = checksums.read_text().splitlines(keepends=True)
        checksums.write_text("".join(line for line in lines if PATCHES[0] not in line))
        self.assert_hops(self.publish_and_prune(1), [0], 1)

    def test_a_checksum_list_and_bucket_without_patches_stop_the_chain(self):
        self.build(2)
        self.build(1, 2)
        root = self.bucket / days_ago(1)
        for key in PATCHES:
            (root / key).unlink()
        (root / CHECKSUMS).write_text(f"{self.digest(root / MANIFEST)}  ./{MANIFEST}\n")
        self.assert_hops(self.publish_and_prune(1), [0], 1)

    def test_a_listing_failure_stops_the_chain(self):
        self.build(2)
        self.build(1, 2)
        latest = self.publish_and_prune(1, failed_listing=1)
        self.assert_hops(latest, [0], 1)

    def test_a_predecessor_must_be_older_than_its_build(self):
        self.build(1, 1)
        latest = self.publish_and_prune(1)
        self.assert_hops(latest, [0], 1)

    def test_a_fresh_latest_build_does_not_advertise_patches(self):
        self.build(3)
        self.build(2, 3)
        latest = self.publish_and_prune()
        self.assert_hops(latest, [], 0)
