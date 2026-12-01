#!/usr/bin/env python3
"""Tests for the nightly's Wikipedia importance: its download step fetches the table geocoder/importance/latest.json
names (Update Importance Inputs mirrors it, test_importance_mirror), checks it against that latest.json and passes it
to build-index --wikimedia-importance, and a missing or wrong table fails the night.
Run: python3 -m unittest discover -s geocoder/builder/tools"""
import gzip
import hashlib
import json
import os
import re
import shlex
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from test_importance_inputs import HEADER, ROWS  # noqa: E402
from test_importance_mirror import WIKIMEDIA, WORKFLOWS, Fixture, read, script, step  # noqa: E402

NIGHTLY = os.path.join(WORKFLOWS, "geocoder-build.yml")
DOWNLOAD = "Download PBF and previous indexes"
BUILD = "Build geocoder index"


def importance_block():
    """The Download step's fetch of the Wikipedia importance, as bash, up to its pid."""
    text = script(read(NIGHTLY), DOWNLOAD)
    block = re.search(r"^# ── Background: Nominatim's Wikipedia importance ──\n.*?^IMPORTANCE_PID=\$!\n", text, re.M | re.S)
    return block.group(0) if block else None


def importance_wait():
    """The Download step's wait for the fetch, a line of the step's own after the fetch starts."""
    text = script(read(NIGHTLY), DOWNLOAD)
    started = text.find("IMPORTANCE_PID=$!\n")
    wait = re.compile(r'^wait "?\$IMPORTANCE_PID"?\n', re.M).search(text, started) if started >= 0 else None
    return wait.group(0) if wait else None


def build_run():
    """The Build step's build-index arguments and its run of build-index with them, as bash."""
    text = script(read(NIGHTLY), BUILD)
    args = re.search(r'^# Build args\n.*?(?=^echo "Building geocoder index)', text, re.M | re.S)
    run = re.search(r"^build-index .*\\\n(?: +.*\\\n)* +.*\n", text, re.M)
    return args.group(0) + run.group(0) if args and run else None


# curl as the steps run it: serves $SERVED/<the URL past its scheme> (with -o PATH, into PATH), fails (as --fail
# does) for any other or one beside a <path>.fail file, and for nominatim.org without a User-Agent of its own (it
# answers curl's with 403); a -w format gets %header{last-modified} from <path>.lm and %header{content-length} from
# the file's size, after the body (none with -I). Each URL goes to $SERVED/calls.
# build-index as the Build step runs it: writes each of its arguments on a line of $BUILD_INDEX_ARGS.
FAKE_BUILD_INDEX = '#!/bin/sh\nprintf "%s\\n" "$@" > "$BUILD_INDEX_ARGS"\n'


class NightlyTest(Fixture):
    TABLE = gzip.compress((HEADER + ROWS).encode())
    PATH = "importance/20261201/88-1/wikimedia-importance.csv.gz"

    def setUp(self):
        super().setUp()
        with open(os.path.join(self.bin, "build-index"), "w") as f:
            f.write(FAKE_BUILD_INDEX)
        os.chmod(os.path.join(self.bin, "build-index"), 0o755)

    def pin(self, path=PATH, size=None, sha=None, data=None):
        """latest.json naming `path` with `size` and `sha` (the table's own by default), the table served
        there unless `data` is False."""
        data = self.TABLE if data is None else data
        if data is not False:
            self.serve(f"bucket.example/geocoder/{path}", data)
        elif os.path.isfile(os.path.join(self.served, "bucket.example", "geocoder", path)):
            os.remove(os.path.join(self.served, "bucket.example", "geocoder", path))
        doc = {"date": "20261201", "wikimedia": {"path": path, "rows": 4,
                                                 "size": len(self.TABLE) if size is None else size,
                                                 "sha256": sha or hashlib.sha256(self.TABLE).hexdigest()}}
        self.serve("bucket.example/geocoder/importance/latest.json", json.dumps(doc))

    def run_block(self):
        block, wait = importance_block(), importance_wait()
        self.assertIsNotNone(block)
        self.assertIsNotNone(wait, "the Download step doesn't wait for the importance")
        return self.run_script(block + wait, S3_PUBLIC_URL="https://bucket.example")

    def assert_fails(self, why):
        done, outputs = self.run_block()
        self.assertNotEqual(done.returncode, 0, why)
        self.assertIn("::error::[importance]", done.stdout, why)
        self.assertEqual(outputs, {}, why)
        self.assertFalse(os.path.exists(os.path.join(self.work, WIKIMEDIA)), why)
        return done

    def test_the_table_latest_json_names_is_downloaded_checked_and_given_to_the_build(self):
        self.pin()
        done, outputs = self.run_block()
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual(outputs, {"wikimedia_importance": os.path.join(self.work, WIKIMEDIA)})
        with open(outputs["wikimedia_importance"], "rb") as f:
            self.assertEqual(f.read(), self.TABLE)
        self.assertEqual(self.calls(), ["https://bucket.example/geocoder/importance/latest.json",
                                        f"https://bucket.example/geocoder/{self.PATH}"])
        self.assertNotRegex(importance_block(), r"https?://[^\s\"']*nominatim\.org")

    def test_a_bucket_without_latest_json_fails_the_night(self):
        done = self.assert_fails("no latest.json")
        self.assertIn("No Wikipedia importance named by https://bucket.example/geocoder/importance/latest.json", done.stdout)
        self.assertIn("run Update Importance Inputs", done.stdout)

    def test_a_latest_json_that_names_no_table_of_a_runs_own_key_fails_the_night(self):
        for path in ("importance/latest/wikimedia-importance.csv.gz", "importance/20261201/wikimedia-importance.csv.gz",
                     "importance/2026-12-01/88-1/wikimedia-importance.csv.gz",
                     "importance/20261201/88-1/wikimedia-secondary-importance.sql.gz", ""):
            with self.subTest(path=path):
                self.pin(path=path, data=None if path else False)
                self.assert_fails(path)
        for text in ("<html>", "[]", '{"wikimedia": null}', json.dumps({"wikimedia": {"path": self.PATH, "size": 3}})):
            with self.subTest(text=text):
                self.serve("bucket.example/geocoder/importance/latest.json", text)
                self.assert_fails(text)

    def test_a_table_that_is_not_the_one_latest_json_names_fails_the_night(self):
        for kw in ({"sha": "0" * 64}, {"size": 7}, {"data": False}, {"data": self.TABLE[:-1]}):
            with self.subTest(**{k: str(v)[:20] for k, v in kw.items()}):
                self.pin(**kw)
                done = self.assert_fails(kw)
                self.assertIn("not the file latest.json names", done.stdout)

    # A stalled bucket costs curl its --max-time an attempt: as the marine areas' fetch, the fetch with its retries
    # ends while the step has time left, as the watchdog retries no cancelled step.
    def test_the_fetch_with_its_retries_ends_before_the_step_times_out(self):
        call = re.search(r"^curl ((?:.*\\\n)*.*)", importance_block(), re.M)
        args = shlex.split(call.group(1).replace("\\\n", " "))
        limits = {a: int(v) for a, v in zip(args, args[1:])
                  if a in ("--max-time", "--retry", "--retry-delay", "--retry-max-time")}
        attempt, retries, delay = limits["--max-time"], limits.get("--retry", 0), limits.get("--retry-delay", 0)
        longest = (retries + 1) * attempt + retries * delay
        if retries and limits.get("--retry-max-time"):
            longest = min(longest, limits["--retry-max-time"] + delay + attempt)
        download = script(read(NIGHTLY), DOWNLOAD)
        step_seconds = int(re.search(r"^STEP_SECONDS=(\d+)$", download, re.M).group(1))
        self.assertLessEqual(longest, step_seconds - 120, limits)

    def build_index_args(self, importance):
        """build-index's arguments as the Build step runs it, its $WIKIMEDIA_IMPORTANCE_FILE `importance`: the
        run and its arguments (None where it failed)."""
        block = build_run()
        self.assertIsNotNone(block)
        recorded = os.path.join(self.tmp.name, "build-index-args")
        if os.path.exists(recorded):
            os.remove(recorded)
        places = os.path.join(self.tmp.name, "postal_places.tsv.gz")
        with open(places, "wb") as f:
            f.write(b"x")
        done, _ = self.run_script(block, WIKIMEDIA_IMPORTANCE_FILE=importance, POSTAL_PLACES_FILE=places,
                           BUILD_INDEX_ARGS=recorded)
        return done, read(recorded).splitlines() if done.returncode == 0 else None

    def test_build_index_takes_the_table(self):
        text = read(NIGHTLY)
        self.assertIn("WIKIMEDIA_IMPORTANCE_FILE: ${{ steps.download.outputs.wikimedia_importance }}",
                      step(text, BUILD))
        table = os.path.join(self.work, WIKIMEDIA)
        with open(table, "wb") as f:
            f.write(self.TABLE)
        done, args = self.build_index_args(table)
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual([args[i:i + 2] for i, a in enumerate(args) if a == "--wikimedia-importance"],
                         [["--wikimedia-importance", table]])
        # The raster is the host builds' alone.
        self.assertNotIn("--secondary-importance", args)

    def test_a_build_without_the_table_fails(self):
        empty = os.path.join(self.work, "empty.csv.gz")
        open(empty, "w").close()
        for given in ("", os.path.join(self.work, "gone.csv.gz"), empty):
            with self.subTest(importance=given):
                done, args = self.build_index_args(given)
                self.assertEqual(done.returncode, 1)
                self.assertIn("::error::No Wikipedia importance", done.stdout)
                self.assertIsNone(args)


if __name__ == "__main__":
    unittest.main()
