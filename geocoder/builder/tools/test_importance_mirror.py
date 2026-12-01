#!/usr/bin/env python3
"""Tests for Update Importance Inputs (geocoder-importance.yml): it checks nominatim.org's Wikipedia importance table
and secondary importance raster (importance_inputs.py) and mirrors them unchanged under a run's own key, which
geocoder/importance/latest.json names with each file's size and sha256, mirroring nothing while latest.json names the
files nominatim.org serves.
Run: python3 -m unittest discover -s geocoder/builder/tools"""
import gzip
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.join(HERE, "..", "..", "..")
WORKFLOWS = os.path.join(REPO, ".github", "workflows")
MIRROR = os.path.join(WORKFLOWS, "geocoder-importance.yml")
WIKIMEDIA = "wikimedia-importance.csv.gz"
SECONDARY = "wikimedia-secondary-importance.sql.gz"
NOMINATIM = "https://nominatim.org/data"

sys.path.insert(0, HERE)
from test_importance_inputs import HEADER, ROWS, dump, tile  # noqa: E402

def read(path):
    with open(path) as f:
        return f.read()


def step(text, name):
    """The lines of the workflow step `name`, but for its `- name:` line."""
    block = re.search(rf"^      - name: {re.escape(name)}\n((?:(?: {{8}}.*)?\n)*)", text, re.M)
    return block.group(1) if block else None


def script(text, name):
    """The `run:` script of the step `name`, dedented."""
    body = step(text, name)
    run = re.search(r"^        run: \|\n((?:(?: {10}.*)?\n)*)", body, re.M) if body else None
    return "".join(line[10:] + "\n" for line in run.group(1).splitlines()) if run else None



FAKE_CURL = r"""#!/bin/bash
out=""; url=""; format=""; head=""; agent=""
while [ $# -gt 0 ]; do
  case "$1" in
    -o) out=$2; shift 2 ;;
    -w) format=$2; shift 2 ;;
    -A|--user-agent) agent=$2; shift 2 ;;
    -I|-sSfLI) head=1; shift ;;
    --connect-timeout|--max-time|--retry|--retry-delay|--retry-max-time) shift 2 ;;
    -*) shift ;;
    *) url=$1; shift ;;
  esac
done
echo "$url" >> "$SERVED/calls"
case "$url" in https://nominatim.org/*) case "$agent" in ""|curl/*) exit 22 ;; esac ;; esac
path="$SERVED/${url#*://}"
{ [ -f "$path" ] && ! [ -f "$path.fail" ]; } || exit 22
if [ -z "$head" ]; then
  if [ -n "$out" ] && [ "$out" != /dev/null ]; then cp "$path" "$out"; elif [ -z "$out" ]; then cat "$path"; fi
fi
if [ -n "$format" ]; then
  lm=$(cat "$path.lm" 2> /dev/null || true)
  format=${format//'%header{last-modified}'/$lm}
  format=${format//'%header{content-length}'/$(stat -c%s "$path")}
  printf '%b' "$format"
fi
"""

# s5cmd as the mirror's steps run it: `cat SRC` prints $SERVED/s3/<SRC past s3://> (s5cmd 2.3's "given object
# ... not found" for none, a failed request beside a <path>.fail file); `cp FILE DST` puts FILE there and adds
# DST to $SERVED/uploads.
FAKE_S5CMD = r"""#!/bin/bash
while [ $# -gt 0 ]; do case "$1" in cat|cp) op=$1; shift; break ;; *) shift ;; esac; done
case "$op" in
  cat)
    path="$SERVED/s3/${1#s3://}"
    if [ -f "$path.fail" ]; then echo "ERROR \"cat $1\": InternalError: status code: 500" >&2; exit 1; fi
    if ! [ -f "$path" ]; then echo "ERROR \"cat $1\": given object $1 not found" >&2; exit 1; fi
    cat "$path" ;;
  cp) mkdir -p "$(dirname "$SERVED/s3/${2#s3://}")"; cp "$1" "$SERVED/s3/${2#s3://}"; echo "$2" >> "$SERVED/uploads" ;;
esac
"""

class Fixture(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        t = self.tmp.name
        self.served, self.work, self.bin, self.runner = (os.path.join(t, d) for d in ("served", "work", "bin", "runner"))
        for d in (self.served, self.work, self.bin, self.runner):
            os.makedirs(d)
        for name, text in (("curl", FAKE_CURL), ("s5cmd", FAKE_S5CMD)):
            with open(os.path.join(self.bin, name), "w") as f:
                f.write(text)
            os.chmod(os.path.join(self.bin, name), 0o755)

    def serve(self, path, data, last_modified=None):
        at = os.path.join(self.served, path)
        os.makedirs(os.path.dirname(at), exist_ok=True)
        with open(at, "wb") as f:
            f.write(data if isinstance(data, bytes) else data.encode())
        if last_modified is not None:
            with open(at + ".lm", "w") as f:
                f.write(last_modified)

    def calls(self):
        path = os.path.join(self.served, "calls")
        return read(path).split() if os.path.exists(path) else []

    def run_script(self, script_text, **env):
        output = os.path.join(self.tmp.name, "github_output")
        open(output, "w").close()
        base = {"PATH": f"{self.bin}:{os.environ['PATH']}", "SERVED": self.served, "WORKDIR": self.work,
                "GITHUB_OUTPUT": output, "RUNNER_TEMP": self.runner}
        done = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", script_text], env={**base, **env}, cwd=REPO,
                              capture_output=True, text=True, timeout=120)
        with open(output) as f:
            outputs = dict(line.rstrip("\n").split("=", 1) for line in f if "=" in line)
        return done, outputs


class MirrorTest(Fixture):
    WIKIMEDIA_LM = "Thu, 27 Nov 2025 08:22:00 GMT"
    SECONDARY_LM = "Sat, 04 May 2024 08:42:00 GMT"

    def setUp(self):
        super().setUp()
        self.text = read(MIRROR)
        self.table = gzip.compress((HEADER + ROWS).encode())
        self.raster = gzip.compress(dump(tile(), tile(west=-1.0)).encode())
        self.upstream()

    def upstream(self, table=None, raster=None, wikimedia_lm=WIKIMEDIA_LM, secondary_lm=SECONDARY_LM):
        """What nominatim.org serves."""
        self.serve(f"nominatim.org/data/{WIKIMEDIA}", self.table if table is None else table, wikimedia_lm)
        self.serve(f"nominatim.org/data/{SECONDARY}", self.raster if raster is None else raster, secondary_lm)

    def env(self, **extra):
        return {"S3_BUCKET": "bucket", "S3_ENDPOINT": "https://s3.example", "GITHUB_RUN_ID": "88",
                "GITHUB_RUN_ATTEMPT": "1", "GITHUB_SHA": "c0ffee", "GITHUB_ENV": os.path.join(self.tmp.name, "github_env"),
                "GITHUB_STEP_SUMMARY": os.path.join(self.tmp.name, "summary"), "WIKIMEDIA_URL": f"{NOMINATIM}/{WIKIMEDIA}",
                "SECONDARY_URL": f"{NOMINATIM}/{SECONDARY}", "MIN_WIKIMEDIA_ROWS": "4", "MIN_SECONDARY_TILES": "2",
                "USER_AGENT": re.search(r"(?m)^  USER_AGENT: (.+)$", self.text).group(1), "FORCE": "false", **extra}

    def run_step(self, name, **extra):
        body = script(self.text, name)
        self.assertIsNotNone(body, name)
        env = self.env(**extra)
        # The step's environment, as GitHub gives a later step what an earlier one wrote to GITHUB_ENV.
        if os.path.exists(env["GITHUB_ENV"]):
            for line in read(env["GITHUB_ENV"]).splitlines():
                key, value = line.split("=", 1)
                env[key] = value
        return self.run_script(body, **env)

    def mirror(self, attempt="1", **extra):
        """Every step a run that finds something to mirror runs, on a runner of its own; the Find step's run
        and outputs, and the last step's run (None where the Find step ended the run)."""
        shutil.rmtree(self.runner)
        os.makedirs(self.runner)
        if os.path.exists(self.env()["GITHUB_ENV"]):
            os.remove(self.env()["GITHUB_ENV"])
        found, outputs = self.run_step("Find the published files", GITHUB_RUN_ATTEMPT=attempt, **extra)
        if found.returncode != 0 or outputs.get("skip") == "true":
            return found, outputs, None
        for name in ("Download", "Check", "Upload to Tigris"):
            done, _ = self.run_step(name, GITHUB_RUN_ATTEMPT=attempt, **extra)
            if done.returncode != 0:
                return found, outputs, done
        return found, outputs, done

    def latest(self):
        return json.loads(read(os.path.join(self.served, "s3", "bucket", "geocoder", "importance", "latest.json")))

    def uploads(self):
        path = os.path.join(self.served, "uploads")
        return read(path).split() if os.path.exists(path) else []

    def held(self, key):
        with open(os.path.join(self.served, "s3", "bucket", "geocoder", key), "rb") as f:
            return f.read()

    def test_it_runs_weekly_and_on_request_one_run_at_a_time(self):
        self.assertRegex(self.text, r"(?m)^  schedule:\n    - cron: '47 3 \* \* 2'(?: +#.*)?$")
        self.assertRegex(self.text, r"(?m)^  workflow_dispatch:\n    inputs:\n      force:\n")
        self.assertRegex(self.text, r"(?m)^concurrency:\n  group: geocoder-importance\n  cancel-in-progress: false$")
        # Its first run comes before the first night that reads the table.
        self.assertIn("dispatch this workflow once right after the merge", self.text)
        self.assertIn("06:17 UTC", self.text)

    def test_only_the_steps_that_use_the_bucket_hold_its_write_key(self):
        keyed = [name for name in ("Install tools", "Find the published files", "Download", "Check", "Upload to Tigris",
                                   "Summary") if "secrets.TIGRIS_WRITE" in step(self.text, name)]
        self.assertEqual(keyed, ["Find the published files", "Upload to Tigris"])
        self.assertNotIn("secrets.", self.text.split("\njobs:")[0])

    def test_a_first_run_mirrors_both_files_under_its_own_key_and_latest_json_names_them(self):
        found, outputs, done = self.mirror()
        self.assertEqual(found.returncode, 0, found.stdout + found.stderr)
        self.assertEqual(outputs["skip"], "false")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        date = self.latest()["date"]
        self.assertRegex(date, r"^[0-9]{8}$")
        key = f"importance/{date}/88-1"
        self.assertEqual(self.uploads(), [f"s3://bucket/geocoder/{key}/{WIKIMEDIA}", f"s3://bucket/geocoder/{key}/{SECONDARY}",
                                          "s3://bucket/geocoder/importance/latest.json"])
        self.assertEqual(self.held(f"{key}/{WIKIMEDIA}"), self.table)
        self.assertEqual(self.held(f"{key}/{SECONDARY}"), self.raster)
        latest = self.latest()
        self.assertEqual(latest["wikimedia"], {"path": f"{key}/{WIKIMEDIA}", "rows": 4, "size": len(self.table),
                                               "sha256": hashlib.sha256(self.table).hexdigest(),
                                               "url": f"{NOMINATIM}/{WIKIMEDIA}", "last_modified": self.WIKIMEDIA_LM})
        self.assertEqual(latest["secondary"], {"path": f"{key}/{SECONDARY}", "tiles": 2, "size": len(self.raster),
                                               "sha256": hashlib.sha256(self.raster).hexdigest(),
                                               "url": f"{NOMINATIM}/{SECONDARY}", "last_modified": self.SECONDARY_LM})
        self.assertEqual(latest["commit"], "c0ffee")
        # The Download and Check steps never touch the bucket.
        for name in ("Download", "Check"):
            self.assertNotIn("s5cmd", script(self.text, name))
            self.assertNotIn("S5", script(self.text, name))

    def test_a_run_while_latest_json_names_the_files_nominatim_serves_mirrors_nothing_unless_forced(self):
        self.mirror()
        before, uploads = self.latest(), self.uploads()
        found, outputs, done = self.mirror(attempt="2")
        self.assertEqual(found.returncode, 0, found.stdout + found.stderr)
        self.assertEqual((outputs["skip"], done), ("true", None))
        self.assertEqual((self.latest(), self.uploads()), (before, uploads))
        # A forced run mirrors them again under keys of its own: the first's stay, and latest.json names the
        # second's.
        found, outputs, done = self.mirror(attempt="2", FORCE="true")
        self.assertEqual((outputs["skip"], done.returncode), ("false", 0), done.stdout + done.stderr)
        self.assertEqual(self.latest()["wikimedia"]["path"], before["wikimedia"]["path"].replace("/88-1/", "/88-2/"))
        self.assertEqual(self.held(before["wikimedia"]["path"]), self.table)

    def test_a_new_file_upstream_is_mirrored(self):
        self.mirror()
        newer = "Mon, 01 Mar 2027 08:00:00 GMT"
        longer = gzip.compress((HEADER + ROWS + "en\ta\tMore\t0.2\tQ9\n").encode())
        for attempt, kw in (("3", {"wikimedia_lm": newer}), ("4", {"secondary_lm": newer}), ("5", {"table": longer})):
            with self.subTest(**{k: str(v)[:20] for k, v in kw.items()}):
                self.upstream(**kw)
                found, outputs, done = self.mirror(attempt=attempt)
                self.assertEqual(outputs["skip"], "false")
                self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
                self.assertIn(f"/88-{attempt}/", self.latest()["wikimedia"]["path"])
                self.assertEqual(self.latest()["wikimedia"]["last_modified"], kw.get("wikimedia_lm", self.WIKIMEDIA_LM))
                # The next run finds it mirrored.
                self.assertEqual(self.mirror(attempt="9")[1]["skip"], "true")
                self.upstream()
        # nominatim.org giving no Last-Modified can't tell a file from the one mirrored: it is mirrored again.
        self.upstream(wikimedia_lm="")
        self.mirror(attempt="6")
        found, outputs, done = self.mirror(attempt="7")
        self.assertEqual((outputs["skip"], done.returncode), ("false", 0))
        self.assertIn("/88-7/", self.latest()["wikimedia"]["path"])

    def test_a_latest_json_that_cannot_be_read_fails_the_run_and_one_of_anything_else_is_mirrored_over(self):
        pointer = os.path.join(self.served, "s3", "bucket", "geocoder", "importance", "latest.json")
        os.makedirs(os.path.dirname(pointer))
        open(pointer + ".fail", "w").close()
        found, outputs, done = self.mirror()
        self.assertEqual(found.returncode, 1)
        self.assertIn("::error::Could not read geocoder/importance/latest.json", found.stdout)
        self.assertEqual(self.uploads(), [])
        os.remove(pointer + ".fail")
        for text in ("<html>", "[]", "{}"):
            with self.subTest(text=text):
                with open(pointer, "w") as f:
                    f.write(text)
                found, outputs, done = self.mirror()
                self.assertEqual((found.returncode, outputs["skip"]), (0, "false"), found.stdout + found.stderr)
                self.assertEqual(done.returncode, 0, done.stdout + done.stderr)

    def test_nominatim_org_is_asked_with_a_user_agent_of_its_own(self):
        agent = self.env()["USER_AGENT"]
        self.assertTrue(agent and not agent.startswith("curl/"), agent)
        found, outputs, done = self.mirror()
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        # Without it nominatim.org refuses every request, and the run fails.
        found, _, _ = self.mirror(attempt="2", FORCE="true", USER_AGENT="")
        self.assertNotEqual(found.returncode, 0)

    def test_nominatim_org_out_of_reach_fails_the_run(self):
        open(os.path.join(self.served, "nominatim.org", "data", SECONDARY + ".fail"), "w").close()
        found, _, _ = self.mirror()
        self.assertNotEqual(found.returncode, 0)
        self.assertEqual(self.uploads(), [])

    def test_a_file_the_builder_cannot_read_is_not_mirrored(self):
        for kw, why in (({"table": gzip.compress((HEADER + "en\ta\tTitle\t0.5\n").encode())}, "missing column"),
                        ({"table": gzip.compress(HEADER.encode())}, "0 rows, fewer than 4"),
                        ({"raster": gzip.compress(dump(tile()).encode())}, "1 tiles, fewer than 2"),
                        ({"raster": gzip.compress(dump(tile(), tile(srid=3857)).encode())}, "aligned WGS84")):
            with self.subTest(why=why):
                self.upstream(**kw)
                found, outputs, done = self.mirror()
                self.assertEqual(outputs["skip"], "false")
                self.assertNotEqual(done.returncode, 0, why)
                self.assertIn(why, done.stderr)
                self.assertEqual(self.uploads(), [])

    def test_a_change_to_the_workflow_runs_these_tests(self):
        paths = re.search(r"(?ms)^  pull_request:\n    paths:\n(.*?)^\S", read(os.path.join(WORKFLOWS, "geocoder-tests.yml"))).group(1)
        self.assertIn('".github/workflows/geocoder-importance.yml"', paths)


if __name__ == "__main__":
    unittest.main()
