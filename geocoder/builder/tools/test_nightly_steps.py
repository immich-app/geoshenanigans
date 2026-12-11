#!/usr/bin/env python3
"""Tests for the order of the nightly's steps and what runs beside what: the day's diff and today's PBF in the
download, the Rust toolchain in the background, the place search beside compression and the patches from
build-index's exit, and the sidecars' upload beside them; and which runs the watchdog retries.
Run: python3 -m unittest discover -s geocoder/builder/tools (the tests that parse a workflow need PyYAML, Debian's
python3-yaml, which geocoder-tests.yml installs)."""
import gzip
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.parse

HERE = os.path.dirname(os.path.abspath(__file__))
NIGHTLY = os.path.join(HERE, "..", "..", "..", ".github", "workflows", "geocoder-build.yml")
WATCHDOG = os.path.join(HERE, "..", "..", "..", ".github", "workflows", "geocoder-build-watchdog.yml")
# The checkout the watchdog's steps run in.
REPO = os.path.join(HERE, "..", "..", "..")


def nightly():
    with open(NIGHTLY) as f:
        return f.read()


WORKFLOWS = os.path.dirname(NIGHTLY)


def workflow_yaml(path):
    """The workflow at path as GitHub reads it: parsed YAML."""
    import yaml
    with open(path) as f:
        return yaml.safe_load(f)


def steps():
    """The nightly's steps in order, each its name (or its action) and its lines."""
    found = re.findall(r"^      - (?:name: (.+)|uses: (\S+).*)\n((?:(?: {8}.*)?\n)*)", nightly(), re.M)
    return [(name or uses, body) for name, uses, body in found]


def step(name):
    return dict(steps())[name]


def step_script(name):
    run = re.search(r"^        run: \|\n((?:(?: {10}.*)?\n)*)", step(name), re.M)
    return "".join(line[10:] + "\n" for line in run.group(1).splitlines())


def index_of(name):
    return [n for n, _ in steps()].index(name)


def loop_of(script, first):
    """The lines of `script` from the first that starts with `first` (indentation aside) to its loop's `done`."""
    lines = script.splitlines()
    at = next(i for i, line in enumerate(lines) if line.lstrip().startswith(first))
    end = next(i for i in range(at, len(lines)) if re.search(r"(^|; )done$", lines[i].strip()))
    return "\n".join(line.strip() for line in lines[at:end + 1]) + "\n"


def block_at(script, first):
    """The lines of `script` from the first that is `first` (indentation aside) to the `fi` that closes it."""
    lines = script.splitlines()
    at = next(i for i, line in enumerate(lines) if line.strip() == first)
    indent = lines[at][:len(lines[at]) - len(lines[at].lstrip())]
    end = next(i for i in range(at + 1, len(lines)) if lines[i] == indent + "fi")
    return "\n".join(line[len(indent):] for line in lines[at:end + 1]) + "\n"


class DownloadTest(unittest.TestCase):
    # On a normal night today's PBF isn't in the cache: one look, with no retries and their sleeps (15 s a night).
    # DownloadStepTest counts the looks of a run.
    def test_todays_pbf_is_looked_for_once(self):
        script = step_script("Download PBF and previous indexes")
        looks = re.findall(r".*planet-\$\{TODAY\}\.osm\.pbf.*", script)
        self.assertEqual(len([line for line in looks if " ls " in line]), 1, looks)
        self.assertNotIn("cache_exists \"s3://$CACHE_BUCKET/$PBF_CACHE/planet-${TODAY}", script)
        self.assertIn('cache_exists "s3://$CACHE_BUCKET/geocoder-cache/planet-${YESTERDAY}.osm.pbf"', script)

    # The day's diff comes down once the PBF is down, at most 10 minutes with its retries (fetch_day_diff.sh), and
    # the step waits for it last: beside the PBF it ended 20 to 25 s after it on the runner, alone it takes 12 to 14.
    def test_the_days_diff_comes_down_once_the_pbf_is_down(self):
        script = step_script("Download PBF and previous indexes")
        self.assertIn("TODAY_SEQ: ${{ steps.setup.outputs.today_seq }}", step("Download PBF and previous indexes"))
        fetch = script.index('fetch_day_diff.sh" "$TODAY_SEQ" "$WORKDIR/diff-today.osc.gz" "$DIFF_SECONDS" \\\n')
        self.assertGreater(fetch, script.index('echo "pbf_source=$PBF_SOURCE" >> "$GITHUB_OUTPUT"'))
        self.assertGreater(script.index('wait "$DIFF_PID"'), script.index("wait $EXTRAS_PID"))

    # The fetch's time comes from the step's timeout (DownloadStepTest), which the script can't read: it says it.
    def test_the_step_knows_its_timeout(self):
        name = "Download PBF and previous indexes"
        minutes = next(s["timeout-minutes"] for job in workflow_yaml(NIGHTLY)["jobs"].values()
                       for s in job.get("steps", []) if s.get("name") == name)
        self.assertIn(f"\nSTEP_SECONDS={minutes * 60}\n", step_script(name))

    def run_apply(self, diff, server="ok", pbf_date=None):
        """Apply replication diffs from yesterday's PBF, with a diff from the download (bytes, or None), and a curl,
        pbf-apply, gzip -t and timeout that log their calls; curl gets the diff when `server` is "ok", and stalls when
        it is "stall", in which case the timeout gives it 1 s whatever it is asked. With `pbf_date` the PBF is the
        mirror's, its header's replication timestamp that ("": none). Returns the step's run and the calls."""
        root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, root)
        work, bin_dir = os.path.join(root, "work"), os.path.join(root, "bin")
        self.work = work
        os.makedirs(work)
        os.makedirs(bin_dir)
        calls = os.path.join(root, "calls")
        fetch = 'echo "<osmChange/>" | gzip -c > "$out"\n' if server == "ok" else 'echo x > "$out"\nexec sleep 300\n'
        timeout = shutil.which("timeout")
        fakes = {"curl": f'echo "curl $*" >> {calls}\nout=""\n'
                         'while [ $# -gt 0 ]; do [ "$1" = -o ] && out=$2; shift; done\n' + fetch,
                 "pbf-apply": f'echo "pbf-apply $*" >> {calls}\n: > "{work}/planet-tmp.osm.pbf"\n',
                 "gzip": f'[ "$1" = -t ] && echo "gzip $*" >> {calls}\nexec {shutil.which("gzip")} "$@"\n',
                 "timeout": f'echo "timeout $*" >> {calls}\n'
                            + ('shift\nexec ' + timeout + ' 1 "$@"\n' if server == "stall" else f'exec {timeout} "$@"\n'),
                 "df": "exit 0\n",
                 "osmium": f'echo "osmium $*" >> {calls}\necho "{pbf_date or ""}"\n'}
        for tool, body in fakes.items():
            with open(os.path.join(bin_dir, tool), "w") as f:
                f.write("#!/bin/sh\n" + body)
            os.chmod(os.path.join(bin_dir, tool), 0o755)
        open(os.path.join(work, "planet.osm.pbf"), "w").close()
        if diff is not None:
            with open(os.path.join(work, "diff-today.osc.gz"), "wb") as f:
                f.write(diff)
        env = {"PATH": f"{bin_dir}:{os.environ['PATH']}", "WORKDIR": work, "TODAY": "2026-11-21", "TODAY_SEQ": "4710",
               "PBF_SOURCE": "yesterday" if pbf_date is None else "mirror",
               "GITHUB_WORKSPACE": os.path.join(HERE, "..", "..", "..")}
        try:
            done = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", step_script("Apply replication diffs")],
                                  env=env, capture_output=True, text=True, timeout=60)
        except subprocess.TimeoutExpired:
            self.fail("the apply hung")
        if not os.path.exists(calls):
            return done, []
        with open(calls) as f:
            return done, f.read().splitlines()

    def assert_the_diff_was_applied(self, call):
        """`call`, pbf-apply's, applies the day's diff to yesterday's PBF."""
        self.assertEqual(call.split()[:5], ["pbf-apply", f"{self.work}/planet.osm.pbf", f"{self.work}/diff-today.osc.gz",
                                            "-o", f"{self.work}/planet-tmp.osm.pbf"])

    # fetch_day_diff.sh leaves the diff only once gzip -t has passed (FetchDayDiffTest): the apply takes it as it is.
    def test_the_apply_takes_the_downloads_diff_untested(self):
        done, calls = self.run_apply(gzip.compress(b"<osmChange/>"))

        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual([c.split()[0] for c in calls], ["pbf-apply"])
        self.assert_the_diff_was_applied(calls[0])

    # Through fetch_day_diff.sh, within its 10 minutes, retries included.
    def test_the_apply_fetches_and_tests_the_diff_itself_when_the_download_left_none(self):
        done, calls = self.run_apply(None)

        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual([c.split()[0] for c in calls], ["timeout", "curl", "gzip", "pbf-apply"])
        self.assertEqual(calls[0].split()[1], "600")
        self.assertIn(" curl ", calls[0])
        self.assertIn(" gzip -t ", calls[0])
        self.assertIn("/replication/day/000/004/710.osc.gz", calls[1])
        self.assertEqual(calls[2].split()[1], "-t")
        self.assert_the_diff_was_applied(calls[3])

    # The mirror's PBF, planet-latest, is a few days behind the build's date: the days' diffs come down and are
    # applied to it in order.
    def test_a_mirror_pbf_takes_the_diffs_of_the_days_since_it(self):
        done, calls = self.run_apply(None, pbf_date="2026-11-19T00:00:00Z")

        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual([c.split()[0] for c in calls], ["osmium", "curl", "gzip", "curl", "gzip", "pbf-apply"])
        self.assertIn("/replication/day/000/004/709.osc.gz", calls[1])
        self.assertIn("/replication/day/000/004/710.osc.gz", calls[3])
        self.assertEqual(calls[5].split()[2:4], [f"{self.work}/diff-4709.osc.gz", f"{self.work}/diff-4710.osc.gz"])

    # It can't be wound back: one of a later date than the build's (a dispatch of a past date, once the cache has
    # dropped that day's PBF) fails the step rather than build the later data under the earlier date, as does one
    # whose date can't be read.
    def test_a_mirror_pbf_newer_than_the_build_or_of_no_date_fails_the_step(self):
        for pbf_date in ("2026-11-22T00:00:00Z", ""):
            with self.subTest(pbf_date=pbf_date):
                done, calls = self.run_apply(None, pbf_date=pbf_date)

                self.assertNotEqual(done.returncode, 0, done.stdout + done.stderr)
                self.assertIn("::error::", done.stdout)
                self.assertEqual([c.split()[0] for c in calls], ["osmium"])

    # A server that stalls fails the step at the fetch's limit, a failure the watchdog retries, where a fetch without
    # one would hold the step to its 120-minute timeout, a cancelled step it doesn't.
    def test_a_stalled_server_fails_the_apply_at_the_fetchs_limit(self):
        done, calls = self.run_apply(None, server="stall")

        self.assertNotEqual(done.returncode, 0)
        self.assertEqual([c.split()[0] for c in calls], ["timeout", "curl"])
        self.assertIn("::error::", done.stdout)


# The download step's tools as the step runs them. s5cmd lists the keys of $FAKE_CACHED (":"-separated, under the
# cache bucket) and copies any to a local path, the PBF in $FAKE_PBF_SECONDS by the step's clock (date), and a fifth of
# a second by the wall's, after which it logs "copied <path>"; curl answers the wikidata, TIGER, postal places and
# importance lookups and downloads (none of the last with $FAKE_NO_IMPORTANCE), and the day's diff as $FAKE_DIFF says: "ok" (a gzip), "bad" (bytes that are no gzip), or "stall" (it
# writes its pid to $FAKE_DIFF_PID and never ends); aria2c (the mirror) writes the PBF. Each call goes to $FAKE_CALLS.
FAKE_S5CMD = r"""#!{python}
import os, sys, time
args = sys.argv[1:]
with open(os.environ["FAKE_CALLS"], "a") as f:
    f.write("s5cmd " + " ".join(args) + "\n")
verb = next(a for a in args if a in ("ls", "cp", "rm", "cat"))
rest = [a for a in args[args.index(verb) + 1:] if not a.startswith("--") and not a.isdigit()]
if verb == "cat":
    # The build bucket holds no build: no configurations.json of today, no latest.json, so no postal cities of
    # yesterday, as s5cmd 2.3 says it.
    sys.exit('ERROR "cat ' + rest[0] + '": given object ' + rest[0] + ' not found')
if verb == "ls":
    key = rest[0].split("/", 3)[3]
    if key not in os.environ.get("FAKE_CACHED", "").split(":"):
        sys.exit("ERROR no object found")
    print("2026/11/21 06:00:00          99 " + os.path.basename(key))
elif verb == "cp" and not rest[1].startswith("s3://"):
    if rest[1].endswith("/planet.osm.pbf"):
        time.sleep(0.2)
    with open(rest[1], "wb") as f:
        f.write(b"pbf")
    if rest[1].endswith("/planet.osm.pbf"):
        with open(os.environ["FAKE_CLOCK"], "w") as f:
            f.write(os.environ["FAKE_PBF_SECONDS"])
        with open(os.environ["FAKE_CALLS"], "a") as f:
            f.write("copied " + rest[1] + "\n")
"""

# date +%s is the time plus the seconds in $FAKE_CLOCK, which the PBF's copy writes: the PBF took that long.
FAKE_DATE = """#!/bin/sh
if [ "$1" = +%s ]; then echo $(( $({date} +%s) + $(cat "$FAKE_CLOCK" 2> /dev/null || echo 0) )); else exec {date} "$@"; fi
"""

FAKE_TIMEOUT = """#!/bin/sh
echo "timeout $*" >> "$FAKE_CALLS"
exec {timeout} "$@"
"""

FAKE_CURL = r"""#!{python}
import gzip, hashlib, json, os, sys, time
args = sys.argv[1:]
with open(os.environ["FAKE_CALLS"], "a") as f:
    f.write("curl " + " ".join(args) + "\n")
url = next(a for a in args if a.startswith("http"))
out = args[args.index("-o") + 1] if "-o" in args else None
def put(data):
    with open(out, "wb") as f:
        f.write(data)
if url.endswith("/geocoder/wikidata/latest.json"):
    print(json.dumps({{"dump_date": "20261101", "size_bytes": 2000, "path": "wikidata/20261101/1-2/qid_sitelinks.bin"}}))
elif url.endswith("/qid_sitelinks.bin") or url.endswith(".csv.tar.gz"):
    put(b"x" * 2000)
elif url.endswith("/geocoder/tiger/latest.json"):
    print(json.dumps({{"year": "2025"}}))
elif url.endswith("/geocoder/geonames/latest.json") and os.environ.get("FAKE_NO_POSTAL"):
    sys.exit(22)
elif url.endswith("/geocoder/geonames/latest.json"):
    places = b"US\t19026\tDrexel Hill\tPA\n"
    print(json.dumps({{"path": "geonames/20261116/1-2/postal_places.tsv.gz", "size": len(places),
                      "sha256": hashlib.sha256(places).hexdigest(), "rows": 1}}))
elif url.endswith("/geocoder/geonames/20261116/1-2/postal_places.tsv.gz"):
    put(b"US\t19026\tDrexel Hill\tPA\n")
elif url.endswith("/geocoder/importance/latest.json") and os.environ.get("FAKE_NO_IMPORTANCE"):
    sys.exit(22)
elif url.endswith("/geocoder/importance/latest.json"):
    table = gzip.compress(b"language\ttype\ttitle\timportance\twikidata_id\n", mtime=0)
    print(json.dumps({{"wikimedia": {{"path": "importance/20261201/1-2/wikimedia-importance.csv.gz",
                                     "size": len(table), "sha256": hashlib.sha256(table).hexdigest(), "rows": 0}}}}))
elif url.endswith("/geocoder/importance/20261201/1-2/wikimedia-importance.csv.gz"):
    put(gzip.compress(b"language\ttype\ttitle\timportance\twikidata_id\n", mtime=0))
elif "/replication/day/" in url and os.environ["FAKE_DIFF"] == "stall":
    with open(os.environ["FAKE_DIFF_PID"], "w") as f:
        f.write(str(os.getpid()))
    time.sleep(300)
elif "/replication/day/" in url and os.environ["FAKE_DIFF"] == "bad":
    put(b"<osmChange/>")
elif "/replication/day/" in url:
    put(gzip.compress(b"<osmChange/>"))
else:
    sys.exit(22)
"""

FAKE_ARIA2C = r"""#!/bin/sh
echo "aria2c $*" >> "$FAKE_CALLS"
while [ $# -gt 0 ]; do case $1 in -d) d=$2 ;; -o) o=$2 ;; esac; shift; done
echo pbf > "$d/$o"
"""


# s5cmd as the patch step runs it: each call appends its arguments to $WORKDIR/s5cmd.log, and a `run` each line of
# the commands it reads (on stdin, or from the file it names), as it reads them.
LOGGING_S5CMD = r"""#!/bin/sh
echo "$*" >> "$WORKDIR/s5cmd.log"
for last; do :; done
case $last in
  run) while IFS= read -r line; do echo "$line" >> "$WORKDIR/s5cmd.log"; done ;;
  *.run) while IFS= read -r line; do echo "$line" >> "$WORKDIR/s5cmd.log"; done < "$last" ;;
esac
"""


def written(path):
    """The line in the status file at `path` once written whole (`echo $? > path`), else ""."""
    try:
        with open(path) as f:
            text = f.read()
    except FileNotFoundError:
        return ""
    return text if text.endswith("\n") else ""


def alive(pid):
    """Whether process `pid` runs (a zombie counts as ended)."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] != "Z"
    except FileNotFoundError:
        return False


def running_from(root):
    """The processes (zombies aside) whose command line names a path under `root`."""
    found = []
    for pid in os.listdir("/proc"):
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                cmdline = f.read()
        except OSError:
            continue
        if pid.isdigit() and int(pid) != os.getpid() and root.encode() in cmdline and alive(int(pid)):
            found.append(int(pid))
    return found


def kill_running_from(root):
    """Kills the processes running_from(root); returns them."""
    found = running_from(root)
    for pid in found:
        try:
            os.kill(pid, 9)
        except ProcessLookupError:
            pass
    return found


class DownloadStepTest(unittest.TestCase):
    """The download step, run with the fakes above: only a run that applies the day's diff to yesterday's PBF
    fetches it, once the PBF is down, and waits for it."""

    def setUp(self):
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root)
        self.work, self.bin = os.path.join(self.root, "work"), os.path.join(self.root, "bin")
        os.makedirs(self.work)
        os.makedirs(self.bin)
        # python3 is the GeoNames download's, and sleep the retries' waits.
        fakes = {"s5cmd": FAKE_S5CMD, "curl": FAKE_CURL, "aria2c": FAKE_ARIA2C, "python3": "#!/bin/sh\nexit 0\n",
                 "sleep": "#!/bin/sh\nexit 0\n", "date": FAKE_DATE.format(date=shutil.which("date")),
                 "timeout": FAKE_TIMEOUT.format(timeout=shutil.which("timeout"))}
        for tool, body in fakes.items():
            with open(os.path.join(self.bin, tool), "w") as f:
                f.write(body.format(python=sys.executable) if body.startswith("#!{") else body)
            os.chmod(os.path.join(self.bin, tool), 0o755)
        self.calls = os.path.join(self.root, "calls")
        self.diff_pid = os.path.join(self.root, "diff.pid")
        self.addCleanup(self.end_stalled_fetch)

    def end_stalled_fetch(self):
        if os.path.exists(self.diff_pid):
            with open(self.diff_pid) as f:
                pid = int(f.read())
            if alive(pid):
                os.kill(pid, 9)

    def download(self, cached, diff, pbf_cache="geocoder-cache", pbf_seconds=0, no_postal=False, no_importance=False,
                 fails=False):
        """Runs the step with the cache holding `cached` (keys), the day's diff `diff`, a PBF that takes
        `pbf_seconds` by the step's clock and, unless `no_postal`, the postal places' cache and, unless
        `no_importance`, the importance mirror's latest.json; returns its outputs, its output lines and how long
        it took. `fails`: the step must fail, and gives no outputs."""
        output = os.path.join(self.root, "output")
        # The step reads two files of the workspace: the diff fetcher, and the marine areas' pin, which here
        # pins none, so these runs don't depend on the version the repo pins (test_nightly_marine covers that).
        ws = os.path.join(self.root, "ws")
        tools, data = os.path.join(ws, "geocoder", "builder", "tools"), os.path.join(ws, "geocoder", "builder", "data")
        if not os.path.exists(ws):
            os.makedirs(tools)
            os.makedirs(data)
            os.symlink(os.path.join(HERE, "fetch_day_diff.sh"), os.path.join(tools, "fetch_day_diff.sh"))
            with open(os.path.join(data, "marine.json"), "w") as f:
                json.dump({"version": None, "path": None, "sha256": None}, f)
        env = {"PATH": f"{self.bin}:{os.environ['PATH']}", "WORKDIR": self.work, "CACHE_ENDPOINT": "http://cache.invalid",
               "CACHE_BUCKET": "cache", "CACHE_AWS_KEY": "k", "CACHE_AWS_SECRET": "s", "YESTERDAY": "2026-11-20",
               "TODAY": "2026-11-21", "TODAY_SEQ": "4710", "HAS_PREVIOUS": "false", "PBF_CACHE": pbf_cache,
               "S3_ENDPOINT": "https://s3.invalid", "S3_BUCKET": "bucket", "S3_PREFIX": "geocoder",
               "S3_PUBLIC_URL": "https://public.invalid", "GITHUB_OUTPUT": output,
               "GITHUB_WORKSPACE": ws, "FAKE_CALLS": self.calls,
               "FAKE_CACHED": ":".join(cached), "FAKE_DIFF": diff, "FAKE_DIFF_PID": self.diff_pid,
               "FAKE_CLOCK": os.path.join(self.root, "clock"), "FAKE_PBF_SECONDS": str(pbf_seconds),
               "FAKE_NO_POSTAL": "1" if no_postal else "", "FAKE_NO_IMPORTANCE": "1" if no_importance else ""}
        start = time.time()
        try:
            done = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", step_script("Download PBF and previous indexes")],
                                  env=env, capture_output=True, text=True, timeout=60)
        except subprocess.TimeoutExpired:
            self.fail("the download step hung")
        took = time.time() - start
        if fails:
            self.assertNotEqual(done.returncode, 0, done.stdout + done.stderr)
            return None, done.stdout, took
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        with open(output) as f:
            outputs = dict(line.split("=", 1) for line in f.read().splitlines())
        return outputs, done.stdout, took

    def diff_files(self):
        return sorted(n for n in os.listdir(self.work) if n.startswith("diff-today.osc"))

    def looks(self, key):
        """The step's listings of `key` in the cache bucket."""
        with open(self.calls) as f:
            return [line for line in f.read().splitlines()
                    if line.startswith("s5cmd ") and line.endswith(f" ls s3://cache/{key}")]

    def diff_fetches(self):
        with open(self.calls) as f:
            return [line for line in f.read().splitlines() if line.startswith("curl ") and "/replication/day/" in line]

    def diff_limits(self):
        """The seconds each fetch of the diff was given."""
        with open(self.calls) as f:
            return [int(line.split()[1]) for line in f.read().splitlines()
                    if line.startswith("timeout ") and "/replication/day/" in line]

    # The postal places come down in the background, beside the PBF: a cache that names none fails the whole step,
    # the PBF down or not.
    def test_a_missing_postal_cache_fails_the_download_step(self):
        _, stdout, _ = self.download(["geocoder-cache/planet-2026-11-21.osm.pbf"], "ok", no_postal=True, fails=True)
        self.assertIn("::error::[postal] No postal places", stdout)
        outputs, _, _ = self.download(["geocoder-cache/planet-2026-11-21.osm.pbf"], "ok")
        self.assertIn("postal_places", outputs)

    # The Wikipedia importance comes down in the background too: a bucket whose importance latest.json names
    # none fails the whole step.
    def test_a_missing_importance_pin_fails_the_download_step(self):
        _, stdout, _ = self.download(["geocoder-cache/planet-2026-11-21.osm.pbf"], "ok", no_importance=True, fails=True)
        self.assertIn("::error::[importance] No Wikipedia importance", stdout)
        outputs, _, _ = self.download(["geocoder-cache/planet-2026-11-21.osm.pbf"], "ok")
        self.assertEqual(outputs["wikimedia_importance"], os.path.join(self.work, "wikimedia-importance.csv.gz"))

    # A run that has today's PBF from the cache needs no diff, and a stalled server can't hold its step (up to its
    # 60-minute timeout, a cancelled step the watchdog doesn't retry): it never asks for one.
    def test_a_cached_pbf_of_today_fetches_no_diff(self):
        outputs, _, took = self.download(["geocoder-cache/planet-2026-11-21.osm.pbf"], "stall")

        self.assertEqual(outputs["pbf_source"], "today")
        self.assertLess(took, 30)
        self.assertEqual(self.diff_fetches(), [])
        self.assertEqual(self.diff_files(), [])

    # The mirror's PBF takes its diffs in Apply replication diffs. Today's PBF, which the cache didn't have, was
    # looked for once.
    def test_a_mirror_pbf_fetches_no_diff(self):
        outputs, _, took = self.download([], "stall")

        self.assertEqual(outputs["pbf_source"], "mirror")
        self.assertLess(took, 30)
        self.assertEqual(self.diff_fetches(), [])
        self.assertEqual(self.diff_files(), [])
        self.assertEqual(len(self.looks("geocoder-cache/planet-2026-11-21.osm.pbf")), 1)

    # A scratch prefix's run applies the diff whatever the cache holds: its own key may keep an earlier test run's
    # PBF of the day (one whose upload outlived its cleanup), and the shared one is the nightly's.
    def test_a_scratch_run_never_takes_a_cached_pbf_of_today(self):
        cached = ["geocoder-scratch/nightly-speed-1121/planet-2026-11-21.osm.pbf", "geocoder-cache/planet-2026-11-21.osm.pbf",
                  "geocoder-cache/planet-2026-11-20.osm.pbf"]

        outputs, _, _ = self.download(cached, "ok", pbf_cache="geocoder-scratch/nightly-speed-1121")

        self.assertEqual(outputs["pbf_source"], "yesterday")
        with open(self.calls) as f:
            self.assertNotIn("planet-2026-11-21", f.read())

    def test_yesterdays_pbf_waits_for_the_diff_it_takes_once_it_is_down(self):
        outputs, out, _ = self.download(["geocoder-cache/planet-2026-11-20.osm.pbf"], "ok")

        self.assertEqual(outputs["pbf_source"], "yesterday")
        with open(self.calls) as f:
            calls = f.read().splitlines()
        pbf = next(i for i, line in enumerate(calls) if line.startswith("s5cmd") and " cp " in line
                   and "planet-2026-11-20.osm.pbf" in line)
        down = calls.index(f"copied {self.work}/planet.osm.pbf")
        self.assertLess(pbf, down)
        self.assertEqual(len(self.diff_fetches()), 1)
        self.assertGreater(calls.index(self.diff_fetches()[0]), down)
        self.assertEqual(self.diff_limits(), [600])
        self.assertEqual(self.diff_files(), ["diff-today.osc.gz"])
        with gzip.open(os.path.join(self.work, "diff-today.osc.gz")) as f:
            self.assertEqual(f.read(), b"<osmChange/>")
        self.assertIn("[diff] seq 4710", out)

    # A diff that came down broken fails no step: the download leaves none, and Apply replication diffs fetches it.
    def test_a_failed_diff_leaves_it_to_the_apply(self):
        outputs, out, _ = self.download(["geocoder-cache/planet-2026-11-20.osm.pbf"], "bad")

        self.assertEqual(outputs["pbf_source"], "yesterday")
        self.assertEqual(len(self.diff_fetches()), 1)
        self.assertEqual(self.diff_files(), [])
        self.assertIn("[diff] Apply replication diffs fetches it", out)

    # The fetch has the time the step has left to its 60-minute timeout, less 2 minutes, and at most its 10: a PBF
    # that came down in 52 minutes leaves it 6, where 10 would hold the step past its timeout, a cancelled step the
    # watchdog doesn't retry.
    def test_the_diff_has_at_most_the_time_left_in_the_step(self):
        outputs, _, _ = self.download(["geocoder-cache/planet-2026-11-20.osm.pbf"], "ok", pbf_seconds=52 * 60)

        self.assertEqual(outputs["pbf_source"], "yesterday")
        [limit] = self.diff_limits()
        self.assertLessEqual(limit, 360)
        self.assertGreater(limit, 330)
        self.assertEqual(self.diff_files(), ["diff-today.osc.gz"])

    # With under 30 s of that left the step asks for no diff: Apply replication diffs fetches it.
    def test_a_pbf_that_took_the_step_leaves_the_diff_to_the_apply(self):
        outputs, out, took = self.download(["geocoder-cache/planet-2026-11-20.osm.pbf"], "stall",
                                           pbf_seconds=60 * 60 - 120 - 20)

        self.assertEqual(outputs["pbf_source"], "yesterday")
        self.assertLess(took, 30)
        self.assertEqual(self.diff_fetches(), [])
        self.assertEqual(self.diff_files(), [])
        self.assertIn("Apply replication diffs fetches it", out)


class FetchDayDiffTest(unittest.TestCase):
    """fetch_day_diff.sh: the day's diff, whole or not at all, within its time."""

    def setUp(self):
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root)
        self.bin = os.path.join(self.root, "bin")
        os.makedirs(self.bin)
        self.out = os.path.join(self.root, "diff-today.osc.gz")
        self.pid = os.path.join(self.root, "curl.pid")

    def fetch(self, curl, limit=60):
        with open(os.path.join(self.bin, "curl"), "w") as f:
            f.write(f"#!{sys.executable}\nimport gzip, os, sys, time\nargs = sys.argv[1:]\nout = args[args.index('-o') + 1]\n"
                    f"open({self.pid!r}, 'w').write(str(os.getpid()))\n" + curl)
        os.chmod(os.path.join(self.bin, "curl"), 0o755)
        start = time.time()
        done = subprocess.run(["bash", os.path.join(HERE, "fetch_day_diff.sh"), "4710", self.out, str(limit)],
                              env={"PATH": f"{self.bin}:{os.environ['PATH']}"}, capture_output=True, text=True, timeout=60)
        return done, time.time() - start

    def files(self):
        return sorted(n for n in os.listdir(self.root) if n.startswith("diff-today"))

    def test_writes_the_whole_diff(self):
        done, _ = self.fetch("assert args[-1].endswith('/replication/day/000/004/710.osc.gz'), args\n"
                             "open(out, 'wb').write(gzip.compress(b'<osmChange/>'))\n")

        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(self.files(), ["diff-today.osc.gz"])

    def test_a_broken_diff_leaves_nothing(self):
        done, _ = self.fetch("open(out, 'wb').write(b'<osmCha')\n")

        self.assertNotEqual(done.returncode, 0)
        self.assertEqual(self.files(), [])
        self.assertIn("Fetching the diff of seq 4710 failed or took over 60s", done.stdout)

    # A server that accepts the connection and then sends nothing is given up on at the limit, curl ended with it.
    def test_a_stalled_server_is_given_up_on_at_the_limit(self):
        done, took = self.fetch("open(out, 'wb').write(b'\\x1f')\ntime.sleep(300)\n", limit=2)

        self.assertNotEqual(done.returncode, 0)
        self.assertLess(took, 30)
        self.assertEqual(self.files(), [])
        with open(self.pid) as f:
            self.assertFalse(alive(int(f.read())))

    # The check of the diff is within the limit too, ended with it.
    def test_a_check_that_hangs_is_given_up_on_at_the_limit(self):
        gzip_pid = os.path.join(self.root, "gzip.pid")
        with open(os.path.join(self.bin, "gzip"), "w") as f:
            f.write(f"#!/bin/sh\necho $$ > {gzip_pid}\nexec /usr/bin/sleep 300\n")
        os.chmod(os.path.join(self.bin, "gzip"), 0o755)

        try:
            done, took = self.fetch("open(out, 'wb').write(gzip.compress(b'<osmChange/>'))\n", limit=2)
        except subprocess.TimeoutExpired:
            self.fail("the check of the diff held the fetch past its limit")

        self.assertNotEqual(done.returncode, 0)
        self.assertLess(took, 30)
        self.assertEqual(self.files(), [])
        with open(gzip_pid) as f:
            self.assertFalse(alive(int(f.read())))

    # A diff that passed its check but can't take its name is no diff: the fetch fails and leaves nothing.
    def test_a_diff_that_cannot_be_moved_into_place_fails_the_fetch(self):
        os.makedirs(os.path.join(self.out, "x"))

        done, _ = self.fetch("open(out, 'wb').write(gzip.compress(b'<osmChange/>'))\n")

        self.assertNotEqual(done.returncode, 0)
        self.assertEqual(self.files(), ["diff-today.osc.gz"])
        self.assertEqual(os.listdir(self.out), ["x"])
        self.assertIn("::warning::[diff] Could not move the diff of seq 4710 into place", done.stdout)


class RustToolchainTest(unittest.TestCase):
    """The stable toolchain installs inside the detached build of place-search (a fresh pod downloads it, ~15 s), and
    says how that went in a status of its own: a failed install, a release server down, is worth a retry and fails
    the run in a step the watchdog retries, where the place search index failure it leads to would not be retried."""

    def setUp(self):
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root)
        self.calls = os.path.join(self.root, "calls")

    def fakes(self, rustup_status, hold=None):
        """A bin dir with a rustup that logs its calls (and, in self.copy_rename, its RUSTUP_PERMIT_COPY_RENAME) and
        exits `rustup_status`, with `hold` (a path) once that file exists (or the test's dir is gone, at most 30 s);
        a cargo that logs its own, and a sleep that doesn't (the install's retries wait 30 s)."""
        bin_dir = os.path.join(self.root, "cargo", "bin")
        os.makedirs(bin_dir, exist_ok=True)
        self.copy_rename = os.path.join(self.root, "copy_rename")
        wait = (f'n=0\nuntil [ -e {hold} ] || ! [ -d {self.root} ] || [ $n -ge 600 ]; do /usr/bin/sleep 0.05; '
                f'n=$((n + 1)); done\n' if hold else "")
        for tool, body in {"rustup": f'echo "rustup $*" >> {self.calls}\n'
                                     f'echo "$*: ${{RUSTUP_PERMIT_COPY_RENAME-unset}}" >> {self.copy_rename}\n'
                                     + wait + f'exit {rustup_status}\n',
                           "cargo": f'echo "cargo $*" >> {self.calls}\n', "sleep": "exit 0\n"}.items():
            with open(os.path.join(bin_dir, tool), "w") as f:
                f.write("#!/bin/sh\n" + body)
            os.chmod(os.path.join(bin_dir, tool), 0o755)
        return bin_dir

    def logged(self):
        if not os.path.exists(self.calls):
            return []
        with open(self.calls) as f:
            return f.read().splitlines()

    def read(self, name):
        with open(os.path.join(self.root, name)) as f:
            return f.read().strip()

    def test_the_toolchain_script_installs_a_minimal_stable_toolchain_and_writes_its_status(self):
        bin_dir = self.fakes(0)
        status = os.path.join(self.root, "rust-toolchain.status")
        subprocess.run(["bash", os.path.join(HERE, "rust_toolchain.sh"), status], check=True, capture_output=True,
                       env={"PATH": f"{bin_dir}:{os.environ['PATH']}"})
        self.assertEqual(self.logged(), ["rustup toolchain install stable --profile minimal --no-self-update",
                                         "rustup default stable"])
        self.assertEqual(self.read("rust-toolchain.status"), "0")

    # A runner image that bakes a toolchain into a lower overlay layer can't rename across it (EXDEV): the install
    # may copy instead, as dtolnay/rust-toolchain lets it.
    def test_the_install_may_copy_where_it_cannot_rename(self):
        bin_dir = self.fakes(0)
        subprocess.run(["bash", os.path.join(HERE, "rust_toolchain.sh"), os.path.join(self.root, "rust-toolchain.status")],
                       check=True, capture_output=True, env={"PATH": f"{bin_dir}:{os.environ['PATH']}"})
        with open(self.copy_rename) as f:
            self.assertIn("toolchain install stable --profile minimal --no-self-update: 1", f.read().splitlines())

    def test_a_failed_install_is_retried_then_written_as_failed(self):
        bin_dir = self.fakes(1)
        status = os.path.join(self.root, "rust-toolchain.status")
        done = subprocess.run(["bash", os.path.join(HERE, "rust_toolchain.sh"), status], capture_output=True, text=True,
                              env={"PATH": f"{bin_dir}:{os.environ['PATH']}"})
        self.assertNotEqual(done.returncode, 0)
        self.assertEqual(len(self.logged()), 5)
        self.assertEqual(self.read("rust-toolchain.status"), "1")

    def statuses_written(self, seconds=30):
        """Whether both statuses are written within `seconds`."""
        deadline = time.time() + seconds
        while time.time() < deadline:
            if all(os.path.exists(os.path.join(self.root, n)) and self.read(n)
                   for n in ("rust-toolchain.status", "search.status")):
                return True
            time.sleep(0.05)
        return False

    def build_place_search(self, rustup_status):
        """Runs Build place search with the fakes, rustup held until the step has returned with the install under
        way and nothing built; returns once both statuses are written."""
        release = os.path.join(self.root, "release")
        # However the test ends, the job ends before the test's dir goes.
        self.addCleanup(lambda: (open(release, "w").close(), self.statuses_written()))
        env = {"PATH": os.environ["PATH"], "CARGO_HOME": os.path.dirname(self.fakes(rustup_status, hold=release)),
               "RUNNER_TEMP": self.root, "HOME": self.root}
        try:
            subprocess.run(["bash", "-e", "-c", step_script("Build place search")], env=env,
                           cwd=os.path.join(HERE, "..", "..", ".."), check=True, capture_output=True, timeout=20)
        except subprocess.TimeoutExpired:
            self.fail("the step waited for the toolchain's install")
        deadline = time.time() + 10
        while time.time() < deadline and not any(c.startswith("rustup toolchain install") for c in self.logged()):
            time.sleep(0.05)
        self.assertEqual(self.logged(), ["rustup toolchain install stable --profile minimal --no-self-update"])
        self.assertFalse(os.path.exists(os.path.join(self.root, "rust-toolchain.status")))
        self.assertFalse(os.path.exists(os.path.join(self.root, "search.status")))
        open(release, "w").close()
        self.assertTrue(self.statuses_written())
        return self.read("rust-toolchain.status"), self.read("search.status")

    def test_the_toolchain_installs_in_the_background_before_the_place_search_build(self):
        self.assertNotIn("dtolnay/rust-toolchain", nightly())

        statuses = self.build_place_search(0)

        self.assertEqual(statuses, ("0", "0"))
        self.assertEqual([c.split()[0] for c in self.logged()], ["rustup", "rustup", "cargo"])
        self.assertEqual(self.logged()[-1], "cargo build --release --locked --manifest-path geocoder/search/Cargo.toml")

    def test_a_failed_install_builds_nothing_and_says_so_in_both_statuses(self):
        toolchain, search = self.build_place_search(1)

        self.assertNotEqual(toolchain, "0")
        self.assertNotEqual(search, "0")
        self.assertNotIn("cargo", [c.split()[0] for c in self.logged()])

    def check(self, status):
        """Check the Rust toolchain with the toolchain's status `status` (None: never written)."""
        if status is not None:
            with open(os.path.join(self.root, "rust-toolchain.status"), "w") as f:
                f.write(status + "\n")
        with open(os.path.join(self.root, "search.log"), "w") as f:
            f.write("error: could not download the toolchain\n")
        env = {"PATH": f"{self.fakes(0)}:{os.environ['PATH']}", "RUNNER_TEMP": self.root}
        return subprocess.run(["bash", "-e", "-c", step_script("Check the Rust toolchain")], env=env, capture_output=True,
                              text=True, timeout=60)

    def test_the_check_fails_the_run_on_a_failed_or_missing_install(self):
        self.assertEqual(self.check("0").returncode, 0)
        for status in ("1", None):
            with self.subTest(status=status):
                done = self.check(status)

                self.assertNotEqual(done.returncode, 0)
                self.assertIn("could not download the toolchain", done.stdout)

    # Early, before the hours of the build: the toolchain is long installed once the downloads are done.
    def test_the_check_follows_the_downloads(self):
        self.assertEqual(index_of("Check the Rust toolchain"), index_of("Download PBF and previous indexes") + 1)


class PostBuildTest(unittest.TestCase):
    # The place search starts in the background when build-index exits, and the steps after it start at once.
    def test_the_place_search_runs_in_the_background_from_build_index_s_exit(self):
        self.assertEqual(index_of("Build place search indexes"), index_of("Build geocoder index") + 1)
        self.assertEqual(index_of("Generate patches and verify"), index_of("Build place search indexes") + 1)
        self.assertEqual(index_of("Compress index files"), index_of("Generate patches and verify") + 1)
        script = step_script("Build place search indexes")
        self.assertRegex(script, r"setsid nohup bash -c '\"\$@\"; echo \$\? > \"\$0\"' \"\$WORKDIR/place-search\.status\" \\\n"
                                 r" +nice -n 5 \"\$GITHUB_WORKSPACE/geocoder/builder/tools/place_search_indexes\.sh\" "
                                 r"\"\$WORKDIR/output\" \\\n +\"\$GITHUB_WORKSPACE/geocoder/search/target/release/place-search\" "
                                 r"\"\$RUNNER_TEMP/search\.status\" 1800 \\\n")
        self.assertNotIn("build_search_indexes.py", script)

    # Both steps that compress start compression with geocoder-transport built, the sidecars' upload after the
    # prefix is cleared. The patch step clears it once yesterday's files are down, well after compression starts,
    # and lets compression's uploads go after that; the compress step (after it, or on a night without patches)
    # clears it before it compresses.
    def test_compression_waits_for_geocoder_transport_and_the_sidecars_go_up_after_the_prefix_is_cleared(self):
        clear_cmd = "rm \"s3://$S3_BUCKET/$S3_PREFIX/builds/$NEW_DATE/*\""
        # Its session, for a later step to end should it outlast the wait for it.
        pid_cmd = 'echo "$!" > "$WORKDIR/sidecars.pid"'
        for name in ("Generate patches and verify", "Compress index files"):
            script = step_script(name)
            clear = script.index(clear_cmd)
            sidecars = script.index("run \"$WORKDIR/sidecars.run\"")
            wait = script.index('[ -s "$RUNNER_TEMP/search.status" ]')
            compress = script.index("compress_index.py")
            pid = script.index(pid_cmd)
            self.assertLess(clear, sidecars, name)
            self.assertLess(sidecars, pid, name)
            self.assertLess(wait, compress, name)
            self.assertIn("RUNNER_TEMP: ${{ runner.temp }}", step(name), name)
        patch = step_script("Generate patches and verify")
        fetched = patch.index('if [ "$(cat "$WORKDIR/old-output.status")" != 0 ]; then')
        self.assertLess(patch.index("compress_index.py"), fetched)
        self.assertLess(fetched, patch.index(clear_cmd))
        self.assertLess(patch.index(pid_cmd), patch.index('touch "$WORKDIR/prefix.cleared"'))
        self.assertIn('--upload-after "$WORKDIR/prefix.cleared"', patch)
        retry = step_script("Compress index files")
        self.assertLess(retry.index(pid_cmd), retry.index("compress_index.py"))
        self.assertNotIn("--upload-after", retry)
        self.assertLess(retry.index('[ -s "$WORKDIR/sidecars.status" ]'), retry.index("rm \"s3://$S3_BUCKET/$S3_PREFIX"))

    def test_finalize_waits_for_the_sidecars_before_its_first_pass(self):
        script = step_script("Finalize upload and configurations.json")
        self.assertLess(script.index('[ -s "$WORKDIR/sidecars.status" ]'), script.index("cp --if-size-differ"))
        self.assertIn("Caching today's PBF ended at $(date -u -r \"$WORKDIR/pbf-cache.status\" +%H:%M:%S)", script)

    # On a live run Finalize lets today's PBF reach the cache (tomorrow's run starts from it) before it frees the
    # disk. A scratch run's, under its own key, it leaves to Cleanup old cache bucket, which waits for it a bounded
    # time and then stops it: a wait without end here would hold the job to its timeout, and skip that cleanup.
    def test_finalize_waits_for_a_live_runs_pbf_upload_alone(self):
        name = "Finalize upload and configurations.json"
        self.assertIn("PBF_CACHE: ${{ steps.setup.outputs.pbf_cache }}", step(name))
        block = block_at(step_script(name), 'if [ -f "$WORKDIR/pbf-cache.log" ] && [ "$PBF_CACHE" = geocoder-cache ]; then')
        for pbf_cache, waits in (("geocoder-cache", True), ("geocoder-scratch/nightly-speed-1121", False)):
            with self.subTest(pbf_cache=pbf_cache):
                slept, out = self.wait_for(': > "$WORKDIR/pbf-cache.log"\n' + block, "pbf-cache.status",
                                           env={"PBF_CACHE": pbf_cache})

                if waits:
                    self.assertGreater(slept, 0)
                    self.assertIn("Caching today's PBF ended at", out)
                else:
                    self.assertEqual(slept, 0)
                    self.assertNotIn("Caching today's PBF", out)

    # The step only starts the job: it returns while the job runs, leaves the job's session for Compress index
    # files, and the job's exit status comes once it ends.
    def test_the_place_search_step_returns_while_its_job_runs(self):
        root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, root)
        tools = os.path.join(root, "ws", "geocoder", "builder", "tools")
        work = os.path.join(root, "work")
        os.makedirs(tools)
        os.makedirs(work)
        release = os.path.join(root, "release")
        status = os.path.join(work, "place-search.status")

        # Registered after the dir's removal, so run before it: the job is released, and ended if it doesn't end.
        def end_job():
            open(release, "w").close()
            deadline = time.time() + 10
            while time.time() < deadline and not os.path.exists(status):
                time.sleep(0.05)
            if not os.path.exists(status) and os.path.exists(os.path.join(work, "place-search.pid")):
                with open(os.path.join(work, "place-search.pid")) as f:
                    subprocess.run(["pkill", "-KILL", "-s", f.read().strip()])
        self.addCleanup(end_job)
        for helper in ("cpu_budget.sh", "scratch_reserve.sh"):
            shutil.copy(os.path.join(HERE, helper), tools)
        with open(os.path.join(tools, "place_search_indexes.sh"), "w") as f:
            f.write(f'#!/bin/sh\ncase "$*" in *--device-budgets*) kind=device;; *) kind=place;; esac\n'
                    f'chrt -p $$ > {root}/$kind.policy\ntaskset -pc $$ > {root}/$kind.cpus\n'
                    f'echo "$@" > {root}/$kind.args\nuntil [ -e {release} ]; do /usr/bin/sleep 0.05; done\nexit 3\n')
        os.chmod(os.path.join(tools, "place_search_indexes.sh"), 0o755)
        env = {"PATH": os.path.dirname(sys.executable) + ":" + os.environ["PATH"], "WORKDIR": work, "RUNNER_TEMP": root,
               "GITHUB_WORKSPACE": os.path.join(root, "ws")}
        # An earlier attempt's word that compression had ended.
        waiting = os.path.join(work, "device-budgets.waiting")
        open(waiting, "w").close()
        start = time.time()
        try:
            done = subprocess.run(["bash", "-e", "-c", step_script("Build place search indexes")], env=env,
                                  capture_output=True, text=True, timeout=20)
            self.assertEqual(done.returncode, 0, done.stderr)
        except subprocess.TimeoutExpired:
            self.fail("the step waited for the place search")
        self.assertLess(time.time() - start, 10)

        with open(os.path.join(work, "place-search.pid")) as f:
            session = f.read().strip()
        # The job is in its session once the script it runs has started.
        deadline = time.time() + 10
        while time.time() < deadline and not os.path.exists(os.path.join(root, "place.args")):
            time.sleep(0.05)
        self.assertEqual(subprocess.run(["pgrep", "-s", session], capture_output=True).returncode, 0)
        self.assertFalse(os.path.exists(status))
        self.assertFalse(os.path.exists(os.path.join(work, "device-budgets.status")))
        open(release, "w").close()
        deadline = time.time() + 10
        while time.time() < deadline and not written(status):
            time.sleep(0.05)
        self.assertEqual(written(status), "3\n")
        with open(os.path.join(root, "place.args")) as f:
            self.assertEqual(f.read().split(), [os.path.join(work, "output"),
                                                os.path.join(root, "ws", "geocoder/search/target/release/place-search"),
                                                os.path.join(root, "search.status"), "1800"])

        device_status = os.path.join(work, "device-budgets.status")
        while time.time() < deadline and not written(device_status):
            time.sleep(0.05)
        self.assertEqual(written(device_status), "3\n")
        # With no limit of their own: their builds have deadlines that leave out waits for a CPU, and compression
        # stops waiting for them in time (compress_index.py --late-budgets).
        device_args = written(os.path.join(root, "device.args")).split()
        self.assertEqual(device_args[:4], [os.path.join(work, "output"),
                                           os.path.join(root, "ws", "geocoder/search/target/release/place-search"),
                                           os.path.join(root, "search.status"), "0"])
        options = dict(zip(device_args[4::2], device_args[5::2]))
        self.assertEqual(options, {"--device-budgets": os.path.join(work, "device-budgets.json"),
                                   "--scratch-ledger": os.path.join(work, "scratch.claims"),
                                   "--scratch-reserve-kib": str(16 << 20),
                                   "--previous-catalog": os.path.join(work, "prev-state", "configurations.json"),
                                   "--wide-after": waiting})
        # A build per CPU once compression has ended (compress_index.py --late-budgets writes it), not before.
        self.assertFalse(os.path.exists(waiting))
        # Neither job starts at idle priority: the measurements put their own builds there (search_budgets.py), not
        # the process that takes the scratch ledger's lock beside the patch scheduler. Both run on the budget's CPUs,
        # as does the step's own shell and so every step that starts while the measurements run.
        self.assertIn("SCHED_OTHER", written(os.path.join(root, "device.policy")))
        self.assertIn("SCHED_OTHER", written(os.path.join(root, "place.policy")))
        budget_cpus = written(os.path.join(work, "budget.cpus")).strip()
        expected = budget_cpus.split(",")
        for kind in ("device", "place"):
            listed = written(os.path.join(root, f"{kind}.cpus")).rsplit(":", 1)[1].strip()
            cpus = [str(c) for part in listed.split(",") for c in (
                range(int(part.split("-")[0]), int(part.split("-")[-1]) + 1))]
            self.assertEqual(cpus, expected, kind)

    # Failed measurements leave compression done, on a patch night and a fresh one alike: the catalog is written
    # without search budgets, for a held build that Finalize uploads whole.
    def test_failed_measurements_write_the_catalog_without_budgets_and_hold_the_build(self):
        done, work = self.run_patch_step(fetch_status="0\n", budget_status="124\n")
        self.assertIsNotNone(done)
        self.assertEqual(done.returncode, 0, done.stderr)
        failed, compressed = (os.path.join(work, name) for name in ("device-budgets.failed", "compress.done"))
        self.assertTrue(os.path.exists(failed))
        self.assertTrue(os.path.exists(compressed))
        root = os.path.dirname(work)
        env = {**os.environ, "WORKDIR": work, "RUNNER_TEMP": root, "GITHUB_WORKSPACE": os.path.join(root, "ws"),
               "PATH": os.path.join(root, "bin") + ":" + os.environ["PATH"], "FAKE_CLOCK": os.path.join(work, "clock"),
               "S3_ENDPOINT": "https://s3.invalid", "S3_BUCKET": "bucket", "S3_PREFIX": "geocoder",
               "NEW_DATE": "2026-11-21", "TMPDIR": root}
        for fresh in (False, True):
            with self.subTest(fresh=fresh):
                if fresh:
                    # The night's raw files and catalog as build-index left them.
                    os.remove(failed)
                    os.remove(compressed)
                    for name, text in (("configurations.json", '{"version": 1}\n'),
                                       ("planet/full/geo_cells.bin", "cells " * 1000)):
                        with open(os.path.join(work, "output", name), "w") as f:
                            f.write(text)
                env_file = os.path.join(root, f"env-{fresh}")
                done = subprocess.run(["bash", "-e", "-c", step_script("Compress index files")],
                                      env={**env, "GITHUB_ENV": env_file}, capture_output=True, text=True, timeout=30)
                self.assertEqual(done.returncode, 0, done.stderr)
                self.assertIn("DEVICE_BUDGET_FAILED=1", written(env_file))
                self.assertNotIn("SEARCH_INDEX_FAILED", written(env_file))
                with open(os.path.join(work, "output", "configurations.json")) as f:
                    cfg = json.load(f)
                self.assertIn("planet/full/geo_cells.bin", cfg["files"])
                self.assertNotIn("search_budgets", cfg)

    # The measurements have no time limit of their own: when compression stopped waiting for them, the compress step
    # ends their session and removes the scratch place_search_indexes.sh would have.
    def test_measurements_compression_stopped_waiting_for_end_with_their_scratch(self):
        root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, root)
        work = os.path.join(root, "work")
        scratch = os.path.join(root, "device-search-indexes-a1b2c3")
        os.makedirs(os.path.join(work, "output"))
        os.makedirs(os.path.join(scratch, "dataset"))
        for name, text in (("compress.done", ""), ("device-budgets.failed", ""), ("place-search.taken", "0\n")):
            with open(os.path.join(work, name), "w") as f:
                f.write(text)
        # The session's leader exits at once; the job's process outlives it.
        subprocess.run(["setsid", "sh", "-c", f"sleep 300 > /dev/null 2>&1 & echo $! > {root}/job.pid; "
                                              f"echo $$ > {work}/device-budgets.pid"], check=True)
        job = int(written(os.path.join(root, "job.pid")))
        self.addCleanup(lambda: alive(job) and os.kill(job, 9))
        env_file = os.path.join(root, "github_env")
        env = {"PATH": os.environ["PATH"], "WORKDIR": work, "RUNNER_TEMP": root, "TMPDIR": root, "GITHUB_ENV": env_file}

        done = subprocess.run(["bash", "-e", "-c", step_script("Compress index files")], env=env, capture_output=True,
                              text=True, timeout=90)

        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertFalse(alive(job))
        self.assertFalse(os.path.exists(scratch))
        self.assertEqual(written(env_file), "DEVICE_BUDGET_FAILED=1\n")

    # A regional search build that fails or runs out of time keeps the projection from the planet's figures: the
    # measurements log the build (search_budgets.py fall_back), compression each row it projects (publish), both in
    # background logs that go up only in the week-long artifact. The compress step, which follows both, puts each on
    # the run's page as a warning (a multi-line reason by its first line, which names the build), and nothing else.
    def test_regional_search_projections_are_warnings_on_the_runs_page(self):
        root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, root)
        work = os.path.join(root, "work")
        os.makedirs(os.path.join(work, "output"))
        for name, text in (("compress.done", ""), ("place-search.taken", "0\n")):
            with open(os.path.join(work, name), "w") as f:
                f.write(text)
        env = {"PATH": os.environ["PATH"], "WORKDIR": work, "RUNNER_TEMP": root, "TMPDIR": root,
               "GITHUB_ENV": os.path.join(root, "github_env")}

        def warnings():
            done = subprocess.run(["bash", "-e", "-c", step_script("Compress index files")], env=env,
                                  capture_output=True, text=True, timeout=30)
            self.assertEqual(done.returncode, 0, done.stderr)
            return [line for line in done.stdout.splitlines() if line.startswith("::warning::")]

        self.assertEqual(warnings(), [])
        logs = {
            "device-budgets.log": "planet/full/exact/all/all: built in 812 s\n"
                                  "Could not measure device search for europe/full/exact/all/all: out of time, killed; "
                                  "its rows keep the projection\n"
                                  "Could not measure device search for asia/full/exact/all/all: exit status 1: 100% of\n"
                                  "the scratch taken; its rows keep the projection\n",
            "compress.log": "europe/full/exact/all/all: no device measurement; its figures are a projection from "
                            "planet's\nPublished 90 device search budgets, 1 of them projected, in 2.0s\n",
        }
        for name, text in logs.items():
            with open(os.path.join(work, name), "w") as f:
                f.write(text)
        self.assertEqual(warnings(), [
            "::warning::Could not measure device search for europe/full/exact/all/all: out of time, killed; its rows "
            "keep the projection",
            "::warning::Could not measure device search for asia/full/exact/all/all: exit status 1: 100%25 of",
            "::warning::europe/full/exact/all/all: no device measurement; its figures are a projection from planet's",
        ])

    def wait_for(self, script, status, env=None):
        """Runs `script` with a sleep that returns at once, and writes `status` (a file under the run's dir) "0" at
        its first call. Returns how many times it was called and what the script printed."""
        root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, root)
        bin_dir = os.path.join(root, "bin")
        os.makedirs(bin_dir)
        sleeps, path = (shlex.quote(os.path.join(root, name)) for name in ("sleeps", status))
        with open(os.path.join(bin_dir, "sleep"), "w") as f:
            f.write(f'#!/bin/sh\necho "$*" >> {sleeps}\n[ -e {path} ] || echo 0 > {path}\n')
        os.chmod(os.path.join(bin_dir, "sleep"), 0o755)
        open(os.path.join(root, "sidecars.run"), "w").close()
        done = subprocess.run(["bash", "-e", "-c", script], capture_output=True, text=True, timeout=30,
                              env={"PATH": f"{bin_dir}:{os.environ['PATH']}", "WORKDIR": root, "RUNNER_TEMP": root,
                                   **(env or {})})
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        if not os.path.exists(os.path.join(root, "sleeps")):
            return 0, done.stdout
        with open(os.path.join(root, "sleeps")) as f:
            return len(f.read().splitlines()), done.stdout

    # Both steps that compress wait, before they start it, for geocoder-transport's build (its status).
    def test_compression_waits_for_geocoder_transport(self):
        for name in ("Generate patches and verify", "Compress index files"):
            with self.subTest(name=name):
                loop = loop_of(step_script(name), 'until [ -s "$RUNNER_TEMP/search.status" ]')

                slept, _ = self.wait_for("WAIT_START=$(date +%s)\nCOMPRESS_START=$WAIT_START\n" + loop, "search.status")

                self.assertGreater(slept, 0)

    # The compress step after a failed background run lets the sidecars' upload that run started end before it
    # clears the prefix; Finalize lets it end before its first pass.
    def test_the_sidecars_upload_ends_before_the_prefix_is_cleared_again_and_before_finalize(self):
        for name in ("Compress index files", "Finalize upload and configurations.json"):
            with self.subTest(name=name):
                block = block_at(step_script(name), 'if [ -f "$WORKDIR/sidecars.run" ]; then')

                slept, out = self.wait_for("COMPRESS_START=$(date +%s)\nUPLOAD_START=$COMPRESS_START\n" + block,
                                           "sidecars.status")

                self.assertGreater(slept, 0)
                self.assertNotIn("::warning::", out)

    # An upload still running when the wait for it ends is stopped, its session and all, and gone, before the
    # prefix is cleared again (it would write the status of the upload started after it) and before Finalize's
    # first pass sends the same keys.
    def test_a_sidecars_upload_past_the_wait_is_stopped_before_the_prefix_is_cleared_again_and_before_finalize(self):
        for name in ("Compress index files", "Finalize upload and configurations.json"):
            with self.subTest(name=name):
                root = tempfile.mkdtemp()
                self.addCleanup(shutil.rmtree, root)
                open(os.path.join(root, "sidecars.run"), "w").close()
                upload = subprocess.Popen(["/usr/bin/sleep", "300"], start_new_session=True)
                # Ended and reaped however the test ends (a no-op kill once the test has reaped it).
                self.addCleanup(lambda upload=upload: (upload.kill(), upload.wait(timeout=10)))
                with open(os.path.join(root, "sidecars.pid"), "w") as f:
                    f.write(f"{upload.pid}\n")
                block = block_at(step_script(name), 'if [ -f "$WORKDIR/sidecars.run" ]; then')
                start = time.time()

                done = subprocess.run(["bash", "-e", "-c", "COMPRESS_START=$(( $(date +%s) - 901 ))\n"
                                       "UPLOAD_START=$COMPRESS_START\n" + block],
                                      env={"PATH": os.environ["PATH"], "WORKDIR": root}, capture_output=True, text=True,
                                      timeout=90)

                self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
                self.assertLess(time.time() - start, 30)
                self.assertEqual(upload.wait(timeout=10), -9)
                self.assertIn("::warning::", done.stdout)

    def run_patch_step(self, compress=None, fetch_status=None, slow_setsid=False, at_sleep="", fetch_log="", budget_status="0\n"):
        """Runs Generate patches and verify as Actions runs it, with geocoder-transport built and the place search
        done, a generate_patches.sh and checksums.sh that do nothing else, LOGGING_S5CMD, sleeps of 10 ms that first run
        `at_sleep` (shell), a clock that runs the seconds in $WORKDIR/clock ahead, and as compress_index.py
        `compress` (Python, its argv compress_index.py's) on a night of no variants, or (None) compress_index.py
        itself on one of a .bin file and its sidecar; yesterday's fetch has ended with `fetch_status` (None: not
        yet, it writes none of its own), its log `fetch_log` (None: none). With slow_setsid, setsid takes half a
        second to start. Returns the run,
        None when the step still waited after 30 s, and the work dir. What of the run's still runs when the test
        ends is killed."""
        root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, root)
        self.addCleanup(kill_running_from, root)
        ws, work, bin_dir = (os.path.join(root, d) for d in ("ws", "work", "bin"))
        tools = os.path.join(ws, "geocoder", "builder", "tools")
        for d in (tools, os.path.join(work, "output"), bin_dir):
            os.makedirs(d)
        fakes = {os.path.join(tools, "generate_patches.sh"): "#!/bin/sh\nexit 0\n",
                 os.path.join(tools, "checksums.sh"): "#!/bin/sh\nexit 0\n",
                 os.path.join(bin_dir, "s5cmd"): LOGGING_S5CMD,
                 os.path.join(bin_dir, "sleep"): f"#!/bin/sh\n{at_sleep}\nexec /usr/bin/sleep 0.01\n",
                 os.path.join(bin_dir, "date"): FAKE_DATE.format(date=shutil.which("date")),
                 os.path.join(work, "place-search.status"): "0\n",
                 os.path.join(work, "device-budgets.status"): budget_status,
                 os.path.join(work, "device-budgets.json"): "{}",
                 os.path.join(root, "search.status"): "0\n"}
        if fetch_log is not None:
            fakes[os.path.join(work, "old-output.log")] = fetch_log
        shutil.copy(os.path.join(HERE, "scratch_reserve.sh"), tools)
        if compress is None:
            for name in ("compress_index.py", "cpu_budget.sh"):
                shutil.copy(os.path.join(HERE, name), tools)
            fakes.update({os.path.join(work, "output", "planet", "full", "geo_cells.bin"): "cells " * 1000,
                          os.path.join(work, "output", "planet", "full", "ways.osm_ids"): "ids",
                          os.path.join(work, "output", "configurations.json"): '{"version": 1}\n'})
        else:
            fakes[os.path.join(tools, "compress_index.py")] = compress
        if fetch_status is not None:
            fakes[os.path.join(work, "old-output.status")] = fetch_status
        if slow_setsid:
            fakes[os.path.join(bin_dir, "setsid")] = f'#!/bin/sh\n/usr/bin/sleep 0.5\nexec {shutil.which("setsid")} "$@"\n'
        for path, text in fakes.items():
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w") as f:
                f.write(text)
            os.chmod(path, 0o755)
        os.symlink(sys.executable, os.path.join(bin_dir, "python3"))
        env = {"PATH": f"{bin_dir}:{os.environ['PATH']}", "GITHUB_WORKSPACE": ws, "WORKDIR": work,
               "GITHUB_ENV": os.path.join(root, "github_env"), "GITHUB_STEP_SUMMARY": os.path.join(root, "summary"),
               "NEW_DATE": "2026-11-21", "OLD_DATE": "2026-11-20", "S3_ENDPOINT": "https://s3.invalid",
               "S3_BUCKET": "bucket", "S3_PREFIX": "geocoder", "TMPDIR": root, "RUNNER_TEMP": root,
               "FAKE_CLOCK": os.path.join(work, "clock")}
        try:
            done = subprocess.run(["bash", "--noprofile", "--norc", "-e", "-c", step_script("Generate patches and verify")],
                                  env=env, capture_output=True, text=True, timeout=30)
        except subprocess.TimeoutExpired:
            done = None
        return done, work

    def s5cmd_calls(self, work):
        """What LOGGING_S5CMD logged: each call's arguments, and each command a `run` read."""
        if not os.path.exists(os.path.join(work, "s5cmd.log")):
            return []
        with open(os.path.join(work, "s5cmd.log")) as f:
            return f.read().splitlines()

    # Compression reads today's files alone: it starts from build-index's exit, before the step waits for
    # yesterday's (fetch_previous_index.sh, beside the build), which a night whose fetch outlasts build-index would
    # otherwise spend idle. Here compression itself ends that fetch.
    def test_compression_starts_before_the_wait_for_yesterdays_files(self):
        done, work = self.run_patch_step(
            "import os, sys\nwork = os.path.dirname(sys.argv[1])\n"
            "with open(os.path.join(work, 'old-output.status'), 'w') as f:\n    f.write('0\\n')\n")

        self.assertIsNotNone(done, "the step waited for yesterday's files before it started compression")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertTrue(os.path.exists(os.path.join(work, "compress.done")))

    # A fetch that failed, or did not end within the hour, fails the step, and the compression already running ends
    # first, its session and all (its uploads with it), and is gone.
    def test_a_fetch_of_yesterdays_files_that_failed_or_timed_out_stops_compression(self):
        for how, ends in (("failed", "with open(os.path.join(work, 'old-output.status'), 'w') as f:\n    f.write('1\\n')\n"),
                          ("timed out", "with open(os.path.join(work, 'clock'), 'w') as f:\n    f.write('4000')\n")):
            with self.subTest(how=how):
                done, work = self.run_patch_step(
                    "import os, sys, time\nwork = os.path.dirname(sys.argv[1])\n"
                    "with open(os.path.join(work, 'compress.pid'), 'w') as f:\n    f.write(str(os.getpid()))\n"
                    + ends + "time.sleep(300)\n")

                self.assertIsNotNone(done, "the step waited for yesterday's files before it started compression")
                self.assertNotEqual(done.returncode, 0)
                self.assertIn("::error::", done.stdout)
                with open(os.path.join(work, "compress.pid")) as f:
                    compress = int(f.read())
                if alive(compress):
                    os.kill(compress, 9)
                    self.fail("compression still ran after the step")

    # So does one whose fetch failed before build-index exited: the step stops compression as it starts, its
    # session not made yet (setsid slow to start here), and none of it starts after the step.
    def test_a_fetch_that_failed_first_stops_compression_still_starting(self):
        done, work = self.run_patch_step("import os, sys, time\nwork = os.path.dirname(sys.argv[1])\n"
                                         "with open(os.path.join(work, 'compress.pid'), 'w') as f:\n"
                                         "    f.write(str(os.getpid()))\ntime.sleep(300)\n",
                                         fetch_status="1\n", slow_setsid=True)

        self.assertIsNotNone(done)
        self.assertNotEqual(done.returncode, 0)
        time.sleep(2)
        if os.path.exists(os.path.join(work, "compress.pid")):
            with open(os.path.join(work, "compress.pid")) as f:
                compress = int(f.read())
            if alive(compress):
                os.kill(compress, 9)
                self.fail("compression started after the step")

    # Until yesterday's files are down nothing deletes or writes this date's prefix, a build published under it
    # included: a fetch that failed or timed out leaves it as it was, though compression (compress_index.py itself
    # here) had a file to send up before the step saw the fetch end.
    def test_a_fetch_that_failed_or_timed_out_leaves_the_dates_prefix_as_it_was(self):
        compressed = "grep -q '] planet/full/geo_cells.bin$' \"$WORKDIR/compress.log\" 2> /dev/null && "
        for how, ends in (("failed", compressed + 'echo 1 > "$WORKDIR/old-output.status"'),
                          ("timed out", compressed + 'echo 4000 > "$WORKDIR/clock"')):
            with self.subTest(how=how):
                done, work = self.run_patch_step(at_sleep=ends)

                self.assertIsNotNone(done, "the step still waited after 30 s")
                self.assertNotEqual(done.returncode, 0)
                self.assertIn("::error::", done.stdout)
                with open(os.path.join(work, "compress.log")) as f:
                    self.assertRegex(f.read(), r"\] planet/full/geo_cells\.bin\n")
                self.assertEqual([c for c in self.s5cmd_calls(work) if "/builds/2026-11-21" in c], [])
                self.assertEqual(kill_running_from(os.path.dirname(work)), [], "compression still ran after the step")

    # So does a step that ends otherwise before the prefix may be written (its read of the fetch's log fails here):
    # compression ends with it, rather than wait on for the word to send its files.
    def test_a_step_that_ends_before_the_prefix_is_cleared_ends_compression(self):
        done, work = self.run_patch_step(fetch_status="0\n", fetch_log=None)

        self.assertIsNotNone(done, "the step still waited after 30 s")
        self.assertNotEqual(done.returncode, 0)
        self.assertEqual(kill_running_from(os.path.dirname(work)), [], "compression still ran after the step")
        self.assertEqual([c for c in self.s5cmd_calls(work) if "/builds/2026-11-21" in c], [])

    # Once they are down the date's prefix is cleared, and written after: the sidecars, and compression's uploads,
    # which waited for it.
    def test_the_dates_prefix_is_cleared_then_written_once_yesterdays_files_are_down(self):
        done, work = self.run_patch_step(
            at_sleep="grep -q '] planet/full/geo_cells.bin$' \"$WORKDIR/compress.log\" 2> /dev/null && "
                     'echo 0 > "$WORKDIR/old-output.status"')

        self.assertIsNotNone(done, "the step still waited after 30 s")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertTrue(os.path.exists(os.path.join(work, "compress.done")))
        deadline = time.time() + 10
        while time.time() < deadline and not written(os.path.join(work, "sidecars.status")):
            time.sleep(0.05)
        self.assertEqual(written(os.path.join(work, "sidecars.status")), "0\n")
        out, dest = os.path.join(work, "output"), "s3://bucket/geocoder/builds/2026-11-21"
        dated = [c for c in self.s5cmd_calls(work) if "/builds/2026-11-21" in c]
        self.assertEqual(dated[:1], [f"--endpoint-url https://s3.invalid --retry-count 5 --numworkers 32 rm {dest}/*"])
        self.assertEqual(sorted(dated[1:]), [f"cp {out}/planet/full/geo_cells.bin.zst {dest}/planet/full/geo_cells.bin.zst",
                                             f"cp {out}/planet/full/ways.osm_ids {dest}/planet/full/ways.osm_ids"])

    # The watchdog tells a retry from a failure a rerun repeats by these steps' names.
    def test_every_step_the_watchdog_names_is_a_step_of_the_nightly(self):
        with open(WATCHDOG) as f:
            named = set(re.findall(r'\.name == "([^"]+)"', f.read()))
        self.assertEqual(named, {"Build tools", "Run builder tests", "Fail run on patch verify failure",
                                 "Fail run on place search index failure", "Fail run on admin boundary loss"})
        self.assertLessEqual(named, {n for n, _ in steps()})


# s5cmd's cat and cp of s3://bucket/... over the directory $FAKE_BUCKET; a missing object fails.
# s5cmd over a bucket of files under $FAKE_BUCKET (s3://bucket/<key> is $FAKE_BUCKET/<key>): ls, cat and cp of an
# object; one not there fails as s5cmd does ("no object found"). A call whose verb and key under the builds prefix
# ("cp 2026-10-18/carried.json") $FAKE_ERRORS lists (one a line) fails otherwise, as a request that failed does. ls
# names an object by its name, or with $FAKE_LS_FULL_KEY set by its whole key.
FAKE_BUCKET_S5CMD = r"""#!{python}
import os, shutil, sys
args = sys.argv[1:]
while args[0].startswith("--"):
    args = args[2:]
key = args[1][len("s3://bucket/geocoder/builds/"):]
local = os.path.join(os.environ["FAKE_BUCKET"], args[1][len("s3://bucket/"):])
if f"{{args[0]}} {{key}}" in os.environ.get("FAKE_ERRORS", "").splitlines():
    sys.stderr.write(f'ERROR "{{args[0]}} {{args[1]}}": RequestError: send request failed\n')
    sys.exit(1)
if not os.path.isfile(local):
    sys.stderr.write(f'ERROR "{{args[0]}} {{args[1]}}": no object found\n')
    sys.exit(1)
if args[0] == "ls":
    name = args[1][len("s3://bucket/"):] if os.environ.get("FAKE_LS_FULL_KEY") else os.path.basename(local)
    print(f"2026/10/19 06:00:00 {{os.path.getsize(local):>12}} {{name}}")
elif args[0] == "cat":
    sys.stdout.write(open(local).read())
elif args[0] == "cp":
    shutil.copy(local, args[2])
"""


class AdminGateStepTest(unittest.TestCase):
    # The gate reads tonight's carried.json the build wrote and runs before Finalize, whose latest.json it holds
    # with the cleanup; the run fails at its end in a step the watchdog doesn't retry.
    def test_the_gate_follows_the_build_and_holds_latest_json_the_cleanup_and_the_run(self):
        self.assertGreater(index_of("Check admin boundaries"), index_of("Build geocoder index"))
        self.assertEqual(index_of("Check admin boundaries"), index_of("Finalize upload and configurations.json") - 1)
        finalize = step_script("Finalize upload and configurations.json")
        latest = finalize[finalize.index("# ── Update latest.json ──"):]
        self.assertIn('if [ -z "${PATCH_VERIFY_FAILED:-}" ] && [ -z "${TRANSPORT_UNIT_FAILED:-}" ] && '
                      '[ -z "${ADMIN_GATE_FAILED:-}" ] && [ -z "${DEVICE_BUDGET_FAILED:-}" ]; then', latest)
        self.assertIn("env.ADMIN_GATE_FAILED != '1'", step("Cleanup old Tigris builds"))
        fail = step("Fail run on admin boundary loss")
        self.assertIn("if: env.ADMIN_GATE_FAILED == '1'", fail)
        self.assertGreater(index_of("Fail run on admin boundary loss"), index_of("Finalize upload and configurations.json"))

    # The input reaches the script through the environment: a dispatch's text is never part of the script.
    def test_the_dispatch_input_reaches_the_gate_through_its_environment(self):
        given = re.search(r"^  workflow_dispatch:\n    inputs:\n(?:      .*\n)*?      accept_lost_relations:\n((?:        .*\n)*)",
                          nightly(), re.M)
        self.assertIsNotNone(given)
        self.assertIn("        type: string\n", given.group(1))
        self.assertIn("ACCEPT_LOST_RELATIONS: ${{ inputs.accept_lost_relations }}", step("Check admin boundaries"))
        self.assertNotIn("${{", step_script("Check admin boundaries"))

    def run_gate(self, tonight, published=None, latest="2026-10-18", accept="", lost=(), held=None, errors=(),
                 today="2026-10-19", previous_known=True, tonight_file=True, latest_text=None, ls_full_key=False):
        """Runs the gate step on tonight's boundaries (relation ids) and lost level 2 relations (ids), the last
        published build's boundaries (None: a build there without carried.json, as one before the carry-over) and
        latest.json's date (None: no latest.json; latest_text: what it holds instead); held: {date: (boundaries or
        None for no carried.json, lost)} of the builds since the published one; errors: the s5cmd calls that fail
        (FAKE_ERRORS). Returns what it put in $GITHUB_ENV and printed."""
        root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, root)
        bucket, work, bin_dir = (os.path.join(root, d) for d in ("bucket", "work", "bin"))
        builds = os.path.join(bucket, "geocoder/builds")
        for d in (os.path.join(work, "output"), bin_dir, builds):
            os.makedirs(d)

        def carried(ids, lost=(), known=True):
            return json.dumps({"carry": "on", "status": "on", "previous_known": known, "carried": [],
                               "lost": [{"type": "relation", "id": i, "level": 2, "country": "", "name": f"R{i}",
                                         "reason": "uncarried"} for i in lost],
                               "boundaries": [{"id": i, "level": 2, "country": "", "name": f"R{i}"} for i in ids]})

        def put(key, text):
            os.makedirs(os.path.dirname(os.path.join(builds, key)), exist_ok=True)
            with open(os.path.join(builds, key), "w") as f:
                f.write(text)
        if tonight_file:
            with open(os.path.join(work, "output", "carried.json"), "w") as f:
                f.write(carried(tonight, lost, previous_known))
        if latest_text is not None:
            put("latest.json", latest_text)
        elif latest:
            put("latest.json", json.dumps({"latest": latest}))
            put(f"{latest}/configurations.json", "{}")
            if published is not None:
                put(f"{latest}/carried.json", carried(published))
        for date, (ids, gone) in (held or {}).items():
            put(f"{date}/configurations.json", "{}")
            if ids is not None:
                put(f"{date}/carried.json", carried(ids, gone))
        with open(os.path.join(bin_dir, "s5cmd"), "w") as f:
            f.write(FAKE_BUCKET_S5CMD.format(python=sys.executable))
        os.chmod(os.path.join(bin_dir, "s5cmd"), 0o755)
        github_env = os.path.join(root, "github_env")
        open(github_env, "w").close()
        done = subprocess.run(["bash", "-eo", "pipefail", "-c", step_script("Check admin boundaries")],
                              capture_output=True, text=True, timeout=60, cwd=REPO,
                              env={"PATH": f"{bin_dir}:{os.environ['PATH']}", "WORKDIR": work, "S3_ENDPOINT": "https://s3.invalid",
                                   "S3_BUCKET": "bucket", "S3_PREFIX": "geocoder", "GITHUB_ENV": github_env,
                                   "GITHUB_WORKSPACE": REPO, "FAKE_BUCKET": bucket, "ACCEPT_LOST_RELATIONS": accept,
                                   "FAKE_ERRORS": "\n".join(errors), "NEW_DATE": today,
                                   "FAKE_LS_FULL_KEY": "1" if ls_full_key else ""})
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        with open(github_env) as f:
            return f.read(), done.stdout

    def test_a_lost_relation_holds_and_an_accepted_or_carried_one_doesnt(self):
        held, out = self.run_gate([1, 2], published=[1, 2, 3])
        self.assertEqual(held, "ADMIN_GATE_FAILED=1\n")
        self.assertIn('::error::admin gate: LOST relation 3 "R3" (level 2)', out)
        self.assertEqual(self.run_gate([1, 2], published=[1, 2, 3], accept="3")[0], "")
        self.assertEqual(self.run_gate([1, 2, 3], published=[1, 2, 3])[0], "")
        # With the published list, tonight's own lost list plays no part.
        self.assertEqual(self.run_gate([1, 2], published=[1, 2], lost=[5])[0], "")
        # ls naming the object by its whole key finds it all the same.
        self.assertEqual(self.run_gate([1, 2], published=[1, 2, 3], ls_full_key=True)[0], "ADMIN_GATE_FAILED=1\n")
        self.assertEqual(self.run_gate([1, 2], published=[1, 2], ls_full_key=True, lost=[5])[0], "")

    def test_with_nothing_published_the_gate_passes(self):
        held, out = self.run_gate([1], latest=None, lost=[2], previous_known=False)
        self.assertEqual(held, "")
        self.assertIn("no build was published yet", out)

    # What can't be fetched holds: latest.json or the published carried.json failing to come down, or a latest.json
    # that names no build, never lets a lost country through, whatever tonight's own lost list says.
    def test_a_baseline_that_doesnt_come_down_holds(self):
        for errors, latest_text in ((["ls latest.json"], None), (["cat latest.json"], None),
                                    (["ls 2026-10-18/carried.json"], None), (["cp 2026-10-18/carried.json"], None),
                                    ((), "<html>"), ((), '{"latest": null}')):
            with self.subTest(errors=errors, latest_text=latest_text):
                held, out = self.run_gate([1], published=[1, 2], errors=errors, latest_text=latest_text)
                self.assertEqual(held, "ADMIN_GATE_FAILED=1\n")
                self.assertIn("::error::admin gate: UNDECIDED no baseline to compare with", out)
                self.assertEqual(self.run_gate([1], published=[1, 2], errors=errors, latest_text=latest_text,
                                               accept="2")[0], "ADMIN_GATE_FAILED=1\n")

    # A published build without carried.json (built before the carry-over) is checked through the losses since:
    # tonight's own when it is yesterday's, and those of every build held since otherwise. A loss held one night
    # still holds the next, though yesterday's build already lacks the relation.
    def test_a_published_build_before_the_carry_over_is_checked_through_the_losses_since(self):
        held, out = self.run_gate([1], latest="2026-10-18", lost=[2])
        self.assertEqual(held, "ADMIN_GATE_FAILED=1\n")
        self.assertIn('::error::admin gate: LOST relation 2 "R2" (level 2)', out)
        self.assertEqual(self.run_gate([1], latest="2026-10-18", lost=[2], accept="2")[0], "")
        self.assertEqual(self.run_gate([1], latest="2026-10-18")[0], "")
        # The night after a held one: tonight lost nothing, but the held build did.
        night_after = {"latest": "2026-10-17", "held": {"2026-10-18": ([1], [2])}}
        held, out = self.run_gate([1], **night_after)
        self.assertEqual(held, "ADMIN_GATE_FAILED=1\n")
        self.assertIn('::error::admin gate: LOST relation 2 "R2" (level 2)', out)
        self.assertEqual(self.run_gate([1], accept="2", **night_after)[0], "")
        self.assertEqual(self.run_gate([1, 2], **night_after)[0], "")  # back tonight
        # A build since whose carried.json is missing or doesn't come down, or tonight's build that didn't read
        # yesterday's (its lost list incomplete): can't tell.
        for kwargs in ({"held": {"2026-10-18": (None, ())}},
                       {"held": {"2026-10-18": ([1], ())}, "errors": ["cp 2026-10-18/carried.json"]},
                       {"held": {"2026-10-18": ([1], ())}, "previous_known": False}):
            with self.subTest(**kwargs):
                held, out = self.run_gate([1], latest="2026-10-17", **kwargs)
                self.assertEqual(held, "ADMIN_GATE_FAILED=1\n")
                self.assertIn("::error::admin gate: UNDECIDED", out)

    # A rerun of the published date cleared its files, carried.json with them: tonight's own losses decide.
    def test_a_rerun_of_the_published_date_checks_tonights_own_losses(self):
        self.assertEqual(self.run_gate([1], latest="2026-10-19")[0], "")
        self.assertEqual(self.run_gate([1], latest="2026-10-19", lost=[2])[0], "ADMIN_GATE_FAILED=1\n")

    # The carry reads yesterday's exact tier: it comes down first, beside the downloads, and the build waits for it
    # before build-index starts; the fetch beside the build skips it once it is down.
    def test_the_exact_tier_comes_down_before_the_build_and_the_fetch_beside_it_skips_it(self):
        download = step_script("Download PBF and previous indexes")
        self.assertIn('--only "$WORKDIR/exact.keys"', download)
        for key in ("polygons.tt.zst", "arcs.tt.zst", "admin_rings.bin.zst", "admin_ring_index.bin.zst"):
            self.assertIn(key, download)
        build = step_script("Build geocoder index")
        wait, late = build.index('until [ -s "$WORKDIR/exact.status" ]'), build.index('"$WORKDIR/old-output.status"')
        self.assertLess(wait, late)
        self.assertLess(late, build.index('build-index "$WORKDIR/output/"'))
        self.assertIn('"${SKIP_EXACT[@]}" > "$WORKDIR/old-output.log"', build)
        self.assertIn("--build-date $TODAY", build)

    def run_exact_wait(self, status):
        """The Build step's wait for the exact tier, its fetch having written `status` (None: still running, stopped
        at once); returns the skip arguments it leaves and the tier files left in old-output."""
        build = step_script("Build geocoder index")
        block = build[build.index("SKIP_EXACT=()"):build.index('if [ "$HAS_PREVIOUS" = "true" ]; then\n  echo "Fetching')]
        root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, root)
        exact = os.path.join(root, "old-output/planet/quality/exact")
        os.makedirs(exact)
        for name in ("admin_polygons.bin", "admin_ring_index.bin", "admin_rings.bin", "arc_index.bin", "arc_vertices.bin",
                     "arc_index.osm_ids"):
            open(os.path.join(exact, name), "w").close()
        if status is not None:
            with open(os.path.join(root, "exact.status"), "w") as f:
                f.write(f"{status}\n")
        bin_dir = os.path.join(root, "bin")
        os.makedirs(bin_dir)
        # The wait gives up at once: the clock jumps 30 minutes after its first look.
        with open(os.path.join(bin_dir, "date"), "w") as f:
            f.write(f'#!/bin/sh\nif [ -e {root}/t ]; then echo 4000; else touch {root}/t; echo 1000; fi\n')
        os.chmod(os.path.join(bin_dir, "date"), 0o755)
        done = subprocess.run(["bash", "-eo", "pipefail", "-c", block + 'echo "SKIP=${SKIP_EXACT[*]}"'],
                              capture_output=True, text=True, timeout=30,
                              env={"PATH": f"{bin_dir}:{os.environ['PATH']}", "WORKDIR": root, "HAS_PREVIOUS": "true"})
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        skip = re.search(r"^SKIP=(.*)$", done.stdout, re.M).group(1)
        return skip, sorted(os.listdir(exact))

    def test_a_tier_that_came_down_is_skipped_by_the_fetch_beside_the_build_and_one_that_didnt_is_cleared(self):
        root_keys = "--skip"
        skip, left = self.run_exact_wait(0)
        self.assertTrue(skip.startswith(root_keys + " ") and skip.endswith("/exact.keys"), skip)
        self.assertEqual(len(left), 6)
        for status in (1, None):
            with self.subTest(status=status):
                skip, left = self.run_exact_wait(status)
                self.assertEqual(skip, "")
                self.assertEqual(left, ["arc_index.osm_ids"])

    def test_a_build_without_carried_json_or_a_bad_input_holds(self):
        held, out = self.run_gate([1], published=[1], tonight_file=False)
        self.assertEqual(held, "ADMIN_GATE_FAILED=1\n")
        self.assertIn("::error::admin gate: UNDECIDED", out)
        self.assertEqual(self.run_gate([1], published=[1], accept="Argentina")[0], "ADMIN_GATE_FAILED=1\n")


class O11yReportStepTest(unittest.TestCase):
    # Report to o11y's `if:` compares without case, so a dispatch under Geocoder (which Setup refuses) passes it:
    # the step reads no token for it and reports nothing. The live prefix's run reports.
    def test_the_report_is_the_live_prefixs_alone(self):
        for prefix, reported in (("geocoder", True), ("Geocoder", False)):
            with self.subTest(prefix=prefix):
                root = tempfile.mkdtemp()
                self.addCleanup(shutil.rmtree, root)
                bin_dir = os.path.join(root, "bin")
                os.makedirs(bin_dir)
                calls = os.path.join(root, "calls")
                for tool, body in {"op": "echo s3cret\n", "python3": "exit 0\n"}.items():
                    with open(os.path.join(bin_dir, tool), "w") as f:
                        f.write(f'#!/bin/sh\necho "{tool}" >> {calls}\n{body}')
                    os.chmod(os.path.join(bin_dir, tool), 0o755)
                env = {"PATH": f"{bin_dir}:{os.environ['PATH']}", "RUNNER_TEMP": root, "WORKDIR": root,
                       "S3_PREFIX": prefix, "BUILD_DATE": "2026-11-21", "DATA_TIMESTAMP": "2026-11-21T00:00:00Z",
                       "O11Y_URL": "https://o11y.invalid", "GITHUB_RUN_ID": "1", "GITHUB_RUN_ATTEMPT": "1",
                       "OP_SERVICE_ACCOUNT_TOKEN": "t"}

                done = subprocess.run(["bash", "-e", "-c", step_script("Report to o11y")], env=env, cwd=root,
                                      capture_output=True, text=True, timeout=60)

                self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
                if reported:
                    deadline = time.time() + 10
                    while time.time() < deadline and not os.path.exists(os.path.join(root, "o11y.status")):
                        time.sleep(0.05)
                    with open(calls) as f:
                        self.assertEqual(f.read().split(), ["op", "python3"])
                else:
                    self.assertFalse(os.path.exists(calls))
                    self.assertFalse(os.path.exists(os.path.join(root, "o11y.log")))


def watchdog_script(name):
    """The `run:` script of the watchdog's step `name`, unindented."""
    with open(WATCHDOG) as f:
        text = f.read()
    body = re.search(rf"^      - name: {re.escape(name)}\n((?:(?: {{8}}.*)?\n)*)", text, re.M).group(1)
    run = re.search(r"^        run: \|\n((?:(?: {10}.*)?\n)*)", body, re.M)
    return "".join(line[10:] + "\n" for line in run.group(1).splitlines())


# gh as the watchdog runs it, answering from the JSON in $FAKE_GH_DATA: the repo's default branch; the REST API's
# runs of the build ("runs"), newest first, filtered by a list's branch, status and created (a date, >= a date, or a
# range of dates or UTC times, both ends included) as GitHub filters them: a filtered list holds its 1,000 newest runs
# at most, however many match (total_count counts them all), in pages of per_page (30 by default) from its page,
# every page with --paginate. With "shift" in the data each page after the first starts a run early, as when a run is
# created while the list is paged; a list of a day in "failing_days" fails. It also gives each run's jobs (`run view`,
# by id) and each run attempt's (by their route, runs/<id>/attempts/<n>/jobs; another is not found). --jq filters go
# through jq, a page at a time. `workflow run` appends its arguments to $FAKE_GH_CALLS, and a request for the REST
# API's runs its route.
FAKE_GH = r'''#!{python}
import json, os, subprocess, sys, urllib.parse
args = sys.argv[1:]
with open(os.environ["FAKE_GH_DATA"]) as f:
    data = json.load(f)
def opt(name):
    for i, arg in enumerate(args):
        if arg == name:
            return args[i + 1]
        if arg.startswith(name + "="):
            return arg[len(name) + 1:]
    return None
def api_path():
    return next(arg for arg in args[1:] if not arg.startswith("-"))
def answer(value):
    if opt("--jq") is None:
        print(json.dumps(value))
    else:
        sys.stdout.write(subprocess.run(["jq", "-r", opt("--jq")], input=json.dumps(value), capture_output=True,
                                        text=True, check=True).stdout)
def start(when):
    return when if "T" in when else when + "T00:00:00Z"
def end(when):
    return when if "T" in when else when + "T23:59:59Z"
def listed(query):
    """The runs a list of `query` (its parameters) holds, newest first, and how many match it."""
    runs = sorted(data["runs"], key=lambda run: run["created_at"], reverse=True)
    if "branch" in query:
        runs = [run for run in runs if run["head_branch"] == query["branch"]]
    if "status" in query:
        runs = [run for run in runs if query["status"] in (run["status"], run["conclusion"])]
    created = query.get("created", "")
    if created.startswith(">="):
        runs = [run for run in runs if run["created_at"] >= start(created[2:])]
    elif ".." in created:
        low, high = created.split("..")
        runs = [run for run in runs if start(low) <= run["created_at"] <= end(high)]
    elif created:
        runs = [run for run in runs if start(created) <= run["created_at"] <= end(created)]
    filtered = {{"actor", "branch", "check_suite_id", "created", "event", "head_sha", "status"}} & set(query)
    return (runs[:1000] if filtered else runs), len(runs)
if args[:2] == ["repo", "view"]:
    answer({{"defaultBranchRef": {{"name": data["default_branch"]}}}})
elif args[:2] == ["run", "view"]:
    answer({{"jobs": data["jobs"].get(args[2], [])}})
elif args[:2] == ["workflow", "run"]:
    with open(os.environ["FAKE_GH_CALLS"], "a") as f:
        f.write(" ".join(args) + "\n")
elif args[0] == "api" and api_path().endswith("/jobs"):
    route = api_path().split("/actions/", 1)[1]
    if route not in data["api_jobs"]:
        sys.exit("gh: Not Found (HTTP 404)")
    answer({{"jobs": data["api_jobs"][route]}})
elif args[0] == "api":
    with open(os.environ["FAKE_GH_CALLS"], "a") as f:
        f.write("api " + api_path() + "\n")
    query = {{k: v[0] for k, v in urllib.parse.parse_qs(urllib.parse.urlsplit(api_path()).query).items()}}
    if any(query.get("created", "").startswith(day) for day in data.get("failing_days", [])):
        sys.exit("gh: HTTP 502: Server Error")
    runs, total = listed(query)
    per_page, first = int(query.get("per_page", 30)), int(query.get("page", 1))
    pages = [runs[i:i + per_page] for i in range(0, len(runs), per_page - 1 if data.get("shift") else per_page)] or [[]]
    for runs in pages[first - 1:] if "--paginate" in args else pages[first - 1:first]:
        answer({{"total_count": total, "workflow_runs": runs}})
else:
    sys.exit("fake gh: " + " ".join(args))
'''

LIVE_TITLE = "Build Geocoder Index"
# A dispatch's under the live prefix: the watchdog's retries.
LIVE_DISPATCH_TITLE = "Build Geocoder Index [geocoder]"
SCRATCH_TITLE = "Build Geocoder Index [scratch: nightly-speed-1121]"
# A dispatch's under the live prefix in other case, which Setup refuses (an expression's == is blind to case).
MIXED_CASE_TITLE = "Build Geocoder Index [Geocoder]"
# The steps of a live run whose runner was lost mid-build.
LOST = [("Setup", "success"), ("Build geocoder index", "failure")]


def clock(seconds):
    """The time of day `seconds` after midnight, hh:mm:ss."""
    return f"{seconds // 3600:02d}:{seconds // 60 % 60:02d}:{seconds % 60:02d}"


def created_ranges(calls):
    """The created filter of each request for the REST API's runs in the calls file."""
    with open(calls) as f:
        return [urllib.parse.parse_qs(urllib.parse.urlsplit(line[4:]).query)["created"][0]
                for line in f.read().splitlines() if line.startswith("api ")]


class WatchdogTest(unittest.TestCase):
    """The watchdog's retry of today's nightly, run with a gh that answers from fixtures: it counts the live
    nightly's runs alone (a dispatch under a scratch s3_prefix is a test, its title says so), and retries what a
    rerun may cure."""

    def setUp(self):
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root)
        self.bin = os.path.join(self.root, "bin")
        os.makedirs(self.bin)
        with open(os.path.join(self.bin, "gh"), "w") as f:
            f.write(FAKE_GH.format(python=sys.executable))
        os.chmod(os.path.join(self.bin, "gh"), 0o755)
        self.calls = os.path.join(self.root, "calls")
        # The day the script takes for today, whatever the clock says (a run that straddled midnight UTC would
        # otherwise date the fixtures and the script apart).
        self.today = "2026-11-21"
        with open(os.path.join(self.bin, "date"), "w") as f:
            f.write(f'#!/bin/sh\nif [ "$*" = "-u +%Y-%m-%d" ]; then echo {self.today}; else exec {shutil.which("date")} "$@"; fi\n')
        os.chmod(os.path.join(self.bin, "date"), 0o755)
        self.runs, self.jobs = [], {}

    def run_at(self, hhmm, title, conclusion, steps=(), run_id=None, branch="main"):
        """A run of the build on `branch` created today at hhmm (or hh:mm:ss), with its title, conclusion and steps
        ((name, conclusion)...)."""
        run_id = run_id or f"{len(self.runs) + 1}"
        self.runs.append({"id": int(run_id), "run_attempt": 1, "conclusion": conclusion, "status": "completed",
                          "created_at": f"{self.today}T{hhmm}{':00' if len(hhmm) == 5 else ''}Z",
                          "event": "workflow_dispatch", "head_branch": branch, "display_title": title})
        self.jobs[run_id] = [{"steps": [{"name": n, "conclusion": c} for n, c in steps]}]

    def watchdog(self, shift=False, default_branch="main"):
        """Runs the retry step against self.runs and self.jobs, the repo's default branch `default_branch` (with
        `shift`, the fixture's pages shift a run);
        returns its output and the dispatches it made, and keeps the created filter of each list it asked for in
        self.listed."""
        data = os.path.join(self.root, "data.json")
        with open(data, "w") as f:
            json.dump({"default_branch": default_branch, "runs": self.runs, "jobs": self.jobs, "shift": shift}, f)
        env = {"PATH": f"{self.bin}:{os.environ['PATH']}", "FAKE_GH_DATA": data, "FAKE_GH_CALLS": self.calls,
               "GH_TOKEN": "t", "GH_REPO": "immich-app/geoshenanigans", "MAX_RETRIES": "5"}
        done = subprocess.run(["bash", "-e", "-c", watchdog_script("Check and maybe retry today's build")], env=env,
                              cwd=REPO, capture_output=True, text=True, timeout=60)
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        dispatched, self.listed = [], []
        if os.path.exists(self.calls):
            self.listed = created_ranges(self.calls)
            with open(self.calls) as f:
                dispatched = [line for line in f.read().splitlines() if not line.startswith("api ")]
            os.remove(self.calls)
        return done.stdout, dispatched

    def retry(self):
        return [f"workflow run geocoder-build.yml --ref main -f build_date={self.today}"]

    def test_a_live_run_lost_mid_build_is_retried(self):
        self.run_at("06:17", LIVE_TITLE, "failure", LOST)

        self.assertEqual(self.watchdog()[1], self.retry())

    # A scratch dispatch on the default branch that failed is no reason to start the live build.
    def test_a_failed_scratch_run_starts_no_live_build(self):
        self.run_at("03:00", SCRATCH_TITLE, "failure", [("Setup", "failure")])

        out, dispatched = self.watchdog()

        self.assertEqual(dispatched, [])
        self.assertIn("total=0", out)

    # Nor is a scratch run that succeeded the night's success: the live run lost mid-build is retried.
    def test_a_scratch_run_that_succeeded_does_not_stand_for_the_live_one(self):
        self.run_at("06:17", LIVE_TITLE, "failure", LOST)
        self.run_at("09:00", SCRATCH_TITLE, "success", [("Setup", "success")])

        out, dispatched = self.watchdog()

        self.assertEqual(dispatched, self.retry())
        self.assertIn("total=1  succeeded=0", out)

    # Nor is one under the live prefix in other case, which Setup refuses: it is no attempt of the live build's.
    def test_a_dispatch_under_the_live_prefix_in_other_case_is_no_live_run(self):
        self.run_at("03:00", MIXED_CASE_TITLE, "failure", [("Setup", "failure")])

        out, dispatched = self.watchdog()

        self.assertEqual(dispatched, [])
        self.assertIn("total=0", out)

    # The watchdog's own retries, dispatches under the live prefix, are attempts of the live build.
    def test_a_retry_counts_as_an_attempt_of_the_live_build(self):
        self.run_at("06:17", LIVE_TITLE, "failure", LOST)
        self.run_at("08:15", LIVE_DISPATCH_TITLE, "failure", LOST)

        out, dispatched = self.watchdog()

        self.assertEqual(dispatched, self.retry())
        self.assertIn("total=2", out)

    # Runs on other branches and scratch runs of the day, however many (more than gh's page of 100 on the default
    # branch alone), don't push the live run out of the list.
    def test_the_days_other_runs_do_not_crowd_out_its_live_run(self):
        self.run_at("00:30", LIVE_TITLE, "failure", LOST)
        for i in range(40):
            self.run_at(f"{1 + i // 60:02d}:{i % 60:02d}", SCRATCH_TITLE, "success", branch="perf/nightly-speed")
        for i in range(150):
            self.run_at(f"{3 + i // 60:02d}:{i % 60:02d}", SCRATCH_TITLE, "success")

        out, dispatched = self.watchdog()

        self.assertEqual(dispatched, self.retry())
        self.assertIn("total=1  succeeded=0", out)

    # Nor do more of them than the 1,000 a filtered list holds: the day is listed in parts that each hold fewer, and
    # both of the day's live attempts behind them count, the morning's and the afternoon's.
    def test_more_scratch_runs_than_a_list_holds_do_not_hide_the_live_runs(self):
        self.run_at("00:30", LIVE_TITLE, "failure", LOST)
        self.run_at("12:30", LIVE_DISPATCH_TITLE, "failure", LOST)
        for i in range(1200):
            self.run_at(clock(13 * 3600 + 30 * i), SCRATCH_TITLE, "success")

        out, dispatched = self.watchdog()

        self.assertEqual(dispatched, self.retry())
        self.assertIn("total=2  succeeded=0", out)
        self.assertGreater(len(self.listed), 1)
        for created in self.listed:
            self.assertRegex(created, rf"^{self.today}T\d\d:\d\d:\d\dZ\.\.{self.today}T\d\d:\d\d:\d\dZ$")

    # A run the list gives twice, as a run created while it is paged shifts the later pages a run on, counts once.
    def test_a_run_listed_twice_counts_once(self):
        self.run_at("00:30", LIVE_TITLE, "failure", LOST)
        for i in range(99):
            self.run_at(clock(3600 + 60 * i), SCRATCH_TITLE, "success")

        out, dispatched = self.watchdog(shift=True)

        self.assertEqual(dispatched, self.retry())
        self.assertIn("total=1  succeeded=0", out)

    # Of two attempts created in the same second the later has the higher id: the retry goes by its steps.
    def test_of_two_attempts_in_one_second_the_retry_goes_by_the_later(self):
        self.run_at("06:17", LIVE_TITLE, "failure", LOST, run_id="7")
        self.run_at("06:17", LIVE_DISPATCH_TITLE, "failure", [("Build tools", "success"), ("Run builder tests", "failure")],
                    run_id="8")

        out, dispatched = self.watchdog()

        self.assertEqual(dispatched, [])
        self.assertIn("Run 8 stopped at 'Run builder tests'", out)

    # The default branch goes into the list's query as a value, whatever it holds.
    def test_a_default_branch_of_any_name_is_listed(self):
        for branch in ("release+stable", "release&stable"):
            with self.subTest(branch=branch):
                self.runs, self.jobs = [], {}
                self.run_at("06:17", LIVE_TITLE, "failure", LOST, branch=branch)

                _, dispatched = self.watchdog(default_branch=branch)

                self.assertEqual(dispatched, [f"workflow run geocoder-build.yml --ref {branch} -f build_date={self.today}"])

    # A second that fills a list (1,000 runs created in it) can't be listed in parts: the listing fails rather than
    # leave runs out.
    def test_a_second_that_fills_a_list_fails_the_listing(self):
        for _ in range(1000):
            self.run_at("05:00:00", SCRATCH_TITLE, "success")
        data = os.path.join(self.root, "data.json")
        with open(data, "w") as f:
            json.dump({"default_branch": "main", "runs": self.runs, "jobs": self.jobs}, f)
        env = {"PATH": f"{self.bin}:{os.environ['PATH']}", "FAKE_GH_DATA": data, "FAKE_GH_CALLS": self.calls}

        done = subprocess.run([os.path.join(HERE, "workflow_runs.sh"),
                               "repos/immich-app/geoshenanigans/actions/workflows/geocoder-build.yml/runs?branch=main",
                               f"{self.today}T00:00:00Z", f"{self.today}T23:59:59Z"],
                              env=env, capture_output=True, text=True, timeout=120)

        self.assertNotEqual(done.returncode, 0)
        self.assertIn(f"1000 or more runs created at {self.today}T05:00:00Z..{self.today}T05:00:00Z", done.stderr)

    def test_a_live_run_that_succeeded_leaves_the_day_alone(self):
        self.run_at("06:17", LIVE_TITLE, "success", [("Setup", "success")])
        self.run_at("09:00", SCRATCH_TITLE, "failure", [("Setup", "failure")])

        self.assertEqual(self.watchdog()[1], [])

    # What a rerun repeats is not retried: a cancelled step (a timeout or a hand), or a failure of a step that fails
    # alike on every rerun. A failure elsewhere is, the steps of those names that passed notwithstanding.
    def test_retries_what_a_rerun_may_cure_and_nothing_else(self):
        passed = [("Build tools", "success"), ("Run builder tests", "success"),
                  ("Fail run on patch verify failure", "skipped"), ("Fail run on place search index failure", "skipped"),
                  ("Fail run on admin boundary loss", "skipped")]
        for steps, retried in [
            (passed + [("Build geocoder index", "failure")], True),
            ([("Build tools", "success"), ("Run builder tests", "failure")], False),
            ([("Build tools", "failure")], False),
            (passed[:2] + [("Compress index files", "cancelled")], False),
            (passed[:2] + [("Fail run on patch verify failure", "failure")], False),
            (passed[:2] + [("Fail run on place search index failure", "failure")], False),
            (passed[:2] + [("Fail run on admin boundary loss", "failure")], False),
            (passed[:2] + [("Fail run on device search measurement failure", "failure")], True),
            (passed[:2] + [("Check the Rust toolchain", "failure")], True),
            ([], True),
        ]:
            with self.subTest(steps=steps):
                self.runs, self.jobs = [], {}
                self.run_at("06:17", LIVE_TITLE, "failure", steps)

                self.assertEqual(self.watchdog()[1], self.retry() if retried else [])

    def finished(self, run_id, title, conclusion, at="06:17:00", day=None, attempt=1):
        """A finished run of the build on main, as the REST API gives it, created on `day` (today) at `at`."""
        return {"id": run_id, "run_attempt": attempt, "display_title": title, "conclusion": conclusion,
                "status": "completed", "head_branch": "main", "created_at": f"{day or self.today}T{at}Z"}

    def run_report(self, api_runs, failing_days=()):
        """Runs the report step against the REST API's runs `api_runs`, each with a job of its own, its lists of the
        days `failing_days` failing; returns the run and the job it took (None: none) and what it printed."""
        data = os.path.join(self.root, "data.json")
        with open(data, "w") as f:
            json.dump({"default_branch": "main", "runs": api_runs, "jobs": {}, "failing_days": list(failing_days),
                       "api_jobs": {f"runs/{run['id']}/attempts/{run['run_attempt']}/jobs": [{"id": 1000 + run["id"],
                                                                                              "steps": []}]
                                    for run in api_runs}}, f)
        for tool, body in {"op": "echo token\n", "python3": "exit 0\n"}.items():
            with open(os.path.join(self.bin, tool), "w") as f:
                f.write("#!/bin/sh\n" + body)
            os.chmod(os.path.join(self.bin, tool), 0o755)
        env = {"PATH": f"{self.bin}:{os.environ['PATH']}", "FAKE_GH_DATA": data, "FAKE_GH_CALLS": self.calls,
               "GITHUB_REPOSITORY": "immich-app/geoshenanigans", "RUNNER_TEMP": self.root, "O11Y_URL": "https://o.invalid",
               "LATEST_JSON_URL": "https://l.invalid/latest.json"}
        script = watchdog_script("Report the published build and the latest nightly")
        self.assertIn('--run "$RUN_JSON"', script)
        for name in ("o11y-run.json", "o11y-job.json", "calls"):
            if os.path.exists(os.path.join(self.root, name)):
                os.remove(os.path.join(self.root, name))
        done = subprocess.run(["bash", "-e", "-c", script], env=env, cwd=REPO, capture_output=True, text=True,
                              timeout=60)

        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        with open(os.path.join(self.root, "o11y-run.json")) as f:
            run = json.load(f)
        job = None
        if os.path.exists(os.path.join(self.root, "o11y-job.json")):
            with open(os.path.join(self.root, "o11y-job.json")) as f:
                job = json.load(f)
        return run, job, done.stdout

    def report(self, api_runs):
        """The run the report step takes from the REST API's runs `api_runs`, once it has checked that the job it
        took is that run's."""
        run, job, printed = self.run_report(api_runs)
        self.assertNotEqual(run, {}, "the report took no run: " + printed)
        self.assertEqual(job, {"id": 1000 + run["id"], "steps": []})
        return run

    # The report's latest finished nightly is the live one's, a scratch run after it notwithstanding, or a dispatch
    # under the live prefix in other case.
    def test_the_report_takes_the_latest_live_run(self):
        live = self.finished(7, LIVE_TITLE, "failure", "07:00:00")
        scratch = self.finished(8, SCRATCH_TITLE, "success", "08:00:00")
        mixed = self.finished(9, MIXED_CASE_TITLE, "failure", "09:00:00")

        self.assertEqual(self.report([mixed, scratch, live]), live)

    def test_the_report_takes_a_retry_as_a_live_run(self):
        retry = self.finished(8, LIVE_DISPATCH_TITLE, "success", "08:15:00", attempt=2)
        live = self.finished(7, LIVE_TITLE, "failure", "06:17:00")

        self.assertEqual(self.report([retry, live]), retry)

    # Past a page of the API's default size of scratch runs since it, and past a page of its largest.
    def test_the_report_finds_the_live_run_past_a_page_of_scratch_runs(self):
        for scratch_runs in (40, 150):
            with self.subTest(scratch_runs=scratch_runs):
                live = self.finished(7, LIVE_TITLE, "failure", "06:17:00")
                scratch = [self.finished(100 + i, SCRATCH_TITLE, "success", clock(7 * 3600 + 60 * i))
                           for i in range(scratch_runs)]

                self.assertEqual(self.report(scratch + [live]), live)

    # And past more of them than the 1,000 a filtered list holds: the day is listed in parts that each hold fewer,
    # and the newest live run is taken, an earlier one's part notwithstanding. The walk ends at the newest day with a
    # live run: no older day is asked for.
    def test_the_report_finds_the_live_run_past_more_scratch_runs_than_a_list_holds(self):
        live = self.finished(8, LIVE_DISPATCH_TITLE, "failure", "12:30:00")
        mornings = self.finished(7, LIVE_TITLE, "failure", "00:30:00")
        yesterdays = self.finished(6, LIVE_TITLE, "success", day="2026-11-20")
        scratch = [self.finished(100 + i, SCRATCH_TITLE, "success", clock(13 * 3600 + 30 * i)) for i in range(1200)]

        self.assertEqual(self.report(scratch + [live, mornings, yesterdays]), live)
        self.assertGreater(len(created_ranges(self.calls)), 1)
        for created in created_ranges(self.calls):
            self.assertRegex(created, rf"^{self.today}T\d\d:\d\d:\d\dZ\.\.{self.today}T\d\d:\d\d:\d\dZ$")

    # The walk is the week's days, newest first, so that it has an end: a live run of eight days ago is none of
    # them, and no older day is asked for.
    def test_the_report_walks_the_weeks_days_alone(self):
        week = self.finished(7, LIVE_TITLE, "success", day="2026-11-14")
        older = self.finished(6, LIVE_TITLE, "failure", day="2026-11-13")
        scratch = [self.finished(100 + i, SCRATCH_TITLE, "success", clock(3600 + 60 * i)) for i in range(150)]

        self.assertEqual(self.report(scratch + [week, older]), week)
        self.assertEqual(created_ranges(self.calls), [f"2026-11-{d}T00:00:00Z..2026-11-{d}T23:59:59Z"
                                                      for d in range(21, 13, -1)])

    # A list that fails ends the walk with nothing to report: an older day's live run is not the latest.
    def test_a_days_list_that_fails_reports_no_run(self):
        yesterdays = self.finished(6, LIVE_TITLE, "success", day="2026-11-20")

        run, job, printed = self.run_report([yesterdays], failing_days=[self.today])

        self.assertEqual((run, job), ({}, None))
        self.assertIn(f"::warning::Could not list the nightly's runs of {self.today}", printed)
        self.assertIn("::warning::No finished nightly on main to report", printed)

    # The nightly's own title says which runs are tests, as the watchdog reads it: a scheduled run's is the workflow's
    # name, and a dispatch's names its prefix as given, which the watchdog matches byte for byte (an expression's ==
    # is blind to case).
    def test_the_nightly_names_a_scratch_run_in_its_title(self):
        self.assertEqual(workflow_yaml(NIGHTLY)["run-name"],
                         "${{ (inputs.s3_prefix || 'geocoder') != 'geocoder' "
                         "&& format('Build Geocoder Index [scratch: {0}]', inputs.s3_prefix) "
                         "|| inputs.s3_prefix && format('Build Geocoder Index [{0}]', inputs.s3_prefix) "
                         "|| 'Build Geocoder Index' }}")
        with open(WATCHDOG) as f:
            watchdog = f.read()
        self.assertEqual(len(re.findall(rf'== "{re.escape(LIVE_TITLE)}" or \.\w+ == "{re.escape(LIVE_DISPATCH_TITLE)}"',
                                        watchdog)), 2)

    # GitHub runs no workflow it can't parse: a scheduled nightly whose file
    # isn't YAML never starts, and a dispatch of it is refused.
    def test_every_workflow_is_yaml_github_can_read(self):
        names = sorted(n for n in os.listdir(WORKFLOWS) if n.endswith((".yml", ".yaml")))
        self.assertIn(os.path.basename(NIGHTLY), names)
        for name in names:
            with self.subTest(name):
                doc = workflow_yaml(os.path.join(WORKFLOWS, name))
                self.assertIsInstance(doc, dict)
                self.assertIn("jobs", doc)


if __name__ == "__main__":
    unittest.main()
