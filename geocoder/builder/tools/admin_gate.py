#!/usr/bin/env python3
"""The nightly's publish gate of the admin boundary carry-over (src/admin_carry.h).

Usage:
  admin_gate.py TODAY_CARRIED_JSON BASELINE [--published-date DATE] [--accept IDS] [--result FILE]

TODAY_CARRIED_JSON is tonight's carried.json. BASELINE says what it is compared with, one of:

  --published FILE    the carried.json of the last published build (the build latest.json names, DATE). A level 2 to
                      4 relation in its `boundaries` that is not in tonight's (neither built nor carried tonight:
                      deleted, retagged, or broken with nothing to carry it from) is lost.
  --own-losses [--held FILE ...]
                      the last published build (DATE) has no carried.json: it was built before the carry-over, or it
                      is tonight's own date, whose files this rerun cleared. Lost are the level 2 to 4 relations in
                      the `lost` list of tonight's carried.json and of each --held one (the builds after the
                      published one, before tonight's, in turn) that tonight has no polygons for. Each of those
                      builds compared with the one before it, so every report must say it read the build before
                      (previous_known); one that didn't holds.
  --nothing-published no build was published yet (no latest.json): nothing to compare with, the gate passes.
  --unavailable WHY   what to compare with couldn't be established (latest.json or a carried.json that should be there
                      didn't come down): the gate holds.

A lost relation that --accept lists (relation ids, separated by commas or white space) passes. Any other holds the
publish: the nightly uploads the dated build but leaves latest.json, and fails at its end.

Prints what tonight carried and any relation lost, a line each. --result writes the outcome as JSON for the o11y
report: {"held", "lost", "accepted", "carried", "published"}.

Exit status: 0 to publish, 1 to hold (a relation lost), 2 to hold because the gate can't decide: a carried.json that
can't be read, a build in --own-losses that didn't read the build before it, --unavailable, or an --accept that
isn't ids.
"""
import argparse
import json
import re
import sys


class Undecided(Exception):
    """What the gate needs can't be read or established: it holds."""


def read_carried(path):
    """The carried.json at path, checked for the fields the gate reads."""
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError) as e:
        raise Undecided(f"{path} can't be read: {e}") from e
    if not isinstance(data, dict) or not isinstance(data.get("boundaries"), list) or \
            not isinstance(data.get("carried"), list):
        raise Undecided(f"{path} holds no carried.json (no boundaries and carried lists)")
    for b in data["boundaries"]:
        if not isinstance(b, dict) or not isinstance(b.get("id"), int):
            raise Undecided(f"{path} has a boundary without an id: {b!r}")
    if not isinstance(data.get("lost"), list):
        raise Undecided(f"{path} holds no carried.json (no lost list)")
    for b in data["lost"]:
        if not isinstance(b, dict) or not isinstance(b.get("id"), int) or not isinstance(b.get("level"), int):
            raise Undecided(f"{path} has a lost boundary without an id and level: {b!r}")
    return data


def parse_ids(text):
    """The relation ids of --accept: integers separated by commas or white space; none for an empty text."""
    words = [w for w in re.split(r"[\s,]+", text or "") if w]
    bad = [w for w in words if not re.fullmatch(r"r?[0-9]+", w)]
    if bad:
        raise Undecided(f"--accept takes relation ids, not {' '.join(bad)}")
    return {int(w.lstrip("r")) for w in words}


def describe(b):
    country = f", {b['country']}" if b.get("country") else ""
    return f"relation {b['id']} {json.dumps(b.get('name', ''), ensure_ascii=False)} (level {b.get('level', '?')}" \
           f"{country}): https://www.openstreetmap.org/relation/{b['id']}"


def gate(today, published=None, held=None, accept=frozenset()):
    """(lost, accepted): the level 2 to 4 relations tonight has no polygons for, as their entries, those --accept
    doesn't list and those it does. Against the published build's `boundaries` when given; else (held: the reports of
    the builds since the published one, before tonight's) against the `lost` lists of those builds and tonight's,
    each of which must have read the build before it (Undecided otherwise)."""
    tonight = {b["id"] for b in today["boundaries"]}
    if published is not None:
        missing = [b for b in published["boundaries"] if b["id"] not in tonight]
    else:
        missing, seen = [], set()
        for name, report in [*held, ("tonight's", today)]:
            if report.get("previous_known") is not True:
                raise Undecided(f"{name} build didn't read the build before it (carry: {report.get('status', '?')}), "
                                "so its lost list can't be complete")
            for b in report["lost"]:
                if b.get("type", "relation") == "relation" and 2 <= b["level"] <= 4 and b["id"] not in tonight \
                        and b["id"] not in seen:
                    seen.add(b["id"])
                    missing.append(b)
    return [b for b in missing if b["id"] not in accept], [b for b in missing if b["id"] in accept]


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("today")
    baseline = p.add_mutually_exclusive_group(required=True)
    baseline.add_argument("--published")
    baseline.add_argument("--own-losses", action="store_true")
    baseline.add_argument("--nothing-published", action="store_true")
    baseline.add_argument("--unavailable", metavar="WHY")
    p.add_argument("--held", action="append", default=[])
    p.add_argument("--published-date", default="")
    p.add_argument("--accept", default="")
    p.add_argument("--result")
    opts = p.parse_args(argv)
    if opts.held and not opts.own_losses:
        p.error("--held goes with --own-losses")
    result = {"held": True, "lost": [], "accepted": [], "carried": 0, "published": opts.published_date or None}

    def finish(status):
        if opts.result:
            with open(opts.result, "w", encoding="utf-8") as f:
                json.dump(result, f, ensure_ascii=False)
        return status

    date = f" ({opts.published_date})" if opts.published_date else ""
    try:
        accept = parse_ids(opts.accept)
        today = read_carried(opts.today)
        result["carried"] = len(today["carried"])
        print(f"admin gate: tonight's build carried {len(today['carried'])} boundaries (carry "
              f"{today.get('carry', '?')}: {today.get('status', '')}), {len(today['boundaries'])} level 2-4 relations "
              "with polygons")
        for c in today["carried"]:
            print(f"  carried {c.get('type', 'relation')} {c.get('id')} "
                  f"{json.dumps(c.get('name', ''), ensure_ascii=False)} (level {c.get('level')}) for {c.get('days')} "
                  f"days since {c.get('carried_since')}")
        if opts.unavailable is not None:
            raise Undecided(f"no baseline to compare with: {opts.unavailable}")
        if opts.nothing_published:
            print("admin gate: no build was published yet: nothing to compare with")
            result["held"] = False
            return finish(0)
        published, held = None, []
        if opts.published:
            published = read_carried(opts.published)
            basis = f"of the last published build{date}"
        else:
            for path in opts.held:
                report = read_carried(path)
                held.append((f"the held {report.get('build_date') or path}", report))
            print(f"admin gate: the last published build{date} has no carried.json: checking the losses of tonight's "
                  f"build{' and of the ' + str(len(held)) + ' held since' if held else ''} instead")
            basis = f"lost since the last published build{date}"
        lost, accepted = gate(today, published, held, accept)
    except Undecided as e:
        print(f"admin gate: UNDECIDED {e}")
        print("admin gate: can't tell whether a level 2-4 relation is lost: holding the publish")
        return finish(2)
    result["lost"], result["accepted"] = lost, accepted
    for b in accepted:
        print(f"admin gate: accepted loss of {describe(b)}")
    for b in lost:
        print(f"admin gate: LOST {describe(b)}")
    if lost:
        print(f"admin gate: {len(lost)} level 2-4 relations {basis} have no polygons tonight: holding the "
              "publish (accept a loss with the accept_lost_relations input)")
        return finish(1)
    print(f"admin gate: every level 2-4 relation {basis} has polygons tonight")
    result["held"] = False
    return finish(0)


if __name__ == "__main__":
    sys.exit(main())
