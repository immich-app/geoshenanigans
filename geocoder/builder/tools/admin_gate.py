#!/usr/bin/env python3
"""The nightly's publish gate of the admin boundary carry-over (src/admin_carry.h).

Usage:
  admin_gate.py TODAY_CARRIED_JSON [--published PUBLISHED_CARRIED_JSON] [--published-date DATE]
      [--accept IDS] [--result FILE]

TODAY_CARRIED_JSON is tonight's carried.json, PUBLISHED_CARRIED_JSON the one of the last published build (the build
latest.json names, DATE). A level 2 to 4 relation in the published build's `boundaries` that is not in tonight's
(neither built nor carried tonight: deleted, retagged, or broken with nothing to carry it from) is lost, unless --accept
lists its id (relation ids, separated by commas or white space). Any lost relation holds the publish: the nightly
uploads the dated build but leaves latest.json, and fails at its end.

Prints what tonight carried and any relation lost, a line each. --result writes the outcome as JSON for the o11y
report: {"held", "lost", "accepted", "carried", "published"}.

Exit status: 0 to publish, 1 to hold (a relation lost), 2 for a carried.json that can't be read or an --accept that
isn't ids (which holds too). Without a published carried.json (the build before the carry-over, or none published)
there is nothing to compare: the gate passes and says so.
"""
import argparse
import json
import re
import sys


def read_carried(path):
    """The carried.json at path, checked for the fields the gate reads."""
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict) or not isinstance(data.get("boundaries"), list) or \
            not isinstance(data.get("carried"), list):
        raise ValueError(f"{path} holds no carried.json (no boundaries and carried lists)")
    for b in data["boundaries"]:
        if not isinstance(b, dict) or not isinstance(b.get("id"), int):
            raise ValueError(f"{path} has a boundary without an id: {b!r}")
    return data


def parse_ids(text):
    """The relation ids of --accept: integers separated by commas or white space; none for an empty text."""
    words = [w for w in re.split(r"[\s,]+", text or "") if w]
    bad = [w for w in words if not re.fullmatch(r"r?[0-9]+", w)]
    if bad:
        raise ValueError(f"--accept takes relation ids, not {' '.join(bad)}")
    return {int(w.lstrip("r")) for w in words}


def describe(b):
    country = f", {b['country']}" if b.get("country") else ""
    return f"relation {b['id']} {json.dumps(b.get('name', ''), ensure_ascii=False)} (level {b.get('level', '?')}" \
           f"{country}): https://www.openstreetmap.org/relation/{b['id']}"


def gate(today, published, accept):
    """(lost, accepted): the published build's level 2 to 4 relations tonight has no polygons for, as its entries,
    those --accept doesn't list and those it does."""
    tonight = {b["id"] for b in today["boundaries"]}
    missing = [b for b in published["boundaries"] if b["id"] not in tonight] if published else []
    return [b for b in missing if b["id"] not in accept], [b for b in missing if b["id"] in accept]


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("today")
    p.add_argument("--published")
    p.add_argument("--published-date", default="")
    p.add_argument("--accept", default="")
    p.add_argument("--result")
    opts = p.parse_args(argv)
    result = {"held": True, "lost": [], "accepted": [], "carried": 0, "published": opts.published_date or None}

    def finish(status):
        if opts.result:
            with open(opts.result, "w", encoding="utf-8") as f:
                json.dump(result, f, ensure_ascii=False)
        return status

    try:
        accept = parse_ids(opts.accept)
        today = read_carried(opts.today)
        published = read_carried(opts.published) if opts.published else None
    except (OSError, ValueError) as e:
        print(f"admin gate: {e}")
        return finish(2)
    result["carried"] = len(today["carried"])
    print(f"admin gate: tonight's build carried {len(today['carried'])} boundaries (carry {today.get('carry', '?')}: "
          f"{today.get('status', '')}), {len(today['boundaries'])} level 2-4 relations with polygons")
    for c in today["carried"]:
        print(f"  carried {c.get('type', 'relation')} {c.get('id')} {json.dumps(c.get('name', ''), ensure_ascii=False)} "
              f"(level {c.get('level')}) for {c.get('days')} days since {c.get('carried_since')}")
    if published is None:
        print("admin gate: no carried.json of the last published build to compare with: passing")
        result["held"] = False
        return finish(0)
    lost, accepted = gate(today, published, accept)
    result["lost"], result["accepted"] = lost, accepted
    for b in accepted:
        print(f"admin gate: accepted loss of {describe(b)}")
    for b in lost:
        print(f"admin gate: LOST {describe(b)}")
    date = f" ({opts.published_date})" if opts.published_date else ""
    if lost:
        print(f"admin gate: {len(lost)} level 2-4 relations of the last published build{date} have no polygons "
              "tonight: holding the publish (accept a loss with the accept_lost_relations input)")
        return finish(1)
    print(f"admin gate: every level 2-4 relation of the last published build{date} has polygons tonight")
    result["held"] = False
    return finish(0)


if __name__ == "__main__":
    sys.exit(main())
