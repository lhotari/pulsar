#!/usr/bin/env python3
"""Print an ITF trace (quint run --mbt --out-itf=...) as one line per step: the action taken and what changed.

Usage: python3 -I itf_trace.py trace.itf.json
"""
import json
import sys


def plain(v):
    """Decode ITF's JSON encoding (https://apalache-mc.org/docs/adr/015adr-trace.html) into compact text."""
    if isinstance(v, dict):
        if "#bigint" in v:
            return v["#bigint"]
        if "#set" in v:
            return "{" + ", ".join(plain(x) for x in v["#set"]) + "}"
        if "#map" in v:
            return "{" + ", ".join(f"{plain(k)}: {plain(x)}" for k, x in v["#map"]) + "}"
        if "#tup" in v:
            return "(" + ", ".join(plain(x) for x in v["#tup"]) + ")"
        if set(v) == {"tag", "value"}:  # a variant of a sum type
            arg = plain(v["value"])
            return v["tag"] if arg in ("()", "{}") else f'{v["tag"]}({arg})'
        return "{" + ", ".join(f"{k}: {plain(x)}" for k, x in v.items()) + "}"
    if isinstance(v, list):
        return "[" + ", ".join(plain(x) for x in v) + "]"
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)


def main(path):
    trace = json.load(open(path))
    prev = {}
    for i, state in enumerate(trace["states"]):
        action = state.get("mbt::actionTaken", "?")
        picks = state.get("mbt::nondetPicks", {})
        picked = {k: plain(v["value"]) for k, v in picks.items()
                  if isinstance(v, dict) and v.get("tag") == "Some"}
        fields = {}
        for var in trace["vars"]:
            if var.startswith("mbt::"):
                continue
            value = state[var]
            if isinstance(value, dict) and "#bigint" not in value and "tag" not in value:
                fields.update(value)  # a record-typed state variable: show its fields
            else:
                fields[var.split("::")[-1]] = value
        changed = [f"{k}={plain(v)}" for k, v in fields.items() if prev.get(k) != v]
        pick_text = f" {picked}" if picked else ""
        print(f"{i:2d} {action}{pick_text}: " + ("; ".join(changed) if i else "(initial state)"))
        prev = fields


if __name__ == "__main__":
    main(sys.argv[1])
