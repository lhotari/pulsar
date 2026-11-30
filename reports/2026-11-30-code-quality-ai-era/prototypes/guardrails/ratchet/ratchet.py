#!/usr/bin/env python3
"""Ratchet for ast-grep rules: 'no new violations; the baseline may only shrink'.

  ratchet.py record <repo> <rules-dir> <baseline.tsv>   # write baseline (rule<TAB>file<TAB>count)
  ratchet.py check  <repo> <rules-dir> <baseline.tsv>   # exit 1 if any (rule,file) count grew or a
                                                        # new (rule,file) appeared; exit 2 if the
                                                        # baseline is stale (count shrank) so the
                                                        # author must re-record -> it can never regrow.
Counts are per (rule, file), not per line, so unrelated edits that move lines do not break the build.
The diagnostic printed on failure is the rule's own `message:` - the guidance lives in the lint.
"""
import collections, json, subprocess, sys, pathlib

def scan(repo, rules):
    counts = collections.Counter(); msgs = {}; samples = collections.defaultdict(list)
    for rule in sorted(pathlib.Path(rules).glob("*.yml")):
        out = subprocess.run(["ast-grep", "scan", "--rule", str(rule), "--json=stream", "."],
                             cwd=repo, capture_output=True, text=True).stdout
        for line in out.splitlines():
            d = json.loads(line); f = d["file"]
            if "/build/" in f or "/generated" in f or "/src/main/java/" not in f:
                continue  # main sources only in this prototype
            counts[(d["ruleId"], f)] += 1
            msgs[d["ruleId"]] = d.get("message", "")
            samples[(d["ruleId"], f)].append(d["range"]["start"]["line"] + 1)
    return counts, msgs, samples

mode, repo, rules, baseline = sys.argv[1:5]
counts, msgs, samples = scan(repo, rules)
if mode == "record":
    with open(baseline, "w") as fh:
        for (r, f), n in sorted(counts.items()):
            fh.write(f"{r}\t{f}\t{n}\n")
    print(f"recorded {sum(counts.values())} violations in {len(counts)} (rule,file) pairs")
    sys.exit(0)
base = {}
for line in open(baseline):
    r, f, n = line.rstrip("\n").split("\t"); base[(r, f)] = int(n)
grew = [(k, n, base.get(k, 0)) for k, n in counts.items() if n > base.get(k, 0)]
shrank = [(k, counts.get(k, 0), n) for k, n in base.items() if counts.get(k, 0) < n]
for (r, f), n, b in grew:
    print(f"::error file={f},line={samples[(r, f)][-1]}::[{r}] {n} > baseline {b}. {msgs[r]}")
if grew:
    sys.exit(1)
if shrank:
    print(f"{len(shrank)} baseline entries shrank - re-run `ratchet.py record` and commit the smaller baseline.")
    sys.exit(2)
print("ratchet OK")
