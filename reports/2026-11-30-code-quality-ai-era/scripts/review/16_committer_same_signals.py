#!/usr/bin/env python3
"""Apply the strict compile-failure / checkstyle / test-not-pinning reviewer-comment patterns to ALL author groups
(same rigor for committers). Prints counts per group and snippets for committer-authored PRs.
Output findings/review-tables/same-signals.md, data/review/digests/committer-signals.txt"""
import json, sys, os, re, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
S = sys.argv[1]
rows = {r["number"]: r for r in json.load(open(f"{S}/data/review/prs.json"))}
prs = load_details(S)
PAT = {
 "compile": re.compile(r"(does(n't| not)|do(n't| not)|won't|will not|no longer|fails? to) compile|compil(e|ation) (fails|failed|error|is broken|breaks)|cannot find symbol|breaks? [\w-]+ compilation", re.I),
 "checkstyle": re.compile(r"checkstyle[^.\n]{0,60}(fail|error|violat|red\b)|(fail|violat|break)\w*[^.\n]{0,40}checkstyle|import ?order|license[- ]header (check|is missing|missing)|spotless\w*[^.\n]{0,20}fail|exceeds the 120", re.I),
 "test_not_pinning": re.compile(r"pass(es|ed)? (even |also |too )?(without|with the (fix|change|production (fix|change)) reverted|on (the )?(unpatched|master|pre-PR))[^.\n]{0,30}(fix|change|code|production|$)|(does(n't| not)|do(n't| not)) (currently )?pin (the|this)|(does(n't| not)|never|cannot) (reach|exercise) the", re.I),
}
def grp(r):
    if r["author"] in ("merlimat","lhotari"): return r["author"]
    return {"committer":"other committers","bot":"bot"}.get(r["cls"], "non-committers")
hit = {k: collections.defaultdict(set) for k in PAT}; tot = collections.Counter(); snips = []
for n,p in prs.items():
    r = rows[n]
    if r["createdAt"] < "2025-11-30" or r["cls"]=="bot": continue
    g = grp(r); tot[g]+=1; a = r["author"]
    texts = [(login(c["author"]), c["body"], is_bot(c["author"])) for t in p["reviewThreads"]["nodes"] for c in t["comments"]["nodes"]]
    texts += [(login(c["author"]), c["body"], is_bot(c["author"])) for c in p["comments"]["nodes"]] + [(login(rv["author"]), rv["body"], is_bot(rv["author"])) for rv in p["reviews"]["nodes"]]
    for k,rx in PAT.items():
        for l,b,bot in texts:
            if bot or l==a or not b: continue
            m = rx.search(b)
            if m:
                hit[k][g].add(n)
                if g != "non-committers": snips.append(f"#{n} [{g}] {k}: …{' '.join(b[max(0,m.start()-100):m.end()+100].split())}…")
                break
out = open(f"{S}/findings/review-tables/same-signals.md","w")
G = ["merlimat","lhotari","other committers","non-committers"]
print("### Same strict reviewer-comment patterns applied to every author group (PRs created in window; regex only, not manually validated except where noted)\n", file=out)
print("| pattern (a human reviewer other than the author says…) | "+" | ".join(f"{g} (n={tot[g]})" for g in G)+" |", file=out); print("|---|"+"---|"*len(G), file=out)
for k in PAT: print(f"| {k} | "+" | ".join(f"{len(hit[k][g])} ({100*len(hit[k][g])/tot[g]:.1f}%)" for g in G)+" |", file=out)
out.close()
open(f"{S}/data/review/digests/committer-signals.txt","w").write("\n".join(snips))
print(open(f"{S}/findings/review-tables/same-signals.md").read()); print(len(snips))
