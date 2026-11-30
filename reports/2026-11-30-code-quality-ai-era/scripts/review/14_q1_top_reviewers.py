#!/usr/bin/env python3
"""Q1 supplement: monthly review workload of merlimat, lhotari and the anonymized rest. Output findings/review-tables/q1b.md"""
import json, sys, os, collections, statistics as st
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
S = sys.argv[1]
rows = {r["number"]: r for r in json.load(open(f"{S}/data/review/prs.json"))}
prs = load_details(S); committers = load_committers(S)
MONTHS = ["2025-12"]+[f"2026-{m:02d}" for m in range(1,12)]
pairs = collections.defaultdict(lambda: collections.defaultdict(set)); appr = collections.defaultdict(lambda: collections.defaultdict(set))
chars = collections.defaultdict(collections.Counter); ncm = collections.defaultdict(collections.Counter)
for n,p in prs.items():
    a = login(p["author"])
    for rv in p["reviews"]["nodes"]:
        l = login(rv["author"])
        if not rv["submittedAt"] or is_bot(rv["author"]) or l == a: continue
        m = rv["submittedAt"][:7]; pairs[m][l].add(n)
        if rv["state"] == "APPROVED": appr[m][l].add(n)
        if substantive(rv["body"]): chars[m][l] += len(rv["body"]); ncm[m][l] += 1
    for t in p["reviewThreads"]["nodes"]:
        for c in t["comments"]["nodes"]:
            l = login(c["author"])
            if is_bot(c["author"]) or l == a or not substantive(c["body"]): continue
            chars[c["createdAt"][:7]][l] += len(c["body"]); ncm[c["createdAt"][:7]][l] += 1
out = open(f"{S}/findings/review-tables/q1b.md","w")
def P(*a): print(*a, file=out)
P("### I. Monthly review workload: merlimat, lhotari, and everyone else (reviews of PRs they did not author)\n")
P("| month | lhotari: PRs reviewed | approvals | LOC of approved PRs (k) | review comments | chars written (k) | merlimat: PRs reviewed | approvals | LOC of approved PRs (k) | review comments | chars written (k) | all other reviewers (n): PRs reviewed | approvals | review comments | chars written (k) | rank of lhotari / merlimat by PRs reviewed |"); P("|"+"---|"*16)
def loc(ns): return sum(rows[n]["additions"]+rows[n]["deletions"] for n in ns if rows[n]["additions"]+rows[n]["deletions"] < 20000)/1000
tot = collections.Counter()
for m in MONTHS:
    rk = [k for k,_ in sorted(pairs[m].items(), key=lambda kv: -len(kv[1]))]
    cells = []
    for x in ("lhotari","merlimat"):
        cells += [len(pairs[m][x]), len(appr[m][x]), f"{loc(appr[m][x]):.0f}", ncm[m][x], f"{chars[m][x]/1000:.0f}"]
        tot[x] += len(pairs[m][x])
    others = [k for k in pairs[m] if k not in ("lhotari","merlimat")]
    cells += [f"({len(others)}) {sum(len(pairs[m][k]) for k in others)}", sum(len(appr[m][k]) for k in others), sum(ncm[m][k] for k in ncm[m] if k not in ('lhotari','merlimat')), f"{sum(chars[m][k] for k in chars[m] if k not in ('lhotari','merlimat'))/1000:.0f}"]
    cells.append(f"{rk.index('lhotari')+1 if 'lhotari' in rk else '-'} / {rk.index('merlimat')+1 if 'merlimat' in rk else '-'}")
    P(f"| {m} | "+" | ".join(str(c) for c in cells)+" |")
P()
P("### J. Approver shares and large PRs\n")
# approvals of non-committer merged PRs: who approved
M = [r for r in rows.values() if r["state"]=="MERGED" and r["base"]=="master" and "2025-12-01" <= r["mergedAt"] < "2026-12-01"]
for label, g in [("non-committer-authored", [r for r in M if r["cls"] in ("regular","occasional","first-time")]), ("other-committer-authored", [r for r in M if r["cls"]=="committer" and r["author"] not in ("merlimat","lhotari")])]:
    n=len(g); c=collections.Counter()
    for r in g:
        for a in r["approvers"]: c[a]+=1
    top=c.most_common()
    P(f"- Approvers of {n} merged {label} PRs: lhotari approved {c['lhotari']} ({100*c['lhotari']/n:.0f}%), merlimat {c['merlimat']} ({100*c['merlimat']/n:.0f}%); approved by neither of the two: {sum(1 for r in g if not ({'lhotari','merlimat'} & set(r['approvers'])))} ({100*sum(1 for r in g if not ({'lhotari','merlimat'} & set(r['approvers'])))/n:.0f}%); distinct approvers {len(c)}; ranked approval counts {[v for _,v in top[:8]]}; approved by ≥1 non-committer only: {sum(1 for r in g if r['approvers'] and not r['approvers_committer'])}.")
P()
g=[r for r in M if r["author"] in ("merlimat","lhotari")]
P(f"- Top-2-authored merged PRs ({len(g)}): approved by a committer other than the two: {sum(1 for r in g if set(r['approvers_committer']) - {'merlimat','lhotari'})} ({100*sum(1 for r in g if set(r['approvers_committer']) - {'merlimat','lhotari'})/len(g):.0f}%); approvals only from non-committers: {sum(1 for r in g if r['approvers'] and not r['approvers_committer'])}.")
big=[r for r in g if r["additions"]+r["deletions"]>=1000]
P(f"- Top-2-authored merged PRs with ≥1000 changed LOC: {len(big)}; exactly one approver: {sum(1 for r in big if len(r['approvers'])==1)}; zero substantive human comments: {sum(1 for r in big if r['subst']==0)}; median minutes to first approval: {st.median([r['min_first_appr'] for r in big if r['min_first_appr'] is not None]):.0f}; Copilot-reviewed: {sum(1 for r in big if r['bot_reviews'])}.")
ob=[r for r in M if r["author"] not in ("merlimat","lhotari") and r["cls"]!="bot" and r["additions"]+r["deletions"]>=1000]
P(f"- Other authors' merged PRs with ≥1000 changed LOC: {len(ob)}; exactly one approver: {sum(1 for r in ob if len(r['approvers'])==1)}; zero substantive human comments: {sum(1 for r in ob if r['subst']==0)}; median minutes to first approval: {st.median([r['min_first_appr'] for r in ob if r['min_first_appr'] is not None]):.0f}.")
out.close(); print(open(f"{S}/findings/review-tables/q1b.md").read())
