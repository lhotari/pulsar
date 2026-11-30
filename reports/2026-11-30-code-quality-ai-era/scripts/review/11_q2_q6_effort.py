#!/usr/bin/env python3
"""Q2/Q6: maintainer effort on non-committer PRs, weak-verification set, close reasons, supersede counts,
maintainer commits on contributor branches, tool-assisted review share. Output findings/review-tables/q2-q6.md"""
import json, sys, os, re, collections, statistics as st
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
import manual_labels as ML
S = sys.argv[1]
rows = json.load(open(f"{S}/data/review/prs.json")); byn = {r["number"]: r for r in rows}
sig = json.load(open(f"{S}/data/review/signals.json"))
prs = load_details(S); committers = load_committers(S)
out = open(f"{S}/findings/review-tables/q2-q6.md","w")
def P(*a): print(*a, file=out)
def pct(n,d): return f"{100*n/d:.0f}%" if d else "-"
def med(x):
    x=[v for v in x if v is not None]; return st.median(x) if x else float("nan")
NOW = ts("2026-11-30T00:00:00Z")
def days(r):
    end = r["mergedAt"] or r["closedAt"]
    return ((ts(end) if end else NOW) - ts(r["createdAt"])).total_seconds()/86400
NCc = ("regular","occasional","first-time")
NC = [r for r in rows if r["cls"] in NCc and r["createdAt"] >= "2025-11-30"]
# exclude accidental huge PRs (wrong repo / branch syncs) from effort stats
NCx = [r for r in NC if r["additions"]+r["deletions"] < 50000]
def attr(r): s=sig[str(r["number"])]; return bool(s["attr_commit"] or s["attr_body"])
def row(name, g):
    n=len(g)
    if not n: return
    loc=[r["additions"]+r["deletions"] for r in g]
    mc=[sig[str(r["number"])]["maint_comments"] for r in g]; ch=[sig[str(r["number"])]["maint_chars"] for r in g]
    P(f"| {name} | {n} | {len({r['author'] for r in g})} | {pct(sum(1 for r in g if r['state']=='MERGED'),n)} | {pct(sum(1 for r in g if r['state']=='CLOSED'),n)} | {pct(sum(1 for r in g if r['state']=='OPEN'),n)} | {med(loc):.0f} | {med(mc):.0f} | {sum(mc)/n:.1f} | {sum(ch)/n:.0f} | {100*sum(ch)/max(sum(loc),1):.0f} | {sum(r['rounds'] for r in g)/n:.2f} | {pct(sum(1 for r in g if r['rounds']>=3),n)} | {med([days(r) for r in g]):.1f} | {sum(mc)} |")
HDR = "| group | PRs | distinct authors | merged | closed unmerged | open | med LOC | med maintainer comments | mean maintainer comments | mean maintainer chars written | maintainer chars per 100 changed LOC | mean rounds | ≥3 rounds | med days open→end (or age) | total maintainer comments |\n|"+"---|"*15
P(f"### Q2-A. Maintainer effort on non-committer PRs created 2025-11-30..2026-11-30 (excl. {len(NC)-len(NCx)} accidental ≥50k-LOC PRs)\n"); P(HDR)
row("all non-committer", NCx)
for c in NCc: row(c, [r for r in NCx if r["cls"]==c])
row("explicit AI attribution", [r for r in NCx if attr(r)])
row("no explicit AI attribution", [r for r in NCx if not attr(r)])
W = [r for r in NCx if r["number"] in ML.WEAK_VERIFICATION]
row("weak-verification evidence (manual set)", W)
row("no weak-verification evidence", [r for r in NCx if r["number"] not in ML.WEAK_VERIFICATION])
row("… of which policy cited by maintainer", [r for r in NCx if r["number"] in ML.POLICY_CITED])
CM = [r for r in rows if r["cls"]=="committer" and r["createdAt"] >= "2025-11-30" and r["additions"]+r["deletions"] < 50000]
row("(comparison) committer PRs excl. merlimat/lhotari", [r for r in CM if r["author"] not in ("merlimat","lhotari")])
row("(comparison) merlimat+lhotari PRs", [r for r in CM if r["author"] in ("merlimat","lhotari")])
P()
P("Weak-verification signal counts (manual, PR numbers):\n")
for k in ["SELF_UNVERIFIED","COMPILE_FAIL","CHECKSTYLE_FAIL","TEST_NOT_PINNING","POLICY_CITED","AGENT_ARTIFACT","WEAK_VERIFICATION"]:
    s=getattr(ML,k); g=[byn[n] for n in s]
    P(f"- {k}: {len(s)} PRs by {len({r['author'] for r in g})} distinct authors; classes {dict(collections.Counter(r['cls'] for r in g))}; states {dict(collections.Counter(r['state'] for r in g))}; with explicit AI attribution {sum(1 for r in g if attr(r))}; PRs: {', '.join('#'+str(n) for n in sorted(s))}")
wa = collections.Counter(r["author"] for r in W)
P(f"\nAuthor concentration of the weak-verification set: {len(W)} PRs from {len(wa)} authors; PRs per author sorted: {sorted(wa.values(), reverse=True)}. Share of all {len(NCx)} non-committer PRs: {pct(len(W),len(NCx))}; share of maintainer comments on non-committer PRs: {pct(sum(sig[str(r['number'])]['maint_comments'] for r in W), sum(sig[str(r['number'])]['maint_comments'] for r in NCx))}; share of maintainer characters: {pct(sum(sig[str(r['number'])]['maint_chars'] for r in W), sum(sig[str(r['number'])]['maint_chars'] for r in NCx))}.")
allp = [r for r in NCx if r["author"] in wa]
P(f"All PRs in window by those {len(wa)} authors: {len(allp)} ({dict(collections.Counter(r['state'] for r in allp))}).\n")
P("Top-10 non-committer PRs by maintainer characters written:\n")
P("| PR | class | state | LOC | maintainer comments | maintainer chars | rounds | days | weak-verification set |"); P("|---|---|---|---|---|---|---|---|---|")
for r in sorted(NCx, key=lambda r: -sig[str(r["number"])]["maint_chars"])[:10]:
    s=sig[str(r["number"])]
    P(f"| #{r['number']} | {r['cls']} | {r['state']} | {r['additions']+r['deletions']} | {s['maint_comments']} | {s['maint_chars']} | {r['rounds']} | {days(r):.0f} | {'yes' if r['number'] in ML.WEAK_VERIFICATION else ''} |")
P()
# ---- maintainer review output by month and target
P("### Q2-B. Where maintainer review output goes, by month of comment (substantive comments by committers on PRs they did not author)\n")
MONTHS = ["2025-12"]+[f"2026-{m:02d}" for m in range(1,12)]
TAG = re.compile(r"\*\*\[(BUG|QUALITY|SUGGESTION|NIT|TEST|INTENT MISMATCH|P[0-3]|SECURITY|PERF\w*|DOCS?)\]|^\[P[0-3]\]|Severity: P[0-3]|AI[- ]assisted review|local Claude Code review|Claude Code review|Reviewed (with|head)|Codex|multi-model review", re.I|re.M)
agg = collections.defaultdict(lambda: collections.Counter())
for n,p in prs.items():
    r = byn[n]; a = r["author"]
    tgt = "top2" if a in ("merlimat","lhotari") else "committer" if r["cls"]=="committer" else "bot" if r["cls"]=="bot" else "nc"
    items = [(c["createdAt"], login(c["author"]), c["body"]) for t in p["reviewThreads"]["nodes"] for c in t["comments"]["nodes"]]
    items += [(c["createdAt"], login(c["author"]), c["body"]) for c in p["comments"]["nodes"]]
    items += [(rv["submittedAt"], login(rv["author"]), rv["body"]) for rv in p["reviews"]["nodes"] if rv["submittedAt"]]
    for d,l,b in items:
        if l == a or l.lower() not in committers or not substantive(b): continue
        m = d[:7]; A = agg[m]
        A["n_"+tgt]+=1; A["ch_"+tgt]+=len(b)
        if TAG.search(b): A["tag"]+=1
        A["n"]+=1; A["ch"]+=len(b)
        if n in ML.WEAK_VERIFICATION: A["n_weak"]+=1; A["ch_weak"]+=len(b)
        if l in ("merlimat","lhotari"): A["n_by_top2"]+=1; A["ch_by_top2"]+=len(b)
P("| month | committer comments | chars (k) | on non-committer PRs | chars on non-committer PRs (k) | share of chars on non-committer PRs | share of chars on weak-verification set | chars on merlimat/lhotari PRs (k) | chars on other committers' PRs (k) | comments with structured/tool-assisted markers | share of chars written by merlimat+lhotari |"); P("|"+"---|"*11)
for m in MONTHS:
    A=agg[m]
    P(f"| {m} | {A['n']} | {A['ch']/1000:.0f} | {A['n_nc']} | {A['ch_nc']/1000:.0f} | {pct(A['ch_nc'],A['ch'])} | {pct(A['ch_weak'],A['ch'])} | {A['ch_top2']/1000:.0f} | {A['ch_committer']/1000:.0f} | {pct(A['tag'],A['n'])} | {pct(A['ch_by_top2'],A['ch'])} |")
P()
# ---- close reasons
closed = [r for r in NC if r["state"]=="CLOSED"]
lab = {}
for k,s in ML.CLOSE.items():
    for n in s: lab[n]=k
P(f"### Q6-A. Why non-committer PRs were closed without merge (created in window; n={len(closed)}; manual classification of closing comments)\n")
P("| reason | PRs | closed by committer | closed by author | median days open | total maintainer comments | PR numbers |"); P("|---|---|---|---|---|---|---|")
un = [r for r in closed if r["number"] not in lab]
for k in list(ML.CLOSE)+["closed by author, no stated reason"]:
    g = [r for r in closed if lab.get(r["number"])==k] if k in ML.CLOSE else un
    P(f"| {k} | {len(g)} | {sum(1 for r in g if (r['closedBy'] or '').lower() in committers)} | {sum(1 for r in g if r['closedBy']==r['author'])} | {med([days(r) for r in g]):.0f} | {sum(sig[str(r['number'])]['maint_comments'] for r in g)} | {', '.join('#'+str(r['number']) for r in g)} |")
P(f"\nUnlabeled closed by committer (should be 0): {[r['number'] for r in un if r['closedBy']!=r['author']]}\n")
# ---- maintainer commits on contributor branches
mc = [r for r in NCx if r["other_committer_commits"]>0]
mm = [r for r in mc if r["state"]=="MERGED"]
P("### Q6-B. Committers pushing commits to non-committer PR branches\n")
P(f"Non-committer PRs with ≥1 non-merge commit authored by a committer other than the PR author: {len(mc)} ({len(mm)} merged, {sum(1 for r in mc if r['state']=='CLOSED')} closed, {sum(1 for r in mc if r['state']=='OPEN')} open) = {pct(len(mm), sum(1 for r in NCx if r['state']=='MERGED'))} of merged non-committer PRs. Note: GitHub 'suggestion' commits applied by the author are authored by the PR author, not counted here; co-authored suggestion commits may be.")
P(f"PRs: {', '.join('#'+str(r['number']) for r in mc)}\n")
P("| group (merged non-committer PRs) | n | med LOC | mean maintainer comments | mean rounds | med days to merge |"); P("|---|---|---|---|---|---|")
for name,g in [("with committer commits", mm), ("without", [r for r in NCx if r["state"]=="MERGED" and not r["other_committer_commits"]]), ("without, rounds ≥2", [r for r in NCx if r["state"]=="MERGED" and not r["other_committer_commits"] and r["rounds"]>=2])]:
    P(f"| {name} | {len(g)} | {med([r['additions']+r['deletions'] for r in g]):.0f} | {sum(sig[str(r['number'])]['maint_comments'] for r in g)/len(g):.1f} | {sum(r['rounds'] for r in g)/len(g):.2f} | {med([days(r) for r in g]):.1f} |")
P()
# ---- supersede: time comparison
sup = [byn[n] for n in ML.CLOSE["superseded by a committer's own PR / direct push"]]
P("### Q6-C. Contributor PRs superseded by a committer's own fix\n")
P(f"{len(sup)} of {len(closed)} closed non-committer PRs ({pct(len(sup),len(closed))}; {pct(len(sup),len(NC))} of all {len(NC)} non-committer PRs created in window). Median days the contributor PR was open: {med([days(r) for r in sup]):.0f}; total maintainer comments spent on them before superseding: {sum(sig[str(r['number'])]['maint_comments'] for r in sup)}; median LOC {med([r['additions']+r['deletions'] for r in sup]):.0f}. In weak-verification set: {sum(1 for r in sup if r['number'] in ML.WEAK_VERIFICATION)}.")
out.close(); print(open(f"{S}/findings/review-tables/q2-q6.md").read())
