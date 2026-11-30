#!/usr/bin/env python3
"""Q3 bursts and Q4 outcomes/backlog. Output findings/review-tables/q3-q4.md"""
import json, sys, os, re, collections, statistics as st
from datetime import timedelta
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
import manual_labels as ML
S = sys.argv[1]
rows = json.load(open(f"{S}/data/review/prs.json")); byn = {r["number"]: r for r in rows}
sig = json.load(open(f"{S}/data/review/signals.json")); prs = load_details(S)
out = open(f"{S}/findings/review-tables/q3-q4.md","w")
def P(*a): print(*a, file=out)
def pct(n,d): return f"{100*n/d:.0f}%" if d else "-"
def med(x):
    x=[v for v in x if v is not None]; return st.median(x) if x else float("nan")
NOW = ts("2026-11-30T00:00:00Z")
W = [r for r in rows if r["createdAt"] >= "2025-11-30" and r["cls"] != "bot"]
by_author = collections.defaultdict(list)
for r in W: by_author[r["author"]].append(r)
# ---- follow-up fix / revert references
REF = re.compile(r"(introduced (in|by|with)|regression (from|in|of|introduced (in|by)|caused by)|caused by|broken (by|in|since)|broke(n)? (in|by)|after|since|follow[- ]up (to|of|for|on)|missed (in|by)|incomplete fix (in|of))\s+(PR\s+)?(apache/pulsar)?#(\d{5})", re.I)
REG = re.compile(r"(introduced (in|by|with)|regression (from|in|of|introduced (in|by)|caused by)|caused by|broken (by|in|since)|broke(n)? (in|by))\s+(PR\s+)?(apache/pulsar)?#(\d{5})", re.I)
fixed_by = collections.defaultdict(set); regress_by = collections.defaultdict(set)
for n,p in prs.items():
    if not p["mergedAt"] or not p["title"].lower().startswith("[fix]"): continue
    for m in REF.finditer(p["body"] or ""):
        a = int(m.group(m.lastindex))
        if a in byn and a != n and byn[a]["mergedAt"] and byn[a]["mergedAt"] < p["mergedAt"]: fixed_by[a].add(n)
    for m in REG.finditer(p["body"] or ""):
        a = int(m.group(m.lastindex))
        if a in byn and a != n and byn[a]["mergedAt"] and byn[a]["mergedAt"] < p["mergedAt"]: regress_by[a].add(n)
reverted = set()
for l in open(f"{S}/data/review/git-reverts.txt"):
    subj = l.strip().split("|",3)[3]
    if subj.lower().startswith("revert") or "revert \"" in subj.lower():
        for m in re.finditer(r"#(\d{5})", subj):
            reverted.add(int(m.group(1)))
json.dump({"fixed_by": {k: sorted(v) for k,v in fixed_by.items()}, "regress_by": {k: sorted(v) for k,v in regress_by.items()}, "revert_subject_refs": sorted(reverted)}, open(f"{S}/data/review/followups.json","w"))
def burst_windows(lst, k):
    lst = sorted(lst, key=lambda r: r["createdAt"]); t = [ts(r["createdAt"]) for r in lst]
    inb = set(); mx = 0; j = 0
    for i in range(len(lst)):
        while t[i] - t[j] > timedelta(days=7): j += 1
        c = i - j + 1; mx = max(mx, c)
        if c >= k:
            for x in range(j, i+1): inb.add(lst[x]["number"])
    return mx, inb
def grp(r): return r["author"] if r["author"] in ("merlimat","lhotari") else ("committer" if r["cls"]=="committer" else "non-committer")
P("### Q3-A. Burst authors: max PRs opened in any rolling 7-day window (PRs created 2025-11-30..2026-11-30, non-bot)\n")
dist = collections.Counter()
info = []
for a, lst in by_author.items():
    g = grp(lst[0]) if a in ("merlimat","lhotari") else ("committer" if any(r["cls"]=="committer" for r in lst) else "non-committer")
    mx, _ = burst_windows(lst, 10**9)
    b = "≥30" if mx>=30 else "20-29" if mx>=20 else "10-19" if mx>=10 else "5-9" if mx>=5 else "2-4" if mx>=2 else "1"
    dist[(("committer" if g!="non-committer" else g), b)] += 1
    info.append((a, g, mx, lst))
P("| max PRs in 7 days | committer authors | non-committer authors |"); P("|---|---|---|")
for b in ["1","2-4","5-9","10-19","20-29","≥30"]: P(f"| {b} | {dist[('committer',b)]} | {dist[('non-committer',b)]} |")
P()
def outcome_row(label, g):
    n=len(g)
    if not n: return
    m=[r for r in g if r["state"]=="MERGED"]
    P(f"| {label} | {n} | {pct(len(m),n)} | {pct(sum(1 for r in g if r['state']=='CLOSED'),n)} | {pct(sum(1 for r in g if r['state']=='OPEN'),n)} | {med([r['additions']+r['deletions'] for r in g]):.0f} | {med([r['min_merge']/60 for r in m]):.1f} | {pct(sum(1 for r in m if r['subst']==0),len(m))} | {sum(r['subst'] for r in m)/max(len(m),1):.2f} | {pct(sum(1 for r in m if len(r['approvers'])==1),len(m))} | {sum(1 for r in m if r['number'] in fixed_by)} ({pct(sum(1 for r in m if r['number'] in fixed_by),len(m))}) | {sum(1 for r in m if r['number'] in regress_by)} ({pct(sum(1 for r in m if r['number'] in regress_by),len(m))}) | {sum(1 for r in m if r['number'] in reverted)} | {sum(1 for r in g if r['number'] in ML.WEAK_VERIFICATION)} |")
HDR = "| group | PRs | merged | closed | open | med LOC | med h→merge | merged with 0 substantive human comments | mean subst. comments (merged) | merged with exactly 1 approver | merged PRs later referenced by a [fix] PR as follow-up/cause | …of which explicitly as regression/introduced-by | named in a Revert commit subject | in weak-verification set |\n|"+"---|"*14
P("### Q3-B. What happened to PRs opened inside ≥10-in-7-days bursts vs. outside\n"); P(HDR)
allb = {}
for a,g,mx,lst in info:
    if mx >= 10:
        _, inb = burst_windows(lst, 10); allb[a] = inb
def inb(r): return r["author"] in allb and r["number"] in allb[r["author"]]
for name in ["merlimat","lhotari"]:
    lst = by_author[name]
    outcome_row(f"{name}: in burst (≥10/7d)", [r for r in lst if inb(r)]); outcome_row(f"{name}: outside burst", [r for r in lst if not inb(r)])
oc = [r for r in W if r["cls"]=="committer" and r["author"] not in ("merlimat","lhotari")]
outcome_row(f"other committers: in burst ({len({r['author'] for r in oc if inb(r)})} authors)", [r for r in oc if inb(r)]); outcome_row("other committers: outside burst", [r for r in oc if not inb(r)])
nc = [r for r in W if r["cls"] in ("regular","occasional","first-time")]
outcome_row(f"non-committers: in burst ≥10/7d ({len({r['author'] for r in nc if inb(r)})} authors)", [r for r in nc if inb(r)]); outcome_row("non-committers: outside ≥10 burst", [r for r in nc if not inb(r)])
b5 = {}
for a,g,mx,lst in info:
    if g=="non-committer" and mx >= 5:
        _, s5 = burst_windows(lst, 5); b5[a]=s5
in5 = lambda r: r["author"] in b5 and r["number"] in b5[r["author"]]
outcome_row(f"non-committers: in burst ≥5/7d ({len(b5)} authors)", [r for r in nc if in5(r)]); outcome_row("non-committers: outside ≥5 burst", [r for r in nc if not in5(r)])
ft5 = [r for r in nc if in5(r) and r["cls"] in ("first-time","occasional")]
outcome_row(f"…of which first-time/occasional at PR time ({len({r['author'] for r in ft5})} authors)", ft5)
P()
P("Per burst author (non-committers with ≥5 PRs in 7 days), anonymized, sorted by max burst size:\n")
P("| author | class at first PR | PRs in window | max in 7 days | merged | closed | open | in weak-verification set | explicit AI attribution | first PR ever in apache/pulsar within window |"); P("|---|---|---|---|---|---|---|---|---|---|")
hist = json.load(open(f"{S}/data/review/author-history.json"))
k=0
for a,g,mx,lst in sorted(info, key=lambda x:-x[2]):
    if g!="non-committer" or mx<5: continue
    k+=1; first = sorted(lst, key=lambda r:r["createdAt"])[0]
    fp = (hist.get(a,{}).get("first_pr") or {}).get("createdAt","")
    P(f"| NC-{k} | {first['cls']} | {len(lst)} | {mx} | {sum(1 for r in lst if r['state']=='MERGED')} | {sum(1 for r in lst if r['state']=='CLOSED')} | {sum(1 for r in lst if r['state']=='OPEN')} | {sum(1 for r in lst if r['number'] in ML.WEAK_VERIFICATION)} | {pct(sum(1 for r in lst if sig[str(r['number'])]['attr_commit'] or sig[str(r['number'])]['attr_body']),len(lst))} | {'yes' if fp>='2025-11-30' else 'no'} |")
P()
P("Top-2 committers: weekly PR creation (ISO weeks with ≥10 PRs):\n")
for name in ["merlimat","lhotari"]:
    wk = collections.Counter(ts(r["createdAt"]).strftime("%G-W%V") for r in by_author[name])
    P(f"- {name}: {len(by_author[name])} PRs; weeks with ≥10 PRs: {sum(1 for v in wk.values() if v>=10)}; ≥30: {sum(1 for v in wk.values() if v>=30)}; max week {max(wk.values())}; max rolling 7 days {burst_windows(by_author[name],10**9)[0]}; max in one calendar day {max(collections.Counter(r['createdAt'][:10] for r in by_author[name]).values())}")
P()
# ---- Q4 outcomes
MONTHS = ["2025-12"]+[f"2026-{m:02d}" for m in range(1,12)]
P("### Q4-A. Outcomes of non-committer PRs by creation month (all base branches)\n")
P("| created | PRs | merged | merged ≤7d | merged ≤30d | closed unmerged | still open | ever labelled stale | med days to merge | med h to first human response | no human response at all |"); P("|"+"---|"*11)
def stale(r): return any(l.lower() in ("stale","lifecycle/stale") for l in r["labels"])
for m in MONTHS+["all"]:
    g=[r for r in nc if m=="all" or r["createdAt"][:7]==m]; n=len(g)
    mg=[r for r in g if r["state"]=="MERGED"]
    P(f"| {m} | {n} | {pct(len(mg),n)} | {pct(sum(1 for r in mg if r['min_merge']<=7*1440),n)} | {pct(sum(1 for r in mg if r['min_merge']<=30*1440),n)} | {pct(sum(1 for r in g if r['state']=='CLOSED'),n)} | {pct(sum(1 for r in g if r['state']=='OPEN'),n)} | {pct(sum(1 for r in g if stale(r)),n)} | {med([r['min_merge']/1440 for r in mg]):.1f} | {med([r['min_first_resp']/60 for r in g if r['min_first_resp'] is not None]):.1f} | {pct(sum(1 for r in g if r['min_first_resp'] is None),n)} |")
P()
P("Same for committer-authored PRs excluding merlimat/lhotari:\n")
P("| created | PRs | merged | merged ≤7d | closed unmerged | still open | med days to merge |"); P("|"+"---|"*7)
for m in MONTHS+["all"]:
    g=[r for r in oc if m=="all" or r["createdAt"][:7]==m]; n=len(g); mg=[r for r in g if r["state"]=="MERGED"]
    P(f"| {m} | {n} | {pct(len(mg),n)} | {pct(sum(1 for r in mg if r['min_merge']<=7*1440),n)} | {pct(sum(1 for r in g if r['state']=='CLOSED'),n)} | {pct(sum(1 for r in g if r['state']=='OPEN'),n)} | {med([r['min_merge']/1440 for r in mg]):.1f} |")
P()
# ---- backlog reconstruction
P("### Q4-B. Open-PR backlog at month end (reconstructed from created/closed timestamps of every PR in the dataset)\n")
P("| date | open PRs | by non-committers | by committers | open >90 days | open >365 days | median age (days) |"); P("|"+"---|"*7)
ends = ["2025-11-30","2025-12-31","2026-01-31","2026-02-28","2026-03-31","2026-04-30","2026-05-31","2026-06-30","2026-07-31","2026-08-31","2026-09-30","2026-10-13","2026-10-23","2026-10-31","2026-11-30"]
for e in ends:
    t = e+"T23:59:59Z"
    op = [r for r in rows if r["createdAt"] <= t and ((r["mergedAt"] or r["closedAt"] or "9999") > t)]
    ages = [(ts(t)-ts(r["createdAt"])).days for r in op]
    P(f"| {e} | {len(op)} | {sum(1 for r in op if r['cls'] in ('regular','occasional','first-time'))} | {sum(1 for r in op if r['cls']=='committer')} | {sum(1 for a in ages if a>90)} | {sum(1 for a in ages if a>365)} | {med(ages):.0f} |")
P()
op = [r for r in rows if r["state"]=="OPEN"]
P(f"Open PRs at 2026-11-30: {len(op)}. Age distribution:\n")
P("| age | all | non-committer | committer | draft | with ≥1 human review | changes requested and no later approval |"); P("|---|---|---|---|---|---|---|")
for lo,hi,lab in [(0,7,"<7 d"),(7,30,"7-30 d"),(30,90,"30-90 d"),(90,180,"90-180 d"),(180,365,"180-365 d"),(365,10**6,">365 d")]:
    g=[r for r in op if lo <= (NOW-ts(r["createdAt"])).days < hi]
    P(f"| {lab} | {len(g)} | {sum(1 for r in g if r['cls'] in ('regular','occasional','first-time'))} | {sum(1 for r in g if r['cls']=='committer')} | {sum(1 for r in g if r['draft'])} | {sum(1 for r in g if r['n_reviews_h']>0)} | {sum(1 for r in g if r['changes_requested']>0 and not r['approvers'])} |")
P()
# closures per month by actor type for older PRs (triage)
P("PRs closed without merge per month (any author, any age) and who closed them:\n")
P("| month | closed unmerged | by author | by merlimat | by lhotari | by other committer | by bot/other | median age at close (days) |"); P("|"+"---|"*8)
committers = load_committers(S)
for m in MONTHS:
    g=[r for r in rows if r["state"]=="CLOSED" and r["closedAt"][:7]==m]
    def who(r):
        c=r["closedBy"]
        if c==r["author"]: return "author"
        if c in ("merlimat","lhotari"): return c
        if c and c.lower() in committers: return "oc"
        return "other"
    w=collections.Counter(who(r) for r in g)
    P(f"| {m} | {len(g)} | {w['author']} | {w['merlimat']} | {w['lhotari']} | {w['oc']} | {w['other']} | {med([r['min_close']/1440 for r in g]):.0f} |")
out.close(); print(open(f"{S}/findings/review-tables/q3-q4.md").read())
