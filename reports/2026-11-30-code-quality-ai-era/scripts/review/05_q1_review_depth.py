#!/usr/bin/env python3
"""Q1: reviewer concentration and review depth. Writes findings/review-tables/q1.md"""
import json, sys, os, collections, statistics as st
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
S = sys.argv[1]
rows = json.load(open(f"{S}/data/review/prs.json"))
prs = load_details(S); committers = load_committers(S)
os.makedirs(f"{S}/findings/review-tables", exist_ok=True)
out = open(f"{S}/findings/review-tables/q1.md","w")
def P(*a): print(*a, file=out)
def med(x):
    x=[v for v in x if v is not None]; return st.median(x) if x else None
def pct(n,d): return f"{100*n/d:.0f}%" if d else "-"
def f(v,d=1): return "-" if v is None else (f"{v:.{d}f}")
def q(x,p):
    x=sorted(v for v in x if v is not None)
    return x[min(len(x)-1,int(p*len(x)))] if x else None
MONTHS = ["2025-12"]+[f"2026-{m:02d}" for m in range(1,12)]
M = [r for r in rows if r["state"]=="MERGED" and r["base"]=="master" and "2025-12-01" <= r["mergedAt"] < "2026-12-01"]
P(f"Merged-to-master PRs 2025-12-01..2026-11-30: {len(M)}\n")
def depth_table(groups, title, keyname):
    P(f"### {title}\n")
    P(f"| {keyname} | merged | med LOC | 0 human approvals | exactly 1 approver | ≥2 approvers | 0 substantive human comments | mean subst. comments | med subst. | comments /100 LOC (agg) | ≥1 round | ≥2 rounds | mean rounds | Copilot-reviewed | self-merged | med min→1st review | med min→1st approval | med h→merge |")
    P("|"+"---|"*18)
    for k, g in groups:
        n=len(g)
        if not n: continue
        loc=sum(r["additions"]+r["deletions"] for r in g)
        P(f"| {k} | {n} | {f(med([r['additions']+r['deletions'] for r in g]),0)} | {pct(sum(1 for r in g if not r['approvers']),n)} | {pct(sum(1 for r in g if len(r['approvers'])==1),n)} | {pct(sum(1 for r in g if len(r['approvers'])>=2),n)} | {pct(sum(1 for r in g if r['subst']==0),n)} | {sum(r['subst'] for r in g)/n:.2f} | {f(med([r['subst'] for r in g]),0)} | {100*sum(r['subst'] for r in g)/max(loc,1):.2f} | {pct(sum(1 for r in g if r['rounds']>=1),n)} | {pct(sum(1 for r in g if r['rounds']>=2),n)} | {sum(r['rounds'] for r in g)/n:.2f} | {pct(sum(1 for r in g if 'copilot-pull-request-reviewer' in r['bot_reviewers']),n)} | {pct(sum(1 for r in g if r['mergedBy']==r['author']),n)} | {f(med([r['min_first_review'] for r in g]),0)} | {f(med([r['min_first_appr'] for r in g]),0)} | {f(med([r['min_merge']/60 for r in g]),1)} |")
    P()
depth_table([(m,[r for r in M if r["mergedAt"][:7]==m]) for m in MONTHS]+[("all",M)], "A. Review depth of merged PRs by merge month (all authors)", "month")
CL = ["committer","regular","occasional","first-time","bot"]
depth_table([(c,[r for r in M if r["cls"]==c]) for c in CL], "B. Review depth by author class (12 months)", "author class")
top2 = {"merlimat","lhotari"}
def grp(r):
    if r["author"] in top2: return r["author"]
    if r["cls"]=="committer": return "other committers"
    if r["cls"]=="bot": return "bot"
    return "non-committers"
G = ["merlimat","lhotari","other committers","non-committers","bot"]
depth_table([(g,[r for r in M if grp(r)==g]) for g in G], "C. Review depth by author group (12 months)", "author group")
PER = [("Dec-Feb (low volume)", ["2025-12","2026-01","2026-02"]), ("Mar-Jun", ["2026-03","2026-04","2026-05","2026-06"]), ("Jul-Aug", ["2026-07","2026-08"]), ("Sep-Nov (high volume)", ["2026-09","2026-10","2026-11"])]
for g in G[:4]:
    depth_table([(pn,[r for r in M if grp(r)==g and r["mergedAt"][:7] in ms]) for pn,ms in PER], f"D. Review depth over time — author group: {g}", "period")
# size-controlled
def sz(r):
    l=r["additions"]+r["deletions"]
    return "1-20" if l<=20 else "21-100" if l<=100 else "101-500" if l<=500 else "501-2000" if l<=2000 else ">2000"
SZ=["1-20","21-100","101-500","501-2000",">2000"]
P("### E. Size-controlled: share with zero substantive human comments / mean substantive comments, by LOC bucket and period\n")
P("| LOC bucket | "+" | ".join(pn for pn,_ in PER)+" |"); P("|---|"+"---|"*len(PER))
for s in SZ:
    cells=[]
    for pn,ms in PER:
        g=[r for r in M if sz(r)==s and r["mergedAt"][:7] in ms and r["cls"]!="bot"]
        cells.append(f"n={len(g)}; zero={pct(sum(1 for r in g if r['subst']==0),len(g))}; mean={sum(r['subst'] for r in g)/len(g):.2f}" if g else "-")
    P(f"| {s} | "+" | ".join(cells)+" |")
P()
# ---- reviewer concentration by review submission month
ev = []   # (month, reviewer, pr, state, is_committer_reviewer)
for n,p in prs.items():
    a = login(p["author"])
    for r in p["reviews"]["nodes"]:
        if not r["submittedAt"] or is_bot(r["author"]) or login(r["author"])==a: continue
        ev.append((r["submittedAt"][:7], login(r["author"]), n, r["state"], r["comments"]["totalCount"]))
P("### F. Reviewer concentration by review-submission month (all PRs, human reviewers other than the PR author)\n")
P("| month | review submissions | PR×reviewer pairs | distinct reviewers | reviewers with ≥5 PRs | top-1 share of pairs | top-2 | top-5 | PRs reviewed by top-1 | median PRs per reviewer | approvals | top-2 share of approvals | inline comments written (humans) | top-2 share of inline comments |")
P("|"+"---|"*14)
inl = collections.defaultdict(collections.Counter)
for n,p in prs.items():
    a = login(p["author"])
    for t in p["reviewThreads"]["nodes"]:
        for c in t["comments"]["nodes"]:
            if is_bot(c["author"]) or login(c["author"])==a: continue
            inl[c["createdAt"][:7]][login(c["author"])] += 1
conc = {}
for m in MONTHS:
    e=[x for x in ev if x[0]==m]
    pairs=collections.Counter()
    for x in {(x[1],x[2]) for x in e}: pairs[x[0]]+=1
    tot=sum(pairs.values()); mc=pairs.most_common()
    ap=collections.Counter()
    for x in {(x[1],x[2]) for x in e if x[3]=="APPROVED"}: ap[x[0]]+=1
    ic=inl[m]; ict=sum(ic.values())
    conc[m]=dict(top=[k for k,_ in mc[:5]])
    P(f"| {m} | {len(e)} | {tot} | {len(pairs)} | {sum(1 for v in pairs.values() if v>=5)} | {pct(mc[0][1],tot)} | {pct(sum(v for _,v in mc[:2]),tot)} | {pct(sum(v for _,v in mc[:5]),tot)} | {mc[0][1]} | {f(st.median(pairs.values()),0)} | {sum(ap.values())} | {pct(sum(v for _,v in ap.most_common(2)),sum(ap.values()))} | {ict} | {pct(sum(v for _,v in ic.most_common(2)),ict)} |")
P()
allpairs=collections.Counter()
for x in {(x[1],x[2]) for x in ev if x[0] in MONTHS}: allpairs[x[0]]+=1
tot=sum(allpairs.values()); mc=allpairs.most_common()
P(f"12-month totals: {tot} PR×reviewer pairs by {len(allpairs)} distinct human reviewers; top-1 {pct(mc[0][1],tot)}, top-2 {pct(sum(v for _,v in mc[:2]),tot)}, top-5 {pct(sum(v for _,v in mc[:5]),tot)}, top-10 {pct(sum(v for _,v in mc[:10]),tot)}.")
P(f"Rank by PRs reviewed: lhotari #{[k for k,_ in mc].index('lhotari')+1} ({allpairs['lhotari']}), merlimat #{[k for k,_ in mc].index('merlimat')+1} ({allpairs['merlimat']}); the other top-5 reviewers are three other committers. Committer reviewers: {sum(1 for k in allpairs if k.lower() in committers)}; non-committer reviewers: {sum(1 for k in allpairs if k.lower() not in committers)} (pairs by non-committers: {sum(v for k,v in allpairs.items() if k.lower() not in committers)}).")
P("Ranked PRs-reviewed counts (anonymized beyond top 2): "+", ".join(str(v) for _,v in mc[:15])+"\n")
P("### G. Merge concentration by month (merged-to-master PRs)\n")
P("| month | merged | distinct mergers | top-1 share | top-2 share | top-5 share | merged by merlimat | merged by lhotari | self-merged | self-merged excl. merlimat/lhotari authors |"); P("|"+"---|"*10)
for m in MONTHS+["all"]:
    g=[r for r in M if m=="all" or r["mergedAt"][:7]==m]; n=len(g)
    c=collections.Counter(r["mergedBy"] for r in g).most_common()
    o=[r for r in g if r["author"] not in top2]
    P(f"| {m} | {n} | {len(c)} | {pct(c[0][1],n)} | {pct(sum(v for _,v in c[:2]),n)} | {pct(sum(v for _,v in c[:5]),n)} | {pct(sum(1 for r in g if r['mergedBy']=='merlimat'),n)} | {pct(sum(1 for r in g if r['mergedBy']=='lhotari'),n)} | {pct(sum(1 for r in g if r['mergedBy']==r['author']),n)} | {pct(sum(1 for r in o if r['mergedBy']==r['author']),len(o))} |")
P()
# ---- top-two mutual review
P("### H. merlimat <-> lhotari mutual review (merged-to-master PRs, 12 months)\n")
P("| author | merged | approved by the other top-2 committer | ...and by nobody else | approved only by someone else | no human approval | first approval by the other | 0 substantive human comments | self-merged | merged by the other |"); P("|"+"---|"*10)
for a,b in [("merlimat","lhotari"),("lhotari","merlimat")]:
    g=[r for r in M if r["author"]==a]; n=len(g)
    P(f"| {a} | {n} | {pct(sum(1 for r in g if b in r['approvers']),n)} | {pct(sum(1 for r in g if r['approvers']==[b]),n)} | {pct(sum(1 for r in g if r['approvers'] and b not in r['approvers']),n)} | {pct(sum(1 for r in g if not r['approvers']),n)} | {pct(sum(1 for r in g if r['first_appr_by']==b),n)} | {pct(sum(1 for r in g if r['subst']==0),n)} | {pct(sum(1 for r in g if r['mergedBy']==a),n)} | {pct(sum(1 for r in g if r['mergedBy']==b),n)} |")
P()
P("Time from PR creation to first approval, by author group and size (minutes; merged-to-master PRs with an approval):\n")
P("| author group | LOC bucket | n | p10 | p25 | median | p75 | p90 | ≤5 min | ≤15 min | ≤60 min | >24 h | 0 subst. comments |"); P("|"+"---|"*13)
for g in G[:4]:
    for s in SZ+["all"]:
        x=[r for r in M if grp(r)==g and (s=="all" or sz(r)==s) and r["min_first_appr"] is not None]
        if len(x)<5: continue
        v=[r["min_first_appr"] for r in x]; n=len(v)
        P(f"| {g} | {s} | {n} | {f(q(v,.1),0)} | {f(q(v,.25),0)} | {f(med(v),0)} | {f(q(v,.75),0)} | {f(q(v,.9),0)} | {pct(sum(1 for t in v if t<=5),n)} | {pct(sum(1 for t in v if t<=15),n)} | {pct(sum(1 for t in v if t<=60),n)} | {pct(sum(1 for t in v if t>1440),n)} | {pct(sum(1 for r in x if r['subst']==0),n)} |")
P()
P("Fast approvals of large PRs (first approval ≤15 min after creation, ≥500 changed LOC, non-bot):\n")
P("| author group | n PRs ≥500 LOC with approval | approved ≤15 min | ≤60 min | of the ≤15 min ones: 0 substantive human comments | median LOC of the ≤15 min ones |"); P("|---|---|---|---|---|---|")
for g in G[:4]:
    x=[r for r in M if grp(r)==g and r["additions"]+r["deletions"]>=500 and r["min_first_appr"] is not None]
    fast=[r for r in x if r["min_first_appr"]<=15]
    P(f"| {g} | {len(x)} | {pct(len(fast),len(x))} | {pct(sum(1 for r in x if r['min_first_appr']<=60),len(x))} | {pct(sum(1 for r in fast if r['subst']==0),len(fast))} | {f(med([r['additions']+r['deletions'] for r in fast]),0)} |")
P()
P("Monthly trend for the top-2 pair (PRs authored by merlimat or lhotari, merged to master):\n")
P("| month | n | approved only by the other one | median min→first approval | ≤15 min | 0 substantive comments | median LOC |"); P("|---|---|---|---|---|---|---|")
for m in MONTHS:
    g=[r for r in M if r["author"] in top2 and r["mergedAt"][:7]==m]; n=len(g)
    if not n: continue
    oth=lambda r: "lhotari" if r["author"]=="merlimat" else "merlimat"
    v=[r["min_first_appr"] for r in g if r["min_first_appr"] is not None]
    P(f"| {m} | {n} | {pct(sum(1 for r in g if r['approvers']==[oth(r)]),n)} | {f(med(v),0)} | {pct(sum(1 for t in v if t<=15),len(v))} | {pct(sum(1 for r in g if r['subst']==0),n)} | {f(med([r['additions']+r['deletions'] for r in g]),0)} |")
out.close()
print(open(f"{S}/findings/review-tables/q1.md").read())
