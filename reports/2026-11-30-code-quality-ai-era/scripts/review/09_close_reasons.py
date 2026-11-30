#!/usr/bin/env python3
"""List closing context for non-committer PRs closed without merge (created in window): who closed, last comments near close.
Output data/review/digests/close-reasons.txt"""
import json, sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
S = sys.argv[1]
prs = load_details(S); committers = load_committers(S)
rows = [r for r in json.load(open(f"{S}/data/review/prs.json")) if r["cls"] in ("regular","occasional","first-time") and r["createdAt"]>="2025-11-30" and r["state"]=="CLOSED"]
sig = json.load(open(f"{S}/data/review/signals.json"))
out = open(f"{S}/data/review/digests/close-reasons.txt","w")
def clip(b,n): b=" ".join((b or "").split()); return b[:n]+("…" if len(b)>n else "")
for r in sorted(rows, key=lambda r: r["number"]):
    p = prs[r["number"]]; a = r["author"]
    who = "AUTHOR" if r["closedBy"]==a else ("C:"+r["closedBy"] if r["closedBy"] in ("merlimat","lhotari") else "C:other" if (r["closedBy"] or "").lower() in committers else str(r["closedBy"]))
    cm = [(c["createdAt"], ("AUTHOR" if login(c["author"])==a else "C" if login(c["author"]).lower() in committers else "OTHER"), c["body"]) for c in p["comments"]["nodes"] if not is_bot(c["author"])]
    cm += [(rv["submittedAt"], ("AUTHOR" if login(rv["author"])==a else "C" if login(rv["author"]).lower() in committers else "OTHER"), "["+rv["state"]+"] "+(rv["body"] or "")) for rv in p["reviews"]["nodes"] if rv["submittedAt"] and not is_bot(rv["author"]) and (rv["body"] or rv["state"]=="CHANGES_REQUESTED")]
    cm.sort()
    xr = [f"#{t['source']['number']}({'A' if login(t['source']['author'])==a else 'C' if login(t['source']['author']).lower() in committers else 'N'},{t['source']['state'][:3]})" for t in p["timelineItems"]["nodes"] if t["__typename"]=="CrossReferencedEvent" and t["source"].get("number")]
    days = r["min_close"]/1440
    print(f"#{r['number']} [{r['cls']}] closedBy={who} base={r['base']} days={days:.0f} +{r['additions']}/-{r['deletions']} maintC={sig[str(r['number'])]['maint_comments']} rounds={r['rounds']} attr={'Y' if sig[str(r['number'])]['attr_commit'] or sig[str(r['number'])]['attr_body'] else 'n'} xref={','.join(xr[:6])} :: {clip(p['title'],70)}", file=out)
    for d, w, b in cm[-2:]:
        print(f"    {d[:10]} {w}: {clip(b, 230)}", file=out)
out.close()
