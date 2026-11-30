#!/usr/bin/env python3
"""Compact digest for manual reading: no commits/bots/empty reviews, clipped comments, capped events.
Usage: 08_digest_compact.py <S> <clip> <max-events> <pr>..."""
import json, sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
S = sys.argv[1]; MAXC = int(sys.argv[2]); MAXE = int(sys.argv[3]); nums = [int(x) for x in sys.argv[4:]]
prs = load_details(S); committers = load_committers(S)
rows = {r["number"]: r for r in json.load(open(f"{S}/data/review/prs.json"))}
sig = json.load(open(f"{S}/data/review/signals.json"))
ids = {}
def role(l, a):
    if l == a: return "AUTHOR"
    if l in ("merlimat","lhotari"): return "C:"+l
    if l.lower() in committers: return "C:"+ids.setdefault(l, f"c{len(ids)+1}")
    return "OTHER"
def clip(b, n=MAXC):
    b = " ".join((b or "").split()); return b[:n] + ("…" if len(b) > n else "")
for n in nums:
    p = prs[n]; r = rows[n]; a = r["author"]; s = sig[str(n)]; ids.clear()
    print(f"\n=== #{n} [{r['cls']}] {clip(p['title'],110)}")
    print(f"{r['state']} created={r['createdAt'][:10]} end={(r['mergedAt'] or r['closedAt'] or '')[:10]} closedBy={'AUTHOR' if r['closedBy']==a else r['closedBy']} +{r['additions']}/-{r['deletions']} files={r['files']} commits={r['n_commits']} rounds={r['rounds']} fp={r['force_pushes']} committerCommits={r['other_committer_commits']} maintComments={s['maint_comments']} maintChars={s['maint_chars']} authorComments={s['author_comments']} attr={(s['attr_commit'] or [None])[0]}|{s['attr_body']}")
    print("BODY:", clip(p["body"], 260))
    ev = []
    for rv in p["reviews"]["nodes"]:
        if rv["submittedAt"] and not is_bot(rv["author"]) and (rv["body"] or rv["state"] in ("APPROVED","CHANGES_REQUESTED")):
            ev.append((rv["submittedAt"], f"R[{rv['state'][:4]}] {role(login(rv['author']),a)}: {clip(rv['body'])}"))
    for t in p["reviewThreads"]["nodes"]:
        for c in t["comments"]["nodes"]:
            if not is_bot(c["author"]): ev.append((c["createdAt"], f" I {role(login(c['author']),a)}: {clip(c['body'])}"))
    for c in p["comments"]["nodes"]:
        if not is_bot(c["author"]): ev.append((c["createdAt"], f"C {role(login(c['author']),a)}: {clip(c['body'])}"))
    for t in p["timelineItems"]["nodes"]:
        if t["__typename"]=="CrossReferencedEvent" and t["source"].get("number"):
            sp = t["source"]; who = 'AUTHOR' if login(sp['author'])==a else 'COMMITTER' if login(sp['author']).lower() in committers else 'non-committer'
            ev.append((t["createdAt"], f"  xref PR #{sp['number']} ({who}; {sp['state']}): {clip(sp['title'],70)}"))
        elif t["__typename"] in ("ClosedEvent","ReopenedEvent"):
            ev.append((t["createdAt"], f"  {t['__typename']} by {role(login(t['actor']),a)}"))
    ev.sort()
    if len(ev) > MAXE:
        h = MAXE*2//3; ev = ev[:h] + [("…", f"… {len(ev)-MAXE} events omitted …")] + ev[-(MAXE-h):]
    for d, e in ev: print(d[5:10], e)
