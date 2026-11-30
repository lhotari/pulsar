#!/usr/bin/env python3
"""Print a compact digest of PR threads for manual reading. Usage: 07_digest.py <S> <maxchars-per-comment> <pr> [<pr> ...]"""
import json, sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
S = sys.argv[1]; MAXC = int(sys.argv[2]); nums = [int(x) for x in sys.argv[3:]]
prs = load_details(S); committers = load_committers(S)
rows = {r["number"]: r for r in json.load(open(f"{S}/data/review/prs.json"))}
sig = json.load(open(f"{S}/data/review/signals.json"))
def role(l, a):
    if l == a: return "AUTHOR"
    if l.lower() in committers: return "COMMITTER:"+l
    return "OTHER"
def clip(b, n=MAXC):
    b = " ".join((b or "").split())
    return b[:n] + ("…" if len(b) > n else "")
for n in nums:
    p = prs[n]; r = rows[n]; a = r["author"]; s = sig[str(n)]
    print(f"\n================ #{n} [{r['cls']}] {p['title']}")
    print(f"state={r['state']} base={r['base']} created={r['createdAt'][:10]} merged={(r['mergedAt'] or '')[:10]} closed={(r['closedAt'] or '')[:10]} closedBy={'AUTHOR' if r['closedBy']==a else r['closedBy']} mergedBy={r['mergedBy']} +{r['additions']}/-{r['deletions']} files={r['files']} commits={r['n_commits']} rounds={r['rounds']} forcepush={r['force_pushes']} otherCommitterCommits={r['other_committer_commits']} attr={s['attr_commit'][:1]}|{s['attr_body']}")
    print("BODY:", clip(p["body"], 500))
    ev = []
    for rv in p["reviews"]["nodes"]:
        if rv["submittedAt"]: ev.append((rv["submittedAt"], f"REVIEW[{rv['state']}] {role(login(rv['author']),a)}{' BOT' if is_bot(rv['author']) else ''}: {clip(rv['body'])}"))
    for t in p["reviewThreads"]["nodes"]:
        for c in t["comments"]["nodes"]:
            ev.append((c["createdAt"], f"  INLINE {t['path'].split('/')[-1]} {role(login(c['author']),a)}{' BOT' if is_bot(c['author']) else ''}: {clip(c['body'])}"))
    for c in p["comments"]["nodes"]:
        ev.append((c["createdAt"], f"COMMENT {role(login(c['author']),a)}{' BOT' if is_bot(c['author']) else ''}: {clip(c['body'])}"))
    for c in p["commits"]["nodes"]:
        ev.append((c["commit"]["committedDate"], f"    commit: {clip(c['commit']['message'].splitlines()[0],90)}"))
    for t in p["timelineItems"]["nodes"]:
        if t["__typename"]=="CrossReferencedEvent" and t["source"].get("number"):
            sp = t["source"]; ev.append((t["createdAt"], f"    xref from PR #{sp['number']} ({'COMMITTER' if login(sp['author']).lower() in committers else 'non-committer' if login(sp['author'])!=a else 'AUTHOR'}; {sp['state']}): {clip(sp['title'],80)}"))
        elif t["__typename"] in ("ClosedEvent","ReopenedEvent"):
            ev.append((t["createdAt"], f"    {t['__typename']} by {role(login(t['actor']),a)}"))
    for d, e in sorted(ev): print(d[:16], e)
