#!/usr/bin/env python3
"""Small supporting numbers for the report: superseding-PR stats, policy timeline, weak-verification by month.
Output findings/review-tables/misc.md"""
import json, sys, os, collections, statistics as st
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
import manual_labels as ML
S = sys.argv[1]
rows = {r["number"]: r for r in json.load(open(f"{S}/data/review/prs.json"))}
sig = json.load(open(f"{S}/data/review/signals.json")); fu = json.load(open(f"{S}/data/review/followups.json"))
out = open(f"{S}/findings/review-tables/misc.md","w")
def P(*a): print(*a, file=out)
SUP = {25049:25528, 25237:26861, 25295:26025, 25349:25767, 25709:25717, 25795:26680, 25893:25934, 26147:26460, 26148:26920, 26260:26401, 26341:26342, 26729:20540, 26899:27056, 26977:26380, 25072:26282}
P("### Superseded contributor PR vs. the committer PR that replaced it\n")
P("| contributor PR | class | LOC | days open | maintainer comments on it | rounds | weak-verif. | committer PR | author | LOC | hours create→merge | substantive comments from others | approvers | later referenced by a [fix] PR |"); P("|"+"---|"*14)
hrs=[]; 
for a,b in sorted(SUP.items()):
    ra, rb = rows[a], rows.get(b)
    if not rb: continue
    who = rb["author"] if rb["author"] in ("merlimat","lhotari") else "other committer"
    h = rb["min_merge"]/60 if rb["min_merge"] else None
    if h is not None and b != 20540: hrs.append(h)
    P(f"| #{a} | {ra['cls']} | {ra['additions']+ra['deletions']} | {ra['min_close']/1440:.0f} | {sig[str(a)]['maint_comments']} | {ra['rounds']} | {'yes' if a in ML.WEAK_VERIFICATION else ''} | #{b} | {who} | {rb['additions']+rb['deletions']} | {('%.0f' % h) if h is not None else '-'}{' (PR opened 2023, rewritten 2026-10)' if b==20540 else ''} | {rb['subst']} | {len(rb['approvers'])} | {', '.join('#'+str(x) for x in fu['fixed_by'].get(str(b), [])) or '-'} |")
P(f"\nMedian hours create→merge of the superseding committer PRs (excl. #20540): {st.median(hrs):.0f}; two further cases (#26209, #26210) were fixed by a direct push to the release branches.\n")
P("### Timeline of weak-verification evidence and policy citations (non-committer PRs, by PR creation month)\n")
MONTHS = ["2025-12"]+[f"2026-{m:02d}" for m in range(1,12)]
P("| month | non-committer PRs created | in weak-verification set | policy cited | self-declared 'could not run locally' | closed by a committer with AI-policy/bot pointer | ≥3 review rounds |"); P("|"+"---|"*7)
POLCLOSE = {26107, 26426, 26428, 26729, 26918, 26934, 26977}
for m in MONTHS:
    g=[r for r in rows.values() if r["cls"] in ("regular","occasional","first-time") and r["createdAt"][:7]==m]
    P(f"| {m} | {len(g)} | {sum(1 for r in g if r['number'] in ML.WEAK_VERIFICATION)} | {sum(1 for r in g if r['number'] in ML.POLICY_CITED)} | {sum(1 for r in g if r['number'] in ML.SELF_UNVERIFIED)} | {sum(1 for r in g if r['number'] in POLCLOSE)} | {sum(1 for r in g if r['rounds']>=3)} |")
P(f"\nPRs closed by a committer with an AI-policy / 'are you a bot' pointer: {sorted(POLCLOSE)} — {len({rows[n]['author'] for n in POLCLOSE})} distinct authors; first one closed {min(rows[n]['closedAt'] for n in POLCLOSE)[:10]}. AGENTS.md merged 2026-05-27 (#25871). First maintainer comment citing it to a contributor: 2026-06-03 (#25893).")
pc=[rows[n] for n in ML.POLICY_CITED]
P(f"Policy-cited PRs: {len(pc)} by {len({r['author'] for r in pc})} authors; total maintainer comments {sum(sig[str(r['number'])]['maint_comments'] for r in pc)}, maintainer chars {sum(sig[str(r['number'])]['maint_chars'] for r in pc)}, total changed LOC {sum(r['additions']+r['deletions'] for r in pc)}.")
out.close(); print(open(f"{S}/findings/review-tables/misc.md").read())
