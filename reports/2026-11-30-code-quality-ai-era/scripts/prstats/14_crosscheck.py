#!/usr/bin/env python3
"""Cross-check the merged-PR set used here (data/prstats/prs.json, built from merged-all.json + #27194 + git log)
against the review-process agent's complete per-PR table data/review/prs.json (read-only)."""
import sys, os; sys.path.insert(0, os.path.dirname(__file__))
from common import *
mine = {p['number']: p for p in load() if p['period'] == 'cur'}
raw = json.load(open(f'{S}/data/review/prs.json'))
rows = raw if isinstance(raw, list) else (raw.get('prs') or list(raw.values()))
print('review table rows:', len(rows), 'keys:', sorted(rows[0].keys())[:40])
def g(r, *ks):
    for k in ks:
        if k in r and r[k] is not None: return r[k]
    return None
num = lambda r: g(r, 'number', 'num')
merged_at = lambda r: g(r, 'mergedAt', 'merged_at', 'merged')
base = lambda r: g(r, 'baseRefName', 'base', 'baseRef')
print('states:', collections.Counter(str(g(r, 'state')) for r in rows).most_common(), 'bases:', collections.Counter(str(base(r)) for r in rows).most_common(5))
theirs = {num(r): r for r in rows if isinstance(merged_at(r), str) and merged_at(r) >= '2025-11-30' and (base(r) in (None, 'master'))}
print('mine (window, master):', len(mine), '| theirs merged >= 2025-11-30 on master:', len(theirs))
only_mine = sorted(set(mine) - set(theirs)); only_theirs = sorted(set(theirs) - set(mine))
print('only in mine:', only_mine[:30], len(only_mine)); print('only in theirs:', only_theirs[:30], len(only_theirs))
for n in only_theirs[:30]: print('  ', n, merged_at(theirs[n]), base(theirs[n]), str(g(theirs[n], 'title'))[:90])
diff = [n for n in set(mine) & set(theirs) if mine[n]['mergedAt'][:19] != merged_at(theirs[n])[:19]]
print('mergedAt mismatches:', len(diff))
