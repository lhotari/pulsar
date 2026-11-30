#!/usr/bin/env python3
"""Yearly evolution (LOC, fields, mutable fields, volatile, bool flags, methods, branches, synchronized)
of selected classes at 30 Nov snapshots 2021..2026. Uses `git show rev:path` (path looked up by basename
when the file moved)."""
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import javalib  # noqa: E402

REPO = '<repo>'
S = sys.argv[1]
CLASSES = sys.argv[2:]
DATES = ['2021-11-30', '2022-11-30', '2023-11-30', '2024-11-30', '2025-11-30', '2026-11-30']


def git(*a):
    return subprocess.run(['/usr/bin/git', '-C', REPO] + list(a), capture_output=True, text=True).stdout


revs = {d: git('rev-list', '-1', '--before=%sT23:59:59Z' % d, 'HEAD').strip() for d in DATES}
res = {}
for cls in CLASSES:
    res[cls] = {}
    for d, rev in revs.items():
        paths = [p for p in git('ls-tree', '-r', '--name-only', rev).split('\n')
                 if p.endswith('/' + cls + '.java') and '/src/main/' in p]
        if not paths:
            res[cls][d] = None
            continue
        text = git('show', '%s:%s' % (rev, paths[0]))
        m, fl, _ = javalib.metrics(text)
        res[cls][d] = m
json.dump({'revs': revs, 'res': res}, open(os.path.join(S, 'data/hs/evolution.json'), 'w'), indent=1)
keys = [('loc', 'LOC'), ('methods', 'methods'), ('fields', 'fields'), ('mutable', 'non-final fields'), ('volatile', 'volatile'),
        ('bool_mutable', 'mutable booleans'), ('branches', 'branch tokens'), ('synchronized', 'synchronized')]
with open(os.path.join(S, 'findings/hs-evolution.md'), 'w') as f:
    for k, title in keys:
        f.write('\n### %s\n\n| class | %s | 5y change |\n|---|%s---|\n' % (title, ' | '.join(d[:4] for d in DATES), '---:|' * len(DATES)))
        for cls in CLASSES:
            vals = [res[cls][d][k] if res[cls][d] else None for d in DATES]
            first = next((v for v in vals if v is not None), None)
            ch = ('%+d%%' % round(100.0 * (vals[-1] - first) / first)) if first else 'n/a'
            f.write('| %s | %s | %s |\n' % (cls, ' | '.join('-' if v is None else str(v) for v in vals), ch))
print(open(os.path.join(S, 'findings/hs-evolution.md')).read())
