#!/usr/bin/env python3
"""Print a random sample of robust SZZ pairs (fix -> PR merged <=30 d earlier) that have NO C/I reference label, for manual precision check;
plus closed-unmerged / open counts."""
import sys, os, random; sys.path.insert(0, os.path.dirname(__file__))
from common import *
P = load(); byn = {p['number']: p for p in P}; bysha = {p['sha']: p for p in P if p['sha']}
L = json.load(open(f'{S}/data/prstats/links.json')); lab = {(l['src'], l['tgt']): l['label'] for l in L}
szz = {int(k): v for k, v in json.load(open(f'{S}/data/prstats/szz.json')).items()}
pairs = []
for p in P:
    if p['period'] == 'cur' and p['type'] == 'fix' and p['number'] in szz and szz[p['number']]['del']:
        d = szz[p['number']]['del']; tot = sum(d.values())
        for sha, n in d.items():
            t = bysha.get(sha)
            if t and (n >= 3 or n >= .25 * tot) and days(t['mergedAt'], p['mergedAt']) <= 30:
                pairs.append((p, t, n, tot))
print('robust pairs <=30d:', len(pairs), 'labelled C/I:', sum(1 for p, t, n, tot in pairs if lab.get((p['number'], t['number'])) in ('C', 'I')),
      'same author:', sum(1 for p, t, n, tot in pairs if p['author'] == t['author']))
un = [x for x in pairs if lab.get((x[0]['number'], x[1]['number'])) not in ('C', 'I')]
random.seed(11)
for p, t, n, tot in random.sample(un, 24):
    print(f"FIX #{p['number']} {p['mergedAt'][:10]} {p['title'][:95]}\n   <- #{t['number']} {t['mergedAt'][:10]} [{n}/{tot} lines] {t['title'][:95]}  same_author={p['author'] == t['author']}")
cu = json.load(open(f'{S}/data/closed-unmerged.json')); op = json.load(open(f'{S}/data/open.json'))
cu = [x for x in cu if x['baseRefName'] == 'master']
c = collections.Counter(x['closedAt'][:7] for x in cu if x['closedAt'] >= '2025-11-30')
print('closed-unmerged master PRs by close month:', sorted(c.items()), 'total in window', sum(c.values()))
print('open PRs:', len(op), collections.Counter(x['baseRefName'] for x in op).most_common(3), 'drafts', sum(1 for x in op if x['isDraft']),
      'opened in window', sum(1 for x in op if x['createdAt'] >= '2025-11-30'))
