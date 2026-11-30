#!/usr/bin/env python3
"""Overlap/union of the two escaped-defect methods for PRs touching main sources; max chain depth over all reference groups."""
import sys, os; sys.path.insert(0, os.path.dirname(__file__))
from common import *
P = load(); byn = {p['number']: p for p in P}; bysha = {p['sha']: p for p in P if p['sha']}
L = json.load(open(f'{S}/data/prstats/links.json'))
szz = {int(k): v for k, v in json.load(open(f'{S}/data/prstats/szz.json')).items()}
tl = collections.defaultdict(list)
for l in L:
    if l['label'] in 'CI': tl[l['tgt']].append(l['age_days'])
bl = collections.defaultdict(list)
for p in P:
    if p['period'] in ('cur', 'prev') and p['type'] == 'fix' and p['number'] in szz and szz[p['number']]['del']:
        d = szz[p['number']]['del']; tot = sum(d.values())
        for sha, n in d.items():
            t = bysha.get(sha)
            if t and (n >= 3 or n >= .25 * tot): bl[t['number']].append(days(t['mergedAt'], p['mergedAt']))
rows = []
for name, ps in (('prior year', [p for p in P if p['period'] == 'prev']), ('window, merged before 2026-10-31', [p for p in P if p['period'] == 'cur' and p['mergedAt'] < '2026-10-31']),
                 ('window, merged before 2026-09-01', [p for p in P if p['period'] == 'cur' and p['mergedAt'] < '2026-09-01'])):
    ps = [p for p in ps if touches_main(p)]; n = len(ps)
    for d in (30, 90):
        r = {p['number'] for p in ps if any(a <= d for a in tl[p['number']])}; s = {p['number'] for p in ps if any(a <= d for a in bl[p['number']])}
        rows.append([name, n, f'{d} d', f'{len(r)} ({pct(len(r), n, 1)})', f'{len(s)} ({pct(len(s), n, 1)})', f'{len(r & s)} ({pct(len(r & s), n, 1)})', f'{len(r | s)} ({pct(len(r | s), n, 1)})'])
write('q2o-method-union', md(['PRs touching main sources', 'n', 'follow-up', 'named target of a C/I fix (A)', 'lines rewritten by a fix (B)', 'both', 'either'], rows))
# max depth over all groups
Lg = [l for l in L if l['label'] in 'CIXS']
out = collections.defaultdict(set)
for l in Lg: out[l['src']].add(l['tgt'])
memo = {}
def d(x):
    if x not in memo: memo[x] = 1 + max((d(y) for y in out[x]), default=0)
    return memo[x]
dd = collections.Counter(d(x) for x in list(out) if byn.get(x, {}).get('period') == 'cur')
print('depth distribution of window fixes with a link (PRs on longest path):', sorted(dd.items()))
Ls = [l for l in L if l['label'] in 'CI']
out = collections.defaultdict(set); memo = {}
for l in Ls: out[l['src']].add(l['tgt'])
dd = collections.Counter(d(x) for x in list(out) if byn.get(x, {}).get('period') == 'cur')
print('strict C/I only:', sorted(dd.items()))
# ---- Sep-Oct 2026 (30 d follow-up complete) against the preceding 21 months, with a churn control
import math
def fisher(a, b, c, d_):
    def lc(n, k): return math.lgamma(n + 1) - math.lgamma(k + 1) - math.lgamma(n - k + 1)
    n = a + b + c + d_; r1 = a + b; c1 = a + c
    def pr(x): return math.exp(lc(r1, x) + lc(n - r1, c1 - x) - lc(n, c1))
    p0 = pr(a); return sum(pr(x) for x in range(max(0, c1 - (n - r1)), min(r1, c1) + 1) if pr(x) <= p0 * (1 + 1e-9))
szc = {int(k): v for k, v in json.load(open(f'{S}/data/prstats/szz-control.json')).items()}
blc = collections.defaultdict(list)
for p in P:
    if p['period'] in ('cur', 'prev') and p['number'] in szc and szc[p['number']]['del']:
        dl = szc[p['number']]['del']; tot = sum(dl.values())
        for sha, n in dl.items():
            t = bysha.get(sha)
            if t and (n >= 3 or n >= .25 * tot): blc[t['number']].append(days(t['mergedAt'], p['mergedAt']))
allp = [p for p in P if p['period'] in ('prev', 'cur') and p['mergedAt'] < '2026-10-31']
late = [p for p in allp if p['mergedAt'] >= '2026-09-01']; early = [p for p in allp if p['mergedAt'] < '2026-09-01']
def rate(ps, dct, main_only):
    if main_only: ps = [p for p in ps if touches_main(p)]
    k = sum(1 for p in ps if any(a <= 30 for a in dct[p['number']])); return k, len(ps)
rows = []
for name, dct, mo in (('A: named target of a C/I fix ≤30 d, all PRs', tl, False), ('A: same, PRs touching main', tl, True),
                      ('B: lines rewritten by a [fix] ≤30 d, PRs touching main', bl, True),
                      ('control: lines rewritten by a non-fix PR ≤30 d, PRs touching main', blc, True)):
    k1, n1 = rate(early, dct, mo); k2, n2 = rate(late, dct, mo)
    rows.append([name, f'{k1}/{n1} ({pct(k1, n1, 1)})', f'{k2}/{n2} ({pct(k2, n2, 1)})', f'{(k2 / n2) / (k1 / n1):.2f}', f'{fisher(k2, n2 - k2, k1, n1 - k1):.4f}'])
# sources per month for context
fx_early = sum(1 for p in early if p['type'] == 'fix' and touches_main(p)); fx_late = sum(1 for p in P if p['period'] == 'cur' and '2026-09-01' <= p['mergedAt'] and p['type'] == 'fix' and touches_main(p))
nf_early = sum(1 for p in early if p['type'] != 'fix' and touches_main(p)); nf_late = sum(1 for p in P if p['period'] == 'cur' and '2026-09-01' <= p['mergedAt'] and p['type'] != 'fix' and touches_main(p))
write('q2p-sep-oct-vs-before', md(['measure', 'Dec 2024 – Aug 2026 (21 months)', '1 Sep – 30 Oct 2026', 'ratio', 'Fisher p'], rows)
      + f'\nPRs that could do the rewriting (touching main): [fix] {fx_early} in the 21 months, {fx_late} from September to the end of data; non-fix {nf_early} and {nf_late}.\n')
# size-adjusted: same comparison within size bands (method B)
rows = []
for lo, hi in ((0, 50), (50, 200), (200, 1000), (1000, 10**9)):
    e = [p for p in early if lo <= size(p) < hi]; l_ = [p for p in late if lo <= size(p) < hi]
    r = [f'{lo}–{hi if hi < 10**9 else "∞"}']
    for dct in (tl, bl):
        k1, n1 = rate(e, dct, True); k2, n2 = rate(l_, dct, True)
        r += [f'{k1}/{n1} ({pct(k1, n1, 1)})', f'{k2}/{n2} ({pct(k2, n2, 1)})']
    rows.append(r)
write('q2q-sep-oct-by-size', md(['PR size (lines), PRs touching main', 'A before', 'A Sep–Oct', 'B before', 'B Sep–Oct'], rows))
# excluding long-open PRs merged in October
late2 = [p for p in late if days(p['createdAt'], p['mergedAt']) <= 180]; old = [p for p in late if days(p['createdAt'], p['mergedAt']) > 180]
for name, dct in (('A', tl), ('B', bl)):
    print(name, 'Sep-Oct excluding PRs open >180 d:', rate(late2, dct, True), '| only those long-open PRs:', rate(old, dct, True))
# by author class in Sep-Oct
comm = committers(P)
for cl in ('top-2 committers', 'other committers', 'non-committers'):
    print(cl, 'A', rate([p for p in late if aclass(p, comm) == cl], tl, True), 'B', rate([p for p in late if aclass(p, comm) == cl], bl, True),
          '| before: A', rate([p for p in early if aclass(p, comm) == cl], tl, True), 'B', rate([p for p in early if aclass(p, comm) == cl], bl, True))
