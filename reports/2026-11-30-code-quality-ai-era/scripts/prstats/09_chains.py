#!/usr/bin/env python3
"""Q3: chains/clusters. (a) connected components of the labelled reference graph (edges C/I/X/S from a [fix] PR to an
earlier merged PR); (b) main-source files touched by >=4 [fix] PRs in the window; (c) test classes named in >=3 flaky-fix
titles. Writes findings/prstats-tables/q3*.md and data/prstats/clusters.json."""
import sys, os, subprocess; sys.path.insert(0, os.path.dirname(__file__))
from common import *
R = os.environ['R']
P = load(); byn = {p['number']: p for p in P}
HP = {int(k): v for k, v in json.load(open(f'{S}/data/prstats/history.json'))['bypr'].items()}
L = [l for l in json.load(open(f'{S}/data/prstats/links.json')) if l['label'] in 'CIXS']
def title(n): return byn[n]['title'] if n in byn else re.sub(r'\s*\(#\d+\)\s*$', '', HP[n]['subject'])
def date(n): return (byn[n]['mergedAt'] if n in byn else HP[n]['cdate'])[:10]
def short(s, k=95): return s if len(s) <= k else s[:k - 1] + '…'
# ---- (a) components
adj = collections.defaultdict(set)
for l in L: adj[l['src']].add(l['tgt']); adj[l['tgt']].add(l['src'])
seen = set(); comps = []
for n in adj:
    if n in seen: continue
    st = [n]; comp = set()
    while st:
        x = st.pop()
        if x in comp: continue
        comp.add(x); st.extend(adj[x] - comp)
    seen |= comp; comps.append(comp)
def depth(comp):
    # longest path following src->tgt edges (DAG by merge date)
    out = collections.defaultdict(set)
    for l in L:
        if l['src'] in comp: out[l['src']].add(l['tgt'])
    memo = {}
    def d(x):
        if x not in memo: memo[x] = 1 + max((d(y) for y in out[x]), default=0)
        return memo[x]
    return max(d(x) for x in comp)
def mainfiles(comp):
    c = collections.Counter()
    for n in comp:
        if n in byn and byn[n]['files']:
            for f in byn[n]['files']:
                if f[3] in ('main', 'test') and f[2].endswith('.java'): c[f[2].rsplit('/', 1)[-1][:-5]] += 1
    return c
comps = [c for c in comps if any(n in byn and byn[n]['period'] == 'cur' for n in c)]
comps.sort(key=lambda c: (-sum(1 for n in c if n in byn and byn[n]['period'] == 'cur' and byn[n]['type'] == 'fix'), -len(c)))
print('components with a window PR:', len(comps), 'size dist:', sorted(collections.Counter(len(c) for c in comps).items()))
clusters = []
txt = ''
for i, c in enumerate(comps[:22], 1):
    mf = mainfiles(c).most_common(4)
    nfix = sum(1 for n in c if n in byn and byn[n]['period'] == 'cur' and byn[n]['type'] == 'fix')
    span = (min(date(n) for n in c), max(date(n) for n in c))
    txt += f'\n**R{i}. {len(c)} PRs ({nfix} window fixes), chain depth {depth(c)}, {span[0]} → {span[1]}; classes most touched: {", ".join(f"{k} ({v})" for k, v in mf)}**\n\n'
    rows = []
    for n in sorted(c, key=date):
        ed = sorted((l['tgt'], l['label']) for l in L if l['src'] == n)
        rows.append([f'#{n}', date(n), short(title(n)), ', '.join(f'{lab}→#{t}' for t, lab in ed) or '–'])
    txt += md(['PR', 'merged', 'title', 'labelled links to earlier PRs'], rows)
    clusters.append(dict(kind='reference', id=f'R{i}', prs=sorted(c), classes=mf, depth=depth(c),
                         edges=[(l['src'], l['tgt'], l['label']) for l in L if l['src'] in c]))
write('q3a-reference-components', txt)
# summary of component sizes
rows = [[k, v] for k, v in sorted(collections.Counter(len(c) for c in comps).items())]
write('q3a0-component-sizes', md(['PRs in component', 'components'], rows))

# ---- (b) same-file clusters
cur = [p for p in P if p['period'] == 'cur']
fx = [p for p in cur if p['type'] == 'fix']
byfile = collections.defaultdict(list); allbyfile = collections.defaultdict(list)
for p in cur:
    for a, d, f, cat in p['files'] or []:
        if cat == 'main' and f.endswith('.java'):
            allbyfile[f].append(p)
            if p['type'] == 'fix': byfile[f].append((p, (a or 0) + (d or 0)))
ci = {(l['src'], l['tgt']) for l in L if l['label'] in 'CI'}
def loc(f):
    try: return sum(1 for _ in open(os.path.join(R, f), errors='replace'))
    except OSError: return None
files = sorted(byfile.items(), key=lambda kv: -len(kv[1]))
n4 = [f for f, v in files if len(v) >= 4]
print('main-source .java files touched by >=4 window [fix] PRs:', len(n4), '; by >=10:', sum(1 for f, v in files if len(v) >= 10))
rows = []; det = ''
for i, (f, v) in enumerate(files[:25], 1):
    prs = sorted(v, key=lambda x: x[0]['mergedAt'])
    nums = {p['number'] for p, _ in prs}
    intra = sum(1 for s, t in ci if s in nums and t in nums)
    back = len({s for s, t in ci if s in nums})
    l_ = loc(f); months = collections.Counter(p['ym'] for p, _ in prs)
    sepnov = sum(months[m] for m in MONTHS_CUR[9:])
    rows.append([f'F{i}', f.rsplit('/', 1)[-1], len(prs), len(allbyfile[f]), len({p['author'] for p, _ in prs}), sum(ch for _, ch in prs), l_ or '–',
                 f'{len(prs) * 1000 / l_:.1f}' if l_ else '–', sepnov, back, intra])
    det += f'\n**F{i}. `{f}` — {len(prs)} window [fix] PRs**\n\n' + md(['PR', 'merged', 'title', 'lines changed in this file'],
        [[f'#{p["number"]}', p['mergedAt'][:10], short(p['title']), ch] for p, ch in prs])
    clusters.append(dict(kind='file', id=f'F{i}', file=f, prs=[p['number'] for p, _ in prs]))
write('q3b-file-clusters', md(['id', 'class', '[fix] PRs in window', 'all PRs in window', 'distinct fix authors', 'fix churn in file (lines)', 'file LOC at HEAD', 'fix PRs per KLOC',
                               'of which merged Sep–Nov 2026', 'fix PRs with a C/I link to an earlier PR', 'C/I links between two fixes of this file'], rows))
write('q3b-file-clusters-detail', det)
# prior-year comparison for the same files
prevfx = [p for p in P if p['period'] == 'prev' and p['type'] == 'fix']
pf = collections.Counter()
for p in prevfx:
    for a, d, f, cat in p['files'] or []:
        if cat == 'main' and f.endswith('.java'): pf[f] += 1
rows = [[f.rsplit('/', 1)[-1], len(v), pf[f]] for f, v in files[:25]]
write('q3b2-file-clusters-prev', md(['class', 'window [fix] PRs', 'prior-year [fix] PRs'], rows))
tot_fix_main = sum(1 for p in fx if touches_main(p))
top10 = set()
for f, v in files[:10]: top10 |= {p['number'] for p, _ in v}
top25 = set()
for f, v in files[:25]: top25 |= {p['number'] for p, _ in v}
print(f'fix PRs touching main: {tot_fix_main}; touching a top-10 file: {len(top10)} ({pct(len(top10), tot_fix_main)}); top-25: {len(top25)} ({pct(len(top25), tot_fix_main)})')
print('distinct main .java files touched by window fixes:', len(byfile))

# ---- (c) flaky test classes
fl = [p for p in P if p['period'] in ('cur', 'prev') and p['type'] == 'fix' and (is_flaky(p) or 'test' in p['scopes'][:1])]
bycls = collections.defaultdict(list)
for p in fl:
    for cls in set(re.findall(r'\b([A-Z][A-Za-z0-9_]*Tests?(?:Base)?)\b', p['title'])):
        bycls[cls].append(p)
rows = []; det = ''
top = sorted(bycls.items(), key=lambda kv: -sum(1 for p in kv[1] if p['period'] == 'cur'))
for i, (cls, ps) in enumerate([x for x in top if sum(1 for p in x[1] if p['period'] == 'cur') >= 3][:20], 1):
    ps = sorted(ps, key=lambda p: p['mergedAt']); cu = [p for p in ps if p['period'] == 'cur']
    rows.append([f'T{i}', cls, len(cu), len(ps) - len(cu), sum(1 for p in cu if touches_main(p)), ', '.join(f'#{p["number"]} ({p["mergedAt"][:10]})' for p in cu)])
    clusters.append(dict(kind='testclass', id=f'T{i}', cls=cls, prs=[p['number'] for p in ps]))
write('q3c-flaky-test-classes', md(['id', 'test class named in title', 'window fix PRs', 'prior-year fix PRs', 'of window PRs, also changing main sources', 'window PRs'], rows))
json.dump(clusters, open(f'{S}/data/prstats/clusters.json', 'w'), indent=1)
