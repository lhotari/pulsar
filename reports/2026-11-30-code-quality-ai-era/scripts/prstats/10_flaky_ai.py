#!/usr/bin/env python3
"""Q4 flaky tests, Q5 AI attribution, plus volume-vs-escape correlation and body-length proxy."""
import sys, os; sys.path.insert(0, os.path.dirname(__file__))
from common import *
P = load(); comm = committers(P); byn = {p['number']: p for p in P}; bysha = {p['sha']: p for p in P if p['sha']}
per = {k: [p for p in P if p['period'] == k] for k in ('prev', 'cur')}
L = json.load(open(f'{S}/data/prstats/links.json'))
HS = json.load(open(f'{S}/data/prstats/history.json'))['bysha']
szz = {int(k): v for k, v in json.load(open(f'{S}/data/prstats/szz.json')).items()}

# ---------------- Q4
def body_flaky(p):
    return bool(re.search(r'flak|intermittent|fails? (?:sporadically|occasionally|randomly)|passes only on (?:its )?retry', re.sub(r'<!--.*?-->', '', p['body'], flags=re.S), re.I))
def q4row(label, ps):
    n = len(ps)
    ft = [p for p in ps if p['type'] == 'fix' and p['scopes'][:1] == ['test']]
    fl = [p for p in ps if is_flaky(p)]
    union = {p['number']: p for p in ft + fl}.values()
    u = len(union)
    to = sum(1 for p in union if is_test_only(p)); mn = sum(1 for p in union if touches_main(p))
    oth = u - to - mn
    fl_to = sum(1 for p in fl if is_test_only(p)); fl_mn = sum(1 for p in fl if touches_main(p))
    prod = [p for p in ps if p['type'] == 'fix' and touches_main(p) and p['scopes'][:1] != ['test'] and not is_flaky(p) and body_flaky(p)]
    return [label, n, len(ft), len(fl), f'{u} ({pct(u, n)})', f'{to} ({pct(to, u)})', f'{mn} ({pct(mn, u)})', oth, f'{fl_mn}/{len(fl)}', len(prod)]
H = ['period', 'merged PRs', '[fix][test] PRs', '"flaky" in title or type/flaky-tests label', 'union (test-fix PRs)', '…changing only test code', '…also changing main sources', '…other (build/CI files)',
     'flaky-titled PRs changing main sources', 'product-scoped [fix] PRs (not test-scoped, not flaky-titled) whose body cites a flaky/intermittent test']
rows = [q4row('prior year total', per['prev']), q4row('window total', per['cur'])]
for k, months in (('prev', MONTHS_PREV), ('cur', MONTHS_CUR)):
    for m in months: rows.append(q4row(m, [p for p in per[k] if p['ym'] == m]))
write('q4a-flaky-monthly', md(H, rows))
fl_main = [p for p in per['cur'] if (is_flaky(p) or (p['type'] == 'fix' and p['scopes'][:1] == ['test'])) and touches_main(p)]
write('q4b-testfix-with-main-changes', md(['PR', 'merged', 'title', 'main-source files', 'main lines changed'],
      [[f'#{p["number"]}', p['mergedAt'][:10], p['title'][:110], sum(1 for f in p['files'] if f[3] == 'main'), sum((f[0] or 0) + (f[1] or 0) for f in p['files'] if f[3] == 'main')] for p in sorted(fl_main, key=lambda p: p['mergedAt'])]))

# ---------------- Q5
KINDS = ['coauthor', 'trailer', 'genwith', 'statement', 'mention']
def q5row(label, ps):
    n = len(ps); mk = [ai_markers(p) for p in ps]
    c = collections.Counter(k for m in mk for k in m['kinds'])
    strict = sum(1 for p in ps if ai_strict(p))
    tools = collections.Counter(t for m in mk if m['kinds'] for t in m['tools'])
    return [label, n, f'{strict} ({pct(strict, n, 1)})'] + [c[k] for k in KINDS] + [', '.join(f'{t} {v}' for t, v in tools.most_common()) or '–']
H = ['period', 'merged PRs', 'PRs with an explicit AI-assistance marker', 'Co-authored-by: <AI tool> (commit)', 'Assisted-by / Generated-by trailer', '"Generated with [tool]" footer', 'prose statement of AI assistance', 'tool named only in passing', 'tools named']
rows = [q5row('prior year total', per['prev']), q5row('window total', per['cur'])]
for k, months in (('prev', MONTHS_PREV), ('cur', MONTHS_CUR)):
    for m in months: rows.append(q5row(m, [p for p in per[k] if p['ym'] == m]))
write('q5a-ai-markers-monthly', md(H, rows))
rows = []
for cl in ('top-2 committers', 'other committers', 'non-committers', 'bot'):
    ps = [p for p in per['cur'] if aclass(p, comm) == cl]
    r = q5row(cl, ps); au = {p['author'] for p in ps}; aum = {p['author'] for p in ps if ai_strict(p)}
    rows.append(r[:3] + [f'{len(aum)} of {len(au)}'] + r[3:])
write('q5b-ai-markers-by-class', md(H[:3] + ['authors with ≥1 marked PR'] + H[3:], rows))
rows = []
for m in MONTHS_CUR:
    r = [m]
    for cl in ('top-2 committers', 'other committers', 'non-committers'):
        ps = [p for p in per['cur'] if p['ym'] == m and aclass(p, comm) == cl]; s = sum(1 for p in ps if ai_strict(p))
        r.append(f'{s}/{len(ps)} ({pct(s, len(ps))})')
    rows.append(r)
write('q5c-ai-markers-class-monthly', md(['month', 'top-2 committers', 'other committers', 'non-committers'], rows))

# marked vs unmarked comparisons
tl = collections.defaultdict(list)
for l in L:
    if l['label'] in 'CI': tl[l['tgt']].append(l['age_days'])
blamed = collections.defaultdict(list)
for p in P:
    if p['period'] in ('cur', 'prev') and p['type'] == 'fix' and p['number'] in szz and szz[p['number']]['del']:
        d = szz[p['number']]['del']; tot = sum(d.values())
        for sha, n in d.items():
            t = bysha.get(sha)
            if t and (n >= 3 or n >= .25 * tot):
                blamed[t['number']].append(days(t['mergedAt'], p['mergedAt']))
def cmp_row(label, ps):
    n = len(ps)
    if not n: return [label, 0] + ['–'] * 8
    sz = [size(p) for p in ps]; tt = [days(p['createdAt'], p['mergedAt']) * 24 for p in ps]
    r30 = sum(1 for p in ps if any(a <= 30 for a in tl[p['number']]))
    mn = [p for p in ps if touches_main(p)]; s30 = sum(1 for p in mn if any(a <= 30 for a in blamed[p['number']]))
    fx = sum(1 for p in ps if p['type'] == 'fix')
    return [label, n, int(q(sz, .5)), int(q(sz, .9)), f'{q(tt, .5):.1f}', f'{q(tt, .9):.0f}', pct(fx, n), f'{r30} ({pct(r30, n, 1)})', f'{s30}/{len(mn)} ({pct(s30, len(mn), 1)})']
H = ['group (window PRs merged before 2026-10-31)', 'n', 'median size', 'p90 size', 'median hours to merge', 'p90 hours to merge', '[fix] share', 'target of a C/I fix ≤30 d (reference)', 'lines rewritten by a fix ≤30 d (SZZ, PRs touching main)']
obs = [p for p in per['cur'] if p['mergedAt'] < '2026-10-31' and not p['is_bot']]
rows = [cmp_row('AI-marked (explicit)', [p for p in obs if ai_strict(p)]), cmp_row('unmarked', [p for p in obs if not ai_strict(p)])]
for cl in ('top-2 committers', 'other committers', 'non-committers'):
    rows.append(cmp_row(f'{cl}: AI-marked', [p for p in obs if aclass(p, comm) == cl and ai_strict(p)]))
    rows.append(cmp_row(f'{cl}: unmarked', [p for p in obs if aclass(p, comm) == cl and not ai_strict(p)]))
# within authors who have both marked and unmarked PRs
both = {a for a in {p['author'] for p in obs} if any(ai_strict(p) for p in obs if p['author'] == a) and any(not ai_strict(p) for p in obs if p['author'] == a)}
rows.append(cmp_row(f'authors with both kinds ({len(both)} authors): AI-marked', [p for p in obs if p['author'] in both and ai_strict(p)]))
rows.append(cmp_row(f'authors with both kinds: unmarked', [p for p in obs if p['author'] in both and not ai_strict(p)]))
write('q5d-ai-marked-vs-unmarked', md(H, rows))

# proxy: body length and per-author throughput
def blen(p): return len(re.sub(r'<!--.*?-->', '', p['body'], flags=re.S))
rows = []
for k, months in (('prev', MONTHS_PREV), ('cur', MONTHS_CUR)):
    for m in months:
        ps = [p for p in per[k] if p['ym'] == m and not p['is_bot']]
        r = [m, len(ps), int(q([blen(p) for p in ps], .5))]
        for cl in ('top-2 committers', 'other committers', 'non-committers'):
            v = [blen(p) for p in ps if aclass(p, comm) == cl]
            r.append(int(q(v, .5)) if v else '–')
        t2 = collections.Counter(p['author'] for p in ps if p['author'] in TOP2)
        act = collections.Counter(p['author'] for p in ps)
        r += [max(t2.values()) if t2 else 0, f'{q(list(act.values()), .5):.0f}', sum(1 for v in act.values() if v >= 10)]
        rows.append(r)
write('q5e-proxies-monthly', md(['month', 'non-bot PRs', 'median PR body length (chars)', 'top-2 committers', 'other committers', 'non-committers', 'max PRs merged by one author', 'median PRs per active author', 'authors with ≥10 merged PRs'], rows))

# ---------------- correlation volume vs escaped rate (fully observed months: Dec 2024 .. Oct 2026 for 30 d)
def spearman(x, y):
    def rank(v):
        s = sorted(range(len(v)), key=lambda i: v[i]); r = [0] * len(v); i = 0
        while i < len(s):
            j = i
            while j + 1 < len(s) and v[s[j + 1]] == v[s[i]]: j += 1
            for k in range(i, j + 1): r[s[k]] = (i + j) / 2 + 1
            i = j + 1
        return r
    rx, ry = rank(x), rank(y); n = len(x); mx = sum(rx) / n; my = sum(ry) / n
    num = sum((a - mx) * (b - my) for a, b in zip(rx, ry)); den = (sum((a - mx) ** 2 for a in rx) * sum((b - my) ** 2 for b in ry)) ** .5
    return num / den
months = MONTHS_PREV + MONTHS_CUR[:-1]
vol = []; ref30 = []; szz30 = []
for m in months:
    ps = [p for p in P if p['period'] in ('prev', 'cur') and p['ym'] == m]
    vol.append(len(ps)); ref30.append(sum(1 for p in ps if any(a <= 30 for a in tl[p['number']])) / len(ps))
    mn = [p for p in ps if touches_main(p)]; szz30.append(sum(1 for p in mn if any(a <= 30 for a in blamed[p['number']])) / len(mn))
out = f'Months Dec 2024 .. Oct 2026 (n={len(months)}; the last days of Oct 2026 have <30 d of follow-up).\n\n'
out += md(['pair', 'Spearman rho'], [['monthly merged PRs vs. share later target of a C/I fix ≤30 d (reference)', f'{spearman(vol, ref30):.2f}'],
                                    ['monthly merged PRs vs. share with lines rewritten by a fix ≤30 d (SZZ)', f'{spearman(vol, szz30):.2f}'],
                                    ['window only (Dec 2025 .. Oct 2026, n=11): reference', f'{spearman(vol[12:], ref30[12:]):.2f}'],
                                    ['window only: SZZ', f'{spearman(vol[12:], szz30[12:]):.2f}']])
lo = [i for i, v in enumerate(vol) if v < 100]; hi = [i for i, v in enumerate(vol) if v >= 100]
def pooled(idx, src):
    num = den = 0
    for i in idx:
        ps = [p for p in P if p['period'] in ('prev', 'cur') and p['ym'] == months[i]]
        if src == 'szz': ps = [p for p in ps if touches_main(p)]
        d = tl if src == 'ref' else blamed
        num += sum(1 for p in ps if any(a <= 30 for a in d[p['number']])); den += len(ps)
    return f'{num}/{den} ({pct(num, den, 1)})'
out += '\n' + md(['months', 'n months', 'pooled: target of C/I fix ≤30 d', 'pooled: SZZ rewritten ≤30 d'],
                 [['<100 merged PRs/month', len(lo), pooled(lo, 'ref'), pooled(lo, 'szz')], ['≥100 merged PRs/month', len(hi), pooled(hi, 'ref'), pooled(hi, 'szz')],
                  ['Sep+Oct 2026 (256 and 413 PRs)', 2, pooled([months.index('2026-09'), months.index('2026-10')], 'ref'), pooled([months.index('2026-09'), months.index('2026-10')], 'szz')]])
write('q2m-volume-correlation', out)
