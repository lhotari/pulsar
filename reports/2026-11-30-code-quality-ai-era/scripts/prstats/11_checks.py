#!/usr/bin/env python3
"""Robustness checks and small extra numbers quoted in the findings."""
import sys, os, random, math; sys.path.insert(0, os.path.dirname(__file__))
from common import *
P = load(); comm = committers(P); byn = {p['number']: p for p in P}; bysha = {p['sha']: p for p in P if p['sha']}
per = {k: [p for p in P if p['period'] == k] for k in ('prev', 'cur')}
L = json.load(open(f'{S}/data/prstats/links.json'))
szz = {int(k): v for k, v in json.load(open(f'{S}/data/prstats/szz.json')).items()}
random.seed(7)
out = ''
# 1 flaky body sample
def body_flaky_ctx(p):
    b = re.sub(r'<!--.*?-->', '', p['body'], flags=re.S)
    m = re.search(r'flak|intermittent|fails? (?:sporadically|occasionally|randomly)|passes only on (?:its )?retry', b, re.I)
    return ' '.join(b[max(0, m.start() - 110):m.end() + 110].split()) if m else None
prod = [p for p in per['cur'] if p['type'] == 'fix' and touches_main(p) and p['scopes'][:1] != ['test'] and not is_flaky(p) and body_flaky_ctx(p)]
print('== product fixes citing flaky test:', len(prod))
for p in random.sample(prod, 16): print(p['number'], '|', body_flaky_ctx(p))
# 2 size-stratified AI comparison
tl = collections.defaultdict(list)
for l in L:
    if l['label'] in 'CI': tl[l['tgt']].append(l['age_days'])
blamed = collections.defaultdict(list)
for p in P:
    if p['period'] in ('cur', 'prev') and p['type'] == 'fix' and p['number'] in szz and szz[p['number']]['del']:
        d = szz[p['number']]['del']; tot = sum(d.values())
        for sha, n in d.items():
            t = bysha.get(sha)
            if t and (n >= 3 or n >= .25 * tot): blamed[t['number']].append(days(t['mergedAt'], p['mergedAt']))
obs = [p for p in per['cur'] if p['mergedAt'] < '2026-10-31' and not p['is_bot']]
def fisher(a, b, c, d):
    # two-sided Fisher exact p for [[a,b],[c,d]]
    def lc(n, k): return math.lgamma(n + 1) - math.lgamma(k + 1) - math.lgamma(n - k + 1)
    n = a + b + c + d; r1 = a + b; c1 = a + c
    def pr(x): return math.exp(lc(r1, x) + lc(n - r1, c1 - x) - lc(n, c1))
    p0 = pr(a); return sum(pr(x) for x in range(max(0, c1 - (n - r1)), min(r1, c1) + 1) if pr(x) <= p0 * (1 + 1e-9))
rows = []
for lo, hi in ((0, 200), (200, 1000), (1000, 10**9), (0, 10**9)):
    g = [p for p in obs if lo <= size(p) < hi and touches_main(p)]
    m = [p for p in g if ai_strict(p)]; u = [p for p in g if not ai_strict(p)]
    sm = sum(1 for p in m if any(a <= 30 for a in blamed[p['number']])); su = sum(1 for p in u if any(a <= 30 for a in blamed[p['number']]))
    g2 = [p for p in obs if lo <= size(p) < hi]
    m2 = [p for p in g2 if ai_strict(p)]; u2 = [p for p in g2 if not ai_strict(p)]
    rm = sum(1 for p in m2 if any(a <= 30 for a in tl[p['number']])); ru = sum(1 for p in u2 if any(a <= 30 for a in tl[p['number']]))
    rows.append([f'{lo}–{hi if hi < 10**9 else "∞"}', f'{sm}/{len(m)} ({pct(sm, len(m))})', f'{su}/{len(u)} ({pct(su, len(u))})', f'{fisher(sm, len(m) - sm, su, len(u) - su):.2f}',
                 f'{rm}/{len(m2)} ({pct(rm, len(m2))})', f'{ru}/{len(u2)} ({pct(ru, len(u2))})', f'{fisher(rm, len(m2) - rm, ru, len(u2) - ru):.2f}'])
write('q5f-ai-size-stratified', md(['PR size (lines)', 'SZZ ≤30 d: AI-marked', 'SZZ ≤30 d: unmarked', 'Fisher p', 'C/I ref ≤30 d: AI-marked', 'C/I ref ≤30 d: unmarked', 'Fisher p'], rows))
# 3 reverts detail
for k in ('prev', 'cur'):
    for p in per[k]:
        t = re.search(r'\brevert', p['title'], re.I)
        b = re.search(r'This reverts commit|\breverts? (?:PR )?#\d|\breverts? (?:the )?(?:change|commit)', p['cbody'] + '\n' + re.sub(r'<!--.*?-->', '', p['body'], flags=re.S), re.I)
        if t or b:
            print('REVERT', k, p['number'], p['title'][:100], '| title' if t else '', '| body:' + ' '.join((p['cbody'] + p['body'])[max(0, b.start() - 50):b.end() + 60].split()) if b else '')
print('rollback/restore titles (cur):')
for p in per['cur']:
    if re.search(r'\b(roll\s?back|restore[sd]?)\b', p['title'], re.I): print('  ', p['number'], p['title'][:110])
# 4 dep-bump sample
dep = [p for p in per['cur'] if is_depbump(p)]
print('== dep bumps', len(dep))
for p in random.sample(dep, 14): print('  ', p['number'], p['title'][:100])
# 5 old PRs revived
rows = []
for k, months in (('prev', MONTHS_PREV), ('cur', MONTHS_CUR)):
    for m in months:
        ps = [p for p in per[k] if p['ym'] == m]
        old = [p for p in ps if days(p['createdAt'], p['mergedAt']) > 180]; old1 = [p for p in ps if days(p['createdAt'], p['mergedAt']) > 365]
        rows.append([m, len(ps), len(old), len(old1), ', '.join(f'{k} {v}' for k, v in collections.Counter(aclass(p, comm) for p in old).most_common(3)) if old else '–'])
write('q6e-old-prs-merged', md(['month', 'merged PRs', 'opened >180 d before merge', 'opened >365 d before merge', 'author classes of the >180 d ones'], rows))
# 6 confidence intervals for key shares (Wilson)
def wilson(k, n, z=1.96):
    p = k / n; d = 1 + z * z / n; c = p + z * z / (2 * n); h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return f'{100 * (c - h) / d:.1f}–{100 * (c + h) / d:.1f}%'
print('Wilson 95% CI: 227/1151', wilson(227, 1151), '| 65/426', wilson(65, 426), '| 121/1151', wilson(121, 1151), '| 32/426', wilson(32, 426),
      '| 95/1498', wilson(95, 1498), '| 32/725', wilson(32, 725), '| 111/700', wilson(111, 700), '| 30/251', wilson(30, 251), '| 91/990', wilson(91, 990), '| 30/476', wilson(30, 476))
print('Fisher ref-share cur vs prev (227/1151 vs 65/426):', f'{fisher(227, 1151 - 227, 65, 426 - 65):.3f}', '| 30d (121 vs 32):', f'{fisher(121, 1151 - 121, 32, 426 - 32):.3f}',
      '| escaped 30d (95/1498 vs 32/725):', f'{fisher(95, 1498 - 95, 32, 725 - 32):.3f}', '| SZZ30 (111/700 vs 30/251):', f'{fisher(111, 589, 30, 221):.3f}',
      '| SZZ esc (91/990 vs 30/476):', f'{fisher(91, 899, 30, 446):.3f}')
