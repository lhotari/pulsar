#!/usr/bin/env python3
"""Q1: volume, churn, size, type/scope mix, categories, authorship concentration. Q6: time to merge."""
import sys, os; sys.path.insert(0, os.path.dirname(__file__))
from common import *
P = load(); comm = committers(P)
per = {'cur': [p for p in P if p['period'] == 'cur'], 'prev': [p for p in P if p['period'] == 'prev']}

def shape_row(label, ps):
    n = len(ps)
    if not n: return [label] + ['–'] * 9
    sz = [size(p) for p in ps]
    return [label, n, f'{sum(sz):,}', f'{sum(p["additions"] for p in ps):,}', f'{sum(p["deletions"] for p in ps):,}',
            int(q(sz, .5)), int(q(sz, .9)), int(q(sz, .99)), int(q([p['changedFiles'] for p in ps], .5)),
            sum(1 for s in sz if s > 1000)]
H = ['period', 'merged PRs', 'churn (add+del)', 'additions', 'deletions', 'median size', 'p90 size', 'p99 size', 'median files', 'PRs >1000 lines']
rows = [shape_row('prior year total', per['prev']), shape_row('window total', per['cur'])]
for k, months in (('prev', MONTHS_PREV), ('cur', MONTHS_CUR)):
    for m in months:
        rows.append(shape_row(m, [p for p in per[k] if p['ym'] == m]))
write('q1a-volume-size', md(H, rows))

# type mix
types = ['fix', 'improve', 'feat', 'cleanup', 'revert', 'other']
def tnorm(p): return p['type'] if p['type'] in types else 'other'
def mixrow(label, ps):
    c = collections.Counter(tnorm(p) for p in ps); n = len(ps)
    return [label, n] + [f'{c[t]} ({pct(c[t], n)})' for t in types]
rows = [mixrow('prior year total', per['prev']), mixrow('window total', per['cur'])]
for k, months in (('prev', MONTHS_PREV), ('cur', MONTHS_CUR)):
    for m in months:
        rows.append(mixrow(m, [p for p in per[k] if p['ym'] == m]))
write('q1b-type-mix', md(['period', 'n'] + types, rows))

# scope mix (first scope tag)
SC = {'metadata': 'meta', 'managed-ledger': 'ml', 'functions': 'fn', 'bookkeeper': 'bk', 'client-v5': 'client'}
def scope(p):
    s = p['scopes'][0] if p['scopes'] else '(none)'
    return SC.get(s, s)
allsc = collections.Counter(scope(p) for p in per['cur'])
top = [s for s, _ in allsc.most_common(14)]
def scrow(label, ps):
    c = collections.Counter(scope(p) for p in ps); n = len(ps)
    return [label, n] + [f'{c[s]} ({pct(c[s], n)})' for s in top] + [n - sum(c[s] for s in top)]
rows = [scrow('prior year total', per['prev']), scrow('window total', per['cur'])]
for m in MONTHS_CUR: rows.append(scrow(m, [p for p in per['cur'] if p['ym'] == m]))
write('q1c-scope-mix', md(['period', 'n'] + top + ['rest'], rows))
# type x scope for window
rows = []
for s in top:
    ps = [p for p in per['cur'] if scope(p) == s]; c = collections.Counter(tnorm(p) for p in ps)
    rows.append([s, len(ps)] + [c[t] for t in types])
write('q1c2-type-by-scope-window', md(['scope', 'n'] + types, rows))

# categories
def catrow(label, ps):
    n = len(ps)
    to = sum(1 for p in ps if is_test_only(p)); fl = sum(1 for p in ps if is_flaky(p))
    ts_ = sum(1 for p in ps if 'test' in p['scopes'][:1])
    dep = sum(1 for p in ps if is_depbump(p))
    bo = sum(1 for p in ps if cats(p) and set(cats(p)) <= {'build'})
    bs = sum(1 for p in ps if p['scopes'][:1] and p['scopes'][0] in ('build', 'ci'))
    do = sum(1 for p in ps if cats(p) and set(cats(p)) <= {'docs'})
    mn = sum(1 for p in ps if touches_main(p))
    mt = sum(1 for p in ps if touches_main(p) and cats(p).get('test', 0))
    return [label, n] + [f'{x} ({pct(x, n)})' for x in (ts_, to, fl, dep, bs, bo, do, mn, mt)]
H = ['period', 'n', '[..][test] scope', 'test-only files', 'flaky (title/label)', 'dependency bump', '[build]/[ci] scope', 'build-files only', 'docs-only', 'touches main src', 'main + test']
rows = [catrow('prior year total', per['prev']), catrow('window total', per['cur'])]
for k, months in (('prev', MONTHS_PREV), ('cur', MONTHS_CUR)):
    for m in months:
        rows.append(catrow(m, [p for p in per[k] if p['ym'] == m]))
write('q1d-categories', md(H, rows))

# authorship
def authrow(label, ps):
    n = len(ps); c = collections.Counter(p['author'] for p in ps)
    top2 = sum(c[a] for a in TOP2); t2any = sum(v for _, v in c.most_common(2)); t10 = sum(v for _, v in c.most_common(10))
    cl = collections.Counter(aclass(p, comm) for p in ps)
    ch = collections.Counter(); 
    for p in ps: ch[aclass(p, comm)] += size(p)
    tot = sum(ch.values())
    return [label, n, len(c), f'{top2} ({pct(top2, n)})', pct(t2any, n), pct(t10, n),
            f'{cl["other committers"]} ({pct(cl["other committers"], n)})', f'{cl["non-committers"]} ({pct(cl["non-committers"], n)})',
            f'{cl["bot"]}', pct(ch['top-2 committers'], tot), len({p['author'] for p in ps if aclass(p, comm) == 'non-committers'})]
H = ['period', 'n', 'distinct authors', 'by the two top committers (merlimat+lhotari)', 'top-2 of that period', 'top-10 share', 'other committers', 'non-committers', 'bot', 'top-2 committers share of churn', 'distinct non-committer authors']
rows = [authrow('prior year total', per['prev']), authrow('window total', per['cur'])]
for k, months in (('prev', MONTHS_PREV), ('cur', MONTHS_CUR)):
    for m in months:
        rows.append(authrow(m, [p for p in per[k] if p['ym'] == m]))
write('q1e-authorship', md(H, rows))
for k in ('prev', 'cur'):
    c = collections.Counter(p['author'] for p in per[k])
    print(k, 'top authors', c.most_common(12), 'committer set size', len(comm))
    c2 = collections.Counter(p['author'] for p in per[k] if p['author'] in TOP2); print(c2)
# who merges
rows = []
for k in ('prev', 'cur'):
    ps = per[k]; n = len(ps); c = collections.Counter(p['mergedBy'] for p in ps)
    self_ = sum(1 for p in ps if p['mergedBy'] == p['author'])
    rows.append([k, n, len(c), pct(sum(c[a] for a in TOP2), n), pct(sum(v for _, v in c.most_common(4)), n), f'{self_} ({pct(self_, n)})',
                 pct(sum(1 for p in ps if p['mergedBy'] == p['author'] and p['author'] in TOP2), max(1, sum(1 for p in ps if p['author'] in TOP2)))])
write('q1f-mergers', md(['period', 'n', 'distinct mergers', 'merged by the two top committers', 'merged by top-4 mergers', 'self-merged (author == mergedBy)', 'self-merged share of top-2 authored PRs'], rows))
rows = []
for m in MONTHS_CUR:
    ps = [p for p in per['cur'] if p['ym'] == m]; n = len(ps)
    self_ = sum(1 for p in ps if p['mergedBy'] == p['author'])
    rows.append([m, n, len({p['mergedBy'] for p in ps}), pct(sum(1 for p in ps if p['mergedBy'] in TOP2), n), f'{self_} ({pct(self_, n)})'])
write('q1g-mergers-monthly', md(['month', 'n', 'distinct mergers', 'merged by the two top committers', 'self-merged'], rows))

# Q6 time to merge (createdAt -> mergedAt), hours
def ttm(p): return days(p['createdAt'], p['mergedAt']) * 24
def ttmrow(label, ps):
    if not ps: return [label, 0] + ['–'] * 6
    v = [ttm(p) for p in ps]; n = len(v)
    return [label, n, f'{q(v, .25):.1f}', f'{q(v, .5):.1f}', f'{q(v, .75):.1f}', f'{q(v, .9):.0f}',
            pct(sum(1 for x in v if x < 1), n), pct(sum(1 for x in v if x < 24), n), pct(sum(1 for x in v if x > 24 * 7), n), pct(sum(1 for x in v if x > 24 * 30), n)]
H = ['group', 'n', 'p25 h', 'median h', 'p75 h', 'p90 h', '<1 h', '<24 h', '>7 d', '>30 d']
rows = [ttmrow('prior year total', per['prev']), ttmrow('window total', per['cur'])]
for k, months in (('prev', MONTHS_PREV), ('cur', MONTHS_CUR)):
    for m in months:
        rows.append(ttmrow(m, [p for p in per[k] if p['ym'] == m]))
write('q6a-ttm-monthly', md(H, rows))
rows = []
for k in ('prev', 'cur'):
    for cl in ('top-2 committers', 'other committers', 'non-committers', 'bot'):
        rows.append(ttmrow(f'{k} / {cl}', [p for p in per[k] if aclass(p, comm) == cl]))
for half, ms in (('window Dec–Aug', MONTHS_CUR[:9]), ('window Sep–Nov', MONTHS_CUR[9:])):
    for cl in ('top-2 committers', 'other committers', 'non-committers'):
        rows.append(ttmrow(f'{half} / {cl}', [p for p in per['cur'] if p['ym'] in ms and aclass(p, comm) == cl]))
write('q6b-ttm-by-class', md(H, rows))
rows = []
for m in MONTHS_CUR:
    r = [m]
    for cl in ('top-2 committers', 'other committers', 'non-committers'):
        v = [ttm(p) for p in per['cur'] if p['ym'] == m and aclass(p, comm) == cl]
        r += [len(v), f'{q(v, .5):.1f}' if v else '–', f'{q(v, .9):.0f}' if v else '–']
    rows.append(r)
write('q6c-ttm-class-monthly', md(['month', 'top-2 n', 'top-2 median h', 'top-2 p90 h', 'other comm. n', 'other comm. median h', 'other comm. p90 h', 'non-comm. n', 'non-comm. median h', 'non-comm. p90 h'], rows))
# size vs ttm
rows = []
for lo, hi in ((0, 10), (10, 50), (50, 200), (200, 1000), (1000, 10**9)):
    ps = [p for p in per['cur'] if lo <= size(p) < hi]
    rows.append(ttmrow(f'window size {lo}–{hi if hi < 10**9 else "∞"}', ps))
write('q6d-ttm-by-size', md(H, rows))
