#!/usr/bin/env python3
"""Q2: fix-on-fix / escaped-defect analysis from (a) manually labelled references and (b) SZZ-style blame."""
import sys, os; sys.path.insert(0, os.path.dirname(__file__))
from common import *
P = load(); comm = committers(P)
byn = {p['number']: p for p in P}
bysha = {p['sha']: p for p in P if p['sha']}
H = json.load(open(f'{S}/data/prstats/history.json'))
HS = H['bysha']; HP = {int(k): v for k, v in H['bypr'].items()}
L = json.load(open(f'{S}/data/prstats/links.json'))
per = {k: [p for p in P if p['period'] == k] for k in ('prev', 'cur')}
fixes = {k: [p for p in per[k] if p['type'] == 'fix'] for k in per}
links_by_src = collections.defaultdict(list)
for l in L: links_by_src[l['src']].append(l)
STRICT = 'CI'; BROAD = 'CIX'

# ---------- T1: reference-based share
def t1row(label, fx):
    n = len(fx)
    def cnt(labs): return sum(1 for p in fx if any(l['label'] in labs for l in links_by_src[p['number']]))
    anyref = sum(1 for p in fx if links_by_src[p['number']])
    return [label, n, f'{anyref} ({pct(anyref, n)})', f'{cnt("C")} ({pct(cnt("C"), n)})', f'{cnt("I")} ({pct(cnt("I"), n)})',
            f'{cnt(STRICT)} ({pct(cnt(STRICT), n, 1)})', f'{cnt(BROAD)} ({pct(cnt(BROAD), n, 1)})', f'{cnt("S")} ({pct(cnt("S"), n)})']
rows = []
for k, name in (('prev', 'prior year'), ('cur', 'window')):
    fx = fixes[k]
    rows.append(t1row(f'{name}: all [fix] PRs', fx))
    rows.append(t1row(f'{name}: [fix] touching main sources', [p for p in fx if touches_main(p)]))
    rows.append(t1row(f'{name}: [fix] test-only files', [p for p in fx if is_test_only(p)]))
    rows.append(t1row(f'{name}: [fix] other (build/docs/deps)', [p for p in fx if not touches_main(p) and not is_test_only(p)]))
write('q2a-ref-share', md(['population', 'n', 'references any earlier merged PR', 'C: target introduced the defect', 'I: target left it incomplete', 'C or I (strict fix-on-earlier-PR)', 'C, I or X (incl. merely exposed)', 'S: sibling/same-pattern fix'], rows))

# ---------- T2: age of the youngest C/I target
BK = [(1, '≤1 d'), (7, '≤7 d'), (30, '≤30 d'), (90, '≤90 d'), (365, '≤365 d'), (10**9, 'any age')]
def youngest(p, labs=STRICT):
    a = [l['age_days'] for l in links_by_src[p['number']] if l['label'] in labs]
    return min(a) if a else None
rows = []
for k, name in (('prev', 'prior year'), ('cur', 'window')):
    fx = fixes[k]; n = len(fx)
    ages = [youngest(p) for p in fx]; ages = [a for a in ages if a is not None]
    rows.append([name + ' (strict C/I)', n, len(ages)] + [f'{sum(1 for a in ages if a <= b)} ({pct(sum(1 for a in ages if a <= b), len(ages))} of linked; {pct(sum(1 for a in ages if a <= b), n, 1)} of all fixes)' for b, _ in BK[:-1]]
                + [f'{sum(1 for a in ages if a > 365)} ({pct(sum(1 for a in ages if a > 365), len(ages))})', f'{q(ages, .5):.1f}'])
    ages = [youngest(p, BROAD) for p in fx]; ages = [a for a in ages if a is not None]
    rows.append([name + ' (broad C/I/X)', n, len(ages)] + [f'{sum(1 for a in ages if a <= b)} ({pct(sum(1 for a in ages if a <= b), len(ages))} of linked; {pct(sum(1 for a in ages if a <= b), n, 1)} of all fixes)' for b, _ in BK[:-1]]
                + [f'{sum(1 for a in ages if a > 365)} ({pct(sum(1 for a in ages if a > 365), len(ages))})', f'{q(ages, .5):.1f}'])
write('q2b-ref-age', md(['period', '[fix] PRs', 'with link'] + [b for _, b in BK[:-1]] + ['>365 d', 'median age (d) of youngest linked target'], rows))

# ---------- T3: per month of the fixing PR
rows = []
for k, months in (('prev', MONTHS_PREV), ('cur', MONTHS_CUR)):
    for m in months:
        fx = [p for p in fixes[k] if p['ym'] == m]; n = len(fx)
        ages = [youngest(p) for p in fx]; ages = [a for a in ages if a is not None]
        ab = [youngest(p, BROAD) for p in fx]; ab = [a for a in ab if a is not None]
        rows.append([m, len([p for p in per[k] if p['ym'] == m]), n, f'{len(ages)} ({pct(len(ages), n)})', f'{sum(1 for a in ages if a <= 30)} ({pct(sum(1 for a in ages if a <= 30), n)})',
                     f'{sum(1 for a in ages if a <= 90)} ({pct(sum(1 for a in ages if a <= 90), n)})', sum(1 for a in ages if a > 365), f'{len(ab)} ({pct(len(ab), n)})'])
write('q2c-ref-monthly-src', md(['month (fix merged)', 'all merged PRs', '[fix] PRs', 'fixes with C/I link to earlier PR', '…target ≤30 d old', '…target ≤90 d old', '…target >365 d old', 'broad (C/I/X)'], rows))

# ---------- T4: escaped-defect rate by month of the TARGET (reference-based)
END = '2026-11-30T00:00:00Z'
tgt_links = collections.defaultdict(list)
for l in L:
    if l['label'] in BROAD: tgt_links[l['tgt']].append(l)
def esc_row(label, ps, months_obs=None):
    n = len(ps)
    def c(days, labs):
        return sum(1 for p in ps if any(l['label'] in labs and l['age_days'] <= days for l in tgt_links[p['number']]))
    multi = sum(1 for p in ps if len({l['src'] for l in tgt_links[p['number']] if l['label'] in STRICT}) >= 2)
    return [label, n, f'{c(30, STRICT)} ({pct(c(30, STRICT), n, 1)})', f'{c(90, STRICT)} ({pct(c(90, STRICT), n, 1)})', f'{c(10**9, STRICT)} ({pct(c(10**9, STRICT), n, 1)})',
            f'{c(90, BROAD)} ({pct(c(90, BROAD), n, 1)})', multi]
HDR = ['PRs merged in', 'n', 'target of a C/I fix within 30 d', 'within 90 d', 'so far (any delay)', 'broad C/I/X within 90 d', 'fixed by ≥2 later PRs']
rows = [esc_row('prior year total', per['prev']), esc_row('window total', per['cur']),
        esc_row('window, merged before 2026-09-01 (≥90 d observed)', [p for p in per['cur'] if p['mergedAt'] < '2026-09-01']),
        esc_row('window, merged before 2026-10-31 (≥30 d observed)', [p for p in per['cur'] if p['mergedAt'] < '2026-10-31'])]
for k, months in (('prev', MONTHS_PREV), ('cur', MONTHS_CUR)):
    for m in months:
        note = ''
        if m == '2026-11': note = ' (30 d and 90 d windows incomplete)'
        elif m in ('2026-09', '2026-10'): note = ' (90 d window incomplete)'
        rows.append(esc_row(m + note, [p for p in per[k] if p['ym'] == m]))
write('q2d-escaped-ref-monthly', md(HDR, rows))
# by type / size / author class of the target (window, merged before 2026-10-31 so 30d window is complete)
obs = [p for p in per['cur'] if p['mergedAt'] < '2026-10-31']
rows = []
for name, f in (('type fix', lambda p: p['type'] == 'fix'), ('type improve', lambda p: p['type'] == 'improve'), ('type feat', lambda p: p['type'] == 'feat'),
                ('touches main src', touches_main), ('test-only', is_test_only), ('other (build/docs/…)', lambda p: not touches_main(p) and not is_test_only(p)),
                ('size <50', lambda p: size(p) < 50), ('size 50–199', lambda p: 50 <= size(p) < 200), ('size 200–999', lambda p: 200 <= size(p) < 1000), ('size ≥1000', lambda p: size(p) >= 1000),
                ('author: top-2 committers', lambda p: aclass(p, comm) == 'top-2 committers'), ('author: other committers', lambda p: aclass(p, comm) == 'other committers'),
                ('author: non-committers', lambda p: aclass(p, comm) == 'non-committers'),
                ('merged <24 h after opening', lambda p: days(p['createdAt'], p['mergedAt']) < 1), ('merged ≥24 h after opening', lambda p: days(p['createdAt'], p['mergedAt']) >= 1),
                ('self-merged', lambda p: p['mergedBy'] == p['author']), ('merged by someone else', lambda p: p['mergedBy'] != p['author'])):
    rows.append(esc_row(name, [p for p in obs if f(p)]))
write('q2e-escaped-ref-by-attribute', md(['window PRs merged before 2026-10-31'] + HDR[1:], rows))

# who fixes: same author?
rows = []
for k in ('prev', 'cur'):
    ls = [l for l in L if l['period'] == k and l['label'] in STRICT and l['tgt'] in byn]
    same = sum(1 for l in ls if byn[l['src']]['author'] == byn[l['tgt']]['author'])
    ttype = collections.Counter(byn[l['tgt']]['type'] for l in ls)
    w = [l for l in ls if l['age_days'] <= 90]
    rows.append([k, len(ls), f'{same} ({pct(same, len(ls))})', f'{ttype["fix"]} ({pct(ttype["fix"], len(ls))})', f'{ttype["improve"]} ({pct(ttype["improve"], len(ls))})',
                 f'{ttype["feat"]} ({pct(ttype["feat"], len(ls))})', f'{q([l["age_days"] for l in ls], .5):.1f}', f'{q([l["age_days"] for l in w], .5):.1f}' if w else '–'])
write('q2f-link-properties', md(['period', 'C/I links whose target is in the 2-year dataset', 'fixer is the target\'s author', 'target was itself a [fix]', 'target [improve]', 'target [feat]', 'median delay (d)', 'median delay of links ≤90 d (d)'], rows))

# ---------- SZZ
def load_szz(name):
    return {int(k): v for k, v in json.load(open(f'{S}/data/prstats/{name}.json')).items()}
def szz_profile(rec, fix_date):
    """returns list of (age_days, nlines, sha) for blamed (deleted/changed) lines"""
    out = []
    for sha, n in rec['del'].items():
        c = HS.get(sha)
        if not c: continue
        out.append(((ts(fix_date) - ts(c['cdate'])).total_seconds() / 86400, n, sha))
    return out
def robust(prof):
    tot = sum(n for _, n, _ in prof)
    return [(a, n, s) for a, n, s in prof if n >= 3 or n >= 0.25 * tot]
def szz_row(label, ps, szz):
    recs = [(p, szz_profile(szz[p['number']], p['mergedAt'])) for p in ps if p['number'] in szz and szz[p['number']]['del']]
    recs = [(p, pr) for p, pr in recs if pr]
    n = len(recs)
    if not n: return [label, 0] + ['–'] * 9
    def any_le(d, rob=True): return sum(1 for p, pr in recs if any(a <= d for a, _, _ in (robust(pr) if rob else pr)))
    def maj_le(d): return sum(1 for p, pr in recs if sum(nl for a, nl, _ in pr if a <= d) > 0.5 * sum(nl for _, nl, _ in pr))
    lw = []
    for p, pr in recs:
        # line-weighted median age
        xs = sorted((a, nl) for a, nl, _ in pr); tot = sum(nl for _, nl in xs); acc = 0
        for a, nl in xs:
            acc += nl
            if acc >= tot / 2: lw.append(a); break
    totl = sum(nl for _, pr in recs for _, nl, _ in pr)
    def lines_le(d): return sum(nl for _, pr in recs for a, nl, _ in pr if a <= d)
    return [label, n, f'{any_le(30)} ({pct(any_le(30), n)})', f'{any_le(90)} ({pct(any_le(90), n)})', f'{any_le(365)} ({pct(any_le(365), n)})',
            f'{maj_le(30)} ({pct(maj_le(30), n)})', f'{maj_le(90)} ({pct(maj_le(90), n)})', f'{maj_le(365)} ({pct(maj_le(365), n)})',
            f'{q(lw, .5):.0f}', f'{pct(lines_le(30), totl)} / {pct(lines_le(90), totl)} / {pct(lines_le(365), totl)}', pct(any_le(30, False), n)]
SH = ['population', 'PRs with blameable changed lines', 'touches a commit ≤30 d old (robust)', '≤90 d', '≤365 d', 'majority of changed lines ≤30 d old', 'majority ≤90 d', 'majority ≤365 d',
      'median of per-PR line-weighted median age (d)', 'share of all changed lines ≤30/≤90/≤365 d', 'any line ≤30 d (not robust)']
szz = load_szz('szz'); szzn = load_szz('szz-noignore'); szc = load_szz('szz-control'); 
rows = []
for k, name in (('prev', 'prior year'), ('cur', 'window')):
    rows.append(szz_row(f'{name}: [fix] PRs (mass-refactor commits ignored)', fixes[k], szz))
    rows.append(szz_row(f'{name}: [fix] PRs (no ignore list)', fixes[k], szzn))
    rows.append(szz_row(f'{name}: control = [improve]/[feat]/[cleanup] PRs (ignored)', [p for p in per[k] if p['type'] in ('improve', 'feat', 'cleanup', 'refactor')], szc))
for name, ms in (('window Dec–Aug', MONTHS_CUR[:9]), ('window Sep–Nov', MONTHS_CUR[9:])):
    rows.append(szz_row(f'{name}: [fix] PRs', [p for p in fixes['cur'] if p['ym'] in ms], szz))
    rows.append(szz_row(f'{name}: control', [p for p in per['cur'] if p['ym'] in ms and p['type'] in ('improve', 'feat', 'cleanup', 'refactor')], szc))
write('q2g-szz-summary', md(SH, rows))
rows = []
for k, months in (('prev', MONTHS_PREV), ('cur', MONTHS_CUR)):
    for m in months:
        r = szz_row(m, [p for p in fixes[k] if p['ym'] == m], szz)
        c = szz_row(m, [p for p in per[k] if p['ym'] == m and p['type'] in ('improve', 'feat', 'cleanup', 'refactor')], szc)
        rows.append(r[:8] + [r[8], c[1], c[2], c[5]])
write('q2h-szz-monthly', md(['month'] + SH[1:9] + ['control PRs', 'control: touches ≤30 d (robust)', 'control: majority ≤30 d'], rows))

# SZZ target-side: PRs merged in month M (touching main) later blamed (robustly) by a fix within 30/90 d
blamed = collections.defaultdict(list)   # target pr -> [(src pr, delay days, nlines)]
for p in fixes['prev'] + fixes['cur']:
    rec = szz.get(p['number'])
    if not rec or not rec['del']: continue
    prof = szz_profile(rec, p['mergedAt']); rb = {s for _, _, s in robust(prof)}
    for a, nl, sha in prof:
        t = bysha.get(sha)
        if t: blamed[t['number']].append((p['number'], a, nl, sha in rb))
def szz_esc_row(label, ps):
    ps = [p for p in ps if touches_main(p)]; n = len(ps)
    def c(d, rob=True): return sum(1 for p in ps if any(a <= d and (r or not rob) for _, a, _, r in blamed[p['number']]))
    both = sum(1 for p in ps if any(a <= 90 and r for _, a, _, r in blamed[p['number']]) and any(l['label'] in STRICT and l['age_days'] <= 90 for l in tgt_links[p['number']]))
    return [label, n, f'{c(30)} ({pct(c(30), n, 1)})', f'{c(90)} ({pct(c(90), n, 1)})', f'{c(10**9)} ({pct(c(10**9), n, 1)})', f'{c(30, False)} ({pct(c(30, False), n, 1)})', f'{both} ({pct(both, n, 1)})']
HDR2 = ['PRs merged in (touching main sources)', 'n', 'lines later rewritten by a [fix] within 30 d (robust)', 'within 90 d', 'so far', 'within 30 d (any line)', 'both SZZ ≤90 d and C/I reference ≤90 d']
rows = [szz_esc_row('prior year total', per['prev']), szz_esc_row('window total', per['cur']),
        szz_esc_row('window, merged before 2026-09-01', [p for p in per['cur'] if p['mergedAt'] < '2026-09-01']),
        szz_esc_row('window, merged before 2026-10-31', [p for p in per['cur'] if p['mergedAt'] < '2026-10-31'])]
for k, months in (('prev', MONTHS_PREV), ('cur', MONTHS_CUR)):
    for m in months:
        rows.append(szz_esc_row(m, [p for p in per[k] if p['ym'] == m]))
write('q2i-escaped-szz-monthly', md(HDR2, rows))
rows = []
for name, f in (('type fix', lambda p: p['type'] == 'fix'), ('type improve', lambda p: p['type'] == 'improve'), ('type feat', lambda p: p['type'] == 'feat'),
                ('size <50', lambda p: size(p) < 50), ('size 50–199', lambda p: 50 <= size(p) < 200), ('size 200–999', lambda p: 200 <= size(p) < 1000), ('size ≥1000', lambda p: size(p) >= 1000),
                ('author: top-2 committers', lambda p: aclass(p, comm) == 'top-2 committers'), ('author: other committers', lambda p: aclass(p, comm) == 'other committers'),
                ('author: non-committers', lambda p: aclass(p, comm) == 'non-committers'),
                ('merged <24 h after opening', lambda p: days(p['createdAt'], p['mergedAt']) < 1), ('merged ≥24 h after opening', lambda p: days(p['createdAt'], p['mergedAt']) >= 1)):
    rows.append(szz_esc_row(name, [p for p in obs if f(p)]))
write('q2j-escaped-szz-by-attribute', md(['window PRs merged before 2026-10-31, touching main'] + HDR2[1:], rows))

# ---------- agreement between the two methods
rows = []
for k in ('prev', 'cur'):
    ls = [l for l in L if l['period'] == k and l['label'] in STRICT and l['tgt'] in byn and touches_main(byn[l['src']]) and touches_main(byn[l['tgt']])
          and l['src'] in szz and szz[l['src']]['del']]
    hit = sum(1 for l in ls if byn[l['tgt']]['sha'] in szz[l['src']]['del'])
    hitn = sum(1 for l in ls if byn[l['tgt']]['sha'] in szzn.get(l['src'], {'del': {}})['del'])
    # reverse: robust SZZ pairs within 90d -> has C/I label?
    pairs = [(t, s) for t, v in blamed.items() for s, a, nl, r in v if r and a <= 90 and byn[s]['period'] == k]
    lab = {(l['src'], l['tgt']): l['label'] for l in L}
    withref = sum(1 for t, s in pairs if lab.get((s, t)) in ('C', 'I'))
    anyref = sum(1 for t, s in pairs if (s, t) in lab)
    rows.append([k, len(ls), f'{hit} ({pct(hit, len(ls))})', f'{hitn} ({pct(hitn, len(ls))})', len(pairs), f'{anyref} ({pct(anyref, len(pairs))})', f'{withref} ({pct(withref, len(pairs))})'])
write('q2k-method-agreement', md(['period', 'C/I links (both PRs touch main, fix has blameable lines)', 'SZZ blames the linked target (ignore list)', '…(no ignore list)',
                                 'robust SZZ pairs (fix → PR ≤90 d older)', '…where the fix body mentions that PR at all', '…labelled C/I'], rows))

# ---------- reverts
rows = []
for k in ('prev', 'cur'):
    ps = per[k]
    t = [p for p in ps if p['type'] == 'revert']
    t2 = [p for p in ps if re.search(r'\brevert', p['title'], re.I)]
    t3 = [p for p in ps if re.search(r'This reverts commit|\breverts? (?:PR )?#\d|\breverts? (?:the )?(?:change|commit)', p['cbody'] + '\n' + re.sub(r'<!--.*?-->', '', p['body'], flags=re.S), re.I)]
    t4 = [p for p in ps if re.search(r'\b(roll\s?back|restore[sd]?)\b', p['title'], re.I)]
    nfix = len(fixes[k]); ci = sum(1 for p in fixes[k] if youngest(p) is not None); ci90 = sum(1 for p in fixes[k] if (youngest(p) or 10**9) <= 90)
    rows.append([k, len(ps), len(t), len(t2), len({p['number'] for p in t2 + t3}), len(t4), ci, ci90, ', '.join('#%d' % p['number'] for p in sorted(set_ for set_ in {p['number']: p for p in t2 + t3}.values()) if True) if False else ', '.join(f'#{n}' for n in sorted({p['number'] for p in t2 + t3}))])
write('q2l-reverts', md(['period', 'merged PRs', '[revert]-typed titles', 'titles containing "revert"', 'title or body/commit says it reverts a change', 'titles with rollback/restore', '[fix] PRs with C/I link to an earlier PR', '…to a PR ≤90 d older', 'revert PR numbers'], rows))
