#!/usr/bin/env python3
"""Extras: naive-keyword AI mention check, add/delete balance of fixes, LOC growth of hot files, 'same pattern' wording."""
import sys, os, subprocess; sys.path.insert(0, os.path.dirname(__file__))
from common import *
R = os.environ['R']
P = load(); per = {k: [p for p in P if p['period'] == k] for k in ('prev', 'cur')}
def git(*a): return subprocess.run(['/usr/bin/git', '-C', R] + list(a), capture_output=True, text=True, errors='replace').stdout
# 1. naive keyword vs strict marker per month
NAIVE = re.compile(r'claude|copilot|codex|cursor|chatgpt|gemini|\bAI\b|\bLLM\b|anthropic|openai', re.I)
NAIVE_NC = re.compile(r'claude|copilot|codex|chatgpt|gemini|\bAI\b|\bLLM\b|anthropic|openai', re.I)
TEMPL = 'If you use an AI coding assistant'
rows = []
for m in MONTHS_CUR:
    ps = [p for p in per['cur'] if p['ym'] == m]
    a = sum(1 for p in ps if NAIVE.search(p['body'])); b = sum(1 for p in ps if NAIVE_NC.search(p['body']))
    c = sum(1 for p in ps if NAIVE_NC.search(p['body'].replace(TEMPL, ''))); t = sum(1 for p in ps if TEMPL in p['body'])
    cur_only = sum(1 for p in ps if re.search(r'cursor', p['body'], re.I))
    rows.append([m, len(ps), a, cur_only, b, t, c, sum(1 for p in ps if ai_strict(p))])
write('q5g-naive-keyword-check', md(['month', 'merged PRs', 'body matches naive AI keyword list incl. "cursor"', 'body contains "cursor" (Pulsar ManagedCursor etc.)', 'naive list without "cursor"',
                                     'body contains the PR-template line "If you use an AI coding assistant, see AGENTS.md"', 'naive list without "cursor" and without the template line', 'explicit AI-assistance marker (this analysis)'], rows))
# 2. add/delete balance in main sources for fix PRs
def bal(ps):
    a = sum((f[0] or 0) for p in ps for f in p['files'] if f[3] == 'main'); d = sum((f[1] or 0) for p in ps for f in p['files'] if f[3] == 'main')
    ta = sum((f[0] or 0) for p in ps for f in p['files'] if f[3] == 'test'); td = sum((f[1] or 0) for p in ps for f in p['files'] if f[3] == 'test')
    per_pr = [sum((f[0] or 0) - (f[1] or 0) for f in p['files'] if f[3] == 'main') for p in ps]
    neg = sum(1 for x in per_pr if x < 0); zero = sum(1 for x in per_pr if x == 0)
    return [len(ps), f'{a:,}', f'{d:,}', f'{a / max(d, 1):.2f}', f'{a - d:+,}', int(q(per_pr, .5)), f'{neg} ({pct(neg, len(ps))})', f'{ta:,}', f'{td:,}', f'{ta / max(a, 1):.2f}']
rows = []
for k, name in (('prev', 'prior year'), ('cur', 'window')):
    fx = [p for p in per[k] if p['type'] == 'fix' and touches_main(p)]
    rows.append([f'{name}: [fix] PRs touching main'] + bal(fx))
    rows.append([f'{name}: [improve] PRs touching main'] + bal([p for p in per[k] if p['type'] == 'improve' and touches_main(p)]))
for name, ms in (('window Dec–Aug', MONTHS_CUR[:9]), ('window Sep–Nov', MONTHS_CUR[9:])):
    rows.append([f'{name}: [fix] PRs touching main'] + bal([p for p in per['cur'] if p['type'] == 'fix' and touches_main(p) and p['ym'] in ms]))
write('q2n-fix-add-delete-balance', md(['population', 'n', 'main-source lines added', 'deleted', 'add/delete ratio', 'net main lines', 'median net main lines per PR', 'PRs that shrink main sources',
                                        'test lines added', 'test lines deleted', 'test lines added per main line added'], rows))
# 3. LOC growth of the hot files
base = git('rev-list', '-1', '--before=2025-11-30T00:00:00Z', 'HEAD').strip()
base_prev = git('rev-list', '-1', '--before=2024-11-30T00:00:00Z', 'HEAD').strip()
cl = json.load(open(f'{S}/data/prstats/clusters.json'))
rows = []
for c in cl:
    if c['kind'] != 'file' or int(c['id'][1:]) > 15: continue
    f = c['file']
    def loc(rev):
        o = subprocess.run(['/usr/bin/git', '-C', R, 'show', f'{rev}:{f}'], capture_output=True)
        return o.stdout.count(b'\n') if o.returncode == 0 else None
    l0, l1, l2 = loc(base_prev), loc(base), loc('HEAD')
    rows.append([c['id'], f.rsplit('/', 1)[-1], l0 or '–', l1 or '–', l2, f'{(l1 - l0) * 100 / l0:+.1f}%' if l0 and l1 else '–', f'{(l2 - l1) * 100 / l1:+.1f}%' if l1 else '–', len(c['prs'])])
write('q3d-hot-file-loc-growth', md(['id', 'class', 'LOC 2024-11-30', 'LOC 2025-11-30', 'LOC HEAD (2026-11-29)', 'growth prior year', 'growth in window', 'window [fix] PRs'], rows))
print('base commits', base_prev[:10], base[:10])
# 4. 'same pattern' wording
PAT = re.compile(r'same (?:pattern|class of|kind of|bug|race|root cause|problem|issue|mistake|flaw)|copied (?:the|this|that|from)|copy[- ]paste|copies of|sibling|counterpart|same fix|also (?:affects|present in|exists in)|other (?:call sites|callers|places|paths) (?:have|had|share)', re.I)
rows = []
for k, name in (('prev', 'prior year'), ('cur', 'window')):
    fx = [p for p in per[k] if p['type'] == 'fix']
    hit = [p for p in fx if PAT.search(re.sub(r'<!--.*?-->', '', p['body'], flags=re.S))]
    rows.append([name, len(fx), f'{len(hit)} ({pct(len(hit), len(fx), 1)})'])
write('q3e-same-pattern-wording', md(['period', '[fix] PRs', 'body says the bug shares a pattern with / was copied from other code'], rows))
# 5. decomposition of hot-file growth by PR type (window)
rows = []
for c in cl:
    if c['kind'] != 'file' or int(c['id'][1:]) > 15: continue
    f = c['file']; net = collections.Counter(); n = collections.Counter()
    for p in per['cur']:
        for a, d, path, cat in p['files']:
            if path == f:
                t = p['type'] if p['type'] in ('fix', 'improve', 'feat') else 'other'
                net[t] += (a or 0) - (d or 0); n[t] += 1
    tot = sum(net.values())
    rows.append([c['id'], f.rsplit('/', 1)[-1], f'{tot:+}', f'{net["fix"]:+} ({n["fix"]} PRs)', f'{net["improve"]:+} ({n["improve"]})', f'{net["feat"]:+} ({n["feat"]})', f'{net["other"]:+} ({n["other"]})', pct(net['fix'], tot) if tot > 0 else '–'])
write('q3f-hot-file-growth-by-type', md(['id', 'class', 'net lines in window', 'from [fix] PRs', 'from [improve]', 'from [feat]', 'other', 'fix share of net growth'], rows))
# 6. summary numbers
for k in ('prev', 'cur'):
    ps = per[k]; n = len(ps)
    pf = sum(1 for p in ps if p['type'] == 'fix' and touches_main(p)); tf = sum(1 for p in ps if p['type'] == 'fix' and is_test_only(p))
    sec = sum(1 for p in ps if p['type'] == 'fix' and p['scopes'][:1] == ['sec'])
    print(k, n, 'fix touching main', pf, pct(pf, n), '| fix test-only', tf, pct(tf, n), '| fix sec', sec, '| fix total', sum(1 for p in ps if p['type'] == 'fix'))
