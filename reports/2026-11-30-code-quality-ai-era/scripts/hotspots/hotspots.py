#!/usr/bin/env python3
"""Item 1: hotspots. Per main-source java file: commits, [fix] commits, churn in two 12-month windows,
plus size/complexity metrics at HEAD. Writes findings/hs-hotspots.tsv and prints top N.

Commits that touch >= MASS java files are treated as mechanical (migrations) and reported separately.
"""
import collections
import json
import os
import re
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import javalib  # noqa: E402

REPO = '<repo>'
S = sys.argv[1]
MASS = 100
WINDOWS = {'cur': ('2025-11-30', '2026-11-30T23:59:59'), 'prev': ('2024-11-30', '2025-11-30')}
FIX = re.compile(r'^\s*\[fix\]', re.I)
FIXWORD = re.compile(r'\bfix(?:es|ed)?\b', re.I)


def log(since, until):
    out = subprocess.run(['/usr/bin/git', '-C', REPO, 'log', '--first-parent', '--no-renames', '--since', since,
                          '--until', until, '--numstat', '--format=@@%H\t%cs\t%s'], capture_output=True, text=True,
                         check=True).stdout
    commits = []
    cur = None
    for ln in out.split('\n'):
        if ln.startswith('@@'):
            h, d, s = ln[2:].split('\t', 2)
            cur = {'h': h, 'd': d, 's': s, 'files': []}
            commits.append(cur)
        elif ln.strip():
            a, r, p = ln.split('\t', 2)
            if p.endswith('.java'):
                cur['files'].append((p, 0 if a == '-' else int(a), 0 if r == '-' else int(r)))
    return commits


stats = collections.defaultdict(lambda: collections.Counter())
meta = {}
for w, (since, until) in WINDOWS.items():
    commits = log(since, until)
    nmass = 0
    nfix = 0
    for c in commits:
        isfix = bool(FIX.match(c['s']))
        nfix += isfix
        mass = len(c['files']) >= MASS
        nmass += mass
        for p, a, r in c['files']:
            st = stats[p]
            if mass:
                st[w + '_mass'] += 1
                st[w + '_mass_churn'] += a + r
                continue
            st[w + '_commits'] += 1
            st[w + '_churn'] += a + r
            st[w + '_added'] += a
            if isfix:
                st[w + '_fix'] += 1
                st[w + '_fix_churn'] += a + r
            elif FIXWORD.search(c['s']):
                st[w + '_fixword'] += 1
    meta[w] = dict(commits=len(commits), fix=nfix, mass=nmass,
                   mass_list=[(c['h'][:10], c['d'], len(c['files']), c['s'][:90]) for c in commits if len(c['files']) >= MASS])

rows = []
for p in subprocess.run(['/usr/bin/git', '-C', REPO, 'ls-files', '*.java'], capture_output=True, text=True).stdout.split():
    ss = javalib.srcset(p)
    with open(os.path.join(REPO, p), encoding='utf-8', errors='replace') as f:
        m, fl, _ = javalib.metrics(f.read())
    st = stats.get(p, {})
    row = dict(path=p, set=ss, **m)
    for k in ('cur_commits', 'cur_fix', 'cur_fixword', 'cur_churn', 'cur_added', 'cur_fix_churn', 'cur_mass', 'prev_commits', 'prev_fix',
              'prev_churn', 'prev_added'):
        row[k] = st.get(k, 0)
    row['score'] = row['cur_fix'] * row['loc']
    rows.append(row)

json.dump({'meta': meta, 'rows': rows}, open(os.path.join(S, 'data/hs/hotspots.json'), 'w'))
cols = ['path', 'set', 'loc', 'code_lines', 'cur_commits', 'cur_fix', 'cur_churn', 'prev_commits', 'prev_fix', 'prev_churn',
        'branches', 'maxdepth', 'methods', 'fields', 'mutable', 'volatile', 'bool_mutable', 'atomic_bool', 'updaters',
        'locks', 'cf_mutable', 'synchronized', 'score']
with open(os.path.join(S, 'findings/hs-hotspots.tsv'), 'w') as f:
    f.write('\t'.join(cols) + '\n')
    for r in sorted(rows, key=lambda r: -r['score']):
        f.write('\t'.join(str(r[c]) for c in cols) + '\n')

print(json.dumps({k: {kk: vv for kk, vv in v.items() if kk != 'mass_list'} for k, v in meta.items()}))
for w in meta:
    for x in meta[w]['mass_list']:
        print('MASS', w, x)
main = [r for r in rows if r['set'] == 'main']
print('main files', len(main), 'test', sum(1 for r in rows if r['set'] == 'test'), 'other', sum(1 for r in rows if r['set'] == 'other'))
print('%-52s %5s %4s %4s %6s | %4s %4s %6s | %4s %3s %4s %3s %3s %3s %3s %3s %3s %3s' % (
    'file', 'loc', 'cmt', 'fix', 'churn', 'pcmt', 'pfix', 'pchurn', 'br', 'dep', 'meth', 'fld', 'mut', 'vol', 'boo', 'upd', 'lck', 'syn'))
for r in sorted(main, key=lambda r: -r['score'])[:45]:
    print('%-52s %5d %4d %4d %6d | %4d %4d %6d | %4d %3d %4d %3d %3d %3d %3d %3d %3d %3d' % (
        os.path.basename(r['path'])[:-5][:52], r['loc'], r['cur_commits'], r['cur_fix'], r['cur_churn'], r['prev_commits'],
        r['prev_fix'], r['prev_churn'], r['branches'], r['maxdepth'], r['methods'], r['fields'], r['mutable'],
        r['volatile'], r['bool_mutable'] + r['atomic_bool'], r['updaters'], r['locks'], r['synchronized']))
# concentration
tot_fix = sum(r['cur_fix'] for r in main)
srt = sorted(main, key=lambda r: -r['cur_fix'])
for n in (10, 30, 100):
    print('top', n, 'files share of fix-touches', round(sum(r['cur_fix'] for r in srt[:n]) / tot_fix, 3),
          'share of main LOC', round(sum(r['loc'] for r in srt[:n]) / sum(r['loc'] for r in main), 3))
print('main files with >=1 fix commit', sum(1 for r in main if r['cur_fix']), 'of', len(main))
