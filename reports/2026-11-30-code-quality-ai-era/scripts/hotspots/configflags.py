#!/usr/bin/env python3
"""Item 3: config fields added to ServiceConfiguration per year; for the last 12 months, the introducing commit type."""
import subprocess, sys, os, re, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import javalib
REPO = '<repo>'
S = sys.argv[1]
P = 'pulsar-broker-common/src/main/java/org/apache/pulsar/broker/ServiceConfiguration.java'
def git(*a): return subprocess.run(['/usr/bin/git', '-C', REPO] + list(a), capture_output=True, text=True).stdout
def fields(rev):
    m, fl, _ = javalib.metrics(git('show', rev + ':' + P))
    return {name: typ for d, mods, typ, name, line in fl if 'static' not in mods}
out = []
prev = None
series = []
for d in ('2021-11-30', '2022-11-30', '2023-11-30', '2024-11-30', '2025-11-30', '2026-11-30'):
    rev = git('rev-list', '-1', '--before=%sT23:59:59Z' % d, 'HEAD').strip()
    f = fields(rev)
    b = {k for k, v in f.items() if v in ('boolean', 'Boolean')}
    series.append((d, len(f), len(b), f))
out.append('| snapshot | config fields | boolean fields | added since previous | of which boolean | removed |')
out.append('|---|---:|---:|---:|---:|---:|')
for i, (d, n, nb, f) in enumerate(series):
    if i == 0:
        out.append('| %s | %d | %d | | | |' % (d, n, nb)); continue
    pf = series[i - 1][3]
    add = [k for k in f if k not in pf]; rem = [k for k in pf if k not in f]
    out.append('| %s | %d | %d | %d | %d | %d |' % (d, n, nb, len(add), sum(1 for k in add if f[k] in ('boolean', 'Boolean')), len(rem)))
f, pf = series[-1][3], series[-2][3]
add = [k for k in f if k not in pf]
rows = []
for k in add:
    l = git('log', '--first-parent', '--reverse', '--since=2025-11-30', '--format=%cs\t%h\t%s', '-S' + k, '--', P).split('\n')[0]
    rows.append((k, f[k]) + tuple((l.split('\t') + ['', '', ''])[:3]))
typ = collections.Counter()
for k, t, d, h, s in rows:
    m = re.match(r'\s*\[(\w+)\]', s)
    typ[(m.group(1).lower() if m else 'other', t in ('boolean', 'Boolean'))] += 1
out.append('')
out.append('Fields added 2025-11-30..2026-11-30 by commit type: ' + ', '.join('%s%s: %d' % (k[0], ' (boolean)' if k[1] else ' (non-boolean)', v) for k, v in sorted(typ.items())))
out.append('')
out.append('Boolean fields added in the last 12 months:')
out.append('')
out.append('| field | date | commit | subject |')
out.append('|---|---|---|---|')
for k, t, d, h, s in sorted(rows, key=lambda r: r[2]):
    if t in ('boolean', 'Boolean'):
        out.append('| %s | %s | %s | %s |' % (k, d, h[:10], s[:110]))
open(os.path.join(S, 'findings/hs-configflags.md'), 'w').write('\n'.join(out) + '\n')
print('\n'.join(out))
