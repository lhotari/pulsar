#!/usr/bin/env python3
"""Item 2: for each state-like field (mutable boolean, AtomicBoolean, non-final/AtomicReference CompletableFuture)
of the given classes, find the introducing commit (git log -S<name> --reverse, first-parent, restricted to the file)
and classify by year and by [fix] vs other commit type."""
import collections, json, os, re, subprocess, sys
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import javalib
REPO = '<repo>'
S = sys.argv[1]
files = subprocess.run(['/usr/bin/git', '-C', REPO, 'ls-files', '*.java'], capture_output=True, text=True).stdout.split()
jobs = []
for cls in sys.argv[2:]:
    p = [f for f in files if f.endswith('/' + cls + '.java') and '/src/main/' in f][0]
    m, fl, _ = javalib.metrics(open(os.path.join(REPO, p)).read())
    for d, mods, typ, name, line in fl:
        final = 'final' in mods
        kind = None
        if re.match(r'(boolean|Boolean)\b', typ) and not final: kind = 'bool'
        elif re.match(r'AtomicBoolean\b', typ): kind = 'abool'
        elif 'CompletableFuture' in typ and (not final or 'AtomicReference' in typ): kind = 'future'
        if kind and len(name) > 3:
            jobs.append((cls, p, name, kind, line))
def intro(j):
    cls, p, name, kind, line = j
    out = subprocess.run(['/usr/bin/git', '-C', REPO, 'log', '--first-parent', '--reverse', '--format=%cs\t%h\t%s', '-S' + name, '--', p],
                         capture_output=True, text=True).stdout.split('\n')[0]
    d, h, s = (out.split('\t') + ['', '', ''])[:3]
    return dict(cls=cls, name=name, kind=kind, line=line, date=d, commit=h, subject=s)
with ThreadPoolExecutor(8) as ex:
    res = list(ex.map(intro, jobs))
json.dump(res, open(os.path.join(S, 'data/hs/flagintro.json'), 'w'), indent=1)
FIX = re.compile(r'^\s*\[fix\]|^\s*fix\b|\bfix(es|ed)?\b', re.I)
out = ['| class | state-like fields (flags + futures) | introduced before 2025-12 | introduced 2025-12..2026-08 | introduced 2026-09..2026-11 | of the last-12-month ones: added by a [fix] commit |', '|---|---:|---:|---:|---:|---:|']
tot = collections.Counter()
for cls in sys.argv[2:]:
    r = [x for x in res if x['cls'] == cls]
    a = [x for x in r if x['date'] < '2025-12-01']
    b = [x for x in r if '2025-12-01' <= x['date'] < '2026-09-01']
    c = [x for x in r if x['date'] >= '2026-09-01']
    fx = [x for x in b + c if re.match(r'\s*\[fix\]', x['subject'], re.I)]
    out.append('| %s | %d | %d | %d | %d | %d of %d |' % (cls, len(r), len(a), len(b), len(c), len(fx), len(b) + len(c)))
    tot.update(dict(n=len(r), a=len(a), b=len(b), c=len(c), fx=len(fx)))
out.append('| **total** | %d | %d | %d | %d | %d of %d |' % (tot['n'], tot['a'], tot['b'], tot['c'], tot['fx'], tot['b'] + tot['c']))
open(os.path.join(S, 'findings/hs-flagintro.md'), 'w').write('\n'.join(out) + '\n')
print('\n'.join(out))
for x in sorted(res, key=lambda x: (x['cls'], x['date'])):
    if x['date'] >= '2025-12-01':
        print('%s.%s (%s) %s %s %s' % (x['cls'], x['name'], x['kind'], x['date'], x['commit'], x['subject'][:95]))
