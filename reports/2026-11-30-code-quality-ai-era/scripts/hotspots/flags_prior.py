#!/usr/bin/env python3
"""Flags measured at the START of the window (2025-12-01 snapshot) vs [fix] commits in the following 12 months,
to remove the reverse causality (fixes adding flags)."""
import json, os, subprocess, sys, tarfile, statistics
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import javalib
REPO = '<repo>'
S = sys.argv[1]
rev = dict(l.strip().split('=') for l in open(os.path.join(S, 'data/hs/snapshots.txt')))['2025-12-01']
p = subprocess.Popen(['/usr/bin/git', '-C', REPO, 'archive', rev, '--', '*.java'], stdout=subprocess.PIPE)
old = {}
for ti in tarfile.open(fileobj=p.stdout, mode='r|'):
    if ti.isfile() and '/src/main/' in ti.name and ti.name.endswith('.java'):
        pass
    else:
        continue
    # tarfile stream: must read in loop
    old[ti.name] = None
p.wait()
# second pass reading content (stream API requires sequential extract)
p = subprocess.Popen(['/usr/bin/git', '-C', REPO, 'archive', rev, '--', '*.java'], stdout=subprocess.PIPE)
tf = tarfile.open(fileobj=p.stdout, mode='r|')
for ti in tf:
    if ti.isfile() and ti.name in old:
        m, _, _ = javalib.metrics(tf.extractfile(ti).read().decode('utf-8', 'replace'))
        old[ti.name] = m
p.wait()
cur = {r['path']: r for r in json.load(open(os.path.join(S, 'data/hs/hotspots.json')))['rows']}
rows = []
for path, m in old.items():
    if m is None or m['loc'] < 300 or 'Config' in os.path.basename(path) or path.startswith('pulsar-io/'):
        continue
    c = cur.get(path)
    fx = c['cur_fix'] if c else 0
    rows.append((m['bool_mutable'] + m['atomic_bool'] + m['cf_mutable'], m['loc'], fx, path, (c['bool_mutable'] + c['atomic_bool'] + c['cf_mutable']) if c else None))
out = ['| flags at 2025-12-01 | files (>=300 LOC then) | LOC then | [fix] commits in following 12 mo | per kLOC | mean flags gained by 2026-11-30 |', '|---|---:|---:|---:|---:|---:|']
for lo, hi, lab in ((0, 0, '0'), (1, 2, '1-2'), (3, 5, '3-5'), (6, 99, '6+')):
    g = [r for r in rows if lo <= r[0] <= hi]
    loc = sum(r[1] for r in g); fx = sum(r[2] for r in g)
    gain = [r[4] - r[0] for r in g if r[4] is not None]
    out.append('| %s | %d | %d | %d | %.2f | %+.2f |' % (lab, len(g), loc, fx, 1000.0 * fx / loc, sum(gain) / len(gain)))
out.append('')
out.append('Size-controlled (1000-2500 LOC at 2025-12-01):')
out.append('')
out.append('| flags at 2025-12-01 | files | per kLOC | mean fix commits per file |')
out.append('|---|---:|---:|---:|')
for lo, hi, lab in ((0, 0, '0'), (1, 2, '1-2'), (3, 99, '3+')):
    g = [r for r in rows if lo <= r[0] <= hi and 1000 <= r[1] <= 2500]
    loc = sum(r[1] for r in g); fx = sum(r[2] for r in g)
    out.append('| %s | %d | %.2f | %.1f |' % (lab, len(g), 1000.0 * fx / loc, fx / len(g)))
open(os.path.join(S, 'findings/hs-flags-prior.md'), 'w').write('\n'.join(out) + '\n')
print('\n'.join(out))
