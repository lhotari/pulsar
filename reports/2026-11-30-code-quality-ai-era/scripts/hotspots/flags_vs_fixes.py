#!/usr/bin/env python3
"""Item 2: fix density vs. number of scattered state flags (main files >= 300 LOC), and a table for named classes."""
import json, os, sys, statistics
S = sys.argv[1]
rows = [r for r in json.load(open(os.path.join(S, 'data/hs/hotspots.json')))['rows'] if r['set'] == 'main']
def flags(r): return r['bool_mutable'] + r['atomic_bool'] + r['cf_mutable']
out = []
out.append('| state flags in file (mutable boolean + AtomicBoolean + non-final CompletableFuture fields) | files (>=300 LOC, excl. *Configuration/*Config*) | total LOC | [fix] commit touches, last 12 mo | fix touches per kLOC | files with >=1 fix | median LOC |')
out.append('|---|---:|---:|---:|---:|---:|---:|')
big = [r for r in rows if r['loc'] >= 300 and 'Config' not in os.path.basename(r['path'])]
for lo, hi, lab in ((0, 0, '0'), (1, 2, '1-2'), (3, 5, '3-5'), (6, 99, '6+')):
    g = [r for r in big if lo <= flags(r) <= hi]
    loc = sum(r['loc'] for r in g); fx = sum(r['cur_fix'] for r in g)
    out.append('| %s | %d | %d | %d | %.2f | %d%% | %d |' % (lab, len(g), loc, fx, 1000.0 * fx / loc, round(100.0 * sum(1 for r in g if r['cur_fix']) / len(g)), statistics.median(r['loc'] for r in g)))
out.append('')
out.append('Same, restricted to files of 1000-2500 LOC (size held roughly constant):')
out.append('')
out.append('| flags | files | fix touches per kLOC | mean fix commits per file |')
out.append('|---|---:|---:|---:|')
mid = [r for r in big if 1000 <= r['loc'] <= 2500]
for lo, hi, lab in ((0, 0, '0'), (1, 2, '1-2'), (3, 5, '3-5'), (6, 99, '6+')):
    g = [r for r in mid if lo <= flags(r) <= hi]
    if g:
        loc = sum(r['loc'] for r in g); fx = sum(r['cur_fix'] for r in g)
        out.append('| %s | %d | %.2f | %.1f |' % (lab, len(g), 1000.0 * fx / loc, fx / len(g)))
out.append('')
out.append('| class | LOC | state representation | flags | [fix] commits last 12 mo | per kLOC | [fix] commits prior 12 mo | per kLOC (today LOC) |')
out.append('|---|---:|---|---:|---:|---:|---:|---:|')
names = sys.argv[2:]
for n in names:
    n, _, desc = n.partition('=')
    r = [x for x in rows if os.path.basename(x['path']) == n + '.java'][0]
    out.append('| %s | %d | %s | %d | %d | %.1f | %d | %.1f |' % (n, r['loc'], desc, flags(r), r['cur_fix'], 1000.0 * r['cur_fix'] / r['loc'], r['prev_fix'], 1000.0 * r['prev_fix'] / r['loc']))
open(os.path.join(S, 'findings/hs-flags-vs-fixes.md'), 'w').write('\n'.join(out) + '\n')
print('\n'.join(out))
