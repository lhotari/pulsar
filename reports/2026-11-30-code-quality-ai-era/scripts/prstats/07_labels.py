#!/usr/bin/env python3
"""Merge manual labels (data/prstats/labels-*.txt, later lines override earlier) into refs -> data/prstats/links.json.
Labels were assigned by reading every (fix PR -> earlier merged PR) reference context (data/prstats/label-input.txt):
 C causal: target introduced/caused the defect (incl. a test added by target that is flaky/broken, merge skew)
 I incomplete: target was an earlier fix/feature for the same problem that left a gap which src closes ("follow-up", "missed", "still")
 X exposed: target changed timing/environment and surfaced a latent defect; not itself defective
 S sibling: same bug pattern fixed in another place (per-place patching), no causal link
 N (default): context, dependency, stack order, related work
Also reports agreement of the regex pre-classification with the manual labels."""
import sys, os, glob; sys.path.insert(0, os.path.dirname(__file__))
from common import *
R = json.load(open(f'{S}/data/prstats/refs.json'))
lab = {}
for f in sorted(glob.glob(f'{S}/data/prstats/labels-*.txt')):
    for line in open(f):
        line = line.split('#')[0].split()
        if len(line) == 3: lab[(int(line[0]), int(line[1]))] = line[2]
keys = {(r['src'], r['tgt']) for r in R if r['src_type'] == 'fix'}
bad = [k for k in lab if k not in keys]
print('labels:', len(lab), collections.Counter(lab.values()), 'labels without a ref pair:', bad)
out = []
for r in R:
    if r['src_type'] != 'fix': continue
    r = dict(r); r['label'] = lab.get((r['src'], r['tgt']), 'N'); out.append(r)
json.dump(out, open(f'{S}/data/prstats/links.json', 'w'))
cm = collections.Counter((r['cls'], r['label']) for r in out)
rows = [[c] + [cm[(c, l)] for l in 'CIXSN'] for c in ('causal', 'incomplete', 'other')]
write('q2x-regex-vs-manual', md(['regex class \\ manual label', 'C', 'I', 'X', 'S', 'N'], rows))
for per in ('prev', 'cur'):
    rs = [r for r in out if r['period'] == per]
    print(per, 'pairs', len(rs), collections.Counter(r['label'] for r in rs), 'fix PRs with C/I:', len({r['src'] for r in rs if r['label'] in 'CI'}),
          'with C/I/X:', len({r['src'] for r in rs if r['label'] in 'CIX'}))
