#!/usr/bin/env python3
"""Item 3 (copy claim): for net-new occurrences of a pattern added by commits since SINCE, was there already a
local example (same file at the parent commit / same directory at the month-start snapshot)?
Baseline: the same shares over ALL (commit,file) pairs with added lines in that source set.
Also joins AI-attribution markers from commit message and PR body.
"""
import collections
import json
import os
import re
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import javalib  # noqa: E402
import scan  # noqa: E402

REPO = scan.REPO
S = sys.argv[1]
SINCE = '2026-06-01'
MASS = 100
PATS = {
    'main': ['sync_block', 'is_done', 'is_completed_exc', 'async_hop', 'exec_lambda', 'catch_throwable', 'atomic_boolean',
             'volatile_kw', 'schedule', 'join', 'visible_for_testing'],
    'test': ['get_timeout', 'test_timeout', 'thread_sleep', 'do_answer', 'spy', 'aw_ignore_exc', 'whitebox', 'fieldutils',
             'set_accessible', 'join', 'test_disabled'],
}
AI = re.compile(r'(?i)assisted-by|generated-by|\bclaude\b|\bcodex\b|\bcopilot\b|generated with|\U0001F916|\bai[- ]assist\w*|chatgpt|\bgemini\b|openai|anthropic')
prs = {}
for p in json.load(open(os.path.join(S, 'data/merged-all.json'))):
    oid = (p.get('mergeCommit') or {}).get('oid')
    if oid:
        prs[oid] = p
snaps = {}
for ym in ('2026-06', '2026-07', '2026-08', '2026-09', '2026-10', '2026-11'):
    snaps[ym] = json.load(open(os.path.join(S, 'data/hs/snap-%s-01.json' % ym)))['files']
dirsets = {}
for ym, files in snaps.items():
    d = collections.defaultdict(lambda: collections.Counter())
    for p, m in files.items():
        dn = os.path.dirname(p)
        for k, v in m.items():
            if not k.startswith('_') and v:
                d[dn][k] += 1  # number of files in dir with pattern
    dirsets[ym] = d

cat = subprocess.Popen(['/usr/bin/git', '-C', REPO, 'cat-file', '--batch'], stdin=subprocess.PIPE, stdout=subprocess.PIPE)


def content(rev, path):
    cat.stdin.write(('%s:%s\n' % (rev, path)).encode())
    cat.stdin.flush()
    hdr = cat.stdout.readline().decode()
    if hdr.rstrip().endswith('missing'):
        return None
    size = int(hdr.split()[2])
    data = cat.stdout.read(size)
    cat.stdout.read(1)
    return data.decode('utf-8', 'replace')


log = subprocess.Popen(['/usr/bin/git', '-C', REPO, 'log', '-p', '-U0', '--first-parent', '--no-renames', '--since', SINCE,
                        '--format=@@@%H%x09%P%x09%cs%x09%s%x09%b%x00', '--', '*.java'], stdout=subprocess.PIPE)
raw = log.stdout.read().decode('utf-8', 'replace')
commits = []
for chunk in raw.split('\n@@@'):
    chunk = chunk.lstrip('@')
    head, _, diff = chunk.partition('\x00')
    parts = head.split('\t', 4)
    if len(parts) < 4:
        continue
    h, par, d, subj = parts[:4]
    body = parts[4] if len(parts) > 4 else ''
    files = {}
    cur = None
    for ln in diff.split('\n'):
        if ln.startswith('diff --git'):
            cur = None
        elif ln.startswith('+++ '):
            path = ln[6:] if ln.startswith('+++ b/') else None
            if path:
                cur = files.setdefault(path, [[], []])
        elif ln.startswith('--- '):
            if ln.startswith('--- a/'):
                cur = files.setdefault(ln[6:], [[], []])
        elif cur is not None and ln.startswith('+') and not ln.startswith('+++'):
            cur[0].append(ln[1:])
        elif cur is not None and ln.startswith('-') and not ln.startswith('---'):
            cur[1].append(ln[1:])
    commits.append(dict(h=h, parent=par.split()[0] if par else None, d=d, s=subj, body=body, files=files))
print('commits with java changes since', SINCE, len(commits), file=sys.stderr)

COMMENT = re.compile(r'^\s*(?://|\*|/\*)')


def count(rx, lines):
    return sum(len(rx.findall(l)) for l in lines if not COMMENT.match(l))


events = collections.defaultdict(list)
base = {s: collections.Counter() for s in PATS}
strata = collections.Counter()  # (set, pattern, sizebucket, had, added)
ai_base = [0, 0]


def bucket(loc):
    return '<300' if loc < 300 else ('300-999' if loc < 1000 else '>=1000')

for c in commits:
    if len(c['files']) >= MASS:
        continue
    ym = c['d'][:7]
    snap = snaps[ym]
    dirs = dirsets[ym]
    pr = prs.get(c['h'])
    ai = sorted(set(m.group(0).lower() for m in AI.finditer(c['body'] + '\n' + ((pr or {}).get('body') or ''))))
    ai_base[0] += 1
    ai_base[1] += bool(ai)
    for path, (added, removed) in c['files'].items():
        ss = javalib.srcset(path)
        if ss not in PATS or path.startswith('pulsar-io/') or not added:
            continue
        dn = os.path.dirname(path)
        fm = snap.get(path)
        for k in PATS[ss]:
            # baseline
            base[ss][k + ':touch'] += 1
            infile = bool(fm and fm.get(k))
            indir = dirs[dn].get(k, 0) - (1 if infile else 0) > 0
            if infile:
                base[ss][k + ':file'] += 1
            elif indir:
                base[ss][k + ':dir'] += 1
            rx = scan.NC_C[k]
            net = count(rx, added) - count(rx, removed)
            if fm:  # file existed at month start: stratified add-rate by prior presence and size
                strata[(ss, k, bucket(fm['loc']), infile, net > 0)] += 1
            if net <= 0:
                continue
            old = content(c['parent'], path)
            if old is None:
                nparent = None
            else:
                nc, _, _ = javalib.strip(old)
                nparent = len(rx.findall(nc))
            if nparent:
                cls = 'A_same_file'
            elif indir:
                cls = 'B_same_package'
            else:
                cls = 'C_first_in_package'
            events[(ss, k)].append(dict(h=c['h'][:10], d=c['d'], s=c['s'][:100], path=path, net=net, parent_count=nparent,
                                        newfile=old is None, cls=cls, ai=ai, pr=(pr or {}).get('number')))

json.dump({'%s:%s' % k: v for k, v in events.items()}, open(os.path.join(S, 'data/hs/copytest-events.json'), 'w'))
out = []
out.append('| set | pattern | introducing (commit,file) events | net new occurrences | same file had it (events / occurrences) | '
           'same package had it | first in package | of which in a NEW file | baseline: touched files that already had it | '
           'baseline: package had it | commits | commits with AI marker |')
out.append('|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|')
for (ss, k), ev in sorted(events.items()):
    n = len(ev)
    occ = sum(e['net'] for e in ev)
    def sh(c):
        e = [x for x in ev if x['cls'] == c]
        return '%d%% / %d%%' % (round(100.0 * len(e) / n), round(100.0 * sum(x['net'] for x in e) / occ))
    newf = sum(1 for e in ev if e['newfile'])
    t = base[ss][k + ':touch']
    cs = {}
    for e in ev:
        cs[e['h']] = cs.get(e['h'], False) or bool(e['ai'])
    out.append('| %s | %s | %d | %d | %s | %s | %s | %d%% | %d%% | %d%% | %d | %d (%d%%) |' % (
        ss, k, n, occ, sh('A_same_file'), sh('B_same_package'), sh('C_first_in_package'), round(100.0 * newf / n),
        round(100.0 * base[ss][k + ':file'] / t), round(100.0 * base[ss][k + ':dir'] / t), len(cs), sum(cs.values()),
        round(100.0 * sum(cs.values()) / len(cs))))
out.append('')
out.append('AI-marker base rate over all %d non-mass java commits in window: %d (%d%%)' % (ai_base[0], ai_base[1], round(100.0 * ai_base[1] / ai_base[0])))
out.append('')
out.append('Stratified by file size (files existing at month start): P(commit adds pattern | file touched), file already had pattern vs not')
out.append('')
out.append('| set | pattern | LOC bucket | touches, had | add-rate, had | touches, had not | add-rate, had not | ratio |')
out.append('|---|---|---|---:|---:|---:|---:|---:|')
for ss in PATS:
    for k in PATS[ss]:
        for b in ('<300', '300-999', '>=1000'):
            h1, h0 = strata[(ss, k, b, True, True)], strata[(ss, k, b, True, False)]
            n1, n0 = strata[(ss, k, b, False, True)], strata[(ss, k, b, False, False)]
            if h1 + h0 == 0 or n1 + n0 == 0:
                continue
            rh, rn = h1 / (h1 + h0), n1 / (n1 + n0)
            out.append('| %s | %s | %s | %d | %.1f%% | %d | %.1f%% | %s |' % (ss, k, b, h1 + h0, 100 * rh, n1 + n0, 100 * rn, ('%.1fx' % (rh / rn)) if rn else 'inf'))
open(os.path.join(S, 'findings/hs-copytest.md'), 'w').write('\n'.join(out) + '\n')
print('\n'.join(out))
