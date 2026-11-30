#!/usr/bin/env python3
"""Full-history map: PR number -> merge commit on master (sha, committer date, subject), from '(#N)' subject suffix.
Also list 'huge' commits (>=150 files) for git blame --ignore-revs. Output data/prstats/history.json, ignore-revs.txt"""
import subprocess, json, re, os, collections
S = os.environ['S']; R = os.environ['R']
out = subprocess.run(['/usr/bin/git', '-C', R, 'log', '--format=%x1e%H%x1f%cI%x1f%s%x1f', '--shortstat', 'HEAD'],
                     capture_output=True, text=True, check=True).stdout
hist = {}; allc = {}; big = []
for rec in out.split('\x1e')[1:]:
    sha, cdate, subj, tail = rec.split('\x1f')
    m = re.search(r'(\d+) files? changed', tail); nf = int(m.group(1)) if m else 0
    allc[sha] = dict(cdate=cdate, subject=subj, nfiles=nf)
    m = re.search(r'\(#(\d+)\)\s*$', subj)
    if m:
        hist.setdefault(int(m.group(1)), dict(sha=sha, cdate=cdate, subject=subj, nfiles=nf))
    if nf >= 150: big.append((sha, cdate, nf, subj))
json.dump(dict(bypr=hist, bysha=allc), open(f'{S}/data/prstats/history.json', 'w'))
open(f'{S}/data/prstats/ignore-revs.txt', 'w').write(''.join(f'{s}\n' for s, *_ in big))
print(len(allc), 'commits', len(hist), 'PR-numbered', len(big), 'commits with >=150 files')
for s, d, n, sub in big:
    if d >= '2023': print(d[:10], n, s[:10], sub[:100])
