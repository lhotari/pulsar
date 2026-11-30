#!/usr/bin/env python3
"""Dump master first-parent git log (since 2024-11-01) with bodies and numstat to JSON.
Output: data/prstats/gitlog.json  list of {sha,parents,adate,cdate,an,subject,body,files:[(add,del,path)],pr}
"""
import subprocess, json, re, sys, os
S = os.environ['S']; R = os.environ['R']
SEP = '\x1e'; F = '\x1f'
fmt = SEP + F.join(['%H', '%P', '%aI', '%cI', '%an', '%s', '%b']) + F
out = subprocess.run(['/usr/bin/git', '-C', R, 'log', '--since=2024-11-01', '--numstat', '-M', '--format=' + fmt, 'HEAD'],
                     capture_output=True, text=True, check=True).stdout
commits = []
for rec in out.split(SEP)[1:]:
    parts = rec.split(F)
    sha, parents, adate, cdate, an, subject, body, tail = parts
    files = []
    for line in tail.strip('\n').split('\n'):
        if not line.strip():
            continue
        a, d, path = line.split('\t', 2)
        files.append([None if a == '-' else int(a), None if d == '-' else int(d), path])
    m = re.search(r'\(#(\d+)\)\s*$', subject)
    commits.append(dict(sha=sha, parents=parents.split(), adate=adate, cdate=cdate, an=an, subject=subject,
                        body=body, files=files, pr=int(m.group(1)) if m else None))
json.dump(commits, open(f'{S}/data/prstats/gitlog.json', 'w'))
print(len(commits), 'commits;', sum(1 for c in commits if c['pr'] is None), 'without (#N) suffix;',
      sum(1 for c in commits if len(c['parents']) > 1), 'merge commits')
