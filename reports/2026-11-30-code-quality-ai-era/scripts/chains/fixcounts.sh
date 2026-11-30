#!/bin/bash
# count [fix] commits per file (non-test, .java) since a date
REPO=<repo>
SINCE=${1:-2024-11-30}
cd $REPO
/usr/bin/git log --since=$SINCE --no-merges --format='@@%h %s' --name-only -- '*.java' | python3 -I -c "
import sys,collections,re
c=collections.Counter(); a=collections.Counter(); fix=False
for l in sys.stdin:
    l=l.rstrip('\n')
    if l.startswith('@@'):
        fix=bool(re.search(r'\[fix\]|^@@\w+ \[?fix', l, re.I)); continue
    if not l or '/src/test/' in l or not l.endswith('.java'): continue
    a[l]+=1
    if fix: c[l]+=1
for f,n in c.most_common(70): print(n, a[f], f.split('/')[-1], f.split('/')[0])
"
