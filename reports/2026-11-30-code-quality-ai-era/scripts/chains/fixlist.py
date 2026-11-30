#!/usr/bin/env python3
"""fixlist.py [--all] [--since YYYY-MM-DD] <path-substring>...
List commits (default: only [fix]) touching non-test files whose path contains any given substring.
Output: date  hash  PR#  +add/-del (in matched main files)  testfiles  title
"""
import subprocess, sys, re
REPO='<repo>'
args=sys.argv[1:]; allc=False; since='2024-11-30'
while args and args[0].startswith('--'):
    if args[0]=='--all': allc=True; args=args[1:]
    elif args[0]=='--since': since=args[1]; args=args[2:]
subs=args
out=subprocess.run(['/usr/bin/git','-C',REPO,'log','--since='+since,'--no-merges','--date=short',
    '--format=@@%h|%ad|%s','--numstat','--','*.java'],capture_output=True,text=True).stdout
rows=[]; cur=None
for l in out.split('\n'):
    if l.startswith('@@'):
        h,d,s=l[2:].split('|',2); cur=dict(h=h,d=d,s=s,add=0,dele=0,tests=0,hit=False,files=set()); rows.append(cur); continue
    if not l.strip() or cur is None: continue
    p=l.split('\t')
    if len(p)<3: continue
    a,dl,f=p
    if '/src/test/' in f: cur['tests']+=1; continue
    if any(x in f for x in subs):
        cur['hit']=True; cur['files'].add(f.split('/')[-1].replace('.java',''))
        try: cur['add']+=int(a); cur['dele']+=int(dl)
        except: pass
ta=td=n=0
for r in reversed(rows):
    if not r['hit']: continue
    isfix=bool(re.search(r'\[fix\]',r['s'],re.I))
    if not allc and not isfix: continue
    m=re.search(r'\(#(\d+)\)\s*$',r['s']); pr=m.group(1) if m else '-'
    ta+=r['add']; td+=r['dele']; n+=1
    print(f"{r['d']} {r['h'][:10]} #{pr:6} +{r['add']:<4}/-{r['dele']:<4} t{r['tests']} {r['s'][:110]}  [{','.join(sorted(r['files']))[:60]}]")
print(f"TOTAL commits={n} added={ta} deleted={td} net={ta-td}")
