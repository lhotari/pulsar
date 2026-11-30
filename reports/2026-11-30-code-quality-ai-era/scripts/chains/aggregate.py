#!/usr/bin/env python3
"""Parse the section-1 fix tables of the per-subsystem files and tally class / root cause / period."""
import re,collections,sys
S='<scratch>'
files=['a-dispatchers','b-managed-ledger','c-topic-lifecycle','d-client','e-topic-policies','f-extensible-lb','g-transactions','k-v5-scalable']
allrows=[]; 
for f in files:
    txt=open(f'{S}/findings/chains/{f}.md').read()
    sec=txt.split('### 1.',1)[1].split('### 2.',1)[0]
    rows=[]
    for l in sec.split('\n'):
        if not l.startswith('| #'): continue
        c=[x.strip() for x in l.strip().strip('|').split('|')]
        pr=int(re.match(r'#(\d+)',c[0]).group(1)); date=c[1]; cls=c[4].strip('* '); rc=c[5].strip()
        found=c[-1]
        rows.append((pr,date,cls,rc,found))
    cc=collections.Counter(r[2] for r in rows); rcc=collections.Counter(r[3] for r in rows)
    late=[r for r in rows if r[1]>='2026-09-01']; early=[r for r in rows if r[1]<'2026-09-01']
    def ps(rs):
        n=len(rs); p=sum(1 for r in rs if r[2]=='P'); return f"{p}/{n}" + (f" ({100*p//n}%)" if n else '')
    print(f"{f:20} n={len(rows):3} "+' '.join(f"{k}={cc[k]}" for k in 'PLTR')+ "  | "+' '.join(f"{k}={rcc.get(k,0)}" for k in ['RC%d'%i for i in range(1,10)])+f"  | P-share <2026-09: {ps(early)}  >=2026-09: {ps(late)}  late-share={len(late)}/{len(rows)}")
    other=[k for k in rcc if not re.fullmatch(r'RC[1-9]',k)]
    if other: print('   odd RC labels:',other)
    allrows+= [(f,)+r for r in rows]
print()
cc=collections.Counter(r[3] for r in allrows); rcc=collections.Counter(r[4] for r in allrows)
print('TOTAL rows',len(allrows),'distinct PRs',len(set(r[1] for r in allrows)), dict(cc)); print(sorted(rcc.items()))
dup=collections.Counter(r[1] for r in allrows); print('multi-subsystem PRs:',sorted(k for k,v in dup.items() if v>1))
# distinct tallies (first occurrence wins)
seen={}; 
for r in allrows: seen.setdefault(r[1],r)
d=list(seen.values()); cc=collections.Counter(r[3] for r in d); rcc=collections.Counter(r[4] for r in d)
print('DISTINCT',len(d),dict(cc),sorted(rcc.items()))
early=[r for r in d if r[2]<'2026-09-01']; late=[r for r in d if r[2]>='2026-09-01']
for nm,rs in (('before 2026-09',early),('2026-09..11',late)):
    c=collections.Counter(r[3] for r in rs); print(nm,len(rs),dict(c))
# legacy only (exclude k)
leg=[r for r in d if r[0]!='k-v5-scalable']
for nm,rs in (('legacy before 2026-09',[r for r in leg if r[2]<'2026-09-01']),('legacy 2026-09..11',[r for r in leg if r[2]>='2026-09-01'])):
    c=collections.Counter(r[3] for r in rs); print(nm,len(rs),dict(c))
# by quarter
q=collections.Counter(); 
for r in d:
    y,m=r[2][:4],int(r[2][5:7]); q[f"{y}Q{(m-1)//3+1}"]+=1
print(sorted(q.items()))
