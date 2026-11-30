#!/usr/bin/env python3
"""Stats for the hand-classified lifecycle fix subset of subsystem (c)."""
import subprocess, re, collections
REPO='<repo>'
MAIN=['persistent/PersistentTopic.java','service/AbstractTopic.java','service/BrokerService.java','persistent/PersistentSubscription.java']
# PR: (class, rootcause, found)
C={23884:('P','RC1','?'),23980:('L','RC2','prod'),24098:('L','RC3','prod'),24118:('L','RC9','prod'),24366:('L','RC1','test'),
24516:('L','RC8','report'),24569:('R','RC5','flaky'),24651:('L','RC9','prod'),24648:('L','RC9','prod'),24785:('P','RC9','prod'),
24829:('L','RC3','regression'),24802:('L','RC8','?'),25073:('L','RC3','prod'),25114:('L','RC9','prod'),25151:('P','RC2','?'),
26015:('L','RC9','flaky'),26016:('L','RC3','flaky+issue'),26026:('L','RC1','flaky'),25915:('P','RC9','prod'),26145:('P','RC4','audit'),
26276:('L','RC9','?'),26432:('L','RC5','prod'),26197:('P','RC4','audit'),26775:('P','RC3','audit'),24793:('P','RC2','issue'),
26866:('P','RC9','test-harness'),26925:('P','RC1','audit'),20540:('L','RC1','prod-2023'),27214:('P','RC2','audit'),27275:('P','RC2','prod'),
27291:('L','RC3','audit'),27136:('P','RC1','audit'),27137:('P','RC3','audit'),27410:('P','RC5','issue'),27533:('L','RC1','flaky'),
27285:('P','RC4','audit'),27105:('L','RC9','issue'),24150:('L','RC9','?'),24971:('L','RC9','?'),27588:('L','RC1','flaky')}
out=subprocess.run(['/usr/bin/git','-C',REPO,'log','--since=2024-11-30','--no-merges','--date=short','--format=@@%h|%ad|%s','--numstat','--','*.java'],capture_output=True,text=True).stdout
cur=None; rows={}
for l in out.split('\n'):
    if l.startswith('@@'):
        h,d,s=l[2:].split('|',2); m=re.search(r'\(#(\d+)\)\s*$',s); pr=int(m.group(1)) if m else 0
        cur=dict(h=h,d=d,s=s,add=0,dele=0,tadd=0,tfiles=0,oadd=0) if pr in C else None
        if cur: rows[pr]=cur
        continue
    if not cur or not l.strip(): continue
    p=l.split('\t')
    if len(p)<3 or p[0]=='-': continue
    a,dl,f=int(p[0]),int(p[1]),p[2]
    if '/src/test/' in f: cur['tadd']+=a; cur['tfiles']+=1
    elif any(f.endswith(x) for x in MAIN): cur['add']+=a; cur['dele']+=dl
    else: cur['oadd']+=a
cls=collections.Counter(); rc=collections.Counter(); found=collections.Counter(); A=D=T=0
for pr in sorted(rows,key=lambda p:rows[p]['d']):
    r=rows[pr]; c=C[pr]; cls[c[0]]+=1; rc[c[1]]+=1; found[c[2]]+=1; A+=r['add']; D+=r['dele']; T+=r['tadd']
    print(f"#{pr} {r['d']} {c[0]} {c[1]} {c[2]:12} main+{r['add']}/-{r['dele']} other+{r['oadd']} test+{r['tadd']}")
print('missing',set(C)-set(rows)); print('n',len(rows),dict(cls),sorted(rc.items()),dict(found)); print('main add',A,'del',D,'net',A-D,'test add',T)
for c in 'PL':
    a=sum(rows[p]['add'] for p in rows if C[p][0]==c); d=sum(rows[p]['dele'] for p in rows if C[p][0]==c); print(c,'main +',a,'-',d)
