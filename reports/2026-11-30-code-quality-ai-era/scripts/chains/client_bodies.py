#!/usr/bin/env python3
import json,sys,re,subprocess
S='<scratch>'
REPO='<repo>'
subs=sys.argv[2:]; mx=int(sys.argv[1])
out=subprocess.run(['python3','-I',S+'/scripts/chains/fixlist.py']+subs,capture_output=True,text=True).stdout
d={x['number']:x for x in json.load(open(S+'/data/merged-all.json'))}
for l in out.split('\n'):
    m=re.search(r'#(\d+)',l)
    if not m: continue
    n=int(m.group(1))
    if n in d: body=d[n]['body'] or ''; created=d[n]['createdAt'][:10]
    else:
        h=l.split()[1]
        body=subprocess.run(['/usr/bin/git','-C',REPO,'log','-1','--format=%b',h],capture_output=True,text=True).stdout; created='?'
    body=re.sub(r'<!--.*?-->','',body,flags=re.S)
    body=re.sub(r'### Does this pull request.*','',body,flags=re.S)
    body=re.sub(r'### Documentation.*','',body,flags=re.S)
    body=re.sub(r'\n\s*\n','\n',body).strip()
    kw=[k for k in ['flaky','audit','review','found while','noticed','production','user report','Fixes #','Fixes https','Closes','Follow-up','follow-up','regression','introduced','#2','#1'] if k in body]
    print('>>>',l[:150]); print('   created',created,'kw',kw); print(body[:mx]); print()
