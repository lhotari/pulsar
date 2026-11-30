#!/usr/bin/env python3
"""prbody.py <PR#> [maxchars]  -> title + body (from merged-all.json, else from git log commit body)"""
import json,sys,subprocess
S='<scratch>'
REPO='<repo>'
n=int(sys.argv[1]); mx=int(sys.argv[2]) if len(sys.argv)>2 else 4000
d=json.load(open(S+'/data/merged-all.json'))
for x in d:
    if x['number']==n:
        print(f"#{n} {x['title']}\nmerged {x['mergedAt']} +{x['additions']}/-{x['deletions']} files={x['changedFiles']} commit={x['mergeCommit']['oid'][:10] if x.get('mergeCommit') else None}\n")
        print((x['body'] or '')[:mx]); break
else:
    o=subprocess.run(['/usr/bin/git','-C',REPO,'log','--all','-1','--date=short','--format=%h %ad %s%n%n%b','--grep',f'(#{n})$'],capture_output=True,text=True).stdout
    print(o[:mx])
