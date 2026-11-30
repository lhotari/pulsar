#!/usr/bin/env python3
"""bodies.py <maxchars> <PR#>... -> compact motivation/modification text per PR (strips checklists, code fences trimmed)"""
import json,sys,subprocess,re
S='<scratch>'
REPO='<repo>'
mx=int(sys.argv[1]); d={x['number']:x for x in json.load(open(S+'/data/merged-all.json'))}
for a in sys.argv[2:]:
    n=int(a)
    if n in d:
        x=d[n]; t=x['title']; b=x['body'] or ''; meta=f"merged {x['mergedAt'][:10]} created {x['createdAt'][:10]} +{x['additions']}/-{x['deletions']} files={x['changedFiles']}"
    else:
        o=subprocess.run(['/usr/bin/git','-C',REPO,'log','-1','--date=short','--format=%ad %s%n%b','--grep',f'(#{n})$'],capture_output=True,text=True).stdout
        t=o.split('\n',1)[0]; b=o.split('\n',1)[1] if '\n' in o else ''; meta='(git)'
    b=re.sub(r'<!--.*?-->','',b,flags=re.S)
    b=re.split(r'### (Verifying this change|Does this pull request|Documentation|Matching PR)',b)[0]
    b=re.sub(r'\n\s*\n+','\n',b).strip()
    print(f"##### #{n} {t}\n{meta}\n{b[:mx]}\n")
