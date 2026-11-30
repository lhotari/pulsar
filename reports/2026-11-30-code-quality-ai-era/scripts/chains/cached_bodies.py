#!/usr/bin/env python3
import json,sys,re,os
S='<scratch>'
mx=int(sys.argv[1])
for a in sys.argv[2:]:
    p=f'{S}/data/prcache-b/{a}.json'
    if not os.path.exists(p) or os.path.getsize(p)==0: print('##### #'+a+' MISSING'); continue
    x=json.load(open(p)); b=x['body'] or ''
    b=re.sub(r'<!--.*?-->','',b,flags=re.S)
    b=re.split(r'### (Verifying this change|Does this pull request|Documentation|Matching PR)',b)[0]
    b=re.sub(r'```.*?```','[code]',b,flags=re.S)
    b=re.sub(r'\n\s*\n+','\n',b).strip()
    print(f"##### #{a} {x['title']}\ncreated {x['createdAt'][:10]} merged {(x['mergedAt'] or '')[:10]}\n{b[:mx]}\n")
