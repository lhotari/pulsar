#!/usr/bin/env python3
"""GitHub search undercounts closed PRs, so enumerate every PR updated since 2025-11-30 through the
pullRequests connection (orderBy UPDATED_AT) and add those closed/merged in the window or still open
to data/review/pr-numbers.json. Output data/review/updated-since-2025-11-30.json"""
import json, subprocess, sys, time
S = sys.argv[1]
Q = '''query($cursor:String){ repository(owner:"apache",name:"pulsar"){ pullRequests(first:100, after:$cursor, orderBy:{field:UPDATED_AT,direction:DESC}){ pageInfo{hasNextPage endCursor} nodes{ number createdAt updatedAt closedAt mergedAt state baseRefName } } } }'''
def gql(cursor):
    args = ["gh","api","graphql","-f",f"query={Q}"] + (["-f",f"cursor={cursor}"] if cursor else [])
    for attempt in range(8):
        r = subprocess.run(args, capture_output=True, text=True)
        try:
            d = json.loads(r.stdout)
            if d.get("data"): return d["data"]["repository"]["pullRequests"]
        except Exception: pass
        time.sleep(4*(attempt+1))
    raise SystemExit(r.stderr[:300])
cursor=None; rows=[]
while True:
    d = gql(cursor); rows += d["nodes"]
    if d["nodes"][-1]["updatedAt"] < "2025-11-30" or not d["pageInfo"]["hasNextPage"]: break
    cursor = d["pageInfo"]["endCursor"]
json.dump(rows, open(f"{S}/data/review/updated-since-2025-11-30.json","w"))
nums = set(json.load(open(f"{S}/data/review/pr-numbers.json")))
add = {r["number"] for r in rows if r["state"]=="OPEN" or (r["closedAt"] and r["closedAt"] >= "2025-11-01")}
print(len(rows), "PRs updated since 2025-11-30;", len(add - nums), "new numbers to fetch")
json.dump(sorted(add - nums), open(f"{S}/data/review/pr-numbers-extra.json","w"))
