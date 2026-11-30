#!/usr/bin/env python3
"""Enumerate all apache/pulsar PRs created since 2025-11-01 (any state, any base) via GraphQL,
and union with PR numbers in the pre-downloaded datasets. Output: data/review/pr-numbers.json"""
import json, subprocess, sys, time, os
S = sys.argv[1]
OUT = f"{S}/data/review"
Q = '''query($cursor:String){ repository(owner:"apache",name:"pulsar"){ pullRequests(first:100, after:$cursor, orderBy:{field:CREATED_AT,direction:DESC}){ pageInfo{hasNextPage endCursor} nodes{ number createdAt state baseRefName author{login} authorAssociation } } } }'''
def gql(q, **vars):
    args = ["gh","api","graphql","-f",f"query={q}"]
    for k,v in vars.items():
        if v is not None: args += ["-f", f"{k}={v}"]
    for attempt in range(8):
        r = subprocess.run(args, capture_output=True, text=True)
        if r.returncode == 0:
            try:
                d = json.loads(r.stdout)
                if "data" in d and d["data"]: return d
            except Exception: pass
        time.sleep(3*(attempt+1))
    raise SystemExit("gql failed: "+r.stderr[:500])
cursor=None; rows=[]
while True:
    d = gql(Q, cursor=cursor)["data"]["repository"]["pullRequests"]
    rows += d["nodes"]
    if d["nodes"][-1]["createdAt"] < "2025-11-01" or not d["pageInfo"]["hasNextPage"]: break
    cursor = d["pageInfo"]["endCursor"]
rows = [r for r in rows if r["createdAt"] >= "2025-11-01"]
json.dump(rows, open(f"{OUT}/created-since-2025-11.json","w"))
nums = {r["number"] for r in rows}
for f in ["merged-all","closed-unmerged","open"]:
    nums |= {p["number"] for p in json.load(open(f"{S}/data/{f}.json"))}
json.dump(sorted(nums), open(f"{OUT}/pr-numbers.json","w"))
print(len(rows), "created since 2025-11-01;", len(nums), "total numbers")
