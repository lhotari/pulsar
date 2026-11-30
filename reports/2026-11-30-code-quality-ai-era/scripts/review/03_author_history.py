#!/usr/bin/env python3
"""For each PR author seen in the window: date of first-ever PR in apache/pulsar and number of PRs
merged before 2025-11-30 (GraphQL search, batched by alias). Output data/review/author-history.json"""
import json, subprocess, sys, time, os, glob
S = sys.argv[1]
authors = set()
for r in json.load(open(f"{S}/data/review/created-since-2025-11.json")):
    if r["author"]: authors.add(r["author"]["login"])
for f in ["merged-all","closed-unmerged","open"]:
    for p in json.load(open(f"{S}/data/{f}.json")):
        if p.get("author") and p["author"].get("login"): authors.add(p["author"]["login"].replace("app/",""))
import glob
for fn in glob.glob(f"{S}/data/review/details/*.json"):
    for p in json.load(open(fn)):
        if p.get("author") and p["author"].get("login"): authors.add(p["author"]["login"])
authors = sorted(a for a in authors if a)
out_fn = f"{S}/data/review/author-history.json"
res = json.load(open(out_fn)) if os.path.exists(out_fn) else {}
todo = [a for a in authors if a not in res]
def gql(q):
    for attempt in range(6):
        r = subprocess.run(["gh","api","graphql","-f","query="+q], capture_output=True, text=True)
        try:
            d = json.loads(r.stdout)
            if d.get("data"): return d["data"]
        except Exception: pass
        time.sleep(10*(attempt+1))
    raise SystemExit(r.stderr[:300]+r.stdout[:300])
B=15
for i in range(0, len(todo), B):
    chunk = todo[i:i+B]
    parts=[]
    for j,a in enumerate(chunk):
        parts.append(f'f{j}: search(query:"repo:apache/pulsar is:pr author:{a} sort:created-asc", type:ISSUE, first:1){{issueCount nodes{{... on PullRequest{{number createdAt}}}}}}')
        parts.append(f'm{j}: search(query:"repo:apache/pulsar is:pr is:merged author:{a} merged:<2025-11-30", type:ISSUE, first:1){{issueCount}}')
    d = gql("query{"+"\n".join(parts)+"}")
    for j,a in enumerate(chunk):
        f = d[f"f{j}"]
        res[a] = {"total_prs": f["issueCount"], "first_pr": (f["nodes"][0] if f["nodes"] else None), "merged_before_window": d[f"m{j}"]["issueCount"]}
    json.dump(res, open(out_fn,"w"), indent=0)
    print(i, len(todo), flush=True)
    time.sleep(2)
print("authors", len(res))
