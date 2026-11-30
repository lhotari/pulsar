#!/usr/bin/env python3
"""Fetch review-depth details for every PR number in data/review/pr-numbers.json via GraphQL
(batched by alias, cached per batch on disk, retry + batch-halving on errors).
Usage: 02_fetch_details.py <S> [workers] [numbers-file, default pr-numbers.json; run again with pr-numbers-extra.json]"""
import json, subprocess, sys, time, os
from concurrent.futures import ThreadPoolExecutor
S = sys.argv[1]; W = int(sys.argv[2]) if len(sys.argv)>2 else 3
OUT = f"{S}/data/review/details"; os.makedirs(OUT, exist_ok=True)
FRAG = '''
fragment PR on PullRequest {
  number title body state isDraft createdAt mergedAt closedAt baseRefName additions deletions changedFiles
  author{login __typename} authorAssociation mergedBy{login}
  labels(first:25){nodes{name}}
  closingIssuesReferences(first:5){nodes{number}}
  reviews(first:100){totalCount nodes{author{login __typename} authorAssociation state submittedAt body commit{oid} comments{totalCount}}}
  reviewThreads(first:80){totalCount nodes{isResolved isOutdated path comments(first:20){totalCount nodes{author{login __typename} authorAssociation body createdAt}}}}
  comments(first:80){totalCount nodes{author{login __typename} authorAssociation body createdAt}}
  commits(first:100){totalCount nodes{commit{oid committedDate authoredDate message author{user{login} name} }}}
  timelineItems(first:60, itemTypes:[CLOSED_EVENT,REOPENED_EVENT,HEAD_REF_FORCE_PUSHED_EVENT,READY_FOR_REVIEW_EVENT,CONVERT_TO_DRAFT_EVENT,CROSS_REFERENCED_EVENT,REVIEW_DISMISSED_EVENT]){nodes{__typename
    ... on ClosedEvent{createdAt actor{login}}
    ... on ReopenedEvent{createdAt actor{login}}
    ... on HeadRefForcePushedEvent{createdAt actor{login}}
    ... on ReadyForReviewEvent{createdAt}
    ... on ConvertToDraftEvent{createdAt}
    ... on ReviewDismissedEvent{createdAt actor{login}}
    ... on CrossReferencedEvent{createdAt source{__typename ... on PullRequest{number title state mergedAt createdAt author{login}}}}
  }}
}'''
def query(nums):
    body = "\n".join(f'p{n}: pullRequest(number:{n}){{...PR}}' for n in nums)
    return FRAG + 'query{ repository(owner:"apache",name:"pulsar"){\n'+body+'\n} rateLimit{remaining cost} }'
def run(nums):
    r = subprocess.run(["gh","api","graphql","-f","query="+query(nums)], capture_output=True, text=True)
    try: d = json.loads(r.stdout)
    except Exception: return None, r.stderr[:300]
    if d.get("data") and d["data"].get("repository") and all(d["data"]["repository"].get(f"p{n}") for n in nums):
        return d, None
    return None, json.dumps(d.get("errors") or d)[:300]
def fetch(nums):
    fn = f"{OUT}/b-{nums[0]}-{nums[-1]}-{len(nums)}.json"
    if os.path.exists(fn): return
    for attempt in range(4):
        d, err = run(nums)
        if d:
            json.dump([d["data"]["repository"][f"p{n}"] for n in nums], open(fn,"w"))
            rl = d["data"]["rateLimit"]
            print("ok", nums[0], len(nums), rl, flush=True)
            if rl["remaining"] < 300: time.sleep(600)
            return
        print("retry", nums[0], len(nums), attempt, err, flush=True)
        time.sleep(5*(attempt+1))
    if len(nums) > 1:
        h = len(nums)//2
        fetch(nums[:h]); fetch(nums[h:])
    else:
        print("FAILED", nums, flush=True)
nums = json.load(open(f"{S}/data/review/" + (sys.argv[3] if len(sys.argv)>3 else "pr-numbers.json")))
B = 12
batches = [nums[i:i+B] for i in range(0, len(nums), B)]
with ThreadPoolExecutor(W) as ex: list(ex.map(fetch, batches))
print("done")
