#!/usr/bin/env python3
"""Normalize the GraphQL detail dumps into one row per PR with review-depth metrics.
Output: data/review/prs.json (list of dict rows)."""
import json, sys, os, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
S = sys.argv[1]
prs = load_details(S); committers = load_committers(S)
hist = json.load(open(f"{S}/data/review/author-history.json"))
# per-author merged timestamps inside the dataset, for "prior merged PRs at creation time"
merged_by_author = collections.defaultdict(list)
for p in prs.values():
    if p["mergedAt"] and p["mergedAt"] >= "2025-11-30": merged_by_author[login(p["author"])].append(p["mergedAt"])
rows = []
for n, p in sorted(prs.items()):
    a = login(p["author"]); al = a.lower()
    if is_bot(p["author"]): cls = "bot"
    elif al in committers: cls = "committer"
    else:
        prior = hist.get(a, {}).get("merged_before_window", 0) + sum(1 for m in merged_by_author[a] if m < p["createdAt"])
        cls = "first-time" if prior == 0 else ("occasional" if prior < 5 else "regular")
    created = ts(p["createdAt"])
    # ---- reviews by humans other than the author
    revs = [r for r in p["reviews"]["nodes"] if r["submittedAt"]]
    hrev = [r for r in revs if not is_bot(r["author"]) and login(r["author"]) != a]
    brev = [r for r in revs if is_bot(r["author"])]
    latest = {}
    for r in sorted(hrev, key=lambda r: r["submittedAt"]):
        if r["state"] in ("APPROVED","CHANGES_REQUESTED","DISMISSED"): latest[login(r["author"])] = r["state"]
    approvers_any = sorted({login(r["author"]) for r in hrev if r["state"]=="APPROVED"})
    approvers_committer = [x for x in approvers_any if x.lower() in committers]
    first_rev = min((r["submittedAt"] for r in hrev), default=None)
    first_appr = min((r["submittedAt"] for r in hrev if r["state"]=="APPROVED"), default=None)
    first_appr_by = next((login(r["author"]) for r in sorted(hrev, key=lambda r:r["submittedAt"]) if r["state"]=="APPROVED"), None)
    changes_requested = sum(1 for r in hrev if r["state"]=="CHANGES_REQUESTED")
    # ---- inline threads/comments
    threads = p["reviewThreads"]["nodes"]
    inline_h = inline_bot = inline_author = 0; threads_h = threads_bot = 0
    for t in threads:
        cs = t["comments"]["nodes"]
        if not cs: continue
        starter = cs[0]["author"]
        if is_bot(starter): threads_bot += 1
        elif login(starter) != a: threads_h += 1
        for c in cs:
            if is_bot(c["author"]): inline_bot += 1
            elif login(c["author"]) == a: inline_author += 1
            else: inline_h += 1
    # ---- review bodies and conversation comments by humans other than the author
    rev_body_h = sum(1 for r in hrev if substantive(r["body"]))
    conv = p["comments"]["nodes"]
    conv_h = sum(1 for c in conv if not is_bot(c["author"]) and login(c["author"]) != a and substantive(c["body"]))
    conv_author = sum(1 for c in conv if login(c["author"]) == a and substantive(c["body"]))
    conv_h_committer = sum(1 for c in conv if not is_bot(c["author"]) and login(c["author"]) != a and login(c["author"]).lower() in committers and substantive(c["body"]))
    subst = inline_h + rev_body_h + conv_h
    # ---- first human response of any kind
    cands = [first_rev] if first_rev else []
    cands += [c["createdAt"] for c in conv if not is_bot(c["author"]) and login(c["author"]) != a]
    first_resp = min(cands, default=None)
    # ---- commits / rounds
    commits = [c["commit"] for c in p["commits"]["nodes"]]
    real = [c for c in commits if not MERGE_COMMIT.match(c["message"])]
    fb = sorted(r["submittedAt"] for r in hrev if r["state"]=="CHANGES_REQUESTED" or r["comments"]["totalCount"]>0 or substantive(r["body"]) and r["state"]!="APPROVED")
    cd = sorted(c["committedDate"] for c in real)
    rounds = 0; i = 0; last_c = None
    for f in fb:
        if last_c and f <= last_c: continue      # this feedback already answered by a later commit counted
        nxt = next((c for c in cd if c > f), None)
        if nxt: rounds += 1; last_c = nxt
    commits_after_first_review = sum(1 for c in cd if first_rev and c > first_rev)
    other_committer_commits = sum(1 for c in real if c["author"]["user"] and login(c["author"]["user"]) != a and login(c["author"]["user"]).lower() in committers)
    force_pushes = sum(1 for t in p["timelineItems"]["nodes"] if t["__typename"]=="HeadRefForcePushedEvent")
    closed_ev = [t for t in p["timelineItems"]["nodes"] if t["__typename"]=="ClosedEvent"]
    closed_by = login(closed_ev[-1]["actor"]) if closed_ev else None
    ready = [t["createdAt"] for t in p["timelineItems"]["nodes"] if t["__typename"]=="ReadyForReviewEvent"]
    def mins(x, base=created): return round((ts(x)-base).total_seconds()/60,1) if x else None
    labels = [l["name"] for l in p["labels"]["nodes"]]
    rows.append(dict(number=n, title=p["title"], author=a, cls=cls, assoc=p["authorAssociation"], state=p["state"], draft=p["isDraft"], base=p["baseRefName"],
        createdAt=p["createdAt"], mergedAt=p["mergedAt"], closedAt=p["closedAt"], mergedBy=login(p["mergedBy"]) if p["mergedBy"] else None, closedBy=closed_by,
        additions=p["additions"], deletions=p["deletions"], files=p["changedFiles"], labels=labels,
        n_reviews_h=len(hrev), n_reviewers_h=len({login(r["author"]) for r in hrev}), approvers=approvers_any, approvers_committer=approvers_committer,
        first_appr_by=first_appr_by, changes_requested=changes_requested, bot_reviews=len(brev), bot_reviewers=sorted({login(r["author"]) for r in brev}),
        threads_h=threads_h, threads_bot=threads_bot, inline_h=inline_h, inline_bot=inline_bot, inline_author=inline_author,
        rev_body_h=rev_body_h, conv_h=conv_h, conv_h_committer=conv_h_committer, conv_author=conv_author, subst=subst,
        min_first_review=mins(first_rev), min_first_resp=mins(first_resp), min_first_appr=mins(first_appr), min_merge=mins(p["mergedAt"]), min_close=mins(p["closedAt"]),
        min_ready_to_appr=(mins(first_appr, ts(max(r for r in ready if r <= first_appr))) if first_appr and any(r <= first_appr for r in ready) else None),
        n_commits=p["commits"]["totalCount"], n_real_commits=len(real), rounds=rounds, commits_after_first_review=commits_after_first_review,
        other_committer_commits=other_committer_commits, force_pushes=force_pushes,
        trunc=dict(reviews=p["reviews"]["totalCount"]>100, threads=p["reviewThreads"]["totalCount"]>80, comments=p["comments"]["totalCount"]>80, commits=p["commits"]["totalCount"]>100),
        closing_issues=[x["number"] for x in p["closingIssuesReferences"]["nodes"]]))
json.dump(rows, open(f"{S}/data/review/prs.json","w"))
print(len(rows), collections.Counter(r["cls"] for r in rows), collections.Counter(r["state"] for r in rows))
print("truncated:", {k: sum(1 for r in rows if r["trunc"][k]) for k in ["reviews","threads","comments","commits"]})
