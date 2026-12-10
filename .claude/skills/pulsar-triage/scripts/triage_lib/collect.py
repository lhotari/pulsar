# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Reads from GitHub: which items need triage, and everything the rules need to know about one item.

Read-only. Nothing from a PR is checked out, built or run: the diff is read through the API as text.
"""

from __future__ import annotations

import json
import re

from . import github as gh
from . import signals as S

MARKER = "pulsar-triage:v1"
_MARKER_RE = re.compile(rf"<!--\s*{re.escape(MARKER)}\s*(\{{.*?\}})\s*-->", re.S)
WRITE_ASSOCIATIONS = ("MEMBER", "OWNER", "COLLABORATOR")

_COMMENT = "author{login __typename} authorAssociation body createdAt"

_PR_QUERY = """
query($owner:String!,$name:String!,$number:Int!){ repository(owner:$owner,name:$name){ pullRequest(number:$number){
  number url title body state isDraft createdAt updatedAt authorAssociation additions deletions changedFiles
  baseRefName headRefOid headRepository{nameWithOwner}
  author{ login __typename ... on User { createdAt name company bio followers{totalCount}
    repositories(privacy:PUBLIC, ownerAffiliations:OWNER){totalCount}
    contributionsCollection{ totalCommitContributions totalPullRequestContributions totalIssueContributions
      totalPullRequestReviewContributions totalRepositoriesWithContributedPullRequests totalRepositoriesWithContributedCommits } } }
  labels(first:40){nodes{name}}
  closingIssuesReferences(first:5){nodes{number}}
  comments(first:60){nodes{ %(c)s }}
  reviews(first:40){nodes{ author{login __typename} authorAssociation state body createdAt }}
  reviewThreads(first:60){nodes{ isResolved isOutdated comments(first:12){nodes{ %(c)s }} }}
  commits(last:1){nodes{commit{committedDate statusCheckRollup{state}}}}
  timelineItems(last:40,itemTypes:[LABELED_EVENT,UNLABELED_EVENT]){nodes{ __typename
    ... on LabeledEvent{createdAt label{name} actor{login}} ... on UnlabeledEvent{createdAt label{name} actor{login}} }}
}}}""" % {"c": _COMMENT}

_ISSUE_QUERY = """
query($owner:String!,$name:String!,$number:Int!){ repository(owner:$owner,name:$name){ issue(number:$number){
  number url title body state createdAt updatedAt authorAssociation
  author{ login __typename ... on User { createdAt name company bio followers{totalCount}
    repositories(privacy:PUBLIC, ownerAffiliations:OWNER){totalCount}
    contributionsCollection{ totalCommitContributions totalPullRequestContributions totalIssueContributions
      totalPullRequestReviewContributions totalRepositoriesWithContributedPullRequests totalRepositoriesWithContributedCommits } } }
  labels(first:40){nodes{name}}
  assignees(first:5){nodes{login}}
  comments(first:60){nodes{ %(c)s }}
  timelineItems(last:60,itemTypes:[CROSS_REFERENCED_EVENT,CONNECTED_EVENT,LABELED_EVENT,UNLABELED_EVENT]){nodes{ __typename
    ... on CrossReferencedEvent{ source{ ... on PullRequest{ number state isDraft createdAt author{login} repository{nameWithOwner} } } }
    ... on ConnectedEvent{ subject{ ... on PullRequest{ number state isDraft createdAt author{login} repository{nameWithOwner} } } }
    ... on LabeledEvent{createdAt label{name} actor{login}} ... on UnlabeledEvent{createdAt label{name} actor{login}} }}
}}}""" % {"c": _COMMENT}

_SEARCH_QUERY = """
query($q:String!,$n:Int!){ search(query:$q,type:ISSUE,first:$n){ nodes{ __typename
  ... on PullRequest{ number title isDraft createdAt authorAssociation lastEditedAt editor{login} author{login __typename}
    labels(first:40){nodes{name}}
    timelineItems(last:30,itemTypes:[LABELED_EVENT,ISSUE_COMMENT,PULL_REQUEST_COMMIT,PULL_REQUEST_REVIEW,HEAD_REF_FORCE_PUSHED_EVENT]){nodes{ __typename
      ... on LabeledEvent{createdAt label{name}} ... on IssueComment{createdAt author{login}}
      ... on PullRequestCommit{commit{committedDate}} ... on PullRequestReview{createdAt author{login}}
      ... on HeadRefForcePushedEvent{createdAt} }} }
  ... on Issue{ number title createdAt authorAssociation lastEditedAt editor{login} author{login __typename}
    labels(first:40){nodes{name}}
    timelineItems(last:30,itemTypes:[LABELED_EVENT,ISSUE_COMMENT]){nodes{ __typename
      ... on LabeledEvent{createdAt label{name}} ... on IssueComment{createdAt author{login}} }} }
}}}"""


def _login(node) -> str:
    return ((node or {}).get("author") or {}).get("login") or "ghost"


def _is_bot(node) -> bool:
    a = (node or {}).get("author") or {}
    return a.get("__typename") == "Bot" or str(a.get("login", "")).endswith("[bot]")


def _comment(c: dict) -> dict:
    return {"author": _login(c), "association": c.get("authorAssociation"), "is_bot": _is_bot(c),
            "body": c.get("body") or "", "created_at": c.get("createdAt")}


def _label_events(nodes) -> list[dict]:
    return [{"label": n["label"]["name"], "at": n["createdAt"], "actor": (n.get("actor") or {}).get("login"),
             "added": n["__typename"] == "LabeledEvent"}
            for n in nodes if n.get("__typename") in ("LabeledEvent", "UnlabeledEvent") and n.get("label")]


def _profile(author: dict | None) -> dict | None:
    if not author or author.get("__typename") != "User" or "contributionsCollection" not in author:
        return None
    c = author["contributionsCollection"]
    return {
        "created_at": author.get("createdAt"), "name": author.get("name"), "company": author.get("company"),
        "bio": author.get("bio"), "followers": author["followers"]["totalCount"],
        "public_repos": author["repositories"]["totalCount"],
        "public_contributions": c["totalCommitContributions"] + c["totalPullRequestContributions"]
        + c["totalIssueContributions"] + c["totalPullRequestReviewContributions"],
        "repos_with_prs": c["totalRepositoriesWithContributedPullRequests"],
        "repos_with_commits": c["totalRepositoriesWithContributedCommits"],
    }


# ---------------------------------------------------------------- author

_cache: dict = {}


def bypass_users(repo: str) -> set[str]:
    """Logins in `bypass_users` of .asf.yaml on the default branch (never the PR's copy)."""
    key = ("bypass", repo)
    if key not in _cache:
        users: set[str] = set()
        try:
            text = gh.rest("GET", f"repos/{repo}/contents/.asf.yaml", accept="application/vnd.github.raw", raw=True)
            m = re.search(r"^(\s*)bypass_users:\s*\n((?:\1\s+-\s*\S+\s*\n?)+)", text, re.M)
            if m:
                users = {u.lower() for u in re.findall(r"-\s*([\w.-]+)", m.group(2))}
        except gh.GitHubError:
            pass
        _cache[key] = users
    return _cache[key]


def permission(repo: str, login: str) -> str | None:
    """The author's permission on the repository (admin/maintain/write/triage/read), or None when unknown."""
    key = ("perm", repo, login.lower())
    if key not in _cache:
        try:
            r = gh.rest("GET", f"repos/{repo}/collaborators/{login}/permission")
            _cache[key] = (r.get("user") or {}).get("role_name") or r.get("permission")
        except gh.GitHubError:
            _cache[key] = None
    return _cache[key]


def author_info(repo: str, node: dict) -> dict:
    """Who wrote the item: permission on the repository, history in it, and the public profile figures."""
    login = _login(node)
    is_bot = _is_bot(node)
    key = ("author", repo, login.lower())
    if key not in _cache:
        info = {"login": login, "is_bot": is_bot, "permission": None, "is_committer": None, "bypass_user": False,
                "merged_prs": None, "open_prs": None, "issues_authored": None}
        if not is_bot and login != "ghost":
            info["permission"] = permission(repo, login)
            if info["permission"] is not None:
                info["is_committer"] = info["permission"] in ("admin", "maintain", "write")
            info["bypass_user"] = login.lower() in bypass_users(repo)
            try:
                d = gh.graphql(
                    "query($m:String!,$o:String!,$i:String!){ m:search(query:$m,type:ISSUE){issueCount}"
                    " o:search(query:$o,type:ISSUE){issueCount} i:search(query:$i,type:ISSUE){issueCount} }",
                    {"m": f"repo:{repo} is:pr is:merged author:{login}", "o": f"repo:{repo} is:pr is:open author:{login}",
                     "i": f"repo:{repo} is:issue author:{login}"})
                info.update(merged_prs=d["m"]["issueCount"], open_prs=d["o"]["issueCount"], issues_authored=d["i"]["issueCount"])
            except gh.GitHubError:
                pass
        _cache[key] = info
    out = dict(_cache[key])
    out["association"] = node.get("authorAssociation")
    out["profile"] = _profile(node.get("author"))
    return out


# ---------------------------------------------------------------- items


def find_marker(comments: list[dict], committers_only: bool = True) -> dict | None:
    """The state the bot left in its last comment. A marker in a contributor's comment is ignored."""
    for c in reversed(comments):
        m = _MARKER_RE.search(c["body"])
        if not m:
            continue
        if committers_only and not (c["is_bot"] or c["association"] in WRITE_ASSOCIATIONS):
            continue
        try:
            return {**json.loads(m.group(1)), "at": c["created_at"]}
        except ValueError:
            continue
    return None


def _linked_issue(repo: str, number: int) -> dict | None:
    owner, name = repo.split("/")
    try:
        i = gh.graphql(_ISSUE_QUERY, {"owner": owner, "name": name, "number": number})["repository"]["issue"]
    except gh.GitHubError:
        return None
    if not i:
        return None
    prs: dict[int, dict] = {}
    for n in i["timelineItems"]["nodes"]:
        p = n.get("source") or n.get("subject") or {}
        if p.get("number") and p.get("state") == "OPEN" and (p.get("repository") or {}).get("nameWithOwner") == repo:
            prs[p["number"]] = {"number": p["number"], "author": _login(p), "created_at": p["createdAt"], "is_draft": p["isDraft"]}
    return {
        "number": i["number"], "url": i["url"], "title": i["title"], "body": i["body"] or "", "state": i["state"],
        "author": _login(i), "created_at": i["createdAt"], "labels": [x["name"] for x in i["labels"]["nodes"]],
        "assignees": [a["login"] for a in i["assignees"]["nodes"]],
        "willing_to_submit_pr": S.willing_to_submit_pr(i["body"]),
        "open_prs": sorted(prs.values(), key=lambda p: p["number"]),
        "comments": [_comment(c) for c in i["comments"]["nodes"]],
    }


def verify_fork_ci(claims: list[dict], head_sha: str) -> list[dict]:
    """Does the fork PR or workflow run the author points at exist, is it for this head, and did it pass?"""
    out = []
    for c in claims[:4]:
        r = {"url": c["url"], "kind": c["kind"], "exists": False, "for_this_head": None, "conclusion": None}
        try:
            if c["kind"] == "run":
                run = gh.rest("GET", f"repos/{c['repo']}/actions/runs/{c['id']}")
                r.update(exists=True, for_this_head=run.get("head_sha") == head_sha,
                         conclusion=run.get("conclusion") or run.get("status"))
            else:
                pr = gh.rest("GET", f"repos/{c['repo']}/pulls/{c['id']}")
                sha = pr["head"]["sha"]
                runs = gh.rest("GET", f"repos/{c['repo']}/actions/runs?head_sha={sha}&per_page=30").get("workflow_runs", [])
                concl = [x.get("conclusion") or x.get("status") for x in runs]
                r.update(exists=True, for_this_head=sha == head_sha, runs=len(runs),
                         conclusion=("none" if not concl else "failure" if "failure" in concl
                                     else "success" if all(x in ("success", "skipped") for x in concl) else "in_progress"))
        except gh.GitHubError as e:
            r["error"] = "not found" if e.status == 404 else f"HTTP {e.status}"
        out.append(r)
    return out


def regression_prs(repo: str, numbers: list[int]) -> list[dict]:
    """The merged pull requests among `numbers`, with their authors: [{number, author}]."""
    out = []
    for n in numbers:
        try:
            p = gh.rest("GET", f"repos/{repo}/pulls/{n}")
        except gh.GitHubError:
            continue  # an issue, or gone
        if p.get("merged_at"):
            out.append({"number": n, "author": (p.get("user") or {}).get("login") or "ghost"})
    return out


def collect_pr(repo: str, number: int, cfg: dict) -> dict:
    owner, name = repo.split("/")
    p = gh.graphql(_PR_QUERY, {"owner": owner, "name": name, "number": number})["repository"]["pullRequest"]
    if not p:
        raise gh.GitHubError(404, f"no pull request #{number} in {repo}")
    files = [{"path": f["filename"], "status": f["status"], "additions": f["additions"], "deletions": f["deletions"],
              "patch": f.get("patch") or ""}
             for f in gh.rest_all(f"repos/{repo}/pulls/{number}/files", cfg["limits"]["files"])]
    comments = [_comment(c) for c in p["comments"]["nodes"]]
    reviews = [{**_comment(r), "state": r["state"]} for r in p["reviews"]["nodes"]]
    threads = [{"is_resolved": t["isResolved"], "is_outdated": t["isOutdated"],
                "comments": [_comment(c) for c in t["comments"]["nodes"]]} for t in p["reviewThreads"]["nodes"]]
    author = author_info(repo, p)
    issue_numbers = sorted({n["number"] for n in p["closingIssuesReferences"]["nodes"]} | set(S.referenced_issues(p["body"], repo)))
    last = (p["commits"]["nodes"] or [{}])[-1].get("commit") or {}
    own_texts = [p["body"] or ""] + [c["body"] for c in comments + reviews if c["author"] == author["login"]]
    linked = [i for i in (_linked_issue(repo, n) for n in issue_numbers[:3]) if i]
    blamed = S.regression_refs([p["title"], p["body"] or ""] + [i["title"] + "\n" + i["body"] for i in linked],
                               exclude={number, *issue_numbers})
    return {
        "kind": "pr", "repo": repo, "number": p["number"], "url": p["url"], "title": p["title"], "body": p["body"] or "",
        "state": p["state"], "is_draft": p["isDraft"], "created_at": p["createdAt"], "updated_at": p["updatedAt"],
        "base": p["baseRefName"], "head_sha": p["headRefOid"], "head_repo": (p.get("headRepository") or {}).get("nameWithOwner"),
        "additions": p["additions"], "deletions": p["deletions"], "changed_files": p["changedFiles"],
        "labels": [x["name"] for x in p["labels"]["nodes"]], "author": author, "files": files,
        "last_commit_at": last.get("committedDate"), "ci_state": (last.get("statusCheckRollup") or {}).get("state"),
        "comments": comments, "reviews": reviews, "review_threads": threads,
        "label_events": _label_events(p["timelineItems"]["nodes"]),
        "linked_issues": linked, "regression_prs": regression_prs(repo, blamed),
        "fork_ci": verify_fork_ci(S.fork_ci_claims(own_texts, author["login"]), p["headRefOid"]),
        "mentions_personal_ci": S.mentions_personal_ci(own_texts),
        "previous": find_marker(comments),
    }


def collect_issue(repo: str, number: int, cfg: dict) -> dict:
    owner, name = repo.split("/")
    i = gh.graphql(_ISSUE_QUERY, {"owner": owner, "name": name, "number": number})["repository"]["issue"]
    if not i:
        raise gh.GitHubError(404, f"no issue #{number} in {repo}")
    comments = [_comment(c) for c in i["comments"]["nodes"]]
    return {
        "kind": "issue", "repo": repo, "number": i["number"], "url": i["url"], "title": i["title"], "body": i["body"] or "",
        "state": i["state"], "created_at": i["createdAt"], "updated_at": i["updatedAt"],
        "labels": [x["name"] for x in i["labels"]["nodes"]], "author": author_info(repo, i),
        "assignees": [a["login"] for a in i["assignees"]["nodes"]], "comments": comments,
        "label_events": _label_events(i["timelineItems"]["nodes"]), "previous": find_marker(comments),
    }


def collect(repo: str, kind: str, number: int, cfg: dict) -> dict:
    return collect_pr(repo, number, cfg) if kind == "pr" else collect_issue(repo, number, cfg)


# ---------------------------------------------------------------- selection


def _author_acted_since(node: dict, since: str) -> bool:
    """The author commented, reviewed, pushed or edited the description after `since`."""
    me = _login(node)
    if node.get("lastEditedAt") and node["lastEditedAt"] > since and (node.get("editor") or {}).get("login") == me:
        return True
    for n in node["timelineItems"]["nodes"]:
        t = n.get("__typename")
        if t in ("IssueComment", "PullRequestReview") and _login(n) == me and n["createdAt"] > since:
            return True
        if t == "PullRequestCommit" and n["commit"]["committedDate"] > since:
            return True
        if t == "HeadRefForcePushedEvent" and n["createdAt"] > since:
            return True
    return False


def candidates(repo: str, kind: str, limit: int, cfg: dict, order: str = "updated-desc") -> list[dict]:
    """Open items to triage now, in this order: re-triage requested by a committer, the author responded to a
    request, never triaged. Three searches in all, whatever the number of open items. Returns more than `limit`
    entries, since the caller skips committers' items without counting them."""
    L = cfg["labels"]
    typ = "is:pr draft:false" if kind == "pr" else "is:issue"
    base = f"repo:{repo} {typ} is:open"
    states = " ".join(f'-label:"{L[k]}"' for k in ("passed", "waiting", "maintainer"))
    searches = [
        ("retriage", f'{base} label:"{L["retriage"]}" sort:updated-desc', 30),
        ("responded", f'{base} label:"{L["waiting"]}" sort:updated-desc', 50),
        ("new", f"{base} {states} sort:{order}", 100),
    ]
    out, seen = [], set()
    for reason, q, n in searches:
        for node in gh.graphql(_SEARCH_QUERY, {"q": q, "n": n})["search"]["nodes"]:
            if not node or node["number"] in seen or _is_bot(node):
                continue
            if reason == "responded":
                labeled = [x["createdAt"] for x in node["timelineItems"]["nodes"]
                           if x.get("__typename") == "LabeledEvent" and x["label"]["name"] == L["waiting"]]
                if not labeled or not _author_acted_since(node, max(labeled)):
                    continue
            if reason == "new" and S.days_since(node["createdAt"]) * 1440 < cfg["thresholds"]["min_age_minutes"]:
                continue
            seen.add(node["number"])
            out.append({"kind": kind, "number": node["number"], "reason": reason, "title": node["title"], "author": _login(node),
                        "association": node.get("authorAssociation"), "labels": [x["name"] for x in node["labels"]["nodes"]]})
    return out
