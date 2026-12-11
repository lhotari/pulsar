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

Whatever cannot be read completely is recorded in the item's `incomplete` list. decide.py then leaves the item
alone instead of deciding on partial data.
"""

from __future__ import annotations

import json
import re

from . import github as gh
from . import signals as S

MARKER = "pulsar-triage:v1"
_MARKER_RE = re.compile(rf"<!--\s*{re.escape(MARKER)}\s*(\{{.*?\}})\s*-->", re.S)
# Organization members are not necessarily committers of this repository: used only to decide whose permission
# is worth looking up.
WRITE_ASSOCIATIONS = ("MEMBER", "OWNER", "COLLABORATOR")
WRITE_PERMISSIONS = ("admin", "write")

_COMMENT = "author{login __typename} authorAssociation body createdAt"
_AUTHOR = """author{ login __typename ... on User { createdAt name company bio followers{totalCount}
    repositories(privacy:PUBLIC, ownerAffiliations:OWNER){totalCount}
    contributionsCollection{ totalCommitContributions totalPullRequestContributions totalIssueContributions
      totalPullRequestReviewContributions totalRepositoriesWithContributedPullRequests totalRepositoriesWithContributedCommits } } }"""
_LABEL_EVENTS = "... on LabeledEvent{createdAt label{name} actor{login}} ... on UnlabeledEvent{createdAt label{name} actor{login}}"
_PR_REF = "number state isDraft createdAt author{login} repository{nameWithOwner}"

# `last:` everywhere: on a long discussion the recent part is the one that decides (answers, agreements, the
# bot's own marker).
_PR_QUERY = """
query($owner:String!,$name:String!,$number:Int!){ repository(owner:$owner,name:$name){ isPrivate pullRequest(number:$number){
  number url title body state isDraft createdAt updatedAt authorAssociation additions deletions changedFiles
  baseRefName headRefOid headRepository{nameWithOwner}
  %(a)s
  labels(first:60){nodes{name}}
  closingIssuesReferences(first:10){totalCount nodes{number repository{nameWithOwner}}}
  comments(last:60){totalCount nodes{ %(c)s }}
  reviews(last:40){nodes{ databaseId author{login __typename} authorAssociation state body createdAt }}
  reviewThreads(last:60){nodes{ isResolved isOutdated comments(last:12){nodes{ %(c)s }} }}
  commits(last:1){nodes{commit{committedDate statusCheckRollup{state}}}}
  timelineItems(last:100,itemTypes:[LABELED_EVENT,UNLABELED_EVENT]){nodes{ __typename %(l)s }}
}}}""" % {"c": _COMMENT, "a": _AUTHOR, "l": _LABEL_EVENTS}

_ISSUE_QUERY = """
query($owner:String!,$name:String!,$number:Int!){ repository(owner:$owner,name:$name){ isPrivate issue(number:$number){
  number url title body state createdAt updatedAt authorAssociation
  %(a)s
  labels(first:60){nodes{name}}
  assignees(first:5){nodes{login}}
  comments(last:60){totalCount nodes{ %(c)s }}
  timelineItems(last:100,itemTypes:[CROSS_REFERENCED_EVENT,CONNECTED_EVENT,DISCONNECTED_EVENT,LABELED_EVENT,UNLABELED_EVENT]){nodes{ __typename
    ... on CrossReferencedEvent{ willCloseTarget source{ ... on PullRequest{ %(p)s } } }
    ... on ConnectedEvent{ subject{ ... on PullRequest{ %(p)s } } }
    ... on DisconnectedEvent{ subject{ ... on PullRequest{ %(p)s } } }
    %(l)s }}
}}}""" % {"c": _COMMENT, "a": _AUTHOR, "l": _LABEL_EVENTS, "p": _PR_REF}

_SEARCH_QUERY = """
query($q:String!,$n:Int!){ search(query:$q,type:ISSUE,first:$n){ nodes{ __typename
  ... on PullRequest{ number title isDraft createdAt authorAssociation lastEditedAt editor{login} author{login __typename}
    labels(first:60){nodes{name}}
    timelineItems(last:100,itemTypes:[LABELED_EVENT,ISSUE_COMMENT,PULL_REQUEST_COMMIT,PULL_REQUEST_REVIEW,HEAD_REF_FORCE_PUSHED_EVENT]){nodes{ __typename
      ... on LabeledEvent{createdAt label{name}} ... on IssueComment{createdAt author{login}}
      ... on PullRequestCommit{commit{committedDate}} ... on PullRequestReview{createdAt author{login}}
      ... on HeadRefForcePushedEvent{createdAt} }} }
  ... on Issue{ number title createdAt authorAssociation lastEditedAt editor{login} author{login __typename}
    labels(first:60){nodes{name}}
    timelineItems(last:100,itemTypes:[LABELED_EVENT,ISSUE_COMMENT]){nodes{ __typename
      ... on LabeledEvent{createdAt label{name}} ... on IssueComment{createdAt author{login}} }} }
}}}"""


def _login(node) -> str:
    return ((node or {}).get("author") or {}).get("login") or "ghost"


def _is_bot(node) -> bool:
    a = (node or {}).get("author") or {}
    return a.get("__typename") == "Bot" or str(a.get("login", "")).endswith("[bot]")


def _comment(c: dict) -> dict:
    return {"author": _login(c), "association": c.get("authorAssociation"), "is_bot": _is_bot(c), "is_committer": False,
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


def parse_bypass_users(asf_yaml: str) -> set[str]:
    """The logins under `bypass_users:` in .asf.yaml, lower-cased."""
    users: set[str] = set()
    lines = asf_yaml.splitlines()
    for i, line in enumerate(lines):
        if not re.match(r"^\s*bypass_users:\s*(#.*)?$", line):
            continue
        for entry in lines[i + 1:]:
            m = re.match(r"^\s*-\s*['\"]?([\w.-]+)['\"]?\s*(#.*)?$", entry)
            if m:
                users.add(m.group(1).lower())
            elif entry.strip() and not entry.strip().startswith("#"):
                break
    return users


def bypass_users(repo: str) -> set[str]:
    """Logins in `bypass_users` of .asf.yaml on the default branch (never the PR's copy)."""
    key = ("bypass", repo)
    if key not in _cache:
        try:
            _cache[key] = parse_bypass_users(
                gh.rest("GET", f"repos/{repo}/contents/.asf.yaml", accept="application/vnd.github.raw", raw=True))
        except gh.GitHubError as e:
            _cache[key] = set() if e.status == 404 else None
    return _cache[key]


def permission(repo: str, login: str) -> str | None:
    """The author's base permission on the repository (admin, write, read, none), or None when it cannot be read.

    The base `permission` is used, not `role_name`: a custom role name says nothing about write access.
    """
    key = ("perm", repo, login.lower())
    if key not in _cache:
        try:
            _cache[key] = gh.rest("GET", f"repos/{repo}/collaborators/{login}/permission").get("permission")
        except gh.GitHubError as e:
            _cache[key] = "none" if e.status == 404 else None
    return _cache[key]


def is_committer(repo: str, login: str) -> bool | None:
    p = permission(repo, login)
    return None if p is None else p in WRITE_PERMISSIONS


def bot_logins(cfg: dict) -> set[str]:
    """The identities whose comments carry the triage marker: the configured bot and whoever runs this."""
    if "bots" not in _cache:
        logins = {x.lower() for x in cfg["bot_logins"]}
        try:
            logins.add(gh.graphql("query{viewer{login}}")["viewer"]["login"].lower().removesuffix("[bot]"))
        except gh.GitHubError:
            pass
        _cache["bots"] = logins
    return _cache["bots"]


def author_info(repo: str, node: dict) -> dict:
    """Who wrote the item: permission on the repository, history in it, and the public profile figures."""
    login = _login(node)
    is_bot = _is_bot(node)
    key = ("author", repo, login.lower())
    if key not in _cache:
        info = {"login": login, "is_bot": is_bot, "permission": None, "is_committer": None, "bypass_user": False,
                "merged_prs": None, "open_prs": None, "issues_authored": None, "unread": []}
        if not is_bot and login != "ghost":
            info["permission"] = permission(repo, login)
            info["is_committer"] = is_committer(repo, login)
            if info["is_committer"] is None:
                info["unread"].append("the author's permission on the repository")
            bypass = bypass_users(repo)
            if bypass is None:
                info["unread"].append("bypass_users in .asf.yaml")
            info["bypass_user"] = login.lower() in (bypass or set())
            try:
                d = gh.graphql(
                    "query($m:String!,$o:String!,$i:String!){ m:search(query:$m,type:ISSUE){issueCount}"
                    " o:search(query:$o,type:ISSUE){issueCount} i:search(query:$i,type:ISSUE){issueCount} }",
                    {"m": f"repo:{repo} is:pr is:merged author:{login}", "o": f"repo:{repo} is:pr is:open author:{login}",
                     "i": f"repo:{repo} is:issue author:{login}"})
                info.update(merged_prs=d["m"]["issueCount"], open_prs=d["o"]["issueCount"], issues_authored=d["i"]["issueCount"])
            except gh.GitHubError:
                info["unread"].append("the author's history in the repository")
        _cache[key] = info
    out = dict(_cache[key])
    out["association"] = node.get("authorAssociation")
    out["profile"] = _profile(node.get("author"))
    return out


def _mark_committers(repo: str, comments: list[dict]) -> None:
    """Set `is_committer` on comments by people with write access. Looked up only for organization members."""
    for c in comments:
        if not c["is_bot"] and c["association"] in WRITE_ASSOCIATIONS:
            c["is_committer"] = bool(is_committer(repo, c["author"]))


# ---------------------------------------------------------------- items


def _label_facts(repo: str, labels: list[str], events: list[dict], cfg: dict) -> dict:
    """Who put on the labels that steer the tool. A label counts by who added it last."""
    L = cfg["labels"]

    def added_by(name):
        if name not in labels:
            return None
        return next((e["actor"] for e in reversed(events) if e["label"] == name and e["added"]), None)

    retriage, need_info = added_by(L["retriage"]), added_by(L["need_info"])
    return {
        # Re-triage is a committer's request. When the event is out of the timeline window the label is honoured:
        # only people with triage rights can label at all.
        "retriage_requested": L["retriage"] in labels and (retriage is None or bool(is_committer(repo, retriage))),
        "need_info_by_bot": bool(need_info) and need_info.lower().removesuffix("[bot]") in bot_logins(cfg),
    }


def find_marker(comments: list[dict], bots: set[str]) -> dict | None:
    """The state the bot left in its latest comment or review.

    Only a comment by the bot itself counts, and in it the LAST marker: the genuine one is appended at the end,
    so text that got into the body earlier cannot take its place. A malformed marker is ignored.
    """
    for c in sorted(comments, key=lambda c: c["created_at"] or "", reverse=True):
        if c["author"].lower().removesuffix("[bot]") not in bots:
            continue
        found = _MARKER_RE.findall(c["body"])
        if not found:
            continue
        try:
            state = json.loads(found[-1])
        except ValueError:
            continue
        requests = state.get("requests") if isinstance(state, dict) else None
        if not isinstance(requests, list) or not all(isinstance(x, str) for x in requests):
            continue
        return {"requests": requests, "round": state["round"] if isinstance(state.get("round"), int) else 1,
                "head": str(state.get("head", ""))[:40], "at": c["created_at"]}
    return None


def _linked_issue(repo: str, number: int) -> dict | None:
    """An issue of this repository with the open PRs that would close it. None when there is no such issue.
    Raises GitHubError when it cannot be read."""
    owner, name = repo.split("/")
    i = gh.graphql(_ISSUE_QUERY, {"owner": owner, "name": name, "number": number})["repository"]["issue"]
    if not i:
        return None
    # Only PRs that would close the issue count as work on it: a mention is not a claim.
    prs: dict[int, dict] = {}
    for n in i["timelineItems"]["nodes"]:
        t = n.get("__typename")
        p = n.get("source") or n.get("subject") or {}
        if not p.get("number") or (p.get("repository") or {}).get("nameWithOwner") != repo:
            continue
        if t == "DisconnectedEvent":
            prs.pop(p["number"], None)
        elif p.get("state") == "OPEN" and (t == "ConnectedEvent" or n.get("willCloseTarget")):
            prs[p["number"]] = {"number": p["number"], "author": _login(p), "created_at": p["createdAt"], "is_draft": p["isDraft"]}
    comments = [_comment(c) for c in i["comments"]["nodes"]]
    _mark_committers(repo, comments)
    return {
        "number": i["number"], "url": i["url"], "title": i["title"], "body": i["body"] or "", "state": i["state"],
        "author": _login(i), "created_at": i["createdAt"], "labels": [x["name"] for x in i["labels"]["nodes"]],
        "assignees": [a["login"] for a in i["assignees"]["nodes"]],
        "willing_to_submit_pr": S.willing_to_submit_pr(i["body"]),
        "open_prs": sorted(prs.values(), key=lambda p: p["number"]),
        "comments": comments,
    }


def verify_fork_ci(claims: list[dict], head_sha: str) -> list[dict]:
    """Does the fork PR or workflow run the author points at exist, is it for this head, and did it pass?

    `conclusion` is "success" only when at least one run succeeded and none failed; all-skipped is "none".
    """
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
                runs = gh.rest("GET", f"repos/{c['repo']}/actions/runs?head_sha={sha}&per_page=50").get("workflow_runs", [])
                concl = [x.get("conclusion") or x.get("status") for x in runs]
                done = [x for x in concl if x != "skipped"]
                r.update(exists=True, for_this_head=sha == head_sha, runs=len(runs),
                         conclusion=("none" if not done else "failure" if any(x in ("failure", "timed_out", "cancelled") for x in done)
                                     else "success" if all(x == "success" for x in done) else "in_progress"))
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


MAX_LINKED_ISSUES = 5


def collect_pr(repo: str, number: int, cfg: dict) -> dict:
    owner, name = repo.split("/")
    # The check rollup needs permissions a token may not have; without it the failing-CI rule is simply off.
    data = gh.graphql(_PR_QUERY, {"owner": owner, "name": name, "number": number}, tolerate=("statusCheckRollup",))["repository"]
    p = data["pullRequest"]
    if not p:
        raise gh.GitHubError(404, f"no pull request #{number} in {repo}")
    limit = cfg["limits"]["files"]
    raw_files = gh.rest_all(f"repos/{repo}/pulls/{number}/files", limit)
    files = [{"path": f["filename"], "previous_path": f.get("previous_filename"), "status": f["status"],
              "additions": f["additions"], "deletions": f["deletions"], "patch": f.get("patch") or ""} for f in raw_files]
    comments = [_comment(c) for c in p["comments"]["nodes"]]
    reviews = [{**_comment(r), "state": r["state"], "id": r.get("databaseId")} for r in p["reviews"]["nodes"]]
    threads = [{"is_resolved": t["isResolved"], "is_outdated": t["isOutdated"],
                "comments": [_comment(c) for c in t["comments"]["nodes"]]} for t in p["reviewThreads"]["nodes"]]
    _mark_committers(repo, comments + reviews)
    author = author_info(repo, p)
    incomplete = list(author["unread"])
    if p["changedFiles"] > len(files):
        incomplete.append(f"the changed files ({len(files)} of {p['changedFiles']} read)")
    # Only issues of this repository: a closing reference to another repository's issue has a number that means
    # something else here.
    closing = p["closingIssuesReferences"]
    issue_numbers = sorted({n["number"] for n in closing["nodes"] if n["repository"]["nameWithOwner"] == repo}
                           | set(S.referenced_issues(p["body"], repo)))
    if len(issue_numbers) > MAX_LINKED_ISSUES or closing["totalCount"] > len(closing["nodes"]):
        incomplete.append(f"the linked issues (more than {MAX_LINKED_ISSUES})")
    linked = []
    for n in issue_numbers[:MAX_LINKED_ISSUES]:
        try:
            issue = _linked_issue(repo, n)
        except gh.GitHubError:
            incomplete.append(f"linked issue #{n}")
            continue
        if issue:
            linked.append(issue)
    last = (p["commits"]["nodes"] or [{}])[-1].get("commit") or {}
    own_texts = [p["body"] or ""] + [c["body"] for c in comments + reviews if c["author"] == author["login"]]
    blamed = S.regression_refs([p["title"], p["body"] or ""] + [i["title"] + "\n" + i["body"] for i in linked],
                               exclude={number, *issue_numbers})
    bots = bot_logins(cfg)
    labels, events = [x["name"] for x in p["labels"]["nodes"]], _label_events(p["timelineItems"]["nodes"])
    return {
        "kind": "pr", "repo": repo, "private": data["isPrivate"], "number": p["number"], "url": p["url"], "title": p["title"],
        "body": p["body"] or "", "state": p["state"], "is_draft": p["isDraft"], "created_at": p["createdAt"],
        "updated_at": p["updatedAt"], "base": p["baseRefName"], "head_sha": p["headRefOid"],
        "head_repo": (p.get("headRepository") or {}).get("nameWithOwner"),
        "additions": p["additions"], "deletions": p["deletions"], "changed_files": p["changedFiles"],
        "labels": labels, "author": author, "files": files,
        "last_commit_at": last.get("committedDate"), "ci_state": (last.get("statusCheckRollup") or {}).get("state"),
        "comments": comments, "reviews": reviews, "review_threads": threads,
        "label_events": events, **_label_facts(repo, labels, events, cfg),
        "linked_issues": linked, "regression_prs": regression_prs(repo, blamed),
        "fork_ci": verify_fork_ci(S.fork_ci_claims(own_texts, author["login"]), p["headRefOid"]),
        "previous": find_marker(comments + reviews, bots),
        # The bot's own blocking reviews that are still in force: dismissed once their reason is gone.
        "bot_blocking_reviews": [r["id"] for r in reviews if r["state"] == "CHANGES_REQUESTED" and r["id"]
                                 and r["author"].lower().removesuffix("[bot]") in bots and _MARKER_RE.search(r["body"])],
        "incomplete": incomplete,
    }


def collect_issue(repo: str, number: int, cfg: dict) -> dict:
    owner, name = repo.split("/")
    data = gh.graphql(_ISSUE_QUERY, {"owner": owner, "name": name, "number": number})["repository"]
    i = data["issue"]
    if not i:
        raise gh.GitHubError(404, f"no issue #{number} in {repo}")
    comments = [_comment(c) for c in i["comments"]["nodes"]]
    author = author_info(repo, i)
    labels, events = [x["name"] for x in i["labels"]["nodes"]], _label_events(i["timelineItems"]["nodes"])
    return {
        "kind": "issue", "repo": repo, "private": data["isPrivate"], "number": i["number"], "url": i["url"], "title": i["title"],
        "body": i["body"] or "", "state": i["state"], "created_at": i["createdAt"], "updated_at": i["updatedAt"],
        "labels": labels, "author": author,
        "assignees": [a["login"] for a in i["assignees"]["nodes"]], "comments": comments,
        "label_events": events, **_label_facts(repo, labels, events, cfg), "previous": find_marker(comments, bot_logins(cfg)),
        "incomplete": list(author["unread"]),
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


def candidates(repo: str, kind: str, cfg: dict, order: str = "updated-desc") -> list[dict]:
    """Open items to look at now, in this order: re-triage requested by a committer, the author responded to a
    request, never triaged. Three searches in all, whatever the number of open items; the caller applies the limits.

    A committer's pull request that is already ranked carries a priority label and no state label; the third
    search leaves those out so that they cannot fill its page.
    """
    L = cfg["labels"]
    typ = "is:pr draft:false" if kind == "pr" else "is:issue"
    base = f"repo:{repo} {typ} is:open"
    done = " ".join(f'-label:"{L[k]}"' for k in ("passed", "waiting", "maintainer", "priority_high", "priority_medium", "priority_low"))
    searches = [
        ("retriage", f'{base} label:"{L["retriage"]}" sort:updated-desc', 50),
        ("responded", f'{base} label:"{L["waiting"]}" sort:updated-desc', 100),
        ("new", f"{base} {done} sort:{order}", 100),
    ]
    out, seen = [], set()
    for reason, q, n in searches:
        for node in gh.graphql(_SEARCH_QUERY, {"q": q, "n": n})["search"]["nodes"]:
            if not node or node["number"] in seen or _is_bot(node):
                continue
            if reason == "responded":
                labeled = [x["createdAt"] for x in node["timelineItems"]["nodes"]
                           if x.get("__typename") == "LabeledEvent" and x["label"]["name"] == L["waiting"]]
                # The label event fell out of the timeline window: a lot happened since, so look again.
                if labeled and not _author_acted_since(node, max(labeled)):
                    continue
            if reason == "new" and S.days_since(node["createdAt"]) * 1440 < cfg["thresholds"]["min_age_minutes"]:
                continue
            seen.add(node["number"])
            out.append({"kind": kind, "number": node["number"], "reason": reason, "title": node["title"], "author": _login(node),
                        "association": node.get("authorAssociation"), "labels": [x["name"] for x in node["labels"]["nodes"]]})
    return out
