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
"""Hard signals: pure functions over what GitHub returned. No network, no model.

Everything the bot may act on by itself is decided from these; the model only adds soft judgements on top
(see decide.py).
"""

from __future__ import annotations

import re
from datetime import datetime, timezone

# Bidi controls, zero-width characters, line/paragraph separators, BOM and soft hyphen.
HIDDEN = re.compile("[‪-‮⁦-⁩​-‏  ﻿­]")


def sanitize(text, limit: int = 6000) -> str:
    """Contributor text made safe to hand to a model: hidden characters removed, length capped."""
    s = HIDDEN.sub("", str(text or "")).replace("\r\n", "\n")
    return s if len(s) <= limit else f"{s[:limit]}\n[... truncated, {len(s) - limit} more characters]"


def parse_time(iso: str | None) -> datetime | None:
    return datetime.fromisoformat(iso.replace("Z", "+00:00")) if iso else None


def days_since(iso: str | None, now: datetime | None = None) -> float:
    t = parse_time(iso)
    if t is None:
        return 0.0
    return ((now or datetime.now(timezone.utc)) - t).total_seconds() / 86400


# ---------------------------------------------------------------- title

# .github/workflows/ci-semantic-pull-request.yml
TITLE_TYPES = ["cleanup", "feat", "fix", "improve", "refactor", "revert"]
TITLE_SCOPES = ["admin", "bk", "broker", "build", "ci", "cli", "client", "doc", "fn", "io", "meta", "misc", "ml", "monitor",
                "offload", "proxy", "schema", "sec", "site", "storage", "test", "txn", "ws", "zk", "pip"]


def title_problem(title: str) -> str | None:
    """Why a title breaks the semantic-title rules, or None."""
    m = re.match(r"^\[(\w*?)\](?:\[(.*?)\])?\s*(.*)$", (title or "").strip())
    if not m:
        return "it does not start with `[type]`"
    type_, scope, subject = m.groups()
    if type_ not in TITLE_TYPES:
        return f"`[{type_}]` is not one of the types ({', '.join(f'`{t}`' for t in TITLE_TYPES)})"
    if scope is not None and any(s.strip() not in TITLE_SCOPES for s in scope.split(",")):
        return "the second bracket is not one of the components"  # the scope is not echoed: it is free text
    if not subject.strip():
        return "the summary after the prefix is empty"
    return None


# ---------------------------------------------------------------- PR template


def strip_comments(s) -> str:
    return re.sub(r"<!--.*?-->", "", str(s or ""), flags=re.S)


def section(body, heading: str) -> str | None:
    """The text under a `### heading`, without HTML comments; None when the heading is not there."""
    lines = str(body or "").replace("\r\n", "\n").split("\n")
    pat = re.compile(rf"^#{{1,4}}\s*{re.escape(heading)}\s*:?\s*$", re.I)
    start = next((i for i, line in enumerate(lines) if pat.match(line.strip())), None)
    if start is None:
        return None
    # The section runs to the next heading of the same or a higher level; deeper headings belong to it.
    level = len(lines[start].strip()) - len(lines[start].strip().lstrip("#"))
    end = next((i for i in range(start + 1, len(lines)) if re.match(rf"^#{{1,{level}}}\s+\S", lines[i])), len(lines))
    return strip_comments("\n".join(lines[start + 1:end])).strip()


def pr_template_check(body) -> dict:
    """How the PR description follows .github/PULL_REQUEST_TEMPLATE.md."""
    b = str(body or "")

    def state(h):
        s = section(b, h)
        return "missing" if s is None else "empty" if len(re.sub(r"[\s*_-]", "", s)) < 15 else "ok"

    verifying = section(b, "Verifying this change")
    out = {
        "motivation": state("Motivation"),
        "modifications": state("Modifications"),
        "verifying": "missing" if verifying is None else "ok",
        # All three alternatives of the template are still there: the author did not pick one.
        "verifying_not_picked": bool(verifying) and all(
            x in verifying for x in ("trivial rework", "already covered by existing tests", "added tests and can be verified")),
        "checklist": "ok" if re.search(r"Does this pull request potentially affect", b, re.I) else "missing",
        "placeholder_left": bool(re.search(r"(Fixes|Main Issue|PIP):?\s*#xyz", strip_comments(b), re.I)),
    }
    problems = []
    if out["motivation"] != "ok":
        problems.append(f"the **Motivation** section is {out['motivation']}")
    if out["modifications"] != "ok":
        problems.append(f"the **Modifications** section is {out['modifications']}")
    if out["verifying"] == "missing":
        problems.append("the **Verifying this change** section is missing")
    elif out["verifying_not_picked"]:
        problems.append("**Verifying this change** still lists all the template alternatives; "
                        "keep the one that applies and describe the tests")
    if out["checklist"] == "missing":
        problems.append("the **Does this pull request potentially affect** checklist was removed")
    if out["placeholder_left"]:
        problems.append("the `#xyz` placeholders are still in the description")
    out["problems"] = problems
    # Missing structure, as opposed to a detail to tidy up.
    out["followed"] = out["motivation"] == "ok" and out["modifications"] == "ok"
    return out


def referenced_issues(body, repo: str = "apache/pulsar") -> list[int]:
    """Issue numbers the PR says it fixes or belongs to."""
    pat = re.compile(
        rf"\b(?:fix(?:es|ed)?|clos(?:e|es|ed)|resolv(?:e|es|ed)|main issue)\s*:?\s*(?:https://github\.com/{re.escape(repo)}/issues/|#)(\d+)",
        re.I)
    return sorted({int(m.group(1)) for m in pat.finditer(strip_comments(body))})


def regression_refs(texts: list[str], exclude: set[int] | None = None, repo: str = "apache/pulsar") -> list[int]:
    """Numbers the text blames for a regression ("regression from #N", "caused by #N", "since #N", ...).

    Only candidates: collect.py keeps those that are merged pull requests. "Regression tests for #N" is not blame.
    """
    pat = re.compile(
        r"\b(?:regression(?!\s+tests?\b)|regressed|caused by|introduced (?:by|in|with)|broken? (?:by|in)|since)\b[^.\n]{0,80}?"
        rf"(?:#|https://github\.com/{re.escape(repo)}/pull/)(\d+)", re.I)
    found: list[int] = []
    for t in texts:
        for m in pat.finditer(strip_comments(t)):
            n = int(m.group(1))
            if n not in found and n not in (exclude or set()):
                found.append(n)
    return found[:3]


# ---------------------------------------------------------------- issue template


def willing_to_submit_pr(body) -> bool:
    """The issue author ticked "I'm willing to submit a PR!"."""
    # Not inside a code block or a quote: an example of a ticked box is not an offer.
    text = re.sub(r"```.*?```|~~~.*?~~~", "", strip_comments(body), flags=re.S)
    return bool(re.search(r"^\s{0,3}[-*]\s*\[[xX]\]\s*I'm willing to submit a PR!", text, re.M))


ISSUE_FORMS = {
    "bug": ["Search before reporting", "User environment", "Issue Description", "Reproducing the issue"],
    "enhancement": ["Search before reporting", "Motivation"],
}


def _empty(s: str | None, shortest: int = 10) -> bool:
    return not s or bool(re.fullmatch(r"_No response_", s.strip(), re.I)) or len(re.sub(r"\s", "", s)) < shortest


# A number after one of these is the version of something else.
_OTHER_VERSION = re.compile(
    r"\b(?:ubuntu|debian|centos|rhel|rocky|alpine|fedora|macos|mac os|windows|linux|kernel|java|jdk|jre|openjdk|temurin|"
    r"kubernetes|k8s|docker|helm|python|golang|go|node|bookkeeper|zookeeper)\s*(?:version\s*)?[:=]?\s*v?\d+(?:\.\d+)*", re.I)


def has_pulsar_version(env: str) -> bool:
    """A release, a branch or a commit, once the versions of the OS, the JDK and the like are set aside."""
    rest = _OTHER_VERSION.sub(" ", env or "")
    return bool(re.search(r"\b\d+\.\d+(\.\d+)?\b|\bmaster\b|\bbranch-\d|\b[0-9a-f]{7,40}\b", rest, re.I))


def issue_template_check(body, labels: list[str]) -> dict:
    """How an issue follows the issue form of its type."""
    if "type/bug" in labels:
        kind = "bug"
    elif "type/enhancement" in labels or "type/feature" in labels:
        kind = "enhancement"
    elif "type/flaky-tests" in labels:
        kind = "flaky-test"
    elif section(body, "User environment") is not None:
        kind = "bug"
    elif section(body, "Motivation") is not None:
        kind = "enhancement"
    else:
        kind = "unknown"
    required = ISSUE_FORMS.get(kind, [])
    missing = [h for h in required
               if section(body, h) is None or (h != "Search before reporting"
                                               and _empty(section(body, h), 3 if h == "User environment" else 10))]
    env = section(body, "User environment") or ""
    return {
        "kind": kind,
        "used_form": bool(required) and any(section(body, h) is not None for h in required),
        "missing": missing,
        "has_version": has_pulsar_version(env),
        "has_logs": not _empty(section(body, "Error messages")) or bool(re.search(r"```.{80,}?```", str(body or ""), re.S)),
        "willing_to_submit_pr": willing_to_submit_pr(body),
    }


# ---------------------------------------------------------------- restricted files and diff scan

RESTRICTED = [
    (re.compile(r"^\.github/(workflows|actions)/"), "ci"),
    (re.compile(r"^\.asf\.yaml$"), "asf"),
    (re.compile(r"^\.github/(dependabot\.yml|labeler\.yml|changes-filter\.yaml|CODEOWNERS)$"), "ci"),
]
BUILD = [
    (re.compile(r"(^|/)(build\.gradle(\.kts)?|settings\.gradle(\.kts)?|gradle\.properties|[^/]*\.gradle(\.kts)?|pom\.xml)$"), "build script"),
    (re.compile(r"(^|/)(gradlew(\.bat)?|mvnw(\.cmd)?)$|(^|/)gradle/wrapper/|(^|/)\.mvn/"), "build wrapper"),
    (re.compile(r"(^|/)build-logic/|(^|/)buildSrc/|(^|/)gradle/.*\.versions\.toml$"), "build logic"),
    (re.compile(r"\.(sh|bash|zsh|ps1|bat|cmd)$|^bin/|^build/"), "script"),
    (re.compile(r"(^|/)Dockerfile[^/]*$|(^|/)docker-compose[^/]*\.ya?ml$"), "container build"),
    (re.compile(r"(^|/)(package\.json|setup\.py|pyproject\.toml|go\.mod|requirements[^/]*\.txt)$"), "package manifest"),
]


def restricted_files(paths: list[str]) -> dict:
    """Files only committers change (CI, .asf.yaml), and build/script files that deserve a careful look."""
    out: dict = {"ci": [], "asf": [], "build": []}
    for p in paths:
        r = next((kind for pat, kind in RESTRICTED if pat.search(p)), None)
        if r:
            out[r].append(p)
            continue
        b = next((why for pat, why in BUILD if pat.search(p)), None)
        if b:
            out["build"].append({"path": p, "why": b})
    return out


# High-risk shapes in ADDED lines. A tripwire for a maintainer, never something to say in public.
RISK = [
    ("download piped to a shell", re.compile(r"\b(curl|wget|iwr|Invoke-WebRequest)\b[^\n|]*\|\s*(sudo\s+)?(ba|z|da)?sh\b", re.I)),
    ("reverse shell shape", re.compile(r"/dev/tcp/|\bnc\b[^\n]*\s-e\s|\bbash\s+-i\b|socat\b[^\n]*exec:", re.I)),
    ("decode-and-execute", re.compile(r"base64\s+(-d|--decode)[^\n]*\|\s*(ba)?sh|\beval\s*\(\s*(atob|Buffer\.from)|FromBase64String[^\n]*Invoke-Expression|\bIEX\b")),
    ("credential or key material access", re.compile(
        r"~/\.(ssh|aws|gnupg|docker/config|kube/config|netrc|npmrc|m2/settings|gradle/gradle\.properties)|\bid_(rsa|ed25519|ecdsa)\b|\.git-credentials|aws_secret_access_key", re.I)),
    ("crypto miner", re.compile(r"stratum\+tcp|\bxmrig\b|\bminerd\b|cryptonight", re.I)),
    ("CI secret exfiltration shape", re.compile(
        r"\$\{\{\s*secrets\.[^}]+\}\}[^\n]*\b(curl|wget|nc)\b|\bpull_request_target\b|ACTIONS_(RUNTIME|ID)_TOKEN|GITHUB_TOKEN[^\n]*\b(curl|wget|base64)\b", re.I)),
    ("hidden or bidirectional unicode", HIDDEN),
    ("persistence", re.compile(r"\bcrontab\b|\blaunchctl\b|LaunchAgents|systemctl\s+enable", re.I)),
    ("destructive command", re.compile(r"\brm\s+-rf\s+(/|~|\$HOME|\$\{?HOME)(\s|$)|\bmkfs\.|\bdd\s+if=[^\n]*of=/dev/", re.I)),
]
RISK_IN_BUILD = [
    ("runs a process in a build file", re.compile(
        r"\bRuntime\.getRuntime\(\)\.exec\b|\bnew\s+ProcessBuilder\b|\bexec\s*\{|commandLine\s*[(=]|<exec\b|exec-maven-plugin|maven-antrun-plugin")),
    ("downloads in a build file", re.compile(r"\b(curl|wget)\s+(-[a-zA-Z]+\s+)*https?://|new\s+URL\([^)]*\)\.(openStream|openConnection)")),
    ("new artifact repository", re.compile(r"maven\s*\{\s*url|<repository>|--extra-index-url|registry\s*=\s*https?:")),
    ("wrapper distribution URL", re.compile(r"distributionUrl\s*=|wrapperUrl\s*=")),
]
BINARY = re.compile(r"\.(jar|war|class|so|dylib|dll|exe|bin|node|wasm|pyc|zip|tar|tgz|gz|7z)$", re.I)


def scan_files(files: list[dict]) -> list[dict]:
    """High-risk hits in the added lines of the changed files: [{rule, path, text}]."""
    hits = []
    for f in files:
        path = f["path"]
        in_build = any(pat.search(path) for pat, _ in BUILD) or any(pat.search(path) for pat, _ in RESTRICTED)
        if BINARY.search(path) and f.get("status") != "removed":
            hits.append({"rule": "binary file added or changed", "path": path, "text": ""})
        for line in str(f.get("patch") or "").split("\n"):
            if not line.startswith("+") or line.startswith("+++"):
                continue
            for rule, pat in RISK + (RISK_IN_BUILD if in_build else []):
                if pat.search(line):
                    hits.append({"rule": rule, "path": path, "text": line[1:].strip()[:200]})
    per_rule: dict[str, int] = {}
    kept = []
    for h in hits:
        per_rule[h["rule"]] = per_rule.get(h["rule"], 0) + 1
        if per_rule[h["rule"]] <= 3:
            kept.append(h)
    return kept


# ---------------------------------------------------------------- security wording

_SECURITY = re.compile(
    r"\bCVE-\d{4}-\d+|\bvulnerabilit|\bexploit(able|ed|s)?\b|\bRCE\b|remote code execution|\bsecurity (fix|issue|hole|bug|flaw|bypass)"
    r"|\bauth(entication|orization) bypass|\bprivilege escalation", re.I)


def security_wording(text) -> bool:
    """The text reads like a vulnerability report or a security fix: never comment on it in public."""
    return bool(_SECURITY.search(strip_comments(text)))


# ---------------------------------------------------------------- account


def account_signals(author: dict, t: dict) -> dict:
    """The account rules of the dev@pulsar thread on the open-PR limit.

    No public activity, or contributions to a very high number of public repositories in the last 12 months.
    Not applied to authors with a track record in the repository.
    """
    p = author.get("profile")
    out = {"trusted": False, "trusted_why": None, "no_public_activity": False, "high_repo_spread": False,
           "new_account": False, "reasons": []}
    if author.get("bypass_user"):
        out.update(trusted=True, trusted_why="listed in bypass_users in .asf.yaml")
    elif (author.get("merged_prs") or 0) >= t["trusted_merged_prs"]:
        out.update(trusted=True, trusted_why=f"{author['merged_prs']} merged PRs in this repository")
    if not p:
        return out
    out["new_account"] = bool(p.get("created_at")) and days_since(p["created_at"]) < 730
    if out["trusted"]:
        return out
    contributions = p.get("public_contributions") or 0
    if contributions < t["min_public_contributions"]:
        out["no_public_activity"] = True
        out["reasons"].append(
            f"the GitHub profile shows almost no public activity in the last 12 months ({contributions} public contributions)")
    spread = max(p.get("repos_with_prs") or 0, p.get("repos_with_commits") or 0)
    if spread >= t["repo_spread"]:
        out["high_repo_spread"] = True
        out["reasons"].append(f"the account contributed to {spread} public repositories in the last 12 months")
    return out


# ---------------------------------------------------------------- issue ownership


def issue_ownership(pr: dict, t: dict) -> list[dict]:
    """CONTRIBUTING.md, "AI coding agents", checks 2 and 3: who owns the issue, and is there other work on it.

    One entry per linked issue, with `kind`:
      own             the PR author reported the issue
      author-has-pr   the issue author ticked "willing to submit a PR" and has an open PR for it
      author-willing  the issue author ticked it, has no PR yet, and the issue is younger than the grace period
      earlier-pr      someone else opened a PR for the issue before this one
      free            nothing in the way (also when the issue is assigned to the PR author)

    `owner_engaged`: the issue's author, or a committer, said something that could be an agreement: a comment on
    the PR, or a comment on the issue that names the PR or its author. Only then can the judge's reading of the
    discussion ("this was agreed") lift an ownership objection.
    """
    me = pr["author"]["login"]
    out = []
    for i in pr.get("linked_issues", []):
        # Only other people's PRs: the author's own earlier PR is not competing work.
        others = [p for p in i.get("open_prs", []) if p["number"] != pr["number"] and p["author"] != me]
        refs = re.compile(rf"@{re.escape(me)}\b|#{pr['number']}\b|/pull/{pr['number']}\b", re.I)
        engaged = any(c["author"] == i["author"] and not c.get("is_bot")
                      for c in pr.get("comments", []) + pr.get("reviews", [])) \
            or any((c["author"] == i["author"] or c.get("is_committer")) and refs.search(c.get("body") or "")
                   for c in i.get("comments", []))
        base = {"issue": i["number"], "issue_author": i["author"], "willing": i["willing_to_submit_pr"], "owner_engaged": engaged}
        by_issue_author = next((p for p in others if p["author"] == i["author"]), None)
        if i["author"] == me:
            out.append({**base, "kind": "own", "competing": [p["number"] for p in others]})
        elif me in i.get("assignees", []):
            out.append({**base, "kind": "free", "assigned": True})
        elif i["willing_to_submit_pr"] and by_issue_author:
            out.append({**base, "kind": "author-has-pr", "other_pr": by_issue_author["number"]})
        elif i["willing_to_submit_pr"] and days_since(i["created_at"]) < t["issue_author_grace_days"]:
            out.append({**base, "kind": "author-willing", "issue_age_days": int(days_since(i["created_at"]))})
        else:
            earlier = sorted((p for p in others if not p.get("is_draft") and p["created_at"] < pr["created_at"]),
                             key=lambda p: p["created_at"])
            if earlier:
                out.append({**base, "kind": "earlier-pr", "other_pr": earlier[0]["number"], "other_author": earlier[0]["author"]})
            else:
                out.append({**base, "kind": "free"})
    return out


# ---------------------------------------------------------------- review discussion


def unanswered(pr: dict, t: dict) -> dict:
    """Open review threads where someone else spoke last and the author has not answered for a while."""
    me = pr["author"]["login"]
    last_push = pr.get("last_commit_at") or ""
    found = []
    for th in pr.get("review_threads", []):
        if th.get("is_resolved") or th.get("is_outdated") or not th.get("comments"):
            continue
        last = th["comments"][-1]
        if last["author"] == me or last.get("is_bot"):
            continue
        if days_since(last["created_at"]) >= t["unanswered_days"]:
            found.append({"pushed_after": last_push > last["created_at"], "question": "?" in (last.get("body") or "")})
    return {"count": len(found), "ignored_while_pushing": sum(1 for x in found if x["pushed_after"]),
            "questions": sum(1 for x in found if x["question"])}


# ---------------------------------------------------------------- Personal CI


def fork_ci_claims(texts: list[str], author: str) -> list[dict]:
    """Links to a PR or a workflow run in the author's own fork: [{kind: 'pull'|'run', repo, id, url}]."""
    pat = re.compile(rf"https://github\.com/({re.escape(author)}/[\w.-]+)/(pull|actions/runs)/(\d+)", re.I)
    seen: dict[str, dict] = {}
    for t in texts:
        for m in pat.finditer(str(t or "")):
            seen[m.group(0).lower()] = {"kind": "pull" if m.group(2) == "pull" else "run", "repo": m.group(1),
                                        "id": int(m.group(3)), "url": m.group(0)}
    return list(seen.values())
