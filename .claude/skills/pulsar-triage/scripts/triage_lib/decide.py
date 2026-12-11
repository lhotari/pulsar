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
"""The triage rules: hard signals plus the model's verdict in, a plan of labels and one comment out.

Pure: no network. The model's verdict is a set of enums and booleans (see VERDICT_FIELDS). It can make the outcome
stricter only together with a hard signal or at medium/high confidence, and it can never by itself cause a close,
a "request changes" review, or a public statement about a diff.
"""

from __future__ import annotations

from . import signals as S
from . import templates as T

LEVELS = ("none", "some", "strong")
VERDICT_FIELDS = {
    "pr": {
        "low_effort": LEVELS,            # the description and replies show no human thought about the change
        "real_user": LEVELS,             # evidence that the author runs Pulsar (versions, environment, logs, scenario)
        "untested": (True, False),       # evident that the change was not built or tested
        "complex_change": (True, False),  # concurrency, protocol, storage format, public API or broad refactoring
        "ignores_review_questions": (True, False),
        "confirmed_oversight": (True, False),  # the author answered, in their own words, that they verified the change
        "coordinated_with_issue_author": (True, False),  # the issue author or a committer agreed to this PR on the issue
        "linked_issue_quality": ("na", "low", "ok", "high"),
        "security_sensitive": (True, False),
        "confidence": ("low", "medium", "high"),
    },
    "issue": {
        "needs_info": ("version", "environment", "reproduction", "logs", "expected_behavior"),  # a list of these
        "is_support_question": (True, False),
        "low_effort": LEVELS,
        "real_user": LEVELS,
        "quality": ("low", "ok", "high"),
        "security_sensitive": (True, False),
        "confidence": ("low", "medium", "high"),
    },
}
NEUTRAL = {
    "pr": {"low_effort": "none", "real_user": "none", "untested": False, "complex_change": False,
           "ignores_review_questions": False, "confirmed_oversight": False, "coordinated_with_issue_author": False,
           "linked_issue_quality": "na", "security_sensitive": False, "confidence": "low", "note": ""},
    "issue": {"needs_info": [], "is_support_question": False, "low_effort": "none", "real_user": "none", "quality": "ok",
              "security_sensitive": False, "confidence": "low", "note": ""},
}


def validate_verdict(kind: str, v: dict | None) -> tuple[dict, list[str]]:
    """The verdict with every field checked against its allowed values; unknown or invalid fields fall back to neutral."""
    out = dict(NEUTRAL[kind])
    errors = []
    for k, val in (v or {}).items():
        allowed = VERDICT_FIELDS[kind].get(k)
        if k == "note":
            out[k] = S.sanitize(val, 400)
        elif allowed is None:
            errors.append(f"unknown field {k}")
        elif k == "needs_info":
            if isinstance(val, list) and all(x in allowed for x in val):
                out[k] = sorted(set(val))
            else:
                errors.append(f"needs_info must be a list of {list(allowed)}")
        elif val in allowed and type(val) is type(allowed[0]):
            out[k] = val
        else:
            errors.append(f"{k} must be one of {list(allowed)}")
    return out, errors


def compute_signals(item: dict, cfg: dict) -> dict:
    """Every hard signal for an item. This is what the rules, the agent tools and the summary read."""
    t = cfg["thresholds"]
    texts = [item["title"], item["body"]]
    sig = {"account": S.account_signals(item["author"], t), "security_wording": S.security_wording("\n".join(texts))}
    if item["kind"] == "pr":
        paths = [f["path"] for f in item["files"]]
        # A rename away from a protected path is a change to it as well.
        touched = paths + [f["previous_path"] for f in item["files"] if f.get("previous_path")]
        sig.update(
            title_problem=S.title_problem(item["title"]),
            template=S.pr_template_check(item["body"]),
            restricted=S.restricted_files(touched),
            scan_hits=S.scan_files(item["files"]),
            ownership=S.issue_ownership(item, t),
            unanswered=S.unanswered(item, t),
            large=item["additions"] + item["deletions"] >= t["large_change_lines"] or item["changed_files"] >= t["large_change_files"],
            has_tests=any("/src/test/" in p or p.startswith("tests/") for p in paths),
            # Evidence only when it is for the commit under review.
            fork_ci_ok=any(c["exists"] and c.get("conclusion") == "success" and c.get("for_this_head") for c in item["fork_ci"]),
            fork_ci_stale=bool(item["fork_ci"]) and all(c["exists"] and c.get("for_this_head") is False for c in item["fork_ci"]),
            fork_ci_missing=[c for c in item["fork_ci"] if not c["exists"] and c.get("error") == "not found"],
        )
    else:
        sig["template"] = S.issue_template_check(item["body"], item["labels"])
    return sig


def skip_reason(item: dict) -> str | None:
    a = item["author"]
    if item["state"] != "OPEN":
        return "not open"
    if a["is_bot"]:
        return "bot author"
    if item["kind"] == "pr" and item.get("is_draft"):
        return "draft"
    # Nothing is decided on partial data: a failed lookup must not turn into a label or a comment.
    if item.get("incomplete"):
        return "could not be read completely: " + "; ".join(item["incomplete"])
    if a["is_committer"] and item["kind"] == "issue":
        return "author is a committer"
    return None


def rank_only(item: dict) -> bool:
    """A committer's pull request: it gets a priority label and nothing else. No gate, no requests, no comment."""
    return item["kind"] == "pr" and bool(item["author"]["is_committer"])


def _regression(item: dict) -> tuple[int, str | None]:
    """The PR fixes a regression that a merged PR caused. It ranks higher when its author is a committer or wrote
    the PR that caused the regression: the people best placed to fix it quickly and correctly."""
    blamed = item.get("regression_prs") or []
    if not blamed:
        return 0, None
    me = item["author"]["login"]
    refs = ", ".join(f"#{b['number']} by `{b['author']}`" for b in blamed)
    if item["author"]["is_committer"] or any(b["author"] == me for b in blamed):
        return 2, f"fixes a regression from {refs}: ranked higher"
    return 0, f"refers to a regression from {refs}; the author is neither its author nor a committer, so no boost"


def _value_score(item: dict, sig: dict) -> int:
    """The part of the ranking that comes from hard signals about the PR itself."""
    score = 2 if any(o["kind"] == "own" for o in sig["ownership"]) else 0
    score += 1 if any("type/bug" in i["labels"] for i in item["linked_issues"]) else 0
    score += 1 if sig["has_tests"] else 0
    return score


def _priority(score: int) -> str:
    return "high" if score >= 4 else "medium" if score >= 2 else "low"


def decide(item: dict, cfg: dict, verdict: dict | None = None, sig: dict | None = None) -> dict:
    kind = item["kind"]
    L, enforce = cfg["labels"], cfg["enforce"]
    sig = sig or compute_signals(item, cfg)
    v, _ = validate_verdict(kind, verdict)
    sure = v["confidence"] != "low"
    plan = {"kind": kind, "number": item["number"], "url": item["url"], "title": item["title"], "author": item["author"]["login"],
            "skip": skip_reason(item), "state": None, "flags": [], "value": [], "priority": None, "requests": [],
            "proposals": [], "notes": [], "labels_add": [], "labels_remove": [], "comment": None, "review": None,
            "close": False, "llm": verdict is not None, "verdict": v, "head_sha": item.get("head_sha"),
            "updated_at": item.get("updated_at"), "rank_only": False, "dismiss_reviews": [], "refresh_waiting": False}
    if plan["skip"]:
        return plan
    if rank_only(item):
        boost, note = _regression(item)
        score = 1 + _value_score(item, sig) + boost  # 1: a committer has a track record
        if note:
            plan["notes"].append(note)
        plan.update(rank_only=True, llm=False, priority=_priority(score), score=score)
        want = {L[f"priority_{plan['priority']}"]}
        # Everything else of ours goes, including what an earlier run added while the permission was unreadable.
        mine = {L[k] for k in L if k != "need_info"}
        have = set(item["labels"])
        plan["labels_add"] = sorted(want - have)
        plan["labels_remove"] = sorted((have & mine) - want)
        plan["dismiss_reviews"] = list(item.get("bot_blocking_reviews") or [])
        return plan
    author = item["author"]["login"]
    prev = item.get("previous") or {}
    prev_codes = set(prev.get("requests", []))
    retriage = bool(item.get("retriage_requested", L["retriage"] in item["labels"]))
    judged = verdict is not None and sure
    account = sig["account"]
    requests, flags, proposals, notes = plan["requests"], plan["flags"], plan["proposals"], plan["notes"]
    silent = False  # nothing is said in public
    score = 0

    can_block = item["author"]["is_committer"] is False

    # 1. Security: no public statement of any kind. A maintainer routes it (SECURITY.md).
    if sig["security_wording"] or v["security_sensitive"]:
        silent = True
        proposals.append({"action": "maintainer", "private": True,
                          "reason": "reads like a security report or a security fix: handle per SECURITY.md, do not discuss in public"})

    if kind == "pr":
        r = sig["restricted"]
        # 2. CI and .asf.yaml are changed only by committers.
        if (r["ci"] or r["asf"]) and can_block:
            flags.append("restricted")
            requests.append({"code": "restricted-files", "files": r["ci"] + r["asf"]})
            proposals.append({"action": "request_changes", "reason": "changes " + ", ".join(T.code(p) for p in r["ci"] + r["asf"])})
        if sig["scan_hits"]:
            if "restricted" not in flags:
                flags.append("restricted")
            hits = "; ".join(f"{h['rule']} in {T.code(h['path'])}" for h in sig["scan_hits"][:5])
            proposals.append({"action": "maintainer", "reason": f"high-risk shapes in the diff, look before approving CI: {hits}"})
        elif r["build"]:
            notes.append("changes build or script files: " + ", ".join(T.code(b["path"]) for b in r["build"][:6]))

        # 3. Issue ownership and overlapping work (CONTRIBUTING.md, AI coding agents, checks 2 and 3).
        for o in sig["ownership"]:
            if o["kind"] == "own":
                if o["competing"]:
                    notes.append(f"issue #{o['issue']} is the author's own; other open PRs for it: "
                                 + ", ".join(f"#{n}" for n in o["competing"]))
            elif o["kind"] in ("author-has-pr", "author-willing") and can_block:
                owner = f"issue #{o['issue']} belongs to @{o['issue_author']} " \
                    + (f"(open PR #{o['other_pr']})" if o.get("other_pr") else "(willing to submit a PR)")
                # The objection is lifted only by the judge's reading AND a comment from the issue's author or a
                # committer that could carry the agreement. One issue's agreement does not cover another issue.
                if judged and v["coordinated_with_issue_author"] and o["owner_engaged"]:
                    notes.append(f"issue #{o['issue']} has an owner, but the discussion shows this PR was agreed")
                    continue
                # Nobody read the discussion, or the reading is unsure or unsupported: a maintainer decides, and
                # nothing is said in public or closed.
                if not judged or v["coordinated_with_issue_author"]:
                    why = "the discussion was not read for an agreement" if verdict is None else \
                        "the judge is unsure whether this PR was agreed" if not sure else \
                        "the judge saw an agreement, but there is no comment from the issue's author or a committer to support it"
                    proposals.append({"action": "maintainer", "reason": f"{owner}; {why}"})
                    continue
                flags.append("duplicate")
                code = "duplicate-author-has-pr" if o["kind"] == "author-has-pr" else "duplicate-author-willing"
                requests.append({"code": code, "issue": o["issue"], "issue_author": o["issue_author"], "other_pr": o.get("other_pr")})
                proposals.append({"action": "close", "reason": owner})
            elif o["kind"] == "earlier-pr" and not account["trusted"]:
                flags.append("duplicate")
                requests.append({"code": "duplicate-earlier-pr", "issue": o["issue"], "other_pr": o["other_pr"]})

        # 4. A human is in the loop and is accountable.
        reasons = list(account["reasons"])
        if sig["fork_ci_missing"]:
            requests.append({"code": "fork-ci-missing", "url": sig["fork_ci_missing"][0]["url"]})
            reasons.append("the description links a Personal CI run that does not exist")
        soft = []
        if v["low_effort"] == "strong" and sure:
            soft.append("the description and the replies do not show that a person reviewed the change")
        if v["ignores_review_questions"] and sure and sig["unanswered"]["count"]:
            soft.append("review questions are unanswered while the code keeps changing")
        if (reasons or soft) and not account["trusted"]:
            answered = v["confirmed_oversight"] and sure and "accountability" in prev_codes
            if answered:
                notes.append("the author answered the accountability reminder in their own words")
            else:
                flags.append("accountability")
                requests.append({"code": "accountability", "reasons": reasons + soft})
                score -= 2
        elif soft:
            notes.append("soft accountability signals on a trusted author: " + "; ".join(soft))

        # 5. Template and title.
        if not sig["template"]["followed"]:
            requests.append({"code": "template", "problems": sig["template"]["problems"]})
            score -= 1
        elif sig["template"]["problems"]:
            notes.append("template details: " + "; ".join(sig["template"]["problems"]))
        if sig["title_problem"]:
            requests.append({"code": "title", "problem": sig["title_problem"]})

        # 6. Review feedback and testing.
        if sig["unanswered"]["count"] and (sig["unanswered"]["ignored_while_pushing"] or (v["ignores_review_questions"] and sure)):
            requests.append({"code": "unanswered", "count": sig["unanswered"]["count"]})
        if not sig["fork_ci_ok"] and not account["trusted"]:
            why = None
            if v["untested"] and sure:
                why = "It looks like the change has not been built and tested yet."
            elif (sig["large"] or (v["complex_change"] and sure)) and not sig["fork_ci_stale"]:
                why = "This is a large or complex change."
            elif sig["fork_ci_stale"] and (sig["large"] or item.get("ci_state") == "FAILURE"):
                why = "The linked Personal CI run is for an earlier commit of this PR."
            elif item.get("ci_state") == "FAILURE" and not item["fork_ci"]:
                why = "CI fails on the current head."
            if why:
                requests.append({"code": "personal-ci", "why": why})

        # Value.
        score += _value_score(item, sig)
        if v["linked_issue_quality"] == "high":
            score += 1
        boost, note = _regression(item)
        score += boost
        if note:
            notes.append(note)
    else:
        tpl = sig["template"]
        if v["is_support_question"] and sure:
            requests.append({"code": "support-question"})
        elif tpl["kind"] in ("bug", "enhancement") and tpl["missing"]:
            requests.append({"code": "need-info", "missing": [f"**{m}**" for m in tpl["missing"]]})
        elif tpl["kind"] == "bug":
            if not tpl["has_version"] or ("version" in v["needs_info"] and sure):
                requests.append({"code": "version"})
            extra = [x for x in v["needs_info"] if x != "version"]
            if extra and sure:
                names = {"environment": "**User environment**", "reproduction": "**Reproducing the issue**",
                         "logs": "**Error messages**", "expected_behavior": "**Issue Description** (expected and actual behaviour)"}
                requests.append({"code": "need-info", "missing": [names[x] for x in extra]})
        if account["reasons"] and v["low_effort"] == "strong" and sure:
            flags.append("accountability")
            requests.append({"code": "accountability", "reasons": account["reasons"]})
        if tpl["kind"] == "bug":
            score += 1
        if tpl["has_logs"]:
            score += 1
        if v["quality"] == "high":
            score += 1
        if v["quality"] == "low":
            score -= 1

    if account["trusted"]:
        score += 1
    if v["real_user"] == "strong" or (v["real_user"] == "some" and kind == "pr" and any(o["kind"] == "own" for o in sig["ownership"])):
        plan["value"].append("from_user")
        score += 2

    # ------------------------------------------------------------ state and actions
    closing = any(p["action"] == "close" for p in proposals) and enforce["close"] and not silent
    blocking = any(p["action"] == "request_changes" for p in proposals) and enforce["request_changes"] and not silent
    for p in proposals:
        p["enforced"] = (p["action"] == "close" and closing) or (p["action"] == "request_changes" and blocking)
    open_proposals = [p for p in proposals if not p["enforced"]]
    if silent:
        requests.clear()
        flags.clear()
        plan["value"].clear()
    if open_proposals:
        plan["state"] = "maintainer"
    elif requests:
        plan["state"] = "waiting"
    else:
        plan["state"] = "passed"
    plan["priority"] = None if silent else _priority(score)
    plan["score"] = score

    codes = sorted({r["code"] for r in requests})
    new_codes = set(codes) - prev_codes
    still_blocked = bool(item.get("bot_blocking_reviews")) and "restricted-files" in codes
    if requests and not silent and (new_codes or retriage or not prev):
        body_state = {"head": (item.get("head_sha") or "")[:12], "requests": codes, "round": prev.get("round", 0) + 1}
        text = T.compose(author, kind, requests, body_state, retriage=retriage and bool(prev), closing=closing,
                         awaiting_maintainer=bool(open_proposals) and not closing)
        # One blocking review is enough: while the bot's earlier one stands, news goes into a comment.
        if blocking and not still_blocked:
            plan["review"] = {"event": "REQUEST_CHANGES", "body": text}
        else:
            plan["comment"] = text
    elif requests and not silent:
        notes.append("the open requests were already posted; no new comment")
        # The author responded and the same points are still open. Re-adding the label moves its date, so that the
        # item is looked at again only after the author's next response, not on every run.
        plan["refresh_waiting"] = plan["state"] == "waiting" and L["waiting"] in item["labels"]
    plan["close"] = closing
    # The bot's own blocking review goes once its reason is gone; it must not outlive the fix.
    if not still_blocked:
        plan["dismiss_reviews"] = list(item.get("bot_blocking_reviews") or [])

    # Labels: one state, the flags, the value. Everything else of ours is removed.
    want = {L[plan["state"]]} | {L[f] for f in flags} | {L[x] for x in plan["value"]}
    if plan["priority"]:
        want.add(L[f"priority_{plan['priority']}"])
    if kind == "issue" and any(r["code"] in ("need-info", "version") for r in requests):
        want.add(L["need_info"])
    # need-info is the project's own label: it is taken off only when this tool put it on.
    ours = {L[k] for k in L if k != "need_info" or item.get("need_info_by_bot")}
    have = set(item["labels"])
    plan["labels_add"] = sorted(want - have)
    plan["labels_remove"] = sorted((have & ours) - want)
    return plan
