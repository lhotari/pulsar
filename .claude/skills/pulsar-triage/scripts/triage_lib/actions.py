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
"""Applies a plan to GitHub. The only module that writes.

The set of actions is closed: add/remove the skill's own labels, post one templated comment, submit one
"request changes" review, close. Each is gated by config (`enforce`) and nothing is written without --apply.
"""

from __future__ import annotations

from urllib.parse import quote

from . import github as gh


def describe(plan: dict) -> list[str]:
    """What applying the plan would do, one line per action."""
    out = []
    if plan["skip"]:
        return out
    if plan["labels_add"]:
        out.append("add labels: " + ", ".join(plan["labels_add"]))
    if plan["labels_remove"]:
        out.append("remove labels: " + ", ".join(plan["labels_remove"]))
    if plan["review"]:
        out.append("submit a REQUEST_CHANGES review")
    if plan["comment"]:
        out.append("post a comment")
    if plan["close"]:
        out.append("close")
    return out


def apply(repo: str, plan: dict, cfg: dict) -> list[str]:
    """Carry out the plan. Returns what was done. The item is re-read first: a plan for a head that moved, or for
    an item that was closed meanwhile, is dropped rather than applied to something it was not made for."""
    if plan["skip"]:
        return []
    n, enforce, done = plan["number"], cfg["enforce"], []
    current = gh.rest("GET", f"repos/{repo}/issues/{n}")
    if current["state"] != "open":
        return ["skipped: no longer open"]
    if plan["kind"] == "pr" and plan.get("head_sha"):
        if gh.rest("GET", f"repos/{repo}/pulls/{n}")["head"]["sha"] != plan["head_sha"]:
            return ["skipped: the head moved since the plan was made"]
    allowed = set(cfg["labels"].values())
    if enforce["comment"] and plan["review"] and enforce["request_changes"]:
        gh.rest("POST", f"repos/{repo}/pulls/{n}/reviews", {"event": "REQUEST_CHANGES", "body": plan["review"]["body"]})
        done.append("requested changes")
    elif enforce["comment"] and (plan["comment"] or plan["review"]):
        gh.rest("POST", f"repos/{repo}/issues/{n}/comments", {"body": plan["comment"] or plan["review"]["body"]})
        done.append("commented")
    if enforce["label"]:
        add = [x for x in plan["labels_add"] if x in allowed]
        if add:
            gh.rest("POST", f"repos/{repo}/issues/{n}/labels", {"labels": add})
            done.append("added " + ", ".join(add))
        for name in plan["labels_remove"]:
            if name in allowed:
                try:
                    gh.rest("DELETE", f"repos/{repo}/issues/{n}/labels/{quote(name, safe='')}")
                    done.append(f"removed {name}")
                except gh.GitHubError as e:
                    if e.status != 404:
                        raise
    if plan["close"] and enforce["close"]:
        gh.rest("PATCH", f"repos/{repo}/issues/{n}", {"state": "closed", "state_reason": "not_planned"})
        done.append("closed")
    return done


def ensure_labels(repo: str, cfg: dict, write: bool) -> list[str]:
    """Create the skill's labels that the repository does not have yet."""
    existing = {x["name"] for x in gh.rest_all(f"repos/{repo}/labels", 1000)}
    out = []
    for key, (color, description) in cfg["label_info"].items():
        name = cfg["labels"][key]
        if name in existing:
            continue
        if write:
            gh.rest("POST", f"repos/{repo}/labels", {"name": name, "color": color, "description": description})
        out.append(name)
    return out
