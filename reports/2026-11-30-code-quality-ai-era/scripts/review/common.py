"""Shared loaders/classifiers for the review-process analysis."""
import json, glob, re, os
from datetime import datetime, timezone
W0, W1 = "2025-11-30", "2026-12-01"   # analysis window on ISO strings (inclusive start, exclusive end)
def ts(s): return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc) if s else None
def load_details(S):
    prs = {}
    for fn in glob.glob(f"{S}/data/review/details/*.json"):
        for p in json.load(open(fn)): prs[p["number"]] = p
    return prs
def load_committers(S):
    return {l.strip().lower() for l in open(f"{S}/data/review/committers-team.txt") if l.strip()}
BOT_LOGINS = {"dependabot","github-actions","copilot-pull-request-reviewer","copilot","codecov-commenter","codecov","pulsarbot","asf-ci","github-advanced-security","copilot-swe-agent"}
def login(a): return (a or {}).get("login") or "ghost"
def is_bot(a):
    if not a: return False
    l = a.get("login","").lower()
    return a.get("__typename") == "Bot" or l in BOT_LOGINS or l.endswith("[bot]")
def month(s): return s[:7]
MERGE_COMMIT = re.compile(r"^Merge (branch|remote-tracking branch|pull request|commit) ", re.I)
TRIVIAL = re.compile(r"^\s*(lgtm|\+1|looks good( to me)?|nice( work| catch)?|good (job|catch|work)|thanks?( you)?|great( work| job)?|approved?|👍|🚀)?[\s!.,👍🚀]*$", re.I)
CMD = re.compile(r"^\s*/pulsarbot\b|^\s*@?pulsarbot\b|^\s*(re-?run|rerun)\b.*$", re.I)
def substantive(body):
    b = (body or "").strip()
    if not b: return False
    if TRIVIAL.match(b): return False
    if CMD.match(b) and len(b) < 80: return False
    return True
