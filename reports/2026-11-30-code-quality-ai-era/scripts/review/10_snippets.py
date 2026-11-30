#!/usr/bin/env python3
"""Print match contexts of reviewer-comment signals on non-committer PRs for manual validation.
Usage: 10_snippets.py <S> <signal>[,<signal>...] [ctx]"""
import json, sys, os, re, importlib.util
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
S = sys.argv[1]; sigs = sys.argv[2].split(","); CTX = int(sys.argv[3]) if len(sys.argv)>3 else 90
src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "06_signals.py")).read()
ns = {}; exec(src[src.index("TOOLS ="):src.index("MACHINE =")], {"re": re}, ns); SIG = ns["SIG"]
SIG["self_unverified"] = re.compile(r"(could ?n[o']t|couldn't|unable to|did ?n[o']t|have not|haven't|not able to|cannot|can't) (run|execute|build|compile|test|verify)[^.]{0,60}(local|machine|environment|toolchain|here)|no (java|jdk|gradle|maven)[^.]{0,30}(installed|available|toolchain|runtime)|let CI (be the judge|verify|validate|decide)|not (been )?(run|tested|verified|compiled) locally|untested", re.I)
SIG["agent_artifact"] = re.compile(r"@/tmp/|/tmp/pr_body|/tmp/reply|as an ai\b|i am an ai\b|i'm an ai\b|<system|\[your name\]|as a language model", re.I)
prs = load_details(S); committers = load_committers(S)
rows = {r["number"]: r for r in json.load(open(f"{S}/data/review/prs.json"))}
for n in sorted(prs):
    r = rows[n]
    if r["cls"] not in ("regular","occasional","first-time") or r["createdAt"] < "2025-11-30": continue
    p = prs[n]; a = r["author"]
    texts = [("BODY", p["body"] or "")]
    for t in p["reviewThreads"]["nodes"]:
        for c in t["comments"]["nodes"]: texts.append((login(c["author"]), c["body"] or ""))
    for c in p["comments"]["nodes"]: texts.append((login(c["author"]), c["body"] or ""))
    for rv in p["reviews"]["nodes"]: texts.append((login(rv["author"]), rv["body"] or ""))
    for k in sigs:
        rx = SIG[k]
        for l, b in texts:
            author_side = (l == "BODY" or l == a)
            if k in ("self_unverified","agent_artifact"):
                if not author_side: continue
            else:
                if author_side or l.lower() not in committers: continue
            m = rx.search(b)
            if m:
                s = " ".join(b[max(0,m.start()-CTX):m.end()+CTX].split())
                print(f"#{n} [{r['cls']},{r['state'][:3]}] {k}: …{s}…"); break
