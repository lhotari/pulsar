#!/usr/bin/env -S uv run
# /// script
# requires-python = ">=3.11"
# dependencies = ["claude-agent-sdk==0.2.189"]
# ///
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
"""Triage of Apache Pulsar pull requests and issues.

  triage.py list     [--prs|--issues] [--limit N]           what would be triaged now
  triage.py collect  --pr N | --issue N [--patches]         facts and hard signals for one item, as JSON
  triage.py decide   --pr N | --issue N [--verdict FILE]    the plan for one item, given a verdict (JSON; - is stdin)
  triage.py run      [--pr N]... [--issue N]... [--prs] [--issues] [--limit N] [--no-llm]
  triage.py labels                                          the triage labels the repository lacks

Everything is a dry run unless --apply is given. Nothing from a PR is ever checked out, built or run.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from triage_lib import actions, collect, decide  # noqa: E402
from triage_lib.config import load_config  # noqa: E402


def _targets(args, cfg) -> list[dict]:
    out = [{"kind": "pr", "number": n, "reason": "requested"} for n in args.pr or []]
    out += [{"kind": "issue", "number": n, "reason": "requested"} for n in args.issue or []]
    if out:
        return out
    kinds = [k for k, on in (("pr", args.prs), ("issue", args.issues)) if on] or ["pr", "issue"]
    for kind in kinds:
        out += collect.candidates(cfg["repo"], kind, cfg, args.order)
    return out


def _one(args) -> tuple[str, int]:
    if bool(args.pr) == bool(args.issue):
        sys.exit("give exactly one of --pr N or --issue N")
    return ("pr", args.pr[0]) if args.pr else ("issue", args.issue[0])


def _lite(item: dict, patches: bool) -> dict:
    out = dict(item)
    if not patches and "files" in out:
        out["files"] = [{k: v for k, v in f.items() if k != "patch"} for f in out["files"]]
    return out


def _is_committer(repo: str, t: dict) -> bool:
    """Looked up only for organization members: everyone else cannot have write access."""
    return t.get("association") in collect.WRITE_ASSOCIATIONS and bool(collect.is_committer(repo, t["author"]))


# In a GitHub Actions run the log and the job summary are public.
PUBLIC_OUTPUT = bool(os.environ.get("GITHUB_ACTIONS"))


def _reason(p: dict) -> str:
    return "see the item (reason withheld from this public page)" if p.get("private") and PUBLIC_OUTPUT else p["reason"]


def cmd_list(args, cfg):
    shown = {"pr": 0, "issue": 0}
    for t in _targets(args, cfg):
        committer = _is_committer(cfg["repo"], t)
        if committer and t["kind"] == "issue" and t["reason"] == "new":
            continue
        if shown[t["kind"]] >= args.limit:
            continue
        shown[t["kind"]] += 1
        if committer and t["kind"] == "pr":
            t["reason"] = "rank"
        print(f"{t['kind']:5} #{t['number']:<6} {t['reason']:10} {t.get('association') or '':22} {t.get('author') or '':20} {t.get('title', '')[:70]}")


def cmd_collect(args, cfg):
    kind, number = _one(args)
    item = collect.collect(cfg["repo"], kind, number, cfg)
    sig = decide.compute_signals(item, cfg)
    json.dump({"item": _lite(item, args.patches), "signals": sig, "skip": decide.skip_reason(item),
               "verdict_fields": {k: list(v) for k, v in decide.VERDICT_FIELDS[kind].items()}}, sys.stdout, indent=1)
    print()


def _print_plan(plan: dict, done: list[str] | None, verbose: bool):
    head = f"{plan['kind']} #{plan['number']} @{plan['author']}: {plan['title'][:80]}"
    if plan["skip"]:
        print(f"{head}\n  skipped: {plan['skip']}")
        return
    print(head)
    print(f"  state: {plan['state'] or 'ranked only (committer)'}   priority: {plan['priority']}   flags: {', '.join(plan['flags']) or '-'}"
          f"   value: {', '.join(plan['value']) or '-'}   llm: {'yes' if plan['llm'] else 'no'}")
    for r in plan["requests"]:
        print(f"  request: {r['code']}")
    for p in plan["proposals"]:
        print(f"  {'ENFORCED' if p['enforced'] else 'proposal'}: {p['action']}: {_reason(p)}")
    for n in plan["notes"]:
        print(f"  note: {n}")
    if plan["llm"] and plan["verdict"].get("note") and not PUBLIC_OUTPUT:  # the model's words stay out of public logs
        print(f"  judge: {plan['verdict']['note']}")
    for a in (done if done is not None else actions.describe(plan)):
        print(f"  {'did' if done is not None else 'would'}: {a}")
    if verbose and (plan["comment"] or plan["review"]):
        print("  ---- text ----")
        print("  " + (plan["comment"] or plan["review"]["body"]).replace("\n", "\n  "))


def cmd_decide(args, cfg):
    kind, number = _one(args)
    verdict = None
    if args.verdict:
        verdict = json.loads(sys.stdin.read() if args.verdict == "-" else Path(args.verdict).read_text())
        _, errors = decide.validate_verdict(kind, verdict)
        if errors:
            sys.exit("invalid verdict: " + "; ".join(errors))
    item = collect.collect(cfg["repo"], kind, number, cfg)
    plan = decide.decide(item, cfg, verdict)
    done = actions.apply(cfg["repo"], plan, cfg) if args.apply else None
    if not args.apply and not plan["skip"]:
        why = actions.stale(cfg["repo"], plan)
        if why:
            print(f"note: an apply would be skipped: {why}")
    _print_plan(plan, done, True)


def _summary(results: list[dict], applied: bool) -> str:
    rows = [r for r in results if not r["plan"]["skip"]]
    lines = [f"## Pulsar triage ({'applied' if applied else 'dry run'})", "",
             f"{len(rows)} triaged, {len(results) - len(rows)} skipped.", ""]
    if rows:
        lines += ["| Item | Author | State | Priority | Flags | Requests | Actions |", "|---|---|---|---|---|---|---|"]
        for r in rows:
            p = r["plan"]
            acts = r["done"] if applied else actions.describe(p)
            lines.append(f"| [{p['kind']} #{p['number']}]({p['url']}) | `{p['author']}` | {p['state'] or 'ranked only'} | {p['priority'] or '-'} | "
                         f"{', '.join(p['flags'] + p['value']) or '-'} | {', '.join(x['code'] for x in p['requests']) or '-'} | "
                         f"{'; '.join(acts) or '-'} |")
    proposals = [(r["plan"], p) for r in rows for p in r["plan"]["proposals"] if not p["enforced"]]
    if proposals:
        lines += ["", "### Waiting for a maintainer", ""]
        lines += [f"- [{pl['kind']} #{pl['number']}]({pl['url']}): **{p['action']}**: {_reason(p)}" for pl, p in proposals]
    failed = [r for r in rows if r.get("llm_error")]
    if failed:
        lines += ["", "### Judged from hard signals only", ""]
        lines += [f"- #{r['plan']['number']}: {r['llm_error']}" for r in failed]
    broken = [r for r in results if r.get("failed")]
    if broken:
        lines += ["", "### Failed", ""]
        lines += [f"- #{r['plan']['number']}: {r['failed']}" for r in broken]
    unread = [r for r in results if (r["plan"]["skip"] or "").startswith("could not be read")]
    if unread:
        lines += ["", "### Not triaged: incomplete data", ""]
        lines += [f"- #{r['plan']['number']}: {r['plan']['skip']}" for r in unread]
    return "\n".join(lines) + "\n"


def cmd_run(args, cfg):
    repo = cfg["repo"]
    use_llm = not args.no_llm
    results, failures = [], 0
    # The limit is per kind, and ranking committers' PRs has its own, so that neither crowds out the other.
    triaged, ranked = {"pr": 0, "issue": 0}, 0
    for t in _targets(args, cfg):
        requested = t["reason"] == "requested"
        if not requested and triaged[t["kind"]] >= args.limit:
            continue
        committer = _is_committer(repo, t)
        # A committer's issue is not triaged, and a committer's pull request is only ranked.
        if committer and not requested and (t["kind"] == "issue" and t["reason"] == "new" or t["kind"] == "pr" and ranked >= args.limit):
            continue
        try:
            item = collect.collect(repo, t["kind"], t["number"], cfg)
        except Exception as e:  # one unreadable item does not stop the run
            print(f"{t['kind']} #{t['number']}: could not be read: {e}", file=sys.stderr)
            failures += 1
            continue
        sig = decide.compute_signals(item, cfg)
        verdict, llm_error = None, None
        if use_llm and not decide.skip_reason(item) and not decide.rank_only(item):
            from triage_lib import agent
            res = asyncio.run(agent.judge(item, sig, cfg, model=args.model, permission_mode=args.permission_mode,
                                          log=(lambda m: print(f"    {m}", file=sys.stderr, flush=True)) if args.verbose else None))
            verdict, llm_error = res["verdict"], res["error"]
            if args.verbose or llm_error:
                print(f"  judge #{item['number']}: turns={res['turns']} calls={res['calls']} error={llm_error}", file=sys.stderr)
        plan = decide.decide(item, cfg, verdict, sig)
        done, failed = None, None
        if args.apply and not plan["skip"]:
            try:
                done = actions.apply(repo, plan, cfg)
            except Exception as e:
                failed = f"apply failed part-way: {e}"
                done = [f"FAILED: {e}"]
                failures += 1
        _print_plan(plan, done, args.verbose)
        results.append({"plan": plan, "done": done or [], "llm_error": llm_error, "failed": failed})
        if plan["rank_only"]:
            ranked += 1
        elif not plan["skip"]:
            triaged[t["kind"]] += 1
    summary = _summary(results, args.apply)
    for path in filter(None, [args.summary, os.environ.get("GITHUB_STEP_SUMMARY")]):
        with open(path, "a") as f:
            f.write(summary)
    if args.json:
        Path(args.json).write_text(json.dumps(results, indent=1))
    print(f"\n{triaged['pr']} PRs and {triaged['issue']} issues triaged, {ranked} committer PRs ranked "
          f"({'applied' if args.apply else 'dry run'})." + (f" {failures} failed." if failures else ""))
    if failures:
        sys.exit(1)


def cmd_labels(args, cfg):
    missing = actions.ensure_labels(cfg["repo"], cfg, args.apply)
    print(("created: " if args.apply else "missing (dry run): ") + (", ".join(missing) or "none"))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["list", "collect", "decide", "run", "labels"])
    ap.add_argument("--repo")
    ap.add_argument("--pr", type=int, action="append")
    ap.add_argument("--issue", type=int, action="append")
    ap.add_argument("--prs", action="store_true", help="only pull requests")
    ap.add_argument("--issues", action="store_true", help="only issues")
    ap.add_argument("--limit", type=int, default=10, help="at most this many items per kind (default 10)")
    ap.add_argument("--order", default="updated-desc", help="search order for untriaged items (default updated-desc)")
    ap.add_argument("--apply", action="store_true", help="write to GitHub; without it everything is a dry run")
    ap.add_argument("--no-llm", action="store_true", help="hard signals only, no agent")
    ap.add_argument("--model")
    ap.add_argument("--permission-mode", choices=["dontAsk", "default", "bypassPermissions"])
    ap.add_argument("--verdict", help="decide: a verdict as JSON (file, or - for stdin)")
    ap.add_argument("--patches", action="store_true", help="collect: include the patches")
    ap.add_argument("--enforce-close", action="store_true", help="let the run close PRs instead of proposing it")
    ap.add_argument("--enforce-request-changes", action="store_true", help="let the run submit blocking reviews")
    ap.add_argument("--summary", help="append the run summary (markdown) to this file")
    ap.add_argument("--json", help="write the plans to this file")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()
    overrides: dict = {"enforce": {}}
    if args.repo:
        overrides["repo"] = args.repo
    if args.enforce_close:
        overrides["enforce"]["close"] = True
    if args.enforce_request_changes:
        overrides["enforce"]["request_changes"] = True
    cfg = load_config(overrides)
    {"list": cmd_list, "collect": cmd_collect, "decide": cmd_decide, "run": cmd_run, "labels": cmd_labels}[args.command](args, cfg)


if __name__ == "__main__":
    main()
