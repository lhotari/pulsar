<!--
  Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements.
  See the NOTICE file distributed with this work for additional information regarding copyright ownership.
  The ASF licenses this file to you under the Apache License, Version 2.0 (the "License"); you may not use
  this file except in compliance with the License.  You may obtain a copy of the License at
  http://www.apache.org/licenses/LICENSE-2.0
  Unless required by applicable law or agreed to in writing, software distributed under the License is
  distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and limitations under the License.
-->
# Pulsar triage: design

A first pass over open pull requests and issues of `apache/pulsar`, so that review time goes to contributions
that follow the community rules. It runs on a schedule in GitHub Actions, or from a Claude Code session.

## Goals and non-goals

- Check the rules of `AGENTS.md` and `CONTRIBUTING.md` that can be checked without reviewing code: a human is
  accountable, issue ownership and overlapping work, the templates, testing before review, and who may change
  CI and `.asf.yaml`.
- Rank what passed, so that contributions from real Pulsar users and well-described bugs surface first.
- Tell the author once, politely and specifically, what is missing; pick the item up again when they respond.
- Not a code review, not a stale bot, not a CI approver. Nothing from a PR is ever checked out, built or run.

## Shape

```
                 GitHub API (read)                                         GitHub API (write)
                       │                                                          ▲
  collect.py ──► item (facts + text) ──► signals.py ──► decide.py ──► plan ──► actions.py
                       │                  hard signals      ▲          labels, one templated comment,
                       ▼                                    │          proposals for a maintainer
                 agent.py: Claude Agent SDK ── verdict ─────┘
                 own read tools + submit_verdict              (enums and booleans only)
```

| Part | Does | Never does |
|---|---|---|
| `collect.py` | Three searches pick the items; one GraphQL query plus the file list per item | checks out code |
| `signals.py` | Pure functions: template, title, restricted files, diff tripwires, account, issue ownership, unanswered threads, Personal CI links | uses the network or a model |
| `agent.py` | Runs the judge with the skill's own tools | gives the model a shell, files, the web, the token |
| `decide.py` | Turns signals and verdict into a plan | lets the verdict close or block by itself |
| `templates.py` | The fixed texts | posts anything the model wrote |
| `actions.py` | Applies a plan, gated by `enforce` and `--apply` | touches labels that are not the skill's |

### Why the model gets tools, and why that is safe

The judge is a tool-using agent, so it can look at exactly what a question needs (the discussion for "did the
author answer?", the linked issue for "is this a real user?") instead of being handed everything up front. The
tools are the skill's own, built for this task:

`get_overview`, `get_discussion(part)`, `get_author`, `get_linked_issue(number)`, `get_changed_files`,
`get_file_patch(path)`, `submit_verdict(...)`.

Prompt injection is handled by construction rather than by asking the model to resist it:

1. **No built-in tools, no settings from disk.** `tools=[]`, `setting_sources=[]`, `strict_mcp_config`. With
   permission mode `dontAsk` anything outside the allowlist is denied; `--permission-mode bypassPermissions` is
   available and changes nothing material, because there is nothing else to call.
2. **Tools serve one item's pre-collected data.** Arguments are validated against it: an issue number must be
   linked by the PR, a path must be a changed file. No tool takes a URL, a repository or a query.
3. **Contributor text is marked.** It is stripped of hidden and bidirectional characters, capped, and wrapped in
   a tag with a per-session random nonce that the text cannot close. Facts computed by the scripts are outside.
4. **The output is a closed vocabulary.** `submit_verdict` accepts enums and booleans. `note` is free text but
   goes only to the run summary for maintainers, never into a comment.
5. **The verdict has bounded power.** It cannot cause a close or a blocking review; its stricter judgements are
   ignored at `confidence: low`; leniency for "the issue owner agreed" is judged only from comments by the
   issue author and committers.
6. **Secrets stay out.** The GitHub token lives in the parent process and is blanked in the agent's
   environment. Each item gets a fresh session, so one item cannot influence another.

The worst a successful injection can do is flip soft fields of its own item, which at most earns it
`triage/passed` on an item the hard rules did not object to. A maintainer still reviews it.

## Rules

Skipped without a label: bots, drafts, closed items, committers' issues, and items younger than an hour (an item
named with `--pr` or `--issue` is triaged whatever its age).

Nothing is decided on partial data. An item is skipped, and listed under "Not triaged: incomplete data" in the
summary, when the author's permission, their history or `bypass_users` cannot be read, when a linked issue cannot
be read, when the PR links more than 5 issues, or when it changes more files than were read (300). A GraphQL
response with errors fails the read instead of being used in part.

A committer's pull request (write permission on the repository) is **ranked only**: it gets a
`triage/priority-*` label from the hard signals and nothing else. None of the rules below apply to it, the judge
is not run on it, and no comment is posted. Once it has a priority label it is left alone; `triage/retriage`
ranks it again. Labels and a blocking review left by a run that took the committer for a contributor are
removed.

| # | Rule (source) | Hard signal | Model adds | Outcome |
|---|---|---|---|---|
| 1 | Security is not discussed in public (`SECURITY.md`) | CVE / vulnerability wording | `security_sensitive` | `needs-maintainer`, no comment, no other label |
| 2 | Only committers change CI and `.asf.yaml` | files under `.github/workflows`, `.github/actions`, `.asf.yaml` | | `restricted-files`, request to open an issue instead; **request changes** (proposal until enforced) |
| 2b | Malicious build or script changes | tripwires in added lines (download piped to a shell, secret exfiltration, `pull_request_target`, hidden unicode, process execution in build files, binaries) | | `restricted-files`, `needs-maintainer`; details only in the run summary |
| 3 | Issue ownership (`CONTRIBUTING.md`, AI coding agents, checks 2 and 3) | the linked issue (of this repository) has a reporter who ticked "I'm willing to submit a PR!" and has an open PR that closes it, or has none yet and the issue is younger than 30 days. Not when the issue is assigned to the PR author | `coordinated_with_issue_author` lifts it, per issue, and only together with a comment by the reporter or a committer that could carry the agreement | `duplicate-work`, comment; **close** (proposal until enforced). Without a confident verdict (no judge, a failed run, low confidence) or with an unsupported one: `needs-maintainer` only, no comment, never closed |
| 3b | Overlapping work | an earlier open PR by someone else that closes the same issue (a mention is not a claim) | | `duplicate-work`, asked to coordinate or explain the difference |
| 3c | The reporter's own PR | PR author = issue author | | valid; other open PRs for the issue are listed in the summary; raises the rank |
| 4 | A human is accountable (`AGENTS.md`; dev@ thread on the open-PR limit) | almost no public activity on the profile (fewer than 5 public contributions in 12 months), or contributions to 30+ public repositories in 12 months; a Personal CI link that does not exist. Not applied to `bypass_users` or authors with 5+ merged PRs here | `low_effort: strong`, `ignores_review_questions` (ignored at low confidence) | `accountability`, the policy quoted verbatim, asked to confirm oversight in their own words. Cleared on re-triage by `confirmed_oversight` |
| 5 | PR template and title | Motivation / Modifications missing or empty; semantic title | | request |
| 6 | Answer review feedback | open threads where a reviewer spoke last 3+ days ago | `ignores_review_questions` | request |
| 7 | Test before review (Personal CI) | 400+ changed lines or 15+ files, or CI failing, with no verified fork run: one that exists, is for the current head, and has a success and no failure (all-skipped does not count) | `untested`, `complex_change` | request to use Personal CI |
| 8 | Issue forms | required sections missing or `_No response_`; no version | `needs_info`, `is_support_question` | `need-info` (existing label), request |

Value, for ranking only: `triage/from-user` when the judge finds strong evidence of real usage (or some, on the
author's own issue), and `triage/priority-high|medium|low` from a score (high from 4, medium from 2): own
issue +2, real user +2, regression fix +2, track record +1, bug issue +1, tests changed +1, high-quality issue +1,
accountability flag −2, template ignored −1.

Regression fix: the PR or its linked issue blames a merged pull request ("regression from #N", "caused by #N",
"introduced in #N", "since #N"). The +2 is given only when the PR author is a committer or wrote the PR that
caused the regression. Anyone else's regression fix is noted in the summary without a boost.

## Labels and the triage loop

| Label | Meaning |
|---|---|
| `triage/passed` | the quality gate passed |
| `triage/waiting-for-author` | a request was posted |
| `triage/needs-maintainer` | a person has to decide (a proposal, or a security or tripwire hit) |
| `triage/retriage` | set by a committer to get another round |
| `triage/accountability`, `triage/restricted-files`, `triage/duplicate-work` | flags |
| `triage/from-user`, `triage/priority-*` | value |

`triage/needs-maintainer` is an addition to the agreed set: staged rollout needs a state for "the bot proposes,
a person confirms".

Selection costs three searches per kind and run, however many items are open:

1. `label:triage/retriage`: a committer asked. The label counts only when a committer added it; otherwise it
   is taken off.
2. `label:triage/waiting-for-author` where the author commented, reviewed, pushed or edited the description
   after the label was added (read from the timeline in the same query). When the same requests are still
   open, no comment is repeated and the label is removed and added again: its date moves, so the item comes
   back after the author's next response and not on every run.
3. Open, non-draft, without a state label or a priority label: never triaged, and not a committer's PR that
   is already ranked.

`--limit` counts pull requests and issues separately, and ranking committers' PRs has its own count, so none
of them uses up another's budget.

A committer can also just remove the state label; the item is then untriaged again.

The bot leaves a hidden marker in its comment (`<!-- pulsar-triage:v1 {"requests":[…],"round":n} -->`). On
the next round it posts again only when there is a request the author has not been told about, or when a
committer asked for the round. The marker is read only from comments and reviews by the bot's own account
(`bot_logins` in the configuration, plus the account that runs the script), the last marker in the comment wins,
and a malformed one is ignored. File paths go into comments as code spans they cannot break out of, and free
text from a title is not echoed.

Before anything is written the item is read again: the plan is dropped when the item was closed, converted to
draft, got a new head, or changed in any other way (`updated_at`) since it was collected. Writes go in the order
comment, close, labels, so a failure half-way leaves the item without its new state label and the next run
picks it up; a failed write makes the run exit non-zero. A "request changes" review is tied to the head it was
made for, is not repeated while it stands, and is dismissed by the tool once the restricted changes are gone.

## Staged rollout

`enforce` in the configuration decides what an unattended run may do: `label` and `comment` are on,
`request_changes` and `close` are off. An action that is off is listed under "Waiting for a maintainer" in the
job summary and the item gets `triage/needs-maintainer`. Scheduled runs are dry runs until the repository
variable `TRIAGE_APPLY` is `true`. Suggested order: dry runs and reading summaries; `TRIAGE_APPLY`; then
`TRIAGE_ENFORCE_REQUEST_CHANGES`; `TRIAGE_ENFORCE_CLOSE` last.

## Workflow

`.github/workflows/triage.yaml`: every 6 hours and on manual dispatch (single PR or issue, limit, dry run by
default). It checks out only the skill directory from the default branch. It is not triggered by pull request
events and never uses `pull_request_target`. There are two jobs with the same steps: `dry-run` has a read-only
token, and `apply` (`issues: write`, `pull-requests: write`) runs only when applying. An input that is not a
number fails the run instead of being dropped, so a mistyped PR number cannot turn into a run over the whole
queue. Without the judge the run uses `python3` and installs nothing; with it, `uv` installs the pinned
`claude-agent-sdk` (its transitive dependencies are not pinned).

In a GitHub Actions run the log and the job summary are public: the reason of a security proposal and the judge's
free-text note are left out there, and shown only in local runs.

The judge talks to the ASF LLM gateway (`https://llm.apache.org`, model `gemma4-26b`) with the key in the
`LLMAO_KEY` secret; without the secret the run uses the hard signals only. Open points with the gateway:

- Its terms say keys are personal and CI use is not documented. A script key for the project has to be
  requested from the gateway maintainers before the secret is set.
- Every prompt is logged there for about 90 days. The judge sends only public GitHub content: with `LLMAO_KEY`
  set it refuses to run on a private repository (`--repo`).
- The gateway serves small open-weight models. Two settings beyond the gateway's Claude Code page are needed
  for the tool loop to work with `gemma4-26b`: extended thinking is disabled (otherwise the model thinks for
  minutes before its first tool call) and tool search is off (`ENABLE_TOOL_SEARCH=false`, so the tools are in the
  prompt). If the judge fails or times out, the run degrades to hard signals for that item and says so in the
  summary; a verdict submitted before the failure is discarded.

## Template changes proposed with this work

- `bug-report.yml`: a "Deployment and resources" field (deployment type, node counts, CPU and memory requests
  and limits, effective max heap and max direct memory, scale).
- `PULL_REQUEST_TEMPLATE.md`: a "Personal CI" section with the fork PR link, which the triage verifies, and a
  "Human oversight" section with a confirmation checkbox and an AI-assistance disclosure.
- Not done: the enhancement form is fine as it is. A `needs-triage` label applied by the issue forms (Airflow's
  approach) is unnecessary here, since "no state label" already means untriaged.

## Compared with Apache Magpie and Airflow

Magpie's `pr-triage` (which Airflow uses) is run by a maintainer who confirms every action, and it covers CI
reruns, workflow approval, stale sweeps and draft conversion. This skill keeps its core ideas (decide in code,
the model only judges; contributor text is data; one templated comment with an AI footer and "not a rejection";
a marker for triaged state; skip committers and bots) and drops the rest. It differs in three ways: it can run
unattended, because its automatic actions are reversible and the irreversible ones are staged; it applies the
account rules the Pulsar community agreed on, which Magpie deliberately does not; and it checks issue ownership.
