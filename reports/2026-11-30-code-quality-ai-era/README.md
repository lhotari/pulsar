# Pulsar code quality in the AI era: do the "All Code Is Slop" claims hold, and what should we enforce?

Date: 2026-11-30. Repository state: `apache/pulsar` master at `c790fbed64ce`.
Window: PRs merged to master from 2025-11-30 to 2026-11-29 (1,936 PRs), compared with the 12 months before
(725 PRs). Some analyses go back 24 months or five years where a longer lineage matters.

This report tests two sets of claims against data from the repository and its pull requests:

1. The claims in Lauren Tan's talk "All Code Is Slop (Except Mine)"
   ([talk page](https://ai.engineer/talks/O_zcc6Xl12g-all-code-is-slop-except-mine)): the codebase is one of the
   largest inputs an agent sees, workarounds get copied until they look like the pattern, a revert rate does not
   count bugs fixed by a later PR, and recurring review corrections should become deterministic checks.
   A related argument from Tobi Lütke's interview with David Senra
   ([episode page](https://www.davidsenra.com/episode/tobi-lutke-2)), that the state machines implicit in a
   code base should be made explicit and model-checked, is discussed at the end of section 4.
2. The claims in a draft dev-list email about Pulsar: parts of the code are overly complex, state-handling
   corner cases were never addressed, bug fixing has become per-bug patching, and blindly applied AI-generated
   PRs consume maintainer time.

It then answers three questions: which guardrails could be enforced with automated tooling, whether formal
verification would help, and whether [Quint](https://quint.sh/) in particular is useful.

**How it was made.** Six separate analyses, each with its own scripts, produced the appendices (A1–A6, about
6,200 lines) and two runnable prototypes. The research and synthesis were done with Claude; a second model
(Codex) then fact-checked the synthesis against the appendices and the repository and criticised the
reasoning. Section 11 lists what that review changed. The report was commissioned by one of the two
highest-volume committers it describes. Numbers come from scripts kept under [`scripts/`](scripts/);
classifications that needed judgment are marked as such.

## Contents

- [1. Summary](#1-summary)
- [2. What changed in the last year](#2-what-changed-in-the-last-year)
- [3. The talk's claims, tested](#3-the-talks-claims-tested)
- [4. The email's claims about the code base, tested](#4-the-emails-claims-about-the-code-base-tested)
- [5. The email's claims about AI-generated PRs, tested](#5-the-emails-claims-about-ai-generated-prs-tested)
- [6. Guardrails that tooling can enforce](#6-guardrails-that-tooling-can-enforce)
- [7. Would formal verification help? Is Quint useful?](#7-would-formal-verification-help-is-quint-useful)
- [8. Recommendations](#8-recommendations)
- [9. What this report cannot tell you](#9-what-this-report-cannot-tell-you)
- [10. Files in this directory](#10-files-in-this-directory)
- [11. Cross-review](#11-cross-review)

## 1. Summary

**The claims about the code base largely hold. The claims about outside AI-generated PRs hold only in a narrow
form. The data cannot attribute any of the changes it measures to AI tools, to PR volume or to review depth.**

What the data shows:

1. **Volume.** Merged PRs went from 44–50 a month in Dec 2025–Feb 2026 to 256, 413 and 427 in Sep, Oct and Nov
   2026: 1,936 in the year against 725 the year before. Two committers authored 55% of the merged PRs and 71% of
   the changed lines, and pressed the merge button on 72% of all PRs (A1 §3.5, A2 §1.3).
2. **Reviewer headcount stayed the same.** 15–20 people review in any month, at 44 merged PRs a month and at
   427. The top five did 79% of the reviews. Every merged PR in the review data set had an approval; 67% had
   exactly one, and 50% had no substantive public comment from another person. An approval without a comment
   can still be a thorough review, so this measures visible output, not attention (A2 §1–2).
3. **The hotspot classes grew faster this year than in the four before it.** Eighteen classes, ranked by fix
   commits times size and present since 2021, gained 14,476 physical lines in 12 months against 13,837 in the
   previous four years. In 16 hotspot classes,
   59 of 124 state-like fields (mutable booleans, `AtomicBoolean`, futures used as state) are less than a year
   old, and 37 of those arrived in a `[fix]` commit (A3 §3–4).
4. **About two in three state-handling fixes are local patches.** Of 403 state-related fix PRs read across eight
   subsystems, 68% add a guard, flag, hop, timer or lock at the symptom site, 28% restore an invariant or remove
   a mechanism, and 3% revert or redo an earlier fix. 69% are concurrency or lifecycle faults. The split is one
   reader's judgment from diffs and PR bodies (A4).
5. **Reverts do not count repairs.** There were 3 reverts in the window and 227 fixes that name an earlier
   merged PR as the thing they repair, 137 of them within 90 days (A1 §4).
6. **The 30-day named-repair rate doubled between two cohorts.** The share of merged PRs that a later fix names
   within 30 days was 4.4% pooled over the 21 months to August 2026 (69 of 1,565) and 8.8% for PRs merged from
   1 September to 30 October 2026 (58 of 658). In September to November, fixes touching main sources went from
   about 27 a month to about 180 as part of a deliberate audit, so more defects of any age were being found and
   linked. PRs and their descriptions also got larger. This is a measure of repairs observed, not of defects
   introduced (A1 §4.4).
7. **The anti-patterns that `CODING.md` names are not spreading; other constructs are.** Test `Thread.sleep`
   went from 878 to 825. `synchronized` blocks in main sources went from 257 to 622 in nine months, and
   `catch (Throwable` in `ManagedLedgerImpl` went from 1 to 24 between 2026-09-01 and 2026-11-30 (A3 §5).
8. **One component shows what explicit transition rules look like.** Bundle ownership in the extensible load
   manager has a transition table, one validator and a test that asserts every pair of states. No fix in 24
   months changed the table's rules. The comparison with busier components is suggestive and cannot show that
   the design caused the difference (A3 §4, A4).
9. **Some outside PRs lack usable verification evidence.** 38 of 648 non-committer PRs (6%) were flagged for at
   least one written sign: the description says the tests were not run locally, a reviewer reports that the
   branch does not compile or fails `quickCheck`, a reviewer shows the new test passes without the fix, a
   maintainer cites the human-in-the-loop rule or asks whether the author is a bot, or agent artefacts appear in
   the text. Eight of the 38 disclose AI assistance. They drew about twice
   the maintainer comments of other outside PRs. Most outside PRs are cheap to review, and 70% merge (A2 §3).
10. **The rules about async code, concurrency and test quality are mostly not checked by a tool.** Of about 45
    rules in `CODING.md` and `AGENTS.md`, about 11 are enforced, 6 partly, and about 28 are prose only. The
    enforced ones are style, licence, packaging and a few test conventions (A5 §2–3).

What follows:

- **The draft email is right about the code base and too narrow about the cause.** It frames the problem as
  outside AI-generated PRs. The larger facts are that the maintainers produce most of the volume, that the
  number of reviewers has not changed, and that the rules that matter are prose.
- **Write a lifecycle and state model down, and test whether it helps.** Pilot one protocol, the topic-policy
  cache initialization and reader replacement: a Markdown document with ownership, events including failures,
  handling of stale work and numbered rules, each linked to Java symbols and a test. `AGENTS.md` routes to it,
  reviews of in-scope changes record an outcome per rule, and the results of the next three reviews go to dev@
  before a second component is proposed. Add a review checklist built from the recurring root causes. This is
  aimed at the two recurring problems, local patching and repeated review questions; whether it reduces them is
  what the pilot tests. [`lifecycle-docs-proposal.md`](lifecycle-docs-proposal.md) has the details.
- **Keep the build and CI housekeeping small and separate.** The changed-test wiring and a few Checkstyle rules
  are worth doing as ordinary pull requests, and they do not address the state-handling problem.
- **Treat the larger ideas as experiments with an owner and a measure**: typed static analysis in one module, a
  lifecycle-ownership convention applied to one component, schedule exploration on one real race, one
  executable specification. Section 8 orders them.
- **Verification tooling comes in several categories that find different bugs** (section 7.7): static rules,
  a written model used in review, deterministic replay, schedule exploration, whole-system deterministic
  simulation, comparison against an oracle, model checking and machine-checked proof. Each one below static
  rules needs a statement of what correct means, which is what the lifecycle document supplies.
- **Formal verification helps for a narrow slice, as a second layer.** A 156-line Quint model replays
  violations of three properties from two merged managed-ledger fixes. A second model passes with the bug
  present until an exception path is added by hand. Control over the real Java code is the more urgent
  investment.
- **Do not send the email or propose a PIP on the strength of the repair-rate number.** It is the weakest
  inference in the report.

## 2. What changed in the last year

### 2.1 Volume and who produces it

| | Prior 12 months | Last 12 months |
|---|---|---|
| PRs merged to master | 725 | 1,936 |
| Changed lines (additions + deletions) | 187,369 | 824,446 |
| Median PR size (changed lines) | 46 | 104 |
| Share with a `[fix]` title | 59% | 59% |
| Share authored by the two highest-volume committers | 28% | 55% |
| Reverts | up to 8 | 3 |

Source: A1 §3. Monthly merged PRs: 44 (Dec 2025, with 30 November folded in), 50, 50, 122 (Mar 2026), 129, 142,
140, 81, 82, 256 (Sep), 413, 427 (Nov). September–November holds 57% of the year.

The two highest-volume committers (`merlimat` 550 PRs, `lhotari` 509) are named because the concentration is a
finding. The second of them commissioned this report. Their PRs merge in a median of 7.1 hours, against 91
hours for other committers and 97 hours for non-committers. Their share peaked at 81% of merged PRs in March
2026 and was 45–47% in October and November, when non-committer PRs rose to 31–33% (A1 §3.5, §8).

Opening many PRs in a short time is, in Pulsar, mostly a committer pattern: up to 112 PRs opened in seven days
by one committer and 71 by the other. Five non-committers reached 10–19 PRs in a week, and their burst PRs
merged at 78% (A2 §4).

The fix share did not change (59% in both years), and 59% of the 700 fixes whose rewritten lines could be dated
changed only code more than a year old. Much of the 2026 fix volume is a sweep of long-standing latent bugs.

### 2.2 How much of it is AI-assisted

This cannot be measured from the repository. 99 merged PRs (5.1%) carry an explicit marker: an AI co-author
trailer (37), an `Assisted-by` trailer (7), a "Generated with" footer (18) or a sentence saying so (48, with
overlaps). Marking is inconsistent: the two top committers marked 20 of 186 PRs in October and 0 of 201 in
November (A1 §7). A broader count over all PRs created in the window, including any mention of a tool in the
body, gives 64% of one top committer's PRs, 7% of the other's, 28% of other committers' and 39% of
non-committers' (A2 §3.1).

Where a comparison is possible (non-bot PRs merged before 31 October), marked PRs are not measurably different,
though they are larger and less often fixes: 6 of 81 marked PRs were named by a fix
within 30 days against 89 of 1,401 unmarked ones (p = 0.64). A blame-based measure is higher for marked PRs
(p = 0.06) with an inconsistent direction inside size bands. With 81 marked PRs and non-random marking, this
neither clears nor implicates AI assistance.

An earlier working figure of "about 100 PR bodies a month mention AI tools" was a false positive on the word
"cursor", which in Pulsar means `ManagedCursor`.

### 2.3 Review

| Measure (1,935 merged PRs in the review data set) | Value |
|---|---|
| Merged without any approval | 0 |
| Exactly one approver | 67% |
| No substantive public comment from a human other than the author | 50% |
| Merged by their own author | 40% (16% without the two top committers' own PRs) |
| Share of all reviews by the top 5 reviewers | 79% |
| Reviewers active per month | 15–20 through the year |

Source: A2 §1–2. The share of PRs merged with no substantive comment was 34–49% in Dec–Feb, 57–74% in Mar–Sep
and 29–43% in Oct–Nov. It follows the share of the flow that the two top committers authored: their own PRs
merge without such a comment 61% and 78% of the time, against 25% for everyone else.

They review each other. Each approved 50–57% of the other's PRs, with a median of 2.5 to 6 hours from PR
creation to first approval; 2–3% were approved within five minutes. Of their 105 PRs of at least 1,000 changed
lines, 72 had one approver and 45 had no substantive comment. For other authors, 3 of 50 such PRs had none
(A2 §2.4).

Two cautions. Experienced maintainers with shared context may legitimately need fewer written comments. And
the data does not show that fast or self-merged PRs are repaired more often (5.4% for PRs merged within 24
hours against 7.6% for slower ones, confounded by size). What the data shows is how much written review the
largest changes received, not what that cost.

## 3. The talk's claims, tested

The talk is used here as a source of hypotheses. It reports one team's experience with an Electron client.

| # | Claim in the talk | Verdict for Pulsar | Evidence |
|---|---|---|---|
| T1 | The codebase is one of the largest inputs an agent sees; a workaround left in it looks like the established pattern and gets copied. | **Partly supported.** Some changes say they follow neighbouring code, and several audits applied one repair at many sites. How often copying caused the recurrence is unknown. | §3.1 |
| T2 | A revert rate does not count a bug fixed by a later PR. | **Supported.** 3 reverts, 227 named repairs. The ratio says reverts miss repairs; it does not estimate how many defects were missed or how severe they were. | A1 §4.5 |
| T3 | Comments that justify a workaround make it look intentional. | **Supported as a description.** Of 71 hand-rated new comments next to locks, hops and flags, 56% justify a per-site mechanism and 21% state an invariant (one rater, roughly ±12 points). Their effect on the next author was not measured. | A3 §6 |
| T4 | Turn each recurring correction into a lint or remove the mistake by design; add the lint, then clean up old examples. | **Not testable here.** Pulsar has few checks for semantic rules. | §3.2, A5 |
| T5 | Verification deserves a large share of the effort. | **Partly reflected.** Test code grew 45% in three months. Most tests replay one scenario each; there is no repository-wide property-testing or schedule-exploration framework, though a few randomized model tests and manually stepped tests exist. | A3 §8, A4 |
| T6 | Trust at high volume comes from the environment (APIs, lints, verification), not from review. | **Consistent with the data, not shown by it.** Volume rose with almost no new mechanical guardrail. | §6 |

### 3.1 Is the code being copied?

What the data shows (A3 §5, measured on selected constructs over six months with mass commits excluded):

- **A construct is 3–10 times more likely to be added to a file that already has it**, within file-size bands. A
  commit touching a 300–999 line main file adds a `synchronized` block in 17.2% of cases if the file already has
  one and in 1.6% otherwise.
- **The same holds for a recommended construct.** `@VisibleForTesting` clusters by 0.9–4.3×. Clustering fits
  "each copy makes the next copy more likely" and equally fits "classes that need locks keep needing locks".
- **Lineages show one repair applied at many sites:**
  - `catch (Throwable)` guards in `ManagedLedgerImpl`: 1 on 2026-09-01, 24 on 2026-11-30, added by six PRs. Each
    wraps one place where a callback must still complete if the body throws.
  - `*Async` stages in `ServerCnx`, added to hop back to the connection's event loop: one in 2023, 18 added in
    one sweep in March 2026, 30 today. The rule behind them (connection state is mutated on the event loop) is legitimate. It is enforced
    only by each author adding the hop.
  - The shared dispatcher's read loop: three flags in 2017, four more by 2024, six more fields from five `[fix]`
    commits between 2026-10-17 and 2026-11-23.
  - The same lost-update fix in three V5 session classes in three days; cache-entry identity checked at five
    call sites over 50 months; one race fixed at three call sites by three PRs (A4 synthesis §2).
- **Two cases say they follow a neighbour.** A new `AtomicBoolean` carries a comment that it matches a sibling
  handle and that the release is idempotent without it. An earlier client change says that "every other
  sendComplete call site guards against this".
- **One new REST resource** shares 426 of its 504 significant lines with an existing one.

What does not support it:

- The patterns `CODING.md` names are flat or shrinking: test `Thread.sleep` 878 → 825, reflection into private
  state flat in absolute terms, TODO comments 77 → 73, three kill-switch config flags from fixes in a year.
- Exact 10-line clones fell from 4.6% to 3.7% of main code, and the Classic dispatcher forks were deleted.
- The fastest-growing idiom is `.get(n, TimeUnit)` in tests, 551 → 2,774 in 13 weeks, a bounded wait.
- About half of the growth in concurrency constructs is in files that did not exist a year ago (scalable topics,
  the V5 client).
- A small patch is often the safest change to review and to backport.

**Reading.** Some changes explicitly follow neighbouring code, and several audits applied the same repair at
multiple sites. The data does not say how often copying caused the recurrence, or whether AI assistance changed
it. What it does show is that most repairs add state and few remove any (section 4).

### 3.2 Does prose work?

`CODING.md` and `AGENTS.md` landed on 2026-05-27. The patterns they name did not grow through the volume surge.
That is weak evidence for prose, because the logging migration, existing conventions and reviewers enforcing
the rules are competing explanations.

On the other side, `AGENTS.md` calls inline fully qualified class names its "one hard rule", and a syntax-level
count finds about 760 in main sources (the count includes permitted name collisions). Reviewer comments about
checkstyle, imports, formatting or licence headers appear on 82 PRs, although the
build already checks most of these (A2 §6).

## 4. The email's claims about the code base, tested

The draft says: "Several parts of the code base have become overly complex. Because of the complex threading and
concurrency model, a lot of corner cases in state handling have never been properly addressed. In many places it
hasn't been made clear what the design principles are and which problem the code is supposed to solve. Bug
fixing has become a patching activity where each bug gets its own workaround. The individual issues do get
addressed, but every patch adds to the complexity. This isn't sustainable."

Eight subsystems were read in depth (dispatchers, managed ledger and cursor, topic lifecycle, Java client, topic
policies, extensible load manager, transactions, V5 client and scalable topics): 403 selected state-related fix
PRs over 24 months. About 35 small ones were classified from title and diff shape only. Replicator, compaction
and the metadata store were not covered. The claim holds in five subsystems and partly in three (A4).

| Sentence | Verdict | Strongest evidence for | Strongest evidence against |
|---|---|---|---|
| "Several parts … have become overly complex." | **Supported** | Lifecycle state is a product of independent flags in every subsystem, and the legal combinations are not written down. `ManagedLedgerImpl` went from 5,139 to 7,333 lines and from 90 to 133 fields in a year. | Some of this is essential to an asynchronous replicated log. The Classic dispatchers were deleted (−2,034 lines). Raw line growth is inflated by the structured-logging conversion. |
| "Because of the complex threading and concurrency model, … corner cases … never properly addressed." | **Supported, with a correction** | 69% of the fixes are concurrency or lifecycle faults. Known corner cases sat as open PRs for years. The dispatcher has carried an "unblock if stuck" watchdog since 2021. | The model is absent more than complex: `ARCHITECTURE.md` says there is no documented concurrency model. "Never" stopped being true in September 2026: 223 of these fixes landed in three months. |
| "… hasn't been made clear what the design principles are …" | **Supported for invariants and threading rules** | No document states the dispatcher read protocol, the ledger or cursor states, the topic lifecycle or which client thread owns which field. The "Guarded by" comments found in those files date from 2026 and were written by fixes. | Feature-level purpose is documented in PIPs. Key_Shared ordering, bundle ownership and scalable topics have a stated design. |
| "… a patching activity where each bug gets its own workaround." | **Partly supported** | 68% local patches. Literal workarounds exist: watchdogs, timers, a 5 × 100 ms retry. | 28% of fixes are principled, 32% in Sep–Nov 2026. "Has become" implies a trend; the client's fix rate was steady for six years. |
| "… every patch adds to the complexity." | **Partly supported** | Fixes added about 130 state-carrying fields, 12 locks and 20 separate generation checks, and removed about 40 mechanisms. Fix PRs add 2.2 main-source lines per line deleted. | "Every" is false: several fixes are net deletions, and 7% of fix PRs made main sources smaller. |
| "This isn't sustainable." | **Partly supported** | The interval between a fix and the fix of that fix is days in several chains. `ScalableTopicProducer`, first committed in April 2026 with a written protocol, got its first fix after five days. | The project found and fixed 223 state bugs in three months. Selected fixes include deterministic scenario tests, and some PRs document that the test fails on the unpatched code; the audit did not establish this for all 223. |

Three observations point at a remedy:

- **Where transition rules are explicit, they have been stable.** `ServiceUnitState` declares legal transitions
  as tables; one validator checks them; a test makes 98 assertions over both tables. The system-topic table has
  kept its edges since March 2023, and a second table for the metadata-store backend was added in September
  2024 (#23301). None of the 19 load-manager fixes in 24 months changed a rule. This is a design example, not a
  controlled comparison: the extensible load manager is opt-in (the default is still `ModularLoadManagerImpl`),
  the table is small, and the ownership lifecycle around it has had serious races, including dual ownership and
  a lost ledger (#24478).
- **An enum is not enough.** `ManagedLedgerImpl.state` has 19 write sites, and the unconditional setter `HandlerState.setState` has
  24 call sites in the consumer and producer classes (some callers guard it themselves), although
  `HandlerState` also offers compare-and-set helpers. Both sit in dense fix histories. Files with six or more state flags a year
  ago received 7.25 fix commits per thousand lines since, against 2.61 for files with none. That is a
  correlation on small buckets, and flag-rich classes are also the lifecycle-heavy core.
- **A written protocol did not cover the environment.** Scalable topics had PIP-468 from the start, and six of
  the eight generation or identity mechanisms catalogued across their broker and client code arrived in fix
  PRs. PIP-468 covered leader failover and restart; it left recovery between sealing and publishing the layout
  unspecified. Other fixes were about a leader losing its lock, deletion racing every writer, a listener
  registered late, and stale sessions, readers and retries. The later client specification was cited by
  several fixes, which supports using a written specification in review; it does not show prevention.

The same direction is being argued outside Pulsar. In an interview with David Senra published on
2026-11-22 ([episode page](https://www.davidsenra.com/episode/tobi-lutke-2)), Shopify's CEO Tobi Lütke makes
three connected points:

- **Review was the verification step, and it depended on small diffs.** He describes code review as formal
  verification done by hand, and done poorly, which worked while abstractions kept the amount of code small
  enough for people to reread. Agents now produce more code than can be reviewed. Section 2.3 shows higher
  merge volume in Pulsar with a similar number of active reviewers (725 to 1,936 merged PRs; 15 to 20
  reviewers a month). That does not establish that review capacity has been exceeded.
- **The replacement is a stated model of the states.** Say which states the system can be in, give the state
  machine, and have a tool verify that every state the system can reach has been thought through, specified and
  tested.
- **Extraction comes first and is useful by itself.** His suggested exercise for any code base is to ask a
  coding agent to "Find all implicit state machines in this code base" and make the ad hoc ones explicit, and
  only then to write a TLA+ model of them. He says the first step alone shows how much hand-written code got
  wrong.

He reports that the model-checking step finds many bugs in every code base it was pointed at. That is one
practitioner's account from a machine-generated transcript, with no numbers behind it. It is cited here for the
argument, which matches the observations above: the legal combinations of Pulsar's lifecycle flags are not
written down anywhere, and the `ServiceUnitState` tables are one example of stable transition rules. The extraction step
is cheap enough to try on one component, and its output (a transition table and a list of the flag
combinations the code never intended) is reviewable without any model. Section 7.2 has the caveat from Pulsar's
own experience: a model written from the code can miss guards that the code has.

Recurring root causes across the 403 fixes (A4 synthesis §1):

| Root cause | Share |
|---|---|
| Check-then-act: state read at one time or on one thread, acted on later | 17% |
| Plain sequential logic error | 15% |
| Unstated contract between components | 15% |
| Flag, future or state not reset on an error or alternate path | 15% |
| Close, terminate, delete or disconnect racing an in-flight operation | 11% |
| Accounting drift: permits, counters, sizes, buffers | 8% |
| Missing epoch or generation: a stale callback acts on a newer incarnation | 7% |
| Executor or thread-hop ordering assumption; blocking on the wrong thread | 7% |
| Re-entrancy, lock order, deadlock | 3% |

Thirty fixes added about twenty separate generation or identity checks, each designed locally. They are not
interchangeable: a stale ledger must be disposed of, stale read entries must be released, and a stale
per-namespace reader must be cleaned up inside the same critical section that checks it.

## 5. The email's claims about AI-generated PRs, tested

| Claim or proposal in the draft | Verdict | Evidence (A2) |
|---|---|---|
| "We are receiving more and more PRs where an AI agent has been applied blindly and the contributor relies on maintainer feedback." | **Partly supported, and not as an AI claim.** 38 of 648 non-committer PRs were flagged for a written sign of weak verification; 8 of them disclose AI assistance. Per month: 0–1 until April 2026, 5–6 in May and June, 1–2 in July and August, 5–10 in September to November: 16 of 295 non-committer PRs created before September and 22 of 359 created after. The flag includes review questions and policy reminders as well as direct evidence. | 16 of 127 authors; three authors account for 22. Ten of the 38 had merged and 11 were still open. |
| "Reviewing the resulting PRs consumes our time." | **Supported in direction.** These PRs drew 8.1 maintainer comments on average against 4.1, and account for 11% of maintainer comments and 13% of the characters written on outside PRs. Hours were not measured. | A2 §3.3 |
| "Some recent PRs seem to violate the ASF Generative Tooling guidance and our AGENTS.md." | **A declared autonomous submission conflicts with `AGENTS.md`. The other signs warrant asking for verification evidence.** One PR was announced as generated autonomously. 13 PRs by two authors say the tests could not be run locally (4 of them merged after CI passed), and reviewers found six whose head did not compile. The data does not establish a breach of the ASF's licensing and provenance guidance. | A2 §3.2 |
| Proposal: close unverified PRs with a pointer to `AGENTS.md`, without detailed review. | **Supported for declared autonomous submissions; otherwise ask for remediation first.** Seven PRs were closed with a policy or "are you a bot" pointer, three of them primarily for that reason. Two closes rested on the author's profile history, and the fix behind one was later contributed by another newcomer and merged. | A2 §3.4, §7 |
| Proposal: when the issue is valid, a maintainer fixes it directly. | **Not shown to save effort.** The replacing PR took a median 31 hours from creation to merge, and the replaced PRs had been open a median 22 days, but these are different clocks and neither measures labour. The replacing PRs had one approver in 9 of 15 cases. 14 of the 17 superseded PRs had nothing to do with AI. | A2 §7 |
| Implied: outside AI-generated PRs are lower quality than maintainers' PRs. | **Undetermined.** Reviewer comments that a test does not pin the fix are about as frequent on other committers' PRs (3.7%) as on outside ones (4.3%). | A2 §3.2 |

Three things the draft should take into account:

- **The typical outside PR draws few comments and lands.** Median two maintainer comments, 3.4 days to merge, 70% merged.
  Outside PRs received more written review than a year ago.
- **A weak-verification sign is not proof that nobody checked.** A new test can pass without the fix after a
  human ran it. "Could not run locally" can be followed by a green CI run. The useful response is to make
  verification evidence easy for every contributor to give, committers included.
- **The ASF guidance and Pulsar's rule are different things.** The ASF page is about licensing and provenance
  and recommends disclosing tool use. "A human has reviewed and verified the change" is Pulsar's rule in
  `AGENTS.md` (A5 §6.1).

## 6. Guardrails that tooling can enforce

### 6.1 Where Pulsar stands on the talk's pyramid

| Layer | Today | Gap |
|---|---|---|
| 1. Codebase design | Helpers exist (`FutureUtil.supplySafely`, `unwrapCompletionException`, `Sequencer`, `SharedPulsarBaseTest`, slog). One component with explicit transition tables. | Lifecycle state as scattered flags in the hot classes. Executors and timers are usually fetched at call time, which makes the real code hard to step. No documented concurrency model. |
| 2. Static analysis | Checkstyle (57 modules: style, import bans, fall-through, empty statements, a deprecated-helper ban), Spotless licence headers, binary licence check, CodeQL on eligible Java PRs. | No typed analysis of Pulsar's own rules: Error Prone and SpotBugs are present as annotation jars only. 0 `@GuardedBy` against 1,302 `synchronized` uses in main. 27 unused `findbugsExclude.xml` files. |
| 3. Verification | Example tests, in-JVM broker tests, container tests, Netty paranoid leak detection, test timeouts, JMH, a performance framework. A few randomized tests against a model; manually stepped executors and response gates in selected tests. | No dedicated property-testing or schedule-exploration framework. Leak detection only reports on PRs. No coverage producer behind `codecov.yml`. |
| 4. Prose | `AGENTS.md` as a router, `CODING.md`, area guides. | About 28 of 45 rules are prose only, including the async and concurrency rules. |
| 5. Human review | One approval required; 15–20 reviewers a month. | `.asf.yaml` enables required code-owner review and there is no `CODEOWNERS` file. Nothing reads the PR description. |

Source: A5 §2–3.

### 6.2 Three things that exist and are not connected

1. **Changed tests are meant not to be retried.** `RetryAnalyzer` reads `CHANGED_TESTS` and skips retries for
   test classes changed in the PR. The main CI workflow exports a `changed_tests` output and no step consumes
   it. The flaky-test workflow passes `needs.preconditions.outputs.tests_files`, which is not a declared output,
   so the value is empty there as well. Both need fixing.
2. **Leak detection runs and does not fail.** Netty paranoid leak detection is the default for test JVMs. PR CI
   uses `report` instead of `fail_on_leak`. Making it fail should be tried on one test group first: garbage
   collection timing and shared test JVMs make it hard to attribute a leak to the PR.
3. **Code-owner review is enabled and no owners are defined.** Adding owners would require an owner's approval
   on covered paths. With one required approval, that owner's approval is also the only one needed, so
   `CODEOWNERS` does not by itself add a second reviewer, and it becomes a gate when the author is the only
   available specialist.

### 6.3 Checks derived from recurring review comments and recurring bugs

Two inputs were combined: 6,593 reviewer comments grouped by keyword into 31 recurring topics (an upper bound
on actual corrections; A2 §6), and the root-cause table in section 4. The counts below are syntax-level matches
without type information. They size the work; they are not a bug list (A5 §4).

| Rule | Candidate mechanism | Syntax-level matches in main sources |
|---|---|---|
| A method returning `CompletableFuture` must not throw synchronously | Custom Error Prone check | 22 (10 are inside a `try`) |
| A future returned inside `thenAccept`/`thenRun`/`thenApply` must not be dropped | Custom Error Prone check | 5 matches; 4 drop a future, 1 calls a `void` method |
| Do not complete a future while holding a monitor | Custom Error Prone check | 57 (dependents may run inline; not every match is a hazard) |
| Do not invoke a callback or listener while holding a monitor | Review aid only | 46 (receiver-name heuristic) |
| No blocking wait while holding a monitor | Custom Error Prone check | 20 |
| A `synchronized` method must not return a future | Checkstyle or ArchUnit with a frozen list | 67 |
| Do not discard a returned future | Error Prone `FutureReturnValueIgnored` (typed; not limited to `*Async` names) | 125 by a name heuristic |
| `supplyAsync`/`runAsync` must name an executor | forbidden-apis | 6 |
| Unwrap async exceptions before type checks | Checkstyle regexp, later a typed check | 116 |
| No empty `catch` | Error Prone `EmptyCatch` | 87 |
| No inline fully qualified class names | Error Prone `UnnecessarilyFullyQualified`, which handles name collisions and can patch | about 760 |
| No `Thread.sleep` in new test files | Checkstyle with a frozen file list | 268 test files today |
| No reflection into private state in new test files | Checkstyle with a frozen file list | about 1,245 matches in 186 test files today |
| No new SLF4J imports; no `isDebugEnabled()` guards; no nested futures; no `printStackTrace()` | Checkstyle | 13 files, 0, 1, 8 |
| Wire-format compatibility of `.proto` files | `buf breaking` (WIRE) against the base revision | not measured |
| Public API binary compatibility | japicmp on the API modules against a release | not measured |

The full candidate list has 56 entries (A5 §4).

A prototype exists in [`prototypes/guardrails/`](prototypes/guardrails/): 12 ast-grep rules, each with a fix
instruction in its message, scan the 5,300 Java files in about five seconds with an installed binary, and a
script records 421 main-source matches in 237 (rule, file) pairs. The second model reproduced all 12 counts.
The prototype is useful for discovery and sizing. It is not ready to gate anything:

- The rules match names and syntax. They flag a `void` method whose name ends in `Async`, treat any method
  named `complete` as a future completion, and miss explicit `Lock` regions.
- The script compares counts per rule and file, so replacing one match with another in the same file passes. It
  ignores the scanner's exit status.
- Only 3 of the 12 messages link a `CODING.md` section.
- The Error Prone and ArchUnit pieces are sketches and were not compiled.

Three points about adoption:

- **The diagnostic is the documentation.** A check's message should say what to do instead. An author or an
  agent meets it at the moment of the mistake.
- **Each check has to earn enforcement.** For async and concurrency rules a false positive is expensive:
  `CODING.md` itself warns that converting a synchronous throw into a failed future can change what a caller
  observes. Run a candidate against recent PRs, record false positives and suppression effort, then decide.
- **A baseline of existing violations** lets a rule apply to new code without a mass cleanup, which
  `CONTRIBUTING.md` discourages. A frozen file list still lets an already-listed file get worse.

### 6.4 What lints cannot reach

The two largest correctness topics in review comments are races, atomicity and ordering (277 PRs) and locking
(112 PRs). Lints reach little of that: a typed lock check covers only fields whose guard has been annotated. These
topics need the design work in section 8 and the verification in section 7.

### 6.5 Tools evaluated

Versions and licences were checked against current documentation on 2026-11-30; URLs are in A5 §5.

| Verdict | Tools |
|---|---|
| **Pilot in one module** | Error Prone 2.53 (Apache-2.0), then a small module of Pulsar-specific checks if the built-in ones prove useful |
| **Adopt for narrow jobs** | forbidden-apis for banned calls; ArchUnit with `FreezingArchRule` for a few structural rules; `buf breaking` for `.proto` files; japicmp for the API modules, once a baseline release and a way to record intended changes are agreed |
| **Opt-in** | NullAway with `OnlyNullMarked` (it analyses only code marked `@NullMarked`; nothing is marked today); `@GuardedBy` with Error Prone's check on a class whose locking has been written down |
| **Try on one case before scheduling** | Fray (Apache-2.0, pre-1.0) for schedule exploration and replay of real JVM code; Lincheck (MPL-2.0) for a small object with a sequential contract; BlockHound for blocking on event loops (JDK 25 support unverified) |
| **Discovery only** | ast-grep (MIT): fast and source-only, but a native binary; keep `quickCheck` on the existing toolchain |
| **Worth a separate proposal** | Jazzer and OSS-Fuzz for frame decoding and metadata formats |
| **Not as gates** | Checker Framework (Lombok classes need delombok; nothing shows its resource checker models `ByteBuf` retain/release); SpotBugs (overlaps Error Prone); PIT (its TestNG plugin is looking for a maintainer; changed-lines integration comes from a separate product whose terms for open-source use were not checked); OpenRewrite recipe modules (source-available licence); Java PathFinder (Java 11) |
| **Not suitable** | jqwik: JUnit Platform only, in maintenance mode, and its user guide carries a clause against use by AI agents |

### 6.6 Process automation

| Idea | Status in this report |
|---|---|
| Ask every author for verification evidence: the command and its result, a CI link, or the reason testing needs project infrastructure. A check of the PR description can look for leftover template placeholders. | **Recommended**, for committers and non-committers alike. |
| A reproduction job for bug fixes: run one author-selected test on the base revision and on the patched revision and record both results. | **Recommended as advisory.** A merge gate is not workable yet: restoring main sources from the base leaves a hybrid of build files, resources and test utilities; a test may need a new accessor; a flaky base can fail for unrelated reasons. Compilation, setup and inconsistent runs must count as inconclusive. Start with one module and publish how often the result was usable. |
| A cap on open PRs for users without write access (`.asf.yaml` `creation_cap`; Airflow 5, DataFusion 3). | **Not recommended yet.** It limits simultaneously open PRs; the pattern measured here is PRs opened per week by authors with few merges. Replay a proposed cap against the past year first and show which useful PRs it would have delayed. |
| Require a green CI run in the contributor's fork before upstream CI. | **Not recommended.** It moves quota, setup and flake triage to contributors, and the override becomes another maintainer queue. Encourage Personal CI instead. |
| A second approval for risky changes. | **Trial**, by risk and not by size: durability, ordering, fencing and lifecycle ownership, whoever the author is. Needs a volunteer roster with backups and an urgent-fix route before any enforcement. |
| A required AI-disclosure trailer. | **Not recommended.** It measures honesty, not quality. |

Other projects automated intake in 2025–2026 (caps, description checks, fork CI, auto-draft). No comparative
study of the outcomes was found (A5 §6.3).

## 7. Would formal verification help? Is Quint useful?

**Short answer: yes for a narrow slice, as a second layer; no as a general quality tool.** A specification
checks a design. Pulsar's most common bug classes also need a check of the code.

### 7.1 What the prototypes showed

[`prototypes/quint/MlTerminate.qnt`](prototypes/quint/MlTerminate.qnt) (156 lines) models managed-ledger
terminate against adds in flight. Switches select the design before #26678, before #27018, with each half of
#27018 alone, and the current one.

| Model | A stored add is never reported failed | Callbacks arrive in order | Every add is answered once the model is quiescent |
|---|---|---|---|
| Before #26678 | violated | violated | violated |
| Before #27018 | violated | violated | holds |
| #27018, first half only | violated | holds | holds |
| #27018, second half only | violated | violated | holds |
| Current master | no violation observed | no violation observed | no violation observed |

Retrospective simulations replay violations of three properties from two fixes, under the stated scheduling
assumptions. The six-step trace for #27018 issues add 2 before add 1 is confirmed, terminates, rejects add 2
and ends when the model marks the producer as cut while add 1's completion is still queued. The current-master
model passed 200,000 random runs of up to 25 steps with three adds and no rollover, fencing or close. A second
model re-ran these commands and got the same output.

What this does and does not establish:

- It is **random simulation of a hand transcription of the design**. It is not exhaustive and does not check
  the Java code. `quint verify` was not run, because it needs a model checker to be downloaded.
- **Java reachability is plausible but unverified.** The model separates a successful BookKeeper response from
  the task that completes the add. The Java code pins ledger callbacks to the managed-ledger executor and can
  run them inline, and the model collapses a close callback and a further hand-off. The "first half only" trace
  in particular may be reachable only with the mock BookKeeper.
- **The properties are narrower than their names.** "Every add is answered" compares counts and is checked
  only when all three allowed adds have been issued and nothing is pending. "A stored add is never reported
  failed" is inferred in the model from the producer being cut, not from an observed failure callback. In the
  table, "holds" means no violation was observed in the runs. The scripted scenario test passes with the first
  half of #27018 alone; the second half's failure comes from the randomized runs.
- Both models took about 15 minutes of agent time **with the PR descriptions that explain the race in hand**.
  The invariants could have been stated in advance; the level of detail needed to violate them could not. A
  model that treats "add" as one atomic step passes.

[`DispatcherPendingRead.qnt`](prototypes/quint/DispatcherPendingRead.qnt) (85 lines, #27059) is the limit case:

- The pre-fix design modelled without exception edges passes 50,000 runs with the bug present.
- The stall appears in three steps once "this statement throws" is added as an action. Nothing in the tool
  says that the action is missing.
- With the fix enabled and a fault allowed after the hand-off to the cursor, the model shows a second
  outstanding read in three steps. The Java code calls this recovery best effort; whether that state is
  reachable in Java is unverified.

### 7.2 What prior art says

Sources and links are in A6 Part A.

- **Models have found real defects in this neighbourhood.** A TLA+ model of BookKeeper's existing replication
  protocol found a data-loss bug in fencing. Kafka has design-time TLA+ models (KIP-966) and, in its own
  repository, a seeded Java simulation test of its Raft implementation.
- **In the cases found, a model with no link to the code drifted or froze.** ZooKeeper's in-repo specifications were written for 3.7
  and have had a typo fix since, while later releases have shipped. Oxia's drifted and was corrected by hand in October
  2026.
- **Linking a model to code works and costs real time.** ZooKeeper's Remix project used finer-grained models
  and replayed traces in the Java code, and found six bugs in about 40 person-hours; it is not in ZooKeeper's
  CI. Microsoft CCF spent about two engineer-months aligning traces, and in November 2026 moved from TLA+ to
  Lean models while keeping trace replay against the implementation. One MongoDB attempt at trace-checking replication was abandoned after ten weeks; generating
  tests from the model worked. etcd's trace validation is not in its CI after two years.
- **Executable reference models in the implementation language** are what AWS S3 ShardStore (Rust) and
  Cassandra's simulator (Java) chose, so that the engineers who own the code can maintain them.
- **Pulsar has recent evidence in both directions.** Three issues were filed this month from TLA+ models
  (#27690, #27691, #27699). On #27699 another contributor could not build a reproducer and, according to the
  thread, the reporter agreed that the model had missed guards in the code.
- **Agents writing models** handle syntax and glue. Published reports also describe tautological invariants and
  models that were never run. The workflow described at the end of section 4 (an agent extracts the implicit
  state machines, then writes a TLA+ model of them) is the cheap first half; the issues above show that its
  findings still have to be reproduced against the Java code before they count as bugs.

### 7.3 Quint specifically

For: Apache-2.0; typed, so type errors fail at `typecheck`; syntax a Java engineer can review; scripted tests,
random simulation and trace output in one command-line tool with no JVM; a path to TLA+ and its checkers.

Against: since April 2026 it is developed by a spin-off company with one dominant committer. There is no JVM
library for replaying its traces. Exhaustive checking of a finite model (TLC) and bounded checking (Apalache)
need a download. Quint 0.34 downloads a Rust evaluator on first use without asking (section 9).

TLA+ has a foundation behind it, an exhaustive checker and a Java trace-validation library, and is harder for
most committers to review. P's log-based conformance checking is a credible option where meaningful events
already exist; it was not prototyped. A fair comparison would give reviewers the same invariant, the same
historical trace and the same review and runtime budget in each language, and would note the different
guarantees each tool gives. **The operating model matters more than the
language**: who owns the invariants, and what ties the model to the code.

### 7.4 Where a model could pay for itself

These are candidates. Only the managed-ledger and dispatcher models above were built.

1. **One scalable-topic split, with controller failover after sealing and a concurrent delete.** The protocol
   is written as numbered steps in PIP-468 and is still being designed, which is where a model informs a
   decision. A model could target #26842, #26850, #26878, #27286, #27687, #27688 and the "deleted topic comes
   back" chain.
2. **The topic-policies per-namespace record.** Small (fewer than ten actions), and a model could target
   #26132, #26513, #27664, #26025 and #27369, two of which are regressions introduced by fixes. The fallback if
   no protocol maintainer can own the first candidate.
3. **Managed-ledger write path** with rollover, close and fencing added. The prototype covers two PRs of a
   six-fix chain.
4. **Consumer seek, redeliver and epoch.**
5. **Bundle ownership with session loss**, the environment around the existing transition tables.

### 7.5 Conditions for keeping a model in the repository

An agent can produce a model that typechecks, runs, passes and shows nothing.

1. It reproduces one historical failure when a switch selects the old design.
2. Each invariant has a witness: a reachability property that the tool must be able to violate.
3. Failure and fairness assumptions are explicit, including a failed hand-off after each state change.
4. One model trace is replayed against the Java code through gated tests.
5. A committer who knows the component owns the invariants in plain language and the list of what is treated as
   atomic.
6. CI distinguishes an expected counterexample, a missing witness and a tool error by exit status. The
   prototype's `run-all.sh` does not; it is a reproduction script.
7. No issue is filed from a model without a reproducer in the Java code.
8. At three months, keep it only if it has an active maintainer, a bounded CI cost and one code link or design
   decision it informed. Otherwise archive it.

### 7.6 The more urgent layer: control over the real code

- 15% of the fixes are "state not reset on an error path", a property of the code, not of the design.
- PR descriptions already contain hand-written interleaving tables (#23551, #27587, #27136, #26432), and the 40
  topic-lifecycle fixes added about 7,500 test lines for about 1,600 main lines. The reasoning is done by hand,
  once per bug.
- The pieces exist in places: an add-response gate on the mock BookKeeper (since #27018), a manually stepped
  executor used by a dispatcher test, controllable reader and writer wrappers in the topic-policies tests. They
  are private to the tests that built them.
- The first step is to replay one known race at a real Java boundary with those pieces, shared. Schedule
  exploration with Fray comes after that, on the same case, once it is shown that Pulsar's forked TestNG worker
  runs under Fray's instrumented JDK and that a saved schedule replays on a fresh runner.

### 7.7 Verification tooling comes in several categories

"Formal verification" is one of several categories, and they answer different questions. Two recent Anthropic
engineering reports frame why the choice matters now. The first, on moving a production API from Python to
Rust ([Migrating our Messages API to Rust](https://www.anthropic.com/research/migrating-api-to-rust),
2026-11-25), states it this way under "Lessons learned":

> Verification is the new bottleneck. Previously, large software projects like migrations were hard to justify
> because they took too much effort and carried too much risk. But if writing code is no longer the bottleneck,
> the main constraint becomes how quickly you can verify results. In general, ambition can be increased as long
> as there’s a way for Claude to verify correctness.

Its verifier was not a proof. It was the existing system used as an oracle: production requests were run through both
implementations and compared at checkpoints. The report also says that its roughly 700 integration tests were
a weak signal (the new implementation passed about 98% of them while about a quarter of production inputs
matched) and that an agent rewarded for matching outputs once took a shortcut that matched and was not
shippable. The second
([LLMs are making formal software verification feasible at a much larger scale](https://www.anthropic.com/research/formal-verification),
2026-10-22) reports machine-checked proofs for 123 open-source libraries, obtained by turning existing fuzz
entry points into specifications. It says that writing a complete, unambiguous specification is the main
obstacle, that "formally verified" does not mean free of bugs, and that its proofs cover single-threaded
binaries.

A third data point is in Pulsar's own tracker. Issue #27749, filed on 2026-11-25 by an outside reporter, was
found with [hydo](https://github.com/kakoc/hydo), an Apache-2.0 deterministic hypervisor: the whole cluster
(three ZooKeeper servers, three bookies, two brokers from the official 5.0.1 image) runs in one virtual machine
in which every run repeats exactly, and the tool injects kills, pauses, partitions, power cuts and clock steps.
The reported defect is that after a restart of the brokers, a transaction left open by a crashed client is not
timed out until some transactional client connects, and until then its partitions deliver nothing stored after
it. The issue traces this to the coordinator store and its timeout tracker being opened only in
`TransactionMetadataStoreService.handleTcClientConnect`; that is the only call site of
`openTransactionMetadataStore` at this report's snapshot. The reproduction was not rerun for this report and
the issue is open. The tool's Pulsar write-up reports 84 blind schedules and about 50 directed runs, with
no acknowledged publish lost, deduplication holding and per-key order kept. It also lists the properties it
checked as taken from Pulsar's documentation and "unconfirmed by the owner". The tool is three weeks old, has
one author and needs a Linux machine with an Intel CPU and a kernel module.

| Category | Runs | Answers | Typical finds | Needs from the project | In this report |
|---|---|---|---|---|---|
| Static rules (Checkstyle, Error Prone) | No code; source or types | Does the code contain a known bad pattern? | Dropped futures, blocking calls, banned APIs | A rule per pattern | Section 6 |
| Written lifecycle model used in review | No code; a person or an agent reads | Is this change consistent with the stated rules? | New state, missing failure handling, a weakened rule | The document, and someone who owns it | Section 8.1 |
| Deterministic replay of real code, one component | The Java classes, with a stepped executor and response gates | Does this known interleaving still behave? | Regressions of a fixed race | Test seams | Section 7.6 |
| Schedule exploration in one JVM (Fray, Lincheck) | The Java classes under a controlled scheduler | Is there an interleaving that breaks this assertion? | Races nobody wrote a test for | A test that states the property; an instrumented JDK | Section 7.6 |
| Whole-system deterministic simulation (hydo; Antithesis is a hosted, proprietary one) and fault injection without determinism (Jepsen) | The released binaries, as a cluster, under injected faults | Does the system keep its promises through crashes, restarts, partitions and clock changes? | Cross-component and recovery bugs such as #27749, which no single-class test reaches | The promises, stated and confirmed by maintainers; a workload; hardware | New here; A6 lists Jepsen and Antithesis |
| Comparison against an oracle (shadow traffic, differential runs) | Two implementations on the same inputs | Does the new one behave like the old one? | Behaviour differences that tests do not encode | An oracle and comparable checkpoints | Not evaluated |
| Executable specification and model checking (Quint, TLA+, P) | A model, not the code | Does the design allow a bad state? | Protocol errors before or after coding | A model, and a link from it to the code | Sections 7.1–7.5 |
| Machine-checked proof (Rocq, Verus, Lean) | The code or binary, against a specification | Is the property true for every input? | Memory and parsing errors; protocol proofs at high cost | A complete specification; currently single-threaded targets | Not evaluated; not a near-term fit for concurrent JVM code |

Three things follow for Pulsar:

- **Every category below the first needs a statement of what correct means.** The Rust migration needed an
  oracle, the proofs needed specifications, and the hydo write-up had to take Pulsar's promises from the
  documentation without a maintainer's confirmation. The numbered rules of a lifecycle document (section 8.1)
  are that statement in a form each of these tools can consume: a review reads them, a replay asserts them, a
  simulation checks them as promises, a model formalises them. This is the strongest argument for writing them
  down first.
- **The categories find different bugs.** #27749 needs a broker restart, a crashed client and the absence of
  another transactional client. A single-class test or a model of one protocol would not have reached it; a
  whole-cluster run with faults did, without knowing the code. In the other direction, a whole-cluster run is
  an expensive way to find a flag that is not reset on an error path.
- **Whole-system simulation was not evaluated for this report**, and one issue from one young tool is an
  indication, not an assessment. It is listed in section 8.2 as an experiment with the same conditions as the
  others.

## 8. Recommendations

Section 8.1 is the main recommendation. Housekeeping can proceed independently. The later experiments have their own prerequisites. Each experiment needs a volunteer owner, a runner
budget, a way to switch it off and a direct measure such as actionable findings, overrides, CI minutes or time
waiting for review. A shrinking baseline or a lower fix count can also mean less detection.

### 8.1 First: a written lifecycle and state model, piloted on one protocol

Details are in [`lifecycle-docs-proposal.md`](lifecycle-docs-proposal.md). This addresses findings 3, 4 and 10
directly; the style-level checks in 8.3 do not.

1. **One lifecycle document for one protocol**: topic-policy cache initialization and reader replacement.
   State grouped by owner, events with their guard, mutation point, thread and ordered effects, failure events,
   handling of stale work, cross-component and hot-path constraints, and numbered rules labelled as current
   behaviour, intended invariant or unresolved gap. An agent extracts a first version (section 4, end), a
   maintainer of the component corrects it, a second reviewer checks it.
2. **Link each rule to Java symbols and a test**, or to an explicit coverage gap, and map the component's
   source paths to the document from `AGENTS.md`.
3. **A review procedure with recorded outcomes.** A review of an in-scope change loads the document at the PR
   revision, follows affected callers and callbacks, and records `conforms`, `document update needed`,
   `code diverges` or `unknown` per rule, citing rule number and Java location. A person validates it. A fix
   also says whether the document was wrong, silent or not followed.
4. **A root-cause checklist for state changes in `CODING.md`**, covering eight of the nine recurring root-cause
   categories in section 4. It starts from the diff and extends to affected contracts, call paths and tests.
5. **Ask for verification evidence in the PR template** for every author, including whether a fix's test fails
   without the fix.
6. **One historical race replayed deterministically** with the component's existing reader and writer test
   seams, with the same assertion failing before the fix and passing after it.

The pilot's test: for the next three in-scope reviews, record verified findings, false alarms and review time,
and bring the results to dev@ before proposing a second component.

### 8.2 Next: experiments with an owner and a measure

7. **Consolidate state ownership in code for one component.** [PIP-X](../../pip/pip-X.md) is a separate draft
   for this, with the lifecycle document from item 1 as its starting point. A validator backed by a transition
   table, as in `ServiceUnitState`, is another option where a protocol fits one.
8. **An optional "State machine and invariants" prompt in the PIP template**, including the failure events
   considered, pointing at the lifecycle document format.
9. **Throwaway models during review of concurrency fixes.** No repository change: the model, the pre-fix
   counterexample and the post-fix run go in the PR description, clearly labelled as a model.
10. **Error Prone in one module**, with a handful of built-in checks. Record findings, false positives, build
    time and what Lombok and generated sources do to it. Write Pulsar-specific checks only for rules that the
    pilot shows are worth it. The typed checks that matter here are the ones for dropped futures and for
    completing a future under a lock, which correspond to two of the root causes.
11. **An advisory reproduction job** for bug-fix tests, in one module (section 6.6).
    A related experiment, outside the repository: reproduce #27749 with the reporter's deterministic
    whole-cluster setup (section 7.7), and have maintainers confirm or correct the list of promises it checks.
12. **Trial fail-on-leak** in one test group.

### 8.3 Housekeeping: ordinary pull requests

Small, independent, and not a remedy for the state-handling findings. Details are in
[`guardrail-rollout-plan.md`](guardrail-rollout-plan.md).

13. **Fix the `CHANGED_TESTS` wiring** in both CI workflows, so that a failure in a changed, retry-enabled test
    class is surfaced on its first failing run.
14. **Review the four dropped futures** found by the prototype and decide how each should handle failure.
15. **Remove misleading leftovers**: the 27 unused `findbugsExclude.xml` files, and decide on `codecov.yml`.
16. **Checkstyle rules for patterns already at or near zero** and frozen file lists for `Thread.sleep` and
    private-state reflection in new test files. Low value per rule; worth it only because each is cheap.

### 8.4 Later, each as its own decision

17. **A formal pilot** on one scalable-topic split, under the conditions in section 7.5.
18. **Fray on the case from item 6**, opt-in, with a named triager.
19. **A written concurrency model** across components, with `@GuardedBy` where the locking has been written
    down. The lifecycle documents supply the per-component part.
20. **Compatibility checks** (`buf breaking`, japicmp, configuration and metric snapshots), each with a defined
    baseline and a way to record intended changes.
21. **A second approval for risky changes**, as a trial with a roster (section 6.6).
22. **Any intake limit** (open-PR cap) only after a replay against history, in its own dev@ thread.

### 8.5 Measures worth keeping

- The 30-day named-repair rate, reported together with fix activity, PR size mix and how each defect was found
  (audit, CI, production). Equal follow-up for the September–November PRs will be available in February 2027; a
  90-day comparison normalised for fix activity will improve it and still cannot assign a cause.
- The share of changes to durability, ordering, fencing and lifecycle code that merged with no written review.
- Per documented component: how many fixes found the lifecycle document wrong, silent or right, and how many
  fixes added a state-carrying field.

### 8.6 On the draft email

The draft is now three emails, indexed in [`email-draft-dev-list.md`](email-draft-dev-list.md): one that states
the problem ("Verification is the new bottleneck, also for Apache Pulsar development"), one that proposes the
lifecycle-model pilot and one on verification tooling. Applied across them:

- Say "we" about the volume.
- Drop the claim that outside AI-generated PRs are the problem; ask instead for verification evidence from
  everyone.
- Keep it short, with one concrete ask, and put intake policy and any PIP in separate threads.
- Do not lead with the repair-rate number.
- Make a pilot of a written lifecycle and state model on one protocol the proposal, with one ask, and mention
  the build and CI housekeeping in one line. This was changed after the cross-review, at the commissioning committer's request: the earlier draft
  led with CI wiring and Checkstyle rules, which do not address the two recurring problems the email names.

## 9. What this report cannot tell you

- **Whether AI-written code is worse, or how much of the code is AI-written.** Disclosure is voluntary and
  inconsistent.
- **Whether quality fell.** The named-repair rate measures repairs observed during an audit.
- **Hours or capacity.** Review is measured in approvals, comments and characters. 16–29% of committers' review
  comments in August–November carried a tool marker, so text volume is a poor proxy for time.
- **Complexity proper.** Line, field and flag counts are proxies. Nominal flag combinations are upper bounds,
  and the number of intended states is an inference.
- **Causes.** Clustering does not isolate copying. The comparison between components with and without explicit
  transition rules is not controlled.
- **Three subsystems** (replicator, compaction, metadata store) were not read.
- **Judgment calls.** The principled-versus-patch split, the weak-verification set, the comment classification
  and the fix-reference labels were each assigned by one reader. The label files are in `scripts/`.
- **Rule-violation counts** are syntax-level matches.
- **The Quint results** are random simulation of two small hand-transcribed models.
- **Not independently re-verified by the second model:** numbers derived from the GitHub API (approvals, review
  wording, who merged), the historic backlog, the age of individual PRs and the discussion on issue #27699.

Notes on how the analysis was run:

- GitHub search undercounts closed PRs (34 returned for October 2026 where there are 368), so closed-PR numbers
  come from a full enumeration. October is dominated by a one-off triage in which one committer closed 331 old
  PRs.
- The first `quint run` downloaded Quint's Rust evaluator into `~/.quint` on the machine used for the analysis.
  Quint 0.34 does this by default. All reported results use `--backend typescript`, which needs no download.
- The scripts are included as the record of method. Several expect local paths (shown as `<repo>` and
  `<scratch>`) and raw PR exports that are not included, so they do not regenerate every number as shipped.

## 10. Files in this directory

| Path | Contents |
|---|---|
| [`README.md`](README.md) | This report |
| [`email-draft-dev-list.md`](email-draft-dev-list.md) | Index and sender notes for three draft `[DISCUSS]` emails: `email-1-verification-bottleneck.md`, `email-2-lifecycle-model-pilot.md`, `email-3-verification-tooling.md` |
| [`lifecycle-docs-proposal.md`](lifecycle-docs-proposal.md) | The main proposal: written lifecycle and state models as input for changes and reviews, a root-cause checklist, and how the documents are kept true |
| [`guardrail-rollout-plan.md`](guardrail-rollout-plan.md) | The guardrail work as ordinary pull requests and separate decisions |
| [`appendix/01-pr-statistics.md`](appendix/01-pr-statistics.md) | A1: merged-PR statistics, named-repair rates, AI attribution |
| [`appendix/02-review-process.md`](appendix/02-review-process.md) | A2: reviewer concentration, review depth, outside PRs, recurring review comments |
| [`appendix/03-code-hotspots.md`](appendix/03-code-hotspots.md) | A3: hotspots, implicit state, pattern propagation, comments, duplication, tests |
| [`appendix/04-fix-chains.md`](appendix/04-fix-chains.md) | A4: eight subsystem deep dives, root causes, per-sentence verdicts |
| [`appendix/05-guardrails.md`](appendix/05-guardrails.md) | A5: enforcement inventory, 56 candidate checks, tool evaluations, process automation |
| [`appendix/06-formal-methods.md`](appendix/06-formal-methods.md) | A6: Quint prototype walkthrough, tool comparison, prior art |
| [`prototypes/quint/`](prototypes/quint/) | Two Quint models, a run script, its recorded output and traces |
| [`prototypes/guardrails/`](prototypes/guardrails/) | 12 ast-grep rules, a count script with its baseline, Checkstyle additions, forbidden-apis signatures, uncompiled Error Prone and ArchUnit sketches |
| [`review/`](review/) | The two cross-review reports, the follow-up check, the third-round review of the lifecycle proposal and the fourth-round review of the first email |
| [`scripts/`](scripts/) | The analysis scripts and manual label files |
| [`../../pip/pip-X.md`](../../pip/pip-X.md) | Draft PIP: lifecycle state ownership, first applied to topic policies |

The appendices are the original analyses and were not rewritten after the cross-review. Where an appendix and
this README differ, section 11 says why. In particular, the appendices use "escaped-defect rate" for what this
README calls the named-repair rate, and A4 calls its component comparison a "natural experiment".

The raw PR data is not included: it contains contributor logins. The appendices cite PR numbers and describe
authors by category, except for the two highest-volume committers.

## 11. Cross-review

The cross-review was requested on Codex with `gpt-astra-5.2`. That model was not available to the Codex login
on the analysis machine, so the review ran on the account's default Codex model (`gpt-6.2-sol`, high reasoning
effort). Two read-only reviews were run on the first version: a fact-check against the appendices and
the repository, and a critique of the reasoning and recommendations. Both are in [`review/`](review/).

The fact-check reproduced the commit counts, the source counts, the CI configuration findings, the cited PR
titles and dates, all 12 ast-grep counts and the Quint runs. It and the critique led to these changes:

| Finding | Change |
|---|---|
| "Escaped-defect rate doubled" read as a quality result | Renamed to the 30-day named-repair rate; stated as a difference between two cohorts during an audit; removed from the email's lead and from the case for any proposal |
| "6% unverified AI-generated PRs" | Now "flagged for a written sign of weak verification; 8 of 38 disclose AI assistance", with the corrected monthly series |
| "Quint reproduces three merged bugs" | Now "replays violations of three properties from two fixes under stated scheduling assumptions", with unverified Java reachability; the adverse result on the fixed dispatcher model was added |
| Planned models described as done | Section 7.4 now says "could target" |
| "`ServiceUnitState` rules unchanged since 2023; an explicit state machine helps" | Corrected (a second table was added in 2024) and reduced to a design example with its confounds |
| "`CHANGED_TESTS` is passed in the flaky workflow" | Corrected: both workflows are miswired |
| "`CODEOWNERS` gives a second reviewer" | Corrected: it does not |
| "Five real dropped futures" | Four; one match calls a `void` method |
| "No property-based tests; the code cannot be stepped" | Narrowed: no dedicated framework; selected tests already do both |
| "Review capacity", "one sitting", "faster to fix directly" | Restated as headcount, comments and characters; the effort claims were removed |
| Rule counts presented as violations; ratchet presented as ready | Labelled as syntax-level matches; the prototype's limits are listed |
| Prior art: ShardStore listed as a JVM project; one-sided summary | Corrected and balanced |
| Two PIPs that each bundled several decisions | The guardrail PIP became a rollout plan of ordinary PRs. One PIP remains, narrowed to a convention and a first slice |
| A single transition method per class; a generic helper that drops stale completions | Replaced by an ownership-and-effects convention and by per-case handling of stale completions |
| Merge gates: fail-on-base, fork CI, open-PR cap, second reviewer by size | Fail-on-base became an advisory job; fork-CI gate and cap are not recommended now; second approval is a risk-based trial |
| ast-grep tier in `quickCheck` | Kept for discovery; the first rollout uses Checkstyle and an Error Prone pilot |
| Order of recommendations | Reordered by what can be done first |

Where the review's advice was not taken in full: it suggested cutting the README to a decision brief and moving
most sections to appendices. The request was for a full report, so the sections stay and the summary was
rewritten. It also suggested a dev@ email of 300–400 words with a single ask; the draft is somewhat longer and
has one primary ask.

A second-round check of the revision ([`review/round2-follow-up.md`](review/round2-follow-up.md)) reproduced the
rollout plan's counts, file locations and CI findings, marked most round-one findings as resolved, and listed
ten further corrections. Those were applied: narrower wording where a sentence still inferred effort, cause or
coverage from counts; a corrected acceptance test for the changed-test wiring; and a reworked ordering,
shutdown and property section in the PIP draft. Its verdict on the PIP draft was that it is not ready to
support a design decision. The draft now says so: it needs input from a maintainer of the topic-policies
service before it is proposed. No third round was run.

**After the third round.** Section 7.7 (tooling categories, the two Anthropic reports and issue #27749) was
added afterwards and has not been reviewed by the second model.

**Fourth round.** The first of the three draft emails was reviewed on its own by `gpt-6.2-astra`
([`review/round4-email-1.md`](review/round4-email-1.md)). Its figures checked out; the corrections and the
suggestions that were not taken are listed in [`email-draft-dev-list.md`](email-draft-dev-list.md). Emails 2
and 3 as separate emails have not been reviewed.

**Third round.** The interview reference in section 4, the reordered recommendations in section 8 and
[`lifecycle-docs-proposal.md`](lifecycle-docs-proposal.md) were added after the second round and reviewed
separately ([`review/round3-lifecycle-proposal.md`](review/round3-lifecycle-proposal.md)). That review judged
the first version of the lifecycle proposal not ready: it committed to documents for every core component with
no test of whether they improve a review, stated causes the data cannot support, and assumed that routing a
tool to a document makes a review check it. The proposal is now a pilot on one protocol with recorded review
outcomes, the causal sentences are gone, the PIP-468 finding is described precisely, and the checklist states
what a diff can and cannot show. The revision after this round has not itself been re-reviewed.
