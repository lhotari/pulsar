# 02 — The review process in apache/pulsar, 2025-12 to 2026-11

Slice of the "code quality and maintainer time in the AI era" report. It tests the review-process
claims of the draft dev@ email with data from apache/pulsar: who reviews, how much review a PR gets,
what the observably unverified AI-assisted PRs cost, and whether "close it and fix it directly" is
supported by what already happened.

**Data.** 2,752 pull requests pulled through the GitHub GraphQL API on 2026-11-30: every PR created
since 2025-11-01, every PR merged or closed since then, and every open PR, each with its reviews,
review threads, conversation comments, commits and close/cross-reference events. Unless a table says
otherwise, "merged" means merged to `master` between 2025-12-01 and 2026-11-30 (1,935 PRs), and
"created in the window" means created 2025-11-30..2026-11-30. All PRs were fetched at full depth, so
the numbers are not sampled. 68 review threads were read in full or in digest for the qualitative
parts, plus the closing comments of all 119 non-committer PRs closed without merge.

**Terms.** *Committer* = member of the `apache/pulsar-committers` GitHub team on 2026-11-30 (84
logins, 33 of them authored a PR in the window). *Non-committer* PRs are split by the author's
history at the time the PR was opened: *first-time* (no PR merged in apache/pulsar before),
*occasional* (1–4 merged), *regular* (5 or more). *Substantive comment* = an inline review comment,
a review body or a conversation comment written by a human other than the PR author, excluding
empty bodies, "LGTM"/"thanks"-type one-liners and `/pulsarbot` commands. *Round* = a review with
feedback followed by a new non-merge commit. *Maintainer comments/characters* = substantive comments
by committers on a PR they did not author, and their length. Non-committer authors are never named;
PR numbers are given as evidence.

## The ten findings that matter most

1. **Review and merge rights are exercised by very few people, and that did not change while volume
   grew tenfold.** 55 people reviewed at least one PR in 12 months, but the busiest reviewer did 29%
   of all PR reviews, the top two 47%, the top five 79%, the top ten 95%. Each month 15–20 people
   review; that number was the same at 43 merged PRs/month (2025-12) and at 427 (2026-11). The
   busiest reviewer went from 32 PRs reviewed in a month to 360. Two people (merlimat 38%, lhotari
   34%) pressed the merge button on 72% of merged PRs; the top five on 94%.
2. **Every merged PR had at least one human approval, but two thirds had exactly one, and half had
   no substantive review comment.** 0 of 1,935 merged without an approval; 67% had one approver;
   50% merged with zero substantive human comments; 40% were merged by their own author (16% when
   the two top committers' own PRs are left out).
3. **Review depth did not fall in step with volume. It fell when the two top committers' own PRs
   became most of the flow, and recovered afterwards.** The zero-comment share was 34–49% in
   2025-12..2026-02, 57–74% in 2026-03..2026-09 and 29–43% in 2026-10..11. In March 2026, 99 of 122
   merged PRs were authored by merlimat or lhotari; in October and November that share was 45–47%.
   Their own PRs merge with zero substantive comments 61% (merlimat) and 78% (lhotari) of the time
   and with a single approver 85% and 66% of the time; for other committers and for non-committers
   the zero-comment share is 25%.
4. **Non-committer PRs are reviewed more, not less, than a year ago.** Sep–Nov 2026 versus Dec–Feb:
   mean substantive comments 4.57 vs 3.95, at least one review round 53% vs 42%, two or more
   approvers 54% vs 47%. Comments per 100 changed lines fell (1.59 vs 3.62) because the PRs grew
   (median 137 vs 67 changed lines).
5. **The two top committers review each other, but not instantly.** lhotari approved 57% of
   merlimat's merged PRs and was the only approver on 44%; merlimat approved 50% of lhotari's and
   was the only approver on 34%. Median time from PR creation to first approval was 354 minutes
   for merlimat's PRs and 154 for lhotari's; 2–3% were approved within 5 minutes and 5–9% within 15.
   The weak spot is size, not speed: of 105 PRs of 1,000+ changed lines by the two, 72 had one
   approver and 45 had no substantive comment (other authors: 3 of 50 with no comment).
6. **Explicit AI attribution is as common among committers as among outside contributors, and it
   does not predict trouble.** A tool is named in a commit trailer or the PR body on 64% of
   lhotari's PRs, 28% of other committers', 39% of non-committers' and 7% of merlimat's. It rose
   through the year: of the PRs created in November 2026 it is on 41 of 49 by other committers, 70
   of 124 by regular contributors and 20 of 39 by first-time contributors. Non-committer PRs with
   attribution merged slightly more often than those without (75% vs 68%) with about the same
   number of rounds (0.81 vs 0.69).
7. **PRs with observable evidence of missing human verification exist, are few, and are expensive
   one by one.** 38 of 648 non-committer PRs (6%), from 16 of 127 authors, carry at least one of:
   the description says the tests were not run; a reviewer reports the head does not compile or
   fails checkstyle; a reviewer shows the new test passes without the fix; a maintainer cites the
   human-in-the-loop rule; agent artefacts leaked into the text. Three authors account for 22 of
   the 38. These PRs drew 8.1 maintainer comments on average against 4.1 for the rest, and 26% of
   them merged against 73%. They took 11% of the maintainer comments and 13% of the maintainer
   characters written on non-committer PRs; in November 2026, 11% of all committer review text.
   This is a lower bound on prevalence: it only counts what somebody wrote down.
8. **The policy the email proposes is already being applied.** `AGENTS.md` with the "human in the
   loop" rule was merged on 2026-05-27 (#25871); the rule was in its first version. A maintainer
   first quoted it to a contributor on 2026-06-03 (#25893). Since then maintainers cited it, or
   asked "are you a bot", on 17 PRs by 8 authors, and closed 7 PRs by 3 authors with that pointer.
   Closing early cost one comment per PR (#26107, #26426, #26428); the one case that was reviewed
   first cost 31 maintainer comments from three committers over five rounds before it was closed
   (#26729).
9. **Maintainers already supersede contributor PRs, mostly for reasons other than AI.** 17 of the
   119 non-committer PRs closed without merge (3% of all 654) were replaced by a committer's own PR
   or direct push; 3 of those 17 are in the weak-verification set. The replacing PRs took a median
   31 hours from creation to merge; the replaced PRs had been open a median 22 days. Committers also
   pushed their own commits onto 40 contributor branches (34 of them merged). On the other side, one
   issue behind an AI-policy close was fixed eleven weeks later by another first-time contributor
   (#26428 → #27509), and nothing referencing the other one (#26425) has been merged.
10. **The burst authors are the committers.** merlimat opened up to 112 PRs in seven days and
    lhotari up to 71; 1,030 of their 1,113 PRs fall inside a seven-day window holding ten or more of
    their own PRs. Five non-committers reached 10–19 PRs in a week; their burst PRs merged at 78%
    and 6 of 155 are in the weak-verification set. The pattern that goes with trouble is narrower:
    a contributor with fewer than five merged PRs opening five or more in a week (7 authors, 50 PRs,
    50% merged, 13 in the weak-verification set).

Two findings about the data itself: (a) GitHub search undercounts closed PRs (34 returned for
October 2026, 368 actual), so `data/closed-unmerged.json` is incomplete; this slice re-enumerated
through the `pullRequests` connection. (b) The open-PR backlog grew from 405 to 517 between
2025-11-30 and 2026-10-13 and was then cut to 103 in ten days by a one-off triage in which
merlimat closed 331 PRs; it stands at 132.

## Claims: supported / not supported / undetermined

| Claim in the draft email | Verdict | Evidence |
|---|---|---|
| "We are receiving more and more PRs where an AI agent has been applied blindly and the contributor relies on maintainer feedback to adjust the content." | **Partly supported.** The cases are real and the absolute number rose with volume (0–1 per month until April 2026, 5–10 per month in May–June and September–November). As a share of non-committer PRs it did not rise (5 of 51 in May, 10 of 179 in November). They come from few authors. | §3.2, §3.4 |
| "Reviewing the resulting PRs consumes our time." | **Supported in direction; the size is 11–13% of review output on outside PRs, not the bulk of it.** Per PR these cost about twice the comments and 2.5 times the text. Time itself is not observable, and maintainers' reviews are now largely tool-assisted, so text volume overstates hours. | §3.3, §1.2 |
| "At least some recent PRs seem to violate the ASF Generative Tooling guidance and our AGENTS.md (a human must have reviewed and verified the change)." | **Supported.** 13 PRs by 2 authors state in the description that the tests could not be run locally; one PR was announced as generated by an autonomous "swarm"; one PR's body and review replies were unexpanded agent file references; reviewers found 6 PRs whose head did not compile. | §3.2, vignettes 1–4 |
| Proposal: close unverified PRs with a pointer to AGENTS.md. | **Supported by the cost difference between early and late closing, with one caution.** 7 such closes so far; early ones cost 1 comment, the late one 31. Caution: two of the seven were closed on the author's profile history rather than on a defect in the PR, and the fix behind one of them was later contributed and merged by someone else. A criterion that can be read off the PR (states tests were not run; does not compile; no personal response to review) is easier to defend than a judgement about the person. | §3.4, §7 |
| Proposal: maintainers fix valid issues directly; implied claim that this is more efficient. | **Mixed.** Faster in elapsed time (31 h median for the replacing PR; 5–11 h median for the two top committers' own PRs). But those PRs get a fraction of the review that outside PRs get, the typical outside PR is cheap (median 2 maintainer comments, 3.4 days to merge, 70% merged), and the people who would do the fixing already author 55% of merged PRs, merge 72% and do most of the reviewing. In at least one case the issue was not fixed directly after the close. | §7 |
| Implied: review capacity is the bottleneck. | **Supported.** Reviewer count flat at 15–20 per month through a tenfold volume increase; top five do 79% of reviews. | §1 |
| Implied: AI-generated outside PRs are lower quality than maintainers' PRs. | **Undetermined.** Reviewer-reported compile and checkstyle failures are more frequent on non-committer PRs (1.7% and 2.4% of PRs) than on committers' (under 1%); "test does not pin the fix" is as frequent on other committers' PRs (3.7%) as on non-committers' (4.3%). The two top committers' PRs show almost none of these, but they also receive few comments in which such a finding could appear. The follow-up-fix reference rate is 4–5% for every author group, by a crude heuristic. | §3.2, §4 |
| Implied: the trend is caused by AI tools. | **Undetermined.** Attribution is voluntary. merlimat's PRs carry it 7% of the time and lhotari's 64%; nothing in this data says how much tooling is behind an unattributed PR. | §3.1 |

## 1. Who reviews

### 1.1 Reviewer concentration by month

Counted on review submissions by humans other than the PR author, by the month the review was
submitted, over all PRs in the dataset. A "PR×reviewer pair" counts a reviewer once per PR per month.

| month | review submissions | PR×reviewer pairs | distinct reviewers | reviewers with ≥5 PRs | top-1 share of pairs | top-2 | top-5 | PRs reviewed by top-1 | median PRs per reviewer | approvals | top-2 share of approvals | inline comments written (humans) | top-2 share of inline comments |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2025-12 | 174 | 119 | 16 | 7 | 27% | 52% | 79% | 32 | 3 | 89 | 48% | 89 | 71% |
| 2026-01 | 140 | 99 | 17 | 6 | 40% | 52% | 77% | 40 | 2 | 78 | 50% | 100 | 69% |
| 2026-02 | 159 | 97 | 16 | 7 | 47% | 57% | 75% | 46 | 4 | 76 | 61% | 95 | 81% |
| 2026-03 | 280 | 193 | 15 | 9 | 47% | 57% | 82% | 91 | 6 | 165 | 59% | 175 | 78% |
| 2026-04 | 271 | 187 | 18 | 4 | 37% | 55% | 88% | 70 | 2 | 170 | 55% | 147 | 79% |
| 2026-05 | 275 | 211 | 17 | 7 | 44% | 61% | 89% | 92 | 2 | 193 | 64% | 116 | 74% |
| 2026-06 | 373 | 264 | 20 | 6 | 34% | 55% | 89% | 91 | 2 | 230 | 56% | 194 | 72% |
| 2026-07 | 226 | 159 | 18 | 6 | 26% | 44% | 77% | 42 | 3 | 139 | 45% | 107 | 75% |
| 2026-08 | 268 | 176 | 19 | 9 | 25% | 47% | 71% | 44 | 3 | 132 | 42% | 267 | 80% |
| 2026-09 | 550 | 394 | 19 | 7 | 34% | 59% | 89% | 132 | 2 | 347 | 60% | 329 | 91% |
| 2026-10 | 1118 | 746 | 19 | 8 | 32% | 52% | 91% | 237 | 1 | 630 | 55% | 785 | 74% |
| 2026-11 | 1387 | 789 | 18 | 9 | 46% | 79% | 92% | 360 | 4 | 670 | 78% | 1400 | 96% |

12-month totals: 3279 PR×reviewer pairs by 55 distinct human reviewers; top-1 29%, top-2 47%, top-5 79%, top-10 95%.
Rank by PRs reviewed: lhotari #1 (951), merlimat #3 (461); the other top-5 reviewers are three other committers. Committer reviewers: 37; non-committer reviewers: 18 (pairs by non-committers: 219).
Ranked PRs-reviewed counts (anonymized beyond top 2): 951, 606, 461, 354, 218, 179, 164, 78, 56, 33, 23, 20, 16, 9, 8

- Distinct reviewers per month: 15–20, no trend. Reviewers with five or more PRs in a month: 4–9.
- PR×reviewer pairs per month rose from 119 to 789 (6.6×); pairs per reviewer from 7 to 44. The
  median reviewer still reviews 1–6 PRs a month; the growth was absorbed by the top five, whose
  share rose from 75–79% to 89–92%.
- 18 of the 55 reviewers are non-committers; together they account for 219 of 3,279 pairs (7%). No
  merged PR was approved by non-committers only.

### 1.2 The two highest-volume committers as reviewers

| month | lhotari: PRs reviewed | approvals | LOC of approved PRs (k) | review comments | chars written (k) | merlimat: PRs reviewed | approvals | LOC of approved PRs (k) | review comments | chars written (k) | all other reviewers (n): PRs reviewed | approvals | review comments | chars written (k) | rank of lhotari / merlimat by PRs reviewed |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2025-12 | 32 | 18 | 2 | 53 | 14 | 2 | 2 | 1 | 0 | 0 | (14) 85 | 69 | 56 | 12 | 1 / 10 |
| 2026-01 | 40 | 28 | 4 | 62 | 14 | 3 | 3 | 10 | 1 | 0 | (15) 56 | 47 | 60 | 15 | 1 / 8 |
| 2026-02 | 46 | 38 | 5 | 95 | 19 | 5 | 4 | 0 | 1 | 0 | (14) 46 | 34 | 27 | 5 | 1 / 5 |
| 2026-03 | 91 | 83 | 44 | 125 | 43 | 16 | 15 | 6 | 1 | 0 | (13) 86 | 67 | 82 | 29 | 1 / 4 |
| 2026-04 | 70 | 62 | 66 | 124 | 32 | 33 | 31 | 3 | 10 | 2 | (16) 84 | 77 | 52 | 10 | 1 / 2 |
| 2026-05 | 92 | 88 | 29 | 103 | 33 | 27 | 24 | 2 | 8 | 0 | (15) 92 | 81 | 49 | 18 | 1 / 3 |
| 2026-06 | 91 | 76 | 25 | 149 | 50 | 54 | 52 | 25 | 4 | 0 | (18) 119 | 102 | 97 | 40 | 1 / 2 |
| 2026-07 | 42 | 34 | 9 | 61 | 54 | 10 | 10 | 1 | 0 | 0 | (16) 107 | 95 | 81 | 38 | 1 / 6 |
| 2026-08 | 39 | 13 | 4 | 204 | 383 | 14 | 14 | 17 | 3 | 2 | (17) 123 | 105 | 132 | 210 | 2 / 4 |
| 2026-09 | 99 | 76 | 27 | 365 | 428 | 132 | 131 | 59 | 8 | 1 | (17) 163 | 140 | 82 | 68 | 2 / 1 |
| 2026-10 | 130 | 88 | 39 | 396 | 247 | 154 | 144 | 31 | 121 | 47 | (17) 462 | 398 | 741 | 519 | 3 / 2 |
| 2026-11 | 261 | 197 | 73 | 1381 | 1279 | 12 | 12 | 4 | 0 | 0 | (16) 516 | 461 | 731 | 668 | 2 / 8 |

lhotari is the top reviewer in 8 of 12 months and overall (951 PRs reviewed); merlimat is third
overall (461) and reviews in bursts (132 and 154 PRs in September and October, 12 in November).
From August 2026 the text volume per review jumps by an order of magnitude (lhotari: 54k characters
in July, 383k in August, 1.28M in November; the other reviewers together: 38k, 210k, 668k). The
reviews say why: many are signed as tool-assisted ("AI-assisted review", "Claude Code + Codex"), use
fixed finding tags (`[BUG]`, `[QUALITY]`, `[P1]`) and report that the reviewer reverted the fix
locally and re-ran the test. By a conservative marker match, 16–29% of committer comments from
August to November carry such markers (0% before May). Review *output* per PR is therefore not
comparable across the year as a measure of reviewer *time*.

### 1.3 Who merges

| month | merged | distinct mergers | top-1 share | top-2 share | top-5 share | merged by merlimat | merged by lhotari | self-merged | self-merged excl. merlimat/lhotari authors |
|---|---|---|---|---|---|---|---|---|---|
| 2025-12 | 43 | 7 | 63% | 88% | 95% | 0% | 63% | 35% | 4% |
| 2026-01 | 50 | 11 | 50% | 66% | 88% | 4% | 50% | 42% | 32% |
| 2026-02 | 50 | 8 | 66% | 74% | 92% | 6% | 66% | 30% | 20% |
| 2026-03 | 122 | 7 | 47% | 87% | 98% | 40% | 47% | 51% | 26% |
| 2026-04 | 129 | 11 | 47% | 74% | 95% | 47% | 15% | 41% | 38% |
| 2026-05 | 142 | 10 | 42% | 82% | 95% | 42% | 40% | 43% | 19% |
| 2026-06 | 140 | 9 | 52% | 87% | 97% | 35% | 52% | 38% | 13% |
| 2026-07 | 81 | 11 | 38% | 64% | 91% | 20% | 38% | 42% | 30% |
| 2026-08 | 82 | 8 | 37% | 72% | 94% | 10% | 37% | 40% | 39% |
| 2026-09 | 256 | 7 | 49% | 87% | 99% | 38% | 49% | 36% | 10% |
| 2026-10 | 413 | 10 | 58% | 78% | 98% | 58% | 21% | 37% | 5% |
| 2026-11 | 427 | 8 | 34% | 68% | 97% | 34% | 23% | 42% | 17% |
| all | 1935 | 27 | 38% | 72% | 94% | 38% | 34% | 40% | 16% |

27 people merged at least one PR in the year; 7–11 in any month.

## 2. How much review a PR gets

### 2.1 By month, all authors

| month | merged | med LOC | 0 human approvals | exactly 1 approver | ≥2 approvers | 0 substantive human comments | mean subst. comments | med subst. | comments /100 LOC (agg) | ≥1 round | ≥2 rounds | mean rounds | Copilot-reviewed | self-merged | med min→1st review | med min→1st approval | med h→merge |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2025-12 | 43 | 55 | 0% | 42% | 58% | 49% | 1.79 | 1 | 0.73 | 28% | 9% | 0.42 | 9% | 35% | 297 | 396 | 22.7 |
| 2026-01 | 50 | 76 | 0% | 52% | 48% | 42% | 2.90 | 1 | 0.79 | 42% | 14% | 0.68 | 18% | 42% | 340 | 859 | 25.2 |
| 2026-02 | 50 | 41 | 0% | 62% | 38% | 34% | 3.00 | 1 | 1.85 | 30% | 14% | 0.58 | 16% | 30% | 394 | 510 | 43.2 |
| 2026-03 | 122 | 76 | 0% | 78% | 22% | 74% | 1.45 | 0 | 0.12 | 14% | 6% | 0.25 | 2% | 51% | 436 | 482 | 18.1 |
| 2026-04 | 129 | 87 | 0% | 76% | 24% | 60% | 1.78 | 0 | 0.28 | 22% | 8% | 0.31 | 8% | 41% | 458 | 590 | 13.5 |
| 2026-05 | 142 | 82 | 0% | 78% | 22% | 70% | 1.25 | 0 | 0.46 | 20% | 4% | 0.25 | 3% | 43% | 203 | 279 | 13.3 |
| 2026-06 | 140 | 82 | 0% | 64% | 36% | 64% | 1.34 | 0 | 0.37 | 17% | 4% | 0.26 | 2% | 38% | 334 | 378 | 13.3 |
| 2026-07 | 81 | 74 | 0% | 59% | 41% | 59% | 2.14 | 0 | 1.03 | 25% | 7% | 0.41 | 6% | 42% | 526 | 626 | 26.7 |
| 2026-08 | 82 | 96 | 0% | 71% | 29% | 57% | 2.34 | 0 | 0.32 | 24% | 7% | 0.40 | 10% | 40% | 677 | 753 | 30.1 |
| 2026-09 | 256 | 134 | 0% | 72% | 28% | 63% | 1.91 | 0 | 0.38 | 21% | 9% | 0.36 | 0% | 36% | 221 | 269 | 9.3 |
| 2026-10 | 413 | 129 | 0% | 67% | 33% | 29% | 3.15 | 1 | 0.96 | 40% | 15% | 0.61 | 1% | 37% | 360 | 702 | 28.3 |
| 2026-11 | 427 | 112 | 0% | 60% | 40% | 43% | 3.01 | 1 | 1.04 | 36% | 11% | 0.55 | 0% | 42% | 285 | 385 | 20.8 |
| all | 1935 | 105 | 0% | 67% | 33% | 50% | 2.37 | 0 | 0.56 | 29% | 10% | 0.45 | 3% | 40% | 326 | 466 | 17.9 |

### 2.2 By author group

| author group | merged | med LOC | 0 human approvals | exactly 1 approver | ≥2 approvers | 0 substantive human comments | mean subst. comments | med subst. | comments /100 LOC (agg) | ≥1 round | ≥2 rounds | mean rounds | Copilot-reviewed | self-merged | med min→1st review | med min→1st approval | med h→merge |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| merlimat | 550 | 106 | 0% | 85% | 15% | 61% | 1.30 | 0 | 0.22 | 17% | 4% | 0.23 | 1% | 66% | 291 | 354 | 10.6 |
| lhotari | 509 | 92 | 0% | 66% | 34% | 78% | 0.68 | 0 | 0.13 | 12% | 2% | 0.15 | 2% | 51% | 141 | 154 | 5.1 |
| other committers | 353 | 137 | 0% | 59% | 41% | 25% | 4.43 | 2 | 1.26 | 50% | 19% | 0.81 | 8% | 41% | 760 | 1714 | 92.4 |
| non-committers | 484 | 104 | 0% | 52% | 48% | 25% | 4.05 | 2 | 1.75 | 48% | 18% | 0.78 | 4% | 0% | 620 | 1530 | 95.8 |
| bot | 39 | 4 | 0% | 87% | 13% | 95% | 0.05 | 0 | 0.06 | 0% | 0% | 0.00 | 0% | 0% | 626 | 626 | 12.4 |

By contributor history (non-committers split):

| author class | merged | med LOC | 0 human approvals | exactly 1 approver | ≥2 approvers | 0 substantive human comments | mean subst. comments | med subst. | comments /100 LOC (agg) | ≥1 round | ≥2 rounds | mean rounds | Copilot-reviewed | self-merged | med min→1st review | med min→1st approval | med h→merge |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| committer | 1412 | 110 | 0% | 72% | 28% | 58% | 1.86 | 0 | 0.37 | 23% | 7% | 0.35 | 3% | 54% | 230 | 317 | 11.3 |
| regular | 317 | 117 | 0% | 48% | 52% | 26% | 3.79 | 2 | 1.48 | 47% | 15% | 0.72 | 3% | 0% | 515 | 1073 | 86.7 |
| occasional | 81 | 74 | 0% | 56% | 44% | 19% | 5.28 | 3 | 2.35 | 57% | 27% | 1.05 | 7% | 0% | 776 | 3807 | 163.3 |
| first-time | 86 | 62 | 0% | 60% | 40% | 28% | 3.84 | 2 | 2.66 | 42% | 19% | 0.74 | 3% | 0% | 752 | 2174 | 88.6 |
| bot | 39 | 4 | 0% | 87% | 13% | 95% | 0.05 | 0 | 0.06 | 0% | 0% | 0.00 | 0% | 0% | 626 | 626 | 12.4 |

Reading: an outside PR waits a median 10 hours for its first review and 25 hours for its first
approval, and merges after about 4 days; half of them go through at least one review round. A PR
by one of the two top committers gets its first approval after 2.5–6 hours and merges within
5–11 hours, usually with one approver and no comment. PRs by the other 31 committers are treated
like outside PRs (same zero-comment share, same number of rounds, similar waiting times), except
that 41% are merged by their author.

### 2.3 Did depth fall as volume rose?

Per author group, by period.

**merlimat's PRs**

| period | merged | med LOC | 0 human approvals | exactly 1 approver | ≥2 approvers | 0 substantive human comments | mean subst. comments | med subst. | comments /100 LOC (agg) | ≥1 round | ≥2 rounds | mean rounds | Copilot-reviewed | self-merged | med min→1st review | med min→1st approval | med h→merge |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Dec-Feb (low volume) | 2 | 210 | 0% | 0% | 100% | 50% | 2.50 | 2 | 1.19 | 50% | 0% | 0.50 | 0% | 50% | 428 | 475 | 317.4 |
| Mar-Jun | 244 | 146 | 0% | 84% | 16% | 76% | 0.94 | 0 | 0.09 | 11% | 2% | 0.14 | 1% | 55% | 593 | 653 | 15.3 |
| Jul-Aug | 9 | 324 | 0% | 89% | 11% | 89% | 0.44 | 0 | 0.10 | 11% | 0% | 0.11 | 0% | 78% | 562 | 562 | 14.1 |
| Sep-Nov (high volume) | 295 | 90 | 0% | 85% | 15% | 47% | 1.61 | 1 | 0.72 | 22% | 7% | 0.31 | 0% | 75% | 140 | 187 | 6.2 |

**lhotari's PRs**

| period | merged | med LOC | 0 human approvals | exactly 1 approver | ≥2 approvers | 0 substantive human comments | mean subst. comments | med subst. | comments /100 LOC (agg) | ≥1 round | ≥2 rounds | mean rounds | Copilot-reviewed | self-merged | med min→1st review | med min→1st approval | med h→merge |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Dec-Feb (low volume) | 41 | 36 | 0% | 61% | 39% | 76% | 0.90 | 0 | 0.17 | 12% | 2% | 0.20 | 10% | 71% | 383 | 405 | 9.7 |
| Mar-Jun | 129 | 55 | 0% | 67% | 33% | 87% | 0.27 | 0 | 0.08 | 7% | 1% | 0.08 | 1% | 44% | 104 | 106 | 3.9 |
| Jul-Aug | 70 | 48 | 0% | 67% | 33% | 77% | 1.07 | 0 | 0.14 | 14% | 4% | 0.24 | 7% | 46% | 294 | 386 | 11.3 |
| Sep-Nov (high volume) | 269 | 140 | 0% | 66% | 34% | 74% | 0.75 | 0 | 0.14 | 13% | 2% | 0.16 | 0% | 52% | 133 | 151 | 4.9 |

**Other committers' PRs**

| period | merged | med LOC | 0 human approvals | exactly 1 approver | ≥2 approvers | 0 substantive human comments | mean subst. comments | med subst. | comments /100 LOC (agg) | ≥1 round | ≥2 rounds | mean rounds | Copilot-reviewed | self-merged | med min→1st review | med min→1st approval | med h→merge |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Dec-Feb (low volume) | 54 | 76 | 0% | 48% | 52% | 26% | 2.96 | 2 | 1.53 | 44% | 19% | 0.76 | 19% | 39% | 294 | 358 | 22.0 |
| Mar-Jun | 64 | 106 | 0% | 58% | 42% | 36% | 3.83 | 1 | 1.36 | 45% | 20% | 0.69 | 12% | 58% | 673 | 1481 | 68.8 |
| Jul-Aug | 48 | 129 | 0% | 60% | 40% | 33% | 4.31 | 1 | 1.42 | 35% | 10% | 0.58 | 17% | 58% | 1403 | 2074 | 113.4 |
| Sep-Nov (high volume) | 187 | 160 | 0% | 63% | 37% | 19% | 5.09 | 2 | 1.17 | 56% | 21% | 0.93 | 2% | 31% | 917 | 1881 | 150.6 |

**Non-committers' PRs**

| period | merged | med LOC | 0 human approvals | exactly 1 approver | ≥2 approvers | 0 substantive human comments | mean subst. comments | med subst. | comments /100 LOC (agg) | ≥1 round | ≥2 rounds | mean rounds | Copilot-reviewed | self-merged | med min→1st review | med min→1st approval | med h→merge |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Dec-Feb (low volume) | 43 | 67 | 0% | 53% | 47% | 23% | 3.95 | 2 | 3.62 | 42% | 16% | 0.72 | 16% | 0% | 484 | 897 | 72.4 |
| Mar-Jun | 91 | 59 | 0% | 67% | 33% | 35% | 2.88 | 1 | 2.33 | 35% | 12% | 0.59 | 9% | 0% | 707 | 1154 | 46.5 |
| Jul-Aug | 33 | 74 | 0% | 58% | 42% | 45% | 2.36 | 1 | 1.71 | 36% | 12% | 0.61 | 0% | 0% | 1334 | 1595 | 121.2 |
| Sep-Nov (high volume) | 317 | 137 | 0% | 46% | 54% | 21% | 4.57 | 2 | 1.59 | 53% | 21% | 0.86 | 2% | 0% | 515 | 1676 | 125.3 |

Controlling for size (all non-bot authors):

| LOC bucket | Dec-Feb (low volume) | Mar-Jun | Jul-Aug | Sep-Nov (high volume) |
|---|---|---|---|---|
| 1-20 | n=43; zero=67%; mean=0.51 | n=132; zero=87%; mean=0.28 | n=30; zero=93%; mean=0.10 | n=170; zero=69%; mean=0.45 |
| 21-100 | n=45; zero=33%; mean=1.96 | n=154; zero=68%; mean=0.95 | n=52; zero=65%; mean=0.81 | n=282; zero=45%; mean=1.51 |
| 101-500 | n=39; zero=23%; mean=4.90 | n=140; zero=60%; mean=2.01 | n=53; zero=47%; mean=2.36 | n=422; zero=35%; mean=2.78 |
| 501-2000 | n=9; zero=22%; mean=5.11 | n=78; zero=47%; mean=2.60 | n=19; zero=32%; mean=5.32 | n=170; zero=23%; mean=7.29 |
| >2000 | n=4; zero=25%; mean=6.25 | n=24; zero=50%; mean=4.38 | n=6; zero=0%; mean=15.50 | n=24; zero=33%; mean=6.62 |

Answer: the all-author average fell from spring to late summer and came back in October–November.
Within each author group there is no decline from the low-volume to the high-volume period: other
committers 26% → 19% zero-comment and 2.96 → 5.09 mean comments; non-committers 23% → 21% and
3.95 → 4.57; merlimat's PRs 76% (Mar–Jun) → 47% (Sep–Nov); lhotari's PRs flat at 74–87%. The
spring dip is a composition effect: the lightly reviewed group became 66–81% of merged PRs. Size
for size, mid-sized PRs (101–500 lines) were still commented on less in Sep–Nov (35% zero-comment,
mean 2.78) than in Dec–Feb (23%, 4.90); PRs of 501–2,000 lines were commented on more (mean 7.29
vs 5.11).

### 2.4 The two top committers reviewing each other

| author | merged | approved by the other top-2 committer | ...and by nobody else | approved only by someone else | no human approval | first approval by the other | 0 substantive human comments | self-merged | merged by the other |
|---|---|---|---|---|---|---|---|---|---|
| merlimat | 550 | 57% | 44% | 43% | 0% | 51% | 61% | 66% | 21% |
| lhotari | 509 | 50% | 34% | 50% | 0% | 41% | 78% | 51% | 32% |

Time from PR creation to first approval, by author group and size (minutes; merged-to-master PRs with an approval):

| author group | LOC bucket | n | p10 | p25 | median | p75 | p90 | ≤5 min | ≤15 min | ≤60 min | >24 h | 0 subst. comments |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| merlimat | 1-20 | 127 | 38 | 83 | 353 | 992 | 2800 | 2% | 5% | 22% | 17% | 78% |
| merlimat | 21-100 | 139 | 29 | 47 | 170 | 580 | 2605 | 3% | 7% | 33% | 14% | 64% |
| merlimat | 101-500 | 181 | 26 | 86 | 385 | 1188 | 2366 | 2% | 5% | 20% | 20% | 54% |
| merlimat | 501-2000 | 82 | 69 | 150 | 700 | 2033 | 4418 | 2% | 2% | 10% | 32% | 48% |
| merlimat | >2000 | 21 | 157 | 732 | 2288 | 3981 | 5716 | 0% | 0% | 5% | 52% | 43% |
| merlimat | all | 550 | 35 | 76 | 354 | 1192 | 3186 | 2% | 5% | 22% | 21% | 61% |
| lhotari | 1-20 | 137 | 15 | 39 | 89 | 299 | 671 | 4% | 9% | 39% | 3% | 95% |
| lhotari | 21-100 | 131 | 14 | 38 | 148 | 366 | 679 | 4% | 13% | 33% | 3% | 87% |
| lhotari | 101-500 | 141 | 19 | 61 | 148 | 434 | 1362 | 3% | 8% | 25% | 10% | 71% |
| lhotari | 501-2000 | 76 | 33 | 106 | 341 | 1451 | 9513 | 3% | 8% | 16% | 25% | 53% |
| lhotari | >2000 | 24 | 38 | 141 | 1000 | 6276 | 13795 | 4% | 4% | 17% | 46% | 46% |
| lhotari | all | 509 | 15 | 49 | 154 | 493 | 1451 | 3% | 9% | 29% | 10% | 78% |
| other committers | 1-20 | 37 | 14 | 51 | 218 | 396 | 2059 | 3% | 14% | 32% | 14% | 57% |
| other committers | 21-100 | 97 | 16 | 115 | 433 | 3206 | 124182 | 1% | 8% | 23% | 38% | 28% |
| other committers | 101-500 | 158 | 116 | 696 | 2452 | 13846 | 111175 | 1% | 2% | 6% | 64% | 23% |
| other committers | 501-2000 | 48 | 948 | 3094 | 10420 | 24551 | 89710 | 0% | 0% | 0% | 90% | 8% |
| other committers | >2000 | 13 | 744 | 948 | 4556 | 24026 | 1306436 | 0% | 0% | 0% | 54% | 8% |
| other committers | all | 353 | 51 | 267 | 1714 | 11333 | 85716 | 1% | 5% | 12% | 55% | 25% |
| non-committers | 1-20 | 74 | 38 | 104 | 647 | 1587 | 6113 | 4% | 7% | 16% | 27% | 53% |
| non-committers | 21-100 | 166 | 64 | 224 | 985 | 3044 | 20286 | 1% | 2% | 10% | 44% | 31% |
| non-committers | 101-500 | 174 | 108 | 403 | 2490 | 12443 | 113090 | 0% | 0% | 7% | 59% | 18% |
| non-committers | 501-2000 | 70 | 430 | 954 | 4064 | 8692 | 49995 | 0% | 0% | 0% | 70% | 1% |
| non-committers | all | 484 | 81 | 326 | 1530 | 6113 | 49995 | 1% | 2% | 8% | 50% | 25% |

Fast approvals of large PRs (first approval ≤15 min after creation, ≥500 changed LOC, non-bot):

| author group | n PRs ≥500 LOC with approval | approved ≤15 min | ≤60 min | of the ≤15 min ones: 0 substantive human comments | median LOC of the ≤15 min ones |
|---|---|---|---|---|---|
| merlimat | 103 | 2% | 9% | 50% | 1201 |
| lhotari | 100 | 7% | 16% | 86% | 996 |
| other committers | 62 | 0% | 0% | - | - |
| non-committers | 70 | 0% | 0% | - | - |

Monthly trend for the top-2 pair (PRs authored by merlimat or lhotari, merged to master):

| month | n | approved only by the other one | median min→first approval | ≤15 min | 0 substantive comments | median LOC |
|---|---|---|---|---|---|---|
| 2025-12 | 20 | 0% | 409 | 10% | 80% | 64 |
| 2026-01 | 13 | 15% | 483 | 8% | 62% | 16 |
| 2026-02 | 10 | 30% | 394 | 0% | 80% | 13 |
| 2026-03 | 99 | 71% | 324 | 9% | 82% | 69 |
| 2026-04 | 87 | 57% | 498 | 7% | 78% | 93 |
| 2026-05 | 94 | 66% | 160 | 11% | 80% | 108 |
| 2026-06 | 93 | 49% | 310 | 8% | 78% | 102 |
| 2026-07 | 28 | 39% | 144 | 11% | 93% | 62 |
| 2026-08 | 51 | 6% | 676 | 2% | 71% | 63 |
| 2026-09 | 177 | 58% | 175 | 8% | 76% | 165 |
| 2026-10 | 186 | 21% | 157 | 9% | 43% | 146 |
| 2026-11 | 201 | 14% | 146 | 2% | 61% | 71 |

Who approves whom, and large PRs:

- Approvers of 484 merged non-committer-authored PRs: lhotari approved 262 (54%), merlimat 108 (22%); approved by neither of the two: 125 (26%); distinct approvers 37; ranked approval counts [262, 189, 108, 61, 53, 34, 33, 15]; approved by ≥1 non-committer only: 0.
- Approvers of 353 merged other-committer-authored PRs: lhotari approved 157 (44%), merlimat 71 (20%); approved by neither of the two: 136 (39%); distinct approvers 30; ranked approval counts [157, 71, 68, 53, 42, 32, 28, 26]; approved by ≥1 non-committer only: 0.

- Top-2-authored merged PRs (1059): approved by a committer other than the two: 613 (58%); approvals only from non-committers: 0.
- Top-2-authored merged PRs with ≥1000 changed LOC: 105; exactly one approver: 72; zero substantive human comments: 45; median minutes to first approval: 785; Copilot-reviewed: 8.
- Other authors' merged PRs with ≥1000 changed LOC: 50; exactly one approver: 20; zero substantive human comments: 3; median minutes to first approval: 4634.

Fast approvals are rare for everyone. Of the ≥500-line PRs, 2% of merlimat's and 7% of lhotari's
were approved within 15 minutes of creation, none of anyone else's. Minutes-to-approval therefore
does not show rubber-stamping; the single-approver, no-comment pattern on large PRs is the thing a
reader should look at. Tool-assisted pre-review by the author or the approver would leave no trace
in this data, so absence of comments is not proof of absence of review.

## 3. Outside and AI-assisted PRs

654 PRs by 132 non-committer authors were created in the window: 458 merged, 119 closed without
merge, 77 open on 2026-11-30. Three high-volume contributors account for 248 of them.

### 3.1 Explicit tool attribution

Signal: a commit trailer `Assisted-by:` / `Generated-by:` / `Co-authored-by: <tool>` or a tool
name / "AI-assisted" in the PR body.

| author group | PRs | attribution in commit trailer | attribution/mention in body | either |
|---|---|---|---|---|
| merlimat | 580 | 7% | 0% | 7% |
| lhotari | 533 | 64% | 3% | 64% |
| other committers | 434 | 27% | 4% | 28% |
| regular | 381 | 40% | 8% | 45% |
| occasional | 122 | 18% | 8% | 21% |
| first-time | 151 | 32% | 16% | 38% |
| all non-committer | 654 | 34% | 10% | 39% |

By creation month (either signal):

| month | merlimat | lhotari | other committers | regular | occasional | first-time |
|---|---|---|---|---|---|---|
| 2025-12 | 0/0 | 2/18 | 0/18 | 1/21 | 0/6 | 0/1 |
| 2026-01 | 0/1 | 0/12 | 1/22 | 0/7 | 1/4 | 1/5 |
| 2026-02 | 0/3 | 0/7 | 3/24 | 0/12 | 0/8 | 1/7 |
| 2026-03 | 0/82 | 10/21 | 6/21 | 1/5 | 0/3 | 0/10 |
| 2026-04 | 1/75 | 0/25 | 4/32 | 0/8 | 0/4 | 1/12 |
| 2026-05 | 0/59 | 3/39 | 2/20 | 1/25 | 1/20 | 1/6 |
| 2026-06 | 12/42 | 34/51 | 4/36 | 10/40 | 1/13 | 0/4 |
| 2026-07 | 10/10 | 10/24 | 3/37 | 11/25 | 2/14 | 1/4 |
| 2026-08 | 2/2 | 46/61 | 12/31 | 5/12 | 1/3 | 5/16 |
| 2026-09 | 5/28 | 129/152 | 4/42 | 30/39 | 8/15 | 5/14 |
| 2026-10 | 5/122 | 79/92 | 41/102 | 42/63 | 6/16 | 22/33 |
| 2026-11 | 8/156 | 28/31 | 41/49 | 70/124 | 6/16 | 20/39 |

Tool names in matched strings (PR-level mentions, may double count): committer:claude=547, committer:codex=162, non-committer:codex=153, non-committer:claude=105, non-committer:openai=100, non-committer:unspecified/other=75, committer:openai=69, committer:unspecified/other=38, committer:copilot=15, committer:deepseek=10, non-committer:cursor=7, non-committer:opencode=4, committer:cursor=3, non-committer:trae=3, committer:anthropic=3, non-committer:deepseek=3, non-committer:copilot=2, committer:gpt-6=2

Attribution is voluntary, so these are floors, and they measure honesty about tooling as much as
tooling. They do show that "AI-assisted" does not separate outside PRs from maintainers' PRs.

### 3.2 Observable evidence of weak human verification

Method: regexes over PR bodies, review comments and author replies produced candidate lists; every
candidate was read and kept only if the text says what the label says (`manual_labels.py` holds the
resulting PR lists). Signals and counts:

| Signal (what somebody wrote down) | PRs | Authors | Outcome | PR numbers |
|---|---|---|---|---|
| Description says the tests / build were **not run locally** ("no Java runtime is installed", "no Gradle toolchain on this machine … let CI be the judge") | 13 | 2 | 4 merged, 6 closed, 3 open | #25656, #25876, #25877, #25893, #25901, #25907, #25994, #26071, #26078, #26449, #27743, #27744, #27745 |
| Reviewer reports the submitted head **does not compile** (main or test sources) | 6 | 5 | 2 merged, 4 open | #25939, #26919, #27325, #27679, #27727, #27745 |
| Reviewer reports **checkstyle / license-header / import-order** failure that `./gradlew quickCheck` catches | 10 | 9 | 3 merged, 3 closed, 4 open | #25158, #25210, #26602, #26658, #26729, #26941, #26969, #27509, #27679, #27745 |
| Reviewer verified a **new test passes without the fix** or never reaches the changed code | 9 | 7 | 1 merged, 2 closed, 6 open | #25158, #26651, #26729, #27375, #27700, #27727, #27735, #27743, #27744 |
| Maintainer **cites the human-verification rule** (AGENTS.md / ASF guidance) or asks "are you a bot" | 17 | 8 | 2 merged, 11 closed, 4 open | #25210, #25893, #26107, #26124, #26426, #26428, #26658, #26729, #26914, #26918, #26919, #26934, #26977, #27727, #27743, #27744, #27745 |
| **Agent artefacts** in the PR text (declared autonomous generation; unexpanded `@/tmp/…` file references as body and replies) | 2 | 2 | 2 closed | #26107, #26729 |
| **Any of the above** | **38** | **16** | 10 merged, 17 closed, 11 open | |

Only 8 of the 38 carry an explicit AI attribution; the two signals are close to independent.
The strict reviewer-comment patterns applied to every author group, without manual validation:

| pattern (a human reviewer other than the author says…) | merlimat (n=580) | lhotari (n=533) | other committers (n=434) | non-committers (n=654) |
|---|---|---|---|---|
| compile | 1 (0.2%) | 0 (0.0%) | 3 (0.7%) | 11 (1.7%) |
| checkstyle | 0 (0.0%) | 0 (0.0%) | 4 (0.9%) | 16 (2.4%) |
| test_not_pinning | 2 (0.3%) | 3 (0.6%) | 16 (3.7%) | 28 (4.3%) |

So "the new test does not pin the fix" is a general review finding in this code base, about as
common on other committers' PRs as on outside ones. Compile and checkstyle failures reaching review
are the part that is specific to outside PRs, and they are the part a contributor can rule out
locally in minutes.

Month by month (by PR creation month):

| month | non-committer PRs created | in weak-verification set | policy cited | self-declared 'could not run locally' | closed by a committer with AI-policy/bot pointer | ≥3 review rounds |
|---|---|---|---|---|---|---|
| 2025-12 | 28 | 0 | 0 | 0 | 0 | 2 |
| 2026-01 | 16 | 1 | 0 | 0 | 0 | 2 |
| 2026-02 | 27 | 1 | 1 | 0 | 0 | 3 |
| 2026-03 | 18 | 0 | 0 | 0 | 0 | 2 |
| 2026-04 | 24 | 0 | 0 | 0 | 0 | 1 |
| 2026-05 | 51 | 5 | 1 | 5 | 0 | 2 |
| 2026-06 | 57 | 6 | 1 | 4 | 1 | 5 |
| 2026-07 | 43 | 1 | 1 | 0 | 0 | 4 |
| 2026-08 | 31 | 2 | 2 | 0 | 2 | 2 |
| 2026-09 | 68 | 5 | 2 | 1 | 1 | 10 |
| 2026-10 | 112 | 7 | 5 | 0 | 3 | 5 |
| 2026-11 | 179 | 10 | 4 | 3 | 0 | 13 |

PRs closed by a committer with an AI-policy / 'are you a bot' pointer: [26107, 26426, 26428, 26729, 26918, 26934, 26977] — 3 distinct authors; first one closed 2026-06-29. AGENTS.md merged 2026-05-27 (#25871). First maintainer comment citing it to a contributor: 2026-06-03 (#25893).
Policy-cited PRs: 17 by 8 authors; total maintainer comments 172, maintainer chars 169078, total changed LOC 4802.

A control: a seeded random sample of 18 merged non-committer PRs (9 with attribution, 9 without) was
read in digest. One is in the weak-verification set (#26969, a license-header slip fixed in one
round); on one more the reviewer asked whether the leak had been observed or came from "AI analysis
of the code base" and then approved (#26089). The other 16 are ordinary reviews, several with
tool-attributed code approved after the reviewer reproduced the bug against the old code (#27064,
#27068, #27624).

### 3.3 What they cost

| group | PRs | distinct authors | merged | closed unmerged | open | med LOC | med maintainer comments | mean maintainer comments | mean maintainer chars written | maintainer chars per 100 changed LOC | mean rounds | ≥3 rounds | med days open→end (or age) | total maintainer comments |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| all non-committer | 648 | 127 | 71% | 17% | 12% | 108 | 2 | 4.4 | 3298 | 1078 | 0.73 | 8% | 4.3 | 2838 |
| regular | 381 | 29 | 79% | 11% | 10% | 124 | 2 | 4.0 | 3010 | 819 | 0.68 | 7% | 3.2 | 1534 |
| occasional | 121 | 36 | 62% | 27% | 11% | 83 | 3 | 4.9 | 3255 | 1413 | 0.88 | 11% | 8.7 | 595 |
| first-time | 146 | 95 | 55% | 27% | 18% | 78 | 2 | 4.9 | 4087 | 1962 | 0.75 | 9% | 4.4 | 709 |
| explicit AI attribution | 251 | 53 | 75% | 11% | 14% | 165 | 2 | 5.0 | 4128 | 1048 | 0.81 | 9% | 3.6 | 1256 |
| no explicit AI attribution | 397 | 99 | 68% | 21% | 11% | 86 | 2 | 4.0 | 2774 | 1107 | 0.69 | 7% | 4.3 | 1582 |
| weak-verification evidence (manual set) | 38 | 16 | 26% | 45% | 29% | 98 | 4 | 8.1 | 7537 | 3642 | 1.21 | 13% | 5.7 | 309 |
| no weak-verification evidence | 610 | 120 | 73% | 16% | 11% | 108 | 2 | 4.1 | 3034 | 972 | 0.70 | 8% | 4.1 | 2529 |
| … of which policy cited by maintainer | 17 | 8 | 12% | 65% | 24% | 218 | 6 | 10.1 | 9946 | 3521 | 1.53 | 18% | 4.7 | 172 |
| (comparison) committer PRs excl. merlimat/lhotari | 434 | 27 | 78% | 14% | 9% | 154 | 2 | 4.2 | 3426 | 744 | 0.70 | 7% | 3.5 | 1813 |
| (comparison) merlimat+lhotari PRs | 1112 | 2 | 96% | 3% | 1% | 94 | 0 | 0.9 | 820 | 145 | 0.19 | 1% | 0.3 | 1039 |

Weak-verification signal counts (manual, PR numbers):

- SELF_UNVERIFIED: 13 PRs by 2 distinct authors; classes {'first-time': 4, 'occasional': 9}; states {'OPEN': 3, 'CLOSED': 6, 'MERGED': 4}; with explicit AI attribution 1; PRs: #25656, #25876, #25877, #25893, #25901, #25907, #25994, #26071, #26078, #26449, #27743, #27744, #27745
- COMPILE_FAIL: 6 PRs by 5 distinct authors; classes {'first-time': 3, 'occasional': 3}; states {'OPEN': 4, 'MERGED': 2}; with explicit AI attribution 0; PRs: #25939, #26919, #27325, #27679, #27727, #27745
- CHECKSTYLE_FAIL: 10 PRs by 9 distinct authors; classes {'first-time': 6, 'occasional': 2, 'regular': 2}; states {'OPEN': 4, 'MERGED': 3, 'CLOSED': 3}; with explicit AI attribution 3; PRs: #25158, #25210, #26602, #26658, #26729, #26941, #26969, #27509, #27679, #27745
- TEST_NOT_PINNING: 9 PRs by 7 distinct authors; classes {'first-time': 6, 'occasional': 1, 'regular': 2}; states {'OPEN': 6, 'CLOSED': 2, 'MERGED': 1}; with explicit AI attribution 3; PRs: #25158, #26651, #26729, #27375, #27700, #27727, #27735, #27743, #27744
- POLICY_CITED: 17 PRs by 8 distinct authors; classes {'first-time': 10, 'regular': 2, 'occasional': 5}; states {'CLOSED': 11, 'OPEN': 4, 'MERGED': 2}; with explicit AI attribution 4; PRs: #25210, #25893, #26107, #26124, #26426, #26428, #26658, #26729, #26914, #26918, #26919, #26934, #26977, #27727, #27743, #27744, #27745
- AGENT_ARTIFACT: 2 PRs by 2 distinct authors; classes {'first-time': 2}; states {'CLOSED': 2}; with explicit AI attribution 1; PRs: #26107, #26729
- WEAK_VERIFICATION: 38 PRs by 16 distinct authors; classes {'occasional': 16, 'first-time': 16, 'regular': 6}; states {'CLOSED': 17, 'OPEN': 11, 'MERGED': 10}; with explicit AI attribution 8; PRs: #25158, #25210, #25656, #25876, #25877, #25893, #25901, #25907, #25939, #25994, #26071, #26078, #26107, #26124, #26426, #26428, #26449, #26602, #26651, #26658, #26729, #26914, #26918, #26919, #26934, #26941, #26969, #26977, #27325, #27375, #27509, #27679, #27700, #27727, #27735, #27743, #27744, #27745

Author concentration of the weak-verification set: 38 PRs from 16 authors; PRs per author sorted: [11, 7, 4, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1]. Share of all 648 non-committer PRs: 6%; share of maintainer comments on non-committer PRs: 11%; share of maintainer characters: 13%.
All PRs in window by those 16 authors: 113 ({'MERGED': 53, 'CLOSED': 37, 'OPEN': 23}).

Top-10 non-committer PRs by maintainer characters written:

| PR | class | state | LOC | maintainer comments | maintainer chars | rounds | days | weak-verification set |
|---|---|---|---|---|---|---|---|---|
| #27727 | first-time | OPEN | 1565 | 51 | 57824 | 9 | 6 | yes |
| #26289 | regular | MERGED | 658 | 33 | 47820 | 3 | 33 |  |
| #27647 | first-time | OPEN | 472 | 31 | 42779 | 6 | 13 |  |
| #25967 | regular | OPEN | 625 | 39 | 40963 | 4 | 175 |  |
| #27698 | regular | OPEN | 1414 | 46 | 40524 | 2 | 8 |  |
| #27332 | regular | OPEN | 1434 | 36 | 35443 | 3 | 26 |  |
| #26336 | regular | OPEN | 735 | 24 | 34499 | 3 | 107 |  |
| #27671 | first-time | MERGED | 624 | 38 | 34239 | 3 | 4 |  |
| #27010 | regular | OPEN | 3213 | 24 | 30505 | 5 | 41 |  |
| #27744 | first-time | OPEN | 347 | 20 | 28456 | 2 | 5 | yes |

- The weak-verification set: 8.1 maintainer comments and 7,537 characters per PR against 4.1 and
  3,034; 3,642 maintainer characters per 100 changed lines against 972. In total 309 of 2,838
  maintainer comments on non-committer PRs (11%).
- The 17 policy-cited PRs: 172 maintainer comments and 169,078 characters for 4,802 changed lines
  in total, about 35 characters of review per changed line. Two of the 17 merged.
- The ten outside PRs that drew the most maintainer text are mostly not in the set (2 of 10): the
  heavy reviews go to large, hard changes by regular contributors (#26289: 33 comments, 47,820
  characters, 658 lines, merged; #25967, #27698, #27332 open).
- First-time contributors as a class are not costlier per PR than regulars in comments (median 2
  in both), only in text per changed line (their PRs are smaller) and in outcome (55% merged vs 79%).

Where committer review text goes, by month:

| month | committer comments | chars (k) | on non-committer PRs | chars on non-committer PRs (k) | share of chars on non-committer PRs | share of chars on weak-verification set | chars on merlimat/lhotari PRs (k) | chars on other committers' PRs (k) | comments with structured/tool-assisted markers | share of chars written by merlimat+lhotari |
|---|---|---|---|---|---|---|---|---|---|---|
| 2025-12 | 148 | 53 | 83 | 24 | 45% | 0% | 3 | 26 | 0% | 76% |
| 2026-01 | 149 | 51 | 55 | 22 | 44% | 2% | 10 | 19 | 0% | 49% |
| 2026-02 | 166 | 35 | 100 | 22 | 62% | 1% | 2 | 12 | 0% | 83% |
| 2026-03 | 264 | 91 | 86 | 27 | 30% | 0% | 39 | 25 | 0% | 66% |
| 2026-04 | 241 | 81 | 72 | 17 | 21% | 0% | 23 | 41 | 0% | 71% |
| 2026-05 | 198 | 113 | 83 | 28 | 24% | 0% | 44 | 42 | 8% | 88% |
| 2026-06 | 282 | 142 | 146 | 71 | 50% | 3% | 25 | 46 | 5% | 77% |
| 2026-07 | 156 | 108 | 79 | 60 | 56% | 2% | 8 | 40 | 7% | 70% |
| 2026-08 | 377 | 666 | 127 | 166 | 25% | 1% | 228 | 270 | 16% | 63% |
| 2026-09 | 492 | 545 | 196 | 194 | 36% | 1% | 119 | 232 | 22% | 85% |
| 2026-10 | 1686 | 1049 | 756 | 457 | 44% | 5% | 260 | 331 | 17% | 52% |
| 2026-11 | 2118 | 1952 | 1317 | 1206 | 62% | 11% | 153 | 593 | 29% | 67% |

(October includes the closing comments of the backlog triage, see §5.)

### 3.4 Vignettes

Authors are described by category only.

1. **Declared autonomous PR: #26107.** Title and body announce a PR "automatically generated by"
   an agent swarm, 20 added lines across three unrelated files. Closed the same day with one
   comment pointing to AGENTS.md. Cost: one comment.
2. **"Could not run locally" series: #25656, #25876, #25877, #25893, #25901, #25907, #25994,
   #26071, #26078, #26449.** One contributor, May–September 2026, small single-purpose fixes with a
   test each; every description lists the Gradle command and adds that it could not be run because
   no Java runtime is installed. Four were approved and merged after CI passed. On #25893 a
   maintainer approved, then noticed the sentence and asked whether the author had personally
   reviewed the PR, quoting AGENTS.md; that PR was closed because the class turned out to be unused,
   and the maintainer removed the class instead (#25934). Five others were closed by the author
   with an identical "closing this stale PR because it is older than 15 days" note, without a
   maintainer decision. Cost per PR: 0–5 comments. This is the clearest policy violation in the
   data and also the cheapest for reviewers.
3. **Agent replying to review: #26729.** A first-time contributor's fix for timed-out topic loads,
   +335/−11. The first review found that the new test still passed with the fix reverted and that
   an existing test now failed. Five rounds followed in 18 days with three committers and 31
   maintainer comments; each round fixed the listed points and introduced new defects (reentrant
   map mutation, unbounded recursion, a test asserting the pre-PR behaviour). The PR body read
   `@/tmp/pr_body.md` and several thread replies read `@/tmp/reply_thread2.txt`. A maintainer
   quoted the ASF guidance, closed the PR when there was no personal answer, and merged a fix by
   reviving an older maintainer PR (#20540, +182/−3) six days later. The same author opened 19 PRs
   in the window (6 merged, 7 closed, 6 open), four of them duplicating work in progress by others
   (#26918, #26934, #26942, #26977).
4. **Four PRs in two days against someone else's planned follow-ups: #27727, #27743, #27744,
   #27745.** A first-time contributor, late November 2026. Three descriptions say the tests could
   not be run locally and ask to "let CI be the judge". On #27745 the test sources did not compile
   (wrong import package, a method that does not exist on the interface, an undeclared checked
   exception); on #27743 the new test failed with the fix too; on #27727 removing a constructor
   broke compilation of two other modules. The issues behind #27744/#27745 had been filed by another
   contributor as their own follow-ups. Cost in six days: 91 maintainer comments and 116,334
   characters from three committers for 2,279 changed lines; none merged yet. The author did
   respond to each round and the later revisions fixed the listed points.
5. **Closed on profile, fixed later by someone else: #26426, #26428.** Two small fixes (+29 and
   +12/−4) from a first-time contributor, closed within a day with the AGENTS.md pointer and the
   remark that the author's GitHub history did not suggest they could keep up. No defect in either
   diff was stated. The issue behind #26428 was fixed eleven weeks later by a different first-time
   contributor (#27509, +69/−4 including a test, merged after one checkstyle round). No merged PR
   references the issue behind #26426 (#26425).
6. **Non-existent type in a requested test: #26919.** The reviewer asked for a regression test;
   the added test referenced a Netty class in a package where it does not exist, so the client
   tests did not compile, and it leaked a buffer. Both were fixed in the next push and the PR
   merged the next day: two rounds, 68 changed lines. "Relies on maintainer feedback" applies, at
   low cost.
7. **Counter-example, the slow side was the maintainers: #25939.** An occasional contributor, four
   rounds over three months. One round was a compile break after applying a reviewer's rename
   suggestion in the GitHub UI; the author then posted the exact commands run. A five-week gap was
   the reviewer's, who said so. The final review found a neighbouring test method that had never
   run for lack of `@Test`. Merged.
8. **Counter-example, real user bug: #26658.** A chunked-message leak found in production use,
   28 commits (most of them merges of master), four rounds, one checkstyle failure at the end with
   a pointer to `quickCheck`. Two committers independently reproduced a race in the first version.
   Merged.
9. **Rescue instead of replace: #26105, #26190, #26318, #26396.** PRs by regular and occasional
   contributors that had waited two to four months. In the October triage a committer merged
   master into the branch, pushed commits answering the open review points and merged three of
   them; the fourth was closed because a parallel PR by another contributor (#26305, also finished
   with committer commits) covered it.
10. **Duplicate work: #25893/#25931, #26918/#26816, #26942/#26396, #27362, #27794.** 16 closed PRs
    duplicated another contributor's open PR or an issue whose reporter had ticked "I'm willing to
    submit a PR". CONTRIBUTING.md now asks reviewers to check for this first; the median such PR
    was closed after 2 days.

### 3.5 Author replies that look machine-written, and mechanical follow-ups

Not quantified. Reply openers such as "Good catch, you're exactly right" and "Fixed in
<sha>" followed by a restatement of the comment are frequent in the threads read, on PRs that went
well (#26672, #27664, #26246) and on PRs that went badly (#26729), and maintainers' own review
comments have the same machine regularity. Style does not discriminate. What did discriminate in
the threads read: the same defect class reappearing in each new revision; one summary comment
instead of per-thread replies; no answer to a direct question.

## 4. Bursts

| max PRs in 7 days | committer authors | non-committer authors |
|---|---|---|
| 1 | 7 | 90 |
| 2-4 | 12 | 31 |
| 5-9 | 6 | 6 |
| 10-19 | 0 | 5 |
| 20-29 | 2 | 0 |
| ≥30 | 2 | 0 |

| group | PRs | merged | closed | open | med LOC | med h→merge | merged with 0 substantive human comments | mean subst. comments (merged) | merged with exactly 1 approver | merged PRs later referenced by a [fix] PR as follow-up/cause | …of which explicitly as regression/introduced-by | named in a Revert commit subject | in weak-verification set |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| merlimat: in burst (≥10/7d) | 540 | 95% | 4% | 1% | 97 | 10.2 | 61% | 1.18 | 85% | 28 (5%) | 2 (0%) | 0 | 0 |
| merlimat: outside burst | 40 | 95% | 2% | 2% | 286 | 18.3 | 61% | 2.74 | 82% | 2 (5%) | 0 (0%) | 0 | 0 |
| lhotari: in burst (≥10/7d) | 490 | 98% | 2% | 1% | 90 | 4.8 | 79% | 0.62 | 68% | 18 (4%) | 3 (1%) | 0 | 0 |
| lhotari: outside burst | 43 | 98% | 0% | 2% | 63 | 9.7 | 71% | 0.60 | 52% | 0 (0%) | 0 (0%) | 0 | 0 |
| other committers: in burst (2 authors) | 105 | 89% | 0% | 11% | 279 | 60.1 | 19% | 3.11 | 71% | 1 (1%) | 0 (0%) | 0 | 0 |
| other committers: outside burst | 329 | 74% | 18% | 8% | 116 | 52.0 | 35% | 4.12 | 55% | 12 (5%) | 3 (1%) | 2 | 0 |
| non-committers: in burst ≥10/7d (5 authors) | 155 | 78% | 9% | 13% | 154 | 63.0 | 23% | 3.63 | 36% | 1 (1%) | 0 (0%) | 0 | 6 |
| non-committers: outside ≥10 burst | 499 | 68% | 21% | 11% | 99 | 87.9 | 28% | 3.90 | 56% | 18 (5%) | 0 (0%) | 0 | 32 |
| non-committers: in burst ≥5/7d (11 authors) | 281 | 74% | 12% | 14% | 137 | 64.8 | 26% | 3.74 | 42% | 9 (4%) | 0 (0%) | 0 | 16 |
| non-committers: outside ≥5 burst | 373 | 67% | 23% | 10% | 99 | 85.8 | 28% | 3.90 | 58% | 10 (4%) | 0 (0%) | 0 | 22 |
| …of which first-time/occasional at PR time (7 authors) | 50 | 50% | 28% | 22% | 68 | 90.1 | 40% | 2.96 | 52% | 1 (4%) | 0 (0%) | 0 | 13 |

Per burst author (non-committers with ≥5 PRs in 7 days), anonymized, sorted by max burst size:

| author | class at first PR | PRs in window | max in 7 days | merged | closed | open | in weak-verification set | explicit AI attribution | first PR ever in apache/pulsar within window |
|---|---|---|---|---|---|---|---|---|---|
| NC-1 | occasional | 48 | 18 | 39 | 1 | 8 | 0 | 0% | no |
| NC-2 | first-time | 131 | 17 | 100 | 19 | 12 | 0 | 68% | yes |
| NC-3 | regular | 69 | 14 | 62 | 3 | 4 | 0 | 49% | no |
| NC-4 | first-time | 19 | 13 | 6 | 7 | 6 | 7 | 21% | yes |
| NC-5 | first-time | 15 | 12 | 13 | 0 | 2 | 0 | 93% | yes |
| NC-6 | first-time | 19 | 7 | 18 | 1 | 0 | 0 | 0% | yes |
| NC-7 | regular | 18 | 7 | 17 | 0 | 1 | 0 | 33% | no |
| NC-8 | first-time | 7 | 7 | 0 | 1 | 6 | 4 | 0% | yes |
| NC-9 | occasional | 8 | 5 | 5 | 3 | 0 | 0 | 0% | no |
| NC-10 | first-time | 17 | 5 | 5 | 11 | 1 | 11 | 18% | yes |
| NC-11 | first-time | 5 | 5 | 0 | 2 | 3 | 0 | 0% | yes |

Top-2 committers: weekly PR creation (ISO weeks with ≥10 PRs):

- merlimat: 580 PRs; weeks with ≥10 PRs: 19; ≥30: 5; max week 90; max rolling 7 days 112; max in one calendar day 30
- lhotari: 533 PRs; weeks with ≥10 PRs: 20; ≥30: 4; max week 57; max rolling 7 days 71; max in one calendar day 28

- Two revert commits landed on master in the window; both reverted PRs by other committers
  (#25238, #25194). No PR from a burst was reverted.
- "Later referenced by a `[fix]` PR" is a regex over merged `[fix]` PR bodies ("introduced by",
  "regression from", "follow-up to", "since", "after" + PR number). It is a rough, symmetric
  indicator: 4–5% for the two top committers, for other committers outside bursts and for
  non-committers. The fix-chain slice of the report should be preferred for this question.
- Burst PRs by the two top committers get the same (low) review as their non-burst PRs.
- NC-4, NC-8 and NC-10 in the per-author table are the three authors behind 22 of the 38
  weak-verification PRs. NC-1, NC-2, NC-3, NC-5, NC-6 and NC-7 are high-volume contributors with
  merge rates of 76–95% and no PR in the set; NC-2 and NC-5 attribute a tool on 68% and 93% of
  their PRs.

## 5. Outcomes and backlog

| created | PRs | merged | merged ≤7d | merged ≤30d | closed unmerged | still open | ever labelled stale | med days to merge | med h to first human response | no human response at all |
|---|---|---|---|---|---|---|---|---|---|---|
| 2025-12 | 28 | 71% | 43% | 61% | 29% | 0% | 0% | 3.8 | 12.1 | 7% |
| 2026-01 | 16 | 75% | 31% | 50% | 25% | 0% | 0% | 9.2 | 27.0 | 6% |
| 2026-02 | 27 | 63% | 56% | 56% | 37% | 0% | 0% | 2.0 | 8.0 | 0% |
| 2026-03 | 18 | 44% | 39% | 44% | 50% | 6% | 0% | 2.9 | 6.2 | 11% |
| 2026-04 | 24 | 75% | 58% | 75% | 25% | 0% | 0% | 2.0 | 6.3 | 4% |
| 2026-05 | 51 | 82% | 59% | 71% | 16% | 2% | 0% | 1.7 | 10.6 | 6% |
| 2026-06 | 57 | 67% | 42% | 51% | 30% | 4% | 0% | 3.0 | 18.8 | 12% |
| 2026-07 | 43 | 65% | 33% | 51% | 30% | 5% | 0% | 6.4 | 21.9 | 19% |
| 2026-08 | 31 | 48% | 23% | 29% | 42% | 10% | 0% | 15.9 | 42.2 | 6% |
| 2026-09 | 68 | 79% | 51% | 69% | 9% | 12% | 0% | 2.6 | 37.2 | 4% |
| 2026-10 | 112 | 79% | 57% | 75% | 11% | 11% | 0% | 2.7 | 9.5 | 4% |
| 2026-11 | 179 | 66% | 46% | 66% | 7% | 27% | 0% | 3.4 | 5.2 | 11% |
| all | 654 | 70% | 47% | 63% | 18% | 12% | 0% | 3.4 | 8.9 | 8% |

Same for committer-authored PRs excluding merlimat/lhotari:

| created | PRs | merged | merged ≤7d | closed unmerged | still open | med days to merge |
|---|---|---|---|---|---|---|
| 2025-12 | 18 | 72% | 44% | 28% | 0% | 0.9 |
| 2026-01 | 22 | 91% | 59% | 9% | 0% | 0.9 |
| 2026-02 | 24 | 92% | 71% | 8% | 0% | 1.7 |
| 2026-03 | 21 | 67% | 29% | 33% | 0% | 17.7 |
| 2026-04 | 32 | 78% | 53% | 19% | 3% | 1.7 |
| 2026-05 | 20 | 60% | 45% | 25% | 15% | 2.6 |
| 2026-06 | 36 | 75% | 42% | 25% | 0% | 2.7 |
| 2026-07 | 37 | 84% | 62% | 14% | 3% | 2.3 |
| 2026-08 | 31 | 77% | 48% | 19% | 3% | 6.2 |
| 2026-09 | 42 | 76% | 45% | 7% | 17% | 1.9 |
| 2026-10 | 102 | 81% | 70% | 6% | 13% | 1.4 |
| 2026-11 | 49 | 69% | 43% | 8% | 22% | 3.0 |
| all | 434 | 78% | 54% | 14% | 9% | 2.2 |

- Merge rate of outside PRs: 70% overall, 63% within 30 days, no downward trend (79% for the
  September and October cohorts; November is right-censored with 27% still open).
- Closed without merge: 18% overall; cohorts from before the October triage show 16–50% because the
  triage closed what was left of them.
- The `Stale` / `lifecycle/stale` labels are not applied to any PR created in the window; there is
  no stale automation to measure.
- Median time to the first human response: 8.9 hours; 8% of outside PRs never got one (most of
  those were closed by their author within a day).

Why the 119 were closed:

| reason | PRs | closed by committer | closed by author | median days open | total maintainer comments | PR numbers |
|---|---|---|---|---|---|---|
| superseded by a committer's own PR / direct push | 17 | 12 | 5 | 22 | 99 | #25049, #25072, #25237, #25295, #25349, #25709, #25795, #25893, #26147, #26148, #26209, #26210, #26260, #26341, #26729, #26899, #26977 |
| duplicate of / superseded by another contributor's PR | 16 | 11 | 5 | 2 | 49 | #25076, #25120, #25582, #25931, #26286, #26292, #26318, #26417, #26796, #26914, #26918, #26934, #26942, #26951, #27362, #27794 |
| closed with AI-policy / human-in-the-loop pointer (primary reason) | 3 | 3 | 0 | 1 | 3 | #26107, #26426, #26428 |
| backlog triage Oct 2026: obsolete, unmaintained branch, PIP not voted, no reviewer, analysis showed not a bug | 26 | 26 | 0 | 223 | 89 | #25035, #25042, #25144, #25156, #25158, #25205, #25210, #25236, #25239, #25242, #25248, #25263, #25283, #25299, #25309, #25501, #25549, #25550, #25722, #25911, #26024, #26041, #26102, #26124, #26263, #26731 |
| withdrawn / rejected after review feedback | 12 | 2 | 10 | 4 | 22 | #25310, #25576, #25834, #25874, #26056, #26094, #26259, #26262, #26402, #26662, #27335, #27607 |
| author housekeeping: replaced by own new PR, split, wrong repo/branch, test PR | 19 | 3 | 16 | 0 | 9 | #25090, #25115, #25176, #25222, #25268, #25292, #25297, #25368, #25452, #26028, #26029, #26211, #26215, #26254, #26702, #26703, #27626, #27675, #27765 |
| author auto-closed as 'stale after 15 days' (no maintainer decision) | 6 | 0 | 6 | 17 | 4 | #25876, #25877, #25994, #26035, #26071, #26078 |
| closed by author, no stated reason | 20 | 0 | 20 | 0 | 0 | #25935, #26095, #26104, #26175, #26202, #26238, #26239, #26252, #26261, #26710, #26970, #26974, #27263, #27281, #27370, #27371, #27463, #27685, #27784, #27785 |

Unlabeled closed by committer (should be 0): []

Backlog:

| date | open PRs | by non-committers | by committers | open >90 days | open >365 days | median age (days) |
|---|---|---|---|---|---|---|
| 2025-11-30 | 405 | 189 | 216 | 355 | 293 | 674 |
| 2025-12-31 | 423 | 201 | 222 | 369 | 300 | 673 |
| 2026-01-31 | 421 | 204 | 217 | 377 | 311 | 708 |
| 2026-02-28 | 430 | 212 | 218 | 389 | 319 | 722 |
| 2026-03-31 | 435 | 217 | 218 | 392 | 316 | 739 |
| 2026-04-30 | 441 | 219 | 222 | 394 | 316 | 762 |
| 2026-05-31 | 450 | 227 | 223 | 395 | 318 | 768 |
| 2026-06-30 | 467 | 240 | 227 | 403 | 322 | 781 |
| 2026-07-31 | 472 | 242 | 229 | 410 | 326 | 804 |
| 2026-08-31 | 487 | 254 | 233 | 420 | 330 | 805 |
| 2026-09-30 | 506 | 262 | 244 | 426 | 340 | 766 |
| 2026-10-13 | 517 | 270 | 247 | 428 | 338 | 759 |
| 2026-10-23 | 103 | 47 | 56 | 33 | 15 | 31 |
| 2026-10-31 | 149 | 55 | 94 | 23 | 8 | 7 |
| 2026-11-30 | 132 | 81 | 50 | 23 | 7 | 31 |

Open PRs at 2026-11-30: 132. Age distribution:

| age | all | non-committer | committer | draft | with ≥1 human review | changes requested and no later approval |
|---|---|---|---|---|---|---|
| <7 d | 38 | 31 | 6 | 1 | 28 | 6 |
| 7-30 d | 28 | 18 | 10 | 4 | 26 | 11 |
| 30-90 d | 43 | 19 | 24 | 6 | 40 | 14 |
| 90-180 d | 10 | 7 | 3 | 2 | 6 | 1 |
| 180-365 d | 6 | 2 | 4 | 0 | 5 | 3 |
| >365 d | 7 | 4 | 3 | 1 | 7 | 1 |

PRs closed without merge per month (any author, any age) and who closed them:

| month | closed unmerged | by author | by merlimat | by lhotari | by other committer | by bot/other | median age at close (days) |
|---|---|---|---|---|---|---|---|
| 2025-12 | 4 | 2 | 0 | 2 | 0 | 0 | 8 |
| 2026-01 | 6 | 5 | 0 | 1 | 0 | 0 | 10 |
| 2026-02 | 2 | 0 | 0 | 2 | 0 | 0 | 347 |
| 2026-03 | 18 | 14 | 0 | 3 | 1 | 0 | 1 |
| 2026-04 | 20 | 19 | 0 | 1 | 0 | 0 | 0 |
| 2026-05 | 18 | 11 | 1 | 6 | 0 | 0 | 129 |
| 2026-06 | 26 | 23 | 0 | 3 | 0 | 0 | 3 |
| 2026-07 | 19 | 13 | 0 | 6 | 0 | 0 | 4 |
| 2026-08 | 15 | 10 | 0 | 5 | 0 | 0 | 3 |
| 2026-09 | 17 | 14 | 0 | 3 | 0 | 0 | 32 |
| 2026-10 | 368 | 28 | 331 | 8 | 1 | 0 | 905 |
| 2026-11 | 44 | 20 | 0 | 9 | 15 | 0 | 0 |

The backlog grew by about 10 PRs a month for eleven months, half of it outside PRs, and 428 of the
517 open PRs on 2026-10-13 were older than 90 days. The triage of 2026-10-14..22 closed 331 PRs
with an individual closing comment each (the comments link a dev@ thread), merged some after
pushing fixes, and left 103. On 2026-11-30 there are 132 open PRs, 109 of them younger than 90
days, 81 by non-committers; 112 have at least one human review, and 36 have changes requested with
no approval since.

## 6. Recurring review comments

Corpus and method: all substantive comments by humans other than the PR author dated in the window
(6,593 comments on 1,494 PRs, older PRs that were commented on in the window included), matched
against 31 keyword clusters. A comment can match several.
The counts are **topic-mention frequencies**, an upper bound on "reviewer corrects the author":
precision was judged by reading a handful of random matches per cluster and is given in the table.
Example PRs are those with the most matching comments.

Corpus: 6593 substantive reviewer comments (humans other than the PR author, 2025-11-30..2026-11-30) on 1494 PRs; 3200 on 657 non-committer PRs, 3393 on 837 committer PRs. A comment can fall in several clusters.

| # | cluster | comments | share of comments | PRs | PRs (non-committer author) | share of reviewed non-committer PRs | PRs (committer author) | share of reviewed committer PRs | example PRs (most matching comments; non-committer / committer) | regex precision (judged from sampled matches) | could a deterministic check catch it? |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | naming / readability / javadoc / stale comments / typos | 592 | 9.0% | 300 | 145 | 22% | 155 | 19% | #25967, #26128, #24809 / #26271, #26127 | low-medium (matches any 'nit', 'javadoc', 'rename') | Partly: spell-check of comments/identifiers (typos); stale comments and naming need a reader |
| 2 | race / thread-safety / atomicity / ordering | 612 | 9.3% | 277 | 121 | 18% | 156 | 19% | #26289, #27698, #26729 / #25990, #27673 | medium (topic is discussed, not always a correction) | Mostly no. Partly: `@GuardedBy` checking, jcstress/lincheck-style tests for a few core classes |
| 3 | PR hygiene (description/template/title, Fixes #, scope, unrelated changes, split PR) | 398 | 6.0% | 262 | 151 | 23% | 111 | 13% | #26336, #27010, #26704 / #26420, #27174 | medium | Yes for the mechanical part: PR-body check (non-empty Motivation/Modifications, `Fixes #`), bot that flags files outside the title's scope |
| 4 | missing / insufficient test | 326 | 4.9% | 232 | 126 | 19% | 106 | 13% | #27686, #27727, #27413 / #27346, #27245 | medium-high | Partly: CI rule for `[fix]` PRs with `src/main` changes and no `src/test` changes; patch-coverage gate (Codecov already comments) |
| 5 | performance: hot path, allocation, benchmarks (JMH), Recycler | 431 | 6.5% | 228 | 97 | 15% | 131 | 16% | #26932, #26547, #27022 / #26163, #27673 | low-medium (topic) | Partly: ban list for hot-path packages (`String.format`, `Enum.values()`, new `Recycler`); evidence (JMH) cannot be checked mechanically |
| 6 | metrics / OpenTelemetry (names, labels, cardinality, registration) | 431 | 6.5% | 213 | 99 | 15% | 114 | 14% | #27729, #25010, #27350 / #25990, #26983 | low (topic) | Partly: tests for metric naming/duplicate registration; cardinality needs review |
| 7 | unnecessary / redundant / dead code; simpler alternative exists | 244 | 3.7% | 179 | 73 | 11% | 106 | 13% | #26311, #25967, #25101 / #25274, #27652 | medium | Partly: unused-code checks (Error Prone `UnusedVariable`/`UnusedMethod`); 'a simpler helper exists' needs a reader |
| 8 | backward compatibility / public API / plugin SPI / wire & metadata formats | 326 | 4.9% | 165 | 73 | 11% | 92 | 11% | #25967, #24809, #27010 / #27033, #19566 | medium | Yes, largely: binary/source API diff on public API + SPI modules; ArchUnit rule against third-party types in public signatures |
| 9 | ByteBuf / ref-counted buffer release & leaks | 290 | 4.4% | 157 | 63 | 10% | 94 | 11% | #27592, #27735, #27643 / #26492, #26433 | medium (also matches 'now released' confirmations) | Runtime only: pooled-allocator leak detection in tests (documented in CONTRIBUTING.md); no reliable static check |
| 10 | test infrastructure choice (heavy mocking/spies; MockedPulsarServiceBaseTest/SharedPulsar; unique topics) | 224 | 3.4% | 144 | 68 | 10% | 76 | 9% | #27727, #27592, #25349 / #27202, #26903 | medium | Partly: rule that new test classes extend `SharedPulsarBaseTest`, regexp ban on hard-coded topic/namespace names in such classes |
| 11 | future composition (thenCompose vs thenApply, nested futures, FutureUtil helpers, executor hop) | 270 | 4.1% | 141 | 53 | 8% | 88 | 11% | #26967, #26729, #26607 / #26335, #27666 | medium | Partly: type-based check for `thenApply` lambdas returning a `CompletableFuture` (nested future), `FutureReturnValueIgnored` |
| 12 | needs a PIP / dev@ discussion first | 137 | 2.1% | 131 | 76 | 12% | 55 | 7% | #27730, #25299, #25967 / #25286, #25873 | medium-high | Partly: API-diff job (japicmp/revapi on client/admin API and plugin SPI modules, `conf/*.conf` defaults) that requires a `PIP:` link when it fires |
| 13 | error handling: swallowed/ignored exceptions, wrong exception type, missing failure path | 204 | 3.1% | 131 | 62 | 9% | 69 | 8% | #25386, #26607, #27735 / #26433, #26108 | medium | Partly: empty-catch / catch-and-ignore checks; 'wrong exception type' needs review |
| 14 | test does not pin the fix (passes without it / never reaches the path) | 168 | 2.5% | 121 | 61 | 9% | 60 | 7% | #27727, #27679, #27725 / #27673, #26420 | high | Yes, plausible as a CI job for `[fix]` PRs: run the PR's new/changed tests against the base revision's main sources and require a failure. Reviewers currently do this by hand |
| 15 | null handling / NPE / Optional | 163 | 2.5% | 119 | 60 | 9% | 59 | 7% | #25939, #25289, #27697 / #25873, #26725 | medium | Partly: NullAway/JSpecify on selected modules (high adoption cost) |
| 16 | duplicate / overlapping work (existing PR or already fixed) | 149 | 2.3% | 118 | 53 | 8% | 65 | 8% | #26918, #27369, #25931 / #27673, #26328 | medium-high | Partly: bot at PR open listing other open/merged PRs that reference the same issue, the issue assignee and the 'willing to submit a PR' box |
| 17 | locking (holding locks during callbacks/IO, lock ordering) | 248 | 3.8% | 112 | 57 | 9% | 55 | 7% | #27671, #26084, #27698 / #26335, #27673 | medium | Mostly no. Partly `@GuardedBy`; 'callback invoked under lock' needs review |
| 18 | logging (level, slog / structured attributes, noisy logs, stack traces) | 147 | 2.2% | 104 | 48 | 7% | 56 | 7% | #25127, #26704, #27660 / #25536, #22749 | medium | Yes for the mechanical part: ban new `org.slf4j` / `System.out` usage, flag string concatenation in log calls; the right level needs review |
| 19 | synchronous throw from a CompletableFuture-returning method / failed future | 165 | 2.5% | 101 | 45 | 7% | 56 | 7% | #25289, #27679, #27734 / #26296, #27666 | medium (also matches 'future never completes') | Yes, plausible: static check for a top-level `throw` / `checkArgument` / `requireNonNull` in a method whose return type is `CompletableFuture` (heuristic, with a baseline) |
| 20 | dependencies / LICENSE & NOTICE / shading | 170 | 2.6% | 97 | 40 | 6% | 57 | 7% | #27360, #25252, #27648 / #25398, #26155 | low-medium (matches 'dependency' in any sense) | Yes, exists: `checkBinaryLicense`; could add a dependency-diff comment bot |
| 21 | configuration (defaults, broker.conf, naming, docs for new options) | 148 | 2.2% | 93 | 47 | 7% | 46 | 5% | #27730, #26807, #25120 / #19566, #27760 | medium | Partly: unit test that every `ServiceConfiguration` field is in `conf/broker.conf` with the same default |
| 22 | resource lifecycle: close/shutdown executors, clients, readers; thread leaks | 95 | 1.4% | 82 | 42 | 6% | 40 | 5% | #27744, #25240, #27662 / #26326, #27666 | medium | Partly: `@MustBeClosed`-style checks; thread-leak detection exists but is documented as unreliable |
| 23 | checkstyle / imports / license header / formatting / FQCN | 130 | 2.0% | 82 | 48 | 7% | 34 | 4% | #27698, #26807, #27592 / #25914, #26400 | high | Yes, exists (checkstyle, spotless, rat) — the comments are about not running it before pushing; fully-qualified names could be added as a check (Error Prone `UnnecessarilyFullyQualified` or a checkstyle regexp) |
| 24 | blocking on event-loop / async threads (join/get/sleep, sync IO) | 118 | 1.8% | 72 | 31 | 5% | 41 | 5% | #27332, #27727, #27679 / #26271, #27087 | medium (also matches 'deadlock' in general) | Partly: BlockHound in tests (runtime, only for exercised paths); a static ban on `join()`/`get()` is noisy |
| 25 | asked to validate before pushing (Personal CI, run tests/quickCheck locally) | 98 | 1.5% | 66 | 48 | 7% | 18 | 2% | #27727, #26729, #27698 / #26268, #26296 | medium (also matches reviewers reporting their own validation run) | Process: require a green fork/Personal-CI run or `quickCheck` evidence before review is requested; a bot can post the instructions on first-time PRs |
| 26 | branch workflow (merge master, resolve conflicts, don't rebase/force-push, rerun flaky CI) | 74 | 1.1% | 63 | 41 | 6% | 22 | 3% | #25817, #25349, #26197 / #25367, #23180 | high | Partly: bot that reacts to a force-push after the first review and to merge conflicts |
| 27 | exception wrapping/unwrapping (CompletionException, getCause, FutureUtil.unwrap) | 112 | 1.7% | 60 | 32 | 5% | 28 | 3% | #27648, #27679, #27649 / #26804, #26296 | medium | Yes, plausible: static check for `instanceof`/`getCause()` on the throwable inside `exceptionally`/`handle`/`whenComplete` without `FutureUtil.unwrapCompletionException` |
| 28 | Thread.sleep / timing in tests -> Awaitility, latches | 74 | 1.1% | 53 | 26 | 4% | 27 | 3% | #25101, #27637, #26729 / #26276, #26512 | high | Yes: regexp/Error Prone ban on `Thread.sleep` in `src/test` with a baseline for existing uses |
| 29 | reflection into private state in tests (-> @VisibleForTesting) | 60 | 0.9% | 45 | 30 | 5% | 15 | 2% | #27700, #26513, #27129 / #26455, #26725 | high | Yes: ban `WhiteboxImpl`, `setAccessible`, `FieldUtils.readField/writeField` in `src/test` with a baseline |
| 30 | assertion style (AssertJ over TestNG asserts, assertion messages) | 47 | 0.7% | 33 | 18 | 3% | 15 | 2% | #25101, #26807, #26022 / #26276, #26804 | high | Yes: ban new `org.testng.Assert` imports in new test files (baseline) or an automated rewrite recipe |
| 31 | AI use / human verification (AGENTS.md, generative-tooling policy, 'did you run this') | 44 | 0.7% | 33 | 27 | 4% | 6 | 1% | #26729, #25928, #27744 / #25871, #26268 | high | Partly: PR-template checkbox 'tests run locally: <command>' and a bot that flags PR bodies saying the tests were not run; truthfulness cannot be checked |

What the list says for the "turn review comments into checks" recommendation:

- **Already checked by the build, still costing review comments:** checkstyle, import order, license
  headers (82 PRs), LICENSE/NOTICE. The comments are about the check not having been run before the
  push. The fix is ordering (fast source-only job first, bot comment with the failing lines), not a
  new rule. Related: 66 PRs where the reviewer asks for a local or fork-CI run first, 48 of them
  outside PRs.
- **Mechanical and not yet checked** (high-precision clusters with a plausible rule): `Thread.sleep`
  in tests (53 PRs), reflection into private state in tests (45), TestNG asserts vs AssertJ (33),
  fully qualified class names, synchronous throw from a future-returning method (101, with noise),
  `getCause()`/`instanceof` on a wrapped exception (60), `thenApply` returning a future, slf4j in
  new code. Each needs a baseline for existing code.
- **Checkable by a job rather than a lint:** "the new test passes without the fix" (121 PRs; on
  committers' PRs as often as on outside ones) can be automated for `[fix]` PRs by running the
  changed tests against the base revision's main sources. "Missing test" (232 PRs) can be
  approximated by "main changed, no test changed" plus patch coverage. Public API / SPI changes
  (165 PRs) by an API-diff job that asks for a PIP link.
- **Process bots:** duplicate/overlapping work (118 PRs), PR description and scope (262), force-push
  and merge-conflict reminders (63).
- **Not automatable:** races, atomicity and ordering (277 PRs), locking (112), most resource-lifecycle
  and error-path findings. These are the largest correctness clusters and the reason human (or
  tool-assisted) review cannot be replaced by lint. A grep of the build files finds no ArchUnit,
  japicmp/revapi, BlockHound or NullAway configuration today; checkstyle has `IllegalImport` and
  `Regexp` modules that can carry bans. The guardrails slice of the report covers what exists.

## 7. Is it more efficient for a maintainer to fix it directly?

Evidence for:

- **Elapsed time.** In the 15 cases with an identifiable replacing PR, that PR took a median 31
  hours from creation to merge (14 PRs; the fifteenth is a 2023 PR revived in 2026), while the
  contributor PRs replaced had been open a median 22 days and had received 99 maintainer comments
  in total across the 17 cases.

| contributor PR | class | LOC | days open | maintainer comments on it | rounds | weak-verif. | committer PR | author | LOC | hours create→merge | substantive comments from others | approvers | later referenced by a [fix] PR |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| #25049 | regular | 204 | 312 | 1 | 0 |  | #25528 | other committer | 592 | 542 | 3 | 1 | #27453 |
| #25072 | regular | 1439 | 305 | 3 | 1 |  | #26282 | lhotari | 20646 | 130 | 6 | 2 | #26327 |
| #25237 | occasional | 5 | 250 | 4 | 1 |  | #26861 | lhotari | 140 | 12 | 0 | 1 | - |
| #25295 | first-time | 317 | 141 | 1 | 0 |  | #26025 | lhotari | 286 | 21 | 2 | 2 | - |
| #25349 | first-time | 122 | 68 | 14 | 2 |  | #25767 | other committer | 84 | 107 | 3 | 3 | - |
| #25709 | regular | 3 | 2 | 1 | 0 |  | #25717 | merlimat | 309 | 26 | 0 | 1 | - |
| #25795 | occasional | 385 | 133 | 4 | 0 |  | #26680 | merlimat | 453 | 94 | 4 | 1 | - |
| #25893 | occasional | 67 | 6 | 5 | 0 | yes | #25934 | lhotari | 151 | 2 | 0 | 1 | - |
| #26147 | regular | 38 | 62 | 2 | 0 |  | #26460 | lhotari | 964 | 11 | 0 | 2 | - |
| #26148 | regular | 232 | 102 | 8 | 1 |  | #26920 | merlimat | 710 | 11 | 4 | 1 | - |
| #26260 | regular | 124 | 22 | 3 | 0 |  | #26401 | other committer | 794 | 1497 | 15 | 1 | - |
| #26341 | regular | 43 | 22 | 6 | 0 |  | #26342 | lhotari | 478 | 36 | 2 | 1 | #26384 |
| #26729 | first-time | 346 | 18 | 31 | 5 | yes | #20540 | lhotari | 185 | 29581 (PR opened 2023, rewritten 2026-10) | 10 | 2 | - |
| #26899 | occasional | 23 | 12 | 7 | 2 |  | #27056 | lhotari | 86 | 2 | 0 | 1 | - |
| #26977 | regular | 218 | 2 | 7 | 0 | yes | #26380 | lhotari | 559 | 1750 | 2 | 3 | - |

Median hours create→merge of the superseding committer PRs (excl. #20540): 31; two further cases (#26209, #26210) were fixed by a direct push to the release branches.

- **The late close is the expensive path.** #26729: 31 maintainer comments and five rounds, then a
  maintainer fix of +182/−3. #25349: 14 maintainer comments over 68 days, then a committer PR of 84
  lines. The four-PR series of vignette 4 has used 91 maintainer comments in six days.
- **Rounds are the cost driver.** Outside PRs merged after two or more rounds needed 12.0
  maintainer comments on average and a median 11 days; the average merged outside PR without
  committer commits needed 3.6 comments and 3 days.

Non-committer PRs with ≥1 non-merge commit authored by a committer other than the PR author: 40 (34 merged, 3 closed, 3 open) = 7% of merged non-committer PRs. Note: GitHub 'suggestion' commits applied by the author are authored by the PR author, not counted here; co-authored suggestion commits may be.
PRs: #25040, #25098, #25117, #25140, #25189, #25252, #25386, #25504, #25766, #25840, #25869, #25949, #25955, #26005, #26058, #26087, #26105, #26179, #26190, #26211, #26253, #26267, #26305, #26318, #26396, #26422, #26458, #26490, #26542, #26574, #26607, #26643, #26674, #27062, #27324, #27547, #27627, #27746, #27783, #27785

| group (merged non-committer PRs) | n | med LOC | mean maintainer comments | mean rounds | med days to merge |
|---|---|---|---|---|---|
| with committer commits | 34 | 116 | 5.3 | 1.35 | 38.4 |
| without | 424 | 98 | 3.6 | 0.71 | 3.0 |
| without, rounds ≥2 | 68 | 421 | 12.0 | 2.60 | 11.0 |

Evidence against, or limiting it:

- **The typical outside PR is cheap and lands.** Median 2 maintainer comments, 70% merged, median
  3.4 days. 73% of the PRs without weak-verification evidence merged. A rule aimed at the 6% must
  not tax the 94%.
- **Speed of the maintainers' own PRs partly reflects lighter review, not lower cost.** The
  replacing PRs in the table had one approver in 9 of 15 cases and no substantive comment in 5;
  three were themselves later referenced by a `[fix]` PR. Across the year the two top committers'
  PRs merge with one approver 66–85% of the time. "Fix it directly" moves work from a reviewed
  path to a less reviewed one.
- **It loads the people who are already the bottleneck.** The two committers who close and replace
  most PRs authored 1,059 of 1,935 merged PRs (55%), merged 72% and include the top reviewer.
- **It did not always happen.** #26428 was closed on policy grounds and the bug stayed until another
  newcomer fixed it eleven weeks later; #26425 has no merged fix. In the October triage, on the
  other hand, several stalled contributor PRs were finished by pushing commits to the contributor's
  branch (34 merged outside PRs carry committer commits), which keeps the contributor's authorship
  and costs the maintainer one sitting.
- **Most superseding had nothing to do with AI.** 14 of the 17 superseded PRs are outside the
  weak-verification set: long-stalled PRs, overlapping maintainer work (PIP-478), release-branch
  fixes pushed directly.

Net: the data supports closing early when the evidence is in the PR itself (says it was not run,
does not compile, no personal response), because every review round on such a PR is expensive and
they rarely merge (26%). It does not show that replacing outside PRs in general is cheaper, and it
shows a capacity risk in routing more fixes through two people.

## Method notes

- **Enumeration.** `pullRequests(orderBy: CREATED_AT)` for everything created since 2025-11-01 and
  `pullRequests(orderBy: UPDATED_AT)` for everything updated since 2025-11-30, unioned with the
  pre-downloaded lists. GitHub search (`is:unmerged closed:…`) returned 211 closed PRs for the year
  where the connection listing has 562 since 2025-11-01; the search index is missing 278 old PRs
  closed in October 2026.
- **Detail fetch.** One GraphQL query per 12 PRs: up to 100 reviews, 80 review threads with 20
  comments each, 80 conversation comments, 100 commits, 60 timeline events. No PR exceeds the
  review, thread or comment limits; 13 PRs have more than 100 commits (round counts for those are
  floors).
- **Committer status** is today's team membership, applied to the whole year; someone who became a
  committer during the year is counted as one throughout.
- **First-time / occasional / regular** uses the number of the author's PRs merged in apache/pulsar
  before the PR's creation (GitHub search count before the window plus in-window merges).
- **Bots** (dependabot, Copilot review, codecov, github-actions) are excluded from human counts.
  Copilot reviewed 98 PRs; its comments are not counted as review.
- **Rounds** use commit dates, which rebases and force-pushes distort; merge-from-master commits
  are ignored.
- **Minutes to first approval** are measured from PR creation, including time spent as a draft.
- **Close reasons, weak-verification labels and supersede pairs** are manual, from reading the
  closing comments and thread digests; the PR lists are in `manual_labels.py` and
  `15_misc_checks.py` for re-checking.
- **Recurring-comment clusters** are regexes; see the precision column.

## Caveats

- Maintainer time is not observable. Comment counts and characters are output, and since August
  2026 a large part of that output is tool-assisted on the reviewer side.
- Verification is not observable either. The weak-verification set contains only PRs where the
  author or a reviewer wrote the evidence down; a PR that compiles, passes CI and was never run or
  read by its author is invisible here, for committers and non-committers alike. Detection also
  improved during the year (reviewers now routinely revert the fix and re-run the test), which
  inflates the recent months relative to the early ones.
- Explicit attribution measures disclosure. Its absence says nothing.
- The two top committers' PRs receive few comments, so comment-based defect signals are
  structurally rare on them. The low rates in §3.2 for their PRs are not evidence of higher quality.
- Zero substantive comments is not the same as no review: an approval after reading leaves no
  comment, and review may have happened elsewhere.
- November 2026 cohorts are right-censored (27% of outside PRs still open).
- The follow-up-fix and revert indicators are crude and are covered properly elsewhere in the report.
- Review-thread digests under `data/review/digests/` contain contributor logins and are working
  material, not for publication.

## Scripts and data

All under the session scratchpad. Scripts in `scripts/review/`, run as
`python3 -I <script> <scratchpad>` in this order:

| Script | Purpose |
|---|---|
| `01_list_prs.py`, `01b_list_updated.py` | enumerate PR numbers (created since 2025-11-01; updated since 2025-11-30) |
| `02_fetch_details.py` | batched GraphQL detail fetch with on-disk cache (`data/review/details/`) |
| `03_author_history.py` | per-author prior PR counts (first-time / occasional / regular) |
| `common.py` | loaders, bot list, "substantive comment" filter |
| `04_build_table.py` | one row per PR with review metrics → `data/review/prs.json` |
| `05_q1_review_depth.py`, `14_q1_top_reviewers.py` | §1, §2 tables |
| `06_signals.py` | attribution and reviewer-comment signal regexes → `data/review/signals.json` |
| `07_digest.py`, `08_digest_compact.py`, `09_close_reasons.py`, `10_snippets.py` | thread digests and match contexts for manual reading (`data/review/digests/`) |
| `manual_labels.py` | manually validated PR lists (weak-verification signals, close reasons) |
| `11_q2_q6_effort.py`, `15_misc_checks.py`, `16_committer_same_signals.py` | §3, §5 close reasons, §7 tables |
| `12_q3_q4_bursts_outcomes.py` | §4, §5 tables; `data/review/followups.json` |
| `13_q5_clusters.py` | §6 clusters; sampled matches in `data/review/digests/q5-samples.txt` |
| `17_assemble_report.py`, `report_template.txt` | builds this file from the template and `findings/review-tables/*.md` |

Other data: `data/review/committers-team.txt` (team membership), `data/review/author-history.json`,
`data/review/git-reverts.txt` (revert commits on master from `git log`),
`data/review/random-sample-nc-merged.json` (seeded control sample), `findings/review-tables/*.md`
(every generated table, including ones not reproduced above).
