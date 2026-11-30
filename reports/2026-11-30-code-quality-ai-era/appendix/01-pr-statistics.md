# Apache Pulsar merged-PR statistics, 2025-11-30 .. 2026-11-29, with prior-year comparison

Slice 01 of the "code quality in the AI era" report. Scope: every PR merged to `apache/pulsar` `master` in the
12 months to 2026-11-29 ("the window", 1,936 PRs) compared with the 12 months before ("the prior year", 725 PRs).
Everything below is computed by the scripts listed in section 9; every table is script output. Repository state:
`master` at `c790fbed64ce`.

The four claims under test (from the talk "All Code Is Slop (Except Mine)"):
(a) the codebase is the main input to coding agents, so workarounds get copied and each copy makes the next more likely;
(b) bug fixing degenerates into per-bug patching that adds complexity;
(c) quality only holds at high PR volume if recurring review corrections become deterministic checks;
(d) revert rate understates defects, because a bug fixed by a later PR is not counted.

## 1. Headline findings

Confidence: **high** = a direct count with no judgement involved; **medium** = depends on a classification I
validated but that has known error; **low** = small sample, strong confounders, or a proxy.

1. **Volume rose 2.7x year over year and 8x within the window; the last three months hold 57% of it.**
   1,936 merged PRs against 725; 44–50 a month in Dec 2025–Feb 2026, then 256 / 413 / 427 in Sep / Oct / Nov 2026
   (1,096 PRs). Churn rose 4.4x (824,446 changed lines against 187,369), and the median PR doubled in size
   (104 lines against 46; p90 796 against 362). *High.*

2. **Two committers authored 55% of the merged PRs and 71% of the churn, and merged 72% of all PRs.**
   `merlimat` 550 and `lhotari` 509 = 1,059 of 1,936 (54.7%); the same two logins had 28% the year before.
   Top-10 authors: 79% (67% before). Their share peaked at 81% in March 2026 and was 45–47% in Oct–Nov, when
   non-committer PRs rose to 31–33%. Their PRs merge in a median of 7.1 hours (5.2 h in Sep–Nov; 82% within 24 h),
   against 91 h for other committers and 97 h for non-committers. *High.*

3. **The share of `[fix]` PRs did not change: 59% in both years.** 1,151 of 1,936 against 426 of 725. Fixes that
   touch non-test main sources are 42% of all PRs (808) against 41% (299). The monthly fix share was 69% and 67%
   in Oct and Nov 2026, but it was 67–74% in several low-volume months too. More PRs, same mix. *High.*

4. **About one in five `[fix]` PRs repairs something an earlier merged PR introduced or left incomplete, and
   half of those repair a PR merged in the previous 30 days.** By manually labelling every reference from a fix PR to an
   earlier merged PR (662 references): 227 of 1,151 window fixes (19.7%, 95% CI 17.5–22.1%) against 65 of 426
   (15.3%, CI 12.2–19.0%) the year before (Fisher p = 0.05). 121 window fixes (10.5% of all fixes) repair a PR
   merged at most 30 days earlier, 137 (11.9%) at most 90 days, 179 (15.6%) at most a year; 33 repaired a PR merged
   the day before. This is a lower bound: it only counts fixes whose author named the earlier PR. *Medium.*

5. **The escaped-defect rate was flat until August 2026 and then doubled in the two highest-volume months that
   have complete follow-up.** PRs that a later fix named as the thing it repairs, within 30 days of their merge:
   4.4% over the 21 months to August 2026 (69 of 1,565) against 8.8% for PRs merged 1 September – 30 October 2026
   (58 of 658), Fisher p = 0.0001. For PRs touching main sources the same measure is 5.9% → 11.2%, and the
   independent blame-based measure (lines rewritten by a fix within 30 days) is 6.8% → 11.2%, p = 0.006. Rewriting
   by non-fix PRs did not rise over the same split (7.5% → 4.8%), so this is not just more traffic through the
   same lines. Year against year the difference is smaller and not significant (6.3% against 4.4%, p = 0.08),
   because December 2025 – August 2026, already at 2–3x the earlier volume in March–June, shows no rise
   (5.7% against 6.1% for PRs touching main). Two things temper the September–October result: fixes touching
   main sources went from about 27 a month to about 180, so any recent defect was far likelier to be found
   within 30 days; and PRs got larger, with the rate flat inside the 200–1,000-line band. *Medium.*

6. **Reverts undercount by a factor of 45 to 75 (claim d holds).** The window has 2 PRs with "revert" in the
   title (#25203, #25523) and 1 more that says it reverts a change (#26032): 0.1–0.15% of merged PRs. Against
   that: 227 fixes of an earlier PR, 137 of them within 90 days of the PR they repair. The revert count *fell*
   (8 by the loosest definition the year before) while volume rose 2.7x. *High for the counts.*

7. **Fixes are concentrated in a few files, those files are growing fast, and fixes mostly add code.**
   The 10 most-fixed main-source files appear in 33% of the 808 product fixes (top 25: 47%).
   `PersistentTopic.java` had 48 fix PRs, `ManagedLedgerImpl.java` 43, `BrokerService.java` 36,
   `ManagedCursorImpl.java` 34, `ServerCnx.java` 34. The 15 most-fixed files grew 12–54% in lines in the window
   against −1% to +11% the year before; in 9 of the 15, fix PRs account for more than half of the net growth
   (99% in `PersistentDispatcherMultipleConsumers.java`, 93% in `ConsumerImpl.java`). Fix PRs added 2.2 main-source
   lines per line deleted (3.3 in Sep–Nov; 1.9 the year before), and 7% of them made main sources smaller.
   This supports claim (b) as far as line counts can. *High for the counts; line growth is a weak proxy for
   complexity.*

8. **Fix chains exist but most are short.** The labelled reference graph has 182 connected groups that include a
   window PR: 127 are a single pair, 27 are triples, 28 have four or more PRs, the largest has 12 and the longest
   path is 5 PRs (of the 253 window fixes with any labelled link, 212 end a chain of 2 PRs, 36 of 3, 4 of 4, 1 of 5).
   26 window PRs needed two or more later fixes. The clearest per-bug patching cases are a flaky test class
   patched five times before a sixth PR fixed the cause (R1), the pending-acks cleanup (R2, 7 PRs), and the
   mark-delete-properties race fixed in four places by four PRs (R12). *Medium.*

9. **AI attribution cannot be measured from markers: 5.1% of merged PRs carry an explicit one, and marking
   comes and goes.** 99 of 1,936 PRs (14 of 725 the year before) have a `Co-authored-by: <AI tool>` commit
   trailer (37), an `Assisted-by` trailer (7), a "Generated with [Claude Code]" footer (18) or a sentence saying
   the change was AI-assisted (48). Tools named: Claude 87, Codex/OpenAI 11, Copilot 9. The two top committers
   marked 20 of 186 PRs in October and 0 of 201 in November. The earlier working figure of "~100 PR bodies a
   month mention AI tools" is a false positive: of the 99 and 96 bodies that match a naive keyword list in Oct
   and Nov, 72 and 82 contain the word "cursor", which in Pulsar means `ManagedCursor`; without it 34 and 18 match. Indirect signs of tool-assisted work are strong but are not
   attribution: the median PR description tripled (1,138 → 3,901 characters; 5,726 for the two top committers in
   Nov 2026) and one author merged 174 PRs in November 2026 (the prior-year monthly maximum was 34). *High for
   the counts; no conclusion about AI-written code follows from them.*

10. **AI-marked PRs are not measurably worse.** Among PRs merged before 2026-10-31: 6 of 81 marked PRs (7.4%)
    were the target of a fix within 30 days against 89 of 1,401 unmarked (6.4%), p = 0.64. Marked PRs are larger
    (median 229 lines against 101) and less often fixes (30% against 59%). The blame-based rate is higher for
    marked PRs (10 of 60 against 81 of 924, p = 0.06), but within size bands the direction is inconsistent.
    With 81 marked PRs and non-random marking, this neither clears nor implicates AI assistance. *Low.*

## 2. Data and definitions

- **PR set.** `gh pr list` JSON supplied in `data/merged-all.json` (window) plus a re-download of the prior year
  with bodies. One window PR was missing from the supplied list (#27194) and was added. Cross-checked two ways:
  against `git log` on `master` (every PR's merge commit is on `master`; 1,938 commits in the window against 1,936 PRs,
  the difference being two commits whose PR numbers, #27411 and #27616, return HTTP 404 from the GitHub API and
  are excluded from PR-level statistics), and against the review-process agent's independently enumerated table
  `data/review/prs.json` (1,936 merged master PRs in the window, the same numbers and the same merge times).
  `data/closed-unmerged.json` is known to be incomplete and is not used anywhere here.
- **Window** = merged 2025-11-30T00:00Z to 2026-11-29 (data end). **Prior year** = 2024-11-30 to 2025-11-29.
  Monthly rows are calendar months of the merge time (UTC), with the single day 30 November folded into December,
  so each year has 12 rows.
- **Type and scope** come from the title prefix `[type][scope]`. "Revert" titles are their own type.
- **File categories** (from `git log --numstat` of the squash commit): *test* = `src/test/`, `tests/`,
  `testmocks/`, `microbench/`, `buildtools/`, `*_test.go`; *build* = Gradle/Maven files, `.github/`,
  `build-logic/`, `docker/`, `distribution/`, licence files; *docs* = `*.md`, `pip/`; *main* = other
  `src/main/` paths and `pulsar-function-go/`. "Touches main" means at least one *main* file changed.
- **Author classes.** *Committer* = any login that appears as `mergedBy` on a master PR in the two years
  (36 logins). The *two top committers* are `merlimat` and `lhotari`. Everyone else is a *non-committer*, except
  Dependabot (*bot*). Weakness: a committer who merged nothing in two years is counted as a non-committer.
  Checked against the review-process agent's team-list classification: 6 of the 1,936 window PRs differ.
- **PR size** = additions + deletions as reported by GitHub. **Time to merge** = `createdAt` to `mergedAt`;
  it does not subtract draft time and says nothing about review depth.

## 3. Volume and shape (question 1)

### 3.1 Count, churn, size

| period | merged PRs | churn (add+del) | additions | deletions | median size | p90 size | p99 size | median files | PRs >1000 lines |
|---|---|---|---|---|---|---|---|---|---|
| prior year total | 725 | 187,369 | 141,756 | 45,613 | 46 | 362 | 3194 | 2 | 23 |
| window total | 1936 | 824,446 | 590,851 | 233,595 | 104 | 796 | 4414 | 3 | 156 |
| 2024-12 | 50 | 4,312 | 3,702 | 610 | 45 | 177 | 710 | 2 | 0 |
| 2025-01 | 57 | 8,679 | 7,144 | 1,535 | 44 | 410 | 1032 | 3 | 1 |
| 2025-02 | 65 | 11,395 | 8,217 | 3,178 | 27 | 226 | 2386 | 1 | 4 |
| 2025-03 | 58 | 7,414 | 5,166 | 2,248 | 36 | 295 | 1205 | 2 | 1 |
| 2025-04 | 56 | 6,713 | 5,015 | 1,698 | 76 | 298 | 716 | 3 | 0 |
| 2025-05 | 69 | 6,963 | 5,150 | 1,813 | 27 | 275 | 787 | 2 | 1 |
| 2025-06 | 45 | 3,933 | 3,630 | 303 | 46 | 260 | 362 | 2 | 0 |
| 2025-07 | 74 | 44,088 | 26,942 | 17,146 | 93 | 646 | 9341 | 4 | 4 |
| 2025-08 | 58 | 62,076 | 49,047 | 13,029 | 72 | 1241 | 19073 | 3 | 7 |
| 2025-09 | 67 | 14,709 | 12,623 | 2,086 | 93 | 485 | 1979 | 3 | 3 |
| 2025-10 | 57 | 5,080 | 4,203 | 877 | 45 | 143 | 764 | 2 | 0 |
| 2025-11 | 69 | 12,007 | 10,917 | 1,090 | 19 | 248 | 2524 | 2 | 2 |
| 2025-12 | 44 | 10,556 | 3,872 | 6,684 | 60 | 543 | 2997 | 2 | 1 |
| 2026-01 | 50 | 18,375 | 16,090 | 2,285 | 76 | 414 | 6253 | 2 | 3 |
| 2026-02 | 50 | 8,097 | 6,369 | 1,728 | 41 | 420 | 1420 | 2 | 1 |
| 2026-03 | 122 | 153,814 | 38,466 | 115,348 | 76 | 1265 | 32450 | 3 | 17 |
| 2026-04 | 129 | 81,652 | 59,736 | 21,916 | 87 | 1431 | 6463 | 3 | 17 |
| 2026-05 | 142 | 38,486 | 32,548 | 5,938 | 82 | 818 | 1832 | 3 | 10 |
| 2026-06 | 140 | 51,082 | 33,991 | 17,091 | 82 | 670 | 2811 | 3 | 13 |
| 2026-07 | 81 | 16,866 | 13,914 | 2,952 | 74 | 551 | 2176 | 2 | 3 |
| 2026-08 | 82 | 59,583 | 50,109 | 9,474 | 96 | 1351 | 12890 | 3 | 10 |
| 2026-09 | 256 | 127,567 | 105,689 | 21,878 | 133 | 917 | 6524 | 3 | 24 |
| 2026-10 | 413 | 135,447 | 125,770 | 9,677 | 129 | 755 | 2985 | 3 | 28 |
| 2026-11 | 427 | 122,921 | 104,297 | 18,624 | 112 | 628 | 2371 | 2 | 29 |

March 2026's churn includes the Maven-to-Gradle migration and the removal of the IO connectors (115k deleted
lines), so churn in that month is not comparable with the others.

### 3.2 Type mix

| period | n | fix | improve | feat | cleanup | revert | other |
|---|---|---|---|---|---|---|---|
| prior year total | 725 | 426 (59%) | 263 (36%) | 19 (3%) | 7 (1%) | 3 (0%) | 7 (1%) |
| window total | 1936 | 1151 (59%) | 655 (34%) | 77 (4%) | 38 (2%) | 1 (0%) | 14 (1%) |
| 2024-12 | 50 | 37 (74%) | 13 (26%) | 0 (0%) | 0 (0%) | 0 (0%) | 0 (0%) |
| 2025-01 | 57 | 35 (61%) | 20 (35%) | 2 (4%) | 0 (0%) | 0 (0%) | 0 (0%) |
| 2025-02 | 65 | 36 (55%) | 26 (40%) | 1 (2%) | 1 (2%) | 1 (2%) | 0 (0%) |
| 2025-03 | 58 | 38 (66%) | 19 (33%) | 0 (0%) | 0 (0%) | 0 (0%) | 1 (2%) |
| 2025-04 | 56 | 38 (68%) | 14 (25%) | 1 (2%) | 1 (2%) | 2 (4%) | 0 (0%) |
| 2025-05 | 69 | 36 (52%) | 27 (39%) | 1 (1%) | 4 (6%) | 0 (0%) | 1 (1%) |
| 2025-06 | 45 | 21 (47%) | 20 (44%) | 2 (4%) | 0 (0%) | 0 (0%) | 2 (4%) |
| 2025-07 | 74 | 41 (55%) | 31 (42%) | 0 (0%) | 0 (0%) | 0 (0%) | 2 (3%) |
| 2025-08 | 58 | 29 (50%) | 28 (48%) | 1 (2%) | 0 (0%) | 0 (0%) | 0 (0%) |
| 2025-09 | 67 | 34 (51%) | 28 (42%) | 4 (6%) | 0 (0%) | 0 (0%) | 1 (1%) |
| 2025-10 | 57 | 35 (61%) | 20 (35%) | 2 (4%) | 0 (0%) | 0 (0%) | 0 (0%) |
| 2025-11 | 69 | 46 (67%) | 17 (25%) | 5 (7%) | 1 (1%) | 0 (0%) | 0 (0%) |
| 2025-12 | 44 | 27 (61%) | 14 (32%) | 0 (0%) | 3 (7%) | 0 (0%) | 0 (0%) |
| 2026-01 | 50 | 28 (56%) | 18 (36%) | 3 (6%) | 0 (0%) | 0 (0%) | 1 (2%) |
| 2026-02 | 50 | 25 (50%) | 18 (36%) | 5 (10%) | 1 (2%) | 1 (2%) | 0 (0%) |
| 2026-03 | 122 | 58 (48%) | 43 (35%) | 4 (3%) | 16 (13%) | 0 (0%) | 1 (1%) |
| 2026-04 | 129 | 64 (50%) | 39 (30%) | 20 (16%) | 3 (2%) | 0 (0%) | 3 (2%) |
| 2026-05 | 142 | 71 (50%) | 42 (30%) | 21 (15%) | 2 (1%) | 0 (0%) | 6 (4%) |
| 2026-06 | 140 | 75 (54%) | 58 (41%) | 4 (3%) | 3 (2%) | 0 (0%) | 0 (0%) |
| 2026-07 | 81 | 57 (70%) | 23 (28%) | 1 (1%) | 0 (0%) | 0 (0%) | 0 (0%) |
| 2026-08 | 82 | 37 (45%) | 39 (48%) | 5 (6%) | 1 (1%) | 0 (0%) | 0 (0%) |
| 2026-09 | 256 | 138 (54%) | 110 (43%) | 7 (3%) | 1 (0%) | 0 (0%) | 0 (0%) |
| 2026-10 | 413 | 286 (69%) | 112 (27%) | 5 (1%) | 7 (2%) | 0 (0%) | 3 (1%) |
| 2026-11 | 427 | 285 (67%) | 139 (33%) | 2 (0%) | 1 (0%) | 0 (0%) | 0 (0%) |

### 3.3 Scope mix (first scope tag; window months)

| period | n | broker | test | client | build | ml | (none) | sec | meta | misc | fn | ci | pip | txn | admin | rest |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| prior year total | 725 | 230 (32%) | 89 (12%) | 89 (12%) | 40 (6%) | 35 (5%) | 50 (7%) | 26 (4%) | 6 (1%) | 20 (3%) | 10 (1%) | 15 (2%) | 33 (5%) | 4 (1%) | 10 (1%) | 68 |
| window total | 1936 | 536 (28%) | 367 (19%) | 226 (12%) | 134 (7%) | 108 (6%) | 85 (4%) | 71 (4%) | 59 (3%) | 58 (3%) | 56 (3%) | 53 (3%) | 26 (1%) | 25 (1%) | 24 (1%) | 108 |
| 2025-12 | 44 | 15 (34%) | 3 (7%) | 6 (14%) | 2 (5%) | 0 (0%) | 0 (0%) | 4 (9%) | 1 (2%) | 3 (7%) | 0 (0%) | 2 (5%) | 0 (0%) | 0 (0%) | 2 (5%) | 6 |
| 2026-01 | 50 | 16 (32%) | 4 (8%) | 3 (6%) | 3 (6%) | 3 (6%) | 1 (2%) | 2 (4%) | 0 (0%) | 4 (8%) | 2 (4%) | 1 (2%) | 4 (8%) | 0 (0%) | 3 (6%) | 4 |
| 2026-02 | 50 | 17 (34%) | 7 (14%) | 6 (12%) | 0 (0%) | 0 (0%) | 4 (8%) | 5 (10%) | 2 (4%) | 0 (0%) | 1 (2%) | 0 (0%) | 3 (6%) | 0 (0%) | 1 (2%) | 4 |
| 2026-03 | 122 | 13 (11%) | 39 (32%) | 5 (4%) | 23 (19%) | 3 (2%) | 20 (16%) | 4 (3%) | 0 (0%) | 0 (0%) | 1 (1%) | 4 (3%) | 2 (2%) | 0 (0%) | 0 (0%) | 8 |
| 2026-04 | 129 | 31 (24%) | 30 (23%) | 8 (6%) | 4 (3%) | 1 (1%) | 31 (24%) | 5 (4%) | 0 (0%) | 1 (1%) | 1 (1%) | 8 (6%) | 3 (2%) | 0 (0%) | 1 (1%) | 5 |
| 2026-05 | 142 | 33 (23%) | 29 (20%) | 15 (11%) | 11 (8%) | 0 (0%) | 21 (15%) | 9 (6%) | 3 (2%) | 6 (4%) | 5 (4%) | 1 (1%) | 2 (1%) | 0 (0%) | 1 (1%) | 6 |
| 2026-06 | 140 | 46 (33%) | 17 (12%) | 13 (9%) | 15 (11%) | 3 (2%) | 3 (2%) | 3 (2%) | 8 (6%) | 13 (9%) | 6 (4%) | 3 (2%) | 1 (1%) | 3 (2%) | 0 (0%) | 6 |
| 2026-07 | 81 | 32 (40%) | 6 (7%) | 12 (15%) | 2 (2%) | 4 (5%) | 0 (0%) | 7 (9%) | 6 (7%) | 2 (2%) | 5 (6%) | 2 (2%) | 1 (1%) | 0 (0%) | 0 (0%) | 2 |
| 2026-08 | 82 | 14 (17%) | 5 (6%) | 9 (11%) | 17 (21%) | 3 (4%) | 0 (0%) | 5 (6%) | 0 (0%) | 8 (10%) | 6 (7%) | 2 (2%) | 3 (4%) | 2 (2%) | 2 (2%) | 6 |
| 2026-09 | 256 | 74 (29%) | 38 (15%) | 34 (13%) | 20 (8%) | 32 (12%) | 1 (0%) | 6 (2%) | 2 (1%) | 11 (4%) | 8 (3%) | 8 (3%) | 1 (0%) | 4 (2%) | 4 (2%) | 13 |
| 2026-10 | 413 | 134 (32%) | 61 (15%) | 67 (16%) | 12 (3%) | 29 (7%) | 3 (1%) | 18 (4%) | 22 (5%) | 5 (1%) | 10 (2%) | 3 (1%) | 4 (1%) | 9 (2%) | 7 (2%) | 29 |
| 2026-11 | 427 | 111 (26%) | 128 (30%) | 48 (11%) | 25 (6%) | 30 (7%) | 1 (0%) | 3 (1%) | 15 (4%) | 5 (1%) | 11 (3%) | 19 (4%) | 2 (0%) | 7 (2%) | 3 (1%) | 19 |

Type by scope, window:

| scope | n | fix | improve | feat | cleanup | revert | other |
|---|---|---|---|---|---|---|---|
| broker | 536 | 363 | 153 | 16 | 2 | 0 | 2 |
| test | 367 | 245 | 115 | 2 | 5 | 0 | 0 |
| client | 226 | 175 | 42 | 6 | 2 | 0 | 1 |
| build | 134 | 22 | 106 | 0 | 6 | 0 | 0 |
| ml | 108 | 73 | 32 | 2 | 1 | 0 | 0 |
| (none) | 85 | 11 | 22 | 28 | 14 | 1 | 9 |
| sec | 71 | 70 | 1 | 0 | 0 | 0 | 0 |
| meta | 59 | 45 | 14 | 0 | 0 | 0 | 0 |
| misc | 58 | 9 | 43 | 3 | 3 | 0 | 0 |
| fn | 56 | 35 | 17 | 3 | 0 | 0 | 1 |
| ci | 53 | 17 | 33 | 1 | 2 | 0 | 0 |
| pip | 26 | 0 | 15 | 11 | 0 | 0 | 0 |
| txn | 25 | 21 | 4 | 0 | 0 | 0 | 0 |
| admin | 24 | 18 | 6 | 0 | 0 | 0 | 0 |

`[fix][sec]` PRs (70) are dependency upgrades, so "fix" overstates code fixes by about 6 points; use the
"touches main" rows where that matters.

### 3.4 Test-only, flaky, dependency, build shares

Method: *test-only* = every changed file is in the test category. *Flaky* = "flak" in the title or the
`type/flaky-tests` label. *Dependency bump* = Dependabot, a `dependencies`/`area/dependency` label, or a title with
upgrade/bump/downgrade plus a version (a 14-title sample was all correct; recall not measured).

| period | n | [..][test] scope | test-only files | flaky (title/label) | dependency bump | [build]/[ci] scope | build-files only | docs-only | touches main src | main + test |
|---|---|---|---|---|---|---|---|---|---|---|
| prior year total | 725 | 89 (12%) | 91 (13%) | 52 (7%) | 74 (10%) | 55 (8%) | 80 (11%) | 38 (5%) | 476 (66%) | 333 (46%) |
| window total | 1936 | 367 (19%) | 347 (18%) | 153 (8%) | 202 (10%) | 187 (10%) | 218 (11%) | 47 (2%) | 1241 (64%) | 1124 (58%) |
| 2024-12 | 50 | 2 (4%) | 2 (4%) | 1 (2%) | 6 (12%) | 0 (0%) | 6 (12%) | 1 (2%) | 41 (82%) | 30 (60%) |
| 2025-01 | 57 | 8 (14%) | 8 (14%) | 5 (9%) | 3 (5%) | 5 (9%) | 5 (9%) | 2 (4%) | 38 (67%) | 30 (53%) |
| 2025-02 | 65 | 5 (8%) | 5 (8%) | 4 (6%) | 7 (11%) | 4 (6%) | 8 (12%) | 3 (5%) | 46 (71%) | 22 (34%) |
| 2025-03 | 58 | 5 (9%) | 4 (7%) | 2 (3%) | 4 (7%) | 1 (2%) | 3 (5%) | 3 (5%) | 46 (79%) | 31 (53%) |
| 2025-04 | 56 | 14 (25%) | 15 (27%) | 6 (11%) | 4 (7%) | 3 (5%) | 1 (2%) | 3 (5%) | 32 (57%) | 24 (43%) |
| 2025-05 | 69 | 14 (20%) | 13 (19%) | 6 (9%) | 8 (12%) | 15 (22%) | 12 (17%) | 1 (1%) | 40 (58%) | 21 (30%) |
| 2025-06 | 45 | 2 (4%) | 3 (7%) | 1 (2%) | 1 (2%) | 2 (4%) | 1 (2%) | 6 (13%) | 33 (73%) | 20 (44%) |
| 2025-07 | 74 | 6 (8%) | 7 (9%) | 5 (7%) | 9 (12%) | 5 (7%) | 7 (9%) | 6 (8%) | 52 (70%) | 43 (58%) |
| 2025-08 | 58 | 5 (9%) | 6 (10%) | 4 (7%) | 5 (9%) | 3 (5%) | 7 (12%) | 7 (12%) | 36 (62%) | 29 (50%) |
| 2025-09 | 67 | 3 (4%) | 5 (7%) | 3 (4%) | 8 (12%) | 10 (15%) | 10 (15%) | 4 (6%) | 42 (63%) | 32 (48%) |
| 2025-10 | 57 | 12 (21%) | 11 (19%) | 9 (16%) | 9 (16%) | 5 (9%) | 9 (16%) | 2 (4%) | 30 (53%) | 25 (44%) |
| 2025-11 | 69 | 13 (19%) | 12 (17%) | 6 (9%) | 10 (14%) | 2 (3%) | 11 (16%) | 0 (0%) | 40 (58%) | 26 (38%) |
| 2025-12 | 44 | 3 (7%) | 4 (9%) | 3 (7%) | 8 (18%) | 4 (9%) | 7 (16%) | 0 (0%) | 28 (64%) | 23 (52%) |
| 2026-01 | 50 | 4 (8%) | 4 (8%) | 5 (10%) | 7 (14%) | 4 (8%) | 9 (18%) | 5 (10%) | 30 (60%) | 27 (54%) |
| 2026-02 | 50 | 7 (14%) | 5 (10%) | 1 (2%) | 7 (14%) | 0 (0%) | 9 (18%) | 4 (8%) | 31 (62%) | 25 (50%) |
| 2026-03 | 122 | 39 (32%) | 44 (36%) | 28 (23%) | 10 (8%) | 27 (22%) | 8 (7%) | 6 (5%) | 53 (43%) | 40 (33%) |
| 2026-04 | 129 | 30 (23%) | 29 (22%) | 25 (19%) | 8 (6%) | 12 (9%) | 13 (10%) | 7 (5%) | 71 (55%) | 60 (47%) |
| 2026-05 | 142 | 29 (20%) | 28 (20%) | 16 (11%) | 23 (16%) | 12 (8%) | 24 (17%) | 4 (3%) | 83 (58%) | 71 (50%) |
| 2026-06 | 140 | 17 (12%) | 14 (10%) | 12 (9%) | 15 (11%) | 18 (13%) | 21 (15%) | 3 (2%) | 97 (69%) | 79 (56%) |
| 2026-07 | 81 | 6 (7%) | 6 (7%) | 5 (6%) | 13 (16%) | 4 (5%) | 8 (10%) | 1 (1%) | 65 (80%) | 49 (60%) |
| 2026-08 | 82 | 5 (6%) | 3 (4%) | 3 (4%) | 25 (30%) | 19 (23%) | 23 (28%) | 3 (4%) | 48 (59%) | 44 (54%) |
| 2026-09 | 256 | 38 (15%) | 30 (12%) | 7 (3%) | 22 (9%) | 28 (11%) | 27 (11%) | 2 (1%) | 180 (70%) | 172 (67%) |
| 2026-10 | 413 | 61 (15%) | 59 (14%) | 14 (3%) | 32 (8%) | 15 (4%) | 27 (7%) | 8 (2%) | 308 (75%) | 294 (71%) |
| 2026-11 | 427 | 128 (30%) | 121 (28%) | 34 (8%) | 32 (7%) | 44 (10%) | 42 (10%) | 4 (1%) | 247 (58%) | 240 (56%) |

### 3.5 Authorship concentration

| period | n | distinct authors | by the two top committers (merlimat+lhotari) | top-2 of that period | top-10 share | other committers | non-committers | bot | top-2 committers share of churn | distinct non-committer authors |
|---|---|---|---|---|---|---|---|---|---|---|
| prior year total | 725 | 87 | 206 (28%) | 40% | 67% | 347 (48%) | 165 (23%) | 7 | 52% | 58 |
| window total | 1936 | 146 | 1059 (55%) | 55% | 79% | 348 (18%) | 490 (25%) | 39 | 71% | 119 |
| 2024-12 | 50 | 24 | 8 (16%) | 30% | 70% | 27 (54%) | 14 (28%) | 1 | 26% | 10 |
| 2025-01 | 57 | 18 | 21 (37%) | 46% | 86% | 27 (47%) | 9 (16%) | 0 | 53% | 8 |
| 2025-02 | 65 | 23 | 17 (26%) | 29% | 77% | 38 (58%) | 7 (11%) | 3 | 63% | 6 |
| 2025-03 | 58 | 28 | 10 (17%) | 31% | 69% | 32 (55%) | 16 (28%) | 0 | 38% | 12 |
| 2025-04 | 56 | 14 | 18 (32%) | 55% | 93% | 30 (54%) | 8 (14%) | 0 | 35% | 5 |
| 2025-05 | 69 | 15 | 35 (51%) | 61% | 93% | 26 (38%) | 8 (12%) | 0 | 65% | 6 |
| 2025-06 | 45 | 24 | 5 (11%) | 33% | 69% | 31 (69%) | 9 (20%) | 0 | 15% | 8 |
| 2025-07 | 74 | 17 | 18 (24%) | 45% | 91% | 42 (57%) | 14 (19%) | 0 | 21% | 6 |
| 2025-08 | 58 | 18 | 15 (26%) | 47% | 86% | 29 (50%) | 14 (24%) | 0 | 84% | 8 |
| 2025-09 | 67 | 29 | 18 (27%) | 40% | 72% | 29 (43%) | 19 (28%) | 1 | 33% | 16 |
| 2025-10 | 57 | 21 | 18 (32%) | 35% | 75% | 20 (35%) | 18 (32%) | 1 | 14% | 9 |
| 2025-11 | 69 | 24 | 23 (33%) | 42% | 78% | 16 (23%) | 29 (42%) | 1 | 59% | 12 |
| 2025-12 | 44 | 13 | 20 (45%) | 59% | 93% | 9 (20%) | 14 (32%) | 1 | 74% | 8 |
| 2026-01 | 50 | 21 | 13 (26%) | 36% | 78% | 24 (48%) | 11 (22%) | 2 | 61% | 8 |
| 2026-02 | 50 | 23 | 10 (20%) | 26% | 74% | 22 (44%) | 18 (36%) | 0 | 35% | 13 |
| 2026-03 | 122 | 16 | 99 (81%) | 81% | 95% | 10 (8%) | 11 (9%) | 2 | 94% | 8 |
| 2026-04 | 129 | 26 | 87 (67%) | 67% | 88% | 25 (19%) | 17 (13%) | 0 | 91% | 14 |
| 2026-05 | 142 | 24 | 94 (66%) | 66% | 89% | 13 (9%) | 32 (23%) | 3 | 84% | 15 |
| 2026-06 | 140 | 22 | 93 (66%) | 66% | 91% | 15 (11%) | 32 (23%) | 0 | 80% | 10 |
| 2026-07 | 81 | 22 | 28 (35%) | 37% | 84% | 23 (28%) | 28 (35%) | 2 | 27% | 10 |
| 2026-08 | 82 | 18 | 51 (62%) | 71% | 90% | 24 (29%) | 6 (7%) | 1 | 88% | 5 |
| 2026-09 | 256 | 35 | 177 (69%) | 69% | 88% | 25 (10%) | 53 (21%) | 1 | 82% | 24 |
| 2026-10 | 413 | 76 | 186 (45%) | 45% | 76% | 95 (23%) | 128 (31%) | 4 | 53% | 61 |
| 2026-11 | 427 | 38 | 201 (47%) | 48% | 89% | 63 (15%) | 140 (33%) | 23 | 30% | 29 |

Who merges:

| period | n | distinct mergers | merged by the two top committers | merged by top-4 mergers | self-merged (author == mergedBy) | self-merged share of top-2 authored PRs |
|---|---|---|---|---|---|---|
| prev | 725 | 29 | 49% | 70% | 348 (48%) | 79% |
| cur | 1936 | 27 | 72% | 91% | 767 (40%) | 59% |

| month | n | distinct mergers | merged by the two top committers | self-merged |
|---|---|---|---|---|
| 2025-12 | 44 | 7 | 61% | 15 (34%) |
| 2026-01 | 50 | 11 | 54% | 21 (42%) |
| 2026-02 | 50 | 8 | 72% | 15 (30%) |
| 2026-03 | 122 | 7 | 87% | 62 (51%) |
| 2026-04 | 129 | 11 | 61% | 53 (41%) |
| 2026-05 | 142 | 10 | 82% | 61 (43%) |
| 2026-06 | 140 | 9 | 87% | 53 (38%) |
| 2026-07 | 81 | 11 | 58% | 34 (42%) |
| 2026-08 | 82 | 8 | 46% | 33 (40%) |
| 2026-09 | 256 | 7 | 87% | 91 (36%) |
| 2026-10 | 413 | 10 | 78% | 151 (37%) |
| 2026-11 | 427 | 8 | 57% | 178 (42%) |

October 2026 is distorted by a one-off: 64 of its 413 merged PRs had been open for more than 180 days (55 for
more than a year), most of them from non-committers and other committers (section 8, last table). That lifts the
October non-committer share and its time-to-merge tail.

## 4. Fix-on-fix and escaped defects (question 2)

Two independent methods, with opposite biases.

### 4.1 Method A: references, manually labelled

For every `[fix]` PR in both years, the title and body (HTML comments, code blocks, the PR-template tail and links to
other repositories removed) were scanned for `#N` / `apache/pulsar#N` / pull or issue URLs. `N` was kept when
it resolves to a commit on `master` whose subject ends in `(#N)` and which merged before the fix. That gave 662
(fix, earlier PR) pairs: 554 in the window, 108 in the prior year. I read the sentence around every one of them
and labelled it:

- **C** – the earlier PR introduced or caused the defect (including a test it added that is flaky or wrong, and
  two PRs that broke each other when merged one after the other);
- **I** – the earlier PR was a fix or feature for the same problem that left a gap this PR closes ("follow-up",
  "missed", "still fails after");
- **X** – the earlier PR only exposed a latent defect (changed timing, test order, CI environment);
- **S** – sibling: the same bug pattern fixed in another place, no causal link;
- **N** – anything else (context, dependency, stack order, "found while reviewing").

Labels: `data/prstats/labels-*.txt`; the text I labelled from: `data/prstats/label-input.txt`. "Strict" below means C or I.

Weaknesses. (1) One rater, one sentence of context per pair, no second opinion; the borderline between C, I and
N is a judgement in perhaps one case in six. (2) It only sees fixes whose author named the earlier PR, so it is
a lower bound, and the bound moves with how much authors write: PR descriptions tripled in length during the
window, so some of the year-over-year rise is better reporting, not more defects. (3) A regular-expression
classifier would not have been good enough, which is why the labels are manual: against my labels its "causal"
class was 68% C/I and its "other" class still contained 30% C/I:

| regex class \ manual label | C | I | X | S | N |
|---|---|---|---|---|---|
| causal | 164 | 29 | 11 | 4 | 76 |
| incomplete | 5 | 57 | 1 | 8 | 26 |
| other | 53 | 30 | 4 | 16 | 178 |

Share of fixes that repair an earlier PR:

| population | n | references any earlier merged PR | C: target introduced the defect | I: target left it incomplete | C or I (strict fix-on-earlier-PR) | C, I or X (incl. merely exposed) | S: sibling/same-pattern fix |
|---|---|---|---|---|---|---|---|
| prior year: all [fix] PRs | 426 | 93 (22%) | 56 (13%) | 10 (2%) | 65 (15.3%) | 65 (15.3%) | 3 (1%) |
| prior year: [fix] touching main sources | 299 | 74 (25%) | 47 (16%) | 9 (3%) | 55 (18.4%) | 55 (18.4%) | 0 (0%) |
| prior year: [fix] test-only files | 74 | 14 (19%) | 6 (8%) | 1 (1%) | 7 (9.5%) | 7 (9.5%) | 3 (4%) |
| prior year: [fix] other (build/docs/deps) | 53 | 5 (9%) | 3 (6%) | 0 (0%) | 3 (5.7%) | 3 (5.7%) | 0 (0%) |
| window: all [fix] PRs | 1151 | 387 (34%) | 142 (12%) | 93 (8%) | 227 (19.7%) | 239 (20.8%) | 23 (2%) |
| window: [fix] touching main sources | 808 | 285 (35%) | 91 (11%) | 81 (10%) | 167 (20.7%) | 171 (21.2%) | 16 (2%) |
| window: [fix] test-only files | 238 | 87 (37%) | 43 (18%) | 10 (4%) | 51 (21.4%) | 59 (24.8%) | 6 (3%) |
| window: [fix] other (build/docs/deps) | 105 | 15 (14%) | 8 (8%) | 2 (2%) | 9 (8.6%) | 9 (8.6%) | 1 (1%) |

How old the repaired PR is (youngest C/I target per fix):

| period | [fix] PRs | with link | ≤1 d | ≤7 d | ≤30 d | ≤90 d | ≤365 d | >365 d | median age (d) of youngest linked target |
|---|---|---|---|---|---|---|---|---|---|
| prior year (strict C/I) | 426 | 65 | 3 (5% of linked; 0.7% of all fixes) | 14 (22% of linked; 3.3% of all fixes) | 32 (49% of linked; 7.5% of all fixes) | 34 (52% of linked; 8.0% of all fixes) | 46 (71% of linked; 10.8% of all fixes) | 19 (29%) | 30.2 |
| prior year (broad C/I/X) | 426 | 65 | 3 (5% of linked; 0.7% of all fixes) | 14 (22% of linked; 3.3% of all fixes) | 32 (49% of linked; 7.5% of all fixes) | 34 (52% of linked; 8.0% of all fixes) | 46 (71% of linked; 10.8% of all fixes) | 19 (29%) | 30.2 |
| window (strict C/I) | 1151 | 227 | 33 (15% of linked; 2.9% of all fixes) | 66 (29% of linked; 5.7% of all fixes) | 121 (53% of linked; 10.5% of all fixes) | 137 (60% of linked; 11.9% of all fixes) | 179 (79% of linked; 15.6% of all fixes) | 48 (21%) | 23.0 |
| window (broad C/I/X) | 1151 | 239 | 38 (16% of linked; 3.3% of all fixes) | 79 (33% of linked; 6.9% of all fixes) | 134 (56% of linked; 11.6% of all fixes) | 150 (63% of linked; 13.0% of all fixes) | 194 (81% of linked; 16.9% of all fixes) | 45 (19%) | 19.2 |

By month in which the fix merged:

| month (fix merged) | all merged PRs | [fix] PRs | fixes with C/I link to earlier PR | …target ≤30 d old | …target ≤90 d old | …target >365 d old | broad (C/I/X) |
|---|---|---|---|---|---|---|---|
| 2024-12 | 50 | 37 | 4 (11%) | 1 (3%) | 1 (3%) | 1 | 4 (11%) |
| 2025-01 | 57 | 35 | 6 (17%) | 1 (3%) | 2 (6%) | 1 | 6 (17%) |
| 2025-02 | 65 | 36 | 7 (19%) | 4 (11%) | 4 (11%) | 3 | 7 (19%) |
| 2025-03 | 58 | 38 | 7 (18%) | 5 (13%) | 5 (13%) | 1 | 7 (18%) |
| 2025-04 | 56 | 38 | 6 (16%) | 5 (13%) | 6 (16%) | 0 | 6 (16%) |
| 2025-05 | 69 | 36 | 2 (6%) | 1 (3%) | 1 (3%) | 1 | 2 (6%) |
| 2025-06 | 45 | 21 | 5 (24%) | 2 (10%) | 2 (10%) | 2 | 5 (24%) |
| 2025-07 | 74 | 41 | 9 (22%) | 3 (7%) | 3 (7%) | 4 | 9 (22%) |
| 2025-08 | 58 | 29 | 3 (10%) | 2 (7%) | 2 (7%) | 0 | 3 (10%) |
| 2025-09 | 67 | 34 | 7 (21%) | 5 (15%) | 5 (15%) | 1 | 7 (21%) |
| 2025-10 | 57 | 35 | 4 (11%) | 2 (6%) | 2 (6%) | 2 | 4 (11%) |
| 2025-11 | 69 | 46 | 5 (11%) | 1 (2%) | 1 (2%) | 3 | 5 (11%) |
| 2025-12 | 44 | 27 | 3 (11%) | 2 (7%) | 2 (7%) | 1 | 3 (11%) |
| 2026-01 | 50 | 28 | 4 (14%) | 3 (11%) | 3 (11%) | 1 | 5 (18%) |
| 2026-02 | 50 | 25 | 7 (28%) | 5 (20%) | 5 (20%) | 0 | 7 (28%) |
| 2026-03 | 122 | 58 | 4 (7%) | 3 (5%) | 3 (5%) | 1 | 4 (7%) |
| 2026-04 | 129 | 64 | 9 (14%) | 5 (8%) | 6 (9%) | 2 | 10 (16%) |
| 2026-05 | 142 | 71 | 12 (17%) | 8 (11%) | 10 (14%) | 0 | 12 (17%) |
| 2026-06 | 140 | 75 | 10 (13%) | 9 (12%) | 9 (12%) | 0 | 10 (13%) |
| 2026-07 | 81 | 57 | 4 (7%) | 1 (2%) | 2 (4%) | 0 | 5 (9%) |
| 2026-08 | 82 | 37 | 10 (27%) | 3 (8%) | 5 (14%) | 3 | 11 (30%) |
| 2026-09 | 256 | 138 | 21 (15%) | 7 (5%) | 9 (7%) | 7 | 21 (15%) |
| 2026-10 | 413 | 286 | 71 (25%) | 40 (14%) | 43 (15%) | 16 | 72 (25%) |
| 2026-11 | 427 | 285 | 72 (25%) | 35 (12%) | 40 (14%) | 17 | 79 (28%) |

Escaped-defect rate, by month in which the *repaired* PR merged. Read the last three rows with their
censoring notes: a PR merged in November has had less than 30 days to be fixed.

| PRs merged in | n | target of a C/I fix within 30 d | within 90 d | so far (any delay) | broad C/I/X within 90 d | fixed by ≥2 later PRs |
|---|---|---|---|---|---|---|
| prior year total | 725 | 32 (4.4%) | 34 (4.7%) | 58 (8.0%) | 34 (4.7%) | 10 |
| window total | 1936 | 114 (5.9%) | 131 (6.8%) | 160 (8.3%) | 140 (7.2%) | 26 |
| window, merged before 2026-09-01 (≥90 d observed) | 840 | 37 (4.4%) | 45 (5.4%) | 74 (8.8%) | 47 (5.6%) | 17 |
| window, merged before 2026-10-31 (≥30 d observed) | 1498 | 95 (6.3%) | 112 (7.5%) | 141 (9.4%) | 116 (7.7%) | 25 |
| 2024-12 | 50 | 2 (4.0%) | 3 (6.0%) | 5 (10.0%) | 3 (6.0%) | 1 |
| 2025-01 | 57 | 2 (3.5%) | 2 (3.5%) | 5 (8.8%) | 2 (3.5%) | 0 |
| 2025-02 | 65 | 4 (6.2%) | 4 (6.2%) | 5 (7.7%) | 4 (6.2%) | 0 |
| 2025-03 | 58 | 4 (6.9%) | 5 (8.6%) | 7 (12.1%) | 5 (8.6%) | 2 |
| 2025-04 | 56 | 4 (7.1%) | 4 (7.1%) | 4 (7.1%) | 4 (7.1%) | 0 |
| 2025-05 | 69 | 2 (2.9%) | 2 (2.9%) | 3 (4.3%) | 2 (2.9%) | 1 |
| 2025-06 | 45 | 1 (2.2%) | 1 (2.2%) | 1 (2.2%) | 1 (2.2%) | 0 |
| 2025-07 | 74 | 3 (4.1%) | 3 (4.1%) | 4 (5.4%) | 3 (4.1%) | 1 |
| 2025-08 | 58 | 2 (3.4%) | 2 (3.4%) | 6 (10.3%) | 2 (3.4%) | 3 |
| 2025-09 | 67 | 6 (9.0%) | 6 (9.0%) | 11 (16.4%) | 6 (9.0%) | 2 |
| 2025-10 | 57 | 1 (1.8%) | 1 (1.8%) | 4 (7.0%) | 1 (1.8%) | 0 |
| 2025-11 | 69 | 1 (1.4%) | 1 (1.4%) | 3 (4.3%) | 1 (1.4%) | 0 |
| 2025-12 | 44 | 1 (2.3%) | 1 (2.3%) | 5 (11.4%) | 1 (2.3%) | 2 |
| 2026-01 | 50 | 2 (4.0%) | 2 (4.0%) | 5 (10.0%) | 3 (6.0%) | 3 |
| 2026-02 | 50 | 3 (6.0%) | 4 (8.0%) | 6 (12.0%) | 4 (8.0%) | 2 |
| 2026-03 | 122 | 6 (4.9%) | 9 (7.4%) | 14 (11.5%) | 9 (7.4%) | 3 |
| 2026-04 | 129 | 5 (3.9%) | 5 (3.9%) | 9 (7.0%) | 6 (4.7%) | 2 |
| 2026-05 | 142 | 6 (4.2%) | 6 (4.2%) | 13 (9.2%) | 6 (4.2%) | 1 |
| 2026-06 | 140 | 10 (7.1%) | 12 (8.6%) | 16 (11.4%) | 12 (8.6%) | 4 |
| 2026-07 | 81 | 1 (1.2%) | 3 (3.7%) | 3 (3.7%) | 3 (3.7%) | 0 |
| 2026-08 | 82 | 3 (3.7%) | 3 (3.7%) | 3 (3.7%) | 3 (3.7%) | 0 |
| 2026-09 (90 d window incomplete) | 256 | 16 (6.2%) | 25 (9.8%) | 25 (9.8%) | 25 (9.8%) | 3 |
| 2026-10 (90 d window incomplete) | 413 | 43 (10.4%) | 43 (10.4%) | 43 (10.4%) | 45 (10.9%) | 5 |
| 2026-11 (30 d and 90 d windows incomplete) | 427 | 18 (4.2%) | 18 (4.2%) | 18 (4.2%) | 23 (5.4%) | 1 |

Which PRs get repaired (window PRs merged before 2026-10-31, so the 30-day column is complete):

| window PRs merged before 2026-10-31 | n | target of a C/I fix within 30 d | within 90 d | so far (any delay) | broad C/I/X within 90 d | fixed by ≥2 later PRs |
|---|---|---|---|---|---|---|
| type fix | 860 | 75 (8.7%) | 88 (10.2%) | 104 (12.1%) | 91 (10.6%) | 17 |
| type improve | 511 | 16 (3.1%) | 19 (3.7%) | 27 (5.3%) | 20 (3.9%) | 6 |
| type feat | 75 | 2 (2.7%) | 2 (2.7%) | 4 (5.3%) | 2 (2.7%) | 1 |
| touches main src | 990 | 83 (8.4%) | 96 (9.7%) | 116 (11.7%) | 98 (9.9%) | 24 |
| test-only | 219 | 11 (5.0%) | 14 (6.4%) | 22 (10.0%) | 16 (7.3%) | 0 |
| other (build/docs/…) | 289 | 1 (0.3%) | 2 (0.7%) | 3 (1.0%) | 2 (0.7%) | 1 |
| size <50 | 511 | 12 (2.3%) | 17 (3.3%) | 27 (5.3%) | 18 (3.5%) | 2 |
| size 50–199 | 459 | 32 (7.0%) | 37 (8.1%) | 44 (9.6%) | 39 (8.5%) | 7 |
| size 200–999 | 401 | 37 (9.2%) | 41 (10.2%) | 49 (12.2%) | 42 (10.5%) | 9 |
| size ≥1000 | 127 | 14 (11.0%) | 17 (13.4%) | 21 (16.5%) | 17 (13.4%) | 7 |
| author: top-2 committers | 848 | 51 (6.0%) | 58 (6.8%) | 78 (9.2%) | 60 (7.1%) | 11 |
| author: other committers | 284 | 23 (8.1%) | 29 (10.2%) | 36 (12.7%) | 30 (10.6%) | 11 |
| author: non-committers | 350 | 21 (6.0%) | 25 (7.1%) | 27 (7.7%) | 26 (7.4%) | 3 |
| merged <24 h after opening | 851 | 46 (5.4%) | 56 (6.6%) | 71 (8.3%) | 59 (6.9%) | 8 |
| merged ≥24 h after opening | 647 | 49 (7.6%) | 56 (8.7%) | 70 (10.8%) | 57 (8.8%) | 17 |
| self-merged | 579 | 39 (6.7%) | 44 (7.6%) | 60 (10.4%) | 47 (8.1%) | 12 |
| merged by someone else | 919 | 56 (6.1%) | 68 (7.4%) | 81 (8.8%) | 69 (7.5%) | 13 |

Points worth noting: `[fix]` PRs are repaired almost three times as often as `[improve]` PRs (8.7% against 3.1%
within 30 days); the rate rises steadily with size (2.3% under 50 lines, 11.0% at 1,000 or more); PRs merged within
24 hours of opening are *not* repaired more often than slower ones (5.4% against 7.6%); self-merged PRs are no
different from others (6.7% against 6.1%); the two top committers' PRs are at 6.0%, the same as
non-committers'.

Properties of the links:

| period | C/I links whose target is in the 2-year dataset | fixer is the target's author | target was itself a [fix] | target [improve] | target [feat] | median delay (d) | median delay of links ≤90 d (d) |
|---|---|---|---|---|---|---|---|
| prev | 40 | 25 (62%) | 26 (65%) | 14 (35%) | 0 (0%) | 10.9 | 8.3 |
| cur | 224 | 82 (37%) | 153 (68%) | 55 (25%) | 8 (4%) | 19.4 | 7.7 |

68% of the repaired PRs in the window were themselves `[fix]` PRs: this is fix-on-fix in the literal sense.
In the prior year the fixer was the original author in 62% of cases; in the window 37%.

### 4.2 Method B: SZZ-style blame, all fix PRs

For each of the 1,107 `[fix]` PRs (both years) that modify main sources: diff the squash commit against its
parent with no context lines, take every hunk that deletes or changes existing lines in a main-source file, and
`git blame -w -M` those lines at the parent commit. Blank lines, comments, imports and lone braces are dropped.
A blamed commit counts for a fix when it owns at least 3 of the changed lines or at least a quarter of them
("robust"). 97 mechanical mass commits (150 or more files, or matched by subject: SLF4J-to-slog conversion, compile-warning
sweeps, `javax`-to-`jakarta`, checkstyle) are skipped with `--ignore-revs-file`; a run without that list is
shown for sensitivity. 951 fix PRs have blameable lines; 116 only add lines and are not attributable this way.
The same procedure was run on 602 non-fix PRs (`[improve]`, `[feat]`, `[cleanup]`) as a control for churn.

Weaknesses. (1) Touching recently changed lines is not the same as repairing them: in an area under active
work, any next PR touches recent code. The control quantifies this. (2) Fixes that only add code are invisible.
(3) Blame names the last toucher, not necessarily the commit that introduced the defect. So this is closer to
an upper bound on "repairs recent code".

| population | PRs with blameable changed lines | touches a commit ≤30 d old (robust) | ≤90 d | ≤365 d | majority of changed lines ≤30 d old | majority ≤90 d | majority ≤365 d | median of per-PR line-weighted median age (d) | share of all changed lines ≤30/≤90/≤365 d | any line ≤30 d (not robust) |
|---|---|---|---|---|---|---|---|---|---|---|
| prior year: [fix] PRs (mass-refactor commits ignored) | 251 | 30 (12%) | 40 (16%) | 91 (36%) | 23 (9%) | 29 (12%) | 54 (22%) | 1050 | 7% / 9% / 24% | 14% |
| prior year: [fix] PRs (no ignore list) | 251 | 30 (12%) | 40 (16%) | 92 (37%) | 23 (9%) | 29 (12%) | 57 (23%) | 1037 | 7% / 9% / 24% | 14% |
| prior year: control = [improve]/[feat]/[cleanup] PRs (ignored) | 144 | 12 (8%) | 22 (15%) | 47 (33%) | 7 (5%) | 9 (6%) | 24 (17%) | 1263 | 2% / 4% / 8% | 10% |
| window: [fix] PRs (mass-refactor commits ignored) | 700 | 111 (16%) | 163 (23%) | 287 (41%) | 50 (7%) | 74 (11%) | 174 (25%) | 1287 | 8% / 13% / 28% | 21% |
| window: [fix] PRs (no ignore list) | 700 | 116 (17%) | 180 (26%) | 350 (50%) | 52 (7%) | 80 (11%) | 211 (30%) | 1027 | 8% / 14% / 35% | 22% |
| window: control = [improve]/[feat]/[cleanup] PRs (ignored) | 381 | 92 (24%) | 132 (35%) | 179 (47%) | 53 (14%) | 82 (22%) | 112 (29%) | 1037 | 8% / 12% / 19% | 29% |
| window Dec–Aug: [fix] PRs | 233 | 37 (16%) | 47 (20%) | 89 (38%) | 20 (9%) | 27 (12%) | 53 (23%) | 1238 | 7% / 9% / 17% | 18% |
| window Dec–Aug: control | 208 | 67 (32%) | 93 (45%) | 111 (53%) | 42 (20%) | 64 (31%) | 71 (34%) | 1019 | 6% / 10% / 14% | 36% |
| window Sep–Nov: [fix] PRs | 467 | 74 (16%) | 116 (25%) | 198 (42%) | 30 (6%) | 47 (10%) | 121 (26%) | 1308 | 8% / 15% / 35% | 22% |
| window Sep–Nov: control | 173 | 25 (14%) | 39 (23%) | 68 (39%) | 11 (6%) | 18 (10%) | 41 (24%) | 1065 | 14% / 19% / 34% | 20% |

Reading it: 16% of window fixes rewrite lines from a commit at most 30 days old (12% the year before, Fisher
p = 0.15) and 41% touch something at most a year old, so **59% of fixes rewrite only code older than a year**; the median fix's
changed lines are about 3.5 years old (1,287 days). And the control matters: non-fix PRs touched 30-day-old
code *more* often than fixes over the window (24% against 16%) and about equally in Sep–Nov (14% against 16%).
Fixes are not drawn to fresh code any more than other work is.

By month:

| month | PRs with blameable changed lines | touches a commit ≤30 d old (robust) | ≤90 d | ≤365 d | majority of changed lines ≤30 d old | majority ≤90 d | majority ≤365 d | median of per-PR line-weighted median age (d) | control PRs | control: touches ≤30 d (robust) | control: majority ≤30 d |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 2024-12 | 24 | 2 (8%) | 4 (17%) | 11 (46%) | 2 (8%) | 3 (12%) | 6 (25%) | 540 | 7 | 0 (0%) | 0 (0%) |
| 2025-01 | 23 | 2 (9%) | 4 (17%) | 14 (61%) | 1 (4%) | 2 (9%) | 8 (35%) | 790 | 8 | 1 (12%) | 1 (12%) |
| 2025-02 | 19 | 2 (11%) | 3 (16%) | 7 (37%) | 1 (5%) | 2 (11%) | 4 (21%) | 869 | 17 | 2 (12%) | 1 (6%) |
| 2025-03 | 26 | 5 (19%) | 6 (23%) | 12 (46%) | 5 (19%) | 6 (23%) | 9 (35%) | 871 | 13 | 1 (8%) | 0 (0%) |
| 2025-04 | 22 | 4 (18%) | 4 (18%) | 8 (36%) | 4 (18%) | 4 (18%) | 7 (32%) | 895 | 6 | 0 (0%) | 0 (0%) |
| 2025-05 | 19 | 1 (5%) | 3 (16%) | 7 (37%) | 1 (5%) | 2 (11%) | 3 (16%) | 1037 | 14 | 0 (0%) | 0 (0%) |
| 2025-06 | 14 | 3 (21%) | 3 (21%) | 5 (36%) | 3 (21%) | 3 (21%) | 4 (29%) | 1501 | 12 | 1 (8%) | 1 (8%) |
| 2025-07 | 31 | 6 (19%) | 6 (19%) | 14 (45%) | 3 (10%) | 3 (10%) | 6 (19%) | 1139 | 16 | 2 (12%) | 1 (6%) |
| 2025-08 | 18 | 1 (6%) | 2 (11%) | 2 (11%) | 0 (0%) | 0 (0%) | 0 (0%) | 1383 | 13 | 1 (8%) | 1 (8%) |
| 2025-09 | 20 | 3 (15%) | 3 (15%) | 8 (40%) | 3 (15%) | 3 (15%) | 5 (25%) | 1317 | 14 | 2 (14%) | 0 (0%) |
| 2025-10 | 14 | 0 (0%) | 1 (7%) | 2 (14%) | 0 (0%) | 1 (7%) | 2 (14%) | 873 | 11 | 1 (9%) | 1 (9%) |
| 2025-11 | 21 | 1 (5%) | 1 (5%) | 1 (5%) | 0 (0%) | 0 (0%) | 0 (0%) | 1070 | 13 | 1 (8%) | 1 (8%) |
| 2025-12 | 17 | 3 (18%) | 5 (29%) | 8 (47%) | 1 (6%) | 2 (12%) | 2 (12%) | 1135 | 8 | 2 (25%) | 1 (12%) |
| 2026-01 | 17 | 1 (6%) | 1 (6%) | 3 (18%) | 0 (0%) | 0 (0%) | 1 (6%) | 1209 | 9 | 0 (0%) | 0 (0%) |
| 2026-02 | 15 | 4 (27%) | 4 (27%) | 6 (40%) | 3 (20%) | 3 (20%) | 6 (40%) | 1144 | 13 | 1 (8%) | 1 (8%) |
| 2026-03 | 16 | 1 (6%) | 1 (6%) | 5 (31%) | 1 (6%) | 1 (6%) | 3 (19%) | 1777 | 27 | 1 (4%) | 0 (0%) |
| 2026-04 | 24 | 6 (25%) | 7 (29%) | 11 (46%) | 4 (17%) | 5 (21%) | 6 (25%) | 1361 | 39 | 14 (36%) | 11 (28%) |
| 2026-05 | 32 | 8 (25%) | 9 (28%) | 11 (34%) | 5 (16%) | 5 (16%) | 8 (25%) | 1316 | 37 | 27 (73%) | 20 (54%) |
| 2026-06 | 46 | 6 (13%) | 8 (17%) | 22 (48%) | 4 (9%) | 5 (11%) | 13 (28%) | 952 | 41 | 10 (24%) | 7 (17%) |
| 2026-07 | 39 | 5 (13%) | 9 (23%) | 15 (38%) | 0 (0%) | 4 (10%) | 8 (21%) | 1275 | 17 | 7 (41%) | 2 (12%) |
| 2026-08 | 27 | 3 (11%) | 3 (11%) | 8 (30%) | 2 (7%) | 2 (7%) | 6 (22%) | 1485 | 17 | 5 (29%) | 0 (0%) |
| 2026-09 | 85 | 8 (9%) | 14 (16%) | 29 (34%) | 2 (2%) | 4 (5%) | 16 (19%) | 1237 | 71 | 8 (11%) | 5 (7%) |
| 2026-10 | 209 | 28 (13%) | 50 (24%) | 87 (42%) | 11 (5%) | 21 (10%) | 54 (26%) | 1464 | 57 | 10 (18%) | 2 (4%) |
| 2026-11 | 173 | 38 (22%) | 52 (30%) | 82 (47%) | 17 (10%) | 22 (13%) | 51 (29%) | 1123 | 45 | 7 (16%) | 4 (9%) |

Target side: PRs touching main sources whose lines a later fix rewrote.

| PRs merged in (touching main sources) | n | lines later rewritten by a [fix] within 30 d (robust) | within 90 d | so far | within 30 d (any line) | both SZZ ≤90 d and C/I reference ≤90 d |
|---|---|---|---|---|---|---|
| prior year total | 476 | 30 (6.3%) | 40 (8.4%) | 102 (21.4%) | 34 (7.1%) | 18 (3.8%) |
| window total | 1241 | 109 (8.8%) | 153 (12.3%) | 220 (17.7%) | 160 (12.9%) | 43 (3.5%) |
| window, merged before 2026-09-01 | 506 | 37 (7.3%) | 57 (11.3%) | 124 (24.5%) | 52 (10.3%) | 14 (2.8%) |
| window, merged before 2026-10-31 | 990 | 91 (9.2%) | 135 (13.6%) | 202 (20.4%) | 135 (13.6%) | 37 (3.7%) |
| 2024-12 | 41 | 2 (4.9%) | 3 (7.3%) | 8 (19.5%) | 2 (4.9%) | 1 (2.4%) |
| 2025-01 | 38 | 3 (7.9%) | 4 (10.5%) | 12 (31.6%) | 3 (7.9%) | 1 (2.6%) |
| 2025-02 | 46 | 3 (6.5%) | 4 (8.7%) | 6 (13.0%) | 3 (6.5%) | 2 (4.3%) |
| 2025-03 | 46 | 3 (6.5%) | 5 (10.9%) | 8 (17.4%) | 3 (6.5%) | 3 (6.5%) |
| 2025-04 | 32 | 3 (9.4%) | 3 (9.4%) | 6 (18.8%) | 3 (9.4%) | 3 (9.4%) |
| 2025-05 | 40 | 2 (5.0%) | 2 (5.0%) | 7 (17.5%) | 3 (7.5%) | 2 (5.0%) |
| 2025-06 | 33 | 2 (6.1%) | 3 (9.1%) | 5 (15.2%) | 3 (9.1%) | 1 (3.0%) |
| 2025-07 | 52 | 6 (11.5%) | 6 (11.5%) | 17 (32.7%) | 6 (11.5%) | 2 (3.8%) |
| 2025-08 | 36 | 3 (8.3%) | 4 (11.1%) | 11 (30.6%) | 3 (8.3%) | 1 (2.8%) |
| 2025-09 | 42 | 1 (2.4%) | 2 (4.8%) | 13 (31.0%) | 2 (4.8%) | 1 (2.4%) |
| 2025-10 | 30 | 1 (3.3%) | 1 (3.3%) | 4 (13.3%) | 1 (3.3%) | 0 (0.0%) |
| 2025-11 | 40 | 1 (2.5%) | 3 (7.5%) | 5 (12.5%) | 2 (5.0%) | 1 (2.5%) |
| 2025-12 | 28 | 3 (10.7%) | 3 (10.7%) | 9 (32.1%) | 3 (10.7%) | 1 (3.6%) |
| 2026-01 | 30 | 2 (6.7%) | 2 (6.7%) | 7 (23.3%) | 2 (6.7%) | 0 (0.0%) |
| 2026-02 | 31 | 2 (6.5%) | 3 (9.7%) | 7 (22.6%) | 2 (6.5%) | 3 (9.7%) |
| 2026-03 | 53 | 1 (1.9%) | 2 (3.8%) | 10 (18.9%) | 5 (9.4%) | 1 (1.9%) |
| 2026-04 | 71 | 12 (16.9%) | 14 (19.7%) | 24 (33.8%) | 17 (23.9%) | 2 (2.8%) |
| 2026-05 | 83 | 3 (3.6%) | 7 (8.4%) | 25 (30.1%) | 4 (4.8%) | 0 (0.0%) |
| 2026-06 | 97 | 8 (8.2%) | 9 (9.3%) | 21 (21.6%) | 9 (9.3%) | 5 (5.2%) |
| 2026-07 | 65 | 4 (6.2%) | 8 (12.3%) | 12 (18.5%) | 7 (10.8%) | 1 (1.5%) |
| 2026-08 | 48 | 2 (4.2%) | 9 (18.8%) | 9 (18.8%) | 3 (6.2%) | 1 (2.1%) |
| 2026-09 | 180 | 16 (8.9%) | 34 (18.9%) | 34 (18.9%) | 22 (12.2%) | 10 (5.6%) |
| 2026-10 | 308 | 38 (12.3%) | 44 (14.3%) | 44 (14.3%) | 61 (19.8%) | 13 (4.2%) |
| 2026-11 | 247 | 18 (7.3%) | 18 (7.3%) | 18 (7.3%) | 25 (10.1%) | 6 (2.4%) |

| window PRs merged before 2026-10-31, touching main | n | lines later rewritten by a [fix] within 30 d (robust) | within 90 d | so far | within 30 d (any line) | both SZZ ≤90 d and C/I reference ≤90 d |
|---|---|---|---|---|---|---|
| type fix | 608 | 54 (8.9%) | 81 (13.3%) | 107 (17.6%) | 87 (14.3%) | 26 (4.3%) |
| type improve | 302 | 24 (7.9%) | 35 (11.6%) | 61 (20.2%) | 33 (10.9%) | 10 (3.3%) |
| type feat | 56 | 12 (21.4%) | 17 (30.4%) | 27 (48.2%) | 14 (25.0%) | 1 (1.8%) |
| size <50 | 186 | 3 (1.6%) | 5 (2.7%) | 8 (4.3%) | 6 (3.2%) | 2 (1.1%) |
| size 50–199 | 359 | 17 (4.7%) | 26 (7.2%) | 40 (11.1%) | 32 (8.9%) | 8 (2.2%) |
| size 200–999 | 340 | 43 (12.6%) | 68 (20.0%) | 109 (32.1%) | 64 (18.8%) | 18 (5.3%) |
| size ≥1000 | 105 | 28 (26.7%) | 36 (34.3%) | 45 (42.9%) | 33 (31.4%) | 9 (8.6%) |
| author: top-2 committers | 456 | 51 (11.2%) | 72 (15.8%) | 115 (25.2%) | 72 (15.8%) | 19 (4.2%) |
| author: other committers | 241 | 21 (8.7%) | 36 (14.9%) | 49 (20.3%) | 29 (12.0%) | 13 (5.4%) |
| author: non-committers | 287 | 19 (6.6%) | 27 (9.4%) | 38 (13.2%) | 34 (11.8%) | 5 (1.7%) |
| merged <24 h after opening | 479 | 37 (7.7%) | 54 (11.3%) | 87 (18.2%) | 60 (12.5%) | 14 (2.9%) |
| merged ≥24 h after opening | 511 | 54 (10.6%) | 81 (15.9%) | 115 (22.5%) | 75 (14.7%) | 23 (4.5%) |

The size gradient is the strongest effect in the whole data set: 1.6% of PRs under 50 lines had lines rewritten
by a fix within 30 days, 26.7% of PRs of 1,000 lines or more. `[feat]` PRs: 21%.

### 4.3 How the two methods agree

| period | C/I links (both PRs touch main, fix has blameable lines) | SZZ blames the linked target (ignore list) | …(no ignore list) | robust SZZ pairs (fix → PR ≤90 d older) | …where the fix body mentions that PR at all | …labelled C/I |
|---|---|---|---|---|---|---|
| prev | 27 | 21 (78%) | 21 (78%) | 40 | 19 (48%) | 18 (45%) |
| cur | 139 | 71 (51%) | 71 (51%) | 200 | 46 (23%) | 37 (18%) |

Blame finds the named culprit in about half of the labelled window links (the rest are fixes that add code or
repair a different file). In the other direction, only 18% of the robust blame pairs within 90 days carry a C/I
label. I read the titles of 24 unlabelled 30-day pairs: roughly a third look like genuine repairs of the recent
change, the rest like adjacent work in the same lines (weak evidence, titles only).

For PRs touching main sources, the two methods give similar rates but largely different PRs:

| PRs touching main sources | n | follow-up | named target of a C/I fix (A) | lines rewritten by a fix (B) | both | either |
|---|---|---|---|---|---|---|
| prior year | 476 | 30 d | 29 (6.1%) | 30 (6.3%) | 18 (3.8%) | 41 (8.6%) |
| prior year | 476 | 90 d | 30 (6.3%) | 40 (8.4%) | 18 (3.8%) | 52 (10.9%) |
| window, merged before 2026-10-31 | 990 | 30 d | 83 (8.4%) | 91 (9.2%) | 32 (3.2%) | 142 (14.3%) |
| window, merged before 2026-10-31 | 990 | 90 d | 96 (9.7%) | 135 (13.6%) | 37 (3.7%) | 194 (19.6%) |
| window, merged before 2026-09-01 | 506 | 30 d | 29 (5.7%) | 37 (7.3%) | 12 (2.4%) | 54 (10.7%) |
| window, merged before 2026-09-01 | 506 | 90 d | 33 (6.5%) | 57 (11.3%) | 14 (2.8%) | 76 (15.0%) |

So for window PRs touching main sources, the 30-day escaped-defect rate is at least 3.2% (both methods agree),
8.4% by named references alone (each one read and labelled, so mostly true positives, but incomplete), and at
most 14.3% (either method; includes blame pairs that are only adjacent work).

### 4.4 Does it trend with volume?

Months Dec 2024 .. Oct 2026 (n=23; the last days of Oct 2026 have <30 d of follow-up).

| pair | Spearman rho |
|---|---|
| monthly merged PRs vs. share later target of a C/I fix ≤30 d (reference) | 0.32 |
| monthly merged PRs vs. share with lines rewritten by a fix ≤30 d (SZZ) | 0.06 |
| window only (Dec 2025 .. Oct 2026, n=11): reference | 0.66 |
| window only: SZZ | 0.17 |

| months | n months | pooled: target of C/I fix ≤30 d | pooled: SZZ rewritten ≤30 d |
|---|---|---|---|
| <100 merged PRs/month | 17 | 42/1032 (4.1%) | 43/678 (6.3%) |
| ≥100 merged PRs/month | 6 | 86/1202 (7.2%) | 78/792 (9.8%) |
| Sep+Oct 2026 (256 and 413 PRs) | 2 | 59/669 (8.8%) | 54/488 (11.1%) |

Month-by-month rank correlations are weak for the blame-based rate (0.06 to 0.17) because its monthly values
are noisy (April 2026 is 16.9% on 71 PRs). The clearer view is a two-way split at 1 September 2026, where volume
jumped from 82 to 256 PRs a month:

| measure | Dec 2024 – Aug 2026 (21 months) | 1 Sep – 30 Oct 2026 | ratio | Fisher p |
|---|---|---|---|---|
| A: named target of a C/I fix ≤30 d, all PRs | 69/1565 (4.4%) | 58/658 (8.8%) | 2.00 | 0.0001 |
| A: same, PRs touching main | 58/982 (5.9%) | 54/484 (11.2%) | 1.89 | 0.0005 |
| B: lines rewritten by a [fix] ≤30 d, PRs touching main | 67/982 (6.8%) | 54/484 (11.2%) | 1.64 | 0.0062 |
| control: lines rewritten by a non-fix PR ≤30 d, PRs touching main | 74/982 (7.5%) | 23/484 (4.8%) | 0.63 | 0.0447 |

PRs that could do the rewriting (touching main): [fix] 565 in the 21 months, 542 from September to the end of data; non-fix 417 and 193.

Both methods roughly double, and the control (the same blame procedure with non-fix PRs doing the rewriting)
goes down, so the rise is specific to fixes. What this cannot separate is "more defects escaped" from "more
defects were looked for": the number of fix PRs that could name or rewrite a recent PR rose almost sevenfold
per month over the same split. PR size explains part of it too. Within size bands:

| PR size (lines), PRs touching main | A before | A Sep–Oct | B before | B Sep–Oct |
|---|---|---|---|---|
| 0–50 | 8/336 (2.4%) | 3/62 (4.8%) | 6/336 (1.8%) | 1/62 (1.6%) |
| 50–200 | 16/321 (5.0%) | 19/189 (10.1%) | 10/321 (3.1%) | 12/189 (6.3%) |
| 200–1000 | 27/241 (11.2%) | 24/194 (12.4%) | 34/241 (14.1%) | 26/194 (13.4%) |
| 1000–∞ | 7/84 (8.3%) | 8/39 (20.5%) | 17/84 (20.2%) | 15/39 (38.5%) |

The 200–1,000-line band, which holds the most cases, is flat in both methods; the rise is in the 50–200 band
and in the small 1,000-plus band. Excluding the 62 long-open PRs merged in October changes nothing (reference
method 50 of 422, 11.8%; blame 47 of 422, 11.1%). By author class the reference-based rate for PRs touching main
went from 6.0% to 11.8% for the two top committers (20 of 333 → 26 of 220), from 8.0% to 9.4% for other
committers (33 of 411 → 10 of 106) and from 2.1% to 11.6% for non-committers (5 of 233 → 18 of 155).

### 4.5 Reverts

| period | merged PRs | [revert]-typed titles | titles containing "revert" | title or body/commit says it reverts a change | titles with rollback/restore | [fix] PRs with C/I link to an earlier PR | …to a PR ≤90 d older | revert PR numbers |
|---|---|---|---|---|---|---|---|---|
| prev | 725 | 3 | 5 | 8 | 2 | 65 | 34 | #23855, #23994, #24177, #24211, #24384, #24539, #24552, #24599 |
| cur | 1936 | 1 | 2 | 3 | 15 | 227 | 137 | #25203, #25523, #26032 |

The "title or body says it reverts" column is deliberately loose (it includes fixes that undo part of an
earlier change). Even so the window has 3. Titles with "restore" or "roll back" (15 in the window) are mostly
restoring behaviour lost in a refactoring or upgrade, and are counted under fixes, not reverts.

### 4.6 Do fixes add complexity? (line-count proxies)

| population | n | main-source lines added | deleted | add/delete ratio | net main lines | median net main lines per PR | PRs that shrink main sources | test lines added | test lines deleted | test lines added per main line added |
|---|---|---|---|---|---|---|---|---|---|---|
| prior year: [fix] PRs touching main | 299 | 14,499 | 7,607 | 1.91 | +6,892 | 6 | 24 (8%) | 26,845 | 3,000 | 1.85 |
| prior year: [improve] PRs touching main | 156 | 12,751 | 5,308 | 2.40 | +7,443 | 8 | 20 (13%) | 18,207 | 1,728 | 1.43 |
| window: [fix] PRs touching main | 808 | 50,716 | 22,907 | 2.21 | +27,809 | 13 | 57 (7%) | 144,649 | 12,617 | 2.85 |
| window: [improve] PRs touching main | 351 | 86,987 | 72,493 | 1.20 | +14,494 | 29 | 34 (10%) | 86,386 | 42,522 | 0.99 |
| window Dec–Aug: [fix] PRs touching main | 266 | 14,436 | 12,047 | 1.20 | +2,389 | 9 | 22 (8%) | 26,551 | 9,816 | 1.84 |
| window Sep–Nov: [fix] PRs touching main | 542 | 36,280 | 10,860 | 3.34 | +25,420 | 14 | 35 (6%) | 118,098 | 2,801 | 3.26 |

Fixes also add tests at a rising rate: 2.9 test lines per main line added in the window (3.3 in Sep–Nov)
against 1.9 the year before.

## 5. Chains and clusters (question 3)

Machine-readable: `<scratch>/data/prstats/clusters.json`
(ids R = reference group, F = file, T = test class; each with its PR numbers). Full PR lists with titles and
dates for all 25 file clusters: `<scratch>/findings/prstats-tables/q3b-file-clusters-detail.md`.

### 5.1 Reference groups

Connected groups of the labelled graph (edges C, I, X, S from a fix to an earlier PR), restricted to groups with at least one
window PR. Size distribution:

| PRs in component | components |
|---|---|
| 2 | 127 |
| 3 | 27 |
| 4 | 14 |
| 5 | 5 |
| 6 | 1 |
| 7 | 4 |
| 8 | 2 |
| 9 | 1 |
| 12 | 1 |

The 15 groups with the most window fixes. "Chain depth" is the longest path of fix → earlier PR links. Edge
labels as in 4.1. Note on R3: it joins two unrelated stories through #25070 (the PIP-442 memory limiter, and
the interceptor serialization-order pattern that #27054 says later PRs copied).

**R1. 9 PRs (8 window fixes), chain depth 3, 2026-02-04 → 2026-08-28; classes most touched: IsolatedBookieEnsemblePlacementPolicyTest (7), IsolatedBookieEnsemblePlacementPolicy (2), MetadataCacheImpl (2), ServiceConfiguration (1)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #25187 | 2026-02-04 | [improve][meta] PIP-453: Improve the metadata store threading model | – |
| #25241 | 2026-02-12 | [fix][test] fix testBatchMetadataStoreMetrics. | C→#25187 |
| #25246 | 2026-02-16 | [fix][meta] Metadata cache refresh might not take effect | C→#25187 |
| #25473 | 2026-04-05 | [fix][test] Fix flaky IsolatedBookieEnsemblePlacementPolicyTest.testBookieInfoChange | – |
| #25474 | 2026-04-07 | [fix][test] Fix flaky IsolatedBookieEnsemblePlacementPolicyTest.testMetadataStoreCases | – |
| #25496 | 2026-04-08 | [fix][test] Fix flaky ModularLoadManagerImplTest and IsolatedBookieEnsemblePlacementPolicyTest | – |
| #25640 | 2026-05-01 | [fix][test] Fix flaky testGetExcludedBookiesWithIsolationGroups | S→#25473 |
| #25900 | 2026-06-03 | [fix][test] Stabilize testSecondaryIsolationGroupsBookiesNegative() test | – |
| #26429 | 2026-08-28 | [fix][test] Fix flaky IsolatedBookieEnsemblePlacementPolicyTest by awaiting the initial rack c… | X→#25187, I→#25473, I→#25474, I→#25496, I→#25640, I→#25900 |

**R2. 7 PRs (7 window fixes), chain depth 5, 2026-04-29 → 2026-11-23; classes most touched: BacklogQuotaManagerTest (3), PersistentMessageExpiryMonitor (3), BacklogQuotaManager (3), Dispatcher (2)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #25592 | 2026-04-29 | [fix][broker] Move pending acks cleanup to selected mark-delete callbacks | – |
| #25624 | 2026-04-30 | [fix][broker] Close pending acks cleanup gap in BacklogQuotaManager | I→#25592 |
| #25680 | 2026-05-06 | [fix][test] Fix flaky BacklogQuotaManagerTest.createNamespaces (HTTP 409 cascade) | C→#25624 |
| #25684 | 2026-05-06 | [fix][broker] Skip backlog-quota eviction on fenced/closing topics | I→#25680 |
| #27415 | 2026-11-10 | [fix][broker] Release pending acks when a replicated subscription update moves mark-delete | C→#25592, I→#25624 |
| #27416 | 2026-11-11 | [fix][broker] Release pending acks when persisting an expiry mark-delete fails | C→#25592, S→#27415 |
| #25914 | 2026-11-23 | [fix][broker] Prevent backlog quota cursor updates during topic close | I→#25684 |

**R3. 12 PRs (5 window fixes), chain depth 3, 2020-09-29 → 2026-11-05; classes most touched: AsyncDualMemoryLimiterImpl (4), AsyncSemaphoreImpl (4), package-info (3), PulsarCommandSenderImpl (3)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #8129 | 2020-09-29 | Intercept messages to consumers and add intercept exception | – |
| #9046 | 2021-01-05 | PIP-75: Perform serialization/deserialization with LightProto | – |
| #12301 | 2021-10-09 | [Transaction] Transaction coordinator client connect add response command. | – |
| #14613 | 2022-03-18 | [feat][broker]: intercept transaction begin and end events for observability | – |
| #16062 | 2022-07-01 | [feat][broker] PIP-145: Notifications for faster topic discovery | – |
| #24833 | 2025-11-08 | [feat] PIP-442: Add memory limits for CommandGetTopicsOfNamespace | – |
| #25066 | 2025-12-12 | [fix][broker] PIP-442: Fix race condition in async semaphore permit updates that causes memory… | – |
| #25070 | 2026-01-16 | [improve][broker] PIP-442: Add memory limits for topic list watcher (part 2) | – |
| #26929 | 2026-10-16 | [fix][broker] PIP-442: Fix unbounded executor queue growth and single-thread bottleneck in the… | C→#24833, C→#25066, C→#25070 |
| #27054 | 2026-10-22 | [fix][broker] Serialize outgoing commands before passing them to broker interceptors | C→#8129, C→#9046, C→#12301, C→#14613, C→#16062, C→#25070 |
| #27206 | 2026-10-30 | [fix][broker] Preserve commands across broker interceptors | I→#27054 |
| #27359 | 2026-11-05 | [fix][broker] PIP-442: Fix Netty IO threads blocking on the topic list memory limiter's wait t… | C→#26929 |

**R4. 7 PRs (5 window fixes), chain depth 2, 2026-03-04 → 2026-11-02; classes most touched: DualMetadataStore (4), MigrationCoordinator (3), DualMetadataCache (3), DualMetadataCacheTest (3)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #25219 | 2026-03-04 | [feat] PIP-454: Metadata Store Migration Framework (implementation) | – |
| #25300 | 2026-03-09 | [fix][build] Fix compilation issues for PR #25219 changes after merging conflicting PR #25278 | C→#25219, C→#25278 |
| #25278 | 2026-03-09 | [cleanup] Refactored Backoff to be more consistent and intuitive to use | – |
| #25714 | 2026-05-08 | [fix][test] Absorb Backoff jitter in PulsarServiceNameResolverTest.testRemoveUnavailableHost | C→#25278 |
| #25282 | 2026-10-17 | [fix][misc] Fix Backoff mandatory-stop timer tracking | C→#25278 |
| #27236 | 2026-10-30 | [fix][meta] Select the DualMetadataCache store by migration phase | I→#25219 |
| #27245 | 2026-11-02 | [fix][meta] Apply the migration phase to DualMetadataCache writes | I→#25219 |

**R5. 5 PRs (5 window fixes), chain depth 3, 2026-06-14 → 2026-11-28; classes most touched: SystemTopicBasedTopicPoliciesServiceTest (5), SystemTopicBasedTopicPoliciesService (4), ServiceConfiguration (3), TopicPoliciesStalledReaderTest (2)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #26025 | 2026-06-14 | [fix][broker] Don't let a stuck or aborted topic policies cache init make a namespace's topics… | – |
| #26132 | 2026-07-02 | [fix][broker] Don't let a closing topic-policies reader abort a concurrent cache-init reload | C→#26025 |
| #27369 | 2026-11-18 | [fix][broker] Don't let a stalled __change_events reader hang topic policy updates and topic d… | I→#26025 |
| #27689 | 2026-11-22 | [fix][test] Replace testGetTopicPoliciesWithCleanCache with a namespace unload test | C→#27369 |
| #27664 | 2026-11-28 | [fix][broker] Don't return a deleted topic policy after the broker discards a topic policies c… | I→#27369 |

**R6. 5 PRs (5 window fixes), chain depth 4, 2026-10-23 → 2026-11-03; classes most touched: ConsumerImpl (4), PersistentAcknowledgmentsGroupingTracker (2), ConsumerImplTest (2), ZeroQueueSizeTest (1)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #21928 | 2026-10-23 | [fix][client] Queue acks without grouping while the consumer is reconnecting | – |
| #27062 | 2026-10-23 | [fix][client] Flush the pending acks before the flow command when the consumer reconnects | C→#21928 |
| #27070 | 2026-10-23 | [fix][test] Fix flaky V5CumulativeAckTest.testRetryingAnAckThatFailedWhileDisconnectedAdvances… | C→#21928 |
| #27087 | 2026-10-24 | [fix][client] Flush the pending acks before the zero-queue permits on reconnect | I→#27062 |
| #27200 | 2026-11-03 | [fix][client] Send pending acks before listener and resume permits on reconnect | I→#27087 |

**R7. 8 PRs (4 window fixes), chain depth 3, 2023-01-04 → 2026-08-28; classes most touched: PersistentTopic (4), OneWayReplicatorUsingGlobalZKTest (2), TopicTransactionBuffer (2), PersistentTopicProtectedMethodsTest (1)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #19129 | 2023-01-04 | [fix][broker] Topic could be in fenced state forever if deletion fails | – |
| #21948 | 2024-04-25 | [fix] [broker] Part-2: Replicator can not created successfully due to an orphan replicator in … | – |
| #23313 | 2024-10-07 | [improve][broker][PIP-384] Decouple Bookkeeper client from ManagedLedgerStorage and enable mul… | – |
| #24648 | 2025-08-29 | [fix][broker]User topic failed to delete after removed cluster because of failed delete data f… | – |
| #25073 | 2025-12-15 | [fix][broker]Infinitely failed to delete topic if the first time failed and enabled transaction | – |
| #25114 | 2026-01-07 | [fix][broker]Topic deleting failed after removed local cluster from namespace policies | C→#23313 |
| #26432 | 2026-08-28 | [fix][broker] Bound the topic deletion retries triggered by a replication cluster removal | C→#19129, C→#21948, I→#24648, I→#25073, I→#25114 |
| #26431 | 2026-08-28 | [fix][txn] Do not fail topic deletion when the aborted txn snapshot cannot be cleared | I→#24648, I→#25073, I→#25114 |

**R8. 5 PRs (4 window fixes), chain depth 3, 2026-09-09 → 2026-11-21; classes most touched: DeadLetterTopicTest (5), MessageRedeliveryTest (1), NegativeAcksTest (1), UnAcknowledgedMessagesTimeoutTest (1)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #26477 | 2026-09-09 | [fix][client] Remove the dead letter candidate entry using the entry-level message id | – |
| #27152 | 2026-10-29 | [fix][test] Fix flaky DeadLetterTopicTest.testPossibleToDeadLetterEntryIsRemovedWhenRedeliveri… | C→#26477 |
| #27298 | 2026-11-02 | [improve][test] Speed up the ack-timeout, negative-ack and DLQ tests | – |
| #27583 | 2026-11-11 | [fix][test] Fix flaky DeadLetterTopicTest.testDeadLetterTopicByCustomTopicName | – |
| #27662 | 2026-11-21 | [fix][test] Fail fast instead of hanging in DeadLetterTopicTest message key tests | S→#27152, S→#27298, S→#27583 |

**R9. 4 PRs (4 window fixes), chain depth 2, 2026-05-08 → 2026-11-08; classes most touched: PendingAckHandleImpl (2), PendingAckInMemoryDeleteTest (2), AbstractBaseDispatcher (1), Consumer (1)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #25528 | 2026-05-08 | [fix][broker] Defer ack state updates until persistence succeeds | – |
| #26116 | 2026-06-30 | [fix][test] Fix flaky PendingAckInMemoryDeleteTest.txnAckTestBatchAndSharedSubMemoryDeleteTest | – |
| #22166 | 2026-10-23 | [fix][txn] Fix PendingAckHandleImpl potential thread safety issue | C→#25528 |
| #27453 | 2026-11-08 | [fix][test] Fix flaky PendingAckInMemoryDeleteTest.txnAckTestBatchAndSharedSubMemoryDeleteTest | C→#25528, I→#26116 |

**R10. 4 PRs (4 window fixes), chain depth 2, 2025-12-17 → 2026-11-23; classes most touched: ManagedCursorTest (4), ManagedLedgerTest (3), ManagedCursorImpl (2), ManagedLedgerImpl (2)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #25087 | 2025-12-17 | [fix][broker] Fix cursor position persistence in ledger trimming | – |
| #25101 | 2025-12-23 | [fix][test] Fix ManagedCursorTest and NonDurableCursorTest flaky tests | C→#25087 |
| #25110 | 2026-01-12 | [fix][broker] Fix markDeletedPosition race condition in ManagedLedgerImpl.maybeUpdateCursorBef… | C→#25087 |
| #25117 | 2026-11-23 | [fix][broker] Move newPosition to nextValidLedger:-1 to avoid cursor position and ledger incon… | C→#25087 |

**R11. 4 PRs (4 window fixes), chain depth 2, 2026-03-21 → 2026-05-01; classes most touched: ExtensibleLoadManagerImplTest (4), ExtensibleLoadManagerImplBaseTest (1)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #25378 | 2026-03-21 | [fix][test] Fix flaky ExtensibleLoadManagerImplTest.testLoadBalancerServiceUnitTableViewSyncer | – |
| #25427 | 2026-03-31 | [fix][test] Fix flaky testLoadBalancerServiceUnitTableViewSyncer | – |
| #25596 | 2026-04-28 | [fix][test] Fix flaky ExtensibleLoadManagerImplTest.testLoadBalancerServiceUnitTableViewSyncer | – |
| #25638 | 2026-05-01 | [fix][test] Reduce flakiness in testLoadBalancerServiceUnitTableViewSyncer | I→#25378, I→#25427, I→#25596 |

**R12. 4 PRs (4 window fixes), chain depth 3, 2026-02-05 → 2026-05-25; classes most touched: ManagedCursorImpl (2), ManagedCursorTest (2), PersistentMessageExpiryMonitor (1), PersistentMessageFinderTest (1)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #25165 | 2026-02-05 | [fix][broker] Fix ManagedCursorImpl.asyncDelete() method may lose previous async mark delete p… | – |
| #25796 | 2026-05-18 | [fix][broker] Fix ManagedLedgerImpl.advanceCursorsIfNecessary() method may lose non-durable cu… | I→#25165 |
| #25803 | 2026-05-25 | [fix][broker] Fix PersistentMessageExpiryMonitor findEntryComplete() method may lose mark-dele… | I→#25165 |
| #25862 | 2026-05-25 | [fix][broker] Fix compaction cursor reset may lose mark-delete properties | I→#25165, I→#25796 |

**R13. 4 PRs (4 window fixes), chain depth 4, 2026-09-28 → 2026-11-11; classes most touched: NamespaceServiceSplitFailureTest (4), NamespaceService (2)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #26735 | 2026-09-28 | [fix][broker] Propagate bundle split failures to the completion future | – |
| #26905 | 2026-10-15 | [fix][broker] Prevent bundle split hangs on executor rejection | I→#26735 |
| #27090 | 2026-10-26 | [fix][test] Fix Mockito stubbing race in NamespaceServiceSplitFailureTest | C→#26735, C→#26905 |
| #27582 | 2026-11-11 | [fix][test] Fix Mockito stubbing race in NamespaceServiceSplitFailureTest that breaks later me… | I→#27090 |

**R14. 4 PRs (4 window fixes), chain depth 2, 2026-10-23 → 2026-11-09; classes most touched: ProducerEncryptionKeyFailureTest (2), ProducerImpl (2), PulsarClientImpl (2), ProducerImplTest (2)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #27024 | 2026-10-23 | [fix][client] Close the producer when its encryption key cannot be loaded | – |
| #27061 | 2026-10-23 | [fix][client] Stop the partition update timer of a partitioned producer that ended during crea… | I→#27024 |
| #27112 | 2026-11-04 | [fix][client] Wait for the first key load before completing the producer creation | I→#27024 |
| #27478 | 2026-11-09 | [fix][client] Don't keep a consumer whose subscription failed before the client registered it | I→#27024 |

**R15. 4 PRs (4 window fixes), chain depth 3, 2026-10-30 → 2026-11-03; classes most touched: Producer (4), ServerCnxTest (2), SimpleSchemaTest (2), OneWayReplicatorSchemaValidationEnforcedTest (2)**

| PR | merged | title | labelled links to earlier PRs |
|---|---|---|---|
| #27111 | 2026-10-30 | [fix][broker] Support schema-less auto-produce registration | – |
| #27312 | 2026-11-02 | [fix][broker] Fail a schema-less AUTO_PRODUCE_BYTES send at once instead of retrying it until … | C→#27111 |
| #27314 | 2026-11-03 | [fix][broker] Fix replication stuck on a schema-less message to a remote topic with an enforce… | C→#27111 |
| #27331 | 2026-11-03 | [fix][test] Fix ServerCnxTest.testSendWithoutSchemaVersionFromAutoProduceBytesProducer failing… | C→#27312, C→#27314 |

### 5.2 Same-file clusters

Main-source `.java` files changed by `[fix]` PRs in the window: 643 distinct files; 110 were changed by 4 or more fix
PRs, 28 by 10 or more. The top 25:

| id | class | [fix] PRs in window | all PRs in window | distinct fix authors | fix churn in file (lines) | file LOC at HEAD | fix PRs per KLOC | of which merged Sep–Nov 2026 | fix PRs with a C/I link to an earlier PR | C/I links between two fixes of this file |
|---|---|---|---|---|---|---|---|---|---|---|
| F1 | PersistentTopic.java | 48 | 76 | 16 | 1278 | 5892 | 8.1 | 27 | 9 | 6 |
| F2 | ManagedLedgerImpl.java | 43 | 71 | 17 | 2440 | 7333 | 5.9 | 33 | 9 | 3 |
| F3 | BrokerService.java | 36 | 77 | 12 | 1316 | 5461 | 6.6 | 25 | 3 | 0 |
| F4 | ManagedCursorImpl.java | 34 | 63 | 16 | 1776 | 5347 | 6.4 | 25 | 11 | 4 |
| F5 | ServerCnx.java | 34 | 59 | 12 | 1542 | 5557 | 6.1 | 23 | 7 | 1 |
| F6 | ConsumerImpl.java | 30 | 37 | 17 | 1324 | 3888 | 7.7 | 24 | 7 | 4 |
| F7 | PersistentTopicsBase.java | 24 | 36 | 15 | 831 | 6126 | 3.9 | 16 | 1 | 1 |
| F8 | PersistentDispatcherMultipleConsumers.java | 24 | 33 | 10 | 788 | 1999 | 12.0 | 18 | 4 | 5 |
| F9 | ProducerImpl.java | 23 | 31 | 10 | 949 | 3378 | 6.8 | 18 | 9 | 5 |
| F10 | MultiTopicsConsumerImpl.java | 20 | 27 | 9 | 648 | 1947 | 10.3 | 17 | 3 | 0 |
| F11 | NamespacesBase.java | 17 | 28 | 9 | 1522 | 3627 | 4.7 | 7 | 2 | 0 |
| F12 | PersistentSubscription.java | 16 | 29 | 10 | 533 | 1973 | 8.1 | 11 | 5 | 1 |
| F13 | NamespaceService.java | 15 | 22 | 10 | 522 | 2074 | 7.2 | 10 | 2 | 1 |
| F14 | BucketDelayedDeliveryTracker.java | 15 | 21 | 7 | 730 | 1126 | 13.3 | 4 | 3 | 1 |
| F15 | PulsarClientImpl.java | 14 | 33 | 8 | 285 | 2194 | 6.4 | 7 | 5 | 2 |
| F16 | ScalableTopics.java | 14 | 31 | 6 | 414 | 1551 | 9.0 | 11 | 1 | 1 |
| F17 | PulsarService.java | 13 | 38 | 9 | 151 | 2746 | 4.7 | 10 | 1 | 0 |
| F18 | ManagedLedgerFactoryImpl.java | 13 | 22 | 7 | 1542 | 2058 | 6.3 | 12 | 4 | 2 |
| F19 | ScalableTopicController.java | 13 | 33 | 4 | 1714 | 2974 | 4.4 | 11 | 1 | 0 |
| F20 | ClientCnx.java | 12 | 25 | 8 | 338 | 2232 | 5.4 | 7 | 1 | 0 |
| F21 | ServiceConfiguration.java | 12 | 66 | 5 | 162 | 4979 | 2.4 | 8 | 4 | 3 |
| F22 | Consumer.java | 12 | 23 | 8 | 981 | 1654 | 7.3 | 7 | 1 | 1 |
| F23 | ScalableTopicProducer.java | 11 | 21 | 5 | 2292 | 1956 | 5.6 | 7 | 1 | 0 |
| F24 | AdminResource.java | 10 | 17 | 6 | 374 | 1199 | 8.3 | 6 | 0 | 0 |
| F25 | ScalableTopicResources.java | 10 | 17 | 3 | 591 | 967 | 10.3 | 9 | 1 | 0 |

Large central classes will always collect fixes; "fix PRs per KLOC" corrects for size and puts
`BucketDelayedDeliveryTracker` (13.3), `PersistentDispatcherMultipleConsumers` (12.0), `MultiTopicsConsumerImpl`
(10.3) and `ScalableTopicResources` (10.3) at the top. The last two columns show that few of these fix PRs
name each other: same-file clustering is mostly *different* bugs in the same class, not one bug fixed
repeatedly. Year-over-year for the same files:

| class | window [fix] PRs | prior-year [fix] PRs |
|---|---|---|
| PersistentTopic.java | 48 | 25 |
| ManagedLedgerImpl.java | 43 | 15 |
| BrokerService.java | 36 | 20 |
| ManagedCursorImpl.java | 34 | 15 |
| ServerCnx.java | 34 | 9 |
| ConsumerImpl.java | 30 | 13 |
| PersistentTopicsBase.java | 24 | 16 |
| PersistentDispatcherMultipleConsumers.java | 24 | 6 |
| ProducerImpl.java | 23 | 14 |
| MultiTopicsConsumerImpl.java | 20 | 5 |
| NamespacesBase.java | 17 | 7 |
| PersistentSubscription.java | 16 | 3 |
| NamespaceService.java | 15 | 3 |
| BucketDelayedDeliveryTracker.java | 15 | 2 |
| PulsarClientImpl.java | 14 | 7 |
| ScalableTopics.java | 14 | 0 |
| PulsarService.java | 13 | 6 |
| ManagedLedgerFactoryImpl.java | 13 | 3 |
| ScalableTopicController.java | 13 | 0 |
| ClientCnx.java | 12 | 12 |
| ServiceConfiguration.java | 12 | 10 |
| Consumer.java | 12 | 2 |
| ScalableTopicProducer.java | 11 | 0 |
| AdminResource.java | 10 | 6 |
| ScalableTopicResources.java | 10 | 0 |

Growth of the 15 most-fixed files, and how much of it came from fix PRs:

| id | class | LOC 2024-11-30 | LOC 2025-11-30 | LOC HEAD (2026-11-29) | growth prior year | growth in window | window [fix] PRs |
|---|---|---|---|---|---|---|---|
| F1 | PersistentTopic.java | 4428 | 4920 | 5892 | +11.1% | +19.8% | 48 |
| F2 | ManagedLedgerImpl.java | 4623 | 5139 | 7333 | +11.2% | +42.7% | 43 |
| F3 | BrokerService.java | 3754 | 3957 | 5461 | +5.4% | +38.0% | 36 |
| F4 | ManagedCursorImpl.java | 3834 | 4116 | 5347 | +7.4% | +29.9% | 34 |
| F5 | ServerCnx.java | 3773 | 3872 | 5557 | +2.6% | +43.5% | 34 |
| F6 | ConsumerImpl.java | 3112 | 3348 | 3888 | +7.6% | +16.1% | 30 |
| F7 | PersistentTopicsBase.java | 5457 | 5468 | 6126 | +0.2% | +12.0% | 24 |
| F8 | PersistentDispatcherMultipleConsumers.java | 1524 | 1503 | 1999 | -1.4% | +33.0% | 24 |
| F9 | ProducerImpl.java | 2509 | 2778 | 3378 | +10.7% | +21.6% | 23 |
| F10 | MultiTopicsConsumerImpl.java | 1658 | 1684 | 1947 | +1.6% | +15.6% | 20 |
| F11 | NamespacesBase.java | 2873 | 3008 | 3627 | +4.7% | +20.6% | 17 |
| F12 | PersistentSubscription.java | 1560 | 1639 | 1973 | +5.1% | +20.4% | 16 |
| F13 | NamespaceService.java | 1822 | 1824 | 2074 | +0.1% | +13.7% | 15 |
| F14 | BucketDelayedDeliveryTracker.java | 777 | 829 | 1126 | +6.7% | +35.8% | 15 |
| F15 | PulsarClientImpl.java | 1359 | 1429 | 2194 | +5.2% | +53.5% | 14 |

| id | class | net lines in window | from [fix] PRs | from [improve] | from [feat] | other | fix share of net growth |
|---|---|---|---|---|---|---|---|
| F1 | PersistentTopic.java | +972 | +456 (48 PRs) | +454 (19) | +69 (7) | -7 (2) | 47% |
| F2 | ManagedLedgerImpl.java | +2194 | +1136 (43 PRs) | +1038 (24) | +20 (4) | +0 (0) | 52% |
| F3 | BrokerService.java | +1504 | +652 (36 PRs) | +638 (27) | +218 (10) | -4 (4) | 43% |
| F4 | ManagedCursorImpl.java | +1231 | +822 (34 PRs) | +385 (26) | +24 (3) | +0 (0) | 67% |
| F5 | ServerCnx.java | +1685 | +568 (34 PRs) | +688 (18) | +423 (6) | +6 (1) | 34% |
| F6 | ConsumerImpl.java | +540 | +504 (30 PRs) | +44 (6) | +0 (0) | -8 (1) | 93% |
| F7 | PersistentTopicsBase.java | +658 | +259 (24 PRs) | +506 (7) | +50 (3) | -157 (2) | 39% |
| F8 | PersistentDispatcherMultipleConsumers.java | +496 | +490 (24 PRs) | +5 (8) | +0 (0) | +1 (1) | 99% |
| F9 | ProducerImpl.java | +600 | +527 (23 PRs) | +67 (6) | +5 (1) | +1 (1) | 88% |
| F10 | MultiTopicsConsumerImpl.java | +263 | +240 (20 PRs) | +35 (6) | +0 (0) | -12 (1) | 91% |
| F11 | NamespacesBase.java | +619 | -28 (17 PRs) | +629 (9) | +12 (1) | +6 (1) | -5% |
| F12 | PersistentSubscription.java | +334 | +251 (16 PRs) | +83 (13) | +0 (0) | +0 (0) | 75% |
| F13 | NamespaceService.java | +250 | +184 (15 PRs) | +25 (5) | +41 (2) | +0 (0) | 74% |
| F14 | BucketDelayedDeliveryTracker.java | +297 | +172 (15 PRs) | +110 (5) | +0 (0) | +15 (1) | 58% |
| F15 | PulsarClientImpl.java | +765 | +165 (14 PRs) | +192 (11) | +409 (6) | -1 (2) | 22% |

PR numbers for the first 12 file clusters (in merge order):

- **F1 `pulsar-broker/src/main/java/org/apache/pulsar/broker/service/persistent/PersistentTopic.java`** (48): #25059, #25073, #25114, #25524, #25557, #25583, #25727, #25240, #26015, #26016, #26026, #26042, #26040, #26044, #26051, #25915, #26110, #26159, #26073, #26276, #26432, #26505, #26451, #26611, #26679, #26691, #26775, #26746, #26780, #26797, #26479, #26866, #26925, #27057, #27080, #27214, #27198, #27275, #27137, #27419, #27533, #27588, #27538, #27576, #27599, #27285, #27734, #27756
- **F2 `managed-ledger/src/main/java/org/apache/bookkeeper/mledger/impl/ManagedLedgerImpl.java`** (43): #25037, #25087, #25110, #25148, #25199, #25240, #25796, #26227, #26228, #26299, #26081, #26509, #26585, #26678, #26680, #26746, #26834, #26901, #26742, #26866, #25955, #27018, #23470, #27056, #20814, #19352, #16647, #27205, #27212, #27290, #27147, #27130, #27282, #27563, #27538, #27622, #27382, #26709, #26817, #27692, #26569, #27763, #26816
- **F3 `pulsar-broker/src/main/java/org/apache/pulsar/broker/service/BrokerService.java`** (36): #25289, #25304, #25312, #25551, #25719, #26042, #26040, #25915, #26145, #26276, #26281, #26197, #26422, #26775, #26746, #26785, #26852, #26870, #26894, #25443, #26866, #26945, #24256, #20540, #27105, #27291, #27136, #27474, #27533, #27538, #27579, #27622, #27676, #27641, #27285, #27726
- **F4 `managed-ledger/src/main/java/org/apache/bookkeeper/mledger/impl/ManagedCursorImpl.java`** (34): #25047, #25089, #25119, #25110, #25165, #25199, #25434, #25862, #26184, #26474, #26512, #26570, #26647, #26765, #26944, #25244, #20488, #26998, #26305, #26553, #22803, #27060, #27109, #27107, #27130, #27381, #26709, #27652, #26817, #25117, #27671, #26973, #27385, #27746
- **F5 `pulsar-broker/src/main/java/org/apache/pulsar/broker/service/ServerCnx.java`** (34): #25066, #25352, #25460, #25635, #25642, #25528, #25959, #25986, #26051, #26066, #26089, #26433, #26551, #26611, #26644, #26642, #26643, #26770, #26606, #26857, #26878, #26917, #26945, #27053, #20737, #27128, #27111, #27320, #27208, #27134, #27440, #27555, #27596, #27386
- **F6 `pulsar-client/src/main/java/org/apache/pulsar/client/impl/ConsumerImpl.java`** (30): #25208, #25229, #25578, #26026, #26135, #25857, #26477, #26548, #26733, #26661, #26658, #26726, #26909, #26084, #21767, #23830, #21928, #27062, #20032, #13280, #27087, #27081, #27068, #27069, #27200, #27135, #27587, #27630, #27592, #27697
- **F7 `pulsar-broker/src/main/java/org/apache/pulsar/broker/admin/impl/PersistentTopicsBase.java`** (24): #25149, #25228, #25289, #25304, #26179, #26279, #26073, #26281, #26451, #26472, #26706, #26767, #26776, #26746, #25443, #24912, #26945, #26900, #26972, #17946, #27275, #27351, #27623, #27599
- **F8 `pulsar-broker/src/main/java/org/apache/pulsar/broker/service/persistent/PersistentDispatcherMultipleConsumers.java`** (24): #25077, #25581, #25592, #25681, #26053, #25990, #26289, #26422, #26809, #26868, #26652, #26908, #26105, #27007, #26396, #23353, #27109, #27059, #27197, #27130, #27199, #27293, #27415, #27666
- **F9 `pulsar-client/src/main/java/org/apache/pulsar/client/impl/ProducerImpl.java`** (23): #25106, #25207, #25317, #25437, #25725, #26476, #26456, #26540, #26455, #26641, #26733, #26550, #27026, #23830, #27024, #27081, #27111, #27203, #27210, #27112, #27211, #27529, #27567
- **F10 `pulsar-client/src/main/java/org/apache/pulsar/client/impl/MultiTopicsConsumerImpl.java`** (20): #25287, #25916, #26001, #21767, #23830, #27068, #27063, #27160, #27161, #27301, #27278, #27300, #27135, #27478, #27587, #27597, #27704, #27452, #27728, #27697
- **F11 `pulsar-broker/src/main/java/org/apache/pulsar/broker/admin/impl/NamespacesBase.java`** (17): #25050, #25086, #25276, #25289, #25304, #25478, #25272, #25551, #25781, #26000, #26451, #26767, #26869, #26945, #27553, #27624, #27599
- **F12 `pulsar-broker/src/main/java/org/apache/pulsar/broker/service/persistent/PersistentSubscription.java`** (16): #25151, #25592, #25528, #25998, #26159, #26887, #25244, #26925, #26631, #23353, #20246, #27158, #27199, #27415, #27665, #27666

### 5.3 Test classes fixed repeatedly

Test class names appearing in the titles of test-scoped or flaky-titled fix PRs, three or more times in the window:

| id | test class named in title | window fix PRs | prior-year fix PRs | of window PRs, also changing main sources | window PRs |
|---|---|---|---|---|---|
| T1 | ManagedLedgerTest | 8 | 1 | 0 | #25377 (2026-03-21), #25423 (2026-03-30), #25476 (2026-04-07), #25467 (2026-04-07), #25495 (2026-04-08), #25595 (2026-04-28), #27194 (2026-10-29), #27490 (2026-11-10) |
| T2 | ReplicatorTest | 6 | 1 | 0 | #25358 (2026-03-19), #25493 (2026-04-08), #25691 (2026-05-06), #25950 (2026-06-08), #27257 (2026-11-01), #27407 (2026-11-06) |
| T3 | AdminApiTest | 5 | 0 | 0 | #25692 (2026-05-06), #25847 (2026-05-21), #26249 (2026-07-27), #26872 (2026-10-12), #27470 (2026-11-09) |
| T4 | ExtensibleLoadManagerImplTest | 4 | 1 | 0 | #25378 (2026-03-21), #25596 (2026-04-28), #25976 (2026-06-08), #25977 (2026-06-08) |
| T5 | ResendRequestTest | 4 | 0 | 0 | #25343 (2026-03-18), #25364 (2026-03-19), #25828 (2026-05-20), #25852 (2026-05-22) |
| T6 | IsolatedBookieEnsemblePlacementPolicyTest | 4 | 0 | 1 | #25473 (2026-04-05), #25474 (2026-04-07), #25496 (2026-04-08), #26429 (2026-08-28) |
| T7 | ExtensibleLoadManagerTest | 4 | 0 | 0 | #25500 (2026-04-09), #25676 (2026-05-05), #25715 (2026-05-08), #27247 (2026-11-02) |
| T8 | SameAuthParamsLookupAutoClusterFailoverTest | 4 | 0 | 0 | #25563 (2026-04-22), #25566 (2026-04-22), #25675 (2026-05-05), #25892 (2026-06-02) |
| T9 | OneWayReplicatorUsingGlobalZKTest | 3 | 1 | 0 | #25313 (2026-03-12), #25389 (2026-03-23), #27429 (2026-11-06) |
| T10 | NonPersistentTopicTest | 3 | 3 | 0 | #25426 (2026-03-30), #27552 (2026-11-10), #27585 (2026-11-11) |
| T11 | NamespacesTest | 3 | 1 | 0 | #25641 (2026-05-01), #27442 (2026-11-07), #27564 (2026-11-10) |
| T12 | ManagedCursorTest | 3 | 2 | 0 | #25101 (2025-12-23), #25339 (2026-03-19), #27246 (2026-10-31) |
| T13 | BacklogQuotaManagerTest | 3 | 1 | 0 | #25680 (2026-05-06), #27249 (2026-10-31), #27430 (2026-11-06) |
| T14 | ProduceWithMessageIdTest | 3 | 0 | 0 | #25150 (2026-01-16), #25499 (2026-04-09), #27326 (2026-11-03) |
| T15 | OneWayReplicatorTest | 3 | 0 | 0 | #25316 (2026-03-12), #26554 (2026-09-12), #27429 (2026-11-06) |
| T16 | OneWayReplicatorDeduplicationTest | 3 | 0 | 0 | #25679 (2026-05-06), #26737 (2026-09-28), #27448 (2026-11-09) |
| T17 | DeadLetterTopicTest | 3 | 0 | 0 | #27152 (2026-10-29), #27583 (2026-11-11), #27662 (2026-11-21) |

### 5.4 "Same pattern" wording (claim a)

A count of fix PR bodies that say the bug shares a pattern with, or was copied from, other code (phrases such as
"same pattern", "same class of", "copied from", "sibling", "counterpart"):

| period | [fix] PRs | body says the bug shares a pattern with / was copied from other code |
|---|---|---|
| prior year | 426 | 4 (0.9%) |
| window | 1151 | 78 (6.8%) |

Confounded by description length, so the 7x rise is not a 7x rise in copied bugs. The manual labels are
firmer: 23 window fixes carry an S (sibling) label against 3 the year before. The single most explicit case is
#27054, whose description traces an unsafe intercept-then-serialize order from #8129 (2020) through four later
PRs that "copied the pattern" (#12301, #14613, #16062, #25070). That is one documented instance of claim (a),
not a rate.

## 6. Flaky tests (question 4)

| period | merged PRs | [fix][test] PRs | "flaky" in title or type/flaky-tests label | union (test-fix PRs) | …changing only test code | …also changing main sources | …other (build/CI files) | flaky-titled PRs changing main sources | product-scoped [fix] PRs (not test-scoped, not flaky-titled) whose body cites a flaky/intermittent test |
|---|---|---|---|---|---|---|---|---|---|
| prior year total | 725 | 73 | 52 | 82 (11%) | 72 (88%) | 8 (10%) | 2 | 5/52 | 3 |
| window total | 1936 | 245 | 153 | 254 (13%) | 236 (93%) | 11 (4%) | 7 | 7/153 | 47 |
| 2024-12 | 50 | 1 | 1 | 1 (2%) | 1 (100%) | 0 (0%) | 0 | 0/1 | 0 |
| 2025-01 | 57 | 6 | 5 | 7 (12%) | 7 (100%) | 0 (0%) | 0 | 0/5 | 0 |
| 2025-02 | 65 | 4 | 4 | 4 (6%) | 4 (100%) | 0 (0%) | 0 | 0/4 | 0 |
| 2025-03 | 58 | 5 | 2 | 5 (9%) | 4 (80%) | 0 (0%) | 1 | 0/2 | 0 |
| 2025-04 | 56 | 12 | 6 | 12 (21%) | 12 (100%) | 0 (0%) | 0 | 0/6 | 1 |
| 2025-05 | 69 | 13 | 6 | 13 (19%) | 10 (77%) | 3 (23%) | 0 | 1/6 | 1 |
| 2025-06 | 45 | 1 | 1 | 1 (2%) | 1 (100%) | 0 (0%) | 0 | 0/1 | 0 |
| 2025-07 | 74 | 2 | 5 | 5 (7%) | 4 (80%) | 1 (20%) | 0 | 1/5 | 0 |
| 2025-08 | 58 | 4 | 4 | 5 (9%) | 5 (100%) | 0 (0%) | 0 | 0/4 | 1 |
| 2025-09 | 67 | 2 | 3 | 3 (4%) | 2 (67%) | 1 (33%) | 0 | 1/3 | 0 |
| 2025-10 | 57 | 12 | 9 | 14 (25%) | 11 (79%) | 2 (14%) | 1 | 2/9 | 0 |
| 2025-11 | 69 | 11 | 6 | 12 (17%) | 11 (92%) | 1 (8%) | 0 | 0/6 | 0 |
| 2025-12 | 44 | 3 | 3 | 4 (9%) | 3 (75%) | 0 (0%) | 1 | 0/3 | 0 |
| 2026-01 | 50 | 4 | 5 | 6 (12%) | 4 (67%) | 1 (17%) | 1 | 1/5 | 1 |
| 2026-02 | 50 | 6 | 1 | 6 (12%) | 5 (83%) | 0 (0%) | 1 | 0/1 | 0 |
| 2026-03 | 122 | 31 | 28 | 34 (28%) | 30 (88%) | 3 (9%) | 1 | 2/28 | 5 |
| 2026-04 | 129 | 28 | 25 | 29 (22%) | 28 (97%) | 0 (0%) | 1 | 0/25 | 3 |
| 2026-05 | 142 | 25 | 16 | 25 (18%) | 24 (96%) | 1 (4%) | 0 | 0/16 | 3 |
| 2026-06 | 140 | 13 | 12 | 14 (10%) | 12 (86%) | 2 (14%) | 0 | 2/12 | 8 |
| 2026-07 | 81 | 6 | 5 | 6 (7%) | 6 (100%) | 0 (0%) | 0 | 0/5 | 5 |
| 2026-08 | 82 | 4 | 3 | 4 (5%) | 3 (75%) | 1 (25%) | 0 | 1/3 | 2 |
| 2026-09 | 256 | 24 | 7 | 24 (9%) | 22 (92%) | 1 (4%) | 1 | 0/7 | 0 |
| 2026-10 | 413 | 24 | 14 | 25 (6%) | 24 (96%) | 1 (4%) | 0 | 1/14 | 4 |
| 2026-11 | 427 | 77 | 34 | 77 (18%) | 75 (97%) | 1 (1%) | 1 | 0/34 | 16 |

Of the 254 test-fix PRs in the window, 236 (93%) changed only test code and 11 (4%) also changed main sources
(8 of 82, 10%, the year before). Those 11:

| PR | merged | title | main-source files | main lines changed |
|---|---|---|---|---|
| #25110 | 2026-01-12 | [fix][broker] Fix markDeletedPosition race condition in ManagedLedgerImpl.maybeUpdateCursorBeforeTrimmingConsu | 4 | 147 |
| #25347 | 2026-03-18 | [fix][test] Fix flaky MetadataStoreTest.testThreadSwitchOfZkMetadataStore | 1 | 1 |
| #25376 | 2026-03-21 | [fix][test] Fix thread leaks in multiple tests and KinesisSink | 1 | 3 |
| #25388 | 2026-03-23 | [fix][client] Fix stale Healthy state in SameAuthParamsLookupAutoClusterFailover causing flaky test | 1 | 5 |
| #25690 | 2026-05-06 | [fix][test] Make LocalBookkeeperEnsemble robust to port race and partial-setup cleanup | 1 | 54 |
| #25948 | 2026-06-06 | [fix][test] Fix flaky SaslAuthenticateTest.testMaxInflightContext() test | 1 | 11 |
| #25946 | 2026-06-07 | [fix][broker] Fix tableview divergence in ServiceUnitStateTableViewSyncer causing flaky tests | 1 | 186 |
| #26429 | 2026-08-28 | [fix][test] Fix flaky IsolatedBookieEnsemblePlacementPolicyTest by awaiting the initial rack config load | 1 | 33 |
| #26611 | 2026-09-17 | [fix][test] Avoid unsafe cleanup between shared-cluster tests | 2 | 31 |
| #26806 | 2026-10-08 | [fix][test] Fix flaky ScalableTopicControllerAutoScaleTest.testRebucketCooldownSurvivesLeaderFailover | 1 | 11 |
| #27331 | 2026-11-03 | [fix][test] Fix ServerCnxTest.testSendWithoutSchemaVersionFromAutoProduceBytesProducer failing since #27314 | 1 | 6 |

That 4% understates how often a flaky test was a product bug, because such fixes are usually titled as product
fixes. The last column of the monthly table counts product-scoped fixes whose description cites a flaky or
intermittently failing test: 47 in the window against 3 the year before. I read 16 of the 47: 13 were genuine
(a product race found through a flaky test), 3 only mentioned the `flaky` test group. Scaling by that, roughly
38 + 11 = 49 of about 290 flaky-test investigations (17%) ended in a product change. The 3-to-47 rise is partly
longer descriptions again. *Medium for the 4%, low for the 17%.*

## 7. AI attribution (question 5)

Markers searched in the squash commit message and the PR body: `Co-authored-by:` naming an AI tool or its
no-reply address; `Assisted-by:` / `Generated-by:` trailers; a "Generated with [tool]" footer; a sentence
stating AI assistance ("prepared with the assistance of Claude Code", "AI-assisted"). "Named only in passing"
(PRs about `AGENTS.md`, Copilot review instructions and the like) is listed but not counted as a marker.
The PR-template sentence "If you use an AI coding assistant, see AGENTS.md" and Dependabot changelogs are
excluded. `AGENTS.md` (added by #25871 in May 2026) asks contributors to *consider* an `Assisted-by` trailer; it
is optional.

| period | merged PRs | PRs with an explicit AI-assistance marker | Co-authored-by: <AI tool> (commit) | Assisted-by / Generated-by trailer | "Generated with [tool]" footer | prose statement of AI assistance | tool named only in passing | tools named |
|---|---|---|---|---|---|---|---|---|
| prior year total | 725 | 14 (1.9%) | 8 | 0 | 10 | 0 | 2 | Claude 13, Copilot 2 |
| window total | 1936 | 99 (5.1%) | 37 | 7 | 18 | 48 | 5 | Claude 87, Codex/OpenAI 11, Copilot 9, Gemini 1, other 1, Cursor 1 |
| 2024-12 | 50 | 0 (0.0%) | 0 | 0 | 0 | 0 | 0 | – |
| 2025-01 | 57 | 0 (0.0%) | 0 | 0 | 0 | 0 | 0 | – |
| 2025-02 | 65 | 2 (3.1%) | 2 | 0 | 0 | 0 | 0 | Copilot 2 |
| 2025-03 | 58 | 0 (0.0%) | 0 | 0 | 0 | 0 | 0 | – |
| 2025-04 | 56 | 0 (0.0%) | 0 | 0 | 0 | 0 | 0 | – |
| 2025-05 | 69 | 0 (0.0%) | 0 | 0 | 0 | 0 | 0 | – |
| 2025-06 | 45 | 0 (0.0%) | 0 | 0 | 0 | 0 | 0 | – |
| 2025-07 | 74 | 8 (10.8%) | 4 | 0 | 8 | 0 | 1 | Claude 8 |
| 2025-08 | 58 | 2 (3.4%) | 1 | 0 | 1 | 0 | 1 | Claude 3 |
| 2025-09 | 67 | 0 (0.0%) | 0 | 0 | 0 | 0 | 0 | – |
| 2025-10 | 57 | 2 (3.5%) | 1 | 0 | 1 | 0 | 0 | Claude 2 |
| 2025-11 | 69 | 0 (0.0%) | 0 | 0 | 0 | 0 | 0 | – |
| 2025-12 | 44 | 0 (0.0%) | 0 | 0 | 0 | 0 | 0 | – |
| 2026-01 | 50 | 0 (0.0%) | 0 | 0 | 0 | 0 | 0 | – |
| 2026-02 | 50 | 3 (6.0%) | 3 | 0 | 0 | 0 | 0 | Copilot 2, Claude 1 |
| 2026-03 | 122 | 9 (7.4%) | 6 | 0 | 4 | 0 | 1 | Claude 9, Copilot 1 |
| 2026-04 | 129 | 3 (2.3%) | 3 | 0 | 0 | 0 | 2 | Copilot 4, Claude 1 |
| 2026-05 | 142 | 1 (0.7%) | 1 | 0 | 0 | 0 | 1 | Claude 2, Codex/OpenAI 1, Copilot 1, Gemini 1, other 1 |
| 2026-06 | 140 | 3 (2.1%) | 1 | 2 | 0 | 0 | 0 | Claude 3 |
| 2026-07 | 81 | 1 (1.2%) | 1 | 0 | 1 | 0 | 0 | Claude 1 |
| 2026-08 | 82 | 10 (12.2%) | 3 | 0 | 0 | 7 | 0 | Claude 9, Codex/OpenAI 2, Copilot 1 |
| 2026-09 | 256 | 21 (8.2%) | 3 | 3 | 6 | 12 | 0 | Claude 20, Codex/OpenAI 3 |
| 2026-10 | 413 | 30 (7.3%) | 5 | 1 | 2 | 25 | 1 | Claude 27, Cursor 1, Codex/OpenAI 1 |
| 2026-11 | 427 | 18 (4.2%) | 11 | 1 | 5 | 4 | 0 | Claude 14, Codex/OpenAI 4 |

By author class (window):

| period | merged PRs | PRs with an explicit AI-assistance marker | authors with ≥1 marked PR | Co-authored-by: <AI tool> (commit) | Assisted-by / Generated-by trailer | "Generated with [tool]" footer | prose statement of AI assistance | tool named only in passing | tools named |
|---|---|---|---|---|---|---|---|---|---|
| top-2 committers | 1059 | 48 (4.5%) | 2 of 2 | 7 | 3 | 1 | 38 | 3 | Claude 49, Codex/OpenAI 5, Copilot 3, Gemini 1, other 1 |
| other committers | 348 | 25 (7.2%) | 4 of 24 | 17 | 0 | 5 | 3 | 1 | Claude 17, Copilot 5, Codex/OpenAI 2 |
| non-committers | 490 | 26 (5.3%) | 14 of 119 | 13 | 4 | 12 | 7 | 1 | Claude 21, Codex/OpenAI 4, Copilot 1, Cursor 1 |
| bot | 39 | 0 (0.0%) | 0 of 1 | 0 | 0 | 0 | 0 | 0 | – |

| month | top-2 committers | other committers | non-committers |
|---|---|---|---|
| 2025-12 | 0/20 (0%) | 0/9 (0%) | 0/14 (0%) |
| 2026-01 | 0/13 (0%) | 0/24 (0%) | 0/11 (0%) |
| 2026-02 | 0/10 (0%) | 3/22 (14%) | 0/18 (0%) |
| 2026-03 | 6/99 (6%) | 3/10 (30%) | 0/11 (0%) |
| 2026-04 | 1/87 (1%) | 2/25 (8%) | 0/17 (0%) |
| 2026-05 | 0/94 (0%) | 0/13 (0%) | 1/32 (3%) |
| 2026-06 | 2/93 (2%) | 1/15 (7%) | 0/32 (0%) |
| 2026-07 | 0/28 (0%) | 0/23 (0%) | 1/28 (4%) |
| 2026-08 | 7/51 (14%) | 3/24 (12%) | 0/6 (0%) |
| 2026-09 | 12/177 (7%) | 0/25 (0%) | 9/53 (17%) |
| 2026-10 | 20/186 (11%) | 1/95 (1%) | 9/128 (7%) |
| 2026-11 | 0/201 (0%) | 12/63 (19%) | 6/140 (4%) |

Why the earlier "~100 bodies a month" figure was wrong:

| month | merged PRs | body matches naive AI keyword list incl. "cursor" | body contains "cursor" (Pulsar ManagedCursor etc.) | naive list without "cursor" | body contains the PR-template line "If you use an AI coding assistant, see AGENTS.md" | naive list without "cursor" and without the template line | explicit AI-assistance marker (this analysis) |
|---|---|---|---|---|---|---|---|
| 2025-12 | 44 | 4 | 4 | 0 | 0 | 0 | 0 |
| 2026-01 | 50 | 6 | 6 | 0 | 0 | 0 | 0 |
| 2026-02 | 50 | 1 | 1 | 0 | 0 | 0 | 3 |
| 2026-03 | 122 | 14 | 9 | 5 | 0 | 5 | 9 |
| 2026-04 | 129 | 13 | 10 | 3 | 0 | 3 | 3 |
| 2026-05 | 142 | 16 | 15 | 3 | 0 | 3 | 1 |
| 2026-06 | 140 | 22 | 16 | 6 | 4 | 2 | 3 |
| 2026-07 | 81 | 15 | 9 | 6 | 5 | 1 | 1 |
| 2026-08 | 82 | 15 | 8 | 9 | 2 | 7 | 10 |
| 2026-09 | 256 | 64 | 46 | 26 | 3 | 23 | 21 |
| 2026-10 | 413 | 99 | 72 | 34 | 6 | 28 | 30 |
| 2026-11 | 427 | 96 | 82 | 18 | 1 | 17 | 18 |

Marked against unmarked (bots excluded; PRs merged before 2026-10-31 so the 30-day columns are complete):

| group (window PRs merged before 2026-10-31) | n | median size | p90 size | median hours to merge | p90 hours to merge | [fix] share | target of a C/I fix ≤30 d (reference) | lines rewritten by a fix ≤30 d (SZZ, PRs touching main) |
|---|---|---|---|---|---|---|---|---|
| AI-marked (explicit) | 81 | 229 | 1907 | 20.2 | 413 | 30% | 6 (7.4%) | 10/60 (16.7%) |
| unmarked | 1401 | 101 | 796 | 17.9 | 653 | 59% | 89 (6.4%) | 81/924 (8.8%) |
| top-2 committers: AI-marked | 48 | 342 | 3557 | 12.2 | 185 | 17% | 2 (4.2%) | 6/31 (19.4%) |
| top-2 committers: unmarked | 800 | 103 | 1041 | 7.2 | 75 | 51% | 49 (6.1%) | 45/425 (10.6%) |
| other committers: AI-marked | 13 | 204 | 694 | 56.6 | 1073 | 38% | 2 (15.4%) | 1/11 (9.1%) |
| other committers: unmarked | 271 | 116 | 576 | 59.8 | 4789 | 65% | 21 (7.7%) | 20/230 (8.7%) |
| non-committers: AI-marked | 20 | 167 | 651 | 49.5 | 2092 | 55% | 2 (10.0%) | 3/18 (16.7%) |
| non-committers: unmarked | 330 | 83 | 488 | 93.2 | 3959 | 73% | 19 (5.8%) | 16/269 (5.9%) |
| authors with both kinds (10 authors): AI-marked | 65 | 258 | 2816 | 16.1 | 375 | 26% | 5 (7.7%) | 8/46 (17.4%) |
| authors with both kinds: unmarked | 893 | 104 | 1027 | 8.5 | 92 | 52% | 57 (6.4%) | 52/503 (10.3%) |

| PR size (lines) | SZZ ≤30 d: AI-marked | SZZ ≤30 d: unmarked | Fisher p | C/I ref ≤30 d: AI-marked | C/I ref ≤30 d: unmarked | Fisher p |
|---|---|---|---|---|---|---|
| 0–200 | 4/25 (16%) | 16/515 (3%) | 0.01 | 1/37 (3%) | 43/918 (5%) | 1.00 |
| 200–1000 | 4/22 (18%) | 39/318 (12%) | 0.50 | 4/27 (15%) | 33/374 (9%) | 0.30 |
| 1000–∞ | 2/13 (15%) | 26/91 (29%) | 0.51 | 1/17 (6%) | 13/109 (12%) | 0.69 |
| 0–∞ | 10/60 (17%) | 81/924 (9%) | 0.06 | 6/81 (7%) | 89/1401 (6%) | 0.64 |

Confounders, stated plainly. A marker means the author chose to disclose, not that the code was generated;
no marker means nothing at all (the same two authors marked 11% of their PRs one month and none the next).
Marked PRs differ in type (30% fixes against 59%) and size. Squash merging keeps `Co-authored-by` trailers only
if the merger leaves them in the commit message. So the comparison above is between "disclosed" and
"undisclosed", and the honest summary is: no detectable difference in later fixes, on 81 PRs.

Indirect indicators (not attribution):

| month | non-bot PRs | median PR body length (chars) | top-2 committers | other committers | non-committers | max PRs merged by one author | median PRs per active author | authors with ≥10 merged PRs |
|---|---|---|---|---|---|---|---|---|
| 2024-12 | 49 | 1138 | 714 | 1138 | 1224 | 8 | 1 | 0 |
| 2025-01 | 57 | 1078 | 820 | 1205 | 1158 | 19 | 2 | 1 |
| 2025-02 | 62 | 1298 | 1232 | 1585 | 623 | 13 | 2 | 1 |
| 2025-03 | 58 | 1191 | 504 | 1217 | 1290 | 10 | 1 | 1 |
| 2025-04 | 56 | 1006 | 890 | 1191 | 1014 | 18 | 2 | 2 |
| 2025-05 | 69 | 933 | 650 | 1153 | 1513 | 34 | 2 | 1 |
| 2025-06 | 45 | 1195 | 994 | 1255 | 1149 | 4 | 1 | 1 |
| 2025-07 | 74 | 1455 | 892 | 1751 | 1673 | 17 | 2 | 2 |
| 2025-08 | 58 | 1022 | 654 | 990 | 1460 | 15 | 2 | 2 |
| 2025-09 | 66 | 1457 | 783 | 1478 | 1501 | 17 | 1 | 2 |
| 2025-10 | 56 | 1468 | 428 | 1662 | 1785 | 15 | 2 | 1 |
| 2025-11 | 68 | 1337 | 656 | 1360 | 2076 | 22 | 1 | 1 |
| 2025-12 | 43 | 821 | 612 | 1097 | 1357 | 20 | 2 | 1 |
| 2026-01 | 48 | 1025 | 479 | 1329 | 1173 | 13 | 1 | 1 |
| 2026-02 | 50 | 1147 | 427 | 1037 | 1339 | 8 | 1 | 0 |
| 2026-03 | 120 | 1156 | 1118 | 1830 | 1860 | 79 | 1 | 2 |
| 2026-04 | 129 | 1428 | 1542 | 1233 | 1550 | 62 | 1 | 3 |
| 2026-05 | 139 | 1938 | 2034 | 1184 | 1750 | 59 | 1 | 2 |
| 2026-06 | 140 | 2511 | 2614 | 2625 | 1933 | 49 | 2 | 3 |
| 2026-07 | 79 | 2147 | 2449 | 2102 | 1625 | 20 | 1 | 2 |
| 2026-08 | 81 | 3678 | 4879 | 2900 | 1420 | 50 | 1 | 1 |
| 2026-09 | 255 | 2532 | 2661 | 2255 | 2422 | 149 | 1 | 3 |
| 2026-10 | 409 | 3016 | 4553 | 2583 | 2505 | 93 | 1 | 6 |
| 2026-11 | 404 | 3901 | 5726 | 3006 | 2544 | 174 | 1 | 8 |

## 8. Time to merge (question 6)

| group | n | p25 h | median h | p75 h | p90 h | <1 h | <24 h | >7 d | >30 d |
|---|---|---|---|---|---|---|---|---|---|
| prior year total | 725 | 9.0 | 32.7 | 146.0 | 660 | 0% | 44% | 23% | 10% |
| window total | 1936 | 4.6 | 17.9 | 96.3 | 494 | 1% | 56% | 18% | 8% |
| 2024-12 | 50 | 17.7 | 37.2 | 102.2 | 309 | 0% | 36% | 20% | 8% |
| 2025-01 | 57 | 13.7 | 37.8 | 97.7 | 653 | 0% | 39% | 23% | 11% |
| 2025-02 | 65 | 8.8 | 23.4 | 261.9 | 958 | 0% | 54% | 28% | 12% |
| 2025-03 | 58 | 17.2 | 64.9 | 172.1 | 851 | 2% | 31% | 26% | 12% |
| 2025-04 | 56 | 6.0 | 22.4 | 97.9 | 580 | 0% | 54% | 20% | 7% |
| 2025-05 | 69 | 5.1 | 17.0 | 44.2 | 119 | 0% | 64% | 9% | 1% |
| 2025-06 | 45 | 12.8 | 67.8 | 219.1 | 1349 | 0% | 33% | 29% | 18% |
| 2025-07 | 74 | 11.7 | 49.6 | 239.6 | 493 | 0% | 39% | 30% | 8% |
| 2025-08 | 58 | 13.3 | 54.0 | 208.0 | 1479 | 0% | 38% | 28% | 16% |
| 2025-09 | 67 | 8.6 | 31.8 | 163.0 | 984 | 1% | 43% | 25% | 12% |
| 2025-10 | 57 | 7.3 | 46.4 | 215.1 | 399 | 0% | 42% | 28% | 5% |
| 2025-11 | 69 | 3.7 | 20.1 | 111.0 | 733 | 0% | 52% | 19% | 10% |
| 2025-12 | 44 | 9.6 | 22.9 | 92.6 | 267 | 0% | 55% | 16% | 7% |
| 2026-01 | 50 | 7.9 | 25.2 | 372.6 | 1729 | 2% | 50% | 36% | 16% |
| 2026-02 | 50 | 10.3 | 43.2 | 114.1 | 595 | 0% | 46% | 24% | 4% |
| 2026-03 | 122 | 3.7 | 18.1 | 54.8 | 136 | 2% | 57% | 7% | 2% |
| 2026-04 | 129 | 3.9 | 13.5 | 68.1 | 204 | 2% | 63% | 13% | 3% |
| 2026-05 | 142 | 3.3 | 13.3 | 32.7 | 131 | 1% | 70% | 8% | 1% |
| 2026-06 | 140 | 4.9 | 13.3 | 50.5 | 152 | 2% | 63% | 8% | 1% |
| 2026-07 | 81 | 6.0 | 26.7 | 159.5 | 468 | 0% | 47% | 25% | 5% |
| 2026-08 | 82 | 11.3 | 30.1 | 154.8 | 407 | 1% | 43% | 22% | 9% |
| 2026-09 | 256 | 3.2 | 9.3 | 29.5 | 175 | 2% | 70% | 11% | 7% |
| 2026-10 | 413 | 5.9 | 28.3 | 442.5 | 18062 | 0% | 48% | 31% | 23% |
| 2026-11 | 427 | 4.6 | 20.8 | 123.9 | 292 | 2% | 51% | 19% | 3% |

| group | n | p25 h | median h | p75 h | p90 h | <1 h | <24 h | >7 d | >30 d |
|---|---|---|---|---|---|---|---|---|---|
| prev / top-2 committers | 206 | 3.2 | 10.5 | 24.1 | 74 | 1% | 75% | 5% | 3% |
| prev / other committers | 347 | 16.9 | 54.4 | 215.9 | 897 | 0% | 34% | 29% | 12% |
| prev / non-committers | 165 | 19.7 | 71.9 | 300.2 | 964 | 0% | 30% | 35% | 15% |
| prev / bot | 7 | 38.1 | 62.7 | 254.3 | 479 | 0% | 29% | 29% | 0% |
| cur / top-2 committers | 1059 | 2.7 | 7.1 | 20.8 | 65 | 3% | 78% | 4% | 1% |
| cur / other committers | 348 | 18.3 | 90.9 | 396.4 | 3035 | 0% | 31% | 38% | 17% |
| cur / non-committers | 490 | 28.9 | 96.8 | 330.4 | 2219 | 0% | 22% | 38% | 17% |
| cur / bot | 39 | 8.0 | 12.4 | 13.7 | 18 | 3% | 92% | 0% | 0% |
| window Dec–Aug / top-2 committers | 495 | 3.2 | 10.6 | 25.7 | 86 | 2% | 74% | 5% | 1% |
| window Dec–Aug / other committers | 165 | 12.1 | 65.8 | 269.9 | 646 | 1% | 37% | 33% | 9% |
| window Dec–Aug / non-committers | 169 | 19.8 | 59.5 | 187.6 | 477 | 0% | 28% | 27% | 7% |
| window Sep–Nov / top-2 committers | 564 | 2.2 | 5.2 | 16.7 | 47 | 3% | 82% | 3% | 2% |
| window Sep–Nov / other committers | 183 | 25.1 | 143.1 | 677.9 | 20446 | 0% | 25% | 43% | 24% |
| window Sep–Nov / non-committers | 321 | 39.1 | 131.8 | 456.3 | 7589 | 0% | 18% | 43% | 22% |

| month | top-2 n | top-2 median h | top-2 p90 h | other comm. n | other comm. median h | other comm. p90 h | non-comm. n | non-comm. median h | non-comm. p90 h |
|---|---|---|---|---|---|---|---|---|---|
| 2025-12 | 20 | 9.7 | 389 | 9 | 19.0 | 77 | 14 | 61.1 | 480 |
| 2026-01 | 13 | 14.1 | 495 | 24 | 71.0 | 1881 | 11 | 262.0 | 467 |
| 2026-02 | 10 | 12.0 | 274 | 22 | 39.8 | 591 | 18 | 57.9 | 501 |
| 2026-03 | 99 | 11.9 | 78 | 10 | 332.9 | 1329 | 11 | 69.7 | 130 |
| 2026-04 | 87 | 13.2 | 82 | 25 | 36.1 | 531 | 17 | 42.6 | 550 |
| 2026-05 | 94 | 6.6 | 35 | 13 | 107.5 | 487 | 32 | 32.1 | 234 |
| 2026-06 | 93 | 9.8 | 82 | 15 | 22.5 | 317 | 32 | 48.9 | 261 |
| 2026-07 | 28 | 5.8 | 22 | 23 | 67.8 | 468 | 28 | 136.7 | 595 |
| 2026-08 | 51 | 11.3 | 336 | 24 | 149.5 | 969 | 6 | 97.3 | 4898 |
| 2026-09 | 177 | 5.1 | 28 | 25 | 37.1 | 1363 | 53 | 61.5 | 2099 |
| 2026-10 | 186 | 6.3 | 69 | 95 | 97.9 | 24040 | 128 | 223.7 | 30569 |
| 2026-11 | 201 | 4.8 | 47 | 63 | 152.1 | 566 | 140 | 105.3 | 432 |

| group | n | p25 h | median h | p75 h | p90 h | <1 h | <24 h | >7 d | >30 d |
|---|---|---|---|---|---|---|---|---|---|
| window size 0–10 | 266 | 2.6 | 7.6 | 19.4 | 78 | 3% | 77% | 5% | 3% |
| window size 10–50 | 391 | 2.8 | 9.4 | 32.8 | 113 | 3% | 71% | 8% | 4% |
| window size 50–200 | 598 | 5.2 | 21.9 | 103.9 | 1088 | 1% | 52% | 19% | 11% |
| window size 200–1000 | 525 | 9.3 | 36.5 | 203.8 | 707 | 1% | 42% | 29% | 10% |
| window size 1000–∞ | 156 | 14.4 | 54.0 | 284.3 | 746 | 1% | 42% | 32% | 10% |

The speed-up in the overall median (32.7 h → 17.9 h) is a composition effect: the two fast-merging committers
went from 28% to 55% of PRs. Within classes it went the other way for everyone else: other committers 54 h → 91 h,
non-committers 72 h → 97 h, and in Sep–Nov 2026 143 h and 132 h. At most 3% of PRs in any class merge in
under an hour.

PRs that had been open a long time when merged:

| month | merged PRs | opened >180 d before merge | opened >365 d before merge | author classes of the >180 d ones |
|---|---|---|---|---|
| 2024-12 | 50 | 2 | 1 | other committers 2 |
| 2025-01 | 57 | 1 | 0 | other committers 1 |
| 2025-02 | 65 | 0 | 0 | – |
| 2025-03 | 58 | 1 | 1 | non-committers 1 |
| 2025-04 | 56 | 0 | 0 | – |
| 2025-05 | 69 | 0 | 0 | – |
| 2025-06 | 45 | 3 | 1 | other committers 3 |
| 2025-07 | 74 | 0 | 0 | – |
| 2025-08 | 58 | 4 | 1 | other committers 3, non-committers 1 |
| 2025-09 | 67 | 3 | 0 | non-committers 3 |
| 2025-10 | 57 | 0 | 0 | – |
| 2025-11 | 69 | 2 | 2 | other committers 1, non-committers 1 |
| 2025-12 | 44 | 1 | 1 | top-2 committers 1 |
| 2026-01 | 50 | 0 | 0 | – |
| 2026-02 | 50 | 0 | 0 | – |
| 2026-03 | 122 | 0 | 0 | – |
| 2026-04 | 129 | 1 | 0 | other committers 1 |
| 2026-05 | 142 | 0 | 0 | – |
| 2026-06 | 140 | 1 | 0 | top-2 committers 1 |
| 2026-07 | 81 | 0 | 0 | – |
| 2026-08 | 82 | 2 | 0 | non-committers 1, top-2 committers 1 |
| 2026-09 | 256 | 4 | 1 | other committers 2, non-committers 2 |
| 2026-10 | 413 | 64 | 55 | non-committers 31, other committers 27, top-2 committers 6 |
| 2026-11 | 427 | 4 | 3 | other committers 2, non-committers 2 |

## 9. What does not support the claims, and what would falsify them

Evidence against, or weaker than the claims need:

- **The fix share is flat.** If bug fixing were degenerating (b), fixes should take a growing share of the work.
  59% and 59%; product fixes 41% and 42%.
- **Most fixes repair old code, not this year's code.** 59% of window fixes rewrite only lines older than a
  year, the median changed line is 3.5 years old, and for 21% of the fixes that name a culprit the culprit merged
  more than a year earlier (some in 2019–2021). A large part of the 2026 fix volume is a sweep of long-standing latent
  bugs, which is the opposite of slop compounding.
- **Fixes touch fresh code no more than other work does.** The non-fix control touches 30-day-old lines as often
  or more often. Recency in blame is churn, not defect density.
- **Volume alone did not raise the escaped-defect rate.** March–June 2026 ran at 122–142 merged PRs a month,
  2–3x the earlier level, and December 2025 – August 2026 as a whole shows the same 30-day rate as the prior year
  (5.7% against 6.1% for PRs touching main, by named references). The doubling appears only in September–October,
  together with a sevenfold rise in fix activity, which by itself raises the chance that a recent defect is found
  within 30 days. Year against year the difference is not significant (p = 0.07–0.08). September 2025, a 67-PR
  month, reached 9.0% on its own.
- **Fast merges and self-merges are not repaired more often.** Under 24 h: 5.4%; 24 h or more: 7.6%. Self-merged
  6.7% against 6.1%. The two top committers 6.0%. This is confounded by size (small PRs merge fast), but it
  does not show review speed as a driver.
- **Chains are short.** 70% of the reference groups are a single fix of a single PR; the longest path is 5.
- **Same-file fix clusters are mostly unrelated bugs.** Of 48 fix PRs in `PersistentTopic.java`, 6 pairs name
  each other.
- **Tests grow faster than code.** 2.9 test lines per main line in fixes, up from 1.9.
- **AI-marked PRs show no difference**, and with 5% disclosure nothing about AI-written code can be concluded in
  either direction from this data.
- **Fewer reverts despite more volume** fits "defects are fixed forward" (d), but it also fits "fewer changes
  were bad enough to revert". This data cannot separate the two.

What supports them:

- (d) is supported outright: 3 reverts against 227 named repairs.
- (b) has support in the shape of fixes: add-to-delete ratio 2.2 (3.3 in Sep–Nov), 7% of fixes shrink code,
  hot files up 12–54% with fixes supplying most of the growth, `[fix]` PRs repaired 3x as often as `[improve]`
  PRs, 68% of repaired PRs being fixes themselves, and named cases of symptom patching (R1: five patches
  to one test class before the cause was fixed; #25620 says an earlier PR "bumped from 3s to 15s … to mask the symptom"; #25638 calls
  three earlier timeout increases "treating that symptom").
- (a) has anecdotes (#27054, the 23 sibling fixes) but no rate; this slice cannot measure copying.
- (c) is outside this slice. What this slice adds: the escaped-defect rate doubled in September–October 2026
  (finding 5), two people merge 72% of PRs, and at 180–200 authored PRs a month between them their median time
  to merge is about 5 hours, while everyone else's has slowed to 5–6 days.

What would falsify, with data not available here:

- For (b): if cyclomatic complexity or branch count per method in the hot files were flat while lines grew
  (growth being tests-in-main, comments or extracted helpers), the line-count evidence would not mean complexity.
- For (d) and finding 4: a second rater disagreeing on more than about a quarter of the C/I labels would move the
  19.7% outside its interval; the labels file is there to be re-rated.
- For the escaped-defect trend: re-running after February 2027, when all window PRs have 90 days of follow-up.
  If Sep–Nov 2026 PRs settle near the 5.4% 90-day rate of Dec–Aug once fix activity returns to normal, the
  September–October doubling was a detection effect; if PRs merged after the sweep keep being repaired at
  9–11%, it was a quality effect.
- For AI attribution: session-level data (which PRs were agent-authored) would be needed; markers cannot do it.

## 10. Caveats that apply throughout

- **Right-censoring.** The window ends at the data. November PRs have had under 30 days to be repaired and
  Sep–Oct PRs under 90; rows are annotated, and summary rates use PRs merged before 2026-10-31 (30-day) or
  2026-09-01 (90-day).
- **Description length is a confounder for everything text-based** (references, "same pattern", flaky
  citations, AI statements): the median body tripled.
- **Squash merges.** One commit per PR makes blame-to-PR mapping exact, but blame sees only the final state of each PR.
- **Two authors dominate.** Any window-wide average is mostly a statement about how two people work; class
  breakdowns are given wherever it matters.
- **Titles are self-declared.** `[fix]` versus `[improve]` is the author's call; 70 `[fix][sec]` PRs are
  dependency upgrades.
- **October 2026** contains 64 long-open PRs merged in a backlog clean-up, which distorts that month's
  authorship and time-to-merge rows (not the fix-on-fix rows, which key on merge date).
- **Not measured here:** review comments, approvals, CI results, backports, production incidents. "Defect"
  throughout means "something a later PR on master said it repaired".

## 11. Scripts and data

Scripts (`<scratch>/scripts/prstats/`), run in this order with `S` set to the scratchpad and `R` to the repository
worktree, as `python3 -I <script>`:

| script | does |
|---|---|
| `01_gitlog.py` | dumps `master` log since 2024-11-01 with bodies and numstat → `data/prstats/gitlog.json` |
| `02_build.py` | joins `gh` JSON and git data, classifies files, parses titles → `data/prstats/prs.json` |
| `common.py` | shared helpers: periods, author classes, category tests, AI-marker detection |
| `03_volume.py` | sections 3 and 8 |
| `04_history_map.py` | full-history PR number → merge commit map; candidate mass commits |
| `05_szz.py` | blame attribution (`--no-ignore`, `--control` variants) → `data/prstats/szz*.json` |
| `06_refs.py` | extracts references to earlier merged PRs with sentence context → `data/prstats/refs.json` |
| `07_labels.py` | merges manual labels (`data/prstats/labels-*.txt`) → `data/prstats/links.json` |
| `08_fixonfix.py` | section 4 tables |
| `09_chains.py` | section 5 tables and `data/prstats/clusters.json` |
| `10_flaky_ai.py` | sections 6 and 7, volume correlation |
| `11_checks.py` | samples for manual precision checks, size-stratified AI comparison, confidence intervals, Fisher tests |
| `12_extras.py` | keyword false-positive check, add/delete balance, hot-file growth, "same pattern" wording |
| `13_szz_sample.py` | sample of unlabelled blame pairs for the precision estimate in 4.3 |
| `14_crosscheck.py` | cross-check of the merged-PR set against `data/review/prs.json` |
| `16_union.py` | overlap of the two methods, chain-depth distribution, September–October split with control and size bands |
| `15_report.py` | assembles this document from the table fragments (run last) |

Table fragments and run logs: `<scratch>/findings/prstats-tables/`. The blame ignore list:
`<scratch>/data/prstats/ignore-revs-curated.txt`.
