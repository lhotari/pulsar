#!/usr/bin/env python3
"""Assemble findings/01-pr-statistics.md from the narrative below and the generated table fragments in
findings/prstats-tables/ (so every table in the document is script output, not retyped)."""
import os, re, json
S = os.environ['S']; T = f'{S}/findings/prstats-tables'
def tab(name):
    return open(f'{T}/{name}.md').read().strip() + '\n'
def rclusters(n):
    txt = open(f'{T}/q3a-reference-components.md').read()
    parts = re.split(r'\n(?=\*\*R\d+\. )', txt)
    return '\n'.join(p.strip() + '\n' for p in parts if re.match(r'\*\*R(\d+)\. ', p) and int(re.match(r'\*\*R(\d+)\. ', p).group(1)) <= n)
def fcompact(n):
    cl = json.load(open(f'{S}/data/prstats/clusters.json'))
    out = ''
    for c in cl:
        if c['kind'] == 'file' and int(c['id'][1:]) <= n:
            out += f"- **{c['id']} `{c['file']}`** ({len(c['prs'])}): " + ', '.join(f'#{x}' for x in c['prs']) + '\n'
    return out
SP = S
doc = f"""# Apache Pulsar merged-PR statistics, 2025-11-30 .. 2026-11-29, with prior-year comparison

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

{tab('q1a-volume-size')}
March 2026's churn includes the Maven-to-Gradle migration and the removal of the IO connectors (115k deleted
lines), so churn in that month is not comparable with the others.

### 3.2 Type mix

{tab('q1b-type-mix')}
### 3.3 Scope mix (first scope tag; window months)

{tab('q1c-scope-mix')}
Type by scope, window:

{tab('q1c2-type-by-scope-window')}
`[fix][sec]` PRs (70) are dependency upgrades, so "fix" overstates code fixes by about 6 points; use the
"touches main" rows where that matters.

### 3.4 Test-only, flaky, dependency, build shares

Method: *test-only* = every changed file is in the test category. *Flaky* = "flak" in the title or the
`type/flaky-tests` label. *Dependency bump* = Dependabot, a `dependencies`/`area/dependency` label, or a title with
upgrade/bump/downgrade plus a version (a 14-title sample was all correct; recall not measured).

{tab('q1d-categories')}
### 3.5 Authorship concentration

{tab('q1e-authorship')}
Who merges:

{tab('q1f-mergers')}
{tab('q1g-mergers-monthly')}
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

{tab('q2x-regex-vs-manual')}
Share of fixes that repair an earlier PR:

{tab('q2a-ref-share')}
How old the repaired PR is (youngest C/I target per fix):

{tab('q2b-ref-age')}
By month in which the fix merged:

{tab('q2c-ref-monthly-src')}
Escaped-defect rate, by month in which the *repaired* PR merged. Read the last three rows with their
censoring notes: a PR merged in November has had less than 30 days to be fixed.

{tab('q2d-escaped-ref-monthly')}
Which PRs get repaired (window PRs merged before 2026-10-31, so the 30-day column is complete):

{tab('q2e-escaped-ref-by-attribute')}
Points worth noting: `[fix]` PRs are repaired almost three times as often as `[improve]` PRs (8.7% against 3.1%
within 30 days); the rate rises steadily with size (2.3% under 50 lines, 11.0% at 1,000 or more); PRs merged within
24 hours of opening are *not* repaired more often than slower ones (5.4% against 7.6%); self-merged PRs are no
different from others (6.7% against 6.1%); the two top committers' PRs are at 6.0%, the same as
non-committers'.

Properties of the links:

{tab('q2f-link-properties')}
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

{tab('q2g-szz-summary')}
Reading it: 16% of window fixes rewrite lines from a commit at most 30 days old (12% the year before, Fisher
p = 0.15) and 41% touch something at most a year old, so **59% of fixes rewrite only code older than a year**; the median fix's
changed lines are about 3.5 years old (1,287 days). And the control matters: non-fix PRs touched 30-day-old
code *more* often than fixes over the window (24% against 16%) and about equally in Sep–Nov (14% against 16%).
Fixes are not drawn to fresh code any more than other work is.

By month:

{tab('q2h-szz-monthly')}
Target side: PRs touching main sources whose lines a later fix rewrote.

{tab('q2i-escaped-szz-monthly')}
{tab('q2j-escaped-szz-by-attribute')}
The size gradient is the strongest effect in the whole data set: 1.6% of PRs under 50 lines had lines rewritten
by a fix within 30 days, 26.7% of PRs of 1,000 lines or more. `[feat]` PRs: 21%.

### 4.3 How the two methods agree

{tab('q2k-method-agreement')}
Blame finds the named culprit in about half of the labelled window links (the rest are fixes that add code or
repair a different file). In the other direction, only 18% of the robust blame pairs within 90 days carry a C/I
label. I read the titles of 24 unlabelled 30-day pairs: roughly a third look like genuine repairs of the recent
change, the rest like adjacent work in the same lines (weak evidence, titles only).

For PRs touching main sources, the two methods give similar rates but largely different PRs:

{tab('q2o-method-union')}
So for window PRs touching main sources, the 30-day escaped-defect rate is at least 3.2% (both methods agree),
8.4% by named references alone (each one read and labelled, so mostly true positives, but incomplete), and at
most 14.3% (either method; includes blame pairs that are only adjacent work).

### 4.4 Does it trend with volume?

{tab('q2m-volume-correlation')}
Month-by-month rank correlations are weak for the blame-based rate (0.06 to 0.17) because its monthly values
are noisy (April 2026 is 16.9% on 71 PRs). The clearer view is a two-way split at 1 September 2026, where volume
jumped from 82 to 256 PRs a month:

{tab('q2p-sep-oct-vs-before')}
Both methods roughly double, and the control (the same blame procedure with non-fix PRs doing the rewriting)
goes down, so the rise is specific to fixes. What this cannot separate is "more defects escaped" from "more
defects were looked for": the number of fix PRs that could name or rewrite a recent PR rose almost sevenfold
per month over the same split. PR size explains part of it too. Within size bands:

{tab('q2q-sep-oct-by-size')}
The 200–1,000-line band, which holds the most cases, is flat in both methods; the rise is in the 50–200 band
and in the small 1,000-plus band. Excluding the 62 long-open PRs merged in October changes nothing (reference
method 50 of 422, 11.8%; blame 47 of 422, 11.1%). By author class the reference-based rate for PRs touching main
went from 6.0% to 11.8% for the two top committers (20 of 333 → 26 of 220), from 8.0% to 9.4% for other
committers (33 of 411 → 10 of 106) and from 2.1% to 11.6% for non-committers (5 of 233 → 18 of 155).

### 4.5 Reverts

{tab('q2l-reverts')}
The "title or body says it reverts" column is deliberately loose (it includes fixes that undo part of an
earlier change). Even so the window has 3. Titles with "restore" or "roll back" (15 in the window) are mostly
restoring behaviour lost in a refactoring or upgrade, and are counted under fixes, not reverts.

### 4.6 Do fixes add complexity? (line-count proxies)

{tab('q2n-fix-add-delete-balance')}
Fixes also add tests at a rising rate: 2.9 test lines per main line added in the window (3.3 in Sep–Nov)
against 1.9 the year before.

## 5. Chains and clusters (question 3)

Machine-readable: `{SP}/data/prstats/clusters.json`
(ids R = reference group, F = file, T = test class; each with its PR numbers). Full PR lists with titles and
dates for all 25 file clusters: `{SP}/findings/prstats-tables/q3b-file-clusters-detail.md`.

### 5.1 Reference groups

Connected groups of the labelled graph (edges C, I, X, S from a fix to an earlier PR), restricted to groups with at least one
window PR. Size distribution:

{tab('q3a0-component-sizes')}
The 15 groups with the most window fixes. "Chain depth" is the longest path of fix → earlier PR links. Edge
labels as in 4.1. Note on R3: it joins two unrelated stories through #25070 (the PIP-442 memory limiter, and
the interceptor serialization-order pattern that #27054 says later PRs copied).

{rclusters(15)}
### 5.2 Same-file clusters

Main-source `.java` files changed by `[fix]` PRs in the window: 643 distinct files; 110 were changed by 4 or more fix
PRs, 28 by 10 or more. The top 25:

{tab('q3b-file-clusters')}
Large central classes will always collect fixes; "fix PRs per KLOC" corrects for size and puts
`BucketDelayedDeliveryTracker` (13.3), `PersistentDispatcherMultipleConsumers` (12.0), `MultiTopicsConsumerImpl`
(10.3) and `ScalableTopicResources` (10.3) at the top. The last two columns show that few of these fix PRs
name each other: same-file clustering is mostly *different* bugs in the same class, not one bug fixed
repeatedly. Year-over-year for the same files:

{tab('q3b2-file-clusters-prev')}
Growth of the 15 most-fixed files, and how much of it came from fix PRs:

{tab('q3d-hot-file-loc-growth')}
{tab('q3f-hot-file-growth-by-type')}
PR numbers for the first 12 file clusters (in merge order):

{fcompact(12)}
### 5.3 Test classes fixed repeatedly

Test class names appearing in the titles of test-scoped or flaky-titled fix PRs, three or more times in the window:

{tab('q3c-flaky-test-classes')}
### 5.4 "Same pattern" wording (claim a)

A count of fix PR bodies that say the bug shares a pattern with, or was copied from, other code (phrases such as
"same pattern", "same class of", "copied from", "sibling", "counterpart"):

{tab('q3e-same-pattern-wording')}
Confounded by description length, so the 7x rise is not a 7x rise in copied bugs. The manual labels are
firmer: 23 window fixes carry an S (sibling) label against 3 the year before. The single most explicit case is
#27054, whose description traces an unsafe intercept-then-serialize order from #8129 (2020) through four later
PRs that "copied the pattern" (#12301, #14613, #16062, #25070). That is one documented instance of claim (a),
not a rate.

## 6. Flaky tests (question 4)

{tab('q4a-flaky-monthly')}
Of the 254 test-fix PRs in the window, 236 (93%) changed only test code and 11 (4%) also changed main sources
(8 of 82, 10%, the year before). Those 11:

{tab('q4b-testfix-with-main-changes')}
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

{tab('q5a-ai-markers-monthly')}
By author class (window):

{tab('q5b-ai-markers-by-class')}
{tab('q5c-ai-markers-class-monthly')}
Why the earlier "~100 bodies a month" figure was wrong:

{tab('q5g-naive-keyword-check')}
Marked against unmarked (bots excluded; PRs merged before 2026-10-31 so the 30-day columns are complete):

{tab('q5d-ai-marked-vs-unmarked')}
{tab('q5f-ai-size-stratified')}
Confounders, stated plainly. A marker means the author chose to disclose, not that the code was generated;
no marker means nothing at all (the same two authors marked 11% of their PRs one month and none the next).
Marked PRs differ in type (30% fixes against 59%) and size. Squash merging keeps `Co-authored-by` trailers only
if the merger leaves them in the commit message. So the comparison above is between "disclosed" and
"undisclosed", and the honest summary is: no detectable difference in later fixes, on 81 PRs.

Indirect indicators (not attribution):

{tab('q5e-proxies-monthly')}
## 8. Time to merge (question 6)

{tab('q6a-ttm-monthly')}
{tab('q6b-ttm-by-class')}
{tab('q6c-ttm-class-monthly')}
{tab('q6d-ttm-by-size')}
The speed-up in the overall median (32.7 h → 17.9 h) is a composition effect: the two fast-merging committers
went from 28% to 55% of PRs. Within classes it went the other way for everyone else: other committers 54 h → 91 h,
non-committers 72 h → 97 h, and in Sep–Nov 2026 143 h and 132 h. At most 3% of PRs in any class merge in
under an hour.

PRs that had been open a long time when merged:

{tab('q6e-old-prs-merged')}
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

Scripts (`{SP}/scripts/prstats/`), run in this order with `S` set to the scratchpad and `R` to the repository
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

Table fragments and run logs: `{SP}/findings/prstats-tables/`. The blame ignore list:
`{SP}/data/prstats/ignore-revs-curated.txt`.
"""
open(f'{S}/findings/01-pr-statistics.md', 'w').write(doc)
print(len(doc), 'chars', doc.count('\n'), 'lines')
