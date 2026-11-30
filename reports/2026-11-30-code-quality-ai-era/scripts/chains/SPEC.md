# Shared spec for per-subsystem fix-chain sections (input to worker agents)

Tools (already written, read-only against the repo):
- `rtk proxy python3 -I $S/scripts/chains/fixlist.py [--all] [--since YYYY-MM-DD] <path-substr>...`  -> fix commits (default since 2024-11-30) touching matching non-test files, with +/- in those files. `--all` = all commits (for net-complexity comparison).
- `rtk proxy python3 -I $S/scripts/chains/prbody.py <PR#> [maxchars]` -> PR title/body (merged-all.json, falls back to commit body).
- `rtk proxy /usr/bin/git -C <repo> show <hash> -- <file>` for diffs; `git log -L<a>,<b>:<file>` / `git log -S<symbol>` for lineage of a flag or line range.
- `gh pr view <n> --repo apache/pulsar --json title,body,reviews,comments` READ ONLY, use sparingly (only for the 3-6 most interesting chain PRs).

Output file: $S/findings/chains/<slug>.md, structure EXACTLY:

## <letter>. <Subsystem name>
**Verdict: HOLDS | PARTLY HOLDS | DOES NOT HOLD** — one sentence.
Files and fix density (table: file, LOC at HEAD, fix commits 24mo, all commits 24mo).
### 1. Fix timeline
Table: PR | merged | what broke | how fixed | class | root cause. Class in {P,L,T,R,N}:
 P principled (restores/clarifies an invariant, removes a mechanism, replaces N flags by one state, makes illegal state unrepresentable)
 L local patch (adds flag/guard/null-or-state check/executor hop/retry/timer/lock/special case at the symptom site)
 T test-only; R revert/redo of an earlier fix; N not state/concurrency related (log level, typo, stats label, dependency) - list N rows compactly in one line, not in the table.
 Root cause in {RC1..RC9}:
 RC1 close/terminate/delete/disconnect racing with an in-flight async operation
 RC2 check-then-act: state checked on one thread/at one time, acted on later/elsewhere (non-atomic compound)
 RC3 flag/future/state not reset or completed on error/alternate path (leaked "pending" flag, hung future)
 RC4 missing epoch/generation: stale callback or stale object from an earlier incarnation acts on the current one
 RC5 callback re-entrancy, lock held while calling out, lock ordering, deadlock, stack overflow by recursion
 RC6 executor/thread-hop ordering assumption or blocking call on the wrong thread
 RC7 accounting drift: permits, counters, sizes, refcounts, buffer leaks
 RC8 plain sequential logic/edge-case error (not concurrency)
 RC9 unstated contract between components / config interplay (two components disagree about an invariant)
 Then counts P/L/T/R/N and RC1..RC9. Read the actual diff for every non-trivial fix before classifying (do not classify from title alone unless N).
 Note for each PR, if the body says so, how the bug was found: production report / flaky test / code audit-review. A surge of fixes Sep-Nov 2026 exists repo-wide; say what share of this subsystem's fixes are audit-found vs incident-found if you can tell.
### 2. Fix-on-fix lineage
Chains (#A -> #B -> #C) with what each step added, evidence (PR body cites, same lines via git log -L, same flag), elapsed time first->last. Include reverts.
### 3. Implicit state machine
Table of state variables: field | type | guard (lock/thread/none) | file:line at HEAD | writers. Legal combinations: stated where? If you cannot tell, say so. State-space estimate (product) vs intended states.
### 4. Stated design
PIPs/javadoc/comment blocks that state invariants or threading rules (cite path:line). Do fix PRs cite them? Do tests assert invariants or replay scenarios?
### 5. Net complexity effect
Lines +/- in main files from fixes (and from all commits), new fields/flags/config switches introduced by fixes (name them, file:line), mechanisms deleted by fixes (name them).
### 6. Verifiability candidates
2-5 precise safety/liveness properties; which PRs violated which. Ratings (high/medium/low + one-line why) for (i) explicit state enum + transition function, (ii) small executable model TLA+/Quint/P reproducing a real merged bug as counterexample, (iii) stateful property-based testing against a model, (iv) deterministic concurrency testing of real code.
### Evidence for / against the claim in this subsystem
3-6 bullets each side, strongest first, with PR numbers and file:line.

Rules: no contributor names; cite PR numbers and file:line (verify line numbers at HEAD with rg -n); never edit the repo; be skeptical both ways — a principled, complexity-reducing fix series is as valuable a finding. Target 250-450 lines of markdown. Prioritise depth on the 2-3 densest chains over exhaustive commentary on trivial fixes.
