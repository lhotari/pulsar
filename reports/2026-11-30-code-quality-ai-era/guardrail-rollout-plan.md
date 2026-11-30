# Guardrail rollout plan

This replaces an earlier draft PIP. The cross-review pointed out that the guardrail work is a set of independent
build, CI and test changes, which Pulsar's process handles as ordinary pull requests, plus a few policy
questions that each need their own dev@ decision. Nothing here changes a public API, the wire protocol,
configuration or metrics.

This is housekeeping. It does not address the report's state-handling findings; the proposal for those is
[lifecycle-docs-proposal.md](lifecycle-docs-proposal.md), which has its own versions of two items below: the PR-template change
(1.10, there with the added question whether a fix's test fails without the fix) and deterministic replay (2.4,
there with the topic-policies reader and writer seams, where 2.4 starts from the mock BookKeeper and metadata
store).

Evidence and counts are in [README.md](README.md) section 6 and in
[appendix/05-guardrails.md](appendix/05-guardrails.md). Counts are syntax-level matches, not type-resolved.

Each pilot in step 2 lists what would make it worth keeping; runner budgets and switch-off conditions still have
to be set by whoever owns it. A step without an owner should not start.

## Step 1: ordinary pull requests, no new tooling

| # | Change | Where | Check that it worked |
|---|---|---|---|
| 1.1 | Pass the changed-test list to the test steps as `CHANGED_TESTS`. The main workflow exports `changed_tests` and nothing consumes it; the flaky workflow reads `outputs.tests_files`, which is not declared. | `.github/workflows/pulsar-ci.yaml`, `pulsar-ci-flaky.yaml` | Both workflows deliver the changed paths in a format the TestNG worker parses (the workflows request CSV; `RetryAnalyzer` splits on whitespace). Test with two changed retry-enabled classes and one unchanged retry-enabled control: the changed classes run once and the control retries |
| 1.2 | Checkstyle: no `isDebugEnabled()`/`isTraceEnabled()` guards (0 today) | `buildtools` Checkstyle configuration | `quickCheck` fails on a sample violation |
| 1.3 | Checkstyle: flag new nested `CompletableFuture<CompletableFuture<…>>` declarations. The one existing case (`BrokerService.java:1092`) is a deliberate cancellation handle for shutdown and stays suppressed | same | same |
| 1.4 | Checkstyle: no `printStackTrace()` in main sources (8; fix them) | same | same |
| 1.5 | Checkstyle: no `org.slf4j` imports in new files, with the 13 existing main files listed (a listed file can still add imports) | same | same |
| 1.6 | Checkstyle: no `Thread.sleep` in new test files, with the 268 existing files listed in a generated suppression file | same | same |
| 1.7 | Checkstyle: no private-state reflection in new test files, with a baseline generated from the same four patterns: `Whitebox`/`WhiteboxImpl` internal-state calls, `setAccessible(true)`, `FieldUtils` field access and `getDeclaredField/Method` (186 test files in the snapshot) | same | same |
| 1.8 | Read the four call sites where a returned future is dropped inside `thenAccept`/`thenRun`. `ServiceUnitStateChannelImpl.java:1268` drops the publication future, so a split can be reported as done before the `Deleted` write is confirmed; that is the clearest fix. `ScalableQueueConsumer.java:241, 252, 422` drop acknowledgement and close futures behind a `void` API and each needs an error-handling decision | main sources | review |
| 1.9 | Remove the 27 unused `findbugsExclude.xml` files; decide whether `codecov.yml` and the flaky workflow's coverage switch stay without a coverage producer | repository | — |
| 1.10 | PR template: ask for the command and result, a CI link, or the reason the change could not be run. Extend the title-check workflow to flag leftover template placeholders | `.github/` | — |

Every Checkstyle message states the alternative, for example: "No Thread.sleep in tests: wait for the condition
with Awaitility. Do not add your file to the generated list."

A generated suppression file is separate from the hand-written one and says in its header that it may only
shrink. A listed file can still gain more violations; that is the accepted limit of this cheap form.

Estimated effort: three to five days for someone who knows the build.

## Step 2: pilots, each with an owner and a measure

| # | Pilot | Scope | Record | Keep it if |
|---|---|---|---|---|
| 2.1 | Error Prone as a compiler plugin | One module (suggested: `managed-ledger`), main sources, a handful of built-in checks: `FutureReturnValueIgnored`, `EmptyCatch`, `UnnecessarilyFullyQualified` | Findings on the module and on the next 20 PRs that touch it; false positives; suppressions; compile-time change; behaviour with Lombok, generated sources and the configuration cache | Findings are mostly actionable and the build-time cost is accepted |
| 2.2 | Fail on Netty buffer leaks | One test group | How often a failure is attributable to the PR | Attribution is reliable enough |
| 2.3 | Advisory reproduction job for bug-fix tests | One module. The author names one test method and the expected failure. The job runs it on an isolated base revision and on the patched revision, with the same JDK and test groups, and records both commits and results | Share of runs that were evaluable; inconclusive causes (compilation, setup, flaky base) | Most runs are evaluable |
| 2.4 | Deterministic regression harness | Shared test utilities: a stepped executor and response gates for the mock BookKeeper and metadata store; one known race replayed at a real Java boundary | Lines of test code against the hand-built equivalent; whether a second race can reuse it | A second fix reuses it |

For 2.3, the job has to define how the new test and any test-only prerequisites reach the base revision, and it
records the Gradle task and test filter it used. Until that protocol is credible, its evaluable share means
little. A compilation failure against the base, a setup failure, a test that is not discovered and inconsistent
results all count as inconclusive. A timeout counts as the expected failure only when it is the test's intended,
bounded assertion.

## Step 3: only after a pilot shows value

| # | Change | Depends on |
|---|---|---|
| 3.1 | Error Prone in further modules | 2.1 |
| 3.2 | Pulsar-specific typed checks: a `CompletableFuture`-returning method that throws; a stage lambda that drops a future; a future completed under a monitor; a blocking wait under a monitor | 2.1, and a review of the syntax-level matches for each rule |
| 3.3 | forbidden-apis for `supplyAsync`/`runAsync` without an executor | — |
| 3.4 | `buf breaking` (WIRE) on PRs that touch `.proto` files | Agreement on the reference revision |
| 3.5 | japicmp on the public API modules | A baseline release and a file of accepted changes |
| 3.6 | Snapshot tests for configuration keys with defaults and for metric names | Agreement on who updates snapshots |
| 3.7 | `@GuardedBy` with Error Prone's check on one class | A written statement of that class's locking |
| 3.8 | Fray on the case from 2.4, opt-in | Proof that the forked TestNG worker runs under the instrumented JDK and that a saved schedule replays |

When a rule in `CODING.md` gets a check, tag the rule with the check's name. Untagged rules are the visible
backlog.

## Decisions that are not pull requests

Each needs its own dev@ thread and should not be bundled with the steps above.

| Question | What is needed first |
|---|---|
| A cap on open PRs for users without write access | A replay against the past year's simultaneously open PRs, showing which PRs it would have delayed. The ASF setting supports an explicit bypass list, not an exemption by merge history |
| A second approval for changes to durability, ordering, fencing and lifecycle ownership | A volunteer reviewer roster with backups and an urgent-fix route. `CODEOWNERS` alone does not add a second approval while one approval is required |
| Criteria for closing a PR without detailed review | Agreement that the criteria are about the PR (a declared autonomous submission; a concrete defect the author does not address), not about the author |
| A native binary (ast-grep) in CI | Not proposed now. If wanted later: a pinned, checksum-verified binary and an owner |

## What the ast-grep prototype is for

[`prototypes/guardrails/`](prototypes/guardrails/) holds 12 structural rules and a count script. Use it to find
and size candidates for step 3.2. Its known limits:

- Rules match names and syntax: a `void` method named `…Async` is flagged; any method named `complete` counts
  as a future completion; explicit `Lock` regions are missed; block-bodied lambdas are missed.
- The count script compares totals per rule and file, ignores the scanner's exit status and does not compare a
  changed baseline with the base branch.
- Three of the twelve messages link a `CODING.md` section.

## Not proposed

- Mass cleanup of existing matches.
- A required AI-disclosure trailer.
- A requirement that the contributor's fork has a green CI run before upstream CI starts.
- Gates on coverage, mutation score or duplication.
- SpotBugs, Checker Framework, PIT or jqwik (reasons in README section 6.5).
