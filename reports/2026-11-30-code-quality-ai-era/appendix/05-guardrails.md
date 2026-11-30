# 05 — Automated guardrails for Apache Pulsar: inventory, candidates, tools, process

Slice of the "Pulsar code quality in the AI era" report. Organising idea: Lauren Tan's inverted trust
pyramid ("All Code Is Slop (Except Mine)", video <https://www.youtube.com/watch?v=O_zcc6Xl12g>; venue
reported as AI Engineer CODE 2026 by secondary write-ups only, e.g.
<https://aiengineerguide.com/til/all-code-is-slop-except-mine-by-lauren-tan/>): (1) codebase design,
(2) static analysis, (3) runtime/formal verification, (4) prose rules, (5) human review — and the rule
"whenever you correct your agent, lint against it or categorically eliminate the problem", with the
guidance placed in the lint diagnostic, and the lint added *before* the old examples are cleaned up.

- Repo state measured: worktree `pulsar-code-quality-analysis-b7fb6c` at `c790fbed64ce` (master,
  5.1.0-SNAPSHOT), 2026-11-30. 3,040 main + 2,260 test hand-written `.java` files (596 k / 685 k lines),
  14,641 `@Test` annotations. Generated sources and `build/` excluded.
- Everything below was measured read-only. Nothing in the repo was changed; no Gradle task was run.
- Counts are **regex or syntax-tree (ast-grep) counts, not type-resolved**. They are good for sizing
  and for deciding "zero-violation lock-in vs. baseline"; they are not a bug list. Where I inspected
  hits for false positives, I say so.
- Tool facts (versions, licences, JDK support) were checked on the web on 2026-11-30 and carry URLs;
  anything not confirmed is marked *unverified*. Build-time costs are **estimates** unless a
  measurement is stated.

Reproduce: `scripts/guardrails/count.py`, `scripts/guardrails/run-astgrep.sh`, rules and sketches in
`prototypes/guardrails/` (all under the session scratchpad, full paths in the appendix).

---

## 1. The ten highest-leverage guardrails

Ordered by (defects prevented × how many of the pyramid's upper layers they unload) ÷ cost.

| # | Guardrail | Layer | Why it is high leverage here | Cost |
|---|---|---|---|---|
| 1 | **Turn on two guardrails that are already built but not wired**: (a) run PR CI with `NETTY_LEAK_DETECTION=fail_on_leak` instead of `report`; (b) pass `CHANGED_TESTS` to the unit-test jobs of `pulsar-ci.yaml` so tests changed in the PR are not retried. | 3 runtime | Paranoid leak detection already runs on every test JVM, but a leak only prints a `::warning`. `RetryAnalyzer` already refuses to retry changed test classes, but the env var is only set in `pulsar-ci-flaky.yaml`; in the main workflow the `changed_tests` output is computed and never consumed, so a new flaky test passes on its single default retry. | hours (plus a quarantine list for known leakers) |
| 2 | **A source-only "async/concurrency lint" tier in `quickCheck`** with a per-file ratchet: synchronous throw in a `CompletableFuture` method (22 in main), inner future dropped in `thenAccept/thenRun` (5), `supplyAsync/runAsync` without executor (6), future completed / callback invoked / blocking wait while holding a monitor (57 / 46 / 20), `synchronized` method returning a future (67). | 2 static | These are exactly the recurring Pulsar bug classes, all prose-only today. 12 prototype ast-grep rules scan all 5,300 files in **5.2 s wall** (measured), need no compilation, and each rule's `message:` is the fix instruction. Baseline of 421 main-source hits in 237 (rule, file) pairs recorded by the prototype ratchet. | 2–4 days |
| 3 | **Seven Checkstyle additions using modules already in the config** (zero new tooling): ban `isDebugEnabled()` guards (0 hits), nested `CompletableFuture<CompletableFuture<` (1 main), `printStackTrace()` (8 main), `WhiteboxImpl` import (29 test files, frozen), `org.slf4j` import (13 main files, frozen), `new Recycler<` (32 files, frozen), `Thread.sleep` in tests (268 files, frozen). | 2 static | Converts seven CODING.md sentences into diagnostics for ~1 day of work. Frozen file lists stop *new* occurrences immediately. | 1 day |
| 4 | **Error Prone on main sources** with a small curated set at ERROR plus a `pulsar-errorprone-checks` module for typed versions of #2. First targets: `FutureReturnValueIgnored`, `UnnecessarilyFullyQualified` (auto-fix), `EmptyCatch`, `GuardedBy`, `InterruptedExceptionSwallowed`, Palantir `DangerousCompletableFutureUsage`. | 2 static | The only layer that sees types: it can tell a `CompletableFuture.join()` from `String.join()` and a finished future from a pending one. The repo already pins `errorprone = "2.50.0"` but only for the annotations jar; no compiler plugin is applied. | 1–2 weeks to land, then incremental |
| 5 | **Compute the PR template's checkboxes instead of asking**: `buf breaking` (WIRE) on the 13 main `.proto` files, japicmp on the 5 public API modules, golden-file snapshots for configuration keys/defaults and metric names, and a path-based "PIP required" check. | 2 static + process | "The public API / the binary protocol / default values of configurations / the metrics" are free-text checkboxes today. An agent (or a hurried human) leaves them unchecked; a diff of a committed snapshot cannot be forgotten. | 1–2 weeks |
| 6 | **"Test must fail on base" CI job** for `[fix]` PRs: run the PR's changed test classes against the base revision's main sources and require a failure. | 3 runtime + process | CODING.md and CONTRIBUTING.md both demand it in prose; nothing checks it. It is the cheapest proxy for "the test pins the fix" and directly targets agent-written tests that cannot fail. | 3–5 days |
| 7 | **PR intake automation**: `.asf.yaml` `pull_requests.creation_cap`, a PR-body check, a "fork CI is green" gate built on the existing Personal CI convention, and an actual `CODEOWNERS` file. | process | `.asf.yaml` already sets `require_code_owner_reviews: true`, but the repo has **no CODEOWNERS file**, so the setting does nothing. Open-PR caps are live in Airflow (5) and DataFusion (3). | 2–3 days |
| 8 | **Opt-in lock discipline: `@GuardedBy` + Error Prone's `GuardedBy` check** on the hot state machines, and a written concurrency model with an event-loop-affinity annotation checked at runtime in tests. | 1 design + 2 static | 1,302 `synchronized` uses in 246 main files and **zero** `@GuardedBy` annotations; ARCHITECTURE.md calls the missing concurrency model "a known gap". The check fires only where a field is annotated, so adoption needs no baseline. | design: weeks; first classes: days |
| 9 | **Deterministic concurrency testing for a handful of state machines** (Fray for schedule exploration + replay, Lincheck for data structures), nightly. | 3 runtime | CODING.md itself says a clean local run is weak evidence for a race fix. Fray is Apache-2.0, runs on an instrumented JDK 25, and replays failures. | 2–4 weeks pilot |
| 10 | **Delete or auto-fix the examples agents copy, and the dead config that misleads them**: ~1,700 inline fully-qualified names, 793 `Thread.sleep` in tests, ~1,250 reflection calls in tests, 27 orphaned `findbugsExclude.xml`, a `codecov.yml` with no coverage producer, a `need_owasp` filter keyed on `pom.xml`. | 1 design | "First add the lint, then clean up old examples agents might copy." The FQN rule is AGENTS.md's "one hard rule" and the codebase violates it ~1,700 times. | mechanical, spread over a quarter |

---

## 2. Inventory — what is enforced today

### 2.1 By layer

| Mechanism | Where | What it catches | What it demonstrably does not |
|---|---|---|---|
| **Checkstyle 14.3.0** | `buildtools/src/main/resources/pulsar/checkstyle.xml`, applied by `build-logic/.../pulsar.code-quality-conventions.gradle.kts` to main + test; runs source-only (`classpath = files()`) | 42 distinct checks: line length 120, tabs, trailing whitespace, braces, naming, import order / unused / star / redundant, modifier order, whitespace, `FallThrough`, `EmptyStatement`, `SimplifyBooleanExpression`, Javadoc on protected+ API, `package-info.java` required; 4 × `IllegalImport` (shaded packages, `org.junit`, non-JSpecify nullness annotations, `javax.validation` null annotations, `commons.lang`); 5 regexps (`TODO(` usernames, trailing whitespace, `Throwables.propagate`, some `com.google.api.client.util` classes, non-static `Preconditions` import); `*Tests.java` filename ban; `FIXME`/`XXX`/`@author` in comments | No indentation-width check. Nothing about async, concurrency, logging, exceptions, tests or resource handling. Source-only, so no type-aware check is possible in this setup. |
| Checkstyle suppressions | `buildtools/src/main/resources/pulsar/suppressions.xml` | 41 `<suppress>` entries: 30 name a single file, 11 are path patterns (generated code, copied code, test `JavadocPackage`, `*Impl` Javadoc). 9 `CHECKSTYLE.OFF` comments in main sources. | — |
| **Spotless 8.11.0** | same convention plugin | ASF licence header on `src/main/java`, `src/test/java`, `.proto` | No formatting (deliberate). |
| **Apache RAT** | root `build.gradle.kts` (`rat` task, part of root `quickCheck`) | Licence headers everywhere else | — |
| **javac** | `pulsar.java-conventions.gradle.kts` | `--release 17` for the 30 projects listed in `clientProjects` (client, API and test-support modules), 21 for the rest; `-Xlint:deprecation -Xlint:unchecked` | **No `-Werror`**; lint output is advisory. 621 `@SuppressWarnings` in main. |
| `verifyClientJavaCompatibility` | custom task `VerifyJavaCompatibility.kt`, wired into `check`/`assemble` of client projects | Class-file level and dependency closure of client modules against Java 17 | — |
| `validateApiSpiPublication`, `publishAllPublicationsToLocalDeployRepository` | custom task + CI step | Published POM / module-metadata dependency closure of API/SPI artifacts | Not API *signature* compatibility. |
| `checkBinaryLicense` | custom task, CI step | Bundled-dependency LICENSE/NOTICE coverage | — |
| Dependency alignment | `enforcedPlatform(":pulsar-dependencies")`, version catalog, component-metadata rules | Version drift, known conflicting transitive deps | No banned-dependency or vulnerability gate. |
| **Error Prone** | `errorprone = "2.50.0"` in `gradle/libs.versions.toml` | *Annotations jar only.* | **Compiler plugin is not applied anywhere** (no `net.ltgt.errorprone`, no `-Xplugin:ErrorProne`). |
| **SpotBugs** | `spotbugs = "4.10.3"` in the catalog | *Annotations jar only* (`compileOnly`). | No SpotBugs plugin in any build file. 27 `findbugsExclude.xml` + `src/findbugs-exclude.xml` remain from the Maven build and are read by nothing. 20 `@SuppressFBWarnings` in main suppress a tool that no longer runs. |
| **Nullness** | Checkstyle forces `org.jspecify.annotations.*`; `jspecify 1.0.1` is an `api` dependency | The *spelling* of the annotation | **No checker.** 0 `@NullMarked` packages; 93 `@Nullable` in main are documentation. |
| forbidden-apis / ArchUnit / PMD / CPD / japicmp / revapi / BlockHound / jcstress / Lincheck / PIT / Jazzer | — | — | None present (searched catalog, build files, sources). |
| **CodeQL** | `codeql` job in `pulsar-ci.yaml` (`java-kotlin`, `build-mode: none`) | Default security queries on PRs to master that touch main Java; result must be success or skipped for the merge gate | Source-only mode; not a concurrency or correctness tool. |
| Trivy | image scan in `pulsar-ci.yaml` | Docker image CVEs | Only on non-PR runs in `apache/pulsar`. |
| OWASP dependency-check | `need_owasp` filter in `.github/changes-filter.yaml` | — | Filter matches `pom.xml` paths; no Gradle task or job consumes it. Dead. |
| Dependabot | `.github/dependabot.yml` | Patch-level Gradle updates daily (7-day cooldown, max 10 open), Actions weekly | Minor/major ignored by design. |

### 2.2 Test-harness conventions (layer 3)

| Mechanism | Where | Behaviour | Gap |
|---|---|---|---|
| TestNG listeners on every `Test` task | `pulsar.java-conventions.gradle.kts`; classes in `buildtools/src/main/java/org/apache/pulsar/tests/` | `PulsarTestListener`, `AnnotationListener`, `FailFastNotifier`, `ThreadLeakDetectorListener`, `SingletonCleanerListener` | — |
| Default timeout | `AnnotationListener` | 5 minutes for any `@Test` without `timeOut` (2,010 tests set their own) | — |
| Retry | `AnnotationListener` + `RetryAnalyzer`; `testRetryCount` default **1** (0 in IDEA) | Every failing test is retried once | Masks new flakiness. `RetryAnalyzer` skips retries for classes listed in `CHANGED_TESTS`, but only `pulsar-ci-flaky.yaml` sets it; `pulsar-ci.yaml` computes `changed_tests` and never uses it. |
| Quarantine | groups `flaky`, `quarantine` excluded by default; run by `pulsar-ci-flaky.yaml` (also on schedule, JDK 21 and 25) | Works | 116 `@Test(enabled = false)` in 36 files sit outside this mechanism. |
| Test groups | `verifyTestGroups` (`VerifyTestGroups.kt`) | Reports classes in several groups / broker classes in no CI group | **Report-only** — no failure path in the task, and not in CI. |
| Netty leak detection | `ExtendedNettyLeakDetector`, level `paranoid`, pooled allocator, dumps to `NETTY_LEAK_DUMP_DIR`; `pulsar_ci_tool.sh report_netty_leaks` | Detects and attributes leaks to tests | PR runs use `report` (a `::warning`); `fail_on_leak` exists only as a `workflow_dispatch` choice. |
| Thread-leak detection | `ThreadLeakDetectorListener` | Writes dump files when `THREAD_LEAK_DETECTOR_WAIT_MILLIS` > 0 | CODING.md itself calls it unreliable; not a gate. |
| Coverage | `codecov.yml` (both statuses `informational: true`), `JacocoDumpListener`, `upload-coverage` action, `collect_coverage` input in the flaky workflow | — | No JaCoCo plugin in any Gradle build file; `pulsar-ci.yaml` has no coverage step. Effectively not collected on master. |
| Backward-compat runtime tests | integration group `BACKWARDS_COMPAT`, `tests/integration/.../upgrade`, `tests/pulsar-client-java-compatibility` | Old client ↔ new broker smoke coverage | Not a signature or wire-format diff. |
| Config defaults | `ServiceConfigurationTest.testConfigFileDefaults` | `conf/broker.conf` values equal Java defaults | `broker.conf` only; does not flag *added or changed* keys for review. |
| Event-loop assertions | 10 `assert/checkState(...inEventLoop())` sites in total | — | No systematic thread-affinity checking; no BlockHound. |

### 2.3 CI and merge gates

| Gate | Source | Blocks merge? |
|---|---|---|
| `Pulsar CI checks completed` (needs preconditions, 13 unit groups, integration, system, macOS build, CodeQL) | `.asf.yaml` `required_status_checks.contexts` | **Yes — the only required context.** |
| Build step: `./gradlew assemble rat spotlessCheck checkstyleMain checkstyleTest` | `build-and-license-check` job | Yes (transitively) |
| 1 approving review; conversation resolution; linear history; squash only | `.asf.yaml` | Yes |
| `require_code_owner_reviews: true` | `.asf.yaml` | **No effect: there is no `CODEOWNERS` file** in `/`, `.github/` or `docs/`. |
| Semantic PR title (`[type][scope] …`) | `ci-semantic-pull-request.yml` | Red check, but not a required context. |
| `ready-to-test` gate | `.github/actions/check-pr-ready-to-test` | Stops apache/pulsar CI for drafts and non-bottom stacked PRs unless a committer adds the label; points to Personal CI. Does not check that fork CI was green. |
| ASF action allow-list | `apache/infrastructure-actions/allowlist-check` in preconditions | Yes |
| PR template | `.github/PULL_REQUEST_TEMPLATE.md` | **Nothing reads the body.** Motivation, Modifications, "Verifying this change" and the ten impact checkboxes are honour-system. |
| Fork PR workflow approval | GitHub setting (described in CONTRIBUTING.md) | Maintainer approval per push. |
| `/pulsarbot rerun` | `ci-pulsarbot.yaml` | Convenience, not a gate. |
| Labeler | `.github/labeler.yml` | Only a `PIP` label for `pip/**`. |
| `creation_cap`, `copilot_code_review`, stale bot | — | Not configured. |

### 2.4 Three things the inventory surfaced that are not "missing tools" but **latent, already-paid-for guardrails**

1. `changed_tests` → `CHANGED_TESTS` is not connected in the main workflow (§2.2).
2. `fail_on_leak` exists and is off for PRs (§2.2).
3. Code-owner review is required by branch protection and no owners are defined (§2.3).

---

## 3. Enforcement matrix — CODING.md / AGENTS.md rule → enforced by / prose only

Legend: **T** = a tool fails the build; **t** = partially / report-only; **P** = prose only.
"Hits" are current occurrences of the *violating or proxy* pattern (main / test).

| Area | Rule | Status | Enforced by | Hits main / test |
|---|---|---|---|---|
| Style | No tabs, braces, line length, import order/unused, naming | T | Checkstyle | — |
| Style | 4-space indentation | t | `FileTabCharacter` only; no `Indentation` module | not measured |
| Style | No `@author`, no `FIXME`/`XXX` | T | `TodoComment` | — |
| Style | Every `TODO` references a GitHub issue | **P** | (only `TODO(user)` is banned) | 73 / 49 TODOs without a URL |
| Style | Licence header on new files | T | Spotless + RAT | — |
| Style | **Imports, not fully qualified names** (AGENTS.md "one hard rule") | **P** | — | ≈760 / ≈970 inline FQNs (after removing string literals; includes legitimate name collisions) |
| Logging | slog via `@CustomLog`; SLF4J deprecated | **P** | — | 17 `org.slf4j` imports in 13 main files (566 classes already on `@CustomLog`) |
| Logging | Never `System.out`/`System.err` | **P** | — | 271 / 97 (133 in `pulsar-client-tools`, 75 in `tests/performance/*` — CLI output; 26 in `pulsar-broker`) |
| Logging | Default to TRACE/DEBUG, not INFO | **P** | not statically decidable | 1,658 `info` vs 1,337 `debug` calls in main |
| Logging | Structured attributes, not string interpolation | **P** | — | 11 / 171 log calls with `" +` |
| Logging | No `isDebugEnabled()` guards | **P** (but clean) | — | **0 / 0** |
| Async | `CompletableFuture` method must not throw synchronously | **P** | — | 22 / 7 (12 / 6 outside any `try`); inspected, mostly true positives |
| Async | Never block event-loop / async threads | **P** | — | 169 / 1,956 `.join()`; 75 / 793 `Thread.sleep`; 20 blocking calls lexically under a monitor in main |
| Async | Avoid nested futures; `thenCompose` | t | Java types catch the assignable case | 1 / 5 nested types; 5 / 0 `*Async()` as body of `thenAccept/thenRun/thenApply` |
| Async | Prefer `CompletableFuture` to `ListenableFuture` | **P** | — | 5 mentions in 2 main files |
| Async | Unwrap before type checks (`FutureUtil.unwrapCompletionException`) | **P** | — | 116 / 320 `getCause() instanceof` (vs 312 unwrap calls in main) |
| Async | Forward failures unwrapped; wrap with `wrapToCompletionException` | **P** | — | 10 / 22 `completeExceptionally(new Runtime/Completion/ExecutionException(`; 46 / 57 `new CompletionException(` |
| Async | Bound concurrency; `delayedExecutor` retention caveat | **P** | not decidable | 7 `delayedExecutor` uses in main |
| Tests | TestNG, not JUnit | T | `IllegalImport org.junit` | — |
| Tests | Prefer AssertJ | **P** | — | TestNG `Assert` imported in 1,425 test files; AssertJ in 699 |
| Tests | Awaitility, not `sleep` | **P** | — | 793 `Thread.sleep` in 268 test files (505 in `pulsar-broker`); 83 of them inside `SharedPulsarBaseTest` subclasses |
| Tests | Bug-fix test fails on unpatched code | **P** | — | not checkable statically |
| Tests | No reflection into private state | **P** | — | `WhiteboxImpl` 89 calls / 29 files; `setAccessible(true)` 416; `FieldUtils.read/write*` 311; `getDeclaredField/Method` 429 |
| Tests | New integration-style tests extend `SharedPulsarBaseTest` | **P** | — | 156 direct `MockedPulsarServiceBaseTest` subclasses vs 158 `SharedPulsarBaseTest` |
| Tests | No hardcoded namespace/topic names on the shared cluster | **P** | — | 13 hits in 2 `SharedPulsarBaseTest` subclasses |
| Tests | Release buffers | t | paranoid leak detection, report-only on PRs | runtime |
| Tests | Timeouts to prevent hangs | T | `AnnotationListener` 5-min default | — |
| Tests | Test groups cover every broker test | t | `verifyTestGroups` (report-only, not in CI) | not run |
| General | No generic tuples | **P** | — | 40 / 10 methods returning `Pair`/`Triple` |
| General | No `@Builder` on public client API | **P** | — | 3 in `pulsar-client-api`, 32 in `pulsar-client-admin-api`, 1 in `pulsar-functions/api-java` |
| General | Narrowest interface, intent-revealing names, parameter count | **P** | judgement | — |
| Deps | LICENSE/NOTICE updated | T | `checkBinaryLicense` | — |
| Deps | Client modules stay on Java 17 | T | `verifyClientJavaCompatibility` | — |
| Deps | New dependency justified | **P** | — | — |
| Compat | Public API / SPI not broken | **P** (t at runtime) | integration compat suites only | no signature diff |
| Compat | Wire protocol / metadata formats | **P** | — | 13 main `.proto` files, no diff check |
| Compat | No third-party types in public interfaces | **P** (but clean) | — | **0** `io.netty` / `org.asynchttpclient` / `com.google.common` imports in the 5 API modules; 1 `org.slf4j` in `pulsar-functions/api-java` |
| Compat | New behaviour behind a default-off flag; PIP for API/config/protocol | **P** | PR-template checkboxes | — |
| Resources | Close resources | **P** | — | — |
| Resources | No new `Recycler` (PIP-443) | **P** | — | 36 `new Recycler<` in 32 main files |
| Perf | No `String.format` / `Enum.values()` on hot paths; JMH evidence | **P** | "hot path" is not machine-known | 828 `String.format` in main (all paths) |
| Config | `conf/broker.conf` matches Java defaults | T | `ServiceConfigurationTest.testConfigFileDefaults` | — |
| Config | Document the option; sensible default | **P** | — | — |
| Concurrency | Annotate non-thread-safe classes | **P** | — | 8 `@NotThreadSafe`, 5 `@ThreadSafe`, **0 `@GuardedBy`** |
| Concurrency | No callbacks/IO under a lock | **P** | — | 57 future completions and 46 `callback`/`listener` calls lexically inside `synchronized` in main |
| Concurrency | Named threads via `DefaultThreadFactory` | **P** | — | 5 `Executors.newX(n)` without a factory and 47 `new Thread(` in main |
| Concurrency | JMM: visibility, same lock for reads and writes | **P** | — | 1,302 `synchronized`, 75 `Reentrant*Lock`, 40 `StampedLock` mentions in main |
| Process | Semantic PR title | t | `ci-semantic-pull-request.yml` (not a required context) | — |
| Process | Motivation + Modifications filled in; one concern per PR; no rebase after open; confirm before pushing; no security disclosure | **P** | — | — |
| Process | AI disclosure trailer | **P** ("consider") | — | — |

**Score.** Of ~45 distinct rules, about 11 are tool-enforced, 6 partially, and ~28 are prose-only. All
tool-enforced rules are style, licence or packaging rules. **Every async, concurrency, exception,
logging-content and test-quality rule is prose-only** — which is where the recurring bug classes are,
and exactly what an agent cannot learn from a failing build.

---

## 4. Candidate automated checks

Columns: hits = current violations main / test. FP = expected false-positive rate after the check is
written properly (L/M/H). Ratchet = can be adopted now with a "no new violations, list may only shrink"
baseline. Mechanisms marked *(prototyped)* have a runnable rule under `prototypes/guardrails/`.

Baseline conventions used below:
- **Frozen file list** — a generated block in `suppressions.xml` (`checkstyle -G` style: one
  `<suppress id=… files=…>` per existing offender). New files cannot offend; a reviewer sees any attempt
  to add a line to the list.
- **Per-(rule, file) count ratchet** — `prototypes/guardrails/ratchet/ratchet.py`: counts may not grow;
  when a count shrinks the committed baseline must be re-recorded, so it can never regrow.
- **`FreezingArchRule`** (ArchUnit) and **`@SuppressWarnings("for-rollout:…")`** (Palantir
  suppressible-error-prone) are the equivalents for those tools.

### 4.1 Tier A — adopt now (cheap, low FP, zero or near-zero cleanup)

| # | Rule | Mechanism | Hits | FP | Diagnostic text |
|---|---|---|---|---|---|
| A1 | No `isDebugEnabled()`/`isTraceEnabled()` guards | Checkstyle `RegexpSinglelineJava` *(prototyped XML)* | 0 / 0 | L | "Do not guard logs with isDebugEnabled(). Use slog's lazy form: `log.debug().attr("k", () -> expensive()).log("msg")`. CODING.md#logging" |
| A2 | No nested `CompletableFuture<CompletableFuture<…>>` | Checkstyle regexp | 1 / 5 | L | "Nested CompletableFuture: flatten with thenCompose(...) instead of thenApply(...)." |
| A3 | No `printStackTrace()` | Checkstyle regexp (later Error Prone `CatchAndPrintStackTrace`) | 8 / 103 (main only at first) | L | "Do not printStackTrace(); log with slog: `log.warn().exception(e).log("what failed")`." |
| A4 | No `org.awaitility.reflect.WhiteboxImpl` in tests | Checkstyle `IllegalImport` + frozen list | 29 test files | L | "Tests must not reach into private state. Add a package-private @VisibleForTesting accessor and put the test in the same package. CODING.md#testing-conventions" |
| A5 | No new `org.slf4j` imports | Checkstyle `IllegalImport` + frozen list (some are public API: `functions.api.BaseContext`) | 13 main files, 2 test | L | "SLF4J is deprecated here. Use slog via Lombok @CustomLog: `log.info().attr("topic", topic).log("Published")`." |
| A6 | No new `Recycler` | Checkstyle regexp + frozen list | 32 main files | L | "No new Netty Recycler usage (PIP-443: under ZGC it costs more CPU than it saves). Allocate a plain, ideally immutable, object." |
| A7 | No `Thread.sleep` in **new** test files | Checkstyle regexp on test sources + frozen list | 268 test files frozen | L | "No Thread.sleep in tests: wait for the condition with Awaitility.await().untilAsserted(...) or Mockito timeout(...). Do not add your file to the frozen list." |
| A8 | Inner future must not be dropped: `*Async()` as the body of `thenAccept/thenRun/thenApply` | ast-grep *(prototyped: `lambda-async-in-thenaccept.yml`)*; later custom Error Prone `ThenApplyReturnsFuture` | 5 / 0 (inspected: all real — `ScalableQueueConsumer` ×3, `SystemTopicBasedTopicPoliciesService`, `ServiceUnitStateChannelImpl`) | L–M (name heuristic `…Async`) | "The inner future is dropped (or nested). Use thenCompose so the returned future covers the inner operation and its failure." |
| A9 | `supplyAsync`/`runAsync` must name an executor | forbidden-apis signature *(prototyped)*, or ast-grep *(prototyped)*, or Palantir `DangerousCompletableFutureUsage` | 6 / 69 (main only) | L | "Runs on ForkJoinPool.commonPool(), which Pulsar neither sizes nor names; pass the intended executor." |
| A10 | Thread pools need a thread factory | forbidden-apis signatures for `Executors.newX(int)` / `newX()` | 5 / 224 (main only) | L | "Thread pools must have named threads: pass io.netty.util.concurrent.DefaultThreadFactory. CODING.md#concurrency" |
| A11 | Public API modules must not import Netty / AsyncHttpClient / Guava | Checkstyle `IllegalImport` scoped per module, or ArchUnit *(sketch)* | 0 | L | "Shaded and unshaded clients differ; expose a Pulsar-owned abstraction instead. CODING.md#backward-compatibility" |
| A12 | Fail PR CI on Netty buffer leaks | flip `netty_leak_detection` default to `fail_on_leak` for `pull_request` events; known leakers go to the `flaky` group with an issue link | unknown without a CI run — check the `leak_report.txt` artifacts of recent master runs first | L (detector is precise; attribution to the *PR's* change is not) | already implemented: prints the allocating test and stack; add "A ByteBuf leak is a real bug: find the missing release(). CODING.md#testing-conventions" |
| A13 | Do not retry tests changed in the PR | add `CHANGED_TESTS="${{ needs.preconditions.outputs.changed_tests }}"` to the unit-test step of `pulsar-ci.yaml` (it is already set this way in `pulsar-ci-flaky.yaml`) | n/a | L | (failure of the test itself) |
| A14 | Wire-format compatibility of `.proto` files | `buf breaking --against <base>` with the `WIRE` category, CI job on PRs touching `**/*.proto` | 0 by construction (diff against base); 13 main proto files | L | buf's own message plus "Wire changes need a PIP and must keep old and new clients interoperable; add fields as optional with new tags, never renumber or retype." |
| A15 | `CODEOWNERS` exists for the hot state-machine classes | add file; branch protection already requires owner review | n/a | — | (GitHub review requirement) |

### 4.2 Tier B — adopt with a baseline / ratchet

| # | Rule | Mechanism | Hits | FP | Ratchet | Diagnostic text |
|---|---|---|---|---|---|---|
| B1 | Method returning `CompletableFuture` must not throw synchronously | ast-grep *(prototyped: `cf-method-sync-throw.yml`)* now; custom Error Prone `CompletableFutureMethodThrows` *(sketch)* later | 22 / 7 in 14 main files (e.g. `LedgerOffloader` defaults, `DualMetadataStore`, `RocksdbMetadataStore`, `AbstractTopic`, `NamespaceService`) | L. `throw` inside `try { … } catch → failedFuture` is a known FP (10 of the 22 are inside some `try`) | per-file | "A method returning CompletableFuture must not throw synchronously: callers chaining .exceptionally()/.handle() never see it. `return CompletableFuture.failedFuture(e);` or wrap the body in FutureUtil.supplySafely(...). Not mechanical if a caller relies on the throw happening before async work starts — check call sites." |
| B2 | Do not discard the future returned by an `*Async` call | Error Prone `FutureReturnValueIgnored` (on by default, WARNING → ERROR); ast-grep approximation *(prototyped: `async-result-ignored.yml`)* | 125 / 1,373 (59 main files) | M for the name heuristic; L for Error Prone (typed) | per-file, main only | "The CompletableFuture is discarded: failures vanish and ordering is lost. Return/compose it, or attach `.exceptionally(e -> { log.warn().exception(e).log("…"); return null; })` and say why fire-and-forget is safe." |
| B3 | Do not complete a future while holding a monitor | ast-grep *(prototyped: `complete-future-under-lock.yml`)*; custom Error Prone `CompleteUnderLock` for `Lock` objects | 57 / 6 in 23 main files (top: `ManagedLedgerImpl` 9, `PendingAckHandleImpl` 9) | M — completing a future nobody has chained yet is harmless; the check cannot know | per-file | "Completing a CompletableFuture inside synchronized runs every dependent stage (arbitrary caller code) under the lock. Capture the result in a local and complete after leaving the block. CODING.md#concurrency" |
| B4 | Do not call a callback/listener while holding a monitor | ast-grep *(prototyped: `callback-under-lock.yml`)* | 46 / 2 in 19 main files (`ManagedLedgerImpl` 9, `ManagedCursorImpl` 6, `PersistentTopic` 5) | M–H (matches receiver names `*callback`, `*listener`, `cb`) | per-file | "Calling a callback/listener while holding a lock has caused real deadlocks. Capture what it needs into locals and invoke it after the synchronized block." |
| B5 | No blocking wait while holding a monitor (`join()`, `get(t, TimeUnit)`, `Thread.sleep`) | ast-grep *(prototyped: `blocking-under-lock.yml`)* | 20 / 12 in 10 main files (load-manager classes, `PersistentTopic`, `BrokerRegistryImpl`) | L–M (`join()` on an already-complete future is fine) | per-file | "Blocking wait while holding a monitor: every other thread needing the lock now waits on IO. Return a future, or wait outside the synchronized region." |
| B6 | `synchronized` method must not return `CompletableFuture` | Checkstyle regexp, or ArchUnit `FreezingArchRule` *(sketch)* | 67 / 6 in 32 main files | L as a pattern; whether each is a bug needs review | frozen list | "The monitor is released when the method returns, not when the future completes — it does not protect the async continuation. Guard the state the continuation touches, or serialize with an OrderedExecutor / FutureUtil.Sequencer." |
| B7 | No inline fully qualified class names | Error Prone `UnnecessarilyFullyQualified` (experimental, has a suggested fix; resolves real name collisions correctly) | ≈760 / ≈970 | L (typed) | fix with `-XepPatchChecks:UnnecessarilyFullyQualified -XepPatchLocation:IN_PLACE`, one module per PR, then ERROR | "Reference the class by simple name with an import. Keep the qualified name only when two classes share a simple name in this file, and qualify the less used one. CODING.md#style" |
| B8 | No empty `catch` | Error Prone `EmptyCatch` (on by default, WARNING → ERROR, main only); ast-grep *(prototyped)* | 87 / 779 (65 main files) | L | `@SuppressWarnings` rollout or per-file | "Empty catch swallows the failure. Handle it, propagate it, or log at DEBUG with the exception attached and say why ignoring is safe." |
| B9 | `InterruptedException` must be re-thrown or the flag restored | Error Prone `InterruptedExceptionSwallowed` (experimental); ast-grep *(prototyped)* | 38 / 64 (30 main files; of 253 catches in main) | L–M | per-file | "Call Thread.currentThread().interrupt() before continuing, or propagate. Swallowing it makes shutdown hang." |
| B10 | Unwrap async exceptions before type checks | Checkstyle regexp `getCause\(\) instanceof` now; custom Error Prone `WrappedAsyncException` later | 116 / 320 (51 main files) | M (legitimate `getCause()` on non-async exceptions) | frozen list, main only | "Do not assume getCause() is the business exception. `Throwable cause = FutureUtil.unwrapCompletionException(error);` then test `cause`. CODING.md#exception-wrapping-and-unwrapping" |
| B11 | Do not re-wrap when forwarding a failure | Checkstyle regexp on `completeExceptionally(new (Runtime|Completion|Execution)Exception(` and `new CompletionException(` | 10 / 22 and 46 / 57 | M (a new exception with a message and no cause is fine) | frozen list | "Pass the original error to completeExceptionally(...). When a callback must rethrow, use `throw FutureUtil.wrapToCompletionException(error)` so an existing CompletionException is not wrapped twice." |
| B12 | No `System.out`/`System.err`/`Thread.sleep` in server modules | forbidden-apis *(prototyped signatures)* on main source sets, with a looser signature file for CLI/perf modules | 271 `System.out/err` (26 in `pulsar-broker`), 75 `Thread.sleep` in main | L (bytecode-level, type-accurate, Lombok-proof) | forbidden-apis `@SuppressForbidden` on frozen sites | "Never use System.out/System.err in server code; log with slog via @CustomLog." / "Blocking sleep in production code; schedule on an executor instead." |
| B13 | Every `TODO` carries an issue URL | Checkstyle `RegexpSingleline` `TODO(?!.*https?://)` + frozen list | 73 / 49 (51 main files) | L | frozen list | "Every TODO must reference a GitHub issue: `// TODO: https://github.com/apache/pulsar/issues/NNNN`." |
| B14 | No new reflection into private state in tests | Checkstyle regexp (`setAccessible(true)`, `FieldUtils.read/write`, `getDeclaredField/Method`) on test sources + frozen list | 416 / 311 / 429 calls in 128 / 48 / 127 test files | L | frozen list | same text as A4 |
| B15 | No new direct `MockedPulsarServiceBaseTest` subclasses | Checkstyle regexp `extends MockedPulsarServiceBaseTest` + frozen list, or ArchUnit *(sketch)* | 156 frozen | L. Some tests legitimately need a private broker (custom config, restart) → an explicit `@SuppressWarnings` with a reason | frozen list | "New integration-style tests extend SharedPulsarBaseTest (one shared cluster, a namespace per method; use getNamespace()/newTopicName()). Need a private broker? Say why in a suppression." |
| B16 | No hardcoded `persistent://public/default/…` in `SharedPulsarBaseTest` subclasses | ast-grep rule scoped by `inside: class … extends SharedPulsarBaseTest` (not prototyped) | 13 in 2 files (612 in all tests) | L | fix the 2 files, then ERROR | "The cluster is shared: use newTopicName() / getNamespace(), never a fixed name." |
| B17 | No `@Builder` on public API classes | Checkstyle regexp scoped to the API modules + frozen list | 36 in 3 modules | L | frozen list | "@Builder on a public API class freezes the generated builder as API. Hand-write the builder. CODING.md#general-recommendations" |
| B18 | No new `Pair`/`Triple` return types | Checkstyle regexp + frozen list | 40 / 10 methods; 96 / 56 tuple imports | L | frozen list | "Return a small purpose-named record declared next to the method instead of a positional tuple." |
| B19 | `@Test(enabled = false)` needs an issue link; count may not grow | Checkstyle regexp + ratchet | 116 in 36 test files | L | count ratchet | "Disabled tests rot. Move the test to the `flaky` group with an issue link, or delete it." |
| B20 | Public API signature compatibility | japicmp (`me.champeau.gradle.japicmp`) for `pulsar-client-api`, `pulsar-client-admin-api`, `pulsar-client-api-v5`, `pulsar-functions-api`, `pulsar-io-core` against the last release; accepted-changes file reviewed like code | not measured (needs the previous release jars) | L | accepted-changes file | "Binary-incompatible change to a public API or SPI. Add a default method / new overload instead, or link the PIP that approves the break and record it in api-changes.yaml." |
| B21 | Configuration and metric surface snapshots | a test that renders `ServiceConfiguration` (`@FieldContext` name, type, default, `dynamic`) and the registered metric names to committed golden files; CI labels the PR when a snapshot changes | not measured | L | golden file is the baseline | "Configuration/metric surface changed. Update the snapshot with `./gradlew … -PupdateSnapshots`, update conf/*.conf and the docs, and tick 'default values of configurations' / 'metrics' in the PR." |
| B22 | String concatenation in log calls | Checkstyle regexp (main only) | 11 / 171 | M (multi-line calls are missed, constants concatenated are flagged) | fix 11, then ERROR | "Attach data as structured attributes: `log.info().attr("topic", topic).log("Published")`, not string concatenation." |
| B23 | `verifyTestGroups` fails instead of reporting | add a failure path + run in `build-and-license-check` | not run (read-only constraint) | L | allow-list inside the task | "Test class is in no CI group and would never run in CI. Add `groups = "broker"` (see CONTRIBUTING.md#test-groups-testng)." |

### 4.3 Tier C — needs design work

| # | Rule | Mechanism | Evidence / hits | Why it needs design |
|---|---|---|---|---|
| C1 | Fields are accessed under their documented lock | `@GuardedBy` (annotation jar already on the classpath) + Error Prone `GuardedBy` (ERROR by default) | 0 annotations; 1,302 `synchronized` in 246 main files | Opt-in per class, so no baseline — but someone must decide and write down which lock guards which field. Start with 3–5 classes from the hotspot slice of this report. |
| C2 | Methods run on their documented thread | New `@EventLoopOnly` / `@RunsOn("…")` annotation; runtime assertion injected in tests (a `PulsarTestListener`-enabled `assert executor.inEventLoop()` helper); later a custom Error Prone check modelled on Checker Framework's GUI Effect Checker | 10 ad-hoc `inEventLoop()` assertions today | Requires the concurrency model ARCHITECTURE.md says does not exist yet. The annotation *is* the documentation; do both together. |
| C3 | No blocking calls on Netty event-loop threads | BlockHound in a dedicated broker/client test task (Netty ships `NettyBlockHoundIntegration`) | 169 `.join()` in main; no detector today | Needs `-XX:+AllowRedefinitionToAddDeleteMethods`; JDK 25 support unverified; Pulsar intentionally uses `synchronized` on IO paths, so an allow-list must be curated. Pilot on JDK 21 first. |
| C4 | Blocking inside a `CompletableFuture`-returning method | custom Error Prone `BlockingCallInAsyncMethod` | syntax-only count is 3 / 2 outside lambdas after excluding `x.get(a, b)` look-alikes; type information is required to do better | `join()` on a future already known complete (after `allOf`) is idiomatic here and must be exempt. |
| C5 | Nullness | NullAway with `OnlyNullMarked` | 0 `@NullMarked` packages, 93 `@Nullable` in main | Zero cost to switch on (nothing is marked), then one package at a time. Lombok is "best effort" per the NullAway README; needs `lombok.addLombokGeneratedAnnotation` and a trial module. |
| C6 | Bug-fix test fails on the unpatched code | CI job (see §6.2) | — | Needs rules for compile failures against base, test-only PRs, and an opt-out label. |
| C7 | Tests that cannot fail | ast-grep *(prototyped: `test-without-assertion.yml`)* as an **informational** PR annotation | ≤159 of 14,641 `@Test` methods (upper bound; helper methods that assert are invisible to it) | Helper-method assertions make it M–H FP; only useful as a diff-scoped hint or with the fail-on-base job. |
| C8 | PIP required for API / protocol / config / REST changes | CI check: PR touches `pulsar-client-api*/**`, `**/*.proto`, `ServiceConfiguration.java`, admin REST resources ⇒ body must contain `PIP: #n` or a committer applies `no-pip-needed` | — | Path list and exemptions need agreement on dev@. |
| C9 | `javac -Werror` for selected lints | per-module `-Xlint:… -Werror`, enabled module by module | warning counts not measured (needs a build) | Lombok and generated code produce noise; pick lints (`try`, `fallthrough`, `overrides`, `removal`) and modules deliberately. |
| C10 | Linearizability / schedule exploration of concurrent state machines | Lincheck, Fray (see §5) | — | Needs extracted, deterministic units; that refactoring is the real work (and is itself a layer-1 improvement). |

### 4.4 Tier D — not worth gating

| # | Idea | Why not |
|---|---|---|
| D1 | Lint "new logs default to DEBUG" | Level choice is judgement. A diff-scoped *comment* ("this PR adds N `log.info` calls") is the most that is defensible. |
| D2 | Ban `String.format` / `Enum.values()` | Only wrong on hot paths (828 `String.format` in main); there is no machine-readable notion of "hot path". Revisit if a `@HotPath` annotation is introduced. |
| D3 | Gate on TestNG `Assert` → AssertJ | 1,425 files. Do it as an optional mass rewrite (Picnic Refaster `TestNGToAssertJRules`), never as a gate. |
| D4 | Ban `.join()` / `.get()` globally | 169 / 1,956 hits; most are legal (tests, startup, completed futures). Needs C2/C3. |
| D5 | PMD/CPD duplication gate | Duplication here is structural (v4/v5 clients, load-manager generations). A threshold would only produce suppressions. |
| D6 | Coverage percentage gate | No coverage producer exists; percentage gates reward assertion-free tests — the opposite of the goal. |
| D7 | SpotBugs as a blanket gate | Overlaps Error Prone; slower (bytecode, after compile); the 27 old exclude files show how it decayed last time. |
| D8 | jqwik | JUnit Platform only, in "pure maintenance mode", and its user guide carries an explicit clause against use by AI agents (see §5). |

### 4.5 What the counts say

- Three prose rules are **already at zero** (A1, A11, nested futures ≈ 0). A lint costs nothing and
  prevents regression forever. This is the cheapest class of guardrail and none of it is taken.
- The slog migration is essentially complete in main (566 `@CustomLog` classes vs 13 files importing
  SLF4J). The remaining risk is agents copying SLF4J idioms from training data, not from the repo — a
  lint with the slog example in its message is the right fix.
- The **test tree is where agents learn bad habits**: 793 sleeps, ~1,250 reflection calls, 779 empty
  catches, 1,373 discarded `*Async` results. Test code is 53 % of all Java lines. Freeze first, clean
  second.
- The lock-related findings concentrate in a few files (`ManagedLedgerImpl`, `ManagedCursorImpl`,
  `PendingAckHandleImpl`, `PersistentTopic`, the load managers). That is the argument for C1 on exactly
  those classes rather than a repo-wide campaign.

---

## 5. Heavier tools, evaluated for Pulsar

Constraints: ASF project (Category X = may not be *included or distributed*; the ASF's third-party
policy states that "using a GPL'ed tool during the build is okay" — <https://www.apache.org/legal/resolved.html>,
section "prohibited"; Checkstyle itself is LGPL-2.1 and already used this way). Build JDK 21/25; client
modules `--release 17`; Lombok everywhere; TestNG; Gradle with configuration cache.

| Tool | Version (date), licence | JDK 21 / 25 | Build cost (estimate) | Where | Verdict |
|---|---|---|---|---|---|
| **Error Prone** | 2.53.0 (2026-11-18), Apache-2.0. Gradle `net.ltgt.errorprone` 5.2.0. <https://github.com/google/error-prone/releases>, <https://github.com/tbroyer/gradle-errorprone-plugin> | Needs JDK 21+ to run since 2.43.0 — fine, Pulsar builds on 21/25. On JDK 21 needs `-XDaddTypeAnnotationsToSymbol=true` since 2.46.0. Explicit JDK 25 statement unverified (2.45.0 notes JDK 26 EA). | Typically a noticeable fraction of `javac` time; measure on `pulsar-broker`. Not source-only, so it belongs in `sanityCheck`/compile, not `quickCheck`. | Every PR, main source sets; tests later | **Adopt.** The single most valuable addition. No native baseline (<https://errorprone.info/docs/flags>): use `-XepExcludedPaths` for generated code, per-check severity, auto-patching, or Palantir suppressible-error-prone 2.36.0 (Apache-2.0, <https://github.com/palantir/suppressible-error-prone>). Add `-XepDisableWarningsInGeneratedCode` and Lombok's generated-annotation setting. |
| Custom Error Prone checks | `BugChecker` + `@AutoService`, loaded from the annotation-processor path (<https://errorprone.info/docs/plugins>) | as above | small | new `pulsar-errorprone-checks` module under `build-logic/` or `buildtools/` | **Adopt after the built-ins land.** No built-in or third-party check exists for "CF method throws synchronously" or "thenApply returns a future" (built-ins: `FutureReturnValueIgnored`, `FutureTransformAsync`, `AsyncFunctionReturnsNull`, `AsyncCallableReturnsNull`). Sketch in `prototypes/guardrails/errorprone/`. |
| Palantir baseline-error-prone | 0.34.0 (2026-11-09), Apache-2.0. <https://github.com/palantir/baseline-error-prone> | — | none extra | with Error Prone | **Cherry-pick** `DangerousCompletableFutureUsage`. Its `Slf4j*` checks are irrelevant after the slog migration. |
| Picnic error-prone-support | 0.30.0 (2026-07-05), MIT. <https://github.com/PicnicSupermarket/error-prone-support> | — | — | one-off rewrites | **Use for cleanup only** (`TestNGToAssertJRules` Refaster set). |
| **NullAway + JSpecify** | NullAway 0.14.4 (2026-11-16), MIT, requires Error Prone ≥ 2.36.0; JSpecify 1.0.1, Apache-2.0. <https://github.com/uber/NullAway>, <https://jspecify.dev/docs/whether/> | JSpecify generics mode needs JDK 22+ or the javac flag on 21.0.8+; still described as under development (<https://github.com/uber/NullAway/wiki/JSpecify-Support>) | small on top of Error Prone | per package, opt-in | **Adopt opt-in** with `NullAway:OnlyNullMarked`. Nothing is `@NullMarked` today, so enabling costs nothing; mark the public API packages first. Lombok is best-effort per the README — trial one module before committing. |
| **Checker Framework** (Lock Checker, Resource Leak Checker, GUI Effect Checker) | 4.4.0 (2026-11-02). Checker: GPL-2.0 with Classpath exception; `checker-qual`: MIT. <https://github.com/typetools/checker-framework>, <https://checkerframework.org/manual/> | Requires JDK 17+ javac; runs on 25 since 3.49.5 | High; compile-time multiplier unverified | — | **Not realistic repo-wide.** Lombok requires delombok (errors then point at delomboked sources). Resource-leak checking needs `@Owning`/`@MustCall` annotations across the `ByteBuf` flow, and reference counting (`retain`/`release`) is not an ownership discipline it models. Consider only for one small Lombok-free module as an experiment. The GUI Effect Checker is the right *model* for event-loop affinity (C2), not a tool to deploy. |
| **SpotBugs / FindSecBugs** | SpotBugs 4.10.5 (2026-10-12), LGPL-2.1; Gradle `com.github.spotbugs` 6.5.15 (Apache-2.0), supports `baselineFile`. FindSecBugs 1.14.0 (2025), LGPL-3.0, no release since. <https://github.com/spotbugs/spotbugs>, <https://github.com/spotbugs/spotbugs-gradle-plugin> | Java 25 class files since 4.9.7/4.10.0 | Minutes per large module (bytecode analysis after compile) | nightly at most | **Skip as a gate.** Build-time use is licence-compatible, but Error Prone + CodeQL cover most of it. If wanted, run only the multithreaded-correctness category nightly on `managed-ledger` and `pulsar-broker`. Either way, delete the 27 orphaned `findbugsExclude.xml` and the `@SuppressFBWarnings` that reference a tool that does not run — or reinstate the tool. |
| **PMD / CPD** | 7.30.0 (2026-11-27), BSD-style. <https://github.com/pmd/pmd> | Java 25 syntax since 7.16.0 | ~1 min, source-only | one-off report | **Report, don't gate.** CPD is useful once, to size the v4/v5 and dispatcher duplication for the design-layer work. |
| **ArchUnit** | 1.5.1 (2026-09-25), Apache-2.0. <https://github.com/TNG/ArchUnit>, <https://www.archunit.org/userguide/html/000_Index.html> | Java 25 class files since 1.4.1 | seconds–1 min per module (a normal test) | every PR, as TestNG tests using the core API | **Adopt for 5–10 structural rules**: API modules free of third-party types, no new `MockedPulsarServiceBaseTest` subclasses, `synchronized` + future, module layering. `FreezingArchRule` is the built-in ratchet (text store committed; set `allowStoreCreation=false` in CI). Sketch in `prototypes/guardrails/archunit/`. |
| **forbidden-apis** | 3.11 (2026-09-20), Apache-2.0, Gradle id `de.thetaphi.forbiddenapis`. <https://github.com/policeman-tools/forbidden-apis/wiki/Changes> | Java 25 signatures since 3.10 | seconds (bytecode scan) | every PR | **Adopt.** Type-accurate and Lombok-proof for "never call X" rules (A9, A10, B12). Signature file in `prototypes/guardrails/forbidden-apis/`. |
| **ast-grep** | 0.51.3 (2026-11-16), MIT. <https://github.com/ast-grep/ast-grep>, <https://ast-grep.github.io/reference/cli/scan.html> | n/a (native binary) | **5.2 s wall measured** for 12 rules over 5,300 files (11-core laptop) | every PR, inside `quickCheck` | **Adopt as the fast structural tier.** `severity: error` rules make `ast-grep scan` exit 1. Not type-aware — use it for lexical-structure rules (under-lock, throw-in-method) and move a rule to Error Prone when it needs types. The action `ast-grep/action` must be on the ASF allow-list, or install the binary in a step. |
| Semgrep CE / Opengrep | Semgrep 1.187.0, engine LGPL-2.1, maintained rules under the Semgrep Rules License since Dec 2024 (<https://semgrep.dev/blog/2024/important-updates-to-semgrep-oss>); Opengrep 2.1.0, LGPL-2.1 (<https://github.com/opengrep/opengrep>) | n/a | — | — | **Skip** — ast-grep covers the need with a simpler licence story. |
| **BlockHound** | 1.0.19.RELEASE (2026-11-20), Apache-2.0; recent releases are mostly dependency bumps. <https://github.com/reactor/BlockHound> | CI covers JDK 13 and 17 only; fixes for 21/22 landed; **JDK 25 unverified**. Still needs `-XX:+AllowRedefinitionToAddDeleteMethods`. No virtual-thread handling found (unverified). Netty 4.1 and 4.2 still ship `NettyBlockHoundIntegration`. | Slows instrumented tests; separate task | nightly, one dedicated broker + client test task on JDK 21 | **Pilot (C3).** It is the only off-the-shelf detector for the #1 prose rule. Expect a sizeable allow-list. |
| **jcstress** | 0.16 (2023-02), low activity; GPL-2.0 with Classpath exception. <https://github.com/openjdk/jcstress> | — | minutes–hours per suite | manual / nightly | **Niche.** Good for JMM questions about one small lock-free class (visibility of a field, a custom counter). Keep it test-only and undistributed; check the ASF "GPL with classpath exception" caveats before adding it to the build. |
| **Lincheck** | 4.0 (2026-11-27), MPL-2.0 (ASF Category B). <https://github.com/JetBrains/lincheck> | Project builds/tests on 8–21; **JDK 25 unverified**; open issue with compact object headers | seconds–minutes per data structure | nightly, per class | **Pilot** on self-contained concurrent structures (the custom concurrent maps/sets and range sets in `pulsar-common`, rate limiters). Docs and examples are Kotlin; Java + TestNG use is plausible (plain function call) but unverified. Needs deterministic code. |
| **Fray** | 0.9.3 (2026-11-29), Apache-2.0, pre-1.0; OOPSLA 2025 paper (doi 10.1145/3764119). <https://github.com/cmu-pasta/fray> | Runs tests on a jlink-instrumented **JDK 25** plus a native agent (Linux x64/arm64, macOS arm64, Windows x64). Virtual threads unsupported. | minutes per test (many schedules) | nightly, selected tests | **Pilot — the best fit for "state check and act on different threads".** Controls real `synchronized`/`Lock`/`CompletableFuture` code without rewriting it, and replays a failing schedule. JUnit 5 extension; `FrayInTestLauncher` for TestNG. Pre-1.0: keep it out of the merge gate. |
| Java PathFinder | no releases; master targets Java 11. <https://github.com/javapathfinder/jpf-core> | No | — | — | **Not usable** for JDK 21/25 + Netty. |
| Infer / RacerD | 1.3.0 (2026-05-12), MIT; README warns Java support may pull in GPL parts. <https://fbinfer.com/docs/checker-racerd/> | unverified | high | — | **Skip.** No Gradle plugin, Lombok behaviour unknown, ignores `volatile`. |
| Coyote-style systematic testing | (no maintained JVM equivalent found besides Fray) | — | — | — | Use Fray. |
| **jqwik** | 1.10.2 (2026-10-10), EPL-2.0. <https://github.com/jqwik-team/jqwik> | — | — | — | **Do not adopt.** JUnit Platform only; README declares maintenance mode; since 1.10 the user guide has an "Anti-AI Usage Clause" (<https://jqwik.net/docs/current/user-guide.html#anti-ai-usage-clause>) saying the project is not meant to be used by AI coding agents and printing a line to that effect at run time. For stateful/property tests, write small hand-rolled randomized model tests with a logged seed, or evaluate another library separately. |
| **PIT** | 1.30.2 (2026-11-05), Apache-2.0; Gradle `info.solidsoft.pitest` 1.19.0. <https://github.com/hcoles/pitest> | Java 25 fix in 1.25.8 | Far too slow against in-JVM-broker tests; minutes per class against true unit tests | manual / nightly on pure-logic packages | **Not a PR gate.** `pitest-testng-plugin` 1.0.0 is from 2022 and unmaintained; changed-lines mode (`+GIT(from[…])`) needs a paid Arcmutate licence (<https://docs.arcmutate.com/docs/git-integration.html>). The "fail on base" job (§6.2) gives most of the value for a fraction of the cost. |
| **Jazzer** | 0.30.0 (2026-02-24), Apache-2.0 again since 2024-12. <https://github.com/CodeIntelligenceTesting/jazzer> | — | continuous, off-PR | OSS-Fuzz | **Worth a separate proposal.** Targets: `PulsarApi` frame decoding, `MLDataFormats`, schema parsers, topic-name parsing. JUnit 5 or standalone launcher (no TestNG). Pulsar has no `projects/pulsar` in google/oss-fuzz today. |
| **japicmp** | 0.28.0 (2026-11-27), Apache-2.0; Gradle id `me.champeau.gradle.japicmp` 0.4.6 (2025-02). <https://github.com/siom79/japicmp> | — | seconds per module | every PR for 5 API modules | **Adopt (B20).** revapi is near-dormant (last release 2025-04) — skip. |
| **buf breaking** | buf 1.75.0 (2026-10-22), Apache-2.0. <https://buf.build/docs/breaking/rules/> | n/a | seconds | PRs touching `.proto` | **Adopt (A14)** with category `WIRE` (binary encoding only, which is what matters for the LightProto/protobuf code generated from these files). protolock is dormant (last release 2023). |
| **OpenRewrite** | rewrite 8.120.0 (2026-11-28), core Apache-2.0; Gradle `org.openrewrite.rewrite` 7.44.1. <https://docs.openrewrite.org/licensing/openrewrite-licensing> | — | minutes, one-off | cleanup PRs only | **Core only.** `rewrite-static-analysis`, `rewrite-migrate-java`, `rewrite-testing-frameworks`, `rewrite-logging-frameworks` are under the Moderne Source Available License (not OSI; ASF category unknown) — do not put them in the build. For mass cleanup prefer Error Prone patching and Refaster, which are Apache-2.0/MIT. |
| Checkstyle baseline | Checkstyle 14.5.0, LGPL-2.1; no native baseline; `-G` generates a file+check suppression list. <https://checkstyle.org/cmdline.html> | — | — | — | **Use `-G`-style frozen lists** in a separate, generated suppressions file with a header "may only shrink". |

**Ratchet patterns at Gradle level** (all workable with the current convention-plugin layout):
1. *Frozen suppression file* for Checkstyle (generated, separate from the hand-written one).
2. *Count ratchet task* (`prototypes/guardrails/ratchet/ratchet.py` → a small `Exec`/custom task in
   `pulsar.code-quality-conventions`): compares per-(rule, file) counts to a committed TSV; fails on
   growth, and fails with "re-record" on shrink.
3. *Module allow-list in the convention plugin*: e.g. `errorprone { enabled = project.path in strictModules }`,
   the same shape as the existing `clientProjects` set — new modules are strict by default, old ones
   are removed from the lenient list one at a time.
4. *`FreezingArchRule`* and *`@SuppressWarnings("for-rollout:Check")`* for ArchUnit and Error Prone.
5. A CI assertion that the baseline files' line counts did not increase in the PR.

---

## 6. Process guardrails enforceable by automation

### 6.1 What the ASF policy actually asks (fetched 2026-11-30)

- <https://www.apache.org/legal/generative-tooling.html> (source last changed 2026-11-23): the tool's
  terms must not restrict the output inconsistently with the Open Source Definition; no third-party
  material unless compatibly licensed; ICLA duties still apply.
- Disclosure is a **recommended practice**, not mandatory, and the page's example tokens are
  `Generated-by:` and `Co-authored-by:`. **`Assisted-by:` does not appear on the official page**; it
  comes from a draft for agents (<https://apache.org/legal/generative-tooling-agents.html>, "not yet
  ASF guidance"). Pulsar's AGENTS.md ("consider adding `Assisted-by:`") follows the draft. A CI check
  that *requires* a trailer would therefore be a Pulsar PMC decision going beyond ASF policy — and it
  is trivially satisfied or omitted, so it measures honesty, not quality.
- 2026 addition: AI-generated text published in project spaces must be labelled unless a person
  reviewed it and takes responsibility.

### 6.2 Candidate automations

| # | Automation | Enforceable? | Precedent | Pulsar specifics | Effort |
|---|---|---|---|---|---|
| P1 | **Open-PR cap for non-committers** | Yes — `.asf.yaml` `github.pull_requests.creation_cap` (`enabled`, `max_open_pull_requests`, `include_drafts`, `bypass_users`) <https://github.com/apache/infrastructure-asfyaml/blob/main/README.md> | Airflow: 5; DataFusion: 3 ("With coding agents, the number of open PRs now far exceeds our review capacity") <https://github.com/apache/datafusion/blob/main/.asf.yaml>; CPython: 3; GitHub native since 2026-06-17 <https://github.blog/changelog/2026-06-17-limit-open-pull-requests-for-users-without-write-access/> | Not configured today. One block in `.asf.yaml`. | 1 hour + dev@ vote |
| P2 | **PR-body check** | Yes | Django `scripts/pr_quality/check_pr.py`: fails without ticket, description, exactly one AI-disclosure checkbox and a completed checklist; auto-closes failing PRs from new authors after 24 h <https://github.com/django/django/blob/main/scripts/pr_quality/check_pr.py> | Extend `ci-semantic-pull-request.yml` (it already runs on `edited`): fail when the template's placeholder text survives (`Fixes #xyz`, `Main Issue: #xyz`, `PIP: #xyz`, "*(Please pick either of the following options)*"), when Motivation/Modifications are empty or equal to the title, or when "Verifying this change" names no test. Add it to the required contexts — the title check is not required today either. | 1–2 days |
| P3 | **Computed impact checkboxes** | Yes | — | Replace "Does this PR potentially affect…" honour boxes with facts from §4: buf (binary protocol), japicmp (public API), snapshots (config defaults, metrics), path filters (dependencies = `gradle/libs.versions.toml`, REST = admin resources). A bot applies labels; mismatch with the ticked boxes fails P2. | after A14/B20/B21 |
| P4 | **Test must fail on base** | Yes, with care | dotnet/maui `verify-tests-fail.ps1` inside its PR-review gate <https://github.com/dotnet/maui/blob/main/.github/pr-review/pr-gate.md>. No ASF precedent found. | For `[fix]` PRs with changed test files (`changes-filter.yaml` already yields `tests_files`): check out the PR head, restore `**/src/main/java/**` from the merge base, run only the changed test classes with `-PtestRetryCount=0 -PtestFailFast=false`; require ≥ 1 failure. Compile failure against base = "not evaluable" (neutral) rather than pass. Opt-out label `no-fail-on-base` for committers. One module compile plus a few classes: estimate 5–15 min. | 3–5 days |
| P5 | **Fork CI must be green first** | Yes | Spark runs the build in the contributor's fork and mirrors status <https://github.com/apache/spark/blob/master/.github/workflows/notify_test_workflow.yml>; Airflow fork-CI gate pilot <https://github.com/apache/airflow/blob/main/.github/fork-ci-gate.toml> | Pulsar already has Personal CI and the `ready-to-test` gate. Extend `check-pr-ready-to-test.js`: for authors without write access, look up the latest `Pulsar CI` run for the head SHA in the fork via the Actions API; if absent or red, stop with the existing summary text. The `ready-to-test` label stays as the committer override. | 2–3 days |
| P6 | **CODEOWNERS for hot classes** | Yes | `.asf.yaml` already sets `require_code_owner_reviews: true` | Add `.github/CODEOWNERS` for `managed-ledger/**`, dispatchers, `PersistentTopic`, `ServerCnx`, `ProducerImpl`/`ConsumerImpl`, `*.proto`, `pulsar-client-api*/**`, `build-logic/**`, `.github/**`, and the lint baselines themselves. Caveat: owners must be people/teams with write access; an empty owner set on apache/* needs Infra confirmation. | hours + agreement |
| P7 | **Size / scope signals** | Label yes; hard limit no | Kubernetes `size/*` labels (<https://docs.prow.k8s.io/docs/_print>); Airflow auto-approves fork CI only for small PRs | Label `size/S…XL` from changed main-source lines; a PR touching > N modules with a `[fix]` title, or mixing `src/main` changes with > X % unrelated-file churn, gets `needs-split`. Advisory — a hard limit punishes legitimate refactors. | 1 day |
| P8 | **First-time contributor workflow approval** | Yes (GitHub repo setting; not in `.asf.yaml`) <https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/enabling-features-for-your-repository/managing-github-actions-settings-for-a-repository> | — | CONTRIBUTING.md says approval is already required for fork PRs. P5 makes this cheaper: approve only when fork CI is green. | — |
| P9 | **Stale / auto-close** | Yes | Airflow closes gated PRs after 30 days without fork-CI activity; Django after 24 h for failing PRs from new authors | Auto-convert to draft when P2/P5 fail for 7 days; close drafts idle for 30 days with a reopen invitation. Exempt committers and PRs with a human review. | 1 day |
| P10 | **Disclosure trailer check** | Technically yes; value low | Kernel uses `Assisted-by:`; Kubernetes forbids such trailers; Spark asks in the template with no check | Do not gate. If the PMC wants data, add one optional template checkbox and report the rate; do not fail CI on it. | — |
| P11 | **AI first-pass review** | Advisory only | `.asf.yaml` `copilot_code_review` exists; enabled in Arrow, Polaris, Ozone and others <https://github.com/apache/arrow/blob/main/.asf.yaml>; Django forbids it; Rust allows advisory bots only <https://forge.rust-lang.org/policies/llm-usage.html> | Lowest pyramid layer, automated. Useful only *after* the lints exist, pointed at what lints cannot see (design, scope). Never a merge gate. | PMC decision |
| P12 | **Per-PR mutation score on changed lines** | Not practical now | Google does it at review time (<https://research.google/pubs/practical-mutation-testing-at-scale-a-view-from-google/>); Arcmutate does it for PIT (paid) | See PIT verdict in §5. P4 is the affordable substitute. | — |
| P13 | **Baseline files may only shrink** | Yes | — | CI step: `git diff --numstat base...head -- <baseline files>` must show additions ≤ deletions. Put the baselines under CODEOWNERS. | hours |
| P14 | **Design note for state-machine changes** | Partly | Kubernetes KEPs / Pulsar PIPs | CI check: PR touches a CODEOWNERS "state machine" path ⇒ body must contain a "Concurrency notes" section (which thread, which lock, what ordering). Presence is checkable; quality is for the code owner. | 1 day after P2/P6 |

### 6.3 What other projects did in 2025–2026 — enforced vs. declared

| Project | Policy | Automated enforcement? | Source |
|---|---|---|---|
| Apache Airflow | Quality criteria for non-committer PRs; 5 open PRs | **Yes** — cap, auto-triage to Draft, labels, fork-CI pilot; tooling now Apache Magpie, human-confirmed | <https://github.com/apache/airflow/blob/main/contributing-docs/05_pull_requests.rst>, <https://magpie.apache.org/docs/pr-management/readme> |
| Apache DataFusion | 3 open PRs | **Yes** (`creation_cap`) | <https://github.com/apache/datafusion/blob/main/.asf.yaml> |
| Apache Spark | Template question on generative tooling | No check found | <https://github.com/apache/spark/blob/master/.github/PULL_REQUEST_TEMPLATE> |
| Django | Disclosure; no AI review requests | **Yes** — PR quality script + auto-close | see P2 |
| Ghostty | All AI use disclosed; unvouched PRs auto-closed | **Yes** — `vouch` actions | <https://github.com/ghostty-org/ghostty/blob/main/AI_POLICY.md>, <https://github.com/mitchellh/vouch> |
| CPython | Disclosure appreciated; labels trigger bot comment; 3 open PRs from 2026-10-20 | Mixed | <https://devguide.python.org/getting-started/ai-tools/>, <https://discuss.python.org/t/pull-request-limits-for-cpython-repo/109564> |
| Rust | No LLM-written descriptions/comments; label; circuit breaker on share of merged PRs | Mixed | <https://forge.rust-lang.org/policies/llm-usage.html> |
| LLVM | Human in the loop; no autonomous agents | Mostly declared (label + moderation) | <https://llvm.org/docs/AIToolPolicy.html> |
| Kubernetes | Disclose in description; no AI trailers; no large AI PRs | Declared | <https://www.kubernetes.dev/docs/guide/pull-requests/> |
| Linux kernel | Agents must not add `Signed-off-by`; disclose tools | Declared | <https://docs.kernel.org/process/coding-assistants.html>, <https://docs.kernel.org/process/generated-content.html> |
| curl | AI use in reports disclosed; bug bounty ended 2026-01-31 | Incentive change, no bot | <https://daniel.haxx.se/blog/2026/01/26/the-end-of-the-curl-bug-bounty/> |
| Zig, QEMU, Gentoo, NetBSD | Bans / presumption of taint | Declared | <https://ziglang.org/code-of-conduct/>, <https://www.qemu.org/docs/master/devel/code-provenance.html>, <https://wiki.gentoo.org/wiki/Project:Council/AI_policy>, <https://www.netbsd.org/developers/commit-guidelines.html> |
| GitHub platform | Collaborators-only PRs (2026-02-13); open-PR limits (2026-06-17), org level (08-06), exemptions by age/history (10-28) | **Yes** | <https://github.blog/changelog/2026-02-13-new-repository-settings-for-configuring-pull-request-access/>, <https://github.blog/changelog/2026-10-28-pull-request-limits-exempt-contributors-by-age-or-history> |

**Pattern.** Every project that reports relief automated *intake* (caps, quality gates, fork CI,
auto-draft/close). Declared-only policies (disclosure, bans) changed nothing measurable by themselves.
None of them gates on *code-level* lints for AI-typical mistakes — that part (§4) is where Pulsar would
be ahead rather than catching up.

---

## 7. The agent-facing view

What makes an agent's first attempt correct, by pyramid layer. Items marked ✔ exist today.

| Layer | Today | Add | Why it works on agents |
|---|---|---|---|
| **1 Codebase design** | `FutureUtil.supplySafely`, `unwrapCompletionException`, `wrapToCompletionException`, `Sequencer`, `AsyncSemaphoreImpl` ✔; `SharedPulsarBaseTest` ✔; slog ✔ | (a) A single "async method" entry helper so the safe form is the shortest form, and lints point to it. (b) Finish removing copyable twins: the 13 SLF4J files, `DispatchRateLimiterClassicImpl`/`…FactoryClassic`, direct `MockedPulsarServiceBaseTest` use where a shared cluster suffices, 36 `@Builder` API classes. (c) Extract state machines from `ManagedLedgerImpl`/`PersistentTopic`-size classes into units small enough for Fray/Lincheck. (d) A deterministic broker harness (virtual time, controllable executors, fault-injecting mock BookKeeper — partly present as `pulsarTestContext.getMockBookKeeper()` interceptors) so the *easy* test is the deterministic one, not sleep + Awaitility. | An agent imitates the nearest example. If the only examples are right, it is right. Deleting a twin is worth more than a paragraph telling agents not to copy it. |
| **2 Static analysis** | `quickCheck` (source-only) and `sanityCheck` ✔; per-module variants (`:pulsar-broker:quickCheck`) ✔ | (a) §4 tier A/B inside `quickCheck`, so the existing "run before claiming conformance" instruction covers them. (b) Diagnostics that contain the fix and the CODING.md anchor (texts in §4). (c) A `lintChanged` entry point that checks only files changed against the merge base — seconds, and it reports only what the agent just wrote. (d) Error Prone suggested fixes for mechanical rules, so the agent applies a patch instead of guessing. | Agents read diagnostics verbatim and act on them at the moment of the mistake; they read AGENTS.md once, at the start, and paraphrase it. |
| **3 Runtime verification** | paranoid leak detection ✔, 5-min timeout ✔, scoped `--tests` runs ✔ | (a) `fail_on_leak` and `-PtestExitJvmOnLeak=true` as the documented default for agent runs. (b) `-PtestRetryCount=0` in the documented agent verify command (retry-once hides the flakiness the agent just introduced). (c) The fail-on-base script available locally (`./pulsar-build/verify_test_fails_on_base.sh <TestClass>`), since CONTRIBUTING.md already asks agents to do this by hand. (d) Thread-affinity assertions active in tests (C2). | Gives the agent a yes/no answer it cannot argue with, in the loop, before a human sees the PR. |
| **4 Prose** | AGENTS.md as a router ✔, CODING.md ✔, area guides ✔, `.github/instructions/*.md`, `copilot-instructions.md` ✔ | (a) **Shrink it as lints land**: each CODING.md rule that gets a lint gains a "(enforced: rule-id)" tag, and prose-only rules become the visible backlog. (b) A module map with thread affinity ("runs on: Netty IO loop / ordered executor keyed by topic / metadata callback thread; may block: no") — the documentation half of C2. (c) Single source is already in place: `CLAUDE.md` and `.github/copilot-instructions.md` are symlinks to `AGENTS.md` ✔ — keep it that way. | Prose is for what cannot be checked: intent, scope, trade-offs. Anything checkable left in prose is a rule the project has decided not to enforce. |
| **5 Human review** | 1 approval, conversation resolution ✔ | CODEOWNERS (P6), computed impact labels (P3), fail-on-base result and lint status visible on the PR | Reviewers spend attention on design and concurrency reasoning — the things no tool above can judge — instead of re-typing CODING.md. |

A concrete "agent verify" recipe that the above would enable (all commands exist today except the
two marked new):

```
./gradlew :<module>:quickCheck                     # style + licence (+ async lint tier, new)
./gradlew :<module>:compileJava :<module>:compileTestJava
./gradlew :<module>:test --tests '<ChangedTest>' -PtestRetryCount=0 -PtestExitJvmOnLeak=true
./pulsar-build/verify_test_fails_on_base.sh '<ChangedTest>'   # new
```

---

## 8. Phased roadmap

Effort in engineer-days for someone who knows the build; excludes dev@ discussion time.

### First 30 days — wire what exists, lock in what is already clean

| Item | Ref | Effort |
|---|---|---|
| Pass `CHANGED_TESTS` in `pulsar-ci.yaml` unit jobs | A13 | 0.5 |
| Survey recent master `leak_report.txt` artifacts; quarantine known leakers; flip PR default to `fail_on_leak` | A12 | 2–3 |
| Seven Checkstyle additions with generated frozen lists, in a separate generated suppressions file | A1–A7 | 1–2 |
| ast-grep tier in `quickCheck` with the ratchet: A8, B1, B3, B5 at ERROR against baseline; B4, C7 as warnings | A8, B1–B5 | 3–4 |
| Fix the small sets outright: 5 dropped futures (A8), 6 `supplyAsync` (A9), 5 executors (A10), 8 `printStackTrace`, 1 nested future | — | 2 |
| `.asf.yaml` `creation_cap`; add `CODEOWNERS`; PR-body check; make title + body checks required | P1, P2, P6 | 2–3 |
| `buf breaking` (WIRE) job for `.proto` changes | A14 | 1 |
| Remove dead config: 27 `findbugsExclude.xml` + `src/findbugs-exclude.xml`, `need_owasp` filter; decide on `codecov.yml` | §2 | 0.5 |
| Tag enforced rules in CODING.md with their rule id | §7 | 0.5 |

Total ≈ 13–17 days. No new compile-time cost; `quickCheck` grows by seconds.

### One quarter — the typed tier and the compatibility gates

| Item | Ref | Effort |
|---|---|---|
| Error Prone on main source sets via the convention plugin, module allow-list ratchet; start with `pulsar-common`, `managed-ledger`, `pulsar-client`, then `pulsar-broker` | B2, B7–B9 | 8–12 |
| `UnnecessarilyFullyQualified` auto-patch, one module per PR, then ERROR | B7 | 3–5 (mostly review) |
| forbidden-apis on main source sets | A9, A10, B12 | 2 |
| `pulsar-errorprone-checks`: `CompletableFutureMethodThrows`, `ThenApplyReturnsFuture`, `CompleteUnderLock` with tests; retire the matching ast-grep rules | B1, B3, A8 | 8–10 |
| japicmp for the 5 API modules; config and metric snapshots; computed impact labels | B20, B21, P3 | 6–8 |
| "Test must fail on base" job + local script | P4, C6 | 3–5 |
| Fork-CI-green gate in `check-pr-ready-to-test` | P5 | 2–3 |
| Remaining frozen-list rules (B6, B10, B11, B13–B19) and "baseline may only shrink" CI step | — | 3–4 |
| ArchUnit test module with 5–10 rules | A11, B6, B15 | 3 |
| Write the concurrency model + thread-affinity module map; annotate 3–5 hot classes with `@GuardedBy` | C1, C2 | 10–15 (design-heavy) |

Total ≈ 50–65 days.

### One year — verification and structural cleanup

| Item | Ref | Effort |
|---|---|---|
| Burn down baselines: test `Thread.sleep` (793), reflection (~1,250 calls), empty catches, discarded futures — module by module, mechanical PRs agreed on dev@ first (CONTRIBUTING.md is explicit that unsolicited mass refactoring is unwelcome) | §4 | ongoing |
| `@EventLoopOnly`/`@RunsOn` annotation, runtime assertion in tests, custom Error Prone check | C2, C4 | 15–25 |
| BlockHound nightly pilot (JDK 21) on broker and client test subsets | C3 | 5–8 |
| Fray nightly on 3–5 extracted state machines; Lincheck on concurrent collections | C10 | 15–25 |
| NullAway `OnlyNullMarked`, public API packages first | C5 | 10–15 |
| Jazzer targets + OSS-Fuzz onboarding proposal | §5 | 8–12 |
| Deterministic broker test harness (virtual time, controlled executors) | §7 layer 1 | large; own PIP |
| Extract state machines from the largest classes | §7 layer 1 | large; own PIP |
| Error Prone on test source sets | — | 5–8 |

---

## 9. Caveats

- **Syntax-level counts over- and under-count.** `.join()` includes `Thread.join()` and `String.join`
  is excluded only by arity; `callback-under-lock` matches by receiver name; `async-result-ignored`
  assumes methods named `…Async` return futures; `test-without-assertion` cannot see assertions in
  helper methods (hence "≤ 159"). The FQN count excludes string literals but includes legitimate
  name-collision cases, which the documented exception allows.
- **"Under lock" rules see `synchronized` only**, not `ReentrantLock`/`StampedLock` regions (75 and 40
  mentions in main), so B3–B5 under-count.
- **No Gradle task was run.** `verifyTestGroups` issues, `javac` warning counts, japicmp diffs and
  current Netty leak counts are therefore not measured.
- **Tool facts** come from a web check on 2026-11-30. Items marked unverified (JDK 25 for BlockHound,
  Lincheck and Error Prone's explicit statement; Lincheck from Java/TestNG; Checker Framework compile
  cost; Arcmutate OSS terms) should be confirmed in a spike before committing.
- **Sketches are not compiled.** The Error Prone and ArchUnit files are shape-only; API names in them
  should be checked against the tools' Javadoc when implemented. The ast-grep rules, the ratchet and
  the counting script were run.
- **Adopting any of §6 is a community decision.** Several items (caps, required trailers, auto-close)
  need a dev@ discussion; this document only establishes that they are technically enforceable and
  who has done it.

## Appendix — files produced

Scratchpad root:
`<scratch>`

| Path (under the root) | Content |
|---|---|
| `scripts/guardrails/count.py` | Regex counter, main vs test, 80 patterns; `--list KEY` prints hits, `--modules k1,k2` prints per-module tops |
| `scripts/guardrails/run-astgrep.sh` | Runs every rule in a directory and prints main/test hit and file counts |
| `findings/guardrails-data/regex-counts.txt` | Raw output of `count.py` |
| `findings/guardrails-data/astgrep-counts.txt` | Raw output of the 12 ast-grep rules |
| `findings/guardrails-data/fqn-inline-hits.txt` | All 1,801 inline-FQN candidate lines |
| `prototypes/guardrails/ast-grep/*.yml` | 12 runnable rules with diagnostic messages |
| `prototypes/guardrails/ratchet/ratchet.py`, `baseline.tsv` | Per-(rule, file) ratchet and the recorded baseline (421 hits, 237 pairs) |
| `prototypes/guardrails/checkstyle/proposed-additions.xml` | The seven tier-A Checkstyle modules |
| `prototypes/guardrails/forbidden-apis/pulsar-main-signatures.txt` | Signature file for A9, A10, B12 |
| `prototypes/guardrails/errorprone/CompletableFutureMethodThrows.sketch.java` | Custom check sketch + list of sibling checks |
| `prototypes/guardrails/archunit/ArchitectureRulesTest.sketch.java` | Three ArchUnit rules incl. `FreezingArchRule` |

Repo files the inventory rests on (all under the worktree root
`<repo>`):
`buildtools/src/main/resources/pulsar/checkstyle.xml`, `…/suppressions.xml`,
`build-logic/conventions/src/main/kotlin/pulsar.code-quality-conventions.gradle.kts`,
`…/pulsar.java-conventions.gradle.kts`, `…/VerifyTestGroups.kt`, `gradle/libs.versions.toml`,
`.asf.yaml`, `.github/workflows/pulsar-ci.yaml`, `.github/workflows/pulsar-ci-flaky.yaml`,
`.github/workflows/ci-semantic-pull-request.yml`, `.github/actions/check-pr-ready-to-test/check-pr-ready-to-test.js`,
`.github/PULL_REQUEST_TEMPLATE.md`, `.github/changes-filter.yaml`, `codecov.yml`,
`buildtools/src/main/java/org/apache/pulsar/tests/{AnnotationListener,RetryAnalyzer,ThreadLeakDetectorListener,ExtendedNettyLeakDetector}.java`,
`pulsar-build/pulsar_ci_tool.sh`, `CODING.md`, `CONTRIBUTING.md`, `ARCHITECTURE.md`, `AGENTS.md`.
