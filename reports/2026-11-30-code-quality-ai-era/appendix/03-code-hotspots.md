# 03 — Code hotspots, implicit state and pattern propagation in Apache Pulsar

Measured on `apache/pulsar` master at `c790fbed64ce` (2026-11-29; labelled "2026-11-30" below). All numbers come from scripts in `scripts/hotspots/` (listed at the end), run against git history without checking anything out.

"main" = `*/src/main/java`. "test" = `*/src/test/java` plus the `tests/`, `testmocks/`, `microbench/`, `buildtools/` modules. `pulsar-io/` is excluded from every time series because its connectors left the repo in March 2026 (PIP-465).

Volume context (first-parent commits on master per month): 43–74 until Feb 2026, 122–143 in Mar–Jun 2026, 78–82 in Jul–Aug, 249 in Sep, 420 in Oct, 429 in Nov 2026. I use three periods:
- **P0** 2024-12-01→2026-03-01 (869 commits, 15 months)
- **P1** 2026-03-01→2026-09-01 (696 commits, 6 months)
- **P2** 2026-09-01→2026-11-30 (1,098 commits, 3 months)

`CODING.md` and `AGENTS.md` were added on 2026-05-27 (`ddd82dbd99d6`).

## 1. Findings that matter most

| # | Finding | Key number | Confidence |
|---|---|---|---|
| F1 | **The big classes only grow, and the last year added more than the previous four together.** 18 top hotspot classes: +13,837 LOC in 2021-11→2025-11, +14,476 LOC in 2025-11→2026-11. Of 93 class-year steps, 6 show a LOC decrease, none in the last year. | `ManagedLedgerImpl` 5,139→7,333 LOC (+43%) in 12 months; fields 90→133 | High (direct counts) |
| F2 | **Bug fixes add state flags.** In 16 hotspot classes, 59 of today's 124 state-like fields (mutable `boolean`, `AtomicBoolean`, non-final `CompletableFuture`) were introduced in the last 12 months, 46 of them in Sep–Nov 2026; 37 of the 59 came in a `[fix]` commit. | `PersistentTopic`: 9 of 16, all from `[fix]`; `ManagedLedgerImpl`: 8 of 12 | High for counts; "introducing commit" = first commit where the name appears in the file |
| F3 | **Flags predict fixes and more flags.** Files (≥300 LOC) with ≥6 state flags on 2025-12-01 received 7.25 `[fix]` commits per kLOC in the following 12 months vs 2.61 for files with none, and gained +1.9 flags each vs +0.08. Size-controlled (1,000–2,500 LOC): 7.8 (3+ flags) vs 2.4 (none). | 2.8× / 3.2× | Medium (correlation; 12 and 7 files in the top buckets; flag-rich classes are also the lifecycle-heavy core) |
| F4 | **The explicit state machine is the outlier.** `ServiceUnitStateChannelImpl` (enum + transition table in `ServiceUnitState`) has 0 state flags, grew 27% in 3 years and got 3.7 `[fix]`/kLOC in 12 months; flag-based peers got 4.4–12.0 (`PersistentDispatcherMultipleConsumers` 12.0, `PersistentTopic` 8.1). An enum alone is not enough: `ManagedLedgerImpl` has a `State` enum and still collected 8 side flags/futures this year. | 3.7 vs 4.4–12.0 per kLOC | Medium (few classes; the extensible load manager also sees less traffic than dispatch) |
| F5 | **Locking and future-polling constructs in main code grew far faster than the code**, mostly in P2. `synchronized (` blocks 238→257→323→622 (density +102% per kLOC); `.isDone()` 129→245 (+47%); `new AtomicBoolean(` 61→141 (+79%); `catch (Throwable` 266→476 (+39%). Per 100 commits, new `synchronized` blocks went 2.2 (P0) → 9.5 (P1) → 27.2 (P2). | 622 vs 257 in nine months | High for counts; about half of the growth is in files that did not exist a year ago (scalable topics, v5 client) |
| F6 | **A pattern is 3–10× more likely to be added to a file that already has it**, holding file size roughly constant. A commit touching a 300–999 LOC main file adds a `synchronized` block in 17.2% of cases if the file already has one, 1.6% otherwise. But the encouraged `@VisibleForTesting` clusters the same way (0.9–4.3×). | 68% of new `synchronized (` introductions went into files that already had one (baseline for touched files: 26%) | Medium-high for the association; it does not separate "copied" from "this file needs it" |
| F7 | **The fastest replication is in tests, and it is of a mostly reasonable idiom.** Test code went from 381,508 to 551,618 code lines in three months (+45%); `.get(n, TimeUnit)` 551→2,774 (5.0×), `doAnswer(` 347→982, `mock(` 2,573→4,403, `@Test(timeOut` 1,139→2,011. | 2,774 vs 551 in 13 weeks | High |
| F8 | **Patterns that `CODING.md` names explicitly are flat or shrinking; the growing ones are those it does not name.** Test `Thread.sleep(` 878→825, Whitebox 94→89, TODO 76→73, SLF4J loggers 621→7→7, `isDebugEnabled()` 1,083→0, inline FQCN peaked at 734 and is 716. | see §5.1 | High |
| F9 | **Call-site guards multiply where the API permits the mistake.** `catch (Throwable` in `ManagedLedgerImpl`: 1 on 2026-09-01, 24 on 2026-11-30, added by 6 PRs (4 `[fix]`, 2 `[improve]`); each wraps one callback or future-completion site. `ServerCnx` `*Async(…, ctx.executor())` hops: 6→30 since March 2026 after one sweep fix. | 1→24 in 11 weeks | High for counts; "API permits the mistake" is my reading |
| F10 | **Exact copy-paste is small and falling; what is copied is idiom, not text.** Type-1 clone share of main code 4.6%→3.7% in 24 months; the Classic dispatcher forks were deleted (2026-09-22). The largest new clone is `ScalableTopicPolicies` (2026-11-09): 426 of its 504 significant lines also occur in `PersistentTopics`. | 3.7% | Medium (10-line exact-match detector; no Type-2/3 clones) |

## 2. What does NOT support the claims

- **Named anti-patterns are not spreading.**
  - Test `Thread.sleep(`: 758 (2024-12) → 878 (2026-03) → 825 now; density −41% per kLOC. It is still added (108 net new occurrences in 65 file-events since June, 58% in new files), but removals outpace additions.
  - `retryStrategically(` 210→177.
  - Whitebox 90→89, `setAccessible(true)` 410→420, `FieldUtils` 286→315 (densities −40% to −46%).
  - `@Test(enabled = false)` 100→116 (112→116 since June), flaky/quarantine groups 32→25, `invocationCount` 20, `retryAnalyzer` 6.
- **TODO/FIXME/"workaround" comments are flat or falling in main.** TODO/FIXME/HACK/XXX 77→73; "workaround" comments 10→5. 71 of the 73 lack the issue link `CODING.md` requires, so old ones were not cleaned up; they are just not being added.
- **A completed migration stays completed without a lint.** SLF4J logger declarations in main: 621 (2026-03) → 7 (2026-09) → 7 (2026-11-30) across 1,098 commits. `isDebugEnabled()/isTraceEnabled()` guards: 1,083 → 0 → 0. No checkstyle rule bans the SLF4J import.
- **Kill-switch config flags from fix PRs are rare.** `ServiceConfiguration` gained 66 fields in 12 months (18 boolean), but only 3 booleans came from `[fix]` commits. Per commit, config growth slowed (66 fields / 1,938 commits vs 32 / 725).
- **Fix concentration is not increasing.** The top-10 main files took 18.7% of all `[fix]` file-touches in the last 12 months vs 22.8% the year before (top-30: 32.9% vs 38.7%). `PersistentTopic`'s share of `[fix]` commits fell from 5.9% to 4.2%. Fixes spread over 593 main files (321 the year before). In absolute terms the hotspots still got 2–4× more fix commits.
- **Thread-hop and timer "fixes" did not explode.** `.execute(() ->` density 0.62→0.58 per kLOC; `.schedule(` 0.26→0.28; `*Async(` 0.26→0.37 (one sweep in `ServerCnx`).
- **Exact duplication is down** (F10), and the one explicit fork pair (`*Classic` dispatchers) was removed rather than maintained forever.
- **Cleanup does happen.**
  - `.getCause()` in main 504→414 in P2 while `unwrapCompletionException(` rose 213→312.
  - `@VisibleForTesting` 393→661 while reflection stayed flat.
  - 234 test classes now extend `SharedPulsarBaseTest` (0 before April 2026).
- **More invariants are written down than before.** Comment lines of the form "Guarded by …", "Confined to …", "only written with/under …", "with the … lock held": 23 (2024-12) → 28 → 38 (2026-09) → 140. They are prose; there is no `@GuardedBy` in main sources.
- **AI attribution cannot be tested from the repo.** Only 75 of 1,167 Java-touching commits since June carry any AI marker in the commit message or PR body (6%). Among commits that introduced the tracked patterns the share is 5–23% (highest: `new AtomicBoolean(` 10 of 43, `catch (Throwable` 17 of 76), on small numbers and with voluntary disclosure.
- **The unit-level share of tests went up, not down.** 53% of `@Test` methods are in classes without a broker/BookKeeper base class (45% two years ago).

## 3. Item 1 — Hotspots

Windows: last 12 months 2025-11-30→2026-11-30 (1,938 commits, 1,152 `[fix]` = 59%) and the prior 12 months (725 commits, 427 `[fix]` = 59%).

Commits touching ≥100 Java files are excluded from per-file counts. There were 15 in the last window (slog and jakarta migrations, `-Xlint` clean-ups, connector removal, V1 API removal, PIP-478) and 1 in the prior window.

Rank = `[fix]` commits (last 12 months) × LOC. Complexity proxies are regex counts on comment- and string-stripped source; branch tokens = `if|for|while|case|catch|&&|\|\||?`.

| # | class | LOC | commits 12mo | [fix] 12mo | churn 12mo | commits prior 12mo | [fix] prior | churn prior | branch tokens | max nesting | methods | fields | non-final | volatile | bool/AtomicBoolean flags | FieldUpdaters | lock fields | `synchronized` |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | ManagedLedgerImpl | 7333 | 69 | 43 | 4684 | 32 | 15 | 878 | 850 | 10 | 330 | 133 | 53 | 25 | 9 | 6 | 2 | 59 |
| 2 | PersistentTopic | 5892 | 74 | 48 | 1968 | 43 | 25 | 750 | 630 | 12 | 227 | 76 | 40 | 17 | 13 | 2 | 0 | 26 |
| 3 | BrokerService | 5461 | 73 | 35 | 2527 | 38 | 21 | 965 | 528 | 12 | 220 | 102 | 22 | 8 | 3 | 0 | 4 | 5 |
| 4 | ServerCnx | 5557 | 56 | 34 | 2713 | 21 | 10 | 481 | 587 | 10 | 173 | 76 | 33 | 3 | 9 | 0 | 0 | 0 |
| 5 | ManagedCursorImpl | 5347 | 62 | 34 | 3437 | 21 | 15 | 1082 | 527 | 10 | 228 | 94 | 39 | 24 | 10 | 10 | 1 | 33 |
| 6 | PersistentTopicsBase | 6126 | 32 | 23 | 1315 | 27 | 17 | 1195 | 628 | 11 | 194 | 4 | 0 | 0 | 0 | 0 | 0 | 0 |
| 7 | ConsumerImpl | 3888 | 35 | 30 | 1411 | 23 | 13 | 698 | 480 | 9 | 157 | 81 | 24 | 15 | 4 | 2 | 1 | 22 |
| 8 | ProducerImpl | 3378 | 29 | 23 | 1019 | 19 | 14 | 541 | 398 | 8 | 144 | 102 | 60 | 10 | 6 | 4 | 1 | 26 |
| 9 | NamespacesBase | 3627 | 24 | 16 | 1802 | 10 | 7 | 339 | 301 | 9 | 152 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| 10 | ServiceConfiguration | 4979 | 64 | 11 | 1147 | 28 | 10 | 359 | 23 | 4 | 27 | 645 | 616 | 7 | 149 | 0 | 0 | 0 |
| 11 | PersistentDispatcherMultipleConsumers | 1999 | 32 | 24 | 888 | 8 | 6 | 133 | 229 | 6 | 107 | 43 | 24 | 13 | 9 | 4 | 0 | 33 |
| 12 | MultiTopicsConsumerImpl | 1947 | 25 | 20 | 804 | 7 | 5 | 38 | 199 | 6 | 89 | 23 | 7 | 3 | 1 | 0 | 0 | 10 |
| 13 | ScalableTopicController | 2974 | 33 | 13 | 4034 | 0 | 0 | 0 | 304 | 7 | 135 | 47 | 25 | 14 | 4 | 0 | 0 | 29 |
| 14 | Namespaces | 3883 | 15 | 9 | 2172 | 3 | 0 | 14 | 39 | 8 | 311 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 15 | PulsarService | 2746 | 32 | 12 | 550 | 10 | 6 | 422 | 271 | 8 | 116 | 101 | 69 | 4 | 2 | 0 | 1 | 17 |
| 16 | PersistentSubscription | 1973 | 27 | 16 | 697 | 11 | 3 | 255 | 197 | 9 | 94 | 33 | 15 | 13 | 2 | 1 | 0 | 16 |
| 17 | PulsarClientImpl | 2194 | 30 | 14 | 773 | 13 | 7 | 180 | 221 | 7 | 107 | 48 | 11 | 7 | 5 | 0 | 0 | 3 |
| 18 | NamespaceService | 2074 | 18 | 14 | 768 | 7 | 4 | 116 | 184 | 8 | 103 | 33 | 2 | 1 | 0 | 0 | 0 | 1 |
| 19 | Commands | 2704 | 25 | 10 | 635 | 7 | 3 | 272 | 184 | 5 | 195 | 16 | 0 | 0 | 0 | 0 | 0 | 0 |
| 20 | ClientCnx | 2232 | 23 | 12 | 716 | 14 | 12 | 158 | 250 | 7 | 117 | 57 | 24 | 1 | 8 | 1 | 2 | 1 |
| 21 | ManagedLedgerFactoryImpl | 2058 | 21 | 13 | 2005 | 8 | 3 | 196 | 165 | 11 | 89 | 38 | 8 | 5 | 5 | 0 | 0 | 6 |
| 22 | ScalableTopics | 1551 | 30 | 14 | 2113 | 0 | 0 | 0 | 69 | 6 | 59 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 23 | ScalableTopicProducer | 1956 | 21 | 11 | 3282 | 0 | 0 | 0 | 231 | 10 | 62 | 83 | 18 | 5 | 9 | 0 | 0 | 22 |
| 24 | Consumer | 1654 | 21 | 12 | 1191 | 7 | 2 | 36 | 160 | 7 | 98 | 62 | 21 | 14 | 2 | 4 | 0 | 6 |
| 25 | ServiceUnitStateChannelImpl | 2183 | 11 | 8 | 225 | 5 | 5 | 195 | 261 | 7 | 91 | 47 | 24 | 4 | 0 | 0 | 0 | 7 |
| 26 | PersistentTopics | 5661 | 7 | 3 | 3496 | 9 | 2 | 184 | 128 | 6 | 98 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 27 | BucketDelayedDeliveryTracker | 1126 | 19 | 15 | 921 | 2 | 2 | 98 | 106 | 9 | 42 | 24 | 2 | 1 | 0 | 0 | 0 | 27 |
| 28 | SystemTopicBasedTopicPoliciesService | 1731 | 12 | 9 | 1416 | 12 | 7 | 704 | 160 | 8 | 71 | 20 | 1 | 0 | 2 | 0 | 0 | 4 |
| 29 | TopicsImpl | 3010 | 8 | 5 | 179 | 1 | 0 | 26 | 110 | 6 | 337 | 35 | 0 | 0 | 0 | 0 | 0 | 0 |
| 30 | PersistentReplicator | 1546 | 16 | 9 | 1324 | 8 | 4 | 423 | 209 | 6 | 95 | 58 | 34 | 18 | 8 | 0 | 0 | 30 |

The full ranking (2,824 main files) is in `findings/hs-hotspots.tsv`. 593 main files had at least one `[fix]` commit; the 30 files with the most fix commits hold 16.3% of main LOC and 32.9% of fix touches.

Five rows are REST/CLI surface rather than state (`PersistentTopicsBase`, `NamespacesBase`, `Namespaces`, `PersistentTopics`, `TopicsImpl`: no mutable fields), and `ServiceConfiguration` is a field list.

Most-changed test files in the same window (LOC / commits / `[fix]` commits):
- `ManagedLedgerTest` 9,684 / 50 / 35
- `ManagedCursorTest` 9,569 / 47 / 22
- `ServerCnxTest` 6,116 / 30 / 24
- `ScalableTopicControllerTest` 2,401 / 24 / 10
- `BrokerServiceTest` 3,162 / 22 / 13
- `PersistentTopicTest` 2,850 / 22 / 12
- `ConsumerImplTest` 1,840 / 22 / 16

### Five-year evolution (30 Nov snapshots)

| class | LOC 2021 | 2022 | 2023 | 2024 | 2025 | 2026 | LOC added 2021-25 (4 y) | LOC added 2025-26 (1 y) | fields 2021 / 2025 / 2026 | non-final fields 2021 / 2025 / 2026 | mutable booleans 2021 / 2025 / 2026 | `synchronized` 2021 / 2025 / 2026 | any year-over-year LOC decrease? |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---|---|---|
| ManagedLedgerImpl | 4015 | 4377 | 4539 | 4623 | 5139 | 7333 | +1124 | +2194 | 75 / 90 / 133 | 34 / 45 / 53 | 0 / 1 / 8 | 28 / 33 / 59 | no |
| PersistentTopic | 3285 | 3411 | 3851 | 4428 | 4920 | 5892 | +1635 | +972 | 39 / 61 / 76 | 20 / 32 / 40 | 3 / 4 / 9 | 16 / 19 / 26 | no |
| BrokerService | 2793 | 3402 | 3696 | 3754 | 3957 | 5461 | +1164 | +1504 | 65 / 84 / 102 | 15 / 16 / 22 | 1 / 1 / 2 | 7 / 5 / 5 | no |
| ServerCnx | 2782 | 3162 | 3601 | 3773 | 3872 | 5557 | +1090 | +1685 | 44 / 59 / 76 | 23 / 27 / 33 | 8 / 6 / 8 | 0 / 0 / 0 | no |
| ManagedCursorImpl | 3076 | 3449 | 3616 | 3834 | 4116 | 5347 | +1040 | +1231 | 57 / 70 / 94 | 23 / 35 / 39 | 3 / 7 / 8 | 10 / 14 / 33 | no |
| PersistentTopicsBase | 4517 | 5554 | 5526 | 5457 | 5468 | 6126 | +951 | +658 | 4 / 4 / 4 | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 | 2023, 2024 |
| ConsumerImpl | 2509 | 2793 | 2962 | 3112 | 3348 | 3888 | +839 | +540 | 59 / 75 / 81 | 19 / 23 / 24 | 3 / 3 / 3 | 4 / 7 / 22 | no |
| ProducerImpl | 1984 | 2372 | 2408 | 2509 | 2778 | 3378 | +794 | +600 | 61 / 90 / 102 | 38 / 52 / 60 | 2 / 2 / 6 | 17 / 23 / 26 | no |
| ServiceConfiguration | 2479 | 3242 | 3521 | 3893 | 4164 | 4979 | +1685 | +815 | 392 / 583 / 645 | 370 / 558 / 616 | 89 / 135 / 149 | 0 / 0 / 0 | no |
| PersistentDispatcherMultipleConsumers | 925 | 1156 | 1196 | 1524 | 1503 | 1999 | +578 | +496 | 22 / 34 / 43 | 12 / 19 / 24 | 3 / 5 / 7 | 16 / 25 / 33 | 2025 |
| MultiTopicsConsumerImpl | 1417 | 1503 | 1543 | 1658 | 1684 | 1947 | +267 | +263 | 19 / 18 / 23 | 8 / 7 / 7 | 1 / 2 / 1 | 7 / 7 / 10 | no |
| PersistentSubscription | 1237 | 1334 | 1387 | 1560 | 1639 | 1973 | +402 | +334 | 29 / 28 / 33 | 10 / 11 / 15 | 0 / 1 / 2 | 13 / 12 / 16 | no |
| PulsarService | 1687 | 1849 | 1870 | 2167 | 2255 | 2746 | +568 | +491 | 67 / 92 / 101 | 51 / 63 / 69 | 1 / 1 / 2 | 7 / 15 / 17 | no |
| ClientCnx | 1220 | 1346 | 1407 | 1457 | 1509 | 2232 | +289 | +723 | 32 / 41 / 57 | 11 / 15 / 24 | 1 / 3 / 8 | 0 / 0 / 1 | no |
| Consumer | 857 | 1112 | 1157 | 1264 | 1284 | 1654 | +427 | +370 | 38 / 54 / 62 | 11 / 18 / 21 | 2 / 2 / 2 | 0 / 0 / 6 | no |
| PersistentReplicator | 767 | 695 | 714 | 750 | 987 | 1546 | +220 | +559 | 25 / 33 / 58 | 8 / 16 / 34 | 0 / 1 / 8 | 1 / 12 / 30 | 2022 |
| AbstractTopic | 998 | 1338 | 1422 | 1407 | 1386 | 1662 | +388 | +276 | 30 / 44 / 50 | 19 / 25 / 27 | 8 / 7 / 7 | 0 / 0 / 0 | 2024, 2025 |
| PulsarClientImpl | 1053 | 1197 | 1233 | 1359 | 1429 | 2194 | +376 | +765 | 21 / 36 / 48 | 3 / 4 / 11 | 1 / 1 / 5 | 1 / 1 / 3 | no |
| ServiceUnitStateChannelImpl | - | - | 1720 | 1951 | 2022 | 2183 | +302 | +161 | 50 / 44 / 47 | 25 / 23 / 24 | 0 / 0 / 0 | 3 / 3 / 7 | no |

Sum over the 18 classes that existed in 2021: +13837 LOC in the four years 2021-11 -> 2025-11, +14476 LOC in the single year 2025-11 -> 2026-11.

Only 6 of the 93 class-year steps are a decrease, the largest being `PersistentReplicator` −72 (2022) and `PersistentTopicsBase` −69 (2024). Per-metric tables (methods, volatile, branch tokens) are in `findings/hs-evolution.md`.

Where the last year's growth went (2025-12-01 → 2026-11-30):

| set | metric | 2025-12-01 | 2026-11-30 | net | in files new since 2025-12-01 | net change inside pre-existing files | removed with deleted files | share of gross growth in new files |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| main | code_lines | 293439 | 362276 | +68837 | +45796 | +33021 | -9980 | 58% |
| main | sync_block | 255 | 622 | +367 | +182 | +192 | -7 | 49% |
| main | is_done | 142 | 245 | +103 | +52 | +54 | -3 | 49% |
| main | volatile_kw | 475 | 708 | +233 | +124 | +127 | -18 | 49% |
| main | atomic_boolean | 64 | 141 | +77 | +43 | +36 | -2 | 54% |
| main | catch_throwable | 287 | 476 | +189 | +62 | +131 | -4 | 32% |
| main | branches | 26571 | 34226 | +7655 | +5089 | +3437 | -871 | 60% |
| main | get_timeout | 122 | 119 | -3 | +1 | -3 | -1 | 100% |
| main | thread_sleep | 40 | 39 | -1 | +5 | -4 | -2 | 100% |
| main | files | 2429 | 2794 | +365 | +442 | | -77 | |
| test | code_lines | 335831 | 551618 | +215787 | +159862 | +68524 | -12599 | 70% |
| test | sync_block | 27 | 167 | +140 | +109 | +32 | -1 | 77% |
| test | is_done | 175 | 426 | +251 | +107 | +144 | +0 | 43% |
| test | volatile_kw | 44 | 181 | +137 | +118 | +20 | -1 | 86% |
| test | atomic_boolean | 159 | 425 | +266 | +126 | +142 | -2 | 47% |
| test | catch_throwable | 78 | 130 | +52 | +33 | +22 | -3 | 60% |
| test | branches | 13855 | 23791 | +9936 | +8151 | +2347 | -562 | 78% |
| test | get_timeout | 375 | 2774 | +2399 | +1443 | +958 | -2 | 60% |
| test | test_timeout | 1075 | 2011 | +936 | +519 | +439 | -22 | 54% |
| test | thread_sleep | 874 | 825 | -49 | +106 | -116 | -39 | 100% |
| test | do_answer | 282 | 982 | +700 | +333 | +385 | -18 | 46% |
| test | test_annot | 8405 | 14622 | +6217 | +4444 | +1971 | -198 | 69% |
| test | files | 1621 | 2471 | +850 | +928 | | -78 | |

58% of new main code lines are in files that did not exist a year ago. Pre-existing files still gained 33,021 code lines net, about half of the new `synchronized`, `volatile` and `.isDone()` occurrences, and 68% of the new `catch (Throwable`.

## 4. Item 2 — Implicit state

### 4.1 How state is represented in the hotspot classes

Counts from `scripts/hotspots/statefields.py`; full field lists with line numbers are in `findings/hs-statefields.txt`. "Monitors" = lock-typed fields + distinct `synchronized (x)` targets + `this` if used.

| class | explicit state type | mutable booleans | AtomicBoolean | futures used as state | FieldUpdaters | monitors/locks | note |
|---|---|---:|---:|---:|---:|---:|---|
| ManagedLedgerImpl | `State` enum (20 `STATE_UPDATER` calls; 12 plain `state = State.X` assignments) | 8 | 1 | 3 | 6 | 5 | termination tracked by enum + 2 booleans + 2 futures |
| PersistentTopic | none | 9 | 4 | 3 | 2 | 6 | lifecycle in ≥8 fields, see below |
| ManagedCursorImpl | `State` enum + `LedgerSwitchPhase` | 8 | 2 | 1 | 10 | 11 | |
| ServerCnx | `State`, `AuthenticationState` ×2 | 8 | 1 | 1 | 0 | 0 | event-loop confined, no locks |
| PersistentDispatcherMultipleConsumers | none | 7 | 2 | 4 | 4 | 2 | read loop in 8 flags |
| PersistentReplicator | `State` enum in `AbstractReplicator` | 8 | 0 | 0 | 0 | 5 | 5 read-loop flags added by one PR |
| ProducerImpl | `HandlerState` | 6 | 0 | 2 | 4 | 3 | |
| ConsumerImpl | `HandlerState`, `SeekStatus`, `ReceiverQueuePermitPhase` | 3 | 1 | 3 | 2 | 8 | |
| PersistentSubscription | none (`isFenced` int via updater) | 2 | 0 | 5 | 1 | 2 | fence/reset/clear as nullable futures |
| ClientCnx | `State`, `ClientCnxIdleState` | 8 | 0 | 0 | 1 | 3 | 7 of the 8 are `supports*` capability bits, not lifecycle |
| AbstractTopic | none | 7 | 0 | 1 | 4 | 1 | `isFenced`, `transferring` |
| PulsarClientImpl | `AtomicReference<State>` | 5 | 0 | 0 | 0 | 3 | |
| PulsarService | `State` enum | 2 | 0 | 3 | 0 | 3 | |
| BrokerService | none | 2 | 1 | 0 | 0 | 7 | |
| ScalableTopicProducer (new, 2026) | none | 6 | 3 | 3 | 0 | 6 | new code written in the same flag style |
| ScalableTopicController (new, 2026) | 3 enum-typed fields | 3 | 1 | 2 | 0 | 2 | |
| **ServiceUnitStateChannelImpl** | `ChannelState` enum + `ServiceUnitState` transition table | **0** | **0** | **0** | 0 | 2 | |
| **HandlerState** (client base) | `State` enum + CAS helpers | 0 | 0 | 0 | 1 | 0 | 112 LOC |

### 4.2 One logical state machine spread over ≥4 independent fields

- **Topic lifecycle (`PersistentTopic` + `AbstractTopic`).**
  - `isFenced` (`AbstractTopic.java:137`), `transferring` (`AbstractTopic.java:206`)
  - `isClosingOrDeleting` (`PersistentTopic.java:306`), `closeFutures` (`:327`)
  - `managedLedgerDeleted` (`:330`), `deletionFuture` (`:332`)
  - three per-step booleans `…ClosedOnDelete` / `…UnregisteredOnDelete` (`:334-336`)
  - `clusterRemovalDeletionInProgress` (`:388`)

  There is no enum; `transferring` alone is referenced 36 times in the file. Five of these fields arrived in one fix, `a366986e107b` (2026-11-04, #27137).
  ```java
  // PersistentTopic.java:330-336
  private volatile boolean managedLedgerDeleted;
  // Guarded by lock.writeLock(). Each attempt includes partitioned-topic deletion-marker cleanup.
  private CompletableFuture<Void> deletionFuture;
  // Accessed only by serialized deletion attempts; successful steps must not require idempotent cleanup.
  private boolean dispatchRateLimiterClosedOnDelete;
  private boolean subscribeRateLimiterClosedOnDelete;
  private boolean topicPolicyListenerUnregisteredOnDelete;
  ```
- **Shared dispatcher read loop (`PersistentDispatcherMultipleConsumers.java`).** `havePendingRead` (`:121`), `havePendingReplayRead` (`:122`), `shouldRewindBeforeReadingOrReplaying` (`:124`), `sendInProgress` (`:126`), `isRescheduleReadInProgress` (`:158`), `readMoreEntriesAsyncRequested` (`:159`), `skipNextBackoff` (`:167`), `readPausedByDelayTracker` (`:115`). The delayed-tracker lifecycle adds three nullable futures and a flag (`:104-112`). Introduced 2017, 2017, 2017, 2022, 2022, 2024, 2024, 2026: one flag per feature or fix.
- **Replicator read loop (`PersistentReplicator.java:146-150`).** `processingReads`, `readRequested`, `cancelReadRequested`, `rewindRequested`, `readRetryScheduled`, all from `8b74450d8beb` (2026-09-18, #26620), on top of the inherited `State` enum. The class went from 1 mutable boolean and 12 `synchronized` (2025) to 8 and 30.
- **Managed-ledger termination (`ManagedLedgerImpl.java:318-325`).** `State.Terminated` + `terminationFuture` + `terminationLedgerCloseFailed` + `terminationPositionReady`. The comment at `:319` documents a nullable future as state: "A null future with State.Terminated means the terminated position was recovered from metadata."
- **Subscription fencing/reset (`PersistentSubscription.java:115-152`).** `IS_FENCED_UPDATER`/`isFenced`, `fenceFuture`, `inProgressResetCursorFuture`, `inProgressBacklogClearFuture`, `lastCursorResetFuture`, `nonDurableCursorCleanupStarted`, `txnAckRecordsDeleteGate`. Four of the seven date from Oct–Nov 2026 fixes.
- **Cursor (`ManagedCursorImpl`).** `State` enum (`:417`) + `LedgerSwitchPhase` (`:361`) + `ledgerSwitchFuture` (`:354`) + `isCursorLedgerReadOnly`, `ledgerForceRecovery`, `isDirty`, `isActive`, `alwaysInactive`, `registeredToWaitingCursors`, `idlePersisted`.

### 4.3 When were the flags added?

| class | state-like fields (flags + futures) | introduced before 2025-12 | introduced 2025-12..2026-08 | introduced 2026-09..2026-11 | of the last-12-month ones: added by a [fix] commit |
|---|---:|---:|---:|---:|---:|
| ManagedLedgerImpl | 12 | 4 | 0 | 8 | 6 of 8 |
| PersistentTopic | 16 | 7 | 2 | 7 | 9 of 9 |
| BrokerService | 3 | 2 | 0 | 1 | 1 of 1 |
| ServerCnx | 10 | 7 | 0 | 3 | 1 of 3 |
| ManagedCursorImpl | 11 | 7 | 2 | 2 | 2 of 4 |
| ConsumerImpl | 7 | 7 | 0 | 0 | 0 of 0 |
| ProducerImpl | 8 | 4 | 0 | 4 | 4 of 4 |
| PersistentDispatcherMultipleConsumers | 13 | 8 | 0 | 5 | 5 of 5 |
| MultiTopicsConsumerImpl | 3 | 2 | 0 | 1 | 1 of 1 |
| PersistentSubscription | 7 | 3 | 0 | 4 | 4 of 4 |
| ClientCnx | 8 | 3 | 4 | 1 | 2 of 5 |
| PersistentReplicator | 8 | 1 | 0 | 7 | 0 of 7 |
| AbstractTopic | 8 | 7 | 1 | 0 | 0 of 1 |
| PulsarClientImpl | 5 | 1 | 4 | 0 | 1 of 4 |
| PulsarService | 5 | 2 | 0 | 3 | 1 of 3 |
| ServiceUnitStateChannelImpl | 0 | 0 | 0 | 0 | 0 of 0 |
| **total** | 124 | 65 | 13 | 46 | 37 of 59 |

Per-field list with commits: `findings/hs-flagintro.txt`. `PersistentReplicator`'s seven come from an `[improve]` and a `[feat]`, so "fix adds flag" is not the only route.

### 4.4 Flags versus fix density

State flags counted today, fixes in the last 12 months. Fixes also add flags, so read this with the next table:

| state flags in file (mutable boolean + AtomicBoolean + non-final CompletableFuture fields) | files (>=300 LOC, excl. *Configuration/*Config*) | total LOC | [fix] commit touches, last 12 mo | fix touches per kLOC | files with >=1 fix | median LOC |
|---|---:|---:|---:|---:|---:|---:|
| 0 | 237 | 165364 | 435 | 2.63 | 64% | 464 |
| 1-2 | 110 | 74112 | 298 | 4.02 | 72% | 525 |
| 3-5 | 35 | 36404 | 179 | 4.92 | 83% | 778 |
| 6+ | 24 | 53880 | 320 | 5.94 | 71% | 1604 |

Same, restricted to files of 1000-2500 LOC (size held roughly constant):

| flags | files | fix touches per kLOC | mean fix commits per file |
|---|---:|---:|---:|
| 0 | 20 | 2.87 | 4.2 |
| 1-2 | 15 | 4.95 | 6.7 |
| 3-5 | 9 | 5.75 | 8.7 |
| 6+ | 9 | 6.16 | 10.2 |

| class | LOC | state representation | flags | [fix] commits last 12 mo | per kLOC | [fix] commits prior 12 mo | per kLOC (today LOC) |
|---|---:|---|---:|---:|---:|---:|---:|
| ServiceUnitStateChannelImpl | 2183 | enum + transition table | 0 | 8 | 3.7 | 5 | 2.3 |
| ServiceUnitStateTableViewSyncer | 409 | enum | 1 | 1 | 2.4 | 1 | 2.4 |
| ExtensibleLoadManagerImpl | 1293 | role enum + futures | 2 | 5 | 3.9 | 0 | 0.0 |
| ModularLoadManagerImpl | 1535 | implicit | 0 | 9 | 5.9 | 1 | 0.7 |
| HandlerState | 112 | enum + CAS | 0 | 0 | 0.0 | 1 | 8.9 |
| ConnectionHandler | 335 | HandlerState + epoch | 2 | 3 | 9.0 | 2 | 6.0 |
| AbstractReplicator | 600 | enum + CAS | 0 | 4 | 6.7 | 3 | 5.0 |
| PersistentReplicator | 1546 | enum (parent) + 8 flags | 8 | 9 | 5.8 | 4 | 2.6 |
| TransactionImpl | 344 | enum | 3 | 1 | 2.9 | 0 | 0.0 |
| TransactionMetaStoreHandler | 938 | HandlerState | 2 | 7 | 7.5 | 1 | 1.1 |
| PersistentTopic | 5892 | flags | 16 | 48 | 8.1 | 25 | 4.2 |
| PersistentDispatcherMultipleConsumers | 1999 | flags | 13 | 24 | 12.0 | 6 | 3.0 |
| PersistentSubscription | 1973 | flags + futures | 7 | 16 | 8.1 | 3 | 1.5 |
| ManagedLedgerImpl | 7333 | enum + flags | 12 | 43 | 5.9 | 15 | 2.0 |
| ManagedCursorImpl | 5347 | enum + flags | 11 | 34 | 6.4 | 15 | 2.8 |
| ConsumerImpl | 3888 | HandlerState + flags | 7 | 30 | 7.7 | 13 | 3.3 |
| ProducerImpl | 3378 | HandlerState + flags | 8 | 23 | 6.8 | 14 | 4.1 |
| ServerCnx | 5557 | enum + flags | 10 | 34 | 6.1 | 10 | 1.8 |
| ClientCnx | 2232 | enum + flags | 8 | 12 | 5.4 | 12 | 5.4 |
| PulsarService | 2746 | enum + futures | 5 | 12 | 4.4 | 6 | 2.2 |

Same question with flags measured **before** the window (2025-12-01 snapshot) and `[fix]` commits counted after it:

| flags at 2025-12-01 | files (>=300 LOC then) | LOC then | [fix] commits in following 12 mo | per kLOC | mean flags gained by 2026-11-30 |
|---|---:|---:|---:|---:|---:|
| 0 | 200 | 139352 | 364 | 2.61 | +0.08 |
| 1-2 | 87 | 67339 | 314 | 4.66 | +0.49 |
| 3-5 | 18 | 20547 | 135 | 6.57 | +1.39 |
| 6+ | 12 | 24694 | 179 | 7.25 | +1.91 |

Size-controlled (1000-2500 LOC at 2025-12-01):

| flags at 2025-12-01 | files | per kLOC | mean fix commits per file |
|---|---:|---:|---:|
| 0 | 16 | 2.42 | 3.8 |
| 1-2 | 16 | 5.07 | 7.0 |
| 3+ | 7 | 7.77 | 11.6 |

The good pattern exists in two places.

`ServiceUnitState.java:51-61` declares the legal transitions as data, `isValidTransition` (`:77`) checks them, and `ServiceUnitStateDataConflictResolver.java:97` rejects anything else:
```java
// ServiceUnitState.java:51-57
private static final Map<ServiceUnitState, Set<ServiceUnitState>> validTransitionsOverSystemTopic = Map.of(
        Init, Set.of(Free, Owned, Assigning, Releasing, Splitting, Deleted),
        Free, Set.of(Assigning, Init),
        Owned, Set.of(Splitting, Releasing),
        Assigning, Set.of(Owned), ...
```

`HandlerState` gives every client producer and consumer a CAS-guarded enum. Yet `ConsumerImpl` and `ProducerImpl` still carry 4 and 6 extra flags and sit at 7.7 and 6.8 `[fix]`/kLOC. The enum covers connection state only; seek, pause, DLQ producers, schema registration and send failure were added beside it.

## 5. Item 3 — Pattern propagation

### 5.1 Time series

24 monthly snapshots; full data in `findings/hs-series-main.tsv` and `findings/hs-series-test.tsv`.

- "per kLOC" = occurrences per 1,000 code lines of that source set.
- "Density trend" compares 2024-12 with 2026-11-30 (±15% = flat).
- "Net per 100 commits" = net change in the period ÷ commits in the period × 100.

**Main sources**

| pattern | 2024-12 | 2026-03 | 2026-09 | 2026-11-30 | 24-mo change | per kLOC 2024-12 | per kLOC 2026-03 | per kLOC 2026-11 | density trend | net per 100 commits P0 | P1 | P2 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|
| code lines (non-blank, non-comment) | 280446 | 299177 | 329182 | 362276 | +29% | 1000.00 | 1000.00 | 1000.00 | flat (+0%) | +2155.5 | +4311.1 | +3014.0 |
| branch tokens (complexity proxy) | 24828 | 27110 | 28935 | 34226 | +38% | 88.53 | 90.62 | 94.47 | flat (+7%) | +262.6 | +262.2 | +481.9 |
| `synchronized (` blocks | 238 | 257 | 323 | 622 | +161% | 0.85 | 0.86 | 1.72 | GROWING (+102%) | +2.2 | +9.5 | +27.2 |
| `synchronized` keyword (blocks + methods) | 660 | 731 | 859 | 1238 | +88% | 2.35 | 2.44 | 3.42 | GROWING (+45%) | +8.2 | +18.4 | +34.5 |
| `volatile` | 442 | 485 | 595 | 708 | +60% | 1.58 | 1.62 | 1.95 | GROWING (+24%) | +4.9 | +15.8 | +10.3 |
| `new AtomicBoolean(` | 61 | 63 | 92 | 141 | +131% | 0.22 | 0.21 | 0.39 | GROWING (+79%) | +0.2 | +4.2 | +4.5 |
| `Atomic*FieldUpdater.newUpdater` | 106 | 105 | 105 | 101 | -5% | 0.38 | 0.35 | 0.28 | shrinking (-26%) | -0.1 | +0.0 | -0.4 |
| `.isDone()` | 129 | 140 | 169 | 245 | +90% | 0.46 | 0.47 | 0.68 | GROWING (+47%) | +1.3 | +4.2 | +6.9 |
| `.isCompletedExceptionally()` | 60 | 71 | 78 | 112 | +87% | 0.21 | 0.24 | 0.31 | GROWING (+45%) | +1.3 | +1.0 | +3.1 |
| `.getNow(` | 38 | 37 | 39 | 50 | +32% | 0.14 | 0.12 | 0.14 | flat (+2%) | -0.1 | +0.3 | +1.0 |
| `.join()` | 102 | 109 | 128 | 152 | +49% | 0.36 | 0.36 | 0.42 | GROWING (+15%) | +0.8 | +2.7 | +2.2 |
| `.get(n, TimeUnit)` | 120 | 122 | 116 | 119 | -1% | 0.43 | 0.41 | 0.33 | shrinking (-23%) | +0.2 | -0.9 | +0.3 |
| `Thread.sleep(` | 41 | 40 | 42 | 39 | -5% | 0.15 | 0.13 | 0.11 | shrinking (-26%) | -0.1 | +0.3 | -0.3 |
| `*Async(` stage (thread hop) | 74 | 83 | 114 | 133 | +80% | 0.26 | 0.28 | 0.37 | GROWING (+39%) | +1.0 | +4.5 | +1.7 |
| `.execute(() ->` / `.execute(x::y)` | 174 | 177 | 202 | 211 | +21% | 0.62 | 0.59 | 0.58 | flat (-6%) | +0.3 | +3.6 | +0.8 |
| `.schedule(` (one-shot timer) | 74 | 84 | 97 | 103 | +39% | 0.26 | 0.28 | 0.28 | flat (+8%) | +1.2 | +1.9 | +0.5 |
| `delayedExecutor(` | 1 | 2 | 4 | 7 | +600% | 0.00 | 0.01 | 0.02 | GROWING (+442%) | +0.1 | +0.3 | +0.3 |
| `new CompletableFuture<` | 522 | 553 | 600 | 645 | +24% | 1.86 | 1.85 | 1.78 | flat (-4%) | +3.6 | +6.8 | +4.1 |
| `catch (Throwable` | 266 | 287 | 354 | 476 | +79% | 0.95 | 0.96 | 1.31 | GROWING (+39%) | +2.4 | +9.6 | +11.1 |
| `catch (Exception` | 913 | 977 | 994 | 1034 | +13% | 3.26 | 3.27 | 2.85 | flat (-12%) | +7.4 | +2.4 | +3.6 |
| empty catch block | 56 | 56 | 51 | 61 | +9% | 0.20 | 0.19 | 0.17 | shrinking (-16%) | +0.0 | -0.7 | +0.9 |
| catch variable named ignore*/expected* | 24 | 24 | 22 | 32 | +33% | 0.09 | 0.08 | 0.09 | flat (+3%) | +0.0 | -0.3 | +0.9 |
| TODO/FIXME/HACK/XXX comments | 77 | 76 | 76 | 73 | -5% | 0.27 | 0.25 | 0.20 | shrinking (-27%) | -0.1 | +0.0 | -0.3 |
| ... of which TODO/FIXME without an issue link | 73 | 74 | 74 | 71 | -3% | 0.26 | 0.25 | 0.20 | shrinking (-25%) | +0.1 | +0.0 | -0.3 |
| comments saying "workaround" | 10 | 10 | 7 | 5 | -50% | 0.04 | 0.03 | 0.01 | shrinking (-61%) | +0.0 | -0.4 | -0.2 |
| `@SuppressWarnings` | 198 | 205 | 576 | 600 | +203% | 0.71 | 0.69 | 1.66 | GROWING (+135%) | +0.8 | +53.3 | +2.2 |
| inline fully-qualified class names | 328 | 354 | 734 | 716 | +118% | 1.17 | 1.18 | 1.98 | GROWING (+69%) | +3.0 | +54.6 | -1.6 |
| SLF4J logger declarations | 589 | 621 | 7 | 7 | -99% | 2.10 | 2.08 | 0.02 | shrinking (-99%) | +3.7 | -88.2 | +0.0 |
| slog `@CustomLog` / `Logger.get(` | 0 | 0 | 609 | 626 | n/a | 0.00 | 0.00 | 1.73 | new | +0.0 | +87.5 | +1.5 |
| `isDebugEnabled()/isTraceEnabled()` guards | 1032 | 1083 | 0 | 0 | -100% | 3.68 | 3.62 | 0.00 | shrinking (-100%) | +5.9 | -155.6 | +0.0 |
| `log.info(` | 1468 | 1537 | 1584 | 1592 | +8% | 5.23 | 5.14 | 4.39 | shrinking (-16%) | +7.9 | +6.8 | +0.7 |
| `new Recycler<` | 37 | 36 | 37 | 36 | -3% | 0.13 | 0.12 | 0.10 | shrinking (-25%) | -0.1 | +0.1 | -0.1 |
| `.getCause()` | 466 | 471 | 504 | 414 | -11% | 1.66 | 1.57 | 1.14 | shrinking (-31%) | +0.6 | +4.7 | -8.2 |
| `unwrapCompletionException(` | 154 | 187 | 213 | 312 | +103% | 0.55 | 0.63 | 0.86 | GROWING (+57%) | +3.8 | +3.7 | +9.0 |
| `completeExceptionally(new RuntimeException(` | 13 | 12 | 12 | 12 | -8% | 0.05 | 0.04 | 0.03 | shrinking (-29%) | -0.1 | +0.0 | +0.0 |
| `String.format(` | 647 | 675 | 673 | 677 | +5% | 2.31 | 2.26 | 1.87 | shrinking (-19%) | +3.2 | -0.3 | +0.4 |
| `Pair<` | 159 | 168 | 168 | 167 | +5% | 0.57 | 0.56 | 0.46 | shrinking (-19%) | +1.0 | +0.0 | -0.1 |
| `@VisibleForTesting` | 310 | 393 | 460 | 661 | +113% | 1.11 | 1.31 | 1.82 | GROWING (+65%) | +9.6 | +9.6 | +18.3 |

Notes:
- `@SuppressWarnings` (+375 in late March 2026) and the SLF4J→slog switch (April 2026) are mechanical commit series.
- `.get()` with no argument (1,393→1,810, flat density) is omitted because it is dominated by `Optional`/`Atomic*`/`Supplier`.
- Inline FQCN jumped with the v5/scalable-topic code in April 2026 (356→593), peaked at 734 on 2026-09-01 and is 716 now while main code grew 10%. `AGENTS.md` calls it the "one hard rule"; no lint enforces it.

**Test sources**

| pattern | 2024-12 | 2026-03 | 2026-09 | 2026-11-30 | 24-mo change | per kLOC 2024-12 | per kLOC 2026-03 | per kLOC 2026-11 | density trend | net per 100 commits P0 | P1 | P2 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|
| code lines | 300186 | 342728 | 381508 | 551618 | +84% | 1000.00 | 1000.00 | 1000.00 | flat (+0%) | +4895.5 | +5571.8 | +15492.7 |
| `@Test` | 7555 | 8594 | 10263 | 14622 | +94% | 25.17 | 25.08 | 26.51 | flat (+5%) | +119.6 | +239.8 | +397.0 |
| `Thread.sleep(` | 758 | 878 | 869 | 825 | +9% | 2.53 | 2.56 | 1.50 | shrinking (-41%) | +13.8 | -1.3 | -4.0 |
| `retryStrategically(` | 200 | 210 | 191 | 177 | -12% | 0.67 | 0.61 | 0.32 | shrinking (-52%) | +1.2 | -2.7 | -1.3 |
| Awaitility calls | 3960 | 4566 | 5183 | 7662 | +93% | 13.19 | 13.32 | 13.89 | flat (+5%) | +69.7 | +88.6 | +225.8 |
| Awaitility `.ignoreExceptions()` | 105 | 113 | 130 | 161 | +53% | 0.35 | 0.33 | 0.29 | shrinking (-17%) | +0.9 | +2.4 | +2.8 |
| `@Test(timeOut = ...)` | 989 | 1092 | 1139 | 2011 | +103% | 3.29 | 3.19 | 3.65 | flat (+11%) | +11.9 | +6.8 | +79.4 |
| `@Test(invocationCount...)` | 11 | 20 | 20 | 20 | +82% | 0.04 | 0.06 | 0.04 | flat (-1%) | +1.0 | +0.0 | +0.0 |
| `@Test(retryAnalyzer...)` | 5 | 6 | 6 | 6 | +20% | 0.02 | 0.02 | 0.01 | shrinking (-35%) | +0.1 | +0.0 | +0.0 |
| `@Test(enabled = false)` | 60 | 100 | 115 | 116 | +93% | 0.20 | 0.29 | 0.21 | flat (+5%) | +4.6 | +2.2 | +0.1 |
| groups = "flaky"/"quarantine" | 32 | 27 | 25 | 25 | -22% | 0.11 | 0.08 | 0.05 | shrinking (-57%) | -0.6 | -0.3 | +0.0 |
| `Whitebox(Impl).` | 90 | 94 | 92 | 89 | -1% | 0.30 | 0.27 | 0.16 | shrinking (-46%) | +0.5 | -0.3 | -0.3 |
| `FieldUtils.read/writeField` | 286 | 295 | 304 | 315 | +10% | 0.95 | 0.86 | 0.57 | shrinking (-40%) | +1.0 | +1.3 | +1.0 |
| `setAccessible(true)` | 410 | 412 | 433 | 420 | +2% | 1.37 | 1.20 | 0.76 | shrinking (-44%) | +0.2 | +3.0 | -1.2 |
| Mockito `spy(`/`spyWith...(` | 533 | 570 | 605 | 880 | +65% | 1.78 | 1.66 | 1.60 | flat (-10%) | +4.3 | +5.0 | +25.0 |
| `doReturn(` | 1307 | 1364 | 1460 | 2147 | +64% | 4.35 | 3.98 | 3.89 | flat (-11%) | +6.6 | +13.8 | +62.6 |
| `doAnswer(` | 221 | 302 | 347 | 982 | +344% | 0.74 | 0.88 | 1.78 | GROWING (+142%) | +9.3 | +6.5 | +57.8 |
| `mock(` | 2062 | 2267 | 2573 | 4403 | +114% | 6.87 | 6.61 | 7.98 | GROWING (+16%) | +23.6 | +44.0 | +166.7 |
| `.join()` | 870 | 1089 | 1477 | 1973 | +127% | 2.90 | 3.18 | 3.58 | GROWING (+23%) | +25.2 | +55.7 | +45.2 |
| `.get(n, TimeUnit)` | 250 | 382 | 551 | 2774 | +1010% | 0.83 | 1.11 | 5.03 | GROWING (+504%) | +15.2 | +24.3 | +202.5 |
| empty catch block | 752 | 802 | 776 | 805 | +7% | 2.51 | 2.34 | 1.46 | shrinking (-42%) | +5.8 | -3.7 | +2.6 |
| catch variable named ignore*/expected* | 101 | 108 | 131 | 156 | +54% | 0.34 | 0.32 | 0.28 | shrinking (-16%) | +0.8 | +3.3 | +2.3 |
| TODO/FIXME/HACK/XXX | 51 | 54 | 52 | 50 | -2% | 0.17 | 0.16 | 0.09 | shrinking (-47%) | +0.3 | -0.3 | -0.2 |
| `@SuppressWarnings` | 131 | 131 | 1371 | 1575 | +1102% | 0.44 | 0.38 | 2.86 | GROWING (+554%) | +0.0 | +178.2 | +18.6 |
| inline fully-qualified class names | 518 | 611 | 917 | 1082 | +109% | 1.73 | 1.78 | 1.96 | flat (+14%) | +10.7 | +44.0 | +15.0 |
| SLF4J logger declarations | 546 | 616 | 0 | 0 | -100% | 1.82 | 1.80 | 0.00 | shrinking (-100%) | +8.1 | -88.5 | +0.0 |
| direct `extends MockedPulsarServiceBaseTest/BrokerTestBase/ProducerConsumerBase/...` | 440 | 491 | 419 | 468 | +6% | 1.47 | 1.43 | 0.85 | shrinking (-42%) | +5.9 | -10.3 | +4.5 |
| direct `extends SharedPulsarBaseTest` | 0 | 0 | 150 | 234 | n/a | 0.00 | 0.00 | 0.42 | new | +0.0 | +21.6 | +7.7 |
| `System.out/err.print` | 84 | 107 | 109 | 189 | +125% | 0.28 | 0.31 | 0.34 | GROWING (+22%) | +2.6 | +0.3 | +7.3 |

Monthly values for the last 12 months, main:

| pattern | 25-12 | 26-01 | 26-02 | 26-03 | 26-04 | 26-05 | 26-06 | 26-07 | 26-08 | 26-09 | 26-10 | 26-11 | 11-30 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| code lines | 293439 | 293966 | 298093 | 299177 | 297677 | 310372 | 317500 | 320502 | 321974 | 329182 | 337380 | 352630 | 362276 |
| `synchronized (` | 255 | 253 | 254 | 257 | 256 | 261 | 298 | 308 | 309 | 323 | 356 | 512 | 622 |
| `volatile` | 475 | 476 | 484 | 485 | 489 | 513 | 525 | 546 | 551 | 595 | 611 | 674 | 708 |
| `new AtomicBoolean(` | 64 | 64 | 64 | 63 | 64 | 68 | 71 | 76 | 79 | 92 | 96 | 127 | 141 |
| `.isDone()` | 142 | 141 | 139 | 140 | 139 | 142 | 154 | 166 | 164 | 169 | 181 | 219 | 245 |
| `catch (Throwable` | 287 | 287 | 288 | 287 | 286 | 287 | 297 | 306 | 306 | 354 | 396 | 428 | 476 |
| `*Async(` hop | 81 | 80 | 80 | 83 | 100 | 102 | 102 | 109 | 109 | 114 | 116 | 132 | 133 |
| `.execute(() ->` | 177 | 177 | 179 | 177 | 182 | 185 | 187 | 199 | 199 | 202 | 204 | 209 | 211 |
| `.schedule(` | 82 | 82 | 85 | 84 | 85 | 87 | 91 | 93 | 95 | 97 | 95 | 99 | 103 |
| inline FQCN | 334 | 334 | 364 | 354 | 356 | 593 | 652 | 703 | 694 | 734 | 708 | 725 | 716 |
| SLF4J loggers | 610 | 610 | 621 | 621 | 616 | 6 | 6 | 6 | 6 | 7 | 7 | 7 | 7 |
| TODO/FIXME | 77 | 77 | 77 | 76 | 76 | 78 | 77 | 76 | 76 | 76 | 75 | 74 | 73 |
| `//` comment lines | 9289 | 9313 | 9531 | 9572 | 9639 | 10036 | 10554 | 10963 | 11175 | 12950 | 13650 | 15079 | 16118 |

Monthly values for the last 12 months, test:

| pattern | 25-12 | 26-01 | 26-02 | 26-03 | 26-04 | 26-05 | 26-06 | 26-07 | 26-08 | 26-09 | 26-10 | 26-11 | 11-30 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| code lines | 335831 | 337164 | 340682 | 342728 | 337243 | 347685 | 356077 | 362771 | 368721 | 381508 | 427039 | 495399 | 551618 |
| `@Test` | 8405 | 8431 | 8530 | 8594 | 8602 | 8995 | 9329 | 9558 | 9776 | 10263 | 11371 | 13224 | 14622 |
| `.get(n, TimeUnit)` | 375 | 377 | 381 | 382 | 384 | 391 | 407 | 433 | 491 | 551 | 851 | 1620 | 2774 |
| `@Test(timeOut` | 1075 | 1083 | 1087 | 1092 | 1085 | 1089 | 1097 | 1128 | 1134 | 1139 | 1319 | 1660 | 2011 |
| `doAnswer(` | 282 | 282 | 291 | 302 | 300 | 313 | 323 | 330 | 344 | 347 | 462 | 713 | 982 |
| `mock(` | 2175 | 2178 | 2229 | 2267 | 2274 | 2378 | 2427 | 2495 | 2548 | 2573 | 3052 | 3784 | 4403 |
| `spy(` | 562 | 564 | 568 | 570 | 566 | 575 | 583 | 588 | 600 | 605 | 636 | 734 | 880 |
| `Thread.sleep(` | 874 | 875 | 879 | 878 | 845 | 847 | 853 | 861 | 865 | 869 | 885 | 907 | 825 |
| `retryStrategically(` | 210 | 210 | 210 | 210 | 191 | 191 | 191 | 191 | 191 | 191 | 192 | 185 | 177 |
| Whitebox | 104 | 104 | 104 | 94 | 92 | 92 | 92 | 92 | 92 | 92 | 89 | 89 | 89 |
| `setAccessible(true)` | 406 | 407 | 409 | 412 | 414 | 416 | 435 | 437 | 436 | 433 | 426 | 424 | 420 |
| `enabled = false` | 95 | 95 | 100 | 100 | 99 | 103 | 112 | 114 | 115 | 115 | 113 | 115 | 116 |
| extends Mocked*/Broker* base | 484 | 484 | 488 | 491 | 400 | 400 | 403 | 406 | 410 | 419 | 433 | 453 | 468 |
| extends SharedPulsarBaseTest | 0 | 0 | 0 | 0 | 93 | 121 | 142 | 148 | 150 | 150 | 163 | 189 | 234 |

Reading the inflection:
- For most main-code concurrency constructs the *per-commit* rate rose as well as the commit count, so this is not only "more PRs". Per 100 commits: `synchronized (` 2.2 → 9.5 → 27.2; `catch (Throwable` 2.4 → 9.6 → 11.1; `.isDone()` 1.3 → 4.2 → 6.9; branch tokens 263 → 262 → 482.
- For hops and timers the per-commit rate fell back in P2: `*Async(` 1.0 → 4.5 → 1.7; `.execute(() ->` 0.3 → 3.6 → 0.8; `.schedule(` 1.2 → 1.9 → 0.5.
- Net main code per commit went 21.6 → 43.1 → 30.1 lines; net test code per commit 49.0 → 55.7 → 154.9 lines.

### 5.2 Was there a local example to copy? (occurrences added 2026-06-01 → 2026-11-30)

Method: for every non-mass commit and Java file, net new occurrences = matches in added lines − matches in removed lines.
- "Same file" = the file already contained the pattern in the parent commit.
- "Same package" = another file in the same directory contained it at the start of that month.
- "First in package" = neither.
- Baseline = the same two shares over *all* (commit, file) pairs with added lines.

The second table is the size-stratified add rate: P(a commit that touches the file adds the pattern), for files that already had it vs files that did not.

| set | pattern | introducing (commit,file) events | net new occurrences | same file had it (events / occurrences) | same package had it | first in package | of which in a NEW file | baseline: touched files that already had it | baseline: package had it | commits | commits with AI marker |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| main | async_hop | 20 | 34 | 45% / 68% | 25% / 15% | 30% / 18% | 5% | 17% | 31% | 19 | 1 (5%) |
| main | atomic_boolean | 53 | 75 | 42% / 40% | 38% / 39% | 21% / 21% | 21% | 19% | 40% | 43 | 10 (23%) |
| main | catch_throwable | 101 | 165 | 51% / 54% | 27% / 27% | 22% / 19% | 14% | 31% | 40% | 76 | 17 (22%) |
| main | exec_lambda | 41 | 55 | 59% / 53% | 27% / 33% | 15% / 15% | 10% | 25% | 28% | 39 | 2 (5%) |
| main | is_completed_exc | 29 | 37 | 66% / 65% | 24% / 27% | 10% / 8% | 0% | 17% | 33% | 26 | 3 (12%) |
| main | is_done | 63 | 104 | 57% / 58% | 29% / 25% | 14% / 17% | 10% | 23% | 32% | 54 | 7 (13%) |
| main | join | 29 | 36 | 62% / 69% | 21% / 17% | 17% / 14% | 14% | 18% | 40% | 21 | 3 (14%) |
| main | schedule | 18 | 21 | 67% / 67% | 33% / 33% | 0% / 0% | 11% | 23% | 33% | 18 | 2 (11%) |
| main | sync_block | 130 | 332 | 68% / 65% | 22% / 26% | 10% / 9% | 9% | 26% | 35% | 111 | 11 (10%) |
| main | visible_for_testing | 178 | 254 | 51% / 54% | 33% / 31% | 16% / 15% | 12% | 38% | 34% | 146 | 13 (9%) |
| main | volatile_kw | 129 | 200 | 57% / 52% | 29% / 28% | 14% / 19% | 16% | 38% | 37% | 107 | 12 (11%) |
| test | aw_ignore_exc | 27 | 39 | 44% / 56% | 26% / 23% | 30% / 21% | 11% | 4% | 20% | 24 | 1 (4%) |
| test | do_answer | 262 | 715 | 48% / 51% | 35% / 34% | 17% / 15% | 35% | 19% | 33% | 208 | 20 (10%) |
| test | fieldutils | 8 | 25 | 62% / 88% | 38% / 12% | 0% / 0% | 25% | 5% | 27% | 8 | 0 (0%) |
| test | get_timeout | 464 | 2382 | 39% / 37% | 44% / 50% | 17% / 13% | 37% | 19% | 45% | 343 | 23 (7%) |
| test | join | 201 | 726 | 56% / 59% | 29% / 24% | 14% / 18% | 31% | 24% | 42% | 162 | 9 (6%) |
| test | set_accessible | 6 | 10 | 50% / 50% | 17% / 30% | 33% / 20% | 17% | 16% | 38% | 6 | 0 (0%) |
| test | spy | 162 | 339 | 51% / 48% | 35% / 38% | 14% / 14% | 31% | 22% | 36% | 138 | 15 (11%) |
| test | test_disabled | 7 | 8 | 71% / 62% | 0% / 0% | 29% / 38% | 0% | 5% | 28% | 5 | 0 (0%) |
| test | test_timeout | 368 | 941 | 47% / 44% | 40% / 44% | 13% / 12% | 41% | 23% | 38% | 289 | 23 (8%) |
| test | thread_sleep | 65 | 108 | 23% / 19% | 52% / 56% | 25% / 24% | 58% | 24% | 48% | 40 | 8 (20%) |
| test | whitebox | 1 | 1 | 100% / 100% | 0% / 0% | 0% / 0% | 0% | 4% | 32% | 1 | 0 (0%) |

AI-marker base rate over all 1167 non-mass java commits in window: 75 (6%)

Stratified by file size (files existing at month start): P(commit adds pattern | file touched), file already had pattern vs not

| set | pattern | LOC bucket | touches, had | add-rate, had | touches, had not | add-rate, had not | ratio |
|---|---|---|---:|---:|---:|---:|---:|
| main | sync_block | <300 | 36 | 11.1% | 714 | 1.5% | 7.2x |
| main | sync_block | 300-999 | 186 | 17.2% | 729 | 1.6% | 10.5x |
| main | sync_block | >=1000 | 476 | 10.5% | 336 | 2.7% | 3.9x |
| main | is_done | <300 | 24 | 8.3% | 726 | 0.7% | 12.1x |
| main | is_done | 300-999 | 175 | 6.9% | 740 | 1.6% | 4.2x |
| main | is_done | >=1000 | 442 | 4.8% | 370 | 1.1% | 4.4x |
| main | is_completed_exc | 300-999 | 121 | 3.3% | 794 | 1.4% | 2.4x |
| main | is_completed_exc | >=1000 | 342 | 3.8% | 470 | 0.0% | inf |
| main | async_hop | <300 | 12 | 0.0% | 738 | 0.0% | inf |
| main | async_hop | 300-999 | 57 | 1.8% | 858 | 0.6% | 3.0x |
| main | async_hop | >=1000 | 384 | 1.8% | 428 | 1.2% | 1.6x |
| main | exec_lambda | <300 | 27 | 7.4% | 723 | 0.6% | 13.4x |
| main | exec_lambda | 300-999 | 156 | 5.1% | 759 | 0.3% | 19.5x |
| main | exec_lambda | >=1000 | 509 | 2.6% | 303 | 2.3% | 1.1x |
| main | catch_throwable | <300 | 76 | 7.9% | 674 | 2.5% | 3.1x |
| main | catch_throwable | 300-999 | 206 | 9.7% | 709 | 1.7% | 5.7x |
| main | catch_throwable | >=1000 | 554 | 4.7% | 258 | 1.9% | 2.4x |
| main | atomic_boolean | <300 | 21 | 9.5% | 729 | 0.5% | 17.4x |
| main | atomic_boolean | 300-999 | 100 | 6.0% | 815 | 1.3% | 4.4x |
| main | atomic_boolean | >=1000 | 388 | 3.4% | 424 | 1.4% | 2.4x |
| main | volatile_kw | <300 | 100 | 5.0% | 650 | 2.5% | 2.0x |
| main | volatile_kw | 300-999 | 336 | 8.0% | 579 | 2.4% | 3.3x |
| main | volatile_kw | >=1000 | 595 | 7.1% | 217 | 1.8% | 3.8x |
| main | schedule | <300 | 12 | 0.0% | 738 | 0.0% | inf |
| main | schedule | 300-999 | 118 | 1.7% | 797 | 0.3% | 6.8x |
| main | schedule | >=1000 | 499 | 2.0% | 313 | 0.6% | 3.1x |
| main | join | <300 | 20 | 5.0% | 730 | 0.3% | 18.2x |
| main | join | 300-999 | 117 | 5.1% | 798 | 0.6% | 8.2x |
| main | join | >=1000 | 352 | 3.1% | 460 | 0.0% | inf |
| main | visible_for_testing | <300 | 96 | 4.2% | 654 | 4.4% | 0.9x |
| main | visible_for_testing | 300-999 | 320 | 9.4% | 595 | 5.0% | 1.9x |
| main | visible_for_testing | >=1000 | 622 | 9.0% | 190 | 2.1% | 4.3x |
| test | get_timeout | <300 | 90 | 25.6% | 714 | 6.6% | 3.9x |
| test | get_timeout | 300-999 | 192 | 30.7% | 575 | 10.6% | 2.9x |
| test | get_timeout | >=1000 | 278 | 24.5% | 220 | 9.1% | 2.7x |
| test | test_timeout | <300 | 120 | 33.3% | 684 | 3.8% | 8.8x |
| test | test_timeout | 300-999 | 225 | 24.4% | 542 | 3.0% | 8.3x |
| test | test_timeout | >=1000 | 321 | 21.5% | 177 | 2.8% | 7.6x |
| test | thread_sleep | <300 | 76 | 2.6% | 728 | 1.0% | 2.7x |
| test | thread_sleep | 300-999 | 296 | 2.0% | 471 | 0.4% | 4.8x |
| test | thread_sleep | >=1000 | 349 | 2.0% | 149 | 0.7% | 3.0x |
| test | do_answer | <300 | 85 | 18.8% | 719 | 3.3% | 5.6x |
| test | do_answer | 300-999 | 174 | 27.6% | 593 | 2.7% | 10.2x |
| test | do_answer | >=1000 | 291 | 18.2% | 207 | 2.4% | 7.5x |
| test | spy | <300 | 107 | 6.5% | 697 | 2.0% | 3.3x |
| test | spy | 300-999 | 224 | 13.8% | 543 | 2.2% | 6.3x |
| test | spy | >=1000 | 326 | 10.7% | 172 | 1.7% | 6.2x |
| test | aw_ignore_exc | <300 | 11 | 27.3% | 793 | 0.8% | 36.0x |
| test | aw_ignore_exc | 300-999 | 35 | 11.4% | 732 | 0.4% | 27.9x |
| test | aw_ignore_exc | >=1000 | 62 | 9.7% | 436 | 0.5% | 21.1x |
| test | whitebox | <300 | 11 | 0.0% | 793 | 0.0% | inf |
| test | whitebox | 300-999 | 35 | 2.9% | 732 | 0.0% | inf |
| test | whitebox | >=1000 | 63 | 0.0% | 435 | 0.0% | inf |
| test | fieldutils | <300 | 20 | 10.0% | 784 | 0.0% | inf |
| test | fieldutils | 300-999 | 36 | 5.6% | 731 | 0.0% | inf |
| test | fieldutils | >=1000 | 82 | 1.2% | 416 | 0.2% | 5.1x |
| test | set_accessible | <300 | 30 | 0.0% | 774 | 0.1% | 0.0x |
| test | set_accessible | 300-999 | 152 | 2.0% | 615 | 0.0% | inf |
| test | set_accessible | >=1000 | 289 | 0.0% | 209 | 0.5% | 0.0x |
| test | join | <300 | 86 | 25.6% | 718 | 2.5% | 10.2x |
| test | join | 300-999 | 306 | 14.4% | 461 | 1.5% | 9.5x |
| test | join | >=1000 | 314 | 14.0% | 184 | 1.1% | 12.9x |
| test | test_disabled | <300 | 2 | 50.0% | 802 | 0.1% | 401.0x |
| test | test_disabled | 300-999 | 28 | 14.3% | 739 | 0.1% | 105.6x |
| test | test_disabled | >=1000 | 115 | 0.0% | 383 | 0.0% | inf |

Across the main-code patterns, 70–100% of introductions had an example in the same file or package (baseline 48–75%). Within each size band a file that already has the pattern is typically 3–10× more likely to receive another.

That fits "each copy makes the next copy more likely". It equally fits "classes that need locks keep needing locks": the control row `@VisibleForTesting` (a recommended annotation) shows 0.9–4.3×. What the data rules out is the opposite hypothesis, that these constructs are introduced independently of what is already in the file.

### 5.3 Lineages

1. **Per-site `catch (Throwable)` guard in `ManagedLedgerImpl`**: 1 occurrence on 2026-09-01, 24 on 2026-11-30.
   - `504c48c286c1` 2026-09-15 (+1, `[improve]` #26598)
   - `4c0231d028b1` 2026-10-22 (+1, `[improve]` #27039)
   - `3d08146641a4` 2026-11-02 (+4, `[fix]` #27290, "Complete automatic offload when its background task fails")
   - `1c105566aadf` 2026-11-04 (+4, `[fix]` #27130)
   - `7c4ef6dc6198` 2026-11-16 (+1, `[fix]` #27382)
   - `67052c85d3ea` 2026-11-26 (+12, `[fix]` #26569)

   Each wraps one place where a callback or future must still complete if the body throws (`ManagedLedgerImpl.java:1768`, `:1986`, `:2121`, `:4637-4661`, `:6927-6993`). The same guard in the client carried the comment "every other sendComplete call site guards against this" (`ProducerImpl.java`, added by `b886d7790984`, 2026-09-14, #26455; that commit added 12 `catch (Throwable` and 41 `doAnswer(`). `CODING.md` already names the general rule (a `CompletableFuture`-returning method must not throw synchronously; use `FutureUtil.supplySafely`), but callback-style internals let each site get it wrong separately.
2. **Thread hop as the fix in `ServerCnx`.**
   - `0bac873cba1b` 2023-07-07, "[fix][broker] call ServerCnx#closeProducer from correct thread" (#20747, +1)
   - `39fa6d5ababe` 2026-03-19, "[fix][broker] Fix race condition in ServerCnx producer/consumer async callbacks" (#25352, +18 in one sweep)
   - `597eb0daa2ca` 2026-04-24 (+2; new scalable-topic commands arrive already hopping)
   - `ac053c38fe40` 2026-06-18 (#26051, +5)
   - `c70039cf6d0e` 2026-09-02 (+2)

   Today the file has 30 `*Async(` stages and 43 references to `ctx.executor()`. This one converges on a real rule ("connection state is mutated on the channel event loop", stated in a comment at `ServerCnx.java:242`), but the rule is enforced only by each author remembering the hop.
3. **A boolean per corner case in the shared dispatcher** (see §4.2).
   - 2017: three flags
   - `eec46ddcba4d` 2022-06-28: `isRescheduleReadInProgress`
   - `825b68db7bed` 2022-07-28: `sendInProgress` ("fix Repeated messages of shared dispatcher")
   - `77570d5db5f2` 2024-09-18: `skipNextBackoff`
   - `3d0625ba6429` 2024-10-08: `readMoreEntriesAsyncRequested`
   - six more fields from five `[fix]` commits between 2026-10-17 and 2026-11-23 (`c9a95df05883`, `bfe6650db0d2`, `e0b03fb04fa1`, `a34eb2c69bbd`, `2a550950cc08`)
4. **`retryStrategically(` in tests (historical, now receding).** First used in `bffc53dd5f7d` 2017-12-18 (a cursor-ledger leak fix, #985), promoted to a shared test helper 11 days later in `fd36adecbd63` ("Keep strategically-retry logic common for tests", #1019). Occurrences at each 30 Nov: 2018: 32 in 14 files; 2019: 111; 2021: 137; 2023: 212 in 43 files; 2025: 210; 2026: 177 in 39 files. That is −17% from the peak, after Awaitility became the stated convention. `Thread.sleep(` in `src/test`: 369 (2017) → 556 (2021) → 754 (2024) → 867 (2025) → 802 (2026).
5. **`.get(n, TimeUnit)` in tests (a benign idiom replicating at flood speed).** 250 (2024-12) → 382 (2026-03) → 551 (2026-09-01) → 851 → 1,620 → 2,774. Single commits add dozens: `b7f7f9e12b` 2026-11-25 (#27285) +119, `20d31904c2` 2026-10-30 (#27069) +61, `20b4390179` 2026-10-20 (#26972) +48. `OwnershipCacheTest` went from 0 to 67 occurrences. 83% of introductions had a same-file or same-package example. This is the closest numerical analogue to the talk's "183 timers in five weeks", but the idiom (bounded wait instead of unbounded `.get()`) is in line with `CODING.md`.
6. **A pattern copied for consistency, by its own account.** `pulsar-common/src/main/java/org/apache/pulsar/common/tls/impl/FileBasedTlsFactory.java:853-856` (from `bab5c77631e5`, 2026-08-07, #26271; PR body mentions Claude). The comment says the `AtomicBoolean` matches a sibling handle and that "The release is in fact idempotent without it".
7. **A whole REST surface copied for a new feature.** `ScalableTopicPolicies.java` (new in `6c240db3ff40`, 2026-11-09, #27526; PR body says generated with Claude Code): 426 of 504 significant lines also occur in `PersistentTopics.java`.

### 5.4 Config kill-switches

| snapshot | config fields | boolean fields | added since previous | of which boolean | removed |
|---|---:|---:|---:|---:|---:|
| 2021-11-30 | 370 | 89 | | | |
| 2022-11-30 | 459 | 111 | 91 | 23 | 2 |
| 2023-11-30 | 487 | 118 | 31 | 10 | 3 |
| 2024-11-30 | 529 | 130 | 43 | 13 | 1 |
| 2025-11-30 | 558 | 135 | 32 | 7 | 3 |
| 2026-11-30 | 616 | 149 | 66 | 18 | 8 |

Fields added 2025-11-30..2026-11-30 by commit type: feat (non-boolean): 9, feat (boolean): 5, fix (non-boolean): 3, fix (boolean): 3, improve (non-boolean): 36, improve (boolean): 10

Boolean fields added in the last 12 months:

| field | date | commit | subject |
|---|---|---|---|
| strictAuthMethod | 2026-02-06 | bae91734a8 | [improve][broker] Add strictAuthMethod to require explicit authentication method (#25185) |
| enableBrokerTopicListWatcher | 2026-02-12 | 4a88612648 | [feat][broker] PIP-452: Customizable topic listing of namespace with properties  (#25160) |
| exposeCustomTopicMetricLabelsEnabled | 2026-03-09 | e902c689cb | [feat][monitor]  PIP-447 for Customizable Prometheus Labels for Topic Metrics (#24991) |
| schemaJsonAllowLegacyJacksonFormat | 2026-03-23 | 08d89a2ea1 | [improve][broker] PIP-464: Strict Avro schema validation for SchemaType.JSON (#25362) |
| packagesManagementJsonSerializationEnabled | 2026-04-23 | 81a77530b8 | [fix][broker] Replace Java serialization with JSON in package metadata (#25570) |
| packagesManagementAllowLegacyJavaSerialization | 2026-04-23 | 81a77530b8 | [fix][broker] Replace Java serialization with JSON in package metadata (#25570) |
| scalableTopicsEnabled | 2026-04-29 | 88fcfa6b42 | [feat][broker] PIP-466: Add supports_scalable_topics feature flag and broker config (#25616) |
| loadManagerMigrationEnabled | 2026-05-26 | 334ec6e3d7 | [improve][broker] Simplify listener config and support proxyless Admin API (complete PIP-61/PIP-95) (#25851) |
| transactionCoordinatorScalableTopicsEnabled | 2026-05-27 | 5991f6e8ce | [improve][broker] PIP-473 P5.1: metadata-driven transaction coordinator (NEW_TXN / END_TXN) (#25863) |
| scalableTopicAutoScaleEnabled | 2026-06-11 | 20dc8f9b08 | [improve][broker] PIP-483: scalable topic auto split/merge (#25980) |
| topicPolicyListenerReplayEnabled | 2026-07-02 | 0629dc5add | [improve][broker] Load topic policies on non-persistent topic load and gate the policy replay (#26134) |
| exposeSubscriptionBacklogAgeInPrometheus | 2026-08-26 | 01964dc557 | [improve][broker] Add pulsar_subscription_storage_backlog_age_seconds metric (#26313) |
| brokerCloseInactiveTopicsEnabled | 2026-08-27 | 3bf3ec2237 | [feat][broker] PIP-470: Close inactive topics without deleting their data (#25574) |
| managedLedgerBatchReadEnabled | 2026-09-15 | f3699158b0 | [feat][ml] Support Bookkeeper Batch Read API (#25280) |
| managedLedgerReadEntriesCallbackInline | 2026-09-18 | 8b74450d8b | [improve][ml] Allow inline read completion and preserve replication order (#26620) |
| enableShadowTopics | 2026-09-29 | 9f827de0f0 | [improve][broker] Add configuration to enable shadow topics (#26739) |
| managedLedgerReadAheadEnabled | 2026-10-22 | 4c0231d028 | [improve][ml] Read ahead the next range of a cursor's read into the entry cache (#27039) |
| delayedDeliveryAssumeOrderedDeliveryTimes | 2026-10-30 | d1a786236b | [fix][broker] Prevent fixed delay detection from blocking messages (#27213) |

## 6. Item 4 — Comments

Comment density in main sources (license headers excluded; a line with code and a trailing comment counts in both):

| snapshot | main code lines | `//` comment lines | per kLOC | Javadoc lines | per kLOC | block comment lines | "why it is OK" phrases (should not happen / is safe / best effort / defensive...) | "race" in comments | test code lines | test `//` lines per kLOC |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2024-12-01 | 280446 | 8416 | 30.0 | 45014 | 160.5 | 603 | 32 | 39 | 300186 | 44.3 |
| 2025-06-01 | 284278 | 8690 | 30.6 | 45693 | 160.7 | 603 | 34 | 40 | 312649 | 45.0 |
| 2025-12-01 | 293439 | 9289 | 31.7 | 48076 | 163.8 | 610 | 37 | 44 | 335831 | 47.5 |
| 2026-03-01 | 299177 | 9572 | 32.0 | 49437 | 165.2 | 622 | 42 | 47 | 342728 | 48.6 |
| 2026-06-01 | 317500 | 10554 | 33.2 | 55965 | 176.3 | 690 | 61 | 58 | 356077 | 51.0 |
| 2026-09-01 | 329182 | 12950 | 39.3 | 63555 | 193.1 | 667 | 84 | 73 | 381508 | 53.8 |
| 2026-11-30 | 362276 | 16118 | 44.5 | 70826 | 195.5 | 674 | 106 | 84 | 551618 | 49.7 |

`//` comment density in main rose 48% in 24 months (30.0 → 44.5 lines per kLOC), almost all of it after May 2026; Javadoc density rose 22%. Comments containing "should not happen / is safe / is fine / best effort / defensive…" went 32 → 106; comments mentioning a race went 39 → 84.

Sample: since 2026-06-01, 8,325 `//` comment lines were added under `*/src/main/java`. 285 comment blocks sit directly above (≤2 lines) an added lock, hop, timer, `isDone`/`getNow` check, broad catch, flag or `volatile` field. I drew 80 at random (seed 42), dropped 9 that are in test-tooling modules, and classified the remaining 71 by hand (one rater, not blind):

| what the comment does | n | share |
|---|---:|---:|
| explains why this local mechanism is needed or acceptable for one specific hazard ("so that …", "would otherwise …", "may have completed before …") | 40 | 56% |
| states an ownership/confinement/locking invariant ("Guarded by this", "Confined to the event loop", "only written with the write lock held") | 15 | 21% |
| describes what the code or field is | 16 | 23% |

Short examples:
- Justification: "A read ahead is best effort", above a `catch (Throwable)` that only logs at debug — `ManagedLedgerImpl.java:4142`
- Justification: "No store version guards the write", above a new `synchronized` — `ManagedCursorImpl.java:541`
- Justification citing the other copies: "every other sendComplete call site guards against this" — `ProducerImpl.java` in `b886d7790984`
- Invariant: "Confined to the channel event loop." — `ServerCnx.java:242`
- Invariant: "Guarded by this. True while a backlog clear is running" — `PersistentDispatcherMultipleConsumers.java:110`
- Invariant: "Called with the topic write lock held, after ledger deletion has committed." — `PersistentTopic.java:1980`

The majority of new comments next to these constructs justify a per-site mechanism, which matches the talk's description. They are specific and plausible, which is what makes the construct read as intentional to the next author or agent.

The invariant-stating minority is growing fast in absolute terms (23 → 140 such lines repo-wide) but stays local to a field. I found no class-level statement of the threading or state model in the top-12 classes.

## 7. Item 5 — Duplication

No clone detector was available locally, so `scripts/hotspots/clones.py` hashes windows of 10 consecutive normalised lines (comments removed, whitespace collapsed, import/brace-only/annotation-only lines dropped, ≥250 characters) and reports exact matches. It finds Type-1 clones only.

Clone window: 10 consecutive normalised lines, >= 250 chars, exact match after comment/whitespace normalisation.

| snapshot | main files | significant lines | lines in any clone | share | lines cloned across files | share |
|---|---:|---:|---:|---:|---:|---:|
| 2024-12-01 | 2348 | 184776 | 8586 | 4.6% | 7058 | 3.8% |
| 2025-12-01 | 2429 | 193526 | 8520 | 4.4% | 6946 | 3.6% |
| 2026-09-01 | 2691 | 219948 | 8640 | 3.9% | 6530 | 3.0% |
| 2026-11-30 | 2794 | 242454 | 8860 | 3.7% | 6810 | 2.8% |

Largest cross-file clone pairs at 2026-11-30 (lines of A covered by windows also present in B):

| # | file A | file B | cloned lines in A | A size (sig. lines) | cloned lines in B | B size |
|---:|---|---|---:|---:|---:|---:|
| 1 | TopicPoliciesImpl | TopicsImpl | 507 | 692 | 505 | 1602 |
| 2 | PersistentTopics | ScalableTopicPolicies | 432 | 4122 | 426 | 504 |
| 3 | ConcurrentOpenLongPairRangeSet | OpenLongPairRangeSet | 196 | 223 | 196 | 222 |
| 4 | TopicPolicies | Topics | 163 | 231 | 163 | 456 |
| 5 | ConcurrentLongLongPairHashMap | ConcurrentLongPairSet | 118 | 382 | 118 | 380 |
| 6 | NonPersistentTopics | PersistentTopics | 117 | 458 | 117 | 4122 |
| 7 | ServiceConfiguration | ProxyConfiguration | 114 | 3762 | 114 | 845 |
| 8 | MultiTopicQueueConsumer | MultiTopicStreamConsumer | 79 | 204 | 79 | 230 |
| 9 | NonPersistentSubscription | PersistentSubscription | 75 | 313 | 75 | 1110 |
| 10 | FunctionsBase | FunctionsApiV3Resource | 60 | 491 | 60 | 223 |
| 11 | CmdNamespaces | CmdTopicPolicies | 59 | 1519 | 59 | 1167 |
| 12 | CmdNamespaces | CmdTopics | 63 | 1519 | 53 | 1687 |
| 13 | CmdSinks | CmdSources | 52 | 468 | 52 | 408 |
| 14 | ConsumerHandler | ReaderHandler | 50 | 361 | 50 | 243 |
| 15 | CmdTopicPolicies | CmdTopics | 46 | 1167 | 46 | 1687 |
| 16 | SinkStatsManager | SourceStatsManager | 46 | 147 | 46 | 148 |
| 17 | SinksImpl | SourcesImpl | 43 | 495 | 43 | 453 |
| 18 | NonPersistentTopic | PersistentTopic | 42 | 741 | 42 | 3449 |
| 19 | ActiveManagedCursorContainerNavigableSetImpl | ManagedCursorContainerImpl | 40 | 158 | 40 | 174 |
| 20 | JavaInstanceRunnable | TopicSchema | 39 | 771 | 39 | 113 |
| 21 | CmdPersistentTopics | CmdTopics | 37 | 360 | 37 | 1687 |
| 22 | Functions | FunctionsApiV2Resource | 34 | 171 | 34 | 194 |
| 23 | BatchMessageKeyBasedContainer | EntryBucketBatchContainer | 34 | 75 | 34 | 75 |
| 24 | ScalableQueueConsumer | ScalableStreamConsumer | 33 | 287 | 33 | 447 |
| 25 | FileStoreBackedReadHandleImpl | BlobStoreBackedReadHandleImplV2 | 33 | 114 | 33 | 208 |
| 26 | Worker | WorkerApiV2Resource | 31 | 102 | 31 | 112 |
| 27 | GeoPersistentReplicator | ShadowReplicator | 31 | 160 | 31 | 73 |
| 28 | TlsFactorySupport | ClientTlsFactorySupport | 30 | 136 | 30 | 237 |
| 29 | ReflectionUtils | ReflectionUtils | 28 | 37 | 28 | 32 |
| 30 | SinksImpl | SourcesImpl | 28 | 243 | 28 | 187 |
| 31 | ConcurrentLongPairSet | GrowablePriorityLongPairQueue | 28 | 380 | 28 | 181 |
| 32 | WorkerServer | ProxyServer | 28 | 224 | 28 | 166 |
| 33 | WebServer | ProxyServer | 28 | 254 | 28 | 166 |
| 34 | ConcurrentLongHashMap | ConcurrentLongLongPairHashMap | 27 | 361 | 27 | 382 |
| 35 | ConcurrentLongLongPairHashMap | GrowablePriorityLongPairQueue | 27 | 382 | 27 | 181 |
| 36 | WorkerConfig | ProxyConfiguration | 26 | 742 | 26 | 845 |
| 37 | FunctionsImpl | PackagesImpl | 59 | 399 | 26 | 95 |
| 38 | RelativeTimeUtil | RelativeTimeUtil | 25 | 34 | 25 | 34 |
| 39 | PerformanceConsumerBase | PerformanceReaderBase | 25 | 324 | 25 | 121 |
| 40 | ConcurrentLongHashMap | ConcurrentLongPairSet | 23 | 361 | 23 | 380 |

Cross-file cloned lines by module: pulsar-broker 1782, pulsar-client-admin 1180, pulsar-common 843, pulsar-functions 612, pulsar-client-tools 464, pulsar-client-admin-api 354, pulsar-client 287, pulsar-client-v5 264, pulsar-websocket 211, pulsar-proxy 188, managed-ledger 150, pulsar-broker-common 144

Line-set overlap for sibling pairs asked about (share of A lines >= 25 chars that also occur verbatim in B):

| A | B | A lines | B lines | common | % of A | % of B |
|---|---|---:|---:|---:|---:|---:|
| PersistentDispatcherSingleActiveConsumer | NonPersistentDispatcherSingleActiveConsumer | 294 | 38 | 14 | 4.8 | 36.8 |
| PersistentDispatcherMultipleConsumers | NonPersistentDispatcherMultipleConsumers | 887 | 94 | 45 | 5.1 | 47.9 |
| PersistentTopic | NonPersistentTopic | 2833 | 605 | 353 | 12.5 | 58.3 |
| PersistentSubscription | NonPersistentSubscription | 886 | 239 | 163 | 18.4 | 68.2 |
| PersistentReplicator | NonPersistentReplicator | 674 | 87 | 37 | 5.5 | 42.5 |
| ConsumerImpl | MultiTopicsConsumerImpl | 1880 | 980 | 143 | 7.6 | 14.6 |
| ConsumerImpl | ZeroQueueConsumerImpl | 1880 | 103 | 30 | 1.6 | 29.1 |
| ProducerImpl | PartitionedProducerImpl | 1389 | 249 | 22 | 1.6 | 8.8 |
| ModularLoadManagerImpl | ExtensibleLoadManagerImpl | 676 | 573 | 26 | 3.8 | 4.5 |
| PersistentTopics | NonPersistentTopics | 3458 | 375 | 226 | 6.5 | 60.3 |
| BucketDelayedDeliveryTracker | InMemoryDelayedDeliveryTracker | 516 | 118 | 20 | 3.9 | 16.9 |
| MLPendingAckStore | MetadataPendingAckStore | 351 | 120 | 6 | 1.7 | 5.0 |
| TopicTransactionBuffer | MetadataTransactionBuffer | 506 | 376 | 33 | 6.5 | 8.8 |
| ScalableTopicProducer | ProducerImpl | 639 | 1389 | 9 | 1.4 | 0.6 |
| ScalableQueueConsumer | ConsumerImpl | 227 | 1880 | 3 | 1.3 | 0.2 |
| ScalableStreamConsumer | ScalableQueueConsumer | 366 | 227 | 101 | 27.6 | 44.5 |
| ScalableCheckpointConsumer | ScalableStreamConsumer | 400 | 366 | 58 | 14.5 | 15.8 |

The big families are:
- admin REST and admin-client surface (`TopicPoliciesImpl`/`TopicsImpl`, `PersistentTopics`/`NonPersistentTopics`/`ScalableTopicPolicies`, `Cmd*`)
- hand-specialised collections in `pulsar-common` (`ConcurrentOpenLongPairRangeSet`/`OpenLongPairRangeSet`, `ConcurrentLong*`)
- Functions sink/source twins
- persistent vs non-persistent broker twins

The stateful hotspots are not clones of each other. `ConsumerImpl`/`MultiTopicsConsumerImpl` share 7.6%/14.6% of lines; the v5 scalable client shares about 1% with the v4 classes it wraps; `ModularLoadManagerImpl`/`ExtensibleLoadManagerImpl` share 4%.

Do siblings get the same fixes?

| A | B | window | commits A only (fix) | commits B only (fix) | both (fix) | share of A-fixes that also touched B |
|---|---|---|---:|---:|---:|---:|
| PersistentDispatcherMultipleConsumers | PersistentDispatcherMultipleConsumersClassic | 2024-10-10..2026-09-21 | 8 (5) | 0 (0) | 14 (9) | 64% |
| PersistentStickyKeyDispatcherMultipleConsumers | PersistentStickyKeyDispatcherMultipleConsumersClassic | 2024-10-10..2026-09-21 | 11 (4) | 4 (3) | 4 (2) | 33% |
| PersistentTopic | NonPersistentTopic | 2025-11-30..2026-11-30 | 64 (44) | 4 (4) | 9 (4) | 8% |
| PersistentSubscription | NonPersistentSubscription | 2025-11-30..2026-11-30 | 25 (14) | 1 (1) | 2 (2) | 12% |
| PersistentDispatcherMultipleConsumers | PersistentDispatcherSingleActiveConsumer | 2025-11-30..2026-11-30 | 29 (23) | 9 (6) | 3 (1) | 4% |
| PersistentDispatcherMultipleConsumers | PersistentStickyKeyDispatcherMultipleConsumers | 2025-11-30..2026-11-30 | 25 (19) | 9 (4) | 7 (5) | 21% |
| ConsumerImpl | MultiTopicsConsumerImpl | 2025-11-30..2026-11-30 | 28 (24) | 18 (14) | 7 (6) | 20% |
| ProducerImpl | PartitionedProducerImpl | 2025-11-30..2026-11-30 | 28 (22) | 4 (4) | 1 (1) | 4% |
| ModularLoadManagerImpl | ExtensibleLoadManagerImpl | 2025-11-30..2026-11-30 | 11 (8) | 5 (4) | 1 (1) | 11% |
| GeoPersistentReplicator | ShadowReplicator | 2025-11-30..2026-11-30 | 5 (4) | 1 (1) | 3 (1) | 20% |
| TopicPoliciesImpl | TopicsImpl | 2025-11-30..2026-11-30 | 1 (0) | 7 (4) | 1 (1) | 100% |
| MultiTopicQueueConsumer | MultiTopicStreamConsumer | 2026-04-01..2026-11-30 | 2 (1) | 3 (2) | 7 (3) | 75% |
| ScalableQueueConsumer | ScalableStreamConsumer | 2026-04-01..2026-11-30 | 3 (1) | 7 (2) | 12 (2) | 67% |

A-only fix: eaf9ac11eafb 2025-01-23 [fix][broker] PIP-379 Key_Shared implementation race condition causing out-of-order message delivery (#23874)
A-only fix: 11a615e7cecb 2025-01-26 [fix][broker] Apply dispatcherMaxReadSizeBytes also for replay reads for Shared and Key_Shared subscriptions (#23894)
A-only fix: 2f6345d490c3 2025-03-19 [fix][broker] Restore the behavior to dispatch batch messages according to consumer permits (#24092)
A-only fix: 5168fcb36c8e 2026-04-27 [fix][broker] Decrement unacked counter when removeAllUpTo removes pending acks (#25581)
A-only fix: 138595f6256c 2026-04-29 [fix][broker] Move pending acks cleanup to selected mark-delete callbacks (#25592)
A-only fix: eaf9ac11eafb 2025-01-23 [fix][broker] PIP-379 Key_Shared implementation race condition causing out-of-order message delivery (#23874)
A-only fix: 80beab677b69 2025-09-12 [fix][broker] Key_Shared subscription doesn't always deliver messages from the replay queue after a consumer disconnects and leaves a backlog (#24736)
A-only fix: 37ceb98fb0a2 2026-07-25 [fix][broker] Fix Key_Shared delivery stall when look-ahead triggers at the end of the topic (#26236)
A-only fix: 95d170e0591c 2026-09-18 [fix][broker] Prevent slow Key_Shared sockets from stalling other consumers (#26635)
Classic-only: 4a01423273c0 2025-01-01 [fix][broker] Msg delivery is stuck due to items in the collection recentlyJoinedConsumers are out-of-order (#23795)
Classic-only: 3d71c8794e5c 2025-01-03 [fix] [broker] Fix items in dispatcher.recentlyJoinedConsumers are out-of-order, which may cause a delivery stuck (#23802)
Classic-only: a2b69ccbc626 2025-09-09 [fix][broker]Dispatcher did unnecessary sort for recentlyJoinedConsumers and printed noisy error logs (#24634)
Classic-only: e7cbb33d6575 2026-09-15 [improve][broker] Optimize consumer selection for shared subscriptions (#26593)

During the 23 months the Classic forks existed (2024-10-09 → 2026-09-22):
- 5 of 14 `[fix]` commits to `PersistentDispatcherMultipleConsumers` did not touch the Classic twin.
- 4 of 6 `[fix]` commits to the sticky-key dispatcher did not touch its Classic twin.
- 3 fixes went to the Classic sticky-key dispatcher only.

The forks were then deleted (`9415e237b9f6`, "PIP-379: Remove the classic Shared and Key_Shared dispatcher implementations").

Persistent/non-persistent twins diverge much more: 44 of 48 `[fix]` commits to `PersistentTopic` did not touch `NonPersistentTopic`. Most are persistence-specific, so this is an upper bound on missed fixes, not a count of them.

## 8. Item 6 — Tests

Size (pulsar-io excluded; the 2021–2023 rows are for orientation only, since other modules were also removed in those years):

| snapshot | main files | main code lines | test files | test code lines | test:main | `@Test` |
|---|---:|---:|---:|---:|---:|---:|
| 2021-11-30 | 1862 | 217276 | 1036 | 192103 | 0.88 | 4934 |
| 2022-11-30 | 2173 | 251218 | 1254 | 239772 | 0.95 | 6150 |
| 2023-11-30 | 2303 | 269177 | 1406 | 280004 | 1.04 | 7014 |
| 2024-12-01 | 2348 | 280446 | 1488 | 300186 | 1.07 | 7555 |
| 2025-06-01 | 2367 | 284278 | 1529 | 312649 | 1.10 | 7848 |
| 2025-12-01 | 2429 | 293439 | 1621 | 335831 | 1.14 | 8405 |
| 2026-03-01 | 2470 | 299177 | 1642 | 342728 | 1.15 | 8594 |
| 2026-06-01 | 2624 | 317500 | 1724 | 356077 | 1.12 | 9329 |
| 2026-09-01 | 2691 | 329182 | 1851 | 381508 | 1.16 | 10263 |
| 2026-10-01 | 2746 | 337380 | 2088 | 427039 | 1.27 | 11371 |
| 2026-11-01 | 2780 | 352630 | 2296 | 495399 | 1.40 | 13224 |
| 2026-11-30 | 2794 | 362276 | 2471 | 551618 | 1.52 | 14622 |

Test code grew 64% in 12 months and 45% in the last three; the test:main ratio moved from 1.07 to 1.52. 70% of the new test code lines are in new files.

What kind of tests (classes with at least one `@Test`, classified by ancestor chain; `scripts/hotspots/testbases.py`):


**2024-12-01** — 1171 test classes with @Test, 7555 @Test annotations

| category | classes | share | @Test | share | code lines |
|---|---:|---:|---:|---:|---:|
| no infrastructure base class (unit-level or self-wired) | 596 | 51% | 3386 | 45% | 96086 |
| in-JVM broker via base class | 404 | 35% | 3030 | 40% | 127603 |
| container/integration (tests/ module, Docker) | 101 | 9% | 457 | 6% | 20374 |
| mocked BookKeeper / metadata-store base | 70 | 6% | 682 | 9% | 25682 |

**2026-03-01** — 1292 test classes with @Test, 8594 @Test annotations

| category | classes | share | @Test | share | code lines |
|---|---:|---:|---:|---:|---:|
| no infrastructure base class (unit-level or self-wired) | 652 | 50% | 3944 | 46% | 110218 |
| in-JVM broker via base class | 463 | 36% | 3429 | 40% | 146570 |
| container/integration (tests/ module, Docker) | 104 | 8% | 479 | 6% | 21485 |
| mocked BookKeeper / metadata-store base | 73 | 6% | 742 | 9% | 28797 |

**2026-11-30** — 1966 test classes with @Test, 14622 @Test annotations

| category | classes | share | @Test | share | code lines |
|---|---:|---:|---:|---:|---:|
| no infrastructure base class (unit-level or self-wired) | 1018 | 52% | 7781 | 53% | 215998 |
| in-JVM broker via base class | 655 | 33% | 4565 | 31% | 189407 |
| container/integration (tests/ module, Docker) | 176 | 9% | 864 | 6% | 32177 |
| mocked BookKeeper / metadata-store base | 117 | 6% | 1412 | 10% | 55028 |

Top root base classes: (none) 1039, TestRetrySupport 550, SharedPulsarBaseTest 236, MockedBookKeeperTestCase 60, BookKeeperClusterTestCase 21, MockedPulsarStandalone 16, SharedMultiBrokerPulsarBaseTest 8, AbstractPulsarE2ETest 6, BrokerFilterTestBase 5, AbstractFunctionsResourceTest 5, BaseAvroSchemaCompatibilityTest 3, BlobStoreManagedLedgerOffloaderBase 3, AbstractDeliveryTrackerTest 2, ClientCnx 2, BlobStoreTestBase 2, BrokerRegistryIntegrationTest 1, ContainerPerClassTest 1, OwnerShipForCurrentServerTestBase 1, PulsarFunctionLocalRunTest 1, PulsarFunctionTlsTest 1, AbstractPulsarStandaloneK8STest 1, FileStoreTestBase 1, AbstractJCloudBlobStoreFactoryTest 1

Of the 1,018 "no infrastructure base" classes at HEAD, 73 (810 `@Test`) reference `PulsarTestContext`, `new PulsarService(`, `PulsarStandalone`, a container cluster or similar, and so wire a broker themselves. 945 classes with 6,971 `@Test` (48% of all) are plain unit-level.

Roughly: 48% unit-level, 37% in-JVM broker (base class or self-wired), 10% mocked BookKeeper/metadata store, 6% Docker.

Within the recent growth the unit-level tests lean on Mockito: `mock(` 2,267→4,403 and `doAnswer(` 302→982 since March. These are hand-built collaborators for classes that `CODING.md` itself says are not factored for isolation.

Verification layers present today (searched `gradle/libs.versions.toml`, `build-logic/`, all `*.gradle.kts` and Java sources):

| layer | present? | evidence |
|---|---|---|
| Example-based unit / in-JVM broker tests (TestNG, Mockito, Awaitility, AssertJ) | yes | `libs.versions.toml`: testng 7.12.0, mockito 5.23.0, awaitility 4.3.0, assertj 3.27.7 |
| Container integration tests | yes | testcontainers 1.21.4, `tests/integration` |
| HTTP fault stubs | yes | wiremock 3.13.2 |
| Microbenchmarks | yes | jmh 1.37, `microbench/` (88 files) |
| Performance framework | yes | `tests/performance` (added 2026-09) |
| Style lint | yes | checkstyle 14.3.0, 57 modules in `buildtools/src/main/resources/pulsar/checkstyle.xml`; import bans exist for shaded packages, JUnit, `commons.lang`, non-JSpecify nullness annotations |
| Semantic static analysis (Error Prone, SpotBugs, NullAway, ArchUnit) | no plugin | `errorprone` and `spotbugs` appear only as annotation libraries |
| Property-based testing (jqwik, QuickCheck) | no | no dependency, no usage |
| Concurrency stress / linearizability (jcstress, Lincheck) | no | no dependency, no usage |
| Deterministic simulation / model-based tests | no | none found in the build |
| Mutation testing | no | none found |

None of the patterns tracked in §5 is covered by a lint rule. The two that went to zero (SLF4J, `isDebugEnabled`) did so by wholesale migration.

## 9. Method notes and caveats

- **Regex, not a parser.** Counts come from regular expressions on comment-stripped source (`javalib.strip`). Field and method detection is a brace-depth heuristic; I spot-checked `ConsumerImpl`, `PersistentTopic` and `ServiceUnitState` by eye. Lambda-heavy or annotation-heavy declarations can be off by a few.
- **`[fix]` prefix as the bug proxy.** 59% of commits carry it in both years. It includes test-only and build fixes.
- **Mass commits** (≥100 Java files) are excluded from hotspot and copy-test counts but are in the snapshot series, where they show as steps.
- **Snapshots** are the tree at the last commit before the first of each month (UTC); "2026-11-30" is HEAD.
- **New subsystems confound "the old code is getting worse".** Scalable topics, the v5 client, metadata-driven transactions and PIP-478 TLS/auth all landed in 2026. About half of the growth in concurrency constructs is in files created in the last 12 months.
- **Introducing commit of a field** = first first-parent commit where the identifier appears in that file (`git log -S`), which can predate its use as a field.
- **Copy test** uses the exact parent for the same-file check and the month-start snapshot for the same-package check and the baseline, so same-month examples in sibling files are missed (bias towards "first in package").
- **Comment classification** is one rater on 71 items; treat the 56/21/23 split as roughly ±12 points.
- **Clone detection** is exact-match on 10-line windows; renamed-identifier (Type-2) and restructured clones are invisible, so 3.7% is a floor.
- **AI attribution** relies on voluntary markers in commit messages and PR bodies (`Assisted-by`, `Generated-by`, `Co-authored-by: Claude…`, "Claude Code", "Codex", "Copilot"). "Cursor" was not matched because it collides with Pulsar's own vocabulary.
- **Not done:** no per-method cyclomatic complexity, no tests run, no check of whether individual fixes were correct.

## 10. Scripts and data

Scripts (`scripts/hotspots/`):
- `javalib.py` — comment stripping, member/field analysis
- `scan.py` — per-snapshot pattern counts via `git archive`
- `series.py` — aggregation into monthly series
- `hotspots.py`, `evolution.py` — item 1
- `statefields.py`, `flagintro.py`, `flags_vs_fixes.py`, `flags_prior.py` — item 2
- `copytest.py`, `configflags.py` — item 3
- `comments_sample.py` — item 4
- `clones.py`, `siblings.py` — item 5
- `testbases.py`, `testbases2.py`, `growth_split.py` — item 6 and the growth split
- `fragments.py` — the table fragments

Data (`data/hs/`): `snapshots.txt` (label→commit), `snap-*.json` (per-file counts for 28 snapshots), `series.json`, `hotspots.json`, `evolution.json`, `flagintro.json`, `copytest-events.json`, `comments-sample.json`, `selfwired-files.txt`.

Supporting output (`findings/`):
- Table fragments referenced above: `hs-frag-top30.md`, `hs-frag-evolution.md`, `hs-growth-split.md`, `hs-flagintro.md`, `hs-flags-vs-fixes.md`, `hs-flags-prior.md`, `hs-frag-series-main.md`, `hs-frag-series-test.md`, `hs-frag-monthly-main.md`, `hs-frag-monthly-test.md`, `hs-copytest.md`, `hs-configflags.md`, `hs-frag-comments.md`, `hs-clones.md`, `hs-siblings.md`, `hs-frag-size.md`, `hs-testbases.md`
- Raw detail: `hs-hotspots.tsv`, `hs-hotspots-top.txt`, `hs-evolution.md`, `hs-statefields.txt`, `hs-flagintro.txt`, `hs-flag-intros.txt`, `hs-series-main.tsv`, `hs-series-test.tsv`, `hs-series-summary.md`, `hs-growth-by-file.txt`, `hs-lineage-ml-throwable.txt`, `hs-lineage-servercnx-hop.txt`, `hs-lineage-retrystrategically.txt`, `hs-comments-sample.txt`, `hs-trailers.txt`, `hs-commits-per-month.txt`
