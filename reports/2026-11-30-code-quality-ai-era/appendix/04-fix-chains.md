# 04 — Fix chains: qualitative deep dives on eight subsystems

Repository: apache/pulsar master at `c790fbed64ce` (2026-11-30). Window: `[fix]` commits from 2024-11-30 to 2026-11-30, with longer `git log` lineage where a chain started earlier. Eight subsystems were read in depth: (a) dispatchers, (b) managed ledger and cursor, (c) `PersistentTopic` lifecycle and the broker topic cache, (d) the Java client consumer/producer, (e) topic policies, (f) the extensible load manager, (g) transactions, (k) the V5 client and scalable topics. Replicator, compaction and the metadata store (h, i, j) were not covered.

The claim under test: *"Several parts of the code base have become overly complex. Because of the complex threading and concurrency model, a lot of corner cases in state handling have never been properly addressed. In many places it hasn't been made clear what the design principles are and which problem the code is supposed to solve. Bug fixing has become a patching activity where each bug gets its own workaround. The individual issues do get addressed, but every patch adds to the complexity. This isn't sustainable."*

## One-page summary

**Overall: the claim is largely supported.** It holds in five of the eight subsystems and partly holds in the other three. Two of its sentences are overstated: "each bug gets its own workaround" and "every patch adds to the complexity". The three partial cases are the ones with an explicit state machine or a written protocol, and they are the strongest evidence for what the remedy is.

### Headline numbers (403 distinct state-related fix PRs, 24 months)

| Measure | Value |
|---|---|
| Classification | 276 local patch (68%), 111 principled (28%), 14 revert/redo (3%), 2 test-only |
| Root cause | 280 concurrency or lifecycle (69%), 62 plain sequential logic (15%), 61 unstated contract between components (15%) |
| Timing | 180 fixes in the 21 months to Aug 2026; **223 in Sep–Nov 2026** (55% of the window in three months) |
| Principled share | 22% before Sep 2026, 32% in Sep–Nov 2026 |
| Fix-on-fix | about 35–40 fixes (9%) repair damage done by an earlier fix; about 50 more (13%) cover a sibling path the earlier fix missed (my count from the chain lists, approximate) |
| New state added by fixes | about 130 state-carrying fields, about 12 locks, about 20 independent generation/identity checks, 5 config switches, 2 wire-protocol additions |
| Mechanisms deleted by fixes | about 40 |
| Net main-source lines from fix commits | about +15,700; fixes are 55–86% of net growth in the legacy files examined |
| Trigger | about 27% cite a production incident or user issue, about 12% a flaky test or CI run; the rest are follow-ups, revived old PRs, or cite no trigger (audit- or review-found) |

### Verdict per subsystem

| | Subsystem | Verdict | State-related fixes | P / L / R / T | Net lines from fixes (share of growth) | State added by fixes | Longest chain | Stated design |
|---|---|---|---|---|---|---|---|---|
| a | Dispatchers | **Holds** | 60 | 21 / 36 / 3 / 0 | +1,563 in live files (82%) | 16 fields, 5 hooks | Shared read/rewind protocol: 11 steps, 4.3 years, 5 fixes in 24 days on ~150 lines | PIP-379 for Key_Shared ordering only |
| b | Managed ledger / cursor | **Holds** | 100 | 20 / 72 / 7 / 1 | +2,557 (55%) | 23 fields, 3 locks | Terminate vs in-flight work: 7 PRs in 66 days; add-failure queue: 7 years | None |
| c | Topic lifecycle | **Holds** | 40 | 16 / 23 / 1 / 0 | +831 | 16 fields, 1 class | Cache-entry identity: 11 steps, 50 months | `CloseFutures` javadoc only |
| d | Java client | **Holds** | 107 | 15 / 91 / 1 / 0 | +2,231 (85%) | ~20 fields, 3 locks, 3 generations | Seek: ~20 fixes, 6.8 years, 10 in the last 46 days | PIP-84: two prose rules |
| e | Topic policies | **Holds** | 19 | 8 / 10 / 1 / 0 | +857 (86%) | ~6 fields, 1 config key, 1 class | Cache-init future: 17 steps, 5 years | None until fix comments in Nov 2026 |
| f | Extensible load manager | **Partly** | 19 | 8 / 10 / 1 / 0 | +528 (67%) | ~6 fields | Shutdown/disable: 8 steps, 31 months | PIP-192 for the bundle protocol |
| g | Transactions | **Partly** | 26 | 9 / 16 / 0 / 1 | +985 | 2 enum states, ~10 fields | Pending-ack init/replay: 9 steps, 4 years | CAS state enums; no lifecycle document |
| k | V5 / scalable topics | **Partly** | 50 | 21 / 27 / 1 / 1 | +6,137 (24% of added lines) | ~35 fields and locks | Producer send across a seal: 8 steps, the whole 6.7-month life of the file | PIP-468 and a normative client spec |

P = principled, L = local patch, R = revert/redo, T = test-only. Sixteen PRs appear in two subsystems, so the rows sum to 421.

### Verdict per sentence of the claim

| Sentence | Rating | Strongest evidence for | Strongest evidence against |
|---|---|---|---|
| "Several parts of the code base have become overly complex." | **Supported** | Lifecycle state is a product of independent flags in every subsystem: nominal combinations of 1,600 to 2.6 million for 5–15 intended states, and the legal combinations are not written down. Fix commits drive most of the growth (dispatchers 82%, client 85%, topic policies 86%). | Part of the complexity is essential to an asynchronous storage system. The classic dispatchers were deleted (#26687, −2,034 lines). The per-bundle ownership protocol is small, explicit and stable. |
| "Because of the complex threading and concurrency model, a lot of corner cases in state handling have never been properly addressed." | **Supported, with a correction** | 69% of fixes are concurrency or lifecycle faults. Known corner cases, several of them data loss, sat as open PRs for 2–4 years (#16647 for 1,559 days, #19352, #20488, #20814, #21767). A periodic "unblock if stuck" watchdog exists for dispatchers. | The model is not complex so much as absent: `ARCHITECTURE.md:63-84` says Pulsar has no documented concurrency model. 31% of fixes are not concurrency faults. Since Sep 2026 these corner cases are being addressed at a high rate, mostly by audit. |
| "In many places it hasn't been made clear what the design principles are and which problem the code is supposed to solve." | **Supported for invariants and threading rules; partly for purpose** | No document states the read protocol, ledger or cursor states, topic lifecycle or client threading. Every "Guarded by" comment found in the dispatchers, managed ledger and client dates from 2026, and all but one were written by a fix. Fix PRs cite earlier PRs, not a design. | Three areas do have a stated design: Key_Shared ordering (PIP-379), bundle ownership (PIP-192, 0 of 19 fixes inside the transition table), scalable topics (PIP-468 plus spec). Feature-level purpose is usually documented in PIPs. |
| "Bug fixing has become a patching activity where each bug gets its own workaround." | **Partly supported** | 68% local patches. Literal workarounds exist: watchdogs, timers, executor hops, a hot-fix sort with a test switch, a 5 × 100 ms retry. The same rule is applied one call site at a time (cache-entry identity at five sites over 50 months; one race fixed at three call sites in three PRs). | 28% of fixes are principled, and the share is rising (22% → 32%). "Has become" implies a worsening trend; the long-run fix rate in the client was a steady 30–55 a year for six years. |
| "The individual issues do get addressed, but every patch adds to the complexity." | **First half supported; second half partly** | About 130 fields and 12 locks added against about 40 mechanisms deleted. No lifecycle flag was removed from `PersistentTopic` by any fix. Principled fixes are additive too: they add the missing concept beside the old mechanism. | "Every" is false: #24741, #26081, #24089, #26132 and #26775 are net deletions, and about 40 mechanisms were removed. Some issues were not addressed for years, and some fixes state what they leave open (#27093). |
| "This isn't sustainable." | **Partly supported** | Fix-on-fix intervals are now days (#24551 → #24569 four days; #26569 → #27763 two days; #21928 → #27062 one day). Code first committed in April 2026 reproduced the same failure classes within a week, and 69% of `ScalableTopicProducer` is growth from fix commits. | The project found and fixed 223 state bugs in three months with deterministic regression tests. Where an explicit state machine exists it has held (bundle states unchanged since 2023-03). The trajectory is unsustainable without a consolidation step, and that step is demonstrably available. |

### Best candidates for a formal model that would have caught merged bugs

1. **Scalable-topic split/merge with controller failover, GC and delete (k).** The protocol is already written as numbered steps (`pip/pip-468.md:264-307`). Counterexamples: #26842, #26850, #26878, #27286, #27687, #27688 and the ten-step "deleted topic comes back" chain.
2. **Managed-ledger add × rollover × terminate (b).** Five ledger states, at most three queued adds, three asynchronous completions in any order. Counterexamples: #26678, #26680, #27018, #25240, and the data-loss bug #16647 that was open for four years.
3. **Dispatcher read lifecycle against a cursor with one waiting-read slot (a).** Four to six actions. Counterexamples: #26174, #27093, #27007, #27197, #27059; a fairness check flags #26236 and #26963.

The cheapest pilot is the topic-policies per-namespace generation record (e): fewer than ten actions, and it reproduces #26132, #26513, #27664, #26025 and #27369, two of which are regressions introduced by fixes. The model with the worst real incident behind it is bundle ownership plus session loss (f): #24478, dual ownership and a lost ledger.

### Three findings that qualify the claim

- **The fix count measures audit effort as much as defect inflow.** 55% of the fixes landed in Sep–Nov 2026, and most of those cite no incident. They are old latent bugs found by reading code, by revived PRs and by a network-fault test harness.
- **An enum alone does not help; a transition function does.** `ServiceUnitState` (table plus one enforcement point plus an exhaustive 98-assertion test) has had no rule change since 2023-03, and the transaction-buffer CAS enums turned a race into a visible failed transition. `HandlerState.setState` (24 unconditional call sites) and `ManagedLedgerImpl.state` (19 write sites) are enums without transition rules, and both sit in the "holds" column.
- **A written protocol did not prevent the pattern in new code.** Scalable topics had PIP-468 from the start and still needed six of its eight generation counters added by fixes. The design covered the happy-path protocol and not the environment: crash, restart, delete, stale callbacks, late listeners. That is the part a model checker explores.

## Method and caveats

- **Data.** `scripts/chains/fixlist.py` lists `[fix]` commits per file set with per-file line counts; `prbody.py` reads PR bodies from `data/merged-all.json` or the commit message; `aggregate.py` re-tallies the section tables. Six parallel workers each read the diffs and PR bodies for one or two subsystems against a shared specification (`scripts/chains/SPEC.md`); I then spot-checked about 50 load-bearing claims (file:line at HEAD, PR titles and dates, quoted PR-body sentences, LOC at both ends of the window, PR open dates) and all held.
- **Classification is judgment.** P/L was assigned from the diff and PR body. About 35 small fixes, mostly client fixes merged before Nov 2025, were classified from the title and diff shape only. A different reader would move some rows between P and L; the split by period and by subsystem is more robust than any single row.
- **"Audit-found" is an inference** from a PR body that cites no incident, issue or CI failure and describes a reasoned interleaving.
- **`[fix]` labels are imperfect.** Some V5 feature completions are labelled `[fix]`; they were classed N and excluded. Fixes that touch a file only incidentally were also classed N (55 in total, plus 96 `PersistentTopic`/`BrokerService` fixes that belong to other slices).
- **Line growth** in older files is inflated by the structured-logging conversion (#25507, #25535), which turns one-line log calls into three to five lines. The "net lines from fixes" figures come from per-commit numstat and are not affected; the LOC-at-HEAD figures are.
- **State-space figures** are products of the listed flags and enum sizes. They are nominal upper bounds that show how much is left to convention, not counts of reachable states.
- **Not done:** review threads were read for only a handful of PRs; no code was executed; subsystems h, i and j were not examined.

---

# Per-subsystem sections

Root-cause codes used in the tables: RC1 close/terminate/delete racing an in-flight operation · RC2 check-then-act across threads or time · RC3 flag, future or state not reset on an error or alternate path · RC4 missing epoch or generation (stale callback acts on a newer incarnation) · RC5 re-entrancy, lock order, deadlock · RC6 executor or thread-hop ordering assumption, blocking on the wrong thread · RC7 accounting drift (permits, counters, buffers) · RC8 plain sequential logic error · RC9 unstated contract between components.

## a. Dispatchers (Shared / Key_Shared / Exclusive-Failover dispatch, broker-side `Consumer` permit and pending-ack accounting)

**Verdict: HOLDS** — with one important qualifier: the Key_Shared *ordering contract* is the one place where a design document states an invariant (PIP-379) and a mechanism was deleted (classic dispatchers, -2034 main lines); everything around it — the pending-read protocol, permit/unacked accounting, the delayed-tracker lifecycle — is an implicit state machine whose rules were written down only retroactively, one fix at a time, and 60% of the state-related fixes are local patches.

Paths are relative to `pulsar-broker/src/main/java/org/apache/pulsar/broker/service/`. Window: 2024-11-30 .. 2026-11-29 (HEAD c790fbed64ce).

| File | LOC at 2024-11-30 | LOC at HEAD | fix commits 24mo | all commits 24mo |
|---|---|---|---|---|
| `persistent/PersistentDispatcherMultipleConsumers.java` | 1524 | 1999 | 31 | 42 |
| `persistent/PersistentStickyKeyDispatcherMultipleConsumers.java` | 725 | 1012 | 11 | 24 |
| `persistent/PersistentDispatcherSingleActiveConsumer.java` | 666 | 671 | 12 | 20 |
| `Consumer.java` | 1264 | 1654 | 14 | 30 |
| `AbstractBaseDispatcher.java` | 436 | 770 | 7 | 17 |
| `AbstractDispatcherSingleActiveConsumer.java` | 341 | 529 | 4 | 6 |
| `DrainingHashesTracker.java` | 352 | 534 | 4 | 8 |
| `AbstractDispatcherMultipleConsumers.java` | 239 | 193 | 3 | 4 |
| `persistent/MessageRedeliveryController.java` | 200 | 218 | 2 | 3 |
| `persistent/RescheduleReadHandler.java` | 116 | 110 | 1 | 2 |
| `persistent/PersistentDispatcherMultipleConsumersClassic.java` | 1374 | deleted (#26687) | 9 | 16 |
| `persistent/PersistentStickyKeyDispatcherMultipleConsumersClassic.java` | 583 | deleted (#26687) | 6 | 11 |

67 distinct `[fix]` commits touch this file set in 24 months (107 commits of any type). By quarter: 2024Q4 1, 2025Q1 11, 2025Q2 0, 2025Q3 3, 2025Q4 2, 2026Q1 1, 2026Q2 8, 2026Q3 10, **2026Q4 31**. Longer view of `[fix]` commits per year on `PersistentDispatcherMultipleConsumers.java`: 2021 4, 2022 12, 2023 5, 2024 8, 2025 6, 2026 24 — the file has never had a quiet year.

### 1. Fix timeline

Classification rule used: **P** when the fix removes the hazard at its root without adding new lifecycle state (atomic operation, captured value, removed mechanism, single place of truth, documented invariant); **L** when it adds a flag/counter/guard/lock/hop/retry/special case next to the symptom. Found-by: `prod` = production report or user issue linked; `ci` = flaky test / CI / perf framework; `—` = no external trigger named in the PR (review- or audit-found, or a follow-up).

| PR | merged | what broke | how fixed | class | RC | found |
|---|---|---|---|---|---|---|
| #23795 | 2025-01-02 | Classic Key_Shared delivery stuck: `recentlyJoinedConsumers` out of order, one unsynchronized reader | sort the map after each add ("hot fix"), copy in getter | L | RC2 | prod |
| #23802 | 2025-01-03 | root cause of the above: join position recorded while a deferred `cursor.rewind` was pending | skip recording when `shouldRewindBeforeReadingOrReplaying`; keeps the sort; adds a public test-only switch to turn the hot fix off | L | RC2 | prod |
| #23854 | 2025-01-16 | deadlock between ack path and topic-stats path in `DrainingHashesTracker` | `synchronized` -> read/write locks, callbacks outside the lock, volatile counters | P | RC5 | prod |
| #23855 | 2025-01-16 | #23384 cancelled replay reads in `cancelPendingRead` on a misreading of `cancelPendingReadRequest` | revert + javadoc | R | RC9 | — |
| #23874 | 2025-01-23 | Key_Shared out-of-order: hash unblocked by an ack while a batch was being filtered | per-batch `alreadyBlockedHashes` set | L | RC2 | prod |
| #23894 | 2025-01-27 | replay reads ignored `dispatcherMaxReadSizeBytes` | apply the same size cap | P | RC8 | prod |
| #23796 | 2025-02-14 | `blockedConsumerOnUnackedMsgs` stale when limit is 1 (regression of #20990) | extra `updateBlockedConsumerOnUnackedMsgs` call on two paths | L | RC3 | prod |
| #24006 | 2025-02-20 | stuck-subscription watchdog fired for correctly blocked consumers | tighten the watchdog condition | L | RC8 | prod |
| #24008 | 2025-02-20 | NPE in a log line when active consumer became null | null check | L | RC2 | — |
| #24012 | 2025-02-25 | PIP-322 rate limiter over-dispatches then pauses | consistent token balance; old limiter restored behind a config switch | R | RC8 | prod |
| #24092 | 2025-03-19 | PIP-379 rewrite lost #7266 behaviour (batch dispatch by permits) | restore formula | R | RC8 | prod |
| #24634 | 2025-09-09 | bug in #23802's sort check: needless sort + ERROR logs | fix loop variables | L | RC8 | — |
| #24736 | 2025-09-12 | Key_Shared stuck: draining-hash entry kept when range returns to original owner | extra `reduceRefCount` on the ADD path | L | RC3 | prod |
| #24741 | 2025-09-18 | recycled `ReadEntriesCtx` reused by two callbacks | remove the recycler, future-based read API (-76 lines) | P | RC4 | prod |
| #24885 | 2025-10-28 | non-persistent `totalAvailablePermits` not reduced on remove | subtract on the other branch | L | RC7 | — |
| #24934 | 2025-11-03 | stack overflow: `addConsumer` recursed while `channelInactive` was half done | retry up to 5 times with a 100 ms delay | L | RC1 | ci |
| #25077 | 2026-01-02 | chunked messages dropped when no consumer is available | send to replay instead of release | L | RC8 | prod |
| #25581 | 2026-04-27 | `unackedMessages` not decremented when the expiry sweep removed pending acks | callback from `removeAllUpTo` | L | RC7 | — |
| #25589 | 2026-04-28 | redeliver racing the sweep of #25581 (counter negative) | atomic `forEachAndClear` / `removeAndGet` | P | RC2 | — |
| #25592 | 2026-04-29 | sweep on the hot read path and racing ack threads | store `remainingUnacked` per entry; move sweep to a `markDeletePositionMoveForward` hook; delete a field | P | RC9 | — |
| #25528 | 2026-05-08 | consumer ack state updated before the ack was persisted | async ack path, state updated on success; two ack methods unified | P | RC2 | — |
| #25681 | 2026-05-08 | delayed tracker accessed outside the dispatcher monitor | `synchronized` on five accessors | L | RC2 | prod |
| #26051 | 2026-06-18 | blocking metadata read on IO thread during migration redirect | async path | P | RC6 | — |
| #26053 | 2026-06-18 | dispatcher close blocked up to 60 s on tracker close | `closeAsync` | P | RC6 | — |
| #25990 | 2026-07-10 | stats threads blocked on the dispatcher monitor (the accessors #25681 synchronized) | un-synchronize, volatile field, mirrored `AtomicLong` counters | L | RC6 | prod |
| #26174 | 2026-07-24 | Failover stuck forever: stale read completion cleared `havePendingRead` of a newer read | `readOpEpoch` generation | P | RC4 | prod |
| #26236 | 2026-07-25 | Key_Shared stall: look-ahead flag consumed the only pending trigger at end of topic | extra condition `cursor.hasMoreEntries()` | L | RC3 | ci |
| #26268 | 2026-08-17 | the condition of #26236 left an out-of-order case stalled | keep position-to-hash map, filter replay by permits (+92/-56) | P | RC3 | — |
| #26289 | 2026-09-10 | permit total drifts negative when a consumer is removed with a queued Flow | `pendingDispatcherFlowPermits` + lock; invariant written down | P | RC2 | prod |
| #26422 | 2026-09-10 | unacked count debited twice on the "never happens" branch of #22270 | move debit inside the guard | L | RC7 | prod |
| #26471 | 2026-09-11 | NPE: last ack races hash reassignment (`reduceRefCount` non-atomic since #23854) | final decrement+remove under write lock, identity check | P | RC2 | — |
| #26482 | 2026-09-13 | non-persistent Failover never sent `ActiveConsumerChange` | send it | L | RC8 | prod |
| #26635 | 2026-09-18 | one slow socket stalls all Key_Shared consumers | remove the wait-for-all-writes barrier | P | RC9 | — |
| #26677 | 2026-09-22 | classic Key_Shared replay queue unbounded (OOM) | apply look-ahead limit (file deleted the same day) | L | RC9 | prod |
| #26810 | 2026-10-01 | rate limiter charged from a thread-local read on another thread | capture values before the hop | P | RC6 | — |
| #26809 | 2026-10-01 | permit total read from a pooled object after handoff | read before the handoff | P | RC6 | — |
| #26797 | 2026-10-07 | consumer stalls: Flow routing vs. unblock, block publication vs. ack | all multi-field transitions under `flowPermitAccountingLock` (+224/-74) | P | RC2 | — |
| #26868 | 2026-10-12 | Key_Shared out-of-order: in-flight replay read vs. older entry added to replay | 3 new fields + 4 lifecycle hooks | L | RC2 | ci |
| #26652 | 2026-10-15 | stale removal removed an `equals`-equal replacement consumer | identity-based membership | P | RC4 | — |
| #26908 | 2026-10-16 | dynamic decrease of `dispatcherMaxReadBatchSize` ignored | cap at read time | L | RC8 | — |
| #26910 | 2026-10-16 | stale redelivery request unblocked a consumer (gap in #26797) | early return when nothing removed | L | RC8 | — |
| #26963 | 2026-10-17 | #26635 left no trigger when the only recipient's socket is blocked | `hasOtherConsumerWithPermits` check | L | RC3 | ci |
| #26190 | 2026-10-18 | compacted read split recomputed against a moving horizon | latch original position | L | RC2 | — |
| #26105 | 2026-10-18 | bucket tracker recovery blocks up to 300 s under the dispatcher monitor | async creation (adds create-future, pending map, backoff) | P | RC6 | prod |
| #27007 | 2026-10-19 | replay read pending at last disconnect dispatched and then re-read (duplicate; known since 2022) | discard any read while rewind pending; rewind in one place | P | RC1 | — |
| #26396 | 2026-10-22 | Shared stalls forever on an orphan chunk / mapping to a removed consumer | clean mapping on remove, special-case orphan chunk | L | RC3 | prod |
| #27109 | 2026-10-27 | replay hash counts corrupted: hook of #25592 runs without the monitor | re-take the monitor for half of the hook | L | RC2 | — |
| #27059 | 2026-10-27 | `havePendingRead` stuck true after a synchronous throw | try/catch around flag-set..submit, "best-effort" recovery | L | RC3 | prod |
| #27022 | 2026-10-28 | rate limit overshoot with batches | scale by avg batch size | L | RC8 | prod |
| #27197 | 2026-10-31 | queued dispatch delivered after reconnect, then rewound (duplicate) | `pendingDispatches` counter, discard stale dispatch | L | RC1 | — |
| #27130 | 2026-11-04 | ML read path threw synchronously after callers counted the read | always fail through the callback | P | RC3 | prod |
| #27199 | 2026-11-05 | clear-backlog waits for the async recovery of #26105 | new hook + two futures | L | RC6 | — |
| #27406 | 2026-11-06 | fully acked batches never leave `pendingAcks` (OOM) | extra cursor check on ack completion | L | RC7 | prod |
| #27093 | 2026-11-06 | Failover skips unacked messages when an old owner's read fails | second generation counter (`activeConsumerGeneration`) | L | RC4 | — |
| #27293 | 2026-11-07 | invalid batch-size metadata stops dispatch | validate and skip | L | RC8 | — |
| #27415 | 2026-11-10 | hook of #25592 not called for replicated-subscription updates | add call site; re-take monitor for the other half | L | RC9 | — |
| #27615 | 2026-11-16 | replay set rejects entry ids >= 2^32, overflow in prefix removal | 64-bit keyed bitmap | P | RC8 | prod |
| #27618 | 2026-11-16 | deadlock (pending-acks lock vs. dispatcher monitor) with unblocking interval 0 | executor hop | L | RC5 | — |
| #27660 | 2026-11-24 | one consumer's exception aborts notification loop | per-consumer try/catch | L | RC8 | — |
| #27666 | 2026-11-24 | delayed position lost when backlog clear races tracker creation | `delayedDeliveryTrackerClearPending` flag | L | RC2 | — |

N (not state related, 7): #23671 stats label, #25558 log level, #26928 rate stats, #23353 backlog stat (adds a volatile stats flag), #22021 typo, #27178 checkstyle, #27595 logging.

**Counts (67):** P 21, L 36, T 0, R 3, N 7. Of the 60 state-related fixes: P 35%, L 60%, R 5%.
**Root causes (60):** RC1 3, RC2 14, RC3 8, RC4 4, RC5 2, RC6 7, RC7 4, RC8 13, RC9 5. Concurrency/lifecycle causes (RC1-RC7) are 42 of 60.
**How found:** 26 production/user-issue linked, 4 CI/flaky/perf-framework, 30 with no external trigger. In the 2026Q4 surge (26 state-related fixes) 17 have no external trigger, 2 are CI/perf-framework and 7 are issue-linked: about two thirds of the surge is audit- or review-found, and many of those bugs were old (#27007 fixes the race reported in 2022; #26236 fixes a test flaky since #21554).

### 2. Fix-on-fix lineage

**Chain A — pending-read / rewind / queued-dispatch protocol of the Shared dispatcher** (same methods, `git log -L` on `readEntriesComplete`, `internalReadMoreEntries`, `handleSendingMessagesAndReadingMore`):
#16603 (2022-07, feature: dispatch on subscription thread) -> #16812 (adds `sendInProgress`, duplicates) -> #16968 (StackOverflow) -> #17018 ("restore some behavior" after #16968) -> #18315 (stuck) -> #23384 (2024-10, cancel replay read too) -> **#23855 (revert, "there was a misunderstanding")** -> #26868 (adds `onReadStarted/onDispatchQueued/onReadEnded`, makes `cancelPendingRead` synchronized) -> #27007 (rewind in one place; must keep #26868's hooks "balanced") -> #27059 (try/catch; reorders `readEntriesFailed`) -> #27197 (adds `pendingDispatches`, `onDispatchDiscarded`; closes "the queued-dispatch limitation recorded in #27007 and #26868") -> #27130 (ML side of #27059).
First fix to last: 2022-07-28 .. 2026-11-04, 4.3 years; five fixes on the same ~150 lines in the last 24 days of that span. `checkAndUnblockIfStuck` (#9789, 2021), a periodic watchdog that re-issues reads on a "stuck" dispatcher, belongs to this chain and was itself patched (#24006).

**Chain A' — the same protocol in the single-active dispatcher:** #26174 (2026-07-24, `readOpEpoch`) -> #27093 (2026-11-06, `activeConsumerGeneration`). The read callback is now guarded by three independent generations (client `consumerEpoch`, `readOpEpoch`, `activeConsumerGeneration`; `PersistentDispatcherSingleActiveConsumer.java:182,241,523,554`). #27093's own description says it "does not claim to fix every independently created orphan `waitingReadOp` state".

**Chain B — pending-ack / unacked sweep** (same 15 lines, verified by diff):
#25581 (2026-04-27, decrement on sweep) -> #25589 (04-28, race with that sweep) -> #25592 (04-29, move sweep out of `synchronized readMoreEntries` into an unsynchronized hook that callers must remember to invoke) -> #25624 (04-30, backlog-quota eviction forgot the hook) -> #27109 (10-27, the hook lost the monitor: re-add it for the replay queue) -> #27415 (11-10, replicated subscriptions forgot the hook; re-add the monitor for the consumer loop too) -> #27416 (11-11, expiry failure path forgot the hook). Related: #27406 (entries with `remainingUnacked == 0` never removed). 6.5 months, 7-8 PRs. #27415 and #27416 state it directly: "Before #25592, the pending acks sweep in `readMoreEntries` released these entries." The hook's javadoc (`Dispatcher.java:150-160`) defines the invariant as a list of call sites.

**Chain C — permits and consumer membership:** #22270 (2024-03, "never happens" defensive branch, still at `PersistentDispatcherMultipleConsumers.java:301-315`) -> #26289 (permit drift) -> #26422 (double debit on that defensive branch) -> #26652 (follow-up to both: identity, not `equals`) ; #26289 -> #26797 (reuses its lock for block/unblock) -> #26910 (follow-up to #26797, 9 days). 2.6 years from #22270; 5 weeks for the 2026 part.

**Chain D — Key_Shared after the PIP-379 rewrite:**
- `DrainingHashesTracker`: #23854 (deadlock: monitor -> RW locks, splitting lookup/decrement/remove) -> #24736 (new `reduceRefCount` caller) -> #26471 (NPE because those steps are no longer atomic). 20 months.
- Look-ahead: #26236 -> #26268 ("PR #26236 deliberately kept look-ahead enabled ... that loop brake can cause ..."). 23 days.
- Write backpressure: #26630 (improve) -> #26635 -> #26963 ("exposes a gap in #26635"). 30 days.
- Ordering: #23874 -> #26868 -> #27109; lock order: #16660 (2022) -> #23854 -> #27618.
First post-rewrite fix 2025-01-16, last 2026-11-16: 22 months, 11 fixes. Before the rewrite the same class took 3-12 Key_Shared fixes per year from 2020 (#7105/#7106 onward), so the rewrite did not lower the fix rate; it changed what the fixes are about (see section 4).

**Chain E — Classic `recentlyJoinedConsumers`:** #23795 (sort as hot fix) -> #23802 (next day: root cause, hot fix kept, public boolean added so a test can disable it) -> #24634 (8 months: bug in the hot fix) -> #26677 -> ended by deletion in #26687.

**Chain F — delayed tracker under the dispatcher monitor:** #25681 (add `synchronized` to 5 accessors) -> #25990 (63 days later: remove it from 3 of them, stats threads were blocked) -> #26053 -> #26105 (async creation) -> #27199 ("Follow-up to #26105") -> #27666 (race in #27199's path, "found in review"). 6.5 months; leaves six tracker-lifecycle fields in the dispatcher.

### 3. Implicit state machine

Shared / Key_Shared read lifecycle (`persistent/PersistentDispatcherMultipleConsumers.java` unless noted):

| field | type | guard | line | writers |
|---|---|---|---|---|
| `havePendingRead` | volatile boolean | monitor for writes; read lock-free by watchdog/stats | 121 | `internalReadMoreEntries` 490, `handleReadSchedulingFailure` 525, `cancelPendingRead` 801, `readEntriesComplete` 831, `readEntriesFailed` 1186 |
| `havePendingReplayRead` | volatile boolean | same | 122 | 449, 531, 833, 1188 |
| `shouldRewindBeforeReadingOrReplaying` | boolean | monitor | 124 | `addConsumer` 221/224, `internalReadMoreEntries` 413 |
| `sendInProgress` | boolean | monitor | 126 | 932, 936 |
| `pendingDispatches` | int | monitor (added by #27197) | 128 | 874, 900 |
| `readMoreEntriesState` | AtomicInteger {IDLE, RUNNING, RUNNING_REQUESTED} | CAS (added by #26539) | `AbstractPersistentDispatcherMultipleConsumers.java:39` | `readMoreEntries` |
| `readMoreEntriesAsyncRequested`, `isRescheduleReadInProgress` | AtomicBoolean | CAS | 159, 158 | 385-387, 652-657 |
| `blockedDispatcherOnUnackedMsgs`, `blockedDispatcherOnCursorDataCanNotFullyPersist` | volatile int | CAS | 152, 151 | ack, flow and stats threads |
| `totalAvailablePermits`, `totalUnackedMessages` | volatile int | monitor / field updater (mixed) | 133, 140 | dispatch, flow, remove, ack |
| `isClosed`, `closeFuture` | volatile int / future | none / monitor | `AbstractDispatcherMultipleConsumers.java:48`, 97 | `close` 754, `reset` 819, `disconnectAllConsumers` 785 |
| `delayedDeliveryTracker`, `...CreateFuture`, `...RecoverySkipFuture`, `...CreateFailureFuture`, `messagesPendingDelayedDeliveryTracker`, `delayedDeliveryTrackerClearPending`, `readPausedByDelayTracker` | volatile Optional, futures, map, booleans | monitor (mostly) | 101, 104, 106, 107, 109, 112, 115 | dispatch thread, tracker callbacks, admin clear |
| `skipNextReplayToTriggerLookAhead`, `replayAdditions`, `replayReadsInFlight`, `replayDispatchesQueued` | boolean, map, int, int | monitor | `persistent/PersistentStickyKeyDispatcherMultipleConsumers.java:77,155,160,162` | dispatch, remove-consumer, read callbacks |
| draining hashes: map, per-entry `refCount`/`blockedCount`, `batchLevel`, `unblockedWhileBatching` | map + volatile ints | tracker RW lock / CAS | `DrainingHashesTracker.java:52,70,71,54,55` | ack threads, dispatch, add/remove consumer |
| `maxReadOpCounter` | AtomicLong (UNSET / NO_PENDING_READ / op count) | CAS | `persistent/RescheduleReadHandler.java:38` | ack threads, timer |

Exclusive/Failover: `havePendingRead` (`persistent/PersistentDispatcherSingleActiveConsumer.java:77`), `readOpEpoch` (:82), `readOnActiveConsumerTask` (:86), `isRescheduleReadInProgress` (:69), `activeConsumer` and `activeConsumerGeneration` (`AbstractDispatcherSingleActiveConsumer.java:59,62`), `isClosed` (:76), `closeFuture` (:66), `isFirstRead` (:78), plus `Consumer.consumerEpoch` (`Consumer.java:176`).

Per consumer (`Consumer.java`): `messagePermits` (:119, atomic), `pendingDispatcherFlowPermits` (:135, `flowPermitAccountingLock` :134), `permitsReceivedWhileConsumerBlocked` (:141, atomic), `unackedMessages` (:153, atomic), `blockedConsumerOnUnackedMsgs` (:154, volatile), `pendingAcks` (:143, own RW lock). Persistent Shared/Key_Shared take the lock; Exclusive, Failover and non-persistent keep a lock-free copy of the same logic (`Consumer.java:993-1020`, `1050-1062`).

Every dispatcher also mirrors state owned elsewhere: the cursor's waiting read op and pending-read counter, the consumer's connection liveness and writability, `topic.isTransferring()`.

**Which combinations are legal? It cannot be told from the code or any document.** Examples: `havePendingRead && havePendingReplayRead` is reachable (a replay may start while a normal read waits) but the reverse order is blocked by `calculateToRead` (:699) — the asymmetry is only implied by a comment at :1246-1249. Whether `sendInProgress` may coexist with a pending read, or `isClosed` with a pending read, is nowhere stated; `close()` (:754) sets `isClosed` without the monitor and `reset()` (:819) clears it again. `handleReadSchedulingFailure` documents itself as "best-effort" (:518-521), and `onReadStarted` in the Key_Shared dispatcher resets its counters defensively "also if a path that ends it didn't say so" (`PersistentStickyKeyDispatcherMultipleConsumers.java:169-173`), i.e. the code does not trust its own pairing.

State-space estimate, Shared read lifecycle: 12 independent booleans (two pending flags, rewind, send, queued dispatch, closed, close-requested, two blocked flags, delay pause, two conflation flags) x 3 conflation states x about 6 tracker-creation states is roughly 70,000 combinations; Key_Shared multiplies by 8 before counting per-hash draining state. The states that are meant to exist number about ten: no consumers; idle (no permits); normal read waiting at tail; normal read in flight; replay read in flight (alone or beside a waiting normal read); dispatch queued/running; rewind pending; blocked on unacked or on ack-state persistence; paused by the delay tracker; closed. The single-active dispatcher needs about five.

### 4. Stated design

- **Key_Shared ordering: yes.** `pip/pip-379.md:69-73` states the invariant ("messages with the same key are delivered and allowed to be in an unacknowledged state to only one consumer at a time"), and `pip/pip-379.md:287-366` discusses the send-time race. `DrainingHashesTracker.java:39-46` documents its deadlock-avoidance strategy. PIP-379 does not specify the liveness side (when a blocked hash must be re-read) or the lock order between the dispatcher monitor, `PendingAcksMap` and the tracker; the Key_Shared fixes since are mostly on exactly those (#26236, #26268, #26635, #26963, #23854, #27618). Fix PRs name PIP-379 as the affected implementation (#23854, #23874, #26236) but none argues from its invariant text; #26868 restates the ordering requirement in its own words.
- **Pending-read protocol, rewind, queued dispatch: no document.** There is no PIP, class javadoc or comment block describing the read lifecycle of either dispatcher family. `ManagedCursor.cancelPendingReadRequest` got its clarifying javadoc from the revert #23855.
- **Permit / unacked accounting: no document before the fixes.** The conservation rule now appears in comments written by the fix PRs: `Consumer.java:120-133` and `:1103-1117` (#26289, #26797), `PersistentDispatcherMultipleConsumers.java:289-290` (#26289), `:733-737` (#27109, #27415). `git blame` on every "Guarded by" comment in the dispatcher classes points at a 2026 fix commit (#26105, #26174, #26868, #27093, #27197, #27199, #27666).
- **Project level:** `ARCHITECTURE.md:63-84` says outright that Pulsar has no documented concurrency model.
- **Tests:** scenario replays. The 2026 fixes add deterministic interleaving tests (manual executors, held futures) and, for #26797, pause-point hooks placed in production code (`Consumer.java:1038`, `:1184`). No property-based, model-based or systematic concurrency testing library is used anywhere in the repository (no jqwik/jcstress/Lincheck/Fray dependency). The one invariant-checking test in this area is `PendingAcksLedgerMapTest` (`checkInvariants()` on a data structure). The performance testing framework's `network/silent-client-disconnect` scenario does check per-key ordering end to end and found #26868.

### 5. Net complexity effect

- Fix commits on this file set: +2662 / -1037 (net +1625). All commits: +4060 / -4111 (net -51) — the classic deletion (#26687, -2034 main lines, two feature flags `subscription{Shared,KeyShared}UseClassicPersistentImplementation` removed) offsets everything else.
- Surviving files only: fixes +2490 / -927 (net +1563) out of +1906 net from all commits, so **82% of the growth of the live dispatcher code came from `[fix]` commits**. Live code grew from 5863 to 7690 lines (+31%); with the classic files the footprint is flat (7820 -> 7690).
- `synchronized` occurrences, 2024-11-30 -> HEAD: `PersistentDispatcherMultipleConsumers` 25 -> 33, `PersistentStickyKeyDispatcherMultipleConsumers` 6 -> 16, `PersistentDispatcherSingleActiveConsumer` 7 -> 11, `Consumer` 0 -> 6.
- New lifecycle fields introduced by fixes (all at HEAD): `pendingDispatches` (#27197, PDMC:128); `replayAdditions`, `replayReadsInFlight`, `replayDispatchesQueued` (#26868, sticky:155-162); `readOpEpoch` (#26174, single:82); `activeConsumerGeneration` (#27093, abstract single:62); `pendingDispatcherFlowPermits` + `flowPermitAccountingLock` (#26289/#26797, Consumer:134-135); `delayedDeliveryTrackerCreateFuture`, `messagesPendingDelayedDeliveryTracker` (#26105), `...RecoverySkipFuture`, `...CreateFailureFuture` (#27199), `delayedDeliveryTrackerClearPending` (#27666), `readPausedByDelayTracker` (#23353) (PDMC:104-115); `MAX_RETRY_COUNT_FOR_ADD_CONSUMER_RACE` (#24934). New hooks: `onReadStarted/onDispatchQueued/onDispatchDiscarded/onReadEnded` (#26868, #27197), `markDeletePositionMoveForward` (#25592). New config switch: the old dispatch rate limiter behind a factory setting (#24012). Sixteen fields, five hooks, one switch.
- Mechanisms deleted by fixes: the `ReadEntriesCtx` recycler (#24741); the per-read pending-ack sweep and `lastMarkDeletePositionBeforeReadMoreEntries` (#25592 — which then needed four follow-ups); the wait-for-all-writes barrier (#26635); the duplicated `individualAckNormal/WithTransaction` (#25528); rate-limiter consistency options (#24012). Deleted by a non-fix PR: both classic dispatchers (#26687).

### 6. Verifiability candidates

| # | property | violated by |
|---|---|---|
| S1 | Read mirror: `havePendingRead` is true iff the cursor holds exactly one read op issued by this dispatcher incarnation; a completion applies only to the read that set the flag | #26174, #27059, #27130, #27093, #23384/#23855 |
| L1 | Progress: backlog (or replay/due-delayed entries) exists, and some consumer is connected, unblocked, writable with permits, and not hash-blocked => a read is eventually issued without any further external event | #26174, #27059, #26236, #26268, #26635, #26963, #24736, #26396, #26797, #23795/#23802 (and the reason the #9789 watchdog exists) |
| S2 | Conservation: under the monitor `totalAvailablePermits == sum(messagePermits - pendingDispatcherFlowPermits)`; `consumer.unackedMessages == sum(remainingUnacked in pendingAcks)`; `totalUnackedMessages == sum(consumer.unackedMessages)`; no entry at or before mark-delete stays in `pendingAcks` | #26289, #26809, #24885, #25581, #25589, #26422, #26652, #27406, #25624, #27415, #27416, #23796 |
| S3 | Key_Shared order (PIP-379): an entry of hash H is not sent to C while an older entry of H is unacked on another consumer or waits in the replay queue | #23874, #26868, #27109 (liveness side), #23795 (classic) |
| S4 | Consumer-generation safety: an entry read for a previous consumer generation is neither delivered twice (dispatched and re-read by the rewind) nor skipped | #27007, #27197, #27093, #16812 |
| S5 | Lock order: dispatcher monitor -> pending-acks lock -> draining-hashes lock; no call-out while holding the last two | #23854, #27618, #16660 |

Amenability:
- **(i) explicit state enum + transition function — high for the read lifecycle.** Single-active: `Idle | ReadScheduled(delay) | ReadPending(readId, consumerGen) | Closed` would replace `havePendingRead`, `readOpEpoch`, `activeConsumerGeneration`, `readOnActiveConsumerTask` and make #26174/#27093 unrepresentable. Shared: two read slots, a dispatch queue and a "generation" for the consumer set would replace `havePendingRead`, `havePendingReplayRead`, `shouldRewindBeforeReadingOrReplaying`, `sendInProgress`, `pendingDispatches` and the Key_Shared replay counters. #26539 already did this for the conflation flag with three named states. Medium for permit accounting (it is counters, not states).
- **(ii) small executable model — high.** S1/S4 for the single-active dispatcher need four actions (issue read, complete/fail read, redeliver, change active consumer) and a cursor with one waiting-op slot; #26174 is a 4-step counterexample, #27093 a 5-step one, #27007/#27197 are 5-6 steps in the Shared model. S2 for #26289 and both races of #26797 is two threads over four integers and one boolean. S3 needs two consumers, two hashes, a replay queue and one in-flight read: #23874 and #26868 are reachable in under ten steps. L1 is a standard fairness property over the same models and would flag #26236/#26963-style lost triggers.
- **(iii) stateful property-based testing against a model — high for the sequential defects.** `Consumer` + `PendingAcksMap` + dispatcher counters against a trivial reference (sets and sums) with random flow/send/ack/partial-ack/redeliver/expire/remove sequences would have caught #25581, #26422, #27406, #24885, #26910, #23796 and, with every mark-delete source as a generator action, the call-site gaps #25624, #27415, #27416. `MessageRedeliveryController` and the sort in #24634/#27615 are equally direct. It does not catch the pure interleaving bugs.
- **(iv) deterministic concurrency testing of the real code — medium overall, high for the leaf classes.** `DrainingHashesTracker`, `PendingAcksMap` and `RescheduleReadHandler` are small lock/CAS classes suited to a linearizability or schedule-exploring tool (#23854, #26471, #27618). The dispatchers themselves depend on Netty event loops, scheduled backoff timers, the cursor and five lock types; the recent tests show they can be driven with manual executors, but a systematic scheduler would need the executor and timer to be injected consistently.

### Evidence for / against the claim in this subsystem

**For**
- The same lines were fixed repeatedly, each time by adding state: five fixes in 24 days on the Shared read callbacks (#26868, #27007, #27059, #27197, #27130) after earlier rounds in 2022 and a fix-then-revert in 2024-25 (#23384, #23855); three generations now guard one Failover read callback (#26174, #27093, plus `consumerEpoch`).
- A cleanup that removed a catch-all sweep (#25592) moved an invariant into "every caller must remember the hook" and dropped a lock; it needed #25624, #27109, #27415, #27416 over six months, and the hook's javadoc enumerates callers (`Dispatcher.java:150-160`).
- A lock was added to fix a race and removed two months later because it blocked stats threads (#25681 -> #25990); a deadlock fix traded atomicity for lock granularity and resurfaced as an NPE race 20 months later (#23854 -> #26471).
- Workarounds are visible in the code: a periodic "unblock if stuck" watchdog (#9789, patched by #24006); a hot-fix sort with a public switch to disable it in tests (#23795/#23802/#24634); a "never happens" defensive branch that later double-counted (#22270 -> #26422); a 5 x 100 ms retry for a close race (#24934); "best-effort" recovery (`PersistentDispatcherMultipleConsumers.java:518`).
- No design statement exists for the read protocol or permit accounting; the legal flag combinations cannot be derived; every "Guarded by" / invariant comment was added by a 2026 fix. 82% of the growth of the live code is from fix commits, with 16 new lifecycle fields.
- Fix PRs record what they leave open (#27093 orphan `waitingReadOp`; #27007/#26868 queued dispatch, closed by #27197; #25528 abort accounting).

**Against**
- Key_Shared ordering has a stated invariant (`pip/pip-379.md:69-73`), and the rewrite made it possible to delete the previous mechanism and two feature flags (#26687, -2034 main lines); total footprint of the file set is flat over 24 months.
- 21 of 60 state-related fixes are principled and several delete mechanisms (#24741, #26635, #25592, #25528, #26268); #26289, #26797 and #26471 introduce a proper synchronization boundary and write the invariant next to it.
- An explicit three-state machine was introduced where it was cheap (#26539), and fixes since #26174 use generations rather than timing guards — the direction of recent work is toward explicit identity.
- The 2026 fixes come with exact interleavings and deterministic regression tests, and about two thirds of the 2026Q4 surge was found proactively rather than through incidents; fix-on-fix gaps in 2026 are days to weeks, which is follow-through, not neglect.
- 13 of 60 fixes are plain sequential logic errors (RC8) that would occur under any concurrency model.

---

## b. ManagedLedgerImpl / ManagedCursorImpl / OpAddEntry (managed-ledger write, read and cursor state)

**Verdict: HOLDS** — 72 of the 99 state-relevant fixes in 24 months are local patches, at least 12 of them repair an earlier fix, three lifecycle enums have each grown a shadow layer of side flags, and no document states the legal states or the threading rules; the counter-evidence is real but recent: about 20 principled fixes, most merged in Sep–Nov 2026.

Paths below are relative to `managed-ledger/src/main/java/org/apache/bookkeeper/mledger/impl/`. Line numbers are at HEAD `c790fbed64ce`.

| File | LOC at HEAD | LOC 24 months ago | fix commits (24 mo) | all commits (24 mo) | net lines from fixes / from all |
|---|---|---|---|---|---|
| `ManagedLedgerImpl.java` | 7333 | 4623 | 58 | 103 | +1323 / +2710 |
| `ManagedCursorImpl.java` | 5347 | 3834 | 49 | 84 | +1029 / +1513 |
| `OpAddEntry.java` | 477 | 416 | 8 | 15 | +41 / +61 |
| `OpReadEntry.java` | 509 | 219 | 6 | 16 | +107 / +290 |
| `NonDurableCursorImpl.java` | 166 | – | 4 | 6 | +12 / +15 |
| `ReadOnlyManagedLedgerImpl.java` | 218 | – | 3 | 8 | +34 / +45 |
| **Set (deduplicated)** | 14050 | – | **104** | 168 | **+2557 / +4645** |

Fix rate is not steady: 48 fixes in the 21 months to Aug 2026 (about 2 a month), then 10 in Sep, 23 in Oct and 23 in Nov 2026. Six of the Oct 2026 fixes are revived PRs first opened 2 to 4 years earlier (see section 2, chain G).

### 1. Fix timeline

Class: P principled, L local patch, R revert/redo, T test-only, N not state related. "Found" is taken from the PR body: prod = production report or heap dump, flaky = CI failure, issue = linked GitHub issue, old = revived PR opened more than 2 years earlier, review = found while reviewing another PR, perf = performance-framework run, – = not stated.

| PR | merged | what broke | how fixed | class | RC | found |
|---|---|---|---|---|---|---|
| #23683 | 2024-12-08 | payload-processor exception swallowed by executor, add never completes | catch and fail the op | L | RC3 | – |
| #21210 | 2024-12-16 | mark-delete cannot pass lost entries with `autoSkipNonRecoverableData` | new `skipNonRecoverableEntries` that acks the lost range under the write lock | L | RC9 | prod |
| #23772 | 2024-12-25 | create-ledger timeout completes the ctx future, real completion then ignored, topic load hangs | extra `|| rc == Timeout` condition | L | RC3 | prod |
| #23615 | 2024-12-31 | closed cursor keeps retrying metadata persist | `state == Closed` check in persist path | L | RC1 | prod |
| #23817 | 2025-01-08 | #23683 left the failed op in `pendingAddEntries`, next write fails | remove it from the queue | L | RC3 | – |
| #23833 | 2025-01-14 | NPE in mark-delete with batch-index ack | `BitSetRecyclable` replaced by `BitSet`, recycle calls removed | P | RC8 | flaky |
| #23759 | 2025-01-20 | cursor metadata unreadable after toggling a config | new switch `managedLedgerPersistIndividualAckAsLongArray` | L | RC9 | prod |
| #23951 | 2025-02-11 | non-durable cursor backlog wrong when trim races creation | reorder inside lock | L | RC2 | – |
| #24055 | 2025-03-07 | negative estimated entry count (regression of #23931) | negative check | L | RC8 | – |
| #24063 | 2025-03-13 | reloaded terminated topic has `currentLedger == null`, delete stuck in `FencedForDeletion` | keep handle on recovery | L | RC9 | prod |
| #24089 | 2025-03-20 | #24055 incomplete, NPE for read-only ledger | rewrite estimation, 48 lines removed | R | RC8 | – |
| #24338 | 2025-05-23 | `individualDeletedMessages` read without lock | add lock | L | RC2 | – |
| #24384 | 2025-06-09 | #24381 released non-offloaded handles | revert that behaviour | R | RC8 | – |
| #24406 | 2025-06-13 | empty ack-set ignored when batch-index ack disabled (transactions rely on it) | special case | L | RC9 | – |
| #24405 | 2025-06-17 | `cursor.delete` callback fired twice | skip one path | L | RC3 | – |
| #24432 | 2025-06-21 | stale cached BK handle used after offload trim | evict on trim | L | RC4 | – |
| #24515 | 2025-07-19 | read never completes on empty batch (NPE) | removed `lastPosition` argument, one completion path | P | RC3 | issue |
| #24506 | 2025-07-23 | add-op counter incremented twice | drop one increment | L | RC7 | – |
| #24522 | 2025-07-24 | #23683/#23817 allow message loss or reordering | new `interceptorException` flag fails adds until unfenced | L | RC3 | – |
| #24551 | 2025-07-25 | same cursor queued thousands of times in `waitingCursors`; recycled `OpReadEntry` reused | `pendingReadOpMutex` + `DelayCheckForNewEntriesTask` with its own 4-state enum | L | RC4 | prod |
| #24554 | 2025-07-25 | topic delete fails on `CursorAlreadyClosedException` | ignore the exception | L | RC1 | – |
| #24569 | 2025-07-29 | #24551 causes infinite recursion in `cancelPendingReadRequest` | remove mutex and task; CAS; closed states made absorbing (`changeStateIfNotClosed`); `Deleting/Deleted/DeletingFailed` states | R | RC5 | flaky |
| #24643 | 2025-08-20 | duplicate non-durable cursor creation | double-check in lock | L | RC2 | – |
| #24722 | 2025-09-16 | owner race: negative backlog, acks of non-existent entries | `ledgerRecheckInProgress` recheck of LAC | L | RC4 | prod |
| #24741 | 2025-09-18 | recyclable `ReadEntriesCtx` recycled twice | future-based read API, ctx class removed | P | RC4 | issue |
| #24738 | 2025-09-19 | non-durable cursor skips first entry while add in flight | snapshot `lastConfirmedEntry` once | L | RC2 | issue |
| #24855 | 2025-10-15 | trim uses in-memory mark-delete, cursor points at deleted ledger after reload | use persistent position (2 lines) | L | RC2 | prod |
| #24852 | 2025-10-17 | `getNumberOfEntries` counts deleted ledger | bound check | L | RC8 | prod |
| #24938 | 2025-11-17 | backlog off by one for entry id -1 | fix count | L | RC8 | – |
| #25016 | 2025-11-27 | entry leak with custom ManagedLedger (regression of #24606) | release | L | RC7 | – |
| #25037 | 2025-12-05 | #24938 produced too-large backlog | fix the fix | R | RC8 | – |
| #25047 | 2025-12-15 | backlog wrong with mixed ack types | reset state moved into `alignAcknowledgeStatusAfterPersisted` runnable | L | RC7 | – |
| #25087 | 2025-12-17 | trim advanced cursor in memory only | call `asyncMarkDelete` from trim | L | RC9 | prod |
| #25089 | 2026-01-02 | backlog size ignores individual acks | subtract estimate | L | RC8 | – |
| #25119 | 2026-01-04 | compaction horizon reset when phase two interrupted by close | special case for `__compaction` cursor | L | RC1 | issue |
| #25110 | 2026-01-12 | #25087 mark-deletes an already deleted position; undoes #24855's choice | snapshot, compare, return future | R | RC2 | review |
| #25148 | 2026-01-16 | offload read handle closed during reset | retry | L | RC1 | prod |
| #25165 | 2026-02-06 | `asyncDelete` overwrites newer mark-delete properties | pass `null` | L | RC2 | – |
| #25434 | 2026-03-30 | concurrent property update lost (regression of #22411) | read version first | L | RC2 | flaky |
| #25240 | 2026-05-14 | `pendingAddEntries` never drained in Fenced/Closed | state checks in rollover callback, clear on fence | L | RC1 | – |
| #25796 | 2026-05-18 | same race as #25165 in `advanceCursorsIfNecessary` | pass `null` | L | RC2 | – |
| #25862 | 2026-05-25 | same race as #25165 in compaction cursor reset | pass `null` | L | RC2 | – |
| #26184 | 2026-07-21 | `IllegalArgumentException` in backlog-size estimate | validity guard | L | RC2 | prod |
| #26227 | 2026-07-23 | ledger properties dropped on `ledgerClosed` | copy properties | L | RC8 | – |
| #26228 | 2026-07-24 | stale `LedgerInfo` overwrites entries/size after concurrent close | merge instead of put | L | RC2 | – |
| #26299 | 2026-08-10 | read loop stalls on large deleted range | skip by range lookup | P | RC8 | – |
| #26081 | 2026-09-07 | only last read callback tracked for timeout | single field replaced by map (net −59) | P | RC3 | – |
| #26509 | 2026-09-09 | ledger properties dropped on recovery | preserve | L | RC8 | – |
| #26474 | 2026-09-09 | batch-ack indexes lost on metadata-store recovery path | restore them | L | RC8 | – |
| #26512 | 2026-09-11 | cursor properties wiped on unreadable cursor ledger | preserve | L | RC8 | issue |
| #26570 | 2026-09-14 | deadlock: cursor write lock vs `pendingMarkDeleteOps` (path added by #21210) | lock removed, order stated | P | RC5 | – |
| #26585 | 2026-09-16 | 280k leaked write handles after add failures | close failed ledger | L | RC7 | prod |
| #26647 | 2026-09-20 | #26184's guard rejects a valid state | recognise `currentLedger:-1` | R | RC2 | – |
| #26678 | 2026-09-22 | in-flight adds never completed after terminate, topic fenced forever | `Terminated` branch in `ledgerClosed` | L | RC1 | – |
| #26680 | 2026-09-25 | terminate during rollover reopens ledger, entries written past terminated position | `Terminated` check at 5 callback sites | L | RC1 | – |
| #26746 | 2026-09-30 | shadow ledger deletes source data on some paths | ownership made a persistent property, all paths | P | RC9 | – |
| #26765 | 2026-10-16 | partial batch ack not persisted on flush | set dirty on that path | L | RC3 | issue |
| #26901 | 2026-10-16 | handover batch exceeds byte limit (new feature #26717) | check before dequeue | L | RC8 | – |
| #26944 | 2026-10-16 | close and mark-delete share `reusablePositionInfo` | serialize under monitor | L | RC2 | issue |
| #25244 | 2026-10-17 | `lastActive` reset on every load | persist it, new `idlePersisted` flag | L | RC9 | – |
| #26742 | 2026-10-17 | delete retry completes a new future, original hangs | pass original | L | RC3 | – |
| #26866 | 2026-10-17 | isolated broker keeps serving a fenced ledger | fence at once, `ledgerRecheckHandle` | L | RC9 | perf |
| #25955 | 2026-10-18 | last ledger of terminated topic never offloaded | refresh info, trigger offload | L | RC9 | issue |
| #20488 | 2026-10-20 | skip/getNthEntry read mark-delete twice | one snapshot under lock | P | RC2 | old |
| #27018 | 2026-10-21 | add after terminate failed before earlier in-flight adds, duplicates | queue behind them, drain hook in `OpAddEntry.run`, executor hop | L | RC6 | flaky |
| #26998 | 2026-10-21 | cumulative ack overwrote individual batch acks | same lock, AND-merge | P | RC2 | – |
| #26305 | 2026-10-22 | reset dropped when ack queued behind it (since #25047) | `resetsCursor` flag | L | RC9 | issue |
| #26553 | 2026-10-22 | persistable check ignores batch-index cap | extend check | L | RC8 | issue |
| #23470 | 2026-10-22 | timed-out initialization keeps running | `initializationAbandoned` flag | L | RC4 | old |
| #22803 | 2026-10-23 | replay moves read position non-atomically | CAS | P | RC2 | old |
| #27056 | 2026-10-23 | timeout check touches recycled op from scheduler thread | run on ledger executor | P | RC6 | – |
| #20814 | 2026-10-23 | trim while cursors lazily recovering | `failedLazyRecoveryCursors` set blocks trim | L | RC9 | old |
| #27060 | 2026-10-23 | lazily recovered cursor double-counts backlog | adjust counter | L | RC7 | – |
| #19352 | 2026-10-23 | cursor created during add starts one ahead | `StampedLock` over (position, counter) | P | RC2 | old |
| #16647 | 2026-10-24 | late ledger creation replaces current ledger, acked entries lost | `ledgerCreationGeneration` epoch | P | RC4 | old |
| #27109 | 2026-10-27 | replay hash counts race with mark-delete cleanup | take dispatcher monitor | L | RC2 | – |
| #27107 | 2026-10-27 | `isActive` flag and container registration diverge | new `activityLock` | L | RC2 | – |
| #27205 | 2026-10-31 | activation installs stale position snapshot | serialize with container monitor | L | RC2 | review |
| #27212 | 2026-11-02 | #23470 left abandoned instance resources | track until settled | L | RC1 | – |
| #27290 | 2026-11-02 | automatic-offload promise never completes on throw | catch on 3 paths | L | RC3 | – |
| #27147 | 2026-11-03 | cached read handle has stale ensemble | retry, `readHandlesReleased` flag | L | RC4 | perf |
| #27130 | 2026-11-04 | synchronous throw leaves `pendingReadOps > 0` for hours | all failures through callbacks, accounting balanced | P | RC3 | – |
| #27220 | 2026-11-04 | read-only ledger published before frontier set | initialize before completing | P | RC2 | – |
| #27282 | 2026-11-09 | duplicate terminate reports success before durable | shared `terminationFuture`, retry by recovery | P | RC1 | – |
| #27563 | 2026-11-10 | second cursor delete never completes (since #24569) | `deletingCursors` map | L | RC3 | – |
| #27382 | 2026-11-16 | empty terminated ledger: cursor init throws, future stuck | terminal position, remove reservation | L | RC3 | – |
| #27381 | 2026-11-17 | EOF callback runs while still owning the waiting read | fresh `WaitingRead` identity per registration | P | RC4 | – |
| #26709 | 2026-11-18 | null slot in read batch gives opaque NPE | explicit failure | L | RC8 | – |
| #27652 | 2026-11-19 | retried ZK cursor write reported as `BadVersion` | publication id in `ManagedCursorInfo` | P | RC9 | prod |
| #26817 | 2026-11-21 | temporary read handles leak metadata listeners | release on each path | L | RC7 | issue |
| #25117 | 2026-11-23 | mark-delete left on a fully consumed ledger | move to `nextValidLedger:-1` | L | RC9 | – |
| #27671 | 2026-11-24 | cursor close races cursor-ledger switch, acks lost | `ledgerSwitchFuture` + `LedgerSwitchPhase` | L | RC1 | issue |
| #26973 | 2026-11-26 | reset persisted pre-reset acks | `activeReset` snapshot | L | RC9 | – |
| #27385 | 2026-11-25 | committed metadata write with failed response deletes live cursor ledger | reconcile before adopt/delete, `retainedCursorLedgers` | P | RC9 | – |
| #27746 | 2026-11-26 | unchanged property update skips version check | check version | L | RC2 | flaky |
| #27692 | 2026-11-26 | cursors recovered on a fenced instance leak handles | `cursorsRecoveredWhileFenced` list | L | RC1 | issue |
| #26569 | 2026-11-27 | `propertiesMap` mutated before metadata write, exposed live | atomic update, snapshots | P | RC2 | – |
| #27763 | 2026-11-27 | #26569 made duplicate terminate after close fail | remove one `Closed` check | R | RC9 | – |
| #26816 | 2026-11-30 | read-only ledger leaves cached handles open | close path | L | RC7 | issue |

T: #24261 (flaky test). N: #25199 (BookKeeper API), #26834 (stats `contains` vs `containsAll`), #27538, #27622 (incidental edits).

**Counts.** P 20, L 72, R 7, T 1, N 4 (total 104). Of the 99 state-relevant fixes: 73% L, 20% P, 7% R.

**Root causes.** RC1 11, RC2 24, RC3 13, RC4 8, RC5 2, RC6 2, RC7 7, RC8 16, RC9 16 (5 unclassified T/N). Check-then-act (RC2) is the largest group, and with RC1, RC3 and RC4 the concurrency and lifecycle causes total 56 of 99. Plain sequential errors (RC8) are 16.

**Provenance.** 14 fixes cite a production incident, 6 a flaky test, 15 a GitHub issue, 6 are revived old PRs, 2 came from performance-framework runs and 2 from reviewing another PR. The other 59 state no source; 25 of those fall in the Sep–Nov 2026 surge and read like code audits (reasoned interleavings, no incident). In the surge months, incident-found fixes are a minority.

### 2. Fix-on-fix lineage

At least 12 fixes repair an earlier fix in the same window (#23817, #24522, #24089, #24569, #27563, #25037, #26305, #25110, #26647, #26570, #27212, #27763), and another 7 repair a recent non-fix change (#24055, #24384, #25016, #25434, #26901, #27746, #26834).

- **A. Add failure and `pendingAddEntries`** (14 months in window, 7 years overall). #3347 (2019, add timeout) → #4455 (2019) → #5942 (2020, `OpAddEntry.State`) → #10740 (2021) → #12103 (2021, use after recycle) → #22221 (2024, `timeoutTriggered`) → #23683 (catch exception) → #23817 (one month later: the op it failed was still queued) → #24522 (seven months later: loss and reordering; adds `interceptorException`) → #25240 (queue leak in Fenced/Closed) → #27056 (timeout check moved onto the ledger executor). Each step added a flag or a guard until #27056 restored single-writer access.
- **B. Terminate against in-flight work** (66 days, 7 PRs, same method). #26678 (in-flight adds) → #26680 (rollover in flight; body calls itself "the companion of #26678") → #27018 (ordering against earlier adds; cites the test added for #26820) → #27282 (durability of a duplicate terminate) → #27382 (empty terminated ledger) → #26569 (adds `terminationPositionReady`, `persistedTerminationPosition`, `migration`) → #27763 (two days later, restores behaviour #26569 broke). `State.Terminated` went from one enum value with no side state to one value plus four fields (`ManagedLedgerImpl.java:318-329`).
- **C. Waiting read and recycled `OpReadEntry`** (16 months). #24551 (mutex plus delay-task state machine) → #24569 (four days later: removes both, +318/−193) → #24741 (recyclable ctx removed) → #27130 (accounting on throw) → #27381 (op id check replaced by a fresh `WaitingRead` object, `ManagedCursorImpl.java:176`) → #27563 (#24569's early `return` without callback, found 15 months later).
- **D. Cursor position against trimming** (13 months). #24855 (use persistent position) → #25087 (persist from trim) → #25110 (race created by #25087; switches back to the in-memory position #24855 had replaced; verified in the diffs of `maybeUpdateCursorBeforeTrimmingConsumedLedger`, now `ManagedLedgerImpl.java:4530`) → #25165 → #25796 → #25862 (the same stale-properties race fixed at three call sites in three PRs over four months) → #20814 → #25117.
- **E. Backlog counter** `entriesAddedCounter − messagesConsumedCounter` (4 years, 14 fixes). Before the window: #19017, #19275, #21250, #22947. In window: #23951, #24852, #24938 → #25037 (regression, 18 days) → #25047 → #25089 → #26184 → #26647 (regression, 2 months) → #19352 → #27060.
- **F. Reset and ack-state persistence** (11 months). #25047 (moves reset into a runnable) → #26305 (reset silently dropped, "since #25047") → #26973 (reset persists pre-reset acks) ; alongside #26474 → #26765 → #26998 ("follow-up to #26765") → #27671.
- **G. Old known bugs.** #16647 was opened 2022-07-18 and merged 2026-10-24 (1559 days); #19352 1363 days; #20488 1233; #20814 1196; #22803 875; #23470 736. These describe lost acked entries, skipped unacknowledged entries and deleted backlog. The corner cases were written down and left open for years.
- **H. Deadlock repeat.** #18620 (2023) → #21915 (2024, deadlock in skip of non-recoverable ledgers) → #21210 (2024-12, adds `skipNonRecoverableEntries` taking the write lock then `asyncDelete`) → #26570 (2026-09, deadlock from exactly that path).
- **I. Create-ledger and initialization timeout.** #21542 (2023) → #23772 → #16647; #23470 → #27212 (11 days).

### 3. Implicit state machine

**ManagedLedgerImpl.** Monitor is `this` (60 `synchronized` uses), plus three `CallbackMutex` try-locks, the `ThreadBoundExecutor`, the scheduler, BookKeeper callback threads and metadata-store callback threads.

| field | type | guard | line | writers |
|---|---|---|---|---|
| `state` | volatile enum, 10 values | none (CAS or plain set; some sites under `this`) | 368, 407 | 19 write sites: 11 `set`, 4 CAS, 2 `getAndSet` (6492, 6500), 2 plain assignments (580, 1951); callers on ledger executor, BK and metadata callbacks, caller threads |
| `currentLedger` | volatile handle | `this` by convention | 308 | rollover callback, terminate recovery, initialize |
| `pendingAddEntries` | concurrent queue | executor plus `this` | 436 | publish path, `OpAddEntry.run`, `clearPendingAddEntries` (2942), timeout check |
| `ledgerCreationGeneration` | long | `this` | 316 | `newLedgerCreationCallback` (2347), `createComplete` (2392) — added by #16647 |
| `lastLedgerCreationInitiationTimestamp` | long | `this` | 313 | rollover start; read to force-fail a stuck creation (1178) |
| `currentLedgerTimeoutTriggered` | volatile `AtomicBoolean`, replaced per ledger | none | 353 | rollover (2444), timeout check (6792) — #22221 |
| `terminationFuture` | future | `this` | 320 | `asyncTerminate` (1950) — #27282 |
| `terminationLedgerCloseFailed` | boolean | `this` | 323 | 2017, 2044 — #27282 |
| `terminationPositionReady` | boolean | `this` | 325 | 2004, 2048 — #26569 |
| `persistedTerminationPosition` | volatile | none | 327 | metadata callback — #26569 |
| `migration` / `migrated` | object / volatile boolean | `this` / none | 329, 408 | terminate, migration |
| `initializationAbandoned` | volatile boolean | none | 410 | factory (545) — #23470 |
| `interceptorException` | volatile | none | 335 | add path — #24522 |
| `ledgerRecheckInProgress`, `ledgerRecheckHandle`, `ledgerRecheckErrorCode` | pair, handle, int | `this` | 360-366 | add-failure path — #24722, #26866 |
| `readHandlesReleased` | volatile boolean | none | 228 | close — #27147 |
| `metadataMutex`, `trimmerMutex`, `offloadMutex` | `CallbackMutex` | try-lock, 33 lock/unlock sites | 288-291 | rollover, trim, offload, terminate, properties |
| `uninitializedCursors`, `deletingCursors`, `failedLazyRecoveryCursors`, `cursorsRecoveredWhileFenced` | maps, set, list | `this` | 266-277 | cursor open/delete/recovery — last three added by #27563, #20814, #27692 |
| `lastConfirmedEntry` + `entriesAddedCounter` | volatile pair | `StampedLock` (247) since #19352 | 245, 345 | `OpAddEntry.run`, terminate, recovery |

Legal combinations are not stated anywhere. The enum comments (368-395) describe each value in one line and no transition is listed. `Terminated` alone now means "close in flight", "metadata write in flight", "close failed, retry by recovery", "metadata failed, retry", "durable" and "recovered from metadata", distinguished only by the four side fields; the one-line comment at 318-320 is the only statement of that. `Fenced` can overwrite any state by `getAndSet`, and late rollover callbacks can overwrite lifecycle states (#27692 says so). The rollover completion (`createComplete`, 2359-2510, and `updateLedgersListAfterRollover`, 2549) re-asks "what state am I in now" at four re-entry points with 13 separate guards for Closed, Fenced, Terminated and generation.

State space: 10 enum values × 4 termination-future states × about 16 independent booleans or null/non-null fields ≈ 2.6 million nominal combinations. Intended states: about 15 (None, LedgerOpened, ClosingLedger, ClosedLedger, CreatingLedger, WriteFailed, four terminating/terminated sub-states, Closed, Fenced, FencedForDeletion, plus migrated).

**ManagedCursorImpl.** Six locks: `lock` (RW, 242), the `pendingMarkDeleteOps` monitor (351), the cursor monitor, `activityLock` (253), `registerToWaitingCursorsLock` (274), `cursorPropertiesLock` (222).

| field | type | guard | line |
|---|---|---|---|
| `state` | volatile enum, 9 values | CAS; `changeStateIfNotClosed` (1040) | 385, 417 |
| `ledgerSwitchPhase`, `ledgerSwitchFuture` | enum of 3, future | `pendingMarkDeleteOps` | 354-361 (#27671) |
| `waitingReadOp` | volatile `WaitingRead`, null / op / closed sentinel | CAS | 192 |
| `registeredToWaitingCursors` | boolean | `registerToWaitingCursorsLock` | 276 (#24569) |
| `pendingReadOps`, `pendingMarkDeletedSubmittedCount` | volatile int counters | atomic updaters | 201, 365 |
| `pendingMarkDeleteOps`, `lastMarkDeleteEntry`, `activeReset` | deque, volatile, volatile | own monitor / CAS | 351, 169, 197 (#26973) |
| `markDeletePosition`, `persistentMarkDeletePosition`, `inProgressMarkDeletePersistPosition`, `readPosition` | volatile positions | `lock` for some writes, CAS for others | 150-162 |
| `individualDeletedMessages`, `batchDeletedIndexes` | range set, skip-list map | `lock` | 235, 241 |
| `isActive`, `alwaysInactive` | volatile boolean, boolean | `activityLock` | 267, 256 (#27107) |
| `isDirty`, `isCursorLedgerReadOnly`, `cursorLedger`, `idlePersisted` | flags, handle | mixed | 250, 215, 212, 383 |

`SwitchingLedger` is an enum state and, since #27671, also a separate three-phase enum that stays "active while the cursor transitions back to `Open`", so the two overlap. Nominal space: 9 × 3 × 3 × 2¹¹ ≈ 166,000; intended about 12. The lock order between `lock` and `pendingMarkDeleteOps` was first written down in the PR text of #26570 after the deadlock; the code has one lock-order comment (2850).

**OpAddEntry.** `state` OPEN/INITIATED/COMPLETED/CLOSED with CAS transitions (`OpAddEntry.java:77-81`, 130, 208, 403) plus `timeoutTriggered` (75), `closeWhenDone` and pooled recycling. This is the one place with an explicit transition discipline; its residual bugs came from recycling and from the scheduler thread touching it (#27056).

### 4. Stated design

- No design document. `managed-ledger/` contains only `build.gradle.kts` and `src`. Ten PIPs mention these classes by name; judging by their titles none is about the ledger or cursor state machine (PIP-129 ledger deletion, PIP-180 shadow topic, PIP-381 large `PositionInfo`, PIP-384 interface decoupling, PIP-443 Recycler, and others); I did not read them in full.
- `ARCHITECTURE.md:63-84` states that Pulsar has no documented concurrency model. `CODING.md:318-326` gives general rules only.
- In-code statements: 11 "Guarded by" comments across the two main files, every one added in Oct–Nov 2026 (10 by fixes, one by #22560; checked with `git blame`). `rg` for "invariant" returns no hit in either main file.
- Fix PRs cite earlier PRs, not a design. Since Sep 2026 the bodies do state the property being restored (#26680, #27282, #27385), which is new.
- Tests are scenario replays: gated interleavings in `ManagedLedgerTerminationTest` (891 lines), `ManagedCursorCloseDuringLedgerSwitchTest` (#27671), `ManagedCursorLifecycleStateTest` (#27107). The only property-style tests are `BatchedSkipReadPropertyTest` and its callback twin, added by an optimization (#22560), not a fix. `ManagedLedgerTest.java` still has 14 reflection uses.

### 5. Net complexity effect

- Fixes added 4210 lines and removed 1653 in the six files (net +2557), which is 55% of the total net growth of +4645. `ManagedLedgerImpl.java` grew 59% in 24 months and `ManagedCursorImpl.java` 39%.
- Fields introduced by fixes (all verified with `git log -S`): in `ManagedLedgerImpl` — `ledgerCreationGeneration` (316), `terminationFuture` (320), `terminationLedgerCloseFailed` (323), `terminationPositionReady` (325), `persistedTerminationPosition` (327), `migration` (329), `initializationAbandoned` (410), `interceptorException` (335), `ledgerRecheckInProgress` (360), `ledgerRecheckHandle` (365), `readHandlesReleased` (228), `deletingCursors` (270), `failedLazyRecoveryCursors` (274), `cursorsRecoveredWhileFenced` (277), `lastPositionAndCounterLock` (247). In `ManagedCursorImpl` — `registerToWaitingCursorsLock` and `registeredToWaitingCursors` (274-276), `activityLock` (253), `ledgerSwitchFuture` and `LedgerSwitchPhase` (354-361), `activeReset` (197), `retainedCursorLedgers` (227), `idlePersisted` (383), `resetsCursor` (289), states `Deleting/Deleted/DeletingFailed` (392-394), class `WaitingRead` (176). That is 23 new state-carrying members (counting the three new cursor states as one) and 3 new locks.
- Config switches added by fixes: one, `managedLedgerPersistIndividualAckAsLongArray` (#23759).
- Mechanisms deleted by fixes: `pendingReadOpMutex` and `DelayCheckForNewEntriesTask` (#24569, four days after they were added), `ReadEntriesCtx` (#24741), `BitSetRecyclable` in the cursor (#23833), `lastReadCallback` single slot (#26081), `lastPosition` argument (#24515), the write lock in `skipNonRecoverableEntries` (#26570). Six removals against 23 additions.

### 6. Verifiability candidates

| # | Property | Violated by |
|---|---|---|
| S1 | After `terminate` completes, no add succeeds; every add issued before it completes exactly once; successes are reported before failures in issue order; terminate reports success only when durable | #26678, #26680, #27018, #27282, #27763, #24063 |
| S2 | Every `OpAddEntry` callback fires exactly once, and `pendingAddEntries` is empty once the ledger is Closed, Fenced or Terminated | #23683, #23817, #24522, #25240, #26678, #27056 (and #4455, #10740, #22221 earlier) |
| S3 | At most one ledger-creation outcome is adopted per rollover, and `currentLedger` is the last entry of `ledgers` | #16647, #23772, #26585, #24722 |
| S4 | A ledger is trimmed only when every durable cursor's persisted mark-delete position is past it; mark-delete moves backwards only on reset | #24855, #25087, #25110, #20814, #25119, #25117 |
| S5 | An ack reported as persisted is never redelivered after recovery; a reset replaces the whole ack state atomically | #26474, #26765, #26998, #26305, #26973, #27671, #26512 |
| S6 | One waiting read per cursor; each read callback fires once; `pendingReadOps` returns to 0 | #24515, #24551, #24569, #24741, #26081, #27130, #27381 |
| S7 | Fast backlog equals precise backlog recomputed from positions | #23951, #24852, #24938, #25037, #25047, #26184, #26647, #19352, #27060 |

- **(i) State enum plus transition function: high for the ledger, medium for the cursor.** The ledger already has the enum; one `transition(event)` function would replace the 19 scattered writes and the 13 rollover guards, and would force `Terminating` and `TerminateFailed` to be named. The cursor already took the first step in #24569 (`changeStateIfNotClosed`), but ack state lives in data structures an enum does not cover.
- **(ii) Small executable model: high.** Terminate × rollover × add needs five ledger states, a queue of at most three adds, and three asynchronous completions (BK close, BK create, metadata write) delivered in any order. #26678, #26680, #27018, #16647 and #25240 are each a short counterexample to S1–S3 in such a model. The cursor mark-delete queue with ledger switch and close (#27671, #26305, #24405) is a second model of similar size.
- **(iii) Stateful property-based testing: high for S7 and S5.** The model is a set of acked positions; operations are add, individual ack, cumulative ack, batch-index ack, reset, rollover, trim, close and reopen. S7 has a ready oracle in the precise backlog path. Most of chain E and half of chain F are sequential and would be found without any concurrency control.
- **(iv) Deterministic concurrency testing of the real code: medium.** The ingredients exist: `PulsarMockBookKeeper` gates (`addEntryResponseGate`, #27018), a `DirectThreadBoundExecutor` test class, hand-gated tests in the newest fixes. The obstacle is five thread sources and code that takes its executors from the factory, so a controlled scheduler needs plumbing first.

### Evidence for / against the claim in this subsystem

**For**
- 72 of 99 state-relevant fixes are local patches; 7 are reverts or redos; at least 12 repair an earlier fix. Regression latency is short: #24551 → #24569 four days, #24938 → #25037 18 days, #26569 → #27763 two days.
- One enum value absorbed a whole sub-lifecycle through side flags in 66 days (chain B; `ManagedLedgerImpl.java:318-329`, 1932-2013), and the rollover callback carries 13 state guards (2359-2560).
- 23 new state-carrying members and 3 new locks were added by fixes against 6 mechanisms removed; fixes account for 55% of net line growth.
- The same race was fixed one call site at a time (#25165, #25796, #25862), and the same deadlock shape returned through a later fix (#21915 → #21210 → #26570).
- No document states legal states, transitions or lock order; `ARCHITECTURE.md:63-84` says the concurrency model is undocumented.
- Data-loss corner cases stayed open for 2 to 4 years (#16647, #19352, #20488, #20814).

**Against**
- 20 fixes are principled, and several remove machinery or shrink code: #24569, #26081 (net −59), #24089 (net −45), #24741, #23833, #26570.
- The late-2026 fixes introduce the right primitives: an epoch (#16647), single-writer access (#27056), an atomic pair (#19352), identity instead of pooled-object id (#27381), absorbing closed states (#24569), one shared completion future (#27282).
- Only one configuration switch came out of 104 fixes (#23759); behaviour was not pushed onto operators.
- Recent PR bodies state the property restored and show the test failing on unpatched code; "Guarded by" comments are now being added.
- 16 fixes are plain sequential errors (RC8) that say nothing about the concurrency model.
- Much of the volume is a deliberate audit surge, not a rising incident rate: 56 of 104 fixes fall in three months, and only 14 of 104 cite production.

---

## c. PersistentTopic lifecycle (load / fence / close / transfer / delete, topic cache, subscription fence)

**Verdict: HOLDS (with one qualification)** — the lifecycle is encoded in ~20 independent flags/futures with three different guards and no stated legal-state table; four fix chains of 6-11 steps run for 30-50 months each, and almost every lifecycle field at HEAD was introduced by a `[fix]` commit. Qualification: the Sep-Nov 2026 fixes are visibly more principled (identity/generation, reservations, atomic check+act) than the 2023-mid-2026 ones — but they are additive; no fix in the series collapsed the flags into one state.

Paths below are relative to `pulsar-broker/src/main/java/org/apache/pulsar/broker/service/`; PT = `persistent/PersistentTopic.java`, AT = `AbstractTopic.java`, BS = `BrokerService.java`, PS = `persistent/PersistentSubscription.java`. Line numbers are at HEAD c790fbed64ce. Data: `scripts/chains/fixlist.py`, `scripts/chains/c_lifecycle_stats.py`.

| File | LOC 2024-11-30 → HEAD | `[fix]` commits 24 mo | all commits 24 mo | fix +/- in file |
|---|---|---|---|---|
| PT | 4428 → 5892 | 73 | 119 | +1110 / -463 |
| BS | 3754 → 5461 | 57 | 115 | +1384 / -590 |
| PS | 1560 → 1973 | 19 | 40 | +409 / -147 |
| AT | 1407 → 1662 | 15 | 30 | +239 / -135 |

(LOC growth is inflated by the slog logging conversion, #25535, which turns one-line log calls into 3-5 lines; fix +/- is not.) The four files have 136 distinct `[fix]` commits in 24 months; **40 concern lifecycle/state** and are classified below. The other 96 are class N for this slice (they belong to other slices or are unrelated): stats/metrics (#23671-style, #24518, #24915, #27419, #26928), policies and replication config (#23719, #23781, #23782, #24254, #24279, #24860, #26451, #26479, #27599), topic-policy init on the topic (#26042, #26044, #26110 — slice e), dispatch/ack/delayed delivery (#25592, #25528, #26797, #27415, #27666 — slice a), transactions (#24898, #26073, #27057, #27080, #27198, #26887 — slice g), cluster migration error propagation (#27538, #27576, #27579), scalable-topic segments (#25719, #26679, #26691, #26852, #26870 — slice k), misc (#25059, #25524, #25304, #27178, #27641, #27622).

### 1. Fix timeline

"Found" is from the PR body: `prod` = production log/incident quoted, `flaky` = flaky test, `issue` = linked user issue, `none cited` = no incident, issue or flaky test cited and the tests are constructed interleavings (most likely code review/audit; this is my inference).

| PR | merged | what broke | how fixed | class | RC | found |
|---|---|---|---|---|---|---|
| #23884 | 2025-02-06 | Txn-buffer init failure closes a topic whose load future is not yet done; cache removal is skipped; closed topic is then published into `topics` | Topic keeps its `createFuture`; cache removal by exact future. Deletes `findTopicFutureInCache` (from #17526) | P | RC1 | repro table |
| #24118 | 2025-03-26 | Partition name without metadata auto-created as non-partitioned | Adds `validateTopicConsistency` step to topic load | L | RC9 | prod |
| #24098 | 2025-04-09 | Subscription object survives with a cursor already deleted from the ML; every later delete fails | Skip cursor delete if already deleted | L | RC3 | prod (heap dump) |
| #24150 | 2025-04-09 | GC of partitioned topic leaves orphan schema/policies | Extra cleanup call in GC path | L | RC9 | ? |
| #23980 | 2025-04-10 | Deleting `__compaction` cursor fails after compacted ledger deleted → consumers stuck; compaction runs concurrently with cursor delete | Reorder steps; new `disablingCompaction` AtomicBoolean; wait on `currentCompaction` | L | RC2 | prod |
| #24366 | 2025-06-05 | Deadlock: delete waits for compaction, compaction reader reconnects forever to the fenced topic | Reader closes itself on unrecoverable error (client side) | L | RC1 | constructed test |
| #24516 | 2025-07-23 | `WaitForExclusive` producer never promoted when last shared producer leaves | Condition fix in `handleProducerRemoved` | L | RC8 | issue |
| #24569 | 2025-07-29 | #24551 (4 days earlier) caused infinite recursion in cursor read cancel on subscription close | Reverts the #24551 mutex approach; subscription stops cancelling pending read | R | RC5 | flaky |
| #24651 | 2025-08-28 | #24118's check rejects re-creating a partition deleted by GC | Relax the check when partition metadata exists | L | RC9 | prod |
| #24648 | 2025-08-29 | Topic delete fails forever after cluster removal because txn-buffer snapshot topic is inaccessible; retry loop → OOM | Special cases for txn system topics | L | RC9 | prod |
| #24785 | 2025-09-30 | Load timeout started after the (slow) topic-policy step; stuck loads invisible | `TopicLoadingContext` + timeout created at the start of `getTopic` | P | RC9 | prod |
| #24829 | 2025-10-08 | Regression from #24785: policy-service failure leaves the topic future pending and cached | Complete + remove on that path | L | RC3 | regression |
| #24802 | 2025-11-06 | CREATE event fired more than once | Existence check before notifying | L | RC8 | ? |
| #24971 | 2025-11-12 | Orphan schema/policies when two clusters GC the same partitioned topic | Another cleanup branch | L | RC9 | ? |
| #25073 | 2025-12-15 | Delete retried after partial failure fails forever: txn buffer already closed by attempt 1 | Make that one step tolerate "already closed" | L | RC3 | prod |
| #25114 | 2026-01-07 | Delete fails after local cluster removed (regression from #23313 reading policies during unsubscribe) | Avoid the policy read on that path | L | RC9 | prod |
| #25151 | 2026-01-16 | `resetCursor(timestamp)` not covered by the subscription fence | Route through the same `resetCursorInternal` fence | P | RC2 | ? |
| #26015 | 2026-06-13 | Subscribe rate limit throttles the compactor's re-subscribe → compaction stalls → forced delete hangs | Exempt system topics and `__compaction` | L | RC9 | flaky |
| #26016 | 2026-06-13 | A failed `currentCompaction` future (made exceptional by #24366's reader close) permanently poisons cursor deletion | `.exceptionally(...)` then proceed | L | RC3 | flaky + issue #24148 |
| #26026 | 2026-06-14 | Still hangs: reader reconnect at lookup stage is "retriable", compaction future never completes | Skip waiting when `isClosingOrDeleting`; client classifies error | L | RC1 | flaky (~50%) |
| #25915 | 2026-06-24 | Topic GC disables replication, then cannot delete; backlog grows | GC only when no producers and no connected replicators; removes `startReplProducers`/`stopReplProducers`; new config | P | RC9 | prod |
| #26145 | 2026-07-25 | Stale unload/close callback removes a newer `topics` entry by name | Remove by captured future everywhere; skip side effects if superseded; cleanup restricted to fenced topics; new in-progress set | P | RC4 | none cited |
| #26276 | 2026-08-12 | Load runs `checkReplication` twice; first deletes the topic, second fails "fenced" | Once-flag `initialReplicationCheckInitialized` + future | L | RC9 | ? |
| #26432 | 2026-08-28 | Failed delete → `unfenceTopicToResume()` → `checkReplication()` → delete again: ~29,700 re-entrant deletes in one incident | New `clusterRemovalDeletionInProgress` guard + scheduled retry | L | RC5 | prod |
| #26197 | 2026-09-10 | Stale unload chain evicts a re-acquired bundle's topics | Snapshot of topic futures taken before unload (`getTopicFuturesInBundle`) | P | RC4 | none cited |
| #26775 | 2026-09-30 | `initialize()` swallowed policy-load failures; topic served with wrong settings | Remove the `exceptionally` handler (+2/-12) | P | RC3 | none cited |
| #26866 | 2026-10-17 | Broker that lost its metadata session keeps serving bundles another broker fenced | New `ManagedLedgerFencedByAnotherWriterException` → stop serving the bundle; once-flag | P | RC9 | network-fault harness |
| #24793 | 2026-10-17 | Producer added to a closed topic after async liveness check; non-persistent publishes silently lost | Fenced/migrated/terminated checks moved under the write lock inside `internalAddProducer` | P | RC2 | issue |
| #26925 | 2026-10-20 | Non-durable sub removed from map before its cursor is deleted by name; replacement's cursor deleted | Exact-instance removal under the ledger lock; terminal `nonDurableCursorCleanupStarted` | P | RC1 | none cited |
| #20540 | 2026-10-22 | Timed-out load still opens (recovers) the ML, then closes it; queued loads do the same; shutdown waits | `topicFuture.isDone()` checks at two sites; `pendingTopicLoadsRejected` flag | L | RC1 | PR opened 2023-06 |
| #27214 | 2026-10-31 | Durable/non-durable creation of the same name interleave after `asyncOpenCursor` releases the monitor | Name reservation `pendingDurableCursorOpens` released by callback identity | P | RC2 | none cited |
| #27275 | 2026-11-01 | Admin create-subscription: exists-check and create+reset not atomic; overlapping calls get 412 or reset twice | `computeIfAbsent` reports which call created it; only that call resets, others get 409 | P | RC2 | prod (function workers) |
| #27291 | 2026-11-02 | #26145's fenced-only cleanup skips topics whose close failed (they were unfenced) | Force-close + evict; second variant via boolean parameter | L | RC3 | none cited |
| #27105 | 2026-11-03 | #24118's check rejects a new partition using stale cached count | Refresh metadata once before rejecting | L | RC9 | issue #23451 |
| #27136 | 2026-11-04 | Metadata delete while a load is in flight; load publishes a deleted topic | Delete waits for pending load; reserves the cache key with `TopicDeletionFuture` | P | RC1 | none cited |
| #27137 | 2026-11-04 | `delete()` completes before cache removal; cleanup failures discarded; failure after ledger delete un-fences a dead topic | Terminal `managedLedgerDeleted`; `deletionFuture`; 3 per-step "done" booleans | P | RC3 | none cited |
| #27410 | 2026-11-09 | Deadlock: fencing holds topic write lock → `Producer` monitor; close holds monitor → write lock | `closeNow` outside the monitor; `hasExclusiveProducer`+`exclusiveProducerName` replaced by one `Producer` reference | P | RC5 | issue #27365 |
| #27533 | 2026-11-09 | Delete during close fails with HTTP 500 "Topic is already fenced" | BS catches `TopicFencedException`, waits `getCloseFuture()`, retries | L | RC1 | flaky |
| #27588 | 2026-11-11 | Two clusters GC the same partitioned topic; one gets 404 and leaves schema/policies | Third cleanup branch | L | RC1 | flaky |
| #27285 | 2026-11-25 | Fenced topic reloaded using stale cached ownership recovers the new owner's ledger | Loads bound to ownership generation; `ResourceLock.validate()` before readmission (+1928 lines, 17 files) | P | RC4 | none cited |

**Counts (40):** P 16, L 23, T 0, R 1 (plus 96 N). **Root causes:** RC1 8, RC2 5, RC3 7, RC4 3, RC5 3, RC6 0, RC7 0, RC8 2, RC9 12.

Split by period, which changes the reading:

| Period | fixes | P | L | R |
|---|---|---|---|---|
| Dec 2024 - Aug 2026 (21 months) | 24 | 5 | 18 | 1 |
| Sep - Nov 2026 (3 months) | 16 | 11 | 5 | 0 |

16 of 40 (40%) landed in the last three months. 9 of 40 cite no incident (8 of them in Sep-Nov 2026); at least 11 quote a production log or incident and 6 a flaky test. The audit-driven wave is real here, and it is where most of the P fixes are.

### 2. Fix-on-fix lineage

**Chain A — "which object owns the `topics` cache entry" (2022-09 → 2026-11, ~50 months, 11 steps).**
#8968 (2020, evict by name topics that failed to unload) → #17526 (2022-09: two `PersistentTopic` instances with the same name; remove only if the cached instance is the same) → silently undone by a refactor (#17736, per #20527's description: a call was switched to an old overload) → #20527 (2023-06, "Restore solution") → #22860 (2024-06: second load reuses the ML that the timed-out first load then closes) → #23184 (2024-08: failed future left in the map; "topic can never be loaded") → #23884 (2025-02: identity via `createFuture`; deletes #17526's helper) → #26145 (2026-07: same identity rule for unload cleanup; adds `topicCacheRemovalsInProgress`; restricts cleanup to fenced topics) → #26197 (2026-09: snapshot taken before unload) → #27291 (2026-11: the fenced-only restriction of #26145 "skipped exactly the topics it exists for", PR body; replaces `isTopicBeingUnloaded` added by #26145) → #27136 (2026-11: deletion reserves the key) → #27285 (2026-11: loads bound to ownership generation). Evidence: PR bodies of #20527, #23884, #27291 cite the predecessor; `git log -S cleanUnloadedTopicFromCache` and `-S removeTopicFromCache` on BS. The same rule — "act on a cache entry only if it is still the future you captured" — was rediscovered at five separate call sites over four years.

**Chain B — delete failure and un-fencing (2023-01 → 2026-11, 46 months, 6 steps).**
#19129 (2023-01: "fenced forever if deletion fails" → call `unfenceTopicToResume()` on every failure path) → #19692 (2023-03: subscriptions stayed fenced; adds `fenceFuture`/`resumeAfterFence`) → #25073 (2025-12: retry after partial delete fails because step 1 is not idempotent) → #26432 (2026-08: un-fence re-triggers `checkReplication()` → delete, a hot loop; PR body: "the one re-entrancy guard is defeated, not absent" because un-fence clears `isClosingOrDeleting`; adds a second guard and a timer) → #27137 (2026-11: after the ledger is deleted un-fencing is wrong; adds `managedLedgerDeleted` and rewrites the javadoc of #26432's flag from "Every failure path of delete un-fences" to "Failures before ledger deletion") → #27533 (2026-11: a delete that meets the fence fails with 500; BS waits and retries). `unfenceTopicToResume()` now has 7 call sites (PT:1876, 1902, 1913, 1940, 1953, 1967, 2180), each added or adjusted by a different fix.

**Chain C — compaction vs. deletion (2023-12 → 2026-06, 30 months, 6 steps).**
#21745 (delete compacted ledger on topic delete) → #23980 (adds `disablingCompaction`; delete now waits on `currentCompaction`) → #24366 (that wait deadlocks with the reader's reconnect loop; reader fails itself) → #26015 (rate limiter stalls the same reader) → #26016 (the exceptional completion introduced by #24366 poisons the wait added by #23980) → #26026 ("Follow-up to #26016 … residual race that #26016 left behind": skip the wait when `isClosingOrDeleting`). #26016 and #26026 merged one day apart and edit the same 15 lines (PT:1603-1611).

**Chain D — topic load timeout (2024-06 → 2026-11).** #22860 → #23184 → #24785 (timeout covers the whole load) → #24829 (regression of #24785, 8 days later) → #20540 (opened 2023-06-08, merged 2026-10-22 after a rewrite; its own description lists four other PRs that had meanwhile landed parts of it "in other forms") → #27136 (timed-out entries stay "owned by the loader until cleanup finishes"; deletion returns a retryable error meanwhile, BS:1742-1749).

**Chain E — load-path consistency check.** #24118 (2025-03) → #24651 (2025-08, too strict after GC) → #27105 (2026-11, too strict with stale cache). 20 months.

**Chain F — orphans after GC delete.** #24150 → #24971 → #27588; each adds one more branch to `tryToDeletePartitionedMetadata` for one more interleaving of two clusters.

**Chain G — concurrent close.** #17524 (opened 2022-09, merged 2024-04: `CloseFutures` with three futures) → #23237 (2024-09) → #27137 (delete collapses the three to one) → #27533 (`getCloseFuture()` relies on "every close and deletion sets the transferring future", PT:2219-2223).

**Revert:** #24551 → #24569 (4 days).

### 3. Implicit state machine

| Field | Type | Guard | Where | Writers |
|---|---|---|---|---|
| `isFenced` | volatile boolean | **three different**: `synchronized(this)` in `fence()`/`unfence()` (PT:5479, 5491); `lock.writeLock()` in `fenceTopicToCloseOrDelete()` (PT:5515, called at 1842, 2076); **none** in `unfenceTopicToResume()` (PT:5520, called from async callbacks) | AT:137 | publish-failure path (`addFailed`, PT:882), publish-complete path (PT:794), close, delete, their failure callbacks |
| `isClosingOrDeleting` | volatile boolean | write lock on set, none on clear | PT:306 | close, delete, failure callbacks |
| `transferring` | volatile boolean | write lock on set; **never cleared** | AT:206, set PT:2078 | transfer close |
| `closeFutures` | volatile ref to 3 futures, slots may be null | write lock on set | PT:327, 421 | close, delete, `retryDeleteCleanup` |
| `managedLedgerDeleted` | volatile boolean | none (ML callback thread) | PT:330, set 1919 | delete callback |
| `deletionFuture` | future | write lock | PT:332 | delete, retry |
| 3 × `…OnDelete` | boolean | "serialized deletion attempts" (comment) | PT:334-336 | cleanup |
| `clusterRemovalDeletionInProgress` | AtomicBoolean | CAS | PT:388 | replication check, timer |
| `disablingCompaction`, `currentCompaction` | AtomicBoolean, volatile future | `synchronized(this)` for CAS / none | PT:278-280 | unsubscribe, compaction |
| `fencedTopicMonitoringTask` | ScheduledFuture | `synchronized(this)` | PT:308 | fence/unfence |
| `pendingWriteOps` | AtomicLong | atomic | PT:301 | publish path |
| `ownershipTakeoverReported` | AtomicBoolean | CAS | PT:232 | `addFailed` |
| `initialReplicationCheckInitialized` | AtomicBoolean | CAS | PT:379 | load, policy update |
| `pendingDurableCursorOpens` | Multimap | `synchronized(ledger)` | PT:241 | subscribe |
| `createFuture` | volatile future | none | AT:119 | loader |
| `exclusiveProducer`, `waitingExclusiveProducers`, `topicEpoch` | volatile ref, queue, volatile | write lock | AT:179-183 | add/remove producer |
| `topics` entry | `CompletableFuture<Optional<Topic>>` | CHM; removal usually hops to `pulsar.getExecutor()` | BS:255 | loader, timeout timer, close, unload cleanup, delete |
| `pendingTopicLoadingQueue`, `topicLoadRequestSemaphore`, `pendingTopicLoadsRejected`, `topicCacheRemovalsInProgress` | queue, semaphore, volatile boolean, set | concurrent collections | BS:286, 302, 401, 259 | loader, shutdown |
| PS `isFenced` | volatile int (CAS) | CAS + `synchronized(this)` | PS:116 | reset cursor, close, delete, resume |
| PS `fenceFuture`, `inProgressResetCursorFuture`, `nonDurableCursorCleanupStarted` | volatile futures, boolean | `synchronized(this)` | PS:138, 139, 148 | close, reset, removeConsumer |

**The `topics` entry is itself a state machine encoded in a future.** From the code, an entry can be: absent; pending (loading); pending and queued behind the semaphore; completed with a topic; completed empty (removed asynchronously); failed (removed asynchronously via an executor hop, BS:1704); failed by timeout but deliberately kept until the loader's cleanup finishes (BS:1746-1749); or a `TopicDeletionFuture` — a private subclass of the future used as a deletion reservation that is always completed exceptionally (BS:1727, 1796-1804). The entry's *object identity* is the generation counter. None of this is written down in one place; the `getTopic` javadoc (BS:1518-1527) still says "any exceptions will remove the topicFuture from the map", which the timeout case contradicts.

**Legal combinations: not stated anywhere I could find.** Specific things I could not resolve from code or docs:
- `isFenced` means two things: "writes paused after an add failure, will self-heal when `pendingWriteOps` reaches 0" and "closing/deleting". They are distinguished only by `isClosingOrDeleting` (PT:786-788). If a write-fenced topic starts closing and the close fails, `unfenceTopicToResume()` clears `isFenced` although the write-fence condition was never resolved (`ledger.readyToCreateNewLedger()` is only called at PT:791). Legal or not? Unknown.
- The two volatile writes in `fenceTopicToCloseOrDelete`/`unfenceTopicToResume` are ordered so that readers never see (fenced, not closing) transiently — an unstated ordering dependency.
- `transferring` is set at PT:2078 and never reset. After a failed transfer close the topic is (not fenced, not closing, transferring = true) and `addFailed` (PT:852) then skips the write fence. I found no statement on whether that state is intended.
- `closeFutures` slots are nullable by close type (PT:2079-2082); `isClosed()` (PT:2226) returns true if *any* slot completed normally, so a completed transfer (half close) reads as "closed".

**State space.** Core flags only: `isFenced` × `isClosingOrDeleting` × `transferring` × `managedLedgerDeleted` × `closeFutures` shape/completion (null, transfer-only or full, each pending/ok/failed → 7) = 112. Adding `deletionFuture` (4), `disablingCompaction`, `clusterRemovalDeletionInProgress`, `ownershipTakeoverReported`, monitoring task, `pendingWriteOps` zero/non-zero (2^5): ~14,000; times ~8 cache-entry states: ~10^5. Intended states, as far as the code implies: Loading, Active, WriteFenced, TransferHalfClosed, Closing, Closed, Deleting, LedgerDeletedCleanupPending, Deleted — about 9, plus 4-5 for the cache entry.

### 4. Stated design

- **Exists:** the `CloseFutures` javadoc (PT:390-420, from #17524) enumerates the three close types and how the three futures are initialised — the only place lifecycle cases are enumerated. `pip/pip-307.md` describes the two-step transfer protocol at the message level (lines 58-95, 134-137) but not the topic's flags. Field comments added by late-2026 fixes do state guards ("Guarded by lock.writeLock()", PT:331; "Guarded by ledger", PT:240; "Guarded by this", PS:147) — only 3 such comments in 15,000 lines, all from Oct-Nov 2026.
- **Does not exist:** any statement of legal states/transitions for topic or cache entry; any threading rule for who may call `unfenceTopicToResume()`; `ARCHITECTURE.md:63-84` says outright that the project has no documented concurrency model.
- **Do fixes cite a design?** No. They cite earlier PRs (#20527→#17526, #23884→#17526/#22860, #26016→#24366, #26026→#26016, #27214→#26925, #27291 implicitly →#26145). None of the 40 cites PIP-307 or the `CloseFutures` javadoc as the rule being restored.
- **Tests:** scenario replays. Names read as bug reports (`testTimedOutTopicLoadDoesNotOpenTheManagedLedger`, `testCleanUnloadedTopicFromCacheDoesNotRemoveNewTopicFuture`, `testBundleUnloadRemovesTopicWhoseCloseFailed`, `testConcurrentClose`). No invariant checker, no model-based or property-based test; `gradle/libs.versions.toml` has no jqwik/Lincheck/jcstress/Fray. Positive: the newest tests are deterministic (controlled futures, no sleeps) and several state they fail on unpatched master (#27136: "6 failures in the initial 8 cases"; #27214; #27291) — `BrokerServiceTopicDeletionTest` (628 lines, #27136) drives the real `BrokerService` cache on a non-startable `PulsarTestContext`. The 40 fixes added ~7,500 test lines against ~1,600 main-file lines.

### 5. Net complexity effect

- Lifecycle fixes, four main files: **+1596 / -765 (net +831)**. P fixes +950/-560; L fixes +636/-205. All commits in the same files over 24 months: +6833/-2994.
- **New state introduced by fixes (24 months): 16 fields, 1 class, 1 config.** `createFuture` (AT:119, #23884); `disablingCompaction` (PT:280, #23980); `initialReplicationCheck` + `initialReplicationCheckInitialized` (PT:378-379, #26276); `clusterRemovalDeletionInProgress` (PT:388, #26432); `ownershipTakeoverReported` (PT:232, #26866); `pendingDurableCursorOpens` (PT:241, #27214); `managedLedgerDeleted`, `deletionFuture`, `dispatchRateLimiterClosedOnDelete`, `subscribeRateLimiterClosedOnDelete`, `topicPolicyListenerUnregisteredOnDelete` (PT:330-336, #27137); `topicCacheRemovalsInProgress` (BS:259, #26145); `pendingTopicLoadsRejected` (BS:401, #20540); `nonDurableCursorCleanupStarted` (PS:148, #26925); `TopicDeletionFuture` (BS:1727, #27136); config `brokerReplicationInactiveThresholdSeconds` (#25915).
- Going further back, `git log -S` shows the older flags also arrived via fixes: `isClosingOrDeleting` (#7735, 2020), `fencedTopicMonitoringTask` + `topicFencingTimeoutSeconds` (#8561, 2020), `unfenceTopicToResume` on failure paths (#19129), PS `fenceFuture` (#19692), `closeFutures` (#17524). Only `transferring` came from a design-led change (#21668, PIP-307).
- **Mechanisms deleted by fixes:** `findTopicFutureInCache`/`removeTopicFutureFromCache` (#23884, -39 lines); `startReplProducers`/`stopReplProducers` (#25915); the failure-swallowing handler in `initialize()` (#26775); name-only `topics.remove(topic)` (#26145); `hasExclusiveProducer` + `exclusiveProducerName` merged into one reference (#27410); `isTopicBeingUnloaded` (added by #26145, removed by #27291). Six removals against sixteen additions; none removed a lifecycle flag.

### 6. Verifiability candidates

| # | Property | Violated by |
|---|---|---|
| S1 | For a topic name, at most one `PersistentTopic` instance on a broker holds an open managed ledger, and it is the one the cache entry resolves to | #17526, #22860, #23884, #26145, #27136 |
| S2 | A producer/consumer is only ever attached to the cached, non-fenced instance (check and attach are atomic w.r.t. close) | #24793, #17526, #26925, #27214 |
| S3 | A cache removal affects only the generation that requested it | #26145, #26197 |
| S4 | `delete()` succeeds ⇒ ledger deleted ∧ entry removed ∧ instance never un-fenced again | #27137, #27136 |
| L1 | Every close/delete eventually completes, and then the topic is either (closed ∧ not cached) or (active ∧ not fenced ∧ subscriptions not fenced) | #19129, #19692, #24366, #26016, #26026, #26432 (livelock), #27291, #25073 |
| L2 | A failed or timed-out load never leaves an entry that blocks later loads indefinitely | #23184, #24829, #20540 |

Amenability:
- **(i) explicit state enum + transition function: high.** The lifecycle lives in one object, the write lock is already taken at every fence point, ~9 states, and the `CloseFutures` javadoc is already a draft transition table. Costs: `isFenced`/`transferring` are `protected` in a class third parties extend (plugin API per `CODING.md`), `NonPersistentTopic` has its own copy of the logic (lines 461-607), and the 7 un-fence call sites must each be mapped to a named transition.
- **(ii) small executable model: high — best candidate in this slice is the cache-entry protocol.** Model: `topics: name → {absent, loading(gen), loaded(gen, Active|Fenced|Closed), failed(gen, cleanupPending), deleting}`; actors: loader, timeout timer, close/unload, stale cleanup callback, delete. #22860, #23884, #26145, #27136, #20540 and #27291 are all 2-3 actor interleavings; several PR bodies already contain the interleaving table that a model checker would print as the counterexample. A second, even smaller model (delete with partial failure + un-fence + replication re-check) reproduces #19129, #25073, #26432, #27137.
- **(iii) stateful property-based testing: medium-high.** #27136's test fixture already exposes the right seams (real `BrokerService` cache, controlled load futures and metadata callbacks). A command generator {getTopic, completeLoad, failLoad, timeout, close×3, delete, unloadBundle, cleanup(snapshot)} checked against the model after each step is incremental work.
- **(iv) deterministic concurrency testing of the real code: medium-low.** Work hops between `pulsar.getExecutor()`, the topic ordered executor, managed-ledger and metadata-store callback threads, and timers, with no injectable scheduler; the lock/monitor parts (#27410's deadlock) are within reach of a schedule-exploring tool, the async parts are not without executor injection.

### Evidence for / against the claim in this subsystem

**For**
- Chain B is the claim in miniature: #19129 un-fences on delete failure; #26432 finds that un-fencing re-triggers the delete and adds a second guard plus a timer rather than removing the side effect; #27137 then finds un-fencing is wrong after the ledger is gone and adds a third flag, editing the previous fix's javadoc (PT:381-388).
- Chain C: three fixes in two days (#26015, #26016, #26026) on the same 15 lines, each for one more way the same wait can hang; #26016's bug was created by the interaction of two earlier fixes (#23980's wait, #24366's exceptional completion).
- The cache-identity rule was applied site by site over 50 months (Chain A), was once lost in a refactor (#20527), and one application of it broke the function it was applied to (#26145 → #27291).
- 16 new lifecycle fields in 24 months, none removed; three guards for one flag (`isFenced`); `transferring` never reset; legal states not stated (section 3).
- Before Sep 2026: 18 L and 1 R against 5 P.
- #20540 sat open for 40 months while four other PRs landed overlapping pieces.

**Against**
- Sep-Nov 2026 is 11 P to 5 L: #24793 (check moved under the lock with the action), #27275 (creator-only reset), #27410 (lock order fixed, two fields merged into one), #26775 (-12/+2, stops hiding failures), #26145/#26197/#27285 (generation by identity), #27136/#27214 (explicit reservations). These restore invariants rather than guard symptoms.
- Some fixes do delete mechanisms: #23884 (-39/+20 in main files), #25915 (-81/+43).
- Recent tests are deterministic and are shown to fail on unpatched code; guard comments have started to appear on new fields.
- A stated design does exist for the hardest part (the three close types, PT:390-420), and the write lock is used consistently for the *entry* to close/delete.
- 12 of 40 root causes are RC9 (cross-component contract/config interplay: GC vs replication, allowed-clusters vs delete, consistency check vs GC), which are product-semantics gaps rather than threading bugs — the "complex threading model" sentence explains at most 26 of the 40.
- 9 of 40 cite no incident: part of the recent count is latent bugs found by reading, not a rising failure rate.

---

## d. Java client: ConsumerImpl / MultiTopicsConsumerImpl / ProducerImpl (+ HandlerState, ConnectionHandler, ack tracker)

**Verdict: HOLDS (with one qualification)** — the lifecycle of a consumer or producer is encoded in a 9-value enum with unconstrained writes plus roughly a dozen side flags, counters and four-plus locks; 91 of 107 state-related fixes in 24 months are local patches at the symptom site, several chains re-patch the same 20-80 lines within days, and no document states the client's threading rules. The qualification: the Sep-Nov 2026 series contains 11 principled fixes that introduce exactly the missing concepts (per-attempt epoch, seek generation, an explicit permit-phase enum, single-owner buffer rule), so the newest code is moving toward explicit invariants — but each was added as one more mechanism beside the old ones, none replaced `HandlerState`, and every one of them was followed by further fixes.

All paths below are under `pulsar-client/src/main/java/org/apache/pulsar/client/impl/`. Scripts: `scripts/chains/fixlist.py`, `client_bodies.py`, `client_classify.py` (the classification data lives in the last one); raw output in `findings/chains/d-client-table.txt` and `d-client-bodies.txt`.

| File | LOC at HEAD | fix commits 24 mo | all commits 24 mo |
|---|---|---|---|
| ConsumerImpl.java | 3888 | 43 | 60 |
| ProducerImpl.java | 3378 | 37 | 50 |
| MultiTopicsConsumerImpl.java | 1947 | 25 | 34 |
| ConsumerBase.java | 1491 | 13 | 21 |
| PersistentAcknowledgmentsGroupingTracker.java | 864 | 8 | 14 |
| PatternMultiTopicsConsumerImpl.java | 615 | 7 | 11 |
| ZeroQueueConsumerImpl.java | 276 | 9 | 13 |
| ConnectionHandler.java | 335 | 5 | 8 |
| UnAckedMessageTracker.java | 338 | 1 | 2 |
| HandlerState.java | 112 | 1 | 2 |
| **Set (distinct commits)** | **13244** | **115** | **155** |

Fix share of all commits to this set: 74% (115/155). Distribution in time is very uneven: 54 fixes in the 21 months to Aug 2026, 61 in the three months Sep-Nov 2026 (9 / 26 / 26 per month). Per calendar year for the same files (title contains "fix"): 2020: 30, 2021: 35, 2022: 56, 2023: 30, 2024: 37, 2025: 33, 2026: 80. So the long-run rate is a steady ~30-55 fixes a year for six years; 2026 is a surge on top of that, not a new phenomenon.

### 1. Fix timeline

Classes: P principled, L local patch, R revert, N not state-related. "found": I = linked issue / user report, A = code audit (bug described from reading code, no issue), V = found while reviewing or following up another fix, F = flaky test / CI failure analysis, O = old PR (opened 2021-2025-01) revived and merged in Oct 2026, `-` = unclear, `?` = merged before 2025-11 (PR body not in the data set; classified from diff and commit title).

Basis of classification: PR bodies were read for all 78 fixes that have one; diffs of the main files were read for about 45 PRs (all chain members in section 2 and every P row). About 25 small fixes merged before 2025-11 (mostly RC8/RC9 rows marked `?`) were classified from the commit title and the size/shape of the diff only; treat their class and RC as approximate.

N rows (8, not in the table): #24059, #24071, #24102, #24184, #25287, #27111, #27630, #27387 (config/metadata propagation, API contract, protocol feature, executor selection, V5 TC discovery).

| PR | merged | what broke | how fixed | class | RC | found |
|---|---|---|---|---|---|---|
| #23713 | 2024-12-13 | startMessageId wrong for a chunked message id | special-case chunk id when deriving start id | L | RC8 | ? |
| #23738 | 2024-12-20 | payload buffers leaked on early-return paths of sendAsync | add release() on each early return + try/finally | L | RC7 | ? |
| #23761 | 2024-12-20 | pending sends never completed if closeAsync ran with no connection | move closeAndClearPendingMessages out of the cnx!=null branch | L | RC3 | ? |
| #23693 | 2024-12-20 | reader start-id filter dropped messages after blue-green cluster switch | reset filter state on cluster redirect | L | RC9 | ? |
| #23791 | 2024-12-31 | interceptor saw released message data in onSendAcknowledgement | reorder release after interceptor call | L | RC7 | ? |
| #23824 | 2025-01-09 | failed DLQ/retry producer future cached forever; producers leaked | failure counters + recreate under createProducerLock | L | RC3 | ? |
| #23841 | 2025-01-14 | acknowledgeCumulativeAsync blocked with ackReceipt enabled | complete/flush on the missing path | L | RC3 | ? |
| #23853 | 2025-01-17 | close racing reconnect left an orphan producer on the broker | CAS changeToConnecting; add synchronized to closeAsync/failPendingMessages/processOpSendMsg; state re-checks | L | RC1 | ? |
| #23943 | 2025-02-10 | redeliver of 1 message dropped 2 (peek-then-poll on shared queue) | atomic pollIf() replaces peek+poll | P | RC2 | ? |
| #23859 | 2025-02-18 | retry topic broken for Exclusive subscriptions | special case | L | RC8 | ? |
| #23697 | 2025-02-21 | geo-replication dedup vs producer sequence ids (mostly broker) | repl producer marks/keeps source position | L | RC9 | ? |
| #24061 | 2025-03-15 | broken batched message built on a failure path | guard | L | RC8 | ? |
| #24104 | 2025-03-24 | pattern subscription regression when broker-side evaluation disabled | restore client-side filtering path | L | RC8 | ? |
| #24178 | 2025-05-07 | repl producer with several schema versions: leak, lost messages, stuck state | new flag pauseSendingToPreservePublishOrderOnSchemaRegFailure; RegisteringSchema handled at more sites; CAS helper | L | RC3 | ? |
| #24282 | 2025-05-12 | regression of #24178: producer stuck after discarding an incompatible-schema message | extra local flag so the next registration is triggered | L | RC3 | I |
| #24366 | 2025-06-05 | compaction reader reconnect loop deadlocked topic deletion | connectionFailed() returns boolean to stop retry; unrecoverable-error check | L | RC1 | ? |
| #24356 | 2025-06-06 | undecryptable+compressed message discarded instead of delivered | skip decompression when decryption failed | L | RC8 | ? |
| #24401 | 2025-06-11 | operations on a Failed consumer hung (txn buffer snapshot load deadlock) | new failReason field; fail fast when state==Failed | L | RC3 | ? |
| #24404 | 2025-06-17 | NPE on seek with null topic in TopicMessageId | null check | L | RC8 | ? |
| #24443 | 2025-06-24 | negative unacked count in transactions | add batch size to ack request | L | RC7 | ? |
| #24189 | 2025-07-02 | replicator overran producer send queue | repl-producer special case | L | RC9 | ? |
| #24476 | 2025-07-02 | NPE in negativeAcknowledge when child consumer already removed | null check | L | RC2 | ? |
| #24537 | 2025-07-22 | topics-pattern consumer incompatible with older brokers | compat branch | L | RC9 | ? |
| #24554 | 2025-07-25 | client auto-update re-created a deleted partitioned topic | pass createIfNotExist=false | L | RC9 | ? |
| #24599 | 2025-08-05 | unknown exceptions not retried on create | widen retriable set | L | RC8 | ? |
| #24610 | 2025-08-12 | zero-queue consumer accepted batch via MessagePayloadProcessor | guard | L | RC8 | ? |
| #24663 | 2025-08-26 | DLQ send looped forever on schema validation failure | skip validation for DLQ | L | RC8 | ? |
| #24698 | 2025-09-05 | TopicListWatcher not closed by closeAsync | close on all paths | L | RC3 | ? |
| #24725 | 2025-09-11 | same recyclable bitset recycled by two threads | ConcurrentSkipListMap + atomic pollFirstEntry | P | RC2 | ? |
| #24752 | 2025-09-17 | TopicListWatcher retry behaviour change caused regression | roll back earlier change | R | RC3 | ? |
| #25006 | 2025-11-24 | NPE: listener processed queued messages after close | state check in listener; make unAckedMessageTracker final | L | RC1 | I |
| #25007 | 2025-11-24 | PIP-84 epoch filter was never applied on the listener path | add the epoch check at the listener site | L | RC4 | A |
| #25008 | 2025-11-24 | isValidConsumerEpoch released and recycled the same message | drop the extra recycle() | L | RC7 | A |
| #25106 | 2025-12-24 | numMessagesInBatch=0 from foreign client made resend skip; producer/replicator stuck | clamp count | L | RC9 | I |
| #25208 | 2026-02-04 | isDuplicate() read a bitset recycled by flush | delete the Recycler use (plain ConcurrentBitSet) | P | RC2 | I |
| #25207 | 2026-02-06 | sendComplete() callback re-entered and its retry was wiped by pendingMessages.clear() | drain a counted snapshot instead of forEach+clear | L | RC5 | I |
| #25188 | 2026-02-06 | topic watcher missed changes across metadata session loss | periodic reconciliation + hash check (mostly broker) | P | RC9 | I |
| #25229 | 2026-02-09 | chunked message not redelivered on Shared (only last chunk id sent) | send all chunk ids | L | RC8 | I |
| #25317 | 2026-03-16 | send in terminal state sat in pendingMessages until sendTimeout | state check in processOpSendMsg, fail immediately | L | RC3 | A |
| #25437 | 2026-04-01 | AUTO_PRODUCE producer reconnect with stale schema | refresh schema on IncompatibleSchema | L | RC9 | - |
| #25578 | 2026-04-24 | receiver-queue autoscale hint computed from racy size() | clamp value | L | RC2 | A |
| #25725 | 2026-05-09 | close in RegisteringSchema skipped CloseProducer -> broker-side producer leak | add RegisteringSchema to the state condition | L | RC9 | - |
| #25805 | 2026-05-25 | incomingMessagesSize went negative; close failed | increment size before offer | L | RC7 | - |
| #25916 | 2026-06-03 | unacked entries kept after unsubscribing a topic (backoff tracker) | call removeTopicMessages on second tracker | L | RC8 | A |
| #26009 | 2026-06-12 | regression of #25929: redirect URL pinned across reconnects | only keep pin for explicit-host mode | L | RC3 | I |
| #26026 | 2026-06-14 | compaction raw reader reconnect stall blocked forced delete (follow-up to #26016) | fail pending on non-retriable connect failure | L | RC1 | F |
| #26135 | 2026-07-03 | client ackSet not synced with broker -> acked messages sent to DLQ | apply broker ackSet to local bitset | L | RC9 | I |
| #26001 | 2026-07-26 | multi-topic batch ack removed all ids from tracker (wrong variable) | use per-consumer list | L | RC8 | A |
| #25857 | 2026-07-27 | hasMessageAvailable threw before first receive (null startMessageId) | null-safe comparison | L | RC8 | I |
| #26476 | 2026-09-09 | regression of #25317: memory released twice in terminal-state path | remove duplicate release | L | RC7 | A |
| #26477 | 2026-09-09 | DLQ candidate removed with batch-level key, never matched | use entry-level id | L | RC8 | A |
| #26456 | 2026-09-10 | send timeout released op.cmd on timer thread while event loop still writing it (frame corruption) | new OpSendMsg.writeEventLoop + volatile cmd; defer release to that loop | L | RC6 | - |
| #26540 | 2026-09-11 | V5 producer applied no backpressure (ProducerImpl hook) | reserve before queueing | L | RC6 | I |
| #26548 | 2026-09-12 | ack-timeout tracker filled on non-persistent topics (no-op ack tracker never removes) | do not track on non-persistent | L | RC9 | A |
| #26455 | 2026-09-14 | buffer leaks/double release on 7 send-failure paths | state and enforce single-owner rule per failure point | P | RC7 | A |
| #26594 | 2026-09-16 | ack group size check ignored batch-index acks | combined size check | L | RC8 | A |
| #26641 | 2026-09-25 | follow-up to #26455: failure callback closing producer -> double cleanup; chunk loop continued after failure | centralize failed-op cleanup; re-check cnx/epoch/state in recovery loop | P | RC5 | V |
| #26733 | 2026-09-29 | connection opened after close was never released (unpooled mode) | releaseConnection in the Closing/Closed branch | L | RC1 | I |
| #26661 | 2026-10-01 | permit of last chunk lost when chunked message discarded | return permit | L | RC7 | I |
| #26814 | 2026-10-12 | zero-queue receiveAsync never completed after reconnect (issue from 2022) | count pending async receives under the reconnect lock | L | RC7 | I |
| #26658 | 2026-10-15 | pendingChunkedMessageUuidQueue never shrank | remove on completion | L | RC7 | I |
| #26726 | 2026-10-15 | seek boundary filter dropped a message without returning its permit | return permit | L | RC7 | I |
| #26909 | 2026-10-16 | follow-up to #26726: chunk-id map entry leaked for filtered message | register after filter | L | RC7 | V |
| #26084 | 2026-10-16 | chunk reassembly state mutated from IO thread and pinned executor unsynchronized (UAF) | one lock for all chunk bookkeeping, callbacks outside lock | P | RC2 | A |
| #26550 | 2026-10-16 | chunking decided (not performed) on non-persistent topics | guard at decision point | L | RC8 | A |
| #27001 | 2026-10-21 | follow-up to #26814: permit sent for already cancelled receive | isDone() check | L | RC2 | V |
| #21767 | 2026-10-21 | forEach+clear+reset on incoming queue raced with enqueue/receive: leaks, UAF, size and permit drift | atomic per-message drain; delete resetIncomingMessageSize; return exact discarded count | P | RC2 | O |
| #27026 | 2026-10-21 | repl producer paused forever after incompatible schema until unload | retry timer + backoff + generation counter + failed flag | L | RC3 | I |
| #23830 | 2026-10-23 | interceptor close() never called | closeInterceptors() once-flag | L | RC8 | O |
| #21928 | 2026-10-23 | acks with group time 0 failed/lost while consumer Connecting | treat Connecting as not-subscribed; queue and flush after subscribe | L | RC1 | O |
| #27024 | 2026-10-23 | producer left registered when encryption key load failed | close + cleanup on that path | L | RC3 | I |
| #15144 | 2026-10-24 | zero-queue batch rejection closed before failing the pending receive | reorder via executor | L | RC6 | O |
| #27062 | 2026-10-24 | regression of #21928: flush ran after FLOW -> acked messages redelivered | move flush before flow | L | RC6 | F |
| #27067 | 2026-10-24 | partial batch acks survived seek / restored by late write failure | generation counter for ack cleanup, new map per generation | P | RC4 | A |
| #20032 | 2026-10-24 | epoch bumped during reconnect never reached broker; consumer discarded everything | send redeliver with current epoch after subscribe | L | RC4 | O |
| #13280 | 2026-10-24 | DLQ kept pooled message the app released | unpooled copy | L | RC7 | O |
| #27087 | 2026-10-23 | follow-up to #27062: zero-queue permits still sent before acks; lock-order fix for interceptors | move flush again; call interceptors outside lock | L | RC6 | V |
| #27081 | 2026-10-23 | late failure of a superseded subscribe/create attempt tore down the live connection | per-attempt epoch for consumers, isSupersededAttempt/endAttempt under handler lock | P | RC4 | F |
| #27068 | 2026-10-24 | receiver queue growth during reconnect double-counted permits | explicit ReceiverQueuePermitPhase enum under dedicated lock | P | RC2 | A |
| #27063 | 2026-10-27 | child consumer created during pause()/resume() kept stale pause state | start paused, reconcile under pauseMutex after publication | L | RC2 | A |
| #27162 | 2026-10-30 | reconsumeLaterAsync(Messages) completed before work finished | await all | L | RC8 | A |
| #27203 | 2026-10-31 | follow-up to #27026: producer left in RegisteringSchema after pending op timed out | reset state + bump generation in failPendingMessages | L | RC3 | V |
| #27069 | 2026-10-31 | batch DLQ forward acked source after first send; candidates published late | restructure candidate bookkeeping; ack after all sends | P | RC2 | A |
| #27160 | 2026-11-02 | txn dropped on multi-topics cumulative ack | pass txn | L | RC8 | A |
| #27161 | 2026-11-02 | custom properties dropped on cumulative reconsumeLater | pass properties | L | RC8 | A |
| #27210 | 2026-11-02 | follow-up to #27079: retained batch after failed flush got wrong messages; empty child batch stalled | guards on retry path | L | RC3 | V |
| #27301 | 2026-11-02 | multi-topics redeliver bumped epoch on executor; sync receive() returned stale message | bump epoch before returning; epoch check in internalReceive | L | RC6 | I |
| #27146 | 2026-11-03 | batch-index ack lost between lookup and clear during concurrent flush | retry loop when bitmap replaced | L | RC2 | I |
| #27278 | 2026-11-03 | permit lost when multi-topics consumer with listener drops queued messages | return permit in discard path | L | RC7 | A |
| #27200 | 2026-11-04 | follow-up to #27087: listener/resume permits still preceded acks on reconnect | serialize with subscribe; defer credit | L | RC6 | V |
| #27112 | 2026-11-04 | follow-up to #27024: creation outcome depended on key-load vs connect order | firstKeyLoad future + timeout flag | L | RC6 | V |
| #27211 | 2026-11-05 | stale resend task marked producer Ready for a superseded attempt | isSupersededAttempt check at one more site | L | RC4 | A |
| #27134 | 2026-11-04 | topic watcher stuck Failed after one slow WATCH | keep retrying | L | RC3 | A |
| #27399 | 2026-11-06 | onAckTimeoutSend missed messages (flaky test root cause) | report all redelivered | L | RC8 | F |
| #27300 | 2026-11-06 | multi-topics seek of one partition dropped other partitions messages, over-credited permits, duplicate loops | global duringSeek flag -> per-instance seekingConsumers set + consumersPausedForSeek | P | RC2 | I |
| #27135 | 2026-11-08 | failed child stays in consumers map; pattern never re-subscribes | remove failed children; recheck | L | RC3 | A |
| #27478 | 2026-11-09 | consumer failed inside constructor before client registered it; leaked | re-check terminal state after add | L | RC2 | A |
| #27529 | 2026-11-09 | same hang as #25317 on the batched path (state checked before lock) | repeat terminal-state check under lock | L | RC2 | A |
| #27566 | 2026-11-10 | memory reserved after offer; concurrent receive released first (same line as #25805) | reserve before offer | L | RC7 | F |
| #27567 | 2026-11-10 | timeout completed callback before releasing memory/permit | release before callback | L | RC7 | F |
| #27587 | 2026-11-11 | pre-seek messages still in executor hop delivered after #27300 seek completed | per-consumer seekCount generation stamped on each message | P | RC4 | F |
| #27597 | 2026-11-12 | batchReceive waited forever with partitions paused | resume when batch receive pending | L | RC3 | F |
| #27592 | 2026-11-23 | seek ByteBuf leaked on 3 error returns | release on each | L | RC7 | A |
| #27704 | 2026-11-25 | messages dropped by seek check (#27300/#27587) not released | release() | L | RC7 | A |
| #27452 | 2026-11-26 | partitions whose subscribe failed never retried; close missed in-flight children | track pending topics + publications; closeCompletion | L | RC3 | A |
| #27728 | 2026-11-26 | messages dropped after close not released (found reviewing #27704) | release() | L | RC7 | V |
| #27697 | 2026-11-30 | seek selected a child that was replaced; discarded the replacement messages (found testing #27452) | snapshot instances; identity checks; reject replaced child | P | RC4 | V |

**Counts (115 fix commits): P 15 · L 91 · T 0 · R 1 · N 8.** (T is 0 by construction: the list is commits that touch the main files.)

**Root causes (107 non-N):** RC1 6 · RC2 15 · RC3 18 · RC4 7 · RC5 2 · RC6 8 · RC7 19 · RC8 21 · RC9 11. Concurrency/lifecycle causes (RC1-RC7) are 75 of 107 (70%); plain sequential errors (RC8) 21; cross-component contract mismatches (RC9) 11. The largest single categories are accounting drift (RC7: permits, memory reservation, pooled buffers) and "state/future not reset on the alternate path" (RC3).

**How the bugs were found** (the 78 non-N fixes for which a PR body is available, essentially those merged since 2025-11): code audit 29 (37%), linked issue 21 (27%), follow-up/review of another fix 10 (13%), flaky-test analysis 8 (10%), revived old PRs 6 (8%), unclear 4. For the Sep-Nov 2026 surge alone (58 non-N): audit 23, issue 11, follow-up 10, flaky 7, old PR 6, unclear 1. So roughly 4 in 10 of the recent fixes were found by reading the code, not by an incident — the fix count measures audit effort as much as defect inflow. Two caveats in the other direction: (a) six of the Oct 2026 merges are PRs first opened between Dec 2021 and Jan 2025 (#13280, #15144, #20032, #21767, #21928, #23830) — known, reproducible bugs that stayed unfixed for 21 months to almost 5 years; (b) #26814 fixes an issue filed in 2022 (#15679).

### 2. Fix-on-fix lineage

**Chain A — seek on a (multi-topics) consumer.** 2020-02-24 → 2026-11-30 (6.8 years, still moving).
#6345 (2020, introduces the `duringSeek` flag) → #9670 (2021, "refactor seek to reuse common logic") → #10414 → #11826 → #20242 (2023-05 "Seek should be thread-safe") → reverted the same week (7b54664c36) → redone (0acf8f89d6) → #21945 (2024-01, adds a `duringSeek` flag to `MultiTopicsConsumerImpl`) → #22201 (2024-03, replaces the boolean in `ConsumerImpl` by `seekStatus` enum + `seekFuture`) → #22363 (adds `hasSoughtByTimestamp`) → #23502 (special-cases that flag with `startMessageIdInclusive`) → #26726 (2026-10-15, permit lost in the seek boundary filter) → #26909 (follow-up: chunk-id entry leaked by the same filter) → #27067 (stale batch acks survive seek; adds `ackGeneration`) → #21767 (clear after seek races with receive) → #27300 (2026-11-06: global `duringSeek` → per-instance `seekingConsumers` + `consumersPausedForSeek`) → #27587 (11-11: #27300 still lets pre-seek messages through an executor hop; adds `seekCount` stamped on every message) → #27592 (seek ByteBuf leak on 3 early returns) → #27704 (11-25: messages dropped by the #27300/#27587 check were never released) → #27728 (11-26: same for the closed-consumer drop, "came up in the review of #27704") → #27697 (11-30: seek hits a child that was replaced; identity snapshot).
Evidence: `git log -L264,345:MultiTopicsConsumerImpl.java` (the `receiveMessageFromConsumer` hand-over block) lists 8 fix PRs, 6 of them inside 33 days (#27068, #27301, #27300, #27587, #27704, #27728; #21945 and #23345 earlier); #27704's body names #27587, #21945 and #27300 as the origin of the code it patches; #27587's body says the flaky test "still fails" after #27300. In-window part: 10 PRs in 46 days.

**Chain B — what is sent first on a (re)subscribed connection.** 2026-10-23 → 2026-11-04 (12 days, 7 PRs in and around the same ~25 lines, `ConsumerImpl.java:1086-1110`).
#21928 (queue acks while Connecting, flush after subscribe) → #27062 (next day: #21928's flush ran after FLOW, test "fails on master since #21928"; move the line up) → #27087 (review comment on #27062: zero-queue permits still precede it; move it again, plus a lock-order fix for interceptors) → #20032 (send the current consumer epoch before permits) → #27068 (permits during reconnect; new lock + phase enum) → #27081 (attempt epoch) → #27200 (listener-completion and `resume()` permits still precede acks; "follows the reconnect ordering fix in #27087"). `git log -L1086,1110:ConsumerImpl.java` shows four of them within two days. The ordering rule "on a new subscription: pending acks, then epoch, then permits" is now encoded as statement order plus comments inside one callback; it was never stated before these PRs.

**Chain C — sends that never complete / are released twice when the producer ends.** 2024-12-20 → 2026-11-10 (23 months).
#23761 (pending sends not completed on close without cnx) → #25317 (terminal-state check in `processOpSendMsg`) → #26476 (regression: #25317 released memory twice) → #26456 (timeout path released `op.cmd` on the timer thread while the event loop still wrote it; adds `OpSendMsg.writeEventLoop`, `ProducerImpl.java:1865`) → #26455 (buffer ownership on 7 failure paths) → #26641 ("follows up on #26455": double cleanup when a failure callback closes the producer) → #27210 (follow-up to #27079 on retained batches) → #27529 (the #25317 hang again on the batched path: state is read before the producer lock is taken) → #27567 (timeout path completed the callback before releasing memory/permits).

**Chain D — producer `RegisteringSchema` state.** 2025-05-07 → 2026-10-31 (18 months).
#24178 (adds flag `pauseSendingToPreservePublishOrderOnSchemaRegFailure`, lets more sites accept `RegisteringSchema`) → #24282 (5 days later, "regression of #24178": producer stuck) → #25437 (reconnect with stale AUTO_PRODUCE schema) → #25725 (close while `RegisteringSchema` skipped CloseProducer: one condition listed `Ready` only) → #27026 (paused forever until unload: adds `schemaRegistrationBackoff`, `schemaRegistrationGeneration`, `schemaRegistrationRetryTask`, `schemaRegistrationFailed`, `ProducerImpl.java:213-217`) → #27203 (10 days later, follow-up: a timed-out op leaves the producer in `RegisteringSchema`; resets four of those fields in `failPendingMessages`).

**Chain E — grouped/batch-index ack tracker.** 2025-09-11 → 2026-11-03 (14 months).
#24725 (bitset recycled by two threads; atomic `pollFirstEntry`) → #25208 (still a use-after-recycle in `isDuplicate`; deletes the Recycler) → #26594 → #21928 → #27067 (generation for cleanup) → #27146 (ack lost between lookup and clear; retry loop).

**Chain F — zero-queue consumer.** #26814 (2022 issue) → #27001 (9 days, "follow-up to #26814": permit for a cancelled receive) → #15144 → #27087 → #27200.

**Chain G — incoming-queue memory accounting.** #25805 (2026-05, increment size before `offer`) → #21767 → #27566 (2026-11, the memory *reservation* on the very next line was left after `offer`; `git log -L1018,1044:ConsumerBase.java` shows exactly these two).

**Reverts / regressions caused by a fix:** #24752 (rollback of a watcher retry change), #24282 (of #24178), #26476 (of #25317), #27062 (of #21928), #26009 (of feature #25929). Outside the window but same code: #17318 → revert → #18478 (2022, epoch filter in batch receive) and the #20242 revert above. So only 4-5 of 107 fixes repair damage done by an earlier fix; the dominant pattern is not "fix breaks something" but "fix covers one path, the sibling path is found later" (#25317→#27529, #26726→#26909, #27300→#27587→#27704→#27728, #27062→#27087→#27200, #25805→#27566, #26814→#27001).

### 3. Implicit state machine

**Consumer (one `ConsumerImpl`)**

| Field | Type | Guard | file:line | Writers |
|---|---|---|---|---|
| `state` | enum `State` (9 values; consumer uses 6) | atomic updater; no transition check in `setState` | HandlerState.java:35, :99 | 10 unconditional `setState` sites in ConsumerImpl.java (e.g. :534, :545, :552, :1008, :1112, :1173, :1396, :1409, :1436, :3885) + CAS helpers from ConnectionHandler.java:214, :250; app thread, IO thread, timer |
| `clientCnx` | volatile ref | CAS | ConnectionHandler.java:43 | IO thread, timeout threads (`endAttempt` :307) |
| `epoch` (attempt) | volatile long | incremented in `switchClientCnx` under consumer monitor | ConnectionHandler.java:55 | IO thread |
| `duringConnect` | AtomicBoolean | CAS | ConnectionHandler.java:57 | any |
| `consumerEpoch` (PIP-84) | volatile long | atomic updater; `synchronized(this)` at some sites | ConsumerBase.java:137 | app thread (redeliver), pinned executor |
| `receiverQueuePermitPhase` | enum (3) | `receiverQueuePermitLock` | ConsumerImpl.java:168-176 | IO thread, app thread (resize) |
| `availablePermits` | volatile int | atomic updater | ConsumerImpl.java:164 | IO, app, executor |
| `seekStatus` | AtomicReference enum (3) | CAS | ConsumerImpl.java:204, :3868 | app thread, IO thread |
| `seekFuture`, `seekMessageId`, `startMessageId`, `lastDequeuedMessageId` | volatile | none (some writes under `synchronized(this)`) | ConsumerImpl.java:205, :202, :200, :178 | app, IO, executor |
| `seekCount` | AtomicLong | "updated on the connection's thread" (comment) | ConsumerImpl.java:209 | IO thread |
| `hasSoughtByTimestamp` | volatile boolean | none; saved/restored by hand on failure (:3109-3136) | ConsumerImpl.java:284 | app thread |
| `paused`, `hasReachedEndOfTopic`, `failReason` | volatile | `resume()` synchronized; others none | ConsumerImpl.java:240, :215, :286 | app, IO |
| `incomingMessages`, `incomingMessagesSize` | queue + volatile long | `incomingQueueLock`, which is a **no-op lock** for Shared/Key_Shared (ConsumerBase.java:210-214); `take()` never takes it | ConsumerBase.java:99, :121, :125 | IO thread, app thread, executor |
| chunk state (`chunkedMessagesMap`, `pendingChunkedMessageCount`, uuid queue) | map/int/queue | `chunkedMessageLock` (since #26084) | ConsumerImpl.java:242-251 | IO thread, pinned executor |
| `waitingOnReceiveForZeroQueueSize`, `waitingOnListenerForZeroQueueSize` | volatile boolean | `zeroQueueLock` / consumer monitor, mixed | ZeroQueueConsumerImpl.java:43-46 | app, IO, listener executor |
| ack tracker: `ackGeneration`, `pendingIndividualBatchIndexAcks` (map swapped per generation), `acksPending` | long / volatile map / volatile boolean | `pendingAcksLock` for the first; RW `lock` for receipts | PersistentAcknowledgmentsGroupingTracker.java:76-99 | app, event loop, IO |

Locks a consumer path may hold: consumer monitor (`synchronized(this)`, 25 occurrences in ConsumerImpl), `receiverQueuePermitLock`, `incomingQueueLock`, `chunkedMessageLock`, `zeroQueueLock`, the tracker's RW lock and `pendingAcksLock`, `createProducerLock`. The only written lock-order rule is the two-line comment at ConsumerImpl.java:166-167 (added by #27068).

**Multi-topics parent adds, per child:** membership in `consumers` (MultiTopicsConsumerImpl.java:91), in `seekingConsumers` (:122), in `consumersPausedForSeek` (:124), in `pausedConsumers` (:105), an entry in `partitionPublications` (:100), plus parent `paused` under `pauseMutex` (:110-111), `closeCompletion` (:101), `partitionsAutoUpdateTimeout`/`partitionsAutoUpdateFuture` (:113-115), and its own `consumerEpoch`.

**Producer:** `state` (all 9 values) · `clientCnx` + `epoch` · `schemaRegistrationGeneration`, `schemaRegistrationRetryTask`, `schemaRegistrationFailed` (ProducerImpl.java:215-217, "guarded by the producer lock") · `pauseSendingToPreservePublishOrderOnSchemaRegFailure` (:212) · `errorState` (:202) · `batchFlushTask` (:194) · `firstKeyLoad` + `firstKeyLoadTimeoutScheduled` (:174-176) · `isLastSequenceIdPotentialDuplicated` (:166) · `registeredWithoutSchemaForAutoProduceBytes` (:182) · per-op `OpSendMsg.cmd` (volatile) and `writeEventLoop` (:1865). 29 `synchronized` occurrences.

**Which combinations are legal?** Not stated anywhere. `HandlerState` offers three CAS helpers that encode a few legal edges (→Ready from Uninitialized/Connecting/RegisteringSchema, :69-76; →Connecting from Uninitialized/Ready/RegisteringSchema, :90-97; Ready→RegisteringSchema, :82) but `setState(State)` (:99) is an unconditional write used at 19 sites in the consumer classes (10 in ConsumerImpl, 9 in MultiTopicsConsumerImpl) and 5 in ProducerImpl (:1510, :2400, :2408, :2423, :2481). Two fixes merged five days apart disagree about the enum: `ConsumerBase.isTerminalState()` (ConsumerBase.java:840-844, added by #27478) documents Closing/Closed/Failed as "a state it does not leave", while `unsubscribeAsync` (ConsumerImpl.java:549-552, rewritten by #27200) moves `Closing → Ready` when the broker rejects the unsubscribe. #25725 is the same class of error from the other side: `RegisteringSchema` was added as a state but one `currentState != State.Ready` condition was never widened. I cannot derive from code or docs whether e.g. (`Connecting`, `seekStatus=COMPLETED`, permit phase `INITIALIZED`) is reachable or intended; `connectionOpened` has a branch for a non-`NOT_STARTED` seek status (:1020-1022) which suggests "seek pending across a reconnect" is a real, unnamed state.

**State-space estimate.** Consumer booleans/enums only: 6 (state) × 2 (cnx) × 2 (attempt current/superseded) × 2 (`duringConnect`) × 3 (permit phase) × 3 (`seekStatus`) × 2 (`paused`) × 2 (`hasSoughtByTimestamp`) × 2 (`failReason`) × 2 (`hasReachedEndOfTopic`) = **6,912** combinations, before the three unbounded generation counters (`consumerEpoch` vs. the broker's, `seekCount` vs. each queued message's stamp, connection `epoch`) and the permit integer. The states the design appears to mean: ~6 lifecycle states × a subscribe sub-phase (3, only while Connecting/Ready) × seek (3) with most cross-products excluded — on the order of **20-30**. Producer: 9 × 2 × 2 × 2 × 2 × 2 × 2 × 3 × 2 = **3,456** vs. roughly a dozen intended. For a multi-topics parent each child carries 5 independent membership bits (32 combinations per child) of which about 6 are meaningful.

### 4. Stated design

- **No client threading/ownership document.** `ARCHITECTURE.md:63-84` says outright that Pulsar has no documented concurrency model. None of the ten files has a class-level comment saying which thread owns which field; only 4 "Guarded by" remarks exist across them (ConsumerImpl 1, ProducerImpl 2, ack tracker 1) and all four were written by the 2026 fixes.
- **PIP-84** (`pip/pip-84.md`) is the one design doc for this area. It states two rules as prose (lines 95-96: reset the epoch on reconnect; "Increase epoch must before clear consumer incommingQueue"). Fixes that restore exactly these rules: #25007 (cites PIP-84 in its title; the listener path "wasn't covered" by the 2022 implementation), #20032 (reconnect vs. epoch; PR open since 2023-04), #27301 (multi-topics bumped the epoch on an executor hop, i.e. after `receive()` could run). So a stated invariant existed and was still violated in three places for 3-4 years, because nothing checks it.
- **PIP-83** (pooled messages) says only that `getData`/`getValue` stay thread-safe (`pip/pip-83.md:77`); it does not say who releases a message that is dropped before delivery — the subject of #25008, #13280, #21767, #27704, #27728.
- **Fix PRs cite PRs, not design.** Of the 78 fix bodies available, PIP-84 is cited by 2 (#25007, #20032); the rest justify the change by a step-by-step interleaving and by reference to earlier PRs (#27704 → #27587/#21945/#27300; #27063 → #14566/#25009; #27529 → #25317). Several recent ones do the design work inside the PR body (#27067 names four "execution roles" and a generation table; #27068 gives the before/after permit arithmetic; #26455 states the single-owner rule) and leave precise comments at the declaration (ConsumerImpl.java:166-167, :205-208, :246-250; ConsumerBase.java:1402-1408; ack tracker :76-81). That knowledge is now in the code, but scattered per field.
- **Tests replay scenarios.** Every fix adds a regression test for its interleaving, often by blocking `internalPinnedExecutor` by hand (#27587, #27704, #27728). No test asserts a cross-cutting invariant (permit conservation, exactly-once release) over random or exhaustive schedules; there is no jcstress/jqwik/Lincheck use in the repository (`rg -il 'jcstress|jqwik|lincheck'` finds nothing outside docs). #27068 reports an out-of-tree jcstress reproducer (5,678 observations) that was not committed.

### 5. Net complexity effect

- Lines in the ten main files, 24 months: fixes **+3716 / −1485 (net +2231)**; all 155 commits +5011 / −2386 (net +2625, of which the slog logging conversion #25507 is +642/−575). Fixes are 85% of net growth, and that growth is 17% of the files' current 13,244 lines. 61 fixes since 2026-09 account for net +1493 of it.
- By class: L 91 fixes, net +1351; P 15 fixes, net +798; N/R +82. Principled fixes are not smaller: they add a concept and keep the old ones.
- New state introduced by fixes (verified with `git log -S`): `failReason` (#24401, ConsumerImpl.java:286); `deadLetterProducerFailureCount`/`retryLetterProducerFailureCount` (#23824, :235-237); `chunkedMessageLock` (#26084, :251); `receiverQueuePermitLock` + `ReceiverQueuePermitPhase` (#27068, :168-176); `seekCount` + `MessageImpl.consumerSeekCount` (#27587, :209, MessageImpl.java:90); `seekingConsumers`, `consumersPausedForSeek` (#27300, MultiTopicsConsumerImpl.java:122-124); `partitionPublications`, `closeCompletion`, `topicsForPartitionUpdate` (#27452, :97-101); `isSupersededAttempt`/`endAttempt` (#27081, ConnectionHandler.java:297-308); `pendingAcksLock`, `ackGeneration` (#27067, tracker :79-81); `interceptorsClosed` (#23830, ConsumerBase.java:115); `pauseSendingToPreservePublishOrderOnSchemaRegFailure` + `HandlerState.compareAndSetState` (#24178, ProducerImpl.java:212, HandlerState.java:78); `schemaRegistrationBackoff/Generation/RetryTask/Failed` (#27026, ProducerImpl.java:213-217); `firstKeyLoad`, `firstKeyLoadTimeoutScheduled` (#27112, :174-176); `OpSendMsg.writeEventLoop` + volatile `cmd` (#26456, :1865). That is ~20 new fields, 3 new locks and 3 independent generation counters (attempt epoch for consumers, seek count, ack generation) added to the pre-existing consumer epoch and producer cnx epoch. No new user-facing config switch was added by these fixes.
- Mechanisms deleted by fixes: the Recycler-backed `ConcurrentBitSetRecyclable` in the ack tracker (#25208); the global `duringSeek` boolean in MultiTopicsConsumerImpl (#27300, replaced by two sets); `resetIncomingMessageSize()` and the forEach+clear idiom (#21767); peek-then-poll redelivery filter (#23943); the deferred batch `semaphoreRelease` in `failPendingMessages` (#27567). One non-fix cleanup (#25009) removed redundant pause/resume logic (−12 net) and is itself cited by a later fix (#27063) as part of the cause to reason about.

### 6. Verifiability candidates

| # | Property | Violated by (merged fixes) |
|---|---|---|
| S1 | **Permit conservation.** For one subscription incarnation, `permits sent to broker − messages received` never exceeds the receiver queue size, and every message dropped client-side before delivery returns its permit (liveness: an unpaused consumer with free queue space eventually has ≥ Q/2 outstanding permits). | #26726, #26661, #27278, #21767, #27068, #26814, #27001, #27300, #24443 |
| S2 | **Exactly-once release.** Every pooled message and every `OpSendMsg` buffer/memory reservation/semaphore permit is released exactly once on every path, including drop, timeout, close and failure callbacks. | #23738, #25008, #26476, #26455, #26641, #26456, #13280, #21767, #26084, #25208, #27592, #27704, #27728, #27567, #25805, #27566 |
| S3 | **No delivery across a generation boundary.** After `seek`, `redeliverUnacknowledgedMessages` or a reconnect completes, the application never receives a message that entered the client before it; a response/timeout of attempt *n* never mutates the state of attempt *n+1*. | #25007, #20032, #27301, #27587, #27697, #27081, #27211, #27067 (and #21945, #17318/#18478 earlier) |
| S4 | **Ack before credit.** On a new subscription the broker receives every ack the application made before it receives any permit; an ack accepted by the client is never dropped by a concurrent flush or cleanup. | #21928, #27062, #27087, #27200, #27146 |
| L1 | **Send completion.** Every `sendAsync` future completes within `sendTimeout`, or immediately once the producer is Closed/Terminated/Fenced; after a completed schema registration (success or failure) the producer leaves `RegisteringSchema`. | #23761, #24282, #25207, #25317, #27529, #27026, #27203, #25725 |

Ratings:
- **(i) Explicit state enum + transition function — medium-high.** The enum exists; the missing part is a private `setState` behind a transition table and folding the orthogonal axes (attempt epoch, permit phase, seek status) into one immutable per-incarnation record swapped atomically. #27068 (`ReceiverQueuePermitPhase`) and #22201 (`SeekStatus`) show small explicit enums are accepted in review; the Closing-vs-terminal contradiction (section 3) and #25725 are bugs a transition table makes impossible. Risk: `HandlerState` is shared by producers, consumers, readers, TC handlers and V5.
- **(ii) Small executable model (TLA+/Quint/P) — high for the consumer.** The consumer protocol is four actors (application thread, IO thread, pinned executor, broker) exchanging a queue, a permit counter and three generation numbers. The bugs are 3-6 step interleavings that the PR bodies already write as step tables (#27587, #27301, #20032, #27062, #27067, #27068). A model with S1/S3/S4 as invariants should produce #27587 (message in executor hop when seek completes), #27301 (epoch bump deferred), #20032 (epoch bumped while subscribe in flight), #27062/#27087/#27200 (FLOW before ACK) and #26726 (filtered message keeps its permit) as counterexamples. Medium for the producer: its bugs are ownership bugs along many failure exits rather than protocol interleavings.
- **(iii) Stateful property-based testing against a model — high.** The public API (receive / ack / nack / seek / redeliver / pause / resume / close) with an in-memory fake broker (the unit tests already drive `ConsumerImpl` against a mocked `ClientCnx`) and oracles S1 + S2 (Netty leak detector, memory-limit gauge returning to 0) would cover RC7, the largest category (19 fixes). For the producer, random failure injection at each pipeline stage with "all buffers released, reserved memory = 0, every future completed" as the oracle is exactly what #26455 did by hand for 7 paths.
- **(iv) Deterministic concurrency testing of the real code — medium.** The schedule is spread over Netty event loops, `internalPinnedExecutor`, the listener executor, the `HashedWheelTimer` and application threads that touch `incomingMessages` directly; the first three are injectable (tests already stall the pinned executor to force an order), the application-thread and monitor interleavings need a controlled scheduler (Fray/Lincheck-style) or jcstress harnesses per class, as #27068 did out of tree.

### Evidence for / against the claim in this subsystem

**For**
- A lifecycle spread over ~10 independent fields with ~7,000 nominal combinations and no stated legal set; unconditional `setState` at 24 sites (HandlerState.java:99); two fixes five days apart contradict each other on whether `Closing` is terminal (ConsumerBase.java:840 from #27478 vs. ConsumerImpl.java:552 from #27200).
- 91 of 107 state-related fixes are local (85%): add a release, a state check, a permit return or a reorder at the symptom. Same-site repetition is measurable: 8 fix PRs on the 80-line hand-over block `MultiTopicsConsumerImpl.java:264-345`, 4 in two days on `ConsumerImpl.java:1086-1110`, the same check added at sibling sites months apart (#25317 → #27529; #25805 → #27566; #27704 → #27728).
- Each drop reason in `receiveMessageFromConsumer` (closed / stale epoch / seek) has its own hand-written permit and release rule, each established by a different PR (#25008, #27278, #27704, #27728) — a missing "discard a message" abstraction rather than four independent bugs.
- Seek has been patched continuously for 6.8 years (about 20 fix PRs since #6345, one revert), and the principled rewrite of its multi-topics part (#27300) needed four more fixes in 24 days.
- Known bugs waited years: six PRs opened Dec 2021 - Jan 2025 merged only in Oct 2026; the PIP-84 epoch rule was unenforced on the listener and reconnect paths from 2022 until #25007/#20032.
- Fixes account for 85% of net line growth and added ~20 fields, 3 locks and 3 generation counters; only 5 small mechanisms were deleted.
- The project's own `ARCHITECTURE.md:63-84` concedes there is no documented concurrency model.

**Against**
- The fix count overstates defect inflow: at least 23 of the 58 Sep-Nov 2026 fixes came from code audits and 6 from clearing an old PR backlog; several fix latent leaks on rare failure paths (#27592, #26658) with no user report.
- 15 fixes are principled and several are exactly the right abstraction: per-attempt epoch (#27081), seek generation stamped on messages (#27587), ack-cleanup generation (#27067), an explicit phase enum under one lock (#27068), one lock for chunk bookkeeping with callbacks outside it (#26084), atomic drain replacing reset-and-clear (#21767), deleting the Recycler (#25208), a stated single-owner buffer rule (#26455). The share of P rises from 4 of 49 (8%) before Sep 2026 to 11 of 58 (19%) after.
- Regressions caused by fixes are rare (4-5 of 107) and were caught within days by existing tests (#27062, #24282); follow-ups are mostly "sibling path not yet covered", which is the audit working, not the code getting worse.
- Recent fixes leave the invariant in the code (lock-order and ownership comments at the declarations) and every one ships a deterministic regression test that fails on the old code for the stated reason.
- No fix added a user-facing config switch or changed the wire protocol to paper over a client-side race (the one protocol change, #27111, is a feature).
- 21 of 107 fixes (RC8) are ordinary sequential mistakes (wrong variable, missing argument) that any 13k-line client would accumulate and that say nothing about the concurrency design.

---

## e. Topic policies — `SystemTopicBasedTopicPoliciesService` and the topic-side listener

**Verdict: HOLDS** — a five-year chain of fixes on one per-namespace "cache-init" mechanism, each fixing the hole the previous one left or opened; the two most recent fixes (#27369, #27664) finally state an invariant ("one generation token, every per-namespace mutation inside one `compute` step"), but they state it in ~390 comment lines grafted onto six parallel maps rather than in a state object, and the file grew 2.4x in 24 months, almost entirely from `[fix]` commits. The project's own answer to the design problem is a replacement backend (PIP-469, 291 lines), not this code.

Paths: `STS` = `pulsar-broker/src/main/java/org/apache/pulsar/broker/service/SystemTopicBasedTopicPoliciesService.java`; `TPLW` = `.../broker/service/TopicPolicyListenerWrapper.java`; `AT` = `.../broker/service/AbstractTopic.java`; `SC` = `pulsar-broker-common/src/main/java/org/apache/pulsar/broker/ServiceConfiguration.java`. Line numbers are at HEAD `c790fbed64ce`.

| File | LOC at HEAD | `[fix]` commits 24 mo | all commits 24 mo |
|---|---|---|---|
| `STS` | 1731 (729 on 2024-11-30; 1047 on 2025-11-30; 333 when created by #4955 in 2020) | 16 | 26 |
| `TopicPoliciesService.java` (interface) | 183 | 3 | 6 |
| `TPLW` (created by a fix, #26044) | 171 | 1 | 3 |
| `systopic/NamespaceEventsSystemTopicFactory.java` + `SystemTopicClientBase.java` + `TopicPoliciesSystemTopicClient.java` | 94 + 116 + 219 | 1 | 4 |
| `MetadataStoreTopicPoliciesService.java` (PIP-469 replacement backend, #25707) | 291 | 1 | 3 |

Longer view of `STS`: 86 commits since creation; 32 of them are tagged `[fix]` (all since 2022, when the tag convention started) and about 15 more are untagged "Fix ..." commits from 2020 to early 2022.

### 1. Fix timeline

Last 24 months (2024-11-30 .. 2026-11-30): fixes that touch the service files, plus the three fixes of the topic-side listener path that came out of the same issue (#26037). "Found" = how the bug was found according to the PR body.

| PR | merged | what broke | how fixed | class | root cause | found |
|---|---|---|---|---|---|---|
| #23786 | 2024-12-30 | 3-thread Java-level deadlock on `ConcurrentHashMap` bin locks: the result future was completed inside `policyCacheInitMap.compute`, on the metadata-store thread | moved the completion out of `compute`; added a thread hop (`thenComposeAsync`, still at `STS:767`) | L | RC5 | production thread dump |
| #24097 | 2025-03-29 | topics can never be deleted after the cluster is removed from `replicatedClusters`, when `__change_events` is partitioned and already gone | skip the policy delete if the system topic no longer exists (checks partition 0, `STS:193-210`) | L | RC9 | production |
| #24279 | 2025-05-16 | global policies ignored after topic unload and never applied to the managed-ledger config | made callers combine global + local; removed the meaningless `GetType.DEFAULT` | P | RC8 | not stated (repro steps) |
| #24286 | 2025-05-21 | local and global policies of a topic shared one message key in `__change_events`; after compaction one overwrote the other | distinct key prefix `__G__` for global events (`TopicPoliciesService.java`) | P | RC8 | not stated (repro steps) |
| #24427 | 2025-08-26 | read-modify-write on the mutable cached `TopicPolicies` object: sequential admin updates lost each other (issues open since 2023) | PIP-428: interface takes an updater lambda; per-topic update sequencer (`STS:139`); writes wait until the reader has read the event back (`STS:335`) | P | RC2 | issues #24393, #21303 |
| #24648 | 2025-08-29 | same "cannot delete topic after cluster removal" family, now via `__transaction_buffer_snapshot` | skip when that system topic is gone | L | RC9 | production |
| #24939 | 2025-11-05 | `IllegalStateException: Recursive update`: init-failure cleanup ran synchronously inside `policyCacheInitMap.computeIfAbsent` | executor hop (`exceptionallyAsync`) for the cleanup | L | RC5 | production log |
| #24980 | 2025-12-10 | #24939 did not remove the double cleanup (ran twice, orphan readers) nor the nested map update | redo: `putIfAbsent` + explicit future instead of work inside `computeIfAbsent`; one cleanup; removed #24939's hop | R | RC5 | issue #24977 |
| #26025 | 2026-06-14 | the shared per-namespace init future could stay pending forever (stuck reader; cleanup paths that removed the future without completing it) — every topic of the namespace unloadable until restart | timer + new config `topicPoliciesCacheInitTimeoutSeconds` + OTel counter; cleanup completes the futures it drops; identity-guarded cleanup on the timeout path only | L | RC3 | issue #25294 |
| #26040 | 2026-06-17 | `checkMessageExpiry` (can block 60 s) ran inline in the policy listener, on the single shared broker-client thread | moved to the expiry-monitor thread; new `volatile lastMessageTtlInSeconds` to skip unchanged TTL | L | RC6 | issue #26037 |
| #26042 | 2026-06-17 | every `TopicPolicyListener.onUpdate` ran on that one process-wide thread, so one slow topic stalled policy loading for all namespaces | all policy application for a topic pinned to one ordered-executor thread (`BrokerService#getTopicPoliciesNotifyThread`, `AT:225`, `STS:709`) | P | RC6 | issue #26037 |
| #26044 | 2026-06-18 | initial policy load of a topic could overwrite a newer live update | new `TopicPolicyListenerWrapper`: buffer live updates until the snapshot is applied (`TPLW:63-68`) | P | RC2 | follow-up of issue #26037 |
| #26110 | 2026-06-29 | #26044's wrapper stayed uninitialized when the initial load failed: all later updates buffered forever | complete the wrapper on the failure path (`AT:670`) | L | RC3 | not stated |
| #26132 | 2026-07-02 | a closed reader's late `AlreadyClosedException` cleaned up **by namespace key** and aborted the init of the reload that had replaced it; benign before #26025, a hard topic-load failure after it | identity guard (init-future identity = generation) on the reader-close path too; removed dead `cleanCacheAndCloseReader`, the `closeReader` flag | P | RC4 | flaky test, real race |
| #26513 | 2026-09-10 | `getTopicPoliciesAsync` returned "no policies" for a topic that has some when a bundle bounce landed inside #23786's thread hop: the check was "a future exists", not "this generation finished" | serve reads only from a successfully completed init (`STS:782-783`) | P | RC2 | audit |
| #24256 | 2026-10-20 | metadata-store listeners never unregistered (also `MetadataStoreTopicPoliciesService`) | unregister on close | L | RC7 | audit |
| #27225 | 2026-11-04 | reads during broker shutdown returned "no policy" instead of failing | `closed.get()` checks at four more points (`STS:750, 759, 768, 795`; 10 such checks in the file now) | L | RC1 | audit |
| #27369 | 2026-11-18 | #24427's read-back wait had no bound: a reader that stays connected but stops delivering hung every policy update and left deleted topics fenced; failed init leaked its reader | timer on the wait; "replace stalled reader" recovery; caches, reader, tracker and init future now dropped in one `compute` step; late deliveries of a replaced reader dropped by generation check (`STS:1496-1508`); forced listener replay (`listenerReplayPending`, `STS:132`). +465/-82 in `STS` | L | RC3 | issue #27366 |
| #27664 | 2026-11-28 | the four other "discard an init" paths kept cached policies whose deletion compaction had dropped; plus two faults in #27369's own listener replay (a first pass that ends after its own timeout told listeners all policies were gone) | one `dropInitializationIfCurrent` for every discard path (`STS:1074-1117`); removed the "keep the reader for the retry" special case; init no longer waits for listeners. +226/-142 | P | RC4 | review follow-up of #27369, issue #27612 |

N (not state/concurrency): #24407 (wrong cache metric name), #25289 (sync throw -> failed future, 3 lines).

Not classified here (other files, same feature): #24150, #24254, #24350, #24829, #25312, #27588 — policy priority, orphaned policies on GC, load tolerance.

**Counts (21):** P 8 · L 10 · T 0 · R 1 · N 2.
**Root causes (19 non-N):** RC1 1 · RC2 3 · RC3 3 · RC4 2 · RC5 3 · RC6 2 · RC7 1 · RC8 2 · RC9 2.
**How found (19 non-N):** production report or user issue 12 · not stated 3 · flaky test 1 · audit 3. This subsystem's fixes are mostly incident-driven; the Sep–Nov 2026 audit surge accounts for 3 (#26513, #24256, #27225).

Two caveats on the P count. (a) #27369 is classified L because its trigger fix is a timer plus a recovery mechanism for a fault whose cause is elsewhere (a subscription bound to a closed cursor, #26924), but about half of its diff is the consolidation that #27664 then completes. (b) #24427, #26044 and #27664 are principled and still each added a mechanism (sequencer + tracker; wrapper class; listener-replay bookkeeping).

### 2. Fix-on-fix lineage

**Chain A — the per-namespace cache-init future (2021-11 -> 2026-11, 5 years, 17 steps).** Evidence: same field (`policyCacheInitMap`), same method (`prepareInitPoliciesCacheAsync`), and explicit citations in the PR bodies of #24980, #26132, #26513, #27369, #27664.

- #12773 (2021-11) `TopicPoliciesCacheNotInitException` under load -> retry on the caller side
- -> #12873: the reader #12773 forgot to close on error
- -> #14503 (2022-03): error handler did not clear `policyCacheInitMap`, so no retry was ever possible
- -> #14897: reader-close check compared the wrapper exception, not its cause
- -> #17562 (2022-09): "reader can't recover when get any exception" — state still not cleared on another path
- -> #19746 (2023-03): exception thrown outside the future chain left the init flag `false` forever
- -> #20763 (2023-07): get vs. clean race; introduces `policyCacheInitMap.compute()` as a mutual-exclusion region
- -> #21231 (2023-09): topic load must await the init (wrong retention otherwise) — makes the init future load-bearing for every topic load -> #21445 (bundle unload deadlock caused by #21231, per its body)
- -> #23786 (2024-12): callbacks inside that `compute` deadlock -> thread hop
- -> #24939 (2025-11): nested map update inside `computeIfAbsent` -> executor hop
- -> #24980 (2025-12): redo of #24939; removes the hop, `putIfAbsent`
- -> #26025 (2026-06): future can hang forever -> timeout + fail dropped futures + identity guard on one path
- -> #26132 (2026-07): #26025's fail-fast turned an old benign clobber into a topic-load failure -> identity guard on the second path
- -> #26513 (2026-09): the window #23786's hop opened; "future exists" is not "generation complete"
- -> #27225 (2026-11): closed-service reads
- -> #27369 (2026-11): single `compute` step for reader + tracker + caches; generation check on every delivery
- -> #27664 (2026-11): same step for the remaining four discard paths.

Three steps explicitly repair their predecessor: #24980 <- #24939 (35 days), #26132 <- #26025 (18 days), #27664 <- #27369 (10 days). One step (#26513) repairs a window opened 20 months earlier by #23786.

**Chain B — read-back wait (15 months).** #24427 (2025-08, adds `untilMessageIdHasBeenRead` with no bound) -> #27369 (bounds it; +465 lines of recovery) -> #27664.

**Chain C — listener threading (issue #26037; 4 months, then stable).** #26040 + #26042 (same day) -> #26044 (next day, wrapper) -> #26110 (11 days, wrapper stuck on failure path) -> #26134 (improve: wrapper moved to `AbstractTopic`, namespace-wide replay gated behind new config `topicPolicyListenerReplayEnabled`, `SC:2098`) -> #26277 (refactor: removes `startInitialization()` and the `Optional` fields). This chain ends in a cleanup that deletes code.

**Chain D — "cannot delete topics after removing a cluster" (same guard added at three sites).** #23360 (2024-10) -> #24097 (2025-03, partitioned `__change_events`) -> #24648 (2025-08, transaction-buffer system topic).

### 3. Implicit state machine

Per namespace, the lifecycle "no state -> initializing -> ready -> dropped" is encoded jointly by the following. Nothing is a state enum.

| field | type | guard | file:line | writers (thread) |
|---|---|---|---|---|
| `policyCacheInitMap` | `Map<NamespaceName, CompletableFuture<Void>>`; the value's **identity** is the generation token | CHM; since #27369 its `compute(ns)` is used as the per-namespace critical section (7 call sites: `STS:348, 775, 853, 1083, 1222, 1346, 1500`, + `close()` `:1713-1714` which bypasses it) | `STS:120` | metadata-store thread (`:839-853`), reader callback thread = shared broker-client internal executor (`:1222, :1500`), `pulsar.getExecutor()` timers (`:383, :1000`), namespace ordered executor (`:957`), `ForkJoinPool.commonPool` via the executor-less `thenComposeAsync` (`:767-775`) |
| `readerCaches` | `Map<NamespaceName, CompletableFuture<Reader>>` | written only inside the step above since #27369 (`:865, :1089, :1354`); `close()` clears it outside (`:1691-1710`) | `STS:117-118` | same |
| `topicPolicyMessageHandlerTrackers` | `Map<NamespaceName, Tracker>`; tracker has its own `closed` flag | map: inside the step (`:350, :1092, :1355, :1503`); tracker: `synchronized` (`:521-600`) | `STS:125`, `:518` | same + admin/update threads (`:357`) |
| `policiesCache`, `globalPoliciesCache` | `Map<TopicName, TopicPolicies>` (all namespaces in one map) | writes inside the step since #27369 (`:1502`, `:1099`, `:1359-1361`); reads inside it (`:785-788`) | `STS:111, 113` | reader thread; any thread on drop |
| `listenerReplayPending` | `Map<NamespaceName, TopicsWithPoliciesBeforeReplacement>` | inside the step (`:1099, :1225, :1358`) **and** on the namespace ordered executor (`:442`) | `STS:132` | timers, reader thread, ordered executor |
| `ownedBundlesCountPerNamespace` | `Map<NamespaceName, AtomicInteger>` | namespace ordered executor (`:971, :977`); read by `ownsBundleOf` (`:461`) | `STS:115` | ordered executor |
| `writerCaches` | Caffeine async cache, 5 min idle expiry | cache | `STS:135` | any |
| `topicPolicyUpdateSequencer` | `ConcurrentHashMap<Pair<TopicName, Boolean>, CompletableFuture<Void>>` | CHM `compute` (`:259, :310`) | `STS:139` | admin threads, completion threads |
| `listeners` | `Map<TopicName, List<TopicPolicyListener>>` (`CopyOnWriteArrayList` values) | CHM `compute` (`:1650, :1662`) | `STS:123` | topic load / close |
| `closed` | `AtomicBoolean` | none; checked at 10 points | `STS:94` | `close()` `:1689` |
| per topic: `initialized`, `latestGlobalPolicies`, `latestLocalPolicies` | `boolean`, 2 refs | `synchronized` (`TPLW:81, 116, 132`) | `TPLW:63-68` | topic notify thread |

**Legal combinations.** Stated only in method-level comments that #27369 and #27664 added (`STS:337-345`, `:858-864`, `:1049-1068`, `:1090-1098`, `:1348-1358`, `:1477-1490`): reader slot, tracker, cached policies and replay request exist only together with a current init future and leave in the same `compute` step. Before 2026-11-18 there was no statement at all; the class javadoc is still the two lines from 2020 (`STS:80-84`: "While reader cache for the namespace was removed, the topic policies will remove automatically"). Combinations I cannot determine from code or comments: whether a reader may legitimately exist on a broker that owns no bundle of the namespace (#27369 lists this as an open question in its own PR body); what `writerCaches` and `topicPolicyUpdateSequencer` entries may outlive a dropped generation; and `close()` clears two of the maps without the step and leaves the trackers and `listenerReplayPending` untouched.

**State space.** Per namespace: init future {absent, pending, ok, failed} x reader slot {absent, pending, ok, failed} x tracker {absent, open, closed} x cache {empty, partial, complete, stale} x replay request {no, yes} x owned bundles {0, >0} x writer {no, yes} x service closed {no, yes} = 4·4·3·4·2·2·2·2 = **3072** combinations for what is meant to be **5** states (None, Initializing, Ready, Dropped-awaiting-replay, Closed). At least six fixes in chain A are reachable-illegal-combination bugs: (init failed, reader cached) #17562/#14503; (init present, cache being cleared) #20763; (init pending forever, reader stuck) #26025; (new init, old reader's cleanup) #26132; (new init pending, cache empty, read served) #26513; (no init, cache retained, tombstone compacted) #27664.

### 4. Stated design

- **PIPs.** `pip/pip-376.md` (pluggable service), `pip/pip-428.md` (update consistency: sequencer and read-your-write; states its goals at lines 73-77 and the sequencer at 144-155), `pip/pip-469.md` (metadata-store backend). `pip/pip-39.md` (the original design, 84 lines) gives the lifecycle one paragraph (lines 70-72: the cache is filled from `__change_events` when a bundle is loaded and evicted lazily when all bundles of the namespace are unloaded). None describes init failure, reader ownership, generations, or which thread may touch what.
- **Does a fix cite a design?** #24427 implements PIP-428 (the only fix here preceded by a design document). All other fixes cite earlier PRs and issues, not a design; #26513, #27369 and #27664 reconstruct the intended invariant from the fix history in their PR bodies.
- **Threading rules.** Written after the fact, inside the code that needed them: `STS:690-701` (listeners run on the per-topic executor, issue #26037), `:714` ("should only be called from the topic ordered executor thread"), `:774` ("NOTICE: avoid using any callback with lock scope to avoid deadlock"), `:1364-1366`, `:1487-1490` ("Nothing inside compute completes a future or writes to the system topic ... see #24977"). The rule "never complete a future inside `compute`" was learned three times (#23786, #24939/#24980, restated in #26025).
- **Tests.** Scenario replays. `SystemTopicBasedTopicPoliciesServiceTest` (22 tests), `TopicPoliciesStalledReaderTest` (20 tests, 1437 lines, created by #27369), `TopicPoliciesClosedReadTest` (13), `TopicPoliciesStaleCacheGenerationRetentionTest` (2, with a purpose-built `StaleCacheGenerationInjectingTopicPoliciesService`). Each test name is the bug it replays (`testClosedSupersededReaderDoesNotAbortReloadedInit`, `testFirstPassThatEndsAfterItsTimeoutLeavesTheListenerReplayToTheNextInitialization`, ...). The recent ones are deterministic (controllable reader/writer wrappers) and the PRs report failing-before/passing-after runs, which is good practice; but no test states an invariant over arbitrary interleavings, and several older tests assert Mockito call counts of the cleanup methods (#26132 had to change `cleanPoliciesCacheInitMap` 1->0, `cleanupFailedPolicyCacheInit` 1->2).

### 5. Net complexity effect

- `STS`, 24 months: `[fix]` commits +1390/-533 (net **+857**, 16 commits); all commits +1623/-621 (net +1002, 26 commits). 86% of the growth is fix commits. In the last 12 months alone: 9 fix commits, +1002/-370. Two fixes account for +691 added lines (#27369, #27664). About 389 of the 1731 lines are comment lines.
- Tests added by those fixes: #26513 +832 lines total for a 10-line production change; #27369 +1436/-90; #27664 +813/-169.
- **New state/flags/config introduced by fixes:** `topicPolicyUpdateSequencer` (`STS:139`) and `topicPolicyMessageHandlerTrackers` (`STS:125`) by #24427; `topicPoliciesCacheInitTimeoutSeconds` (`SC:669`) and counter `pulsar.broker.topic.policies.cache.init.timeout.count` (`STS:88`) by #26025; `listenerReplayPending` (`STS:132`), a second timer (`STS:377-411`), `TopicsWithPoliciesBeforeReplacement` and `ListenerReplay` records by #27369/#27664; `TopicPolicyListenerWrapper` (171 lines) by #26044; `lastMessageTtlInSeconds` in `PersistentTopic` by #26040; per-topic `topicPoliciesNotifyThread` (`AT:225`) by #26042. `topicPolicyListenerReplayEnabled` (`SC:2098`) came from an `[improve]` (#26134), and #27369/#27664 then made the replay happen regardless of the flag after every discarded initialization.
- **Mechanisms deleted by fixes:** `GetType.DEFAULT` (#24279); #24939's executor hop and the work-inside-`computeIfAbsent` pattern (#24980); `cleanCacheAndCloseReader` and the `closeReader` flag of `cleanPoliciesCacheInitMap` (#26132); the "keep the reader of a failed init for the retry" path and its `closeReader` parameter, and the init waiting for listeners (#27664). #26277 (improve) removed `startInitialization()` from the wrapper.
- **Mechanism replaced outright:** PIP-469 / #25707 adds `MetadataStoreTopicPoliciesService` (291 lines, no reader, no init future) and routes only namespaces that already have `__change_events` to the old service (`PulsarService.java:2660`). The old service therefore stays in every upgraded cluster.

### 6. Verifiability candidates

| # | property | violated by |
|---|---|---|
| E1 (liveness) | Every future returned by `prepareInitPoliciesCacheAsync`, `getTopicPoliciesAsync` and `updateTopicPoliciesAsync` completes, also when the reader stalls, fails or is closed | #14503, #17562, #18824, #20613, #26025, #26110 (wrapper), #27369 |
| E2 (safety) | A read that completes normally returns the policy state of a prefix of `__change_events` that includes everything a *completed* generation applied: never "empty" for a topic that has a policy, never a policy whose deletion is in the log | #20763, #21231, #26513, #27225, #27664 |
| E3 (safety) | A cleanup or delivery that belongs to generation g never changes state owned by generation g' != g | #24980 (double cleanup), #26132, #27369 (late delivery re-inserts a deleted policy) |
| E4 (safety) | Per broker and namespace: at most one live reader, and none without a current generation | #12873, #24980 (orphan readers), #27369 (leaked reader; reader cached one event in) |
| E5 (structure) | No `CompletableFuture` is completed and no listener is called while a `ConcurrentHashMap` bin lock or monitor is held | #13837, #22528, #23786, #24939 |
| E6 (safety) | A topic's applied policies equal the last event for that topic that its listener was given, in log order; a snapshot never overwrites a later live update | #26044, #27664 (false "policies gone" replay) |

Amenability:

- **(i) explicit state enum + transition function — high.** The code has already converged on "everything per namespace changes in one `policyCacheInitMap.compute` step keyed by generation identity". Folding the six parallel maps into one `Map<NamespaceName, NamespaceState>` whose value is an immutable record `{generation, phase, reader, tracker, policies, replayRequest}` would make E3/E4 structural and remove most of the explanatory comments. The work is mechanical because the critical section already exists.
- **(ii) small executable model — high.** Actors: bundle load/unload, init start, reader delivery (including "delivery after close"), init timeout, read-back timeout, `get`, `update`, and compaction dropping tombstones. Fewer than ten actions over a per-namespace record. #26132 (stale close clobbers new generation), #26513 (read during reload) and #27664 (retained cache + compacted tombstone) are each short counterexamples to E3/E2; #26025 and #27369 fall out of E1 with a "reader may stall" action. This is the smallest model in the audit that would have caught several merged bugs, including two regressions introduced by fixes (#26132 <- #26025, #27664 <- #27369).
- **(iii) stateful property-based testing against a model — medium-high.** The service is already driven through a wrapped reader/writer in `TopicPoliciesStalledReaderTest`; the reference model is "fold the log". What is missing is random scheduling of the nine actions above instead of 20 hand-written interleavings.
- **(iv) deterministic concurrency testing of the real code — medium.** Callbacks arrive on five executors, one of them the common pool (`STS:767`) and one the process-wide broker-client thread; they are obtained from `PulsarService` at call time rather than injected, so a deterministic scheduler needs a test seam first.

### Evidence for / against the claim in this subsystem

**For**

- Chain A: 17 fixes on one mechanism over five years, three of them explicit repairs of the previous fix within 10-35 days (#24980 <- #24939, #26132 <- #26025, #27664 <- #27369), and one (#26513) repairing a window that a deadlock workaround (#23786's thread hop, `STS:767`) had opened 20 months earlier.
- The thread-hop/guard pattern is the default repair: #23786 (hop), #24939 (hop), #26040 (hop), #27225 (four more `closed` checks; 10 in the file), #26025 and #27369 (timers around a fault whose cause is in another component).
- Complexity is additive: `STS` 729 -> 1731 lines in 24 months with 86% of the net growth from `[fix]` commits; six new fields/records and two config keys from fixes; one config flag (`topicPolicyListenerReplayEnabled`) whose "off" is overridden, per its own description (`SC:2092-2096`), whenever the broker replaces a namespace's reader (five discard paths in the code).
- No design statement existed for the lifecycle until fixes wrote one into method comments in November 2026; the class javadoc (`STS:80-84`) is unchanged since 2020 and no PIP covers it. The same lesson ("do not run callbacks inside `compute`") was re-learned in #23786, #24939 and #26025.
- 3072 representable per-namespace combinations for 5 intended states; at least six merged fixes are reachable illegal combinations.

**Against**

- The most recent fixes are converging rather than diverging: #26132, #27369 and #27664 replace per-path cleanups with one generation-guarded step (`STS:1074-1117`, `:1496-1508`), delete special cases (`closeReader` flag, kept-reader retry) and write the invariant down. #26132 is net negative in lines.
- PIP-428 (#24427) is a designed, documented fix for a long-standing data-corruption issue, and chain C ends in a simplifying refactor (#26277).
- Tests since mid-2026 are deterministic regressions that were shown to fail on the unpatched code, not sleeps.
- The project did address the root design problem — a cache fed by an asynchronous reader over a compacted topic — by adding a different backend (PIP-469, 291 lines) instead of patching indefinitely. The limit of this point: existing namespaces stay on the old service, so its complexity is not retired.

---

## f. Extensible load manager — `ServiceUnitStateChannelImpl`, table views, `ExtensibleLoadManagerImpl`

**Verdict: PARTLY HOLDS** — the part of this subsystem that has an explicit state enum, a transition table and a design document (the per-bundle ownership protocol) has needed no fix to its transition rules since March 2023; every one of the 19 state-related fixes of the last 24 months lives in the parts around it that were never modelled (channel and load-manager lifecycle, metadata session events, table-view refill, orphan cleanup, in-flight wait maps, shutdown), and those parts show the patch-on-patch pattern, including four fixes that repair an earlier fix.

Paths: `EXT` = `pulsar-broker/src/main/java/org/apache/pulsar/broker/loadbalance/extensions`; `CH` = `EXT/channel/ServiceUnitStateChannelImpl.java`; `ELM` = `EXT/ExtensibleLoadManagerImpl.java`; `SC` = `pulsar-broker-common/src/main/java/org/apache/pulsar/broker/ServiceConfiguration.java`. Line numbers are at HEAD `c790fbed64ce`.

| File | LOC at HEAD | `[fix]` commits 24 mo | all commits 24 mo |
|---|---|---|---|
| `CH` | 2183 | 14 | 19 |
| `ELM` | 1293 | 5 | 9 |
| `EXT/channel/ServiceUnitState.java` (enum + transition table) | 91 | 0 | 0 |
| `EXT/channel/ServiceUnitStateDataConflictResolver.java` (enforces the table) | 148 | 0 | 1 (lint) |
| `EXT/channel/ServiceUnitStateTableViewSyncer.java` | 409 | 1 | 2 |
| `EXT/manager/UnloadManager.java`, `SplitManager.java` | 255, 142 | 2 | 2 |
| `EXT/store/TableViewLoadDataStoreImpl.java` | 292 | 1 | 2 |
| all of `EXT/` | ~6500 in the files above | 25 | 36 |

Longer view: 67 `[fix]` commits touch `EXT/` since 2022-06 (the code was written 2022-11 .. 2023-06 under PIP-192), 36 of them touch `CH`.

### 1. Fix timeline

Last 24 months. "Where" answers the central question for this subsystem: **T** = the fix changes the transition table or its enforcement; **B** = boundary (versioning / conflict-resolution rules next to the table); **O** = outside the modelled state machine.

| PR | merged | what broke | how fixed | class | root cause | where | found |
|---|---|---|---|---|---|---|---|
| #24156 | 2025-04-09 | orphan ownerships overridden one by one under the channel monitor; with a slow metadata store this delayed the `synchronized started()` that topic-policy reads need | override concurrently (new config, `SC:3788`), drop the monitor from `doCleanup` | L | RC5 | O: orphan cleanup | not stated |
| #24186 | 2025-04-18 | brokers held different `ServiceUnitStateData` for a bundle: a retried `readModifyUpdateOrCreate` reused a `versionId`, and a hand-written `equals` hid the difference | fail fast on the first `BadVersion` (no-backoff cache config); delete the custom `equals` | P | RC9 | B: versioning | not stated |
| #24196 | 2025-04-22 | NPE in the cleanup job: wrong `iterator.next()` introduced by #24156 | one-line repair | R | RC8 | O: orphan cleanup | regression |
| #24478 | 2025-07-09 | **two brokers served the same topic -> ledger lost.** A broker that lost its metadata session missed the ownership change and kept its local view | on `SessionLost` drop the local view and unload its bundles; refill on reestablish; shut the broker down if the refill fails (new `itemOutdatedListeners` in `MetadataStoreTableViewImpl`) | P | RC9 | O: session events | production data loss |
| #24770 | 2025-09-28 | ownership queries on a disabled/closed channel still ran a metadata liveness check and failed | `getActiveOwnerAsync` gets a per-state special case for disabled/closed channels (+26) | L | RC1 | O: channel lifecycle | flaky test |
| #24932 | 2025-11-03 | broker not re-registered after the session came back until the next monitor run | re-register on `SessionReestablished`/`Reconnected` | L | RC3 | O: session events | issue #24907 |
| #25379 | 2026-03-21 | a restarted broker ignored an `Assigning` entry addressed to itself in the replay of existing items: bundle stuck up to 60 s | `handleExisting` also handles `Assigning` (`CH:859-864`) | L | RC3 | O: table-view replay | flaky test |
| #25946 | 2026-06-07 | the two table views diverged for ever in the migration syncer: tombstones swallowed by an NPE; updates lost between "copy existing" and "register tail listener" | route `null` to `delete`; periodic reconcile loop while waiting (`Syncer:57`) | L | RC3 | O: syncer | flaky test (#24357) |
| #26243 | 2026-07-25 | broker shutdown deadlock: blocking `tableView.close()` under the store monitor, while the only thread that can complete the close waits for the same monitor | `closeAsync()`, nothing awaited under the monitor | P | RC5 | O: load-data store | flaky test (#24628) |
| #26146 | 2026-07-25 | a stale callback removed a newer future from `getOwnerRequests` / `cleanupJobs` by key | `remove(key, value)` everywhere | P | RC4 | O: wait maps | audit |
| #26197 | 2026-09-10 | a stale unload chain evicted the topics of a re-acquired ownership (mostly legacy `OwnershipCache`; `CH` shares the topic-cache cleanup) | bind cleanup to a snapshot of the topic futures (generation) | P | RC4 | O: topic cache | audit |
| #26363 | 2026-09-11 | Split/Unload wait futures completed before they left the in-flight map; stale timeout removed a replacement | remove-then-complete; `remove(bundle, future)`; return the dependent stage | P | RC4 | O: wait maps | audit |
| #26520 | 2026-09-10 | (a) cleanup override lost to a concurrent `Owned` at the same version and was not retried; (b) an assignment published after the channel was disabled left lookups pointing at a stopped broker | (a) retry the override; (b) new `pendingAssignPublishes` set + admission lock around `Disabled` (`CH:151, 296, 706-715, 2174`) | L | RC2 | B (a) / O (b) | CI flake |
| #24256 | 2026-10-20 | metadata-store listeners never unregistered on close (`BrokerRegistryImpl`, others) | unregister | L | RC7 | O | audit |
| #27291 | 2026-11-02 | a topic whose close failed during unload stayed cached for a bundle the broker no longer owns | force-close and evict by captured future | L | RC3 | O: topic cache | audit |
| #27317 | 2026-11-03 | after #24478's refill, lookups already waiting for an owner were not answered; 30 s timeout | `handleExisting` completes the waiting request (`CH:847-855`) | L | RC3 | O: table-view replay | slow test |
| #27393 | 2026-11-05 | role-change loops (`playLeader`/`playFollower`) kept retrying after close: #23349 made them stop on `DISABLED`, but `close()` sets the state back to `INIT` (`ELM:851`) | test `!running()` instead of `disabled()`; `disabled()` removed | P | RC1 | O: LM lifecycle | not stated |
| #27519 | 2026-11-09 | reporters' state-change listeners blocked the channel's event thread (the metadata store's single worker) inside a `synchronized` store method that restarts a producer | hop to the load-manager executor (`scheduleTombstone`) | L | RC6 | O: reporters | CI flake |
| #27550 | 2026-11-09 | unload/split wait registered only after the publish future completed; the completing event could arrive first and be dropped -> 60 s timeout | register the wait before publishing | P | RC6 | O: wait maps | CI flake |

N (not state/concurrency): #24198 (health-check timeout constant), #25059 (error-prone log args), #25289 (failed future instead of throw), #25304 (V1 topic-name removal), #26192 (missing metrics), #25442 (split-algorithm option handling).

**Counts (25):** P 8 · L 10 · T 0 · R 1 · N 6.
**Root causes (19 non-N):** RC1 2 · RC2 1 · RC3 5 · RC4 3 · RC5 2 · RC6 2 · RC7 1 · RC8 1 · RC9 2.
**Where (19 non-N):** transition table **0** · boundary **1.5** (#24186, half of #26520) · outside **17.5**.
**How found (19 non-N):** flaky or slow test / CI 8 · audit, i.e. no incident, issue or CI run cited 5 · production 1 (#24478, data loss) · issue 1 · regression of a fix 1 · not stated 3. Eleven of the 19 were merged in Jul–Nov 2026.

### 2. Fix-on-fix lineage

**Chain A — shutdown / disable (2024-04 -> 2026-11, 31 months).**
#22573 (2024-04, close stuck in load-data store) -> #23349 (2024-09, graceful unload stuck: adds LM state `DISABLED`, closes the topic-policies service first, allows `Free` with null brokers) -> #23382 (2024-10, registry hang: timeouts + monitor) -> #23433 (2024-10: "#23382 brings a regression to the broker stop phase"; adds `channelDisabled()` check, `CH:1516`) -> #24770 (2025-09, more disabled-channel special cases) -> #26243 (2026-07, close deadlock in the same store as #22573) -> #26520 (2026-09, assignment admitted after disable: lock + pending set) -> #27393 (2026-11: `DISABLED` from #23349 is undone by `close()` -> `INIT`). Evidence: PR bodies of #23433 and #27393 cite the earlier fix; same fields (`channelState`, `ELM.state`).

**Chain B — orphan-ownership cleanup (2023-10 -> 2026-09, 35 months).**
#21213 (2023-10) -> #21721 (2023-12: "There is a regression in the previous PR" — the monitor tombstoned `Owned` bundles) -> #23064 (2024-07, cleaned bundles of inactive *source* brokers; refactor) -> #24156 (2025-04, concurrency + config) -> #24196 (13 days later: NPE "from this PR, #24156") -> #26146 (2026-07, stale `cleanupJobs` callbacks) -> #26520 (2026-09, override lost to concurrent assign).

**Chain C — metadata session loss (2025-07 -> 2026-11, 16 months).**
#24478 (clear the view on `SessionLost`, refill later) -> #24932 (re-register on reestablish) -> #27317 (the refill path `handleExisting` does not answer pending lookups). `handleExisting` (`CH:841-866`) was patched twice in eight months (#25379, #27317), each time adding one more state the replay path forgot relative to the live path `handleEvent` (`CH:803`).

**Chain D — in-flight wait maps (2026-07 -> 2026-11, 4 months).** #26146 (identity-guarded removal) -> #26363 (remove before complete; stale timeout) -> #27550 (register before publish). Same three maps (`CH:123, 125`, `SplitManager.java:43`, `UnloadManager.java:50`), three orderings fixed one at a time.

**Chain E — `TableViewLoadDataStoreImpl` (all methods `synchronized`).** #21764 -> #21777 (NPE) -> #22573 -> #26243 (deadlock under the monitor) -> #27519 (the same monitor blocks the channel's event thread; fixed at the caller with a hop, the monitor stays).

Regressions introduced by fixes, as stated in PR bodies: #21721 <- #21213, #23433 <- #23382, #24196 <- #24156, #27393 <- #23349.

### 3. Implicit state machine

**The explicit part.** `ServiceUnitState` has 7 states (`ServiceUnitState.java:29-43`) and two transition tables, one per storage type (`:51-71`); `isValidTransition` (`:77`) has exactly one production caller, `ServiceUnitStateDataConflictResolver.java:97`, which every write passes through, together with `versionId` and source/destination broker checks. One escape hatch: `force` writes skip the table (`ServiceUnitStateDataConflictResolver.java:91`); the leader's orphan cleanup uses it (`CH:974`). `git log` of `ServiceUnitState.java`: 5 commits, the last change to the rules is #19683 (2023-03); #23301 (2024-09) only added the second table for the metadata-store view.

**The implicit part** — broker-level lifecycle around it:

| field | type | guard | file:line | writers |
|---|---|---|---|---|
| `channelState` | `volatile` enum {Closed, Constructed, LeaderElectionServiceStarted, Started, Disabled}, compared by ordinal id (`validateChannelState`, `CH:454-460`) | `synchronized(this)` in `start`/`close` (`CH:335, 420`), monitor of `pendingAssignPublishes` in `disable` (`CH:2174-2176`), none in `enable` (`CH:2181`) | `CH:150`, enum `CH:182` | starter thread, shutdown thread |
| `ELM.state` | `AtomicReference<State>` {INIT, RUNNING, DISABLED}; `INIT` also means "closed" | CAS (`ELM:480, 1223`), plain `set(INIT)` in `close` (`ELM:851`) | `ELM:193-200` | start, `disableBroker`, `close` |
| `ELM.role` | `volatile` {Leader, Follower}, null before start | written inside `synchronized playLeader/playFollower` (`ELM:960, 1037`) | `ELM:252` | load-manager executor |
| `ELM.initWaiter` | `volatile CompletableFuture<Boolean>`, replaced on restart | none | `ELM:222` | start / close |
| `lastMetadataSessionEvent` + timestamp | `volatile`; derived `MetadataState` {Stable, Jittery, Unstable} (`CH:196`, `:1439-1447`) | none (two separate volatile writes, `CH:1398-1399`) | `CH:133-134` | metadata-store thread |
| `tableview` | plain reference; implementation decides the delivery thread (client internal thread or the metadata store's single worker) | none | `CH:131` | start / close / test setter `CH:263` |
| `getOwnerRequests`, `cleanupJobs` | `ConcurrentHashMap<String, CompletableFuture>` | CHM; identity-guarded removal since #26146 | `CH:123, 125` | lookup threads, event thread, timers |
| `pendingAssignPublishes` | `HashSet` | its own monitor | `CH:151` | lookup threads, shutdown |
| `inFlightUnloadRequest`, `inFlightSplitRequests` | CHM of futures | CHM | `UnloadManager.java:50`, `SplitManager.java:43` | admin threads, event thread, timers |
| load-data store: `tableView`, `producer`, `isShutdown` | `volatile` | every method `synchronized` | `TableViewLoadDataStoreImpl.java:49-57` | executor, event thread, shutdown |
| syncer `isActive` | `volatile boolean` | none | `ServiceUnitStateTableViewSyncer.java:65` | leader role change |

**Legal combinations.** For the per-bundle protocol: stated, in code and in the PIP. For the lifecycle: the only statement is one comment, "Life cycle: Constructor -> initialize -> start -> close" (`ELM:254-256`). I cannot tell from code or documents: which `channelState` each `ELM.state` may coexist with (`disableBroker` sets `DISABLED`, may then call `close()`, which sets `INIT` while the channel goes to `Closed` — #27393 is exactly this); whether `role` is meaningful when `state != RUNNING`; what a broker may serve while `MetadataState` is `Unstable` (PIP-192 says "serving the existing topics as-is"; #24478 shows that is unsafe with the metadata-store view); and whether `Disabled -> Started` (`enable()`, test-only) is a real transition.

**State space.** Lifecycle: `channelState` 5 x `ELM.state` 3 x `role` 3 x `MetadataState` 3 x `initWaiter` {pending, true, failed} 3 x table view {absent, live, cleared-awaiting-refill, closed} 4 = **1620** combinations for roughly **7** intended states (Constructed, Starting, Follower, Leader, SessionLost-safe-mode, Disabled, Closed). Per bundle, by contrast: 7 states and an enumerated set of legal transitions (9 over the metadata store, 15 over the system topic, where `Init ->` any state is needed after compaction).

### 4. Stated design

- **PIP-192** (`pip/pip-192.md`, 424 lines) describes the channel, the conflict-resolution algorithm (lines 225-254) and failure recovery (lines 256-264). **PIP-307** (graceful transfer), **PIP-378** (`pip/pip-378.md`: table-view abstraction; says peers are "eventually consistent", lines 78-91) and the `ServiceUnitState` javadoc link to the original issue. This is the best-documented state machine among the audited subsystems.
- The design is specific about the bundle protocol and one paragraph long about everything else. Session loss: "the brokers will be in the 'safe' mode, serving the existing topics as-is" (`pip-192.md:262`). That sentence, combined with PIP-378's metadata-store view, is the dual-ownership data loss of #24478: a stated design principle that was wrong for a storage type added later, and nobody revisited it when PIP-378 was accepted.
- Channel lifecycle, leader/follower role changes, what "disabled" means for in-flight assignments, and the thread a state-change listener runs on are not in any PIP or class comment. `CH:1407-1427` documents the broker-deletion cases (Stable/Jittery/Unstable) in a method comment — the one lifecycle rule that is written down, and no 24-month fix touches it.
- **Do fixes cite the design?** None of the 19 cites PIP-192/307/378 as the rule being restored. They cite earlier PRs (#23349, #23382, #24156) and CI runs.
- **Tests.** `ServiceUnitStateTest` asserts the full transition matrix: 98 `isValidTransition` assertions = 7 x 7 x 2 storage types; `ServiceUnitStateDataConflictResolverTest` (237 lines) covers the resolver. That is an exhaustive invariant test, and it corresponds to the part with zero fixes. `ServiceUnitStateChannelTest` (2992 lines, 36 test methods, run against both storage types) is scenario-based; the lifecycle fixes each add one more scenario (`testCleanupRetriesConcurrentAssignment`, `testCompletedGetOwnerRequestDoesNotRemoveNewRequest`, ...). No test enumerates lifecycle-state combinations.

### 5. Net complexity effect

- `EXT/`, 24 months: `[fix]` commits +847/-319 (net **+528**, 25 commits); all commits +1589/-797 (net +792, 36 commits). `CH` alone: fixes +289/-103 (14 commits) of +491/-259 total. Fixes are two thirds of the net growth, but the absolute growth is modest for 6500 lines (8%).
- **New fields/flags/config from fixes:** `loadBalancerServiceUnitStateMaxConcurrentOverrides` (`SC:3788`, #24156); `itemOutdatedListeners` in the metadata table view (#24478); disabled/closed special cases in `getActiveOwnerAsync` (#24770); `RECONCILE_INTERVAL_IN_MILLIS` and a settable `syncWaitTimeInSecs` (`Syncer:57, 60`, #25946); `pendingAssignPublishes` and its admission lock (`CH:151`, #26520); `scheduleTombstone` hop in both reporters (#27519). Earlier: LM state `DISABLED` (#23349), `channelDisabled()` (#23433).
- **Mechanisms deleted by fixes:** the monitor lock in `doCleanup` (#24156); the custom `ServiceUnitStateData.equals` (#24186, -15); the blocking close under the store monitor (#26243); `disabled()` in favour of the positive check `running()` (#27393, net -1 line); reflection in tests replaced by accessors (#26363, #26520).
- The transition table and resolver: 0 lines changed by fixes in 24 months.

### 6. Verifiability candidates

| # | property | violated by |
|---|---|---|
| F1 (safety) | At any time at most one broker serves (has topics open for) a bundle | #24478 (session loss, data loss); #26520 b (late assignment to a stopping broker); #26197 / #27291 (topics left open for a bundle no longer owned) |
| F2 (liveness) | A bundle in an in-flight state (`Assigning`, `Releasing`, `Splitting`) reaches `Owned`, `Free` or `Deleted` within a bound when its participants are alive | #25379 (stuck `Assigning` 60 s), #21332, #23349 |
| F3 (liveness) | Every lookup waiting in `getOwnerRequests` and every unload/split wait completes when the corresponding terminal state is in the local view, not at the timeout | #26146, #26363, #27317, #27550, #22112 |
| F4 (safety) | The leader's cleanup never tombstones or overrides a bundle whose owner is alive, and every bundle of a dead broker is eventually reassigned | #21721, #23064, #26520 a |
| F5 (lifecycle) | After `close()` returns, no role change, monitor task or publish runs; `close()` returns within a bound | #22573, #23349, #23433, #26243, #26520 b, #27393 |
| F6 (convergence) | The two table views (system topic, metadata store) and the local views of all brokers converge to the same map when writes stop | #24186, #25946 |

Amenability:

- **(i) explicit state enum + transition function — high for the lifecycle, already done for the bundle.** The evidence that it works is in this subsystem: the tabled part has had no rule fix in 44 months and has an exhaustive test. The lifecycle has two enums already (`ChannelState`, `ELM.State`) but they are compared by ordinal, mutated under three different guards, overlap in meaning, and `INIT` doubles as "closed". Merging them with `role` and `MetadataState` into one broker-level lifecycle enum with a transition function would make #27393, #24770, #23433 and half of #26520 unrepresentable.
- **(ii) small executable model — high.** PIP-192 already reads like a protocol spec, and the table can be transcribed. The valuable extension is the environment the PIP left out: brokers that crash, restart and lose their session; a local view that can be stale; a leader that overrides with `force`; shutdown. With "session loss freezes a broker's view" as an action, #24478 is a short counterexample to F1; with "restart replays existing items through a different handler", #25379 and #27317 are counterexamples to F2/F3; #26520 a is a two-writer race on `versionId`. Because the protocol is small and the bug class is distributed, this is where a TLA+/P model pays most.
- **(iii) stateful property-based testing — medium-high.** `ServiceUnitStateChannelTest` already runs two brokers in-process against both storage types; random sequences of assign/unload/split/kill/session-loss with F1-F4 as oracles fit that harness. The conflict resolver is a pure function and trivially property-testable (it already is, by enumeration).
- **(iv) deterministic concurrency testing of the real code — medium-low.** Event delivery threads differ per table-view implementation (client internal thread vs. the metadata store's single worker), handlers call into `NamespaceService` and real topic close, and timers come from `CompletableFuture.orTimeout`. Eight of 19 fixes were found by flaky or slow CI tests, which is the project's de-facto concurrency test; making it deterministic needs injected executors and clocks first.

### Evidence for / against the claim in this subsystem

**For** (in the unmodelled parts)

- 17.5 of 19 state-related fixes are outside the transition table; four fixes are stated repairs of an earlier fix (#21721, #23433, #24196, #27393), and chains A and B run 31 and 35 months on the same fields.
- The lifecycle is flags and ordinals: `validateChannelState` compares enum ids (`CH:454-460`), `ELM.state` reuses `INIT` for "closed" (`ELM:851`) — the direct cause of #27393 — and the replay path `handleExisting` (`CH:841`) is a second, hand-maintained copy of the event handler that was patched twice (#25379, #27317) for states it forgot.
- Local-patch repairs dominate there: special cases for disabled channels (#24770), a reconcile loop for a syncer that loses updates (#25946), an admission lock plus pending set (#26520), executor hops around a fully `synchronized` store whose monitor stays (#27519 after #26243).
- The one production incident in the window is the worst kind: dual ownership and a lost ledger (#24478), from a design sentence in PIP-192 ("serving the existing topics as-is" during session loss) that no longer held once PIP-378 added the metadata-store view.
- Most lifecycle bugs were found by test timeouts rather than by reasoning (8 of 19 via flaky/slow CI), i.e. the properties were never stated anywhere they could be checked.

**Against**

- The explicit state machine did help, measurably: `ServiceUnitState.java` rules unchanged since #19683 (2023-03), resolver untouched by fixes, 98-assertion exhaustive test, and a design document (PIP-192) that fixes could have been — and in the bundle protocol evidently were — checked against. This is the strongest counter-example in the audit to "it hasn't been made clear what the design principles are".
- Complexity growth from fixes is small in absolute terms: net +528 lines in 24 months across ~6500, and several fixes delete mechanism (#24156 lock, #24186 `equals`, #26243 blocking close, #27393 `disabled()`).
- Eight of 19 fixes are principled, and the 2026 ones share one idea applied consistently — identity/generation-guarded removal and "register before publish" (#26146, #26197, #26363, #27550) — rather than one workaround per bug.
- 11 of the 19 arrived in Jul–Nov 2026 from audits and CI-flake investigations, not from user incidents; that is a discovery surge in old code, not evidence that the code is getting worse.

---

## g. Transactions: transaction buffer, pending-ack handle, coordinator client handlers

**Verdict: PARTLY HOLDS** — this subsystem already has explicit state enums with CAS transition methods, and they demonstrably helped (two of the most serious recent bugs were fixed by adding a state rather than a flag); but the enums cover only the recovery lifecycle, the surrounding work queues, executors and close paths are still patched one symptom at a time, and several fixes repair earlier fixes or improvements.

Files and fix density (24 months since 2024-11-30; `scripts/chains/fixlist.py TopicTransactionBuffer PendingAckHandle MLPendingAckStore TransactionMetaStoreHandler TransactionBufferHandlerImpl AbortedTxnProcessor`; whole set: 35 fix commits of 52, fixes +1,488/−503):

| File | LOC at HEAD | fix commits 24mo | all commits 24mo | fix +/− |
|---|---|---|---|---|
| `broker/transaction/buffer/impl/TopicTransactionBuffer.java` | 1,189 | 10 | 13 | +474/−133 |
| `broker/transaction/buffer/impl/TopicTransactionBufferState.java` | 105 | 2 | 2 | (in the above) |
| `broker/transaction/pendingack/impl/PendingAckHandleImpl.java` | 1,182 | 3 | 5 | +93/−65 |
| `broker/transaction/pendingack/impl/MLPendingAckStore.java` | 872 | 5 | 9 | +362/−77 |
| `broker/transaction/buffer/impl/SnapshotSegmentAbortedTxnProcessorImpl.java` | 907 | 6 | 10 | +150/−92 |
| `broker/transaction/buffer/impl/TransactionBufferHandlerImpl.java` | 378 | 4 | 5 | +60/−45 |
| `client/impl/TransactionMetaStoreHandler.java` | 938 | 8 | 13 | +93/−49 |

Longer history (`--since 2022-06-01`): 66 fix commits on the same files: 44 in the 51 months to 2026-09-08 (about 0.9 per month) and 22 in the twelve weeks from 2026-09-09.

### 1. Fix timeline (since 2024-11-30)

| PR | merged | what broke | how fixed | class | root cause | found by |
|---|---|---|---|---|---|---|
| #24401 | 2025-06-11 | deadlock: snapshot recovery waits on a read whose callback needs the same single-thread executor | move recovery to a separate executor provider | L | RC5 | not stated |
| #24648 | 2025-08-29 | topic delete fails after a cluster is removed because the snapshot system topic write fails | tolerate the failure in that case | L | RC9 | not stated |
| #24826 | 2025-10-22 | flaky publish-order test | test seam (setPublishFuture) in main code | T | RC6 | flaky test |
| #23551 | 2025-11-05 | endTxn request stuck in the pending queue: credit CAS vs response interleaving | re-check pending requests when the CAS observes a changed credit count | L | RC2 | user issue #23550 |
| #24945 | 2025-11-11 | concurrent first snapshot (lazy since #21406) fails every transactional publish with "state is Ready" | replace the chained publishFuture with a locked pending-append queue; new state FirstSnapshotting | P | RC2 | reproduced, logs in PR |
| #25073 | 2025-12-15 | topic delete retried forever: first attempt closed the buffer, cursor delete failed, retry cannot clear a closed buffer | new terminal state ClosedAndCleared; clearSnapshotAndClose() idempotent | P | RC3 | production logs in PR |
| #25528 | 2026-05-08 | ack state (pending acks, counters) updated before the cursor persisted the ack | defer state updates to the persistence callback (touches PendingAckHandleImpl commit path) | P | RC2 | audit |
| #26234 | 2026-07-23 | publishes during buffer recovery never trigger maxReadPositionMovedForward: replicated-subscription snapshots stall | fire the callback when recovery completes | L | RC3 | flaky test |
| #26431 | 2026-08-28 | topic delete fails (and is retried in a tight loop) when the snapshot tombstone cannot be written | log and close anyway | L | RC3 | audit |
| #26335 | 2026-09-09 | queued/running snapshot recovery survives topic close and retains topic + ledger | processor recovery state enum (IDLE/RECOVERY_QUEUED/RECOVERY_RUNNING/CLOSED), cancellable task, close waits; plus six checkIfClosed() guards in the buffer | P | RC1 | not stated |
| #26369 | 2026-09-14 | pending-ack replay loop sleeps forever: loop bound uses mark-delete, readability uses read position | single notion of progress; stop on closed cursor; handle state returns to None unless closed | P | RC9 | issue #26368 (user report) |
| #26565 | 2026-09-14 | snapshot segment writer schedules the next task before releasing its operating state: queue stalls | release before scheduling; re-check queue | L | RC2 | flaky test |
| #27057 | 2026-10-23 | recycled pooled OpBase reused after recycle in coordinator client paths | capture fields before recycle | L | RC4 | audit |
| #22166 | 2026-10-23 | pending-ack maps (LinkedMap/HashMap) mutated on cursor and store callback threads | hop every continuation to internalPinnedExecutor and take the handle monitor | P | RC6 | issue #21304; made worse by #25528 |
| #27082 | 2026-10-23 | plain publish overtakes transactional publishes held back during snapshot/recovery: producer sees out-of-order ack | plain publishes join the pending queue while it is non-empty; appendsQueued fast-path flag | P | RC9 | audit |
| #27073 | 2026-10-23 | close() leaves pending coordinator requests forever pending (permit, buffer, future leaked) | fail and release all pending requests on close; one registerAndSend path | P | RC1 | flaky CI |
| #27078 | 2026-10-23 | NPE instead of failed future after TC client close | state check, failed futures | L | RC1 | audit |
| #22749 | 2026-10-27 | connection closed before first use surfaces as ERROR with stack trace | map to retryable lookup error, lower log level | L | RC1 | user issue #14875 |
| #27207 | 2026-10-31 | entry read completes after recovery stopped waiting: buffer leak | release late result via a completion hook | L | RC7 | audit |
| #27209 | 2026-10-31 | follow-up to #27073: completing futures before releasing ops lets user callbacks block shutdown | release first, complete on the default async executor | L | RC5 | follow-up |
| #26380 | 2026-10-31 | pending-ack replay re-issues a failing read ~1000 times/s on a single replay thread | classify failures; fail non-recoverable, back off transient ones | L | RC3 | issue #26374 |
| #27221 | 2026-11-04 | failed snapshot never retried on an idle topic (dirty counter cleared before persistence) | restore a dirty floor of one on failure | L | RC3 | audit |
| #27355 | 2026-11-05 | request credit returned after the request future completes | return credit first | L | RC7 | flaky test |
| #27222 | 2026-11-08 | replay-cursor close failure skips ledger/writer cleanup; concurrent closers | one CAS-owned close future; always run every cleanup step | P | RC3 | audit |
| #27520 | 2026-11-09 | append future completed before the log index is trimmed | trim first | L | RC6 | flaky test |
| #27378 | 2026-11-14 | watched coordinator handler goes permanently Failed after the legacy lookup deadline | keep watched handlers reconnectable | L | RC9 | audit |

N (incidental to this subsystem or not state-related): #23884 (topic-cache fix; only a constructor seam here), #24366 (`connectionFailed` signature), #25727, #26073, #26495, #27169, #27224, #27387, #26816.

Counts: **P 9, L 16, T 1, R 0, N 9** (of 35).
Root causes (26 classified): **RC1 4, RC2 4, RC3 6, RC4 1, RC5 2, RC6 3, RC7 2, RC8 0, RC9 4.** The largest category is RC3 — something is left pending, un-retried or un-cleaned on a failure path — which is what one expects from code whose happy path has an explicit state machine and whose error paths do not.
How found (26): flaky test or CI run 6; linked user issue 5 (#23550, #26368, #26374, #14875, #21304); audit/code reading 9; production or reproduction logs in the PR 2; follow-up 1; not stated 3. 17 of the 26 were merged after 2026-09-01. Two fixes sat as open PRs for a long time before merging: #22166 was opened 2024-02-29 and merged 2026-10-23; #22749 was opened 2024-05-20 and merged 2026-10-26.

### 2. Fix-on-fix lineage

**Chain G1 — lazy first snapshot** (2024-08-29 → 2026-11-04, 26 months)
`#21406 (improve) → #24826 → #24945 → #25073 → #26431 → #27082 → #27221`
- #21406 moved the first snapshot from topic load to the first transactional publish and serialised publishes through a chained `publishFuture`. #24945's body: "#21406 forgot to handle this case" — concurrent publishes all tried the `NoSnapshot → Ready` transition and every loser failed with "take first snapshot failed, the current state is: Ready", fencing the topic repeatedly.
- #24826 (three weeks before the real fix) patched the flaky test by adding a `setPublishFuture` test seam to main code; #24945 then **deleted `publishFuture` and both accessors**, added the `FirstSnapshotting` state (`TopicTransactionBufferState.java:38`, transition at `:68`) and a locked queue (`pendingAppendingTxnBufferTasks`, `TopicTransactionBuffer.java:116`).
- #25073 added `ClosedAndCleared` (`TopicTransactionBufferState.java:36`) so a retried topic delete is idempotent; #26431 then made the same method swallow a failed tombstone write.
- #27082 found that the queue from #24945 ordered transactional publishes only: a plain publish from the same producer overtook them. It widened the queue to a sealed `PendingAppendTask` with two record types and added the `appendsQueued` fast-path flag (`TopicTransactionBuffer.java:122`).
- #27221 fixed the snapshot dirty counter being cleared before persistence.
Evidence: #24945 cites #21406; #27082's diff rewrites the record and queue introduced by #24945; #26431 edits the three-line method added by #25073.

**Chain G2 — pending-ack init and replay** (2022-12 → 2026-11, four years)
`#18859 → #18943 → #18989 → #21274 → #23153 → #26369 → #26380 → #27222 → #27520`
The 2022–2024 steps each handle one more way the lazy pending-ack store initialisation can fail (provider check fails, store future never completes, deadlock on the handle monitor, exception in init, metadata-store error needs retry). #26369 and #26380 are two different infinite loops in the same `PendingAckReplay`/`FillEntryQueueCallback` pair (`MLPendingAckStore.java:475`, `:656-670`), reported as separate issues one day apart (#26368, #26374) and fixed six weeks apart; #26369 adds `stopLock`/`stopped`; #26380 adds `retryingRead` and `readSucceededSinceFailure`. #27222 then replaces the store's close with a single CAS-owned close future (`MLPendingAckStore.java:130`, `:178`).

**Chain G3 — pending-ack thread confinement** : `#18989 → #25528 → #22166`. The handle's maps are documented as "only modified on `internalPinnedExecutor` while holding the handle's monitor" (`PendingAckHandleImpl.java:93`), but store and cursor callbacks ran on the completing thread. #25528 (a principled fix elsewhere: defer ack state until persistence) added a new continuation on the cursor's mark-delete thread that removed from `individualAckOfTransaction` without the lock; #22166's body: "#25528 made this worse". #22166 converts every continuation to `thenAcceptAsync(…, internalPinnedExecutor)`.

**Chain G4 — coordinator client close**: `#27073 → #27078 → #27209 → #27378` within three weeks; #27209 is declared "Follow-up to #27073" (completing futures before releasing ops let user callbacks block shutdown).

**Chain G5 — transaction-buffer client credits**: `#23551 → #27355`, both in `checkRequestCredits`/`onResponse` of `TransactionBufferHandlerImpl` (`requestCredits`, `:67-69`): a hand-rolled semaphore-plus-queue fixed twice for two different interleavings.

**Chain G6 — snapshot recovery executor**: `#18833 → #24401 → #26335 → #27207`: recovery blocked by `readNext`; recovery deadlocked on its own executor (fixed by adding a second executor provider); queued recovery outliving the topic (fixed with a recovery state enum and cancellation); a read completing after recovery gave up (buffer leak).

### 3. Implicit state machine

Explicit, CAS-guarded enums exist — this is the comparison case for "would an explicit state enum help?".

| state variable | type | guard | file:line | writers |
|---|---|---|---|---|
| TB `state` | enum `None, Initializing, Ready, Close, ClosedAndCleared, NoSnapshot, FirstSnapshotting` | `AtomicReferenceFieldUpdater`, named transition methods | `TopicTransactionBufferState.java:31-38`, transitions `:51-77` | recovery callback thread, publish path, close/delete |
| TB `pendingAppendingTxnBufferTasks` | `LinkedList` | its own monitor | `TopicTransactionBuffer.java:116` | publish threads, snapshot/recovery completion |
| TB `appendsQueued` | volatile boolean | set under the queue monitor, read lock-free | `:122` | #27082 |
| TB `transactionBufferFuture` | `CompletableFuture<Void>` | completed "outside the buffer monitor" (comment `:98`) | `:99` | recovery completion |
| TB `recoveryReplayTask` | `Future<?>` | `synchronized(this)` | `:114` | #26335 |
| TB `ongoingTxns`, `maxReadPosition` | `LinkedMap`, volatile `Position` | `synchronized(this)` (17 synchronized blocks/methods) | `:83`, `:78` | publish/commit/abort callbacks |
| snapshot processor `state` | enum `IDLE, RECOVERY_QUEUED, RECOVERY_RUNNING, CLOSED` | volatile + monitor | `AbstractSnapshotAbortedTxnProcessor.java:36-45` | #26335 |
| PA handle `state` | enum `None, Initializing, Ready, Error, Close` | field updater; `Close` is absorbing since #26369 (`changeToNoneStateIfNotClosed`) | `PendingAckHandleState.java:31-36` | init, replay callback, close |
| PA `individualAckOfTransaction`, `cumulativeAckOfTransaction` | `LinkedMap`, `Pair` | pinned executor **and** handle monitor (comment `PendingAckHandleImpl.java:93`) | `:95`, `:121` | ack/commit/abort continuations |
| PA `pendingAckStoreFuture`, `acceptQueue` | future, `BlockingQueue<Runnable>` | monitor / queue | `:129`, `:135` | lazy init |
| PA store replay | `isReadable`, `readSucceededSinceFailure` (volatile), `retryingRead`, `stopped` (under `stopLock`) | mixed | `MLPendingAckStore.java:475`, `:656-670` | replay thread, ML read callbacks |
| PA store `closeFuture`, `bufferedWriterCloseFuture` | `AtomicReference<CompletableFuture>` | CAS | `:130`, `:132` | #27222 |
| TC handler | `HandlerState.State` (shared client enum), `pendingRequests`, `timeoutQueue`, `connectFuture`, `semaphore` | `internalPinnedExecutor` by convention | `TransactionMetaStoreHandler.java:67-102` | IO thread, timer, callers |
| TB client | `requestCredits` (volatile int + updater), `pendingRequests`, `outstandingRequests` | CAS loop | `TransactionBufferHandlerImpl.java:67-79` | callers, IO thread |

Legal combinations: for the two handle enums the transition methods are the specification (e.g. `Initializing → Ready | NoSnapshot`, `NoSnapshot → FirstSnapshotting → Ready`, `* → Close → ClosedAndCleared`) and illegal transitions fail the CAS — #24945's symptom ("…the current state is: Ready") was a CAS failure surfacing a bug instead of silently corrupting state. What is **not** specified is the product with the side state: (TB state 7) × (queue empty/non-empty 2) × (`appendsQueued` 2) × (`transactionBufferFuture` pending/done/failed 3) × (processor state 4) × (recovery task null/queued/running 3) ≈ 1,000 combinations for what are roughly 8 intended situations. I could not find a statement of, for example, whether `Ready` with a non-empty pending queue is legal (it is, transiently, while the flush runs) or what `Close` implies for queued tasks (answered only by #26335's code). `TopicTransactionBuffer` calls the state predicates/transitions at 24 sites, 8 of them `checkIfClosed()`.

### 4. Stated design

- `pip/pip-31.md` (transactions) describes the buffer, pending-ack and coordinator roles; there is no document for the lazy-snapshot change (#21406 was an `[improve]` without a PIP), for the recovery state machine, or for thread confinement of the handles.
- In code: the enum classes have one-line javadoc ("The state of the topicTransactionBuffer"); no transition diagram. `PendingAckHandleImpl.java:93` states the confinement rule for one map; `TopicTransactionBuffer.java:98` and `:117-121` have precise comments added by recent fixes. The field comment at `:774` ("Must be called while synchronized on this transaction buffer") is the only method-level locking contract.
- Fix PRs cite earlier PRs (#24945 → #21406, #22166 → #25528, #27209 → #27073, #27082 → #27080) rather than a design document.
- Tests: older tests replay scenarios and several reached into private state (the `setPublishFuture` seam). The 2026 fixes add focused deterministic classes — `TopicTransactionBufferCloseTest`, `TopicTransactionBufferPublishOrderTest`, `TopicTransactionBufferSnapshotRetryTest`, `MLPendingAckStoreCloseTest`, `PendingAckHandleImplThreadingTest`, `TransactionClientCloseTest` — which assert small contracts (close completes everything; order preserved; cleanup always runs) under controlled interleavings. No test enumerates the state transitions.

### 5. Net complexity effect

- Fix commits: +1,488/−503 in main code over 24 months (all commits +2,144/−932). `MLPendingAckStore` grew most relative to its activity (+362/−77 from five fixes).
- New states/fields/flags from fixes: TB states `FirstSnapshotting` (#24945) and `ClosedAndCleared` (#25073); `pendingAppendingTxnBufferTasks` (#24945) and `appendsQueued` + `PendingAddEntryTask` (#27082); `recoveryReplayTask` and the processor `State` enum (#26335); `changeToNoneStateIfNotClosed`, `retryingRead`, `readSucceededSinceFailure`, `stopLock`/`stopped` (#26369, #26380); `closeFuture` CAS (#27222); a second executor provider `getTransactionSnapshotRecoverExecutorProvider` (#24401).
- Mechanisms deleted by fixes: the chained `publishFuture` and its test accessors (#24945, which also removed the seam #24826 had added three weeks earlier); four duplicated `internalPinnedExecutor.execute` blocks collapsed into `registerAndSend` (#27073); inline (unconfined) continuations in `PendingAckHandleImpl` (#22166). No configuration switch was added.

### 6. Verifiability candidates

1. **Publish order per producer.** Entries of one producer are appended in the order received, whether transactional or not, in every buffer state. Violated: #27082; the predecessor chain broke under concurrency in #24945.
2. **Recovery liveness / no orphan work.** From any state, every pending append and the `transactionBufferFuture` eventually complete (success or failure), and after `Close` no recovery task runs or retains the topic. Violated: #24945 (all publishes fail forever), #26335, #26234 (callback never fired), #26369/#26380 (replay never terminates).
3. **Close/delete idempotence.** `clearSnapshotAndClose` and store `closeAsync` may be called any number of times, concurrently, and always release every resource. Violated: #25073, #26431, #27222, #27073.
4. **Pending-ack confinement.** `individualAckOfTransaction`/`cumulativeAckOfTransaction` are mutated only on the pinned executor. Violated: #22166 (and introduced anew by #25528).
5. **Credit conservation.** `requestCredits + outstanding == max` whenever no request is in flight; a queued request is dispatched whenever credit > 0. Violated: #23551, #27355.

Ratings:
- (i) Explicit state enum + transition function: **already present; high value in extending it.** The evidence that it helps: #24945 and #25073 were fixed by adding states with CAS transitions, and the misbehaviour in #24945 was detected by a failed CAS. The gap is that the pending queue, the recovery task and the future are separate fields; folding "what is queued and who will flush it" into the state transition (one function `(state, event) → (state, effects)`) would have covered #27082, #26335 and #26234.
- (ii) Small executable model: **high.** `TopicTransactionBuffer` recovery/first-snapshot is small (7 states, events: txn publish, plain publish, snapshot done/failed, recovery done/failed, close, delete, delete-retry). A model checking properties 1–3 reproduces #24945 (two concurrent first publishes), #25073 (delete, fail, retry) and #27082 (txn then plain publish in `NoSnapshot`) in three to five steps each. The credit protocol (property 5) is a textbook two-thread counterexample (#23551's PR body is effectively a hand-written trace table).
- (iii) Stateful property-based testing: **high** for `TopicTransactionBuffer` with a fake `AbortedTxnProcessor` (the constructor seam from #23884 allows injecting one) and for `TransactionBufferHandlerImpl` credits; **medium** for `MLPendingAckStore`, which needs a managed-ledger fake with failure injection.
- (iv) Deterministic concurrency testing of real code: **medium-high**; the handles use a pinned single-thread executor plus identifiable callback threads, and the 2026 tests already gate BookKeeper reads and executors by hand.

### Evidence for / against the claim in this subsystem

For:
- Fix-on-fix across years: chain G2 (pending-ack init/replay) has nine fixes from 2022-12 to 2026-11; chain G1 shows an `[improve]` (#21406) producing a total publish outage under concurrency 15 months later (#24945), whose fix then needed #27082 because it restored order for only one class of publish.
- A principled fix elsewhere made a latent race here worse (#25528 → #22166), and the thread-safety fix itself waited 32 months as an open PR (opened 2024-02-29, merged 2026-10-23).
- 16 of 26 classified fixes are local patches, typically one reorder, one guard or one retry at the symptom site (#23551, #26565, #27355, #27520, #26431, #27221); the error paths (RC3, six fixes) were evidently not designed with the same care as the state enum.
- The fix for a self-deadlock on the recovery executor was to add another executor (#24401), which later needed cancellation and lifetime management (#26335, #27207).
- No document states the buffer's or the handle's lifecycle, or which thread owns what; the confinement rule appears as one field comment.

Against:
- The explicit enums work: illegal transitions fail loudly, two major bugs were fixed by adding a named state, and #26335 introduced a second small state enum instead of flags. This subsystem is evidence that the remedy the claim implies is effective where applied.
- 9 principled fixes include real deletions of mechanism (`publishFuture`, duplicated send blocks) and consolidation (single close future, single dispatch path).
- Net growth is modest (+985 net lines from fixes in 24 months across ~6,000 lines) and no configuration switch or user-visible workaround was added.
- Recent fixes come with deterministic contract-style tests rather than timing-dependent scenario replays.

---

## k. V5 client and scalable topics (PIP-460/466/468/475/483/486)

**Verdict: PARTLY HOLDS** — the code is seven months old, already has dense fix-on-fix chains and has tripled in size through fixes, but unlike the legacy subsystems the fixes are mostly traceable to written invariants (PIPs, a normative client spec added in month five), and the largest ones add epochs, terms and persisted plans rather than symptom guards. The sentence "it hasn't been made clear what the design principles are" does not hold here; "every patch adds to the complexity" does.

Scope: `pulsar-client-v5/src/main/**`, `pulsar-broker/.../service/scalable/**`, `ScalableTopicResources`/`ScalableTopicMetadata` (`pulsar-broker-common`), admin `ScalableTopics`/`Segments`. Whole scope: 142 commits since first commit 2026-04-24, 69 of them labelled `[fix]` (49%), +32,221/−4,883 lines in main sources, of which fix commits contributed +7,877/−1,740 (24% of added lines). Script: `scripts/chains/fixlist.py --all --since 2025-06-01 pulsar-client-v5/ service/scalable/ ScalableTopic admin/v2/Segments.java ScalableTopics`; classification data in `scripts/chains/k_table.py`.

| File | LOC at first commit | LOC at HEAD | all commits | fix commits | first fix after introduction | net lines from fix commits |
|---|---|---|---|---|---|---|
| `ScalableTopicController` | 274 (2026-04-24) | 2,974 | 33 | 13 | 7 days (#25642) | +1,078 (36% of file) |
| `ScalableTopicProducer` | 378 (2026-04-24) | 1,956 | 21 | 11 | 5 days (#25610) | +1,346 (69% of file) |
| `ScalableCheckpointConsumer` | 365 (2026-04-24) | 1,034 | 15 | 8 | 6 days (#25622, feature completion labelled fix); first defect fix 14 days (#25719) | +717 (69% of file) |
| `SubscriptionCoordinator` | 342 (2026-04-24) | 935 | 16 | 8 | 7 days (#25642) | +402 |
| `ScalableTopicResources` | 222 (2026-04-24) | 967 | 17 | 10 | 8 days (#25650) | +465 |
| `ScalableTopics` (admin) | 595 (2026-04-24) | 1,551 | 31 | 14 | 14 days (#25719) | n/a (mostly API) |
| `ScalableTopicService` | 218 (2026-04-24) | 528 | 23 | 10 | 7 days | n/a |
| `ScalableStreamConsumer` | 354 (2026-04-24) | 1,005 | 19 | 4 | 5 days (#25612, feature completion labelled fix) | n/a |
| `MultiTopicStreamConsumer` | 542 (2026-05-02) | 525 | 10 | 5 | 60 days (#26130) | n/a |
| `DagWatchClient` | 181 (2026-04-24) | 358 | 11 | 5 | 59 days (#26066) | n/a |
| `ScalableTopicsWatcherSession` | 315 (2026-05-01) | 413 | 4 | 2 | 163 days (#26853) | +51 |

Fix-labelled commits per month in scope (fix / non-fix): 2026-04 3/15, 05 7/19, 06 1/13, 07 3/5, 08 2/4, 09 7/6, **10 32/9, 11 14/2**. The `v5.0.0` tag is dated 2026-10-01 (`git log -1 v5.0.0`); 46 of the 69 fix-labelled commits landed in the two months after it and none of the four largest (#26820, #26878, #27286, #27687) is an ancestor of `v5.0.0` or `v5.0.1` (2026-10-22); all four were later cherry-picked to `branch-5.0`. The October surge is therefore a post-release hardening pass on shipped code, not development churn.

### 1. Fix timeline

50 state- or protocol-related fixes (19 more are N, listed below the table). "Found by" is taken from the PR body: *flaky test* = CI failure cited; *perf/RC test* = load test or release-candidate reproduction cited; *review* = body says the problem was raised while reviewing a named PR; *audit* = body gives a Problem/Example derived from reading the code or the spec, with no issue or incident cited.

| PR | merged | what broke | how fixed | class | root cause | found by |
|---|---|---|---|---|---|---|
| #25610 | 2026-04-29 | send during a segment seal fails with AlreadyClosed | treat AlreadyClosed like TopicTerminated: drop the cached segment producer, back off, re-route | L | RC1 | test |
| #25642 | 2026-05-01 | consumers joining after a split never read the sealed parent; child readable before parent | coordinator assigns sealed segments and holds a child until its parents are drained (first statement of the drain-before-assign rule in code) | P | RC9 | dev test |
| #25650 | 2026-05-02 | every DagWatchSession leaked a metadata-store listener for the broker lifetime | one shared store listener + per-path registry with deregistration | P | RC7 | review |
| #25719 | 2026-05-08 | client racing a controller-driven delete silently re-creates a segment topic | forbid auto-creation for the segment domain; controller materialises/heals active segments; checkpoint consumer skips missing sealed topics | P | RC1 | dev test |
| #25778 | 2026-05-15 | two code paths claim the initial segments; exclusive producer conflict swallowed | remove the duplicate claim path (skip in onLayoutChange for the initial layout, drop containsKey short-cut) | P | RC2 | flaky test |
| #25882 | 2026-05-27 | async send path missed the migration retry the sync path got in #25878 | route creation failures through the same retry; detect segment-gone by type or message; larger retry budget | L | RC9 | follow-up |
| #26066 | 2026-06-22 | reconnecting per-topic watch of a namespace queue consumer resurrects a just-deleted topic | new wire flag create_if_missing=false for namespace queue consumers | L | RC1 | audit |
| #26130 | 2026-07-01 | stale per-topic retry timer re-subscribes a topic already removed from the match set | track the Timeout per topic and cancel on closeTopic/close | L | RC1 | audit |
| #26172 | 2026-07-10 | closeTopic() cumulatively acked the prefetch frontier: unreceived messages lost | delete the ack-on-close flush | P | RC8 | audit |
| #26287 | 2026-08-10 | flush() completes before the caller-facing send future (sibling dependents, LIFO) | register the caller-facing future in inFlightSends | P | RC6 | flaky test |
| #26433 | 2026-09-02 | clean close of a scalable consumer left a zombie group member (shared connection never goes inactive) | new CommandScalableTopicUnsubscribe, consumer-id guarded | P | RC9 | follow-up of #26208 |
| #26540 | 2026-09-11 | no backpressure in async producer; unbounded dispatch chain; IO-thread self-deadlock | admission and memory accounting on the caller thread before queueing; dispatch executor | P | RC6 | perf test / issue |
| #26613 | 2026-09-16 | DAG watch keeps reconnecting on a closing client | guard: return if v4Client.isClosed() | L | RC1 | perf test |
| #26617 | 2026-09-17 | retry storm: each segment-gone retry dropped and re-created the producer on a terminated topic (2,958 creations/s) | keep the dead producer until applyLayout drops it (reverses the drop-on-failure rule of #25610) | R | RC9 | perf test |
| #26686 | 2026-09-22 | send future never completes: completion queued on an executor that shutdownNow() drops | complete in place when the client is closing | L | RC1 | flaky test |
| #26838 | 2026-10-07 | checkpoint groups counted as consumers needing buckets: useless rebucket rollovers | exclude checkpoint groups from the consumer-scale count | L | RC8 | audit |
| #26806 | 2026-10-07 | flaky auto-scale test: evaluation coalesced into an in-flight one | test awaits the in-flight evaluation (11 lines of test hook in main) | T | RC6 | flaky test |
| #26844 | 2026-10-08 | checkpoint consumer at latest attaches new segments at latest and skips their first messages | segments created after start are read from earliest | P | RC8 | audit |
| #26837 | 2026-10-09 | ungrouped checkpoint consumer delivers child before parent; sealed readers never end | client-side parent-before-child hold (heldReaders, drainedSegments), end-of-sealed-segment detection | P | RC9 | audit vs spec |
| #26840 | 2026-10-10 | Diff arriving between initial snapshot and setListener is lost for good | single-flight notifyListener that replays what arrived before the listener | P | RC2 | audit |
| #26842 | 2026-10-10 | GC prunes an intermediate sealed segment and cuts the link to a not-yet-drained ancestor | prune ancestors first | P | RC9 | review of #26837 |
| #26839 | 2026-10-10 | checkpoint omits segments without a received message; restore replays history | seed a position for every attached segment | P | RC8 | audit vs spec |
| #26848 | 2026-10-10 | failed initial attach dropped for good; topic removed during attach stays attached | track in-flight attaches, retry initial, drop on removal | L | RC1 | audit |
| #26850 | 2026-10-11 | drain check looked one generation back and only at active segments | hold a segment until every ancestor is drained | P | RC8 | review of #26842 |
| #26851 | 2026-10-11 | namespace stream consumer re-creates deleted topics (sibling of #26066) | createIfMissing=false on the stream path too | L | RC1 | audit |
| #26852 | 2026-10-11 | deleting a segment topic deleted the scalable topic schema | keep the shared schema on segment delete | L | RC9 | audit |
| #26853 | 2026-10-11 | late metadata read re-adds a deleted topic to the namespace watch | per-topic read id; only the latest read applies; ignore ChildrenChanged | L | RC4 | audit |
| #26854 | 2026-10-11 | layout pushed between initial layout and setListener is lost | same single-flight notifyListener, second copy (DagWatchClient) | P | RC2 | audit |
| #26869 | 2026-10-12 | namespace/tenant delete left scalable topics behind | delete them in the namespace delete path | L | RC9 | audit |
| #26857 | 2026-10-12 | subscribe response written after a newer assignment update with the same epoch | answer the subscribe from inside the coordinator push; answered flag | L | RC6 | review of #26836 |
| #26858 | 2026-10-12 | setListener replay (added in #26173) races the IO-thread push: older assignment applied last | same single-flight notifyListener, third copy (ScalableConsumerClient) | P | RC2 | audit |
| #26871 | 2026-10-12 | legacy segments of a migrated topic addressed with the wrong topic name | use the persistent:// name | L | RC8 | audit |
| #26874 | 2026-10-12 | several retry chains per consumer; reconcile stalls behind a pending subscribe | rework single-flight reconcile: retryScheduled, retryGeneration, backoffResetSinceRetry | L | RC3 | review of #26837 |
| #26876 | 2026-10-12 | initial listing overwrites events handled while it was in flight | buffer events during listing (changedDuringListing) and settle afterwards | L | RC2 | audit |
| #26875 | 2026-10-12 | recursive delete removes the controller lock and every controller re-elects itself | deleted marker in the topic record, lock/record listeners, reElecting flag | L | RC1 | audit, 16/16 repro |
| #26878 | 2026-10-12 | split brain: a leader ignored later election state changes | election listener drives the controller; term counter; leadership/takeover futures | P | RC4 | audit |
| #26882 | 2026-10-12 | transaction state of a deleted segment left behind | delete it with the segment | L | RC9 | audit |
| #26887 | 2026-10-13 | ack records of open transactions left behind on segment/subscription delete | delete them too | L | RC9 | audit |
| #26820 | 2026-10-19 | async sends of one key stored out of order across a split (independent retry timers) | per-segment send tracking, retiring segments, parked/held sends, three locks (+759 lines) | P | RC6 | RC testing |
| #27272 | 2026-11-03 | subscription delete failed on ZooKeeper and Oxia (non-empty node) | recursive delete | L | RC8 | audit |
| #27284 | 2026-11-04 | buffered message of a revoked reader overwrites the new reader checkpoint position | fence positions by reader-attachment identity | P | RC4 | audit |
| #27553 | 2026-11-10 | segment load report re-creates the node of a deleted topic; namespace delete fails | namespace delete removes record-less nodes | L | RC1 | flaky test |
| #27560 | 2026-11-10 | same root cause: load report after record delete | reporter reads the record and skips the write if missing/deleted (check-then-act) | L | RC1 | flaky test |
| #27561 | 2026-11-10 | same root cause: admin GET/PUT/DELETE cannot handle a record-less node | special-case the empty record in the endpoints | L | RC1 | flaky test |
| #27286 | 2026-11-10 | controller failure between sealing the parent and publishing the new DAG strands producers | persisted PendingLayoutTransition replayed by the next leader; incarnationId; per-term mutation sequencer | P | RC3 | audit |
| #27596 | 2026-11-15 | late close of the previous connection marks a re-registered consumer disconnected and evicts it | compare the session connection with the closed one | L | RC4 | issue |
| #27283 | 2026-11-18 | send waiting for a segment producer outlives sendTimeout and retains payload | logical send deadline; sync and async share one dispatch/recovery path | P | RC3 | audit vs spec |
| #27389 | 2026-11-19 | sealed parent released while an open transaction hides its tail; late read after revoke | require observed end-of-topic plus fresh empty check; claim reader identity under the lifecycle lock | L | RC9 | audit |
| #27687 | 2026-11-23 | GC deleted a sealed segment with QUEUE backlog (queue subscriptions are not registered) | consult the cursors actually present on the segment | L | RC9 | audit |
| #27688 | 2026-11-23 | split/merge/rebucket did not create QUEUE subscriptions on children: loss | create the parents' durable subscriptions on successors | L | RC9 | audit |

N (not state/concurrency related, or feature completion labelled `[fix]`): #25612 and #25622 (wiring Stream/Checkpoint consumers to the coordinator — features), #25720, #25727, #26177, #26281, #26679, #26711, #26799, #26920, #26950, #26949, #26945, #24256, #26953, #27178, #27527, #27634, #27357.

Counts: **P 21, L 27, T 1, R 1, N 19** (of 69).
Root causes (50 classified): **RC1 12, RC2 5, RC3 3, RC4 4, RC5 0, RC6 5, RC7 1, RC8 7, RC9 13.**
How found (50 classified): audit 28, flaky test 7, review of another fix 5, perf/release-candidate testing 4, other (developer tests, follow-ups, one linked issue #27594 behind #27596) 6. No fix in this subsystem cites a production incident; the code first shipped in 5.0.0 on 2026-10-01.

Reading of the counts: the P share (42% of classified) is high for this repository, and the dominant root causes are RC9 (contract between components not written down: who owns a segment producer's removal, whether QUEUE subscriptions are "registered", what "drained" means under transactions) and RC1 (delete/close racing an in-flight operation). Classic lock/re-entrancy bugs (RC5) are nearly absent (the one instance, an IO-thread self-deadlock, was removed as part of #26540), which is consistent with the code having documented guards from the start (section 3).

### 2. Fix-on-fix lineage

**Chain K1 — producer send across a segment seal** (`ScalableTopicProducer`, 378 → 1,956 LOC; 2026-04-29 → 2026-11-18, 6.7 months, 8 steps)
`#25610 → #25878 → #25882 → #26540 → #26617 → #26686 → #26820 → #27283`
- #25610 (5 days after the file was added): treat `AlreadyClosed` as segment-gone; **drop the cached segment producer**, sleep, retry.
- #25878 (a `[test]` PR with "transition fixes") hardens the sync path for migration; #25882 says the async path "had the same gap and was missed" and adds message-string matching (`isSegmentGoneError`, `SEGMENT_NOT_ACTIVE` constant at `ScalableTopicProducer.java:98`) plus a 10-attempt budget (`:94`).
- #26540 replaces the append-only dispatch chain after an issue showed 10.6M queued links and an IO-thread self-deadlock.
- #26617 **reverses #25610's drop-on-failure rule** ("leaves a dead segment producer where it is until `applyLayout` drops it") after a perf run showed 2,958 producer creations in one second at a split. Classified R.
- #26686 patches a lost completion when the client closes (complete in place if `client.v4Client().isClosed()`).
- #26820 finds that the per-send retry timers introduced by the earlier steps reorder a key's messages across a split (11–22 messages per split at 4,000 msg/s on `5.0.0-candidate-1`) and replaces them with segment retirement, parked and held sends, `orderLock`/`releaseLock` (+759 lines).
- #27283 then makes the logical send deadline survive all of the above and merges the sync and async dispatch paths that #25878/#25882 had patched separately (+737/−196 in the file).
Evidence: all eight PRs modify the same retry/dispatch region; #26617 and #26820 cite the earlier behaviour in their bodies; `git log -S` shows `SEND_PARKED`, `orderLock`, `releaseLock`, `droppedChainTails`, `pendingChainHeads` first appear in #26820 and `pendingCompletions` in #27283.

**Chain K2 — "state pushed once, listener set later"** (three sibling classes, 2026-07-10 → 2026-10-12)
`#26173 (replay added in setListener) → #26840 → #26854 → #26858`
- The broker pushes each layout/assignment/topic-set diff exactly once. All three client-side session classes delivered pushes only to an already-set listener.
- #26173 (an `[improve]`) added a replay inside `ScalableConsumerClient.setListener`. #26840 (2026-10-10) fixed the lost-update in `ScalableTopicsWatcher`, #26854 (2026-10-11) the same bug in `DagWatchClient`, and #26858 (2026-10-12) fixed the **replay itself**, which ran on the caller thread unserialised with the IO-thread push and could apply an older assignment last.
- Outcome: three textually near-identical `notifyListener()` single-flight loops with a `pendingNotifications` counter (`DagWatchClient.java:77`, `ScalableConsumerClient.java:97`, `ScalableTopicsWatcher.java:105`). The mechanism is principled (serialises delivery without holding a lock in the callback) but was applied three times in three days rather than extracted once; #26858 also had to widen `catch (Exception)` to `catch (Throwable)` in the copy merged the day before.

**Chain K3 — a deleted topic comes back** (2026-05-08 → 2026-11-10, 6 months, 10 steps)
`#25719 → #26066 → #26851 → #26853 → #26876 → #26875 → #26869 → #27553 → #27560 → #27561`
Each step closes one writer that can re-create metadata or a topic after deletion: client auto-create on a segment (#25719), the namespace queue consumer's reconnecting watch (#26066, new wire flag), the namespace *stream* consumer's identical path (#26851), a late metadata read in the broker's namespace watch (#26853, read ids), its initial listing (#26876), the controller's own leader election re-creating the lock (#26875, `deleted` marker), then the segment load reporter, patched three times in one day: tolerate the residue in namespace delete (#27553), check-before-write in the reporter (#27560 — itself a non-atomic read-then-write, `SegmentLoadReporter`), and teach the admin endpoints to handle a record-less node (#27561). The principled element — a tombstone (`ScalableTopicMetadata.deleted`, `ScalableTopicMetadata.java:70`) and later an `incarnationId` (`:74`) — arrived at steps 6 and (via #27286) after step 10; no step consolidated the earlier per-writer guards.

**Chain K4 — per-key order across splits (drain-before-assign)** (2026-05-01 → 2026-11-23)
`#25642 → #26837 → #26842 → #26850 → #27389 → #27687 → #27688`
#25642 introduced parent-drain ordering for stream subscriptions. #26837 found the ungrouped checkpoint consumer had none. Reviewing #26837 exposed that sealed-segment GC cut ancestor links (#26842); reviewing #26842 exposed that the drain check only looked one generation back (#26850). #27389 found "drained" was wrong while an open transaction hides the tail. #27687/#27688 found QUEUE subscriptions were invisible to both GC and split (message loss). Each PR body cites its predecessor. This is the healthy form of a chain — each review widened the invariant — but it also shows the invariant ("a segment is readable by subscription S only after every ancestor is drained for S; a segment is prunable only if drained for every subscription that exists on it") was never written in one place: it is enforced separately in `SubscriptionCoordinator.isAssignable` (`SubscriptionCoordinator.java:512`), `ScalableCheckpointConsumer` (`heldReaders`, `:125`) and the controller's `prunable` check (`ScalableTopicController.java:2605`).

**Chain K5 — controller leadership** (2026-10-07 → 2026-11-15)
`#26806 → #26875 → #26878 → #27286 → #27596`
#26875 and #26878 were written against each other ("Since this PR was opened, #26875 closes a follower's election…" in #26878's body). #26878 adds `term` (`ScalableTopicController.java:206`), splits `electionState` (`:200`) from `leaderState` (`:197`), and adds `leadership`/`takeOverAttempt` futures. #27286, four weeks later, re-serialises all layout, subscription and GC mutations per term (`layoutMutations` sequencer, `:167`) and persists a transition plan; +671/−203 in the controller alone. #27596 adds a connection-identity check that the unsubscribe path had since #26433.

**Chain K6 — single-flight reconcile, copied three times**: review of #26837 found two defects in the checkpoint consumer's reconcile loop; #26874 fixed "the same single-flight reconcile loop" in `ScalableStreamConsumer` and `ScalableQueueConsumer`, adding `retryScheduled`, `retryGeneration`, `backoffResetSinceRetry` (`ScalableStreamConsumer.java:186-190`).

**Chain K7 — checkpoint positions**: `#25622 → #25719 → #26844 → #26839 → #27284 → #27389`; #27389's body explicitly preserves "the receive-time reader-attachment fencing already merged in #27284".

Elapsed first-fix to last-fix: K1 6.7 months, K3 6 months, K4 6.8 months — i.e. the whole life of the code. Shortest fix-on-fix interval: 1 day (#26854 → #26858; #27553 → #27560 → #27561 same day).

### 3. Implicit state machine

Explicit lifecycle enums in the new code: only `SegmentState {ACTIVE, SEALED}` (`pulsar-common/.../scalable/SegmentState.java:28`) and the reused `LeaderElectionState`. Everything else is fields.

**`ScalableTopicController`** (`pulsar-broker/.../service/scalable/ScalableTopicController.java`)

| field | type | guard | line | writers |
|---|---|---|---|---|
| `currentLayout` | volatile `SegmentLayout` (immutable) | written under `this` | 113 | takeover, layout mutation completion |
| `leaderState` | volatile `LeaderElectionState` | written under `this`, read lock-free | 197 | takeover success, term end |
| `electionState` | `LeaderElectionState` | `this` (stated in comment) | 200 | election listener (#26878) |
| `term` | long | `this` (stated) | 206 | every `electionState` change (#26878) |
| `leadership`, `takeOverAttempt` | `CompletableFuture<Void>` | `this` (stated) | 213, 216 | takeover/retry (#26878) |
| `closed` | volatile boolean | none | 227 | close, topic-deleted action |
| `reElecting` | `AtomicBoolean` | CAS | 235 | lock-deleted listener (#26875) |
| `gcTask`, `autoScaleTask` | volatile `ScheduledFuture` | `synchronized` schedule/cancel | 141, 144 | leader start/stop |
| `autoScaleEvaluation` | volatile record of two `AtomicBoolean` (inFlight, reEvaluate) | per-term object | 147 | scheduler, consumer-change (#27286 made it per term) |
| `layoutMutations` | volatile `FutureUtil.Sequencer` | replaced per term | 167 | #27286 |
| `layoutRecoveryTask` | `ScheduledFuture` | `this` | 168 | #27286 |
| persisted: `deleted`, `incarnationId`, `pendingLayoutTransition` | fields of `ScalableTopicMetadata` | metadata-store CAS | `ScalableTopicMetadata.java:70,74,82` | #26875, #27286 |

Product of the boolean/enum dimensions: closed(2) × leaderState(3) × electionState(3) × reElecting(2) × leadership pending(2) × takeover pending(2) × gcTask(2) × autoScaleTask(2) × recoveryTask(2) × pendingTransition(2) × deleted(2) = 4,608 combinations. Intended states, as far as PIP-468's "Leader Election and Failover" section and the field comments allow one to reconstruct: about six (not started; following; taking over in term *t*; leading; leading with an interrupted transition being replayed; closed/deleted). The legal combinations are **not enumerated anywhere**; they are implied by the comments on each field. This is better than the legacy code (each field says what guards it and what it means), but it is the same shape: the lifecycle is a product of fields, and three of the four fix PRs in chain K5 added fields to it.

**`ScalableTopicProducer`** (`pulsar-client-v5/.../ScalableTopicProducer.java`): three monitors — `dispatchLock` (`:198`), `orderLock` (`:246`), `releaseLock` (`:290`) — plus `closed` (volatile, `:296`), `closeFuture` (`:298`), `holdingSends` (`:264`, guarded by `orderLock`), `releaseScheduled` (`AtomicBoolean`, `:291`), `layoutChanges` (`:284`), five concurrent collections of in-flight bookkeeping (`segmentProducers` `:182`, `pendingDispatches` `:200`, `droppedChainTails` `:206`, `pendingChainHeads` `:214`, `pendingCompletions` `:236`). A per-send state *is* explicit: `SEND_UNTRACKED / SEND_IN_FLIGHT / SEND_PARKED / SEND_HELD` int constants (`:102-108`). Lock ordering between the three monitors is not stated in a class comment. None of the three locks and none of the send states existed before #26820.

**Consumers**: `ScalableStreamConsumer` has `reconcileInProgress` (`:184`), `retryScheduled` (`:186`), `backoffResetSinceRetry` (`:188`), `retryGeneration` (`:190`), `deliveryStarted` (`:101`), `closed` (`:206`), `segmentReceiveEpoch` (`:179`); `ScalableCheckpointConsumer` has `reconcileRequested` (`:178`), `reconcileInProgress` (`:180`), `retryScheduled` (`:182`), `closed` (`:189`) and five per-segment maps (`heldReaders`, `drainedSegments`, `exhaustedSegments`, `attachedReaders`, `sealedProbes`, `:123-134`). `ScalableTopicsWatcherSession` has four `AtomicBoolean`s (`closed`, `snapshotEmitted`, `initialResponseCompleted`, `metricsTrackingStopped`, `:123-126`), `flushScheduled` (`:134`), `inFlightReads`/`lastReadId` (`:111-112`) and `changedDuringListing` (`:121`). For the watcher session, 2^5 = 32 flag combinations for what is a three-phase lifecycle (listing → streaming → closed).

Generations/epochs present at HEAD and where they came from (`git log -S`): layout `epoch` (original design, PIP-468); `segmentReceiveEpoch` (#26208, improve); `term` (#26878, fix); `retryGeneration` (#26874, fix); read ids (#26853, fix); reader-attachment identity (#27284, fix); `incarnationId` (#27286, fix); connection identity on disconnect (#27596, fix). Six of eight were added by fixes: the design had a version for the layout but not for controllers, sessions, readers, retries or topic incarnations.

### 4. Stated design

- **PIPs.** `pip/pip-468.md` states the split and merge protocols step by step with a "Why this ordering matters" section (`pip/pip-468.md:264-307`), an immutable versioned `SegmentLayout` with a CAS update (`:139-153`, `:297`), and a failover summary (`:443-466`). `pip/pip-460.md:252` states the happens-before rule for parents and children; `pip/pip-475.md:169` restates drain-before-assign for migration; `pip/pip-486.md` covers key-shared buckets. None of them has a section on threading, on what happens when the controller dies between steps 3 and 4 (fixed by #27286), on a leader losing its lock while running (#26878), or on deletion racing the controller (#26875). The PIP's "Non-leader brokers" paragraph (`pip/pip-468.md:464-466`) describes a `checkLeader()` guard on a state that, per #26878, was only ever written once.
- **Client specification.** `spec/scalable-topics/` (13 files, ~1,800 lines, added by #26805 on 2026-10-01, five months after the implementation) is a normative, language-neutral spec with RFC-2119 wording: per-key ordering across split/merge (`client-behavior.md:42-46`), bounded segment-gone retry (`:51-57`), "acknowledgment is always explicit" (`:91`), epoch-monotonic application of layouts (`:16`, `:112`), concurrency rules (`:134-140`), and a numbered conformance checklist C1–C15 (`conformance.md:27-41`).
- **Do fixes cite it?** Yes, after it existed: #26837 ("`spec/scalable-topics/client-api.md` §4 … §3.2 requires per-key order"), #26839 (§4.3), #26850 (§3.2), #27283 ("the Stable scalable-topics specification requires bounded segment-gone retries"). #26878/#27286 cite PIP behaviour implicitly but did not update `pip/pip-468.md` (its history shows only feature and authorization commits).
- **In-code documentation.** Field-level guard comments are systematic ("Guarded by `this`", "Guarded by `orderLock`") in the controller, producer and consumers; there is no class-level statement of the lifecycle or lock order.
- **Tests.** Mostly scenario tests named after the bug (`V5LayoutChangeDuringCreateTest`, `ScalableTopicsWatcherSessionDeleteRaceTest`, `V5ProducerSegmentGoneTest`, `ScalableTopicControllerFailoverTest`), with good deterministic control (gated futures, injected clocks). Two are closer to contract tests: `ScalableTopicProducerOrderingTest` (16 tests) and `ScalableTopicProducerRetryContractTest` (1,089 lines, added by #27283). `SegmentLayoutTest` (21 tests) covers the immutable layout. A search for `jqwik|@Property|randomized|invariant` in the scalable test directories finds no property-based or model-based test; the spec's "Test guidance" (`conformance.md:65`) is marked informative.

### 5. Net complexity effect

- Lines in main sources from fix-labelled commits: +7,877/−1,740 (net +6,137) out of +32,221/−4,883 total. In `ScalableTopicProducer` and `ScalableCheckpointConsumer` 69% of the current file is net growth from fix commits.
- Fields, flags and locks introduced by fixes (all verified with `git log -S`): `term`, `electionState`, `leadership`, `takeOverAttempt` (#26878); `reElecting`, `topicDeletedAction`, metadata `deleted` (#26875); `layoutMutations`-per-term, `layoutRecoveryTask`, `autoScaleEvaluation` record, metadata `incarnationId` and `pendingLayoutTransition` (#27286); `orderLock`, `releaseLock`, `SEND_*` states, `holdingSends`, `holdScopes`, `droppedChainTails`, `pendingChainHeads` (#26820); `pendingCompletions` (#27283); `notifiedLayout`/`notifiedAssignment`/`pendingNotifications` ×3 (#26840, #26854, #26858); `reconcileRequested`, `heldReaders`, `drainedSegments` (#26837); `retryGeneration`, `backoffResetSinceRetry` (#26874); `inFlightReads`, `lastReadId` (#26853); `changedDuringListing` (#26876); `answered` flag in `ServerCnx.ScalableConsumerRegistrationRef` (#26857); `drainPollInProgress` (#25642).
- Wire-protocol additions made by fixes: `create_if_missing` on `CommandScalableTopicLookup` (#26066), `CommandScalableTopicUnsubscribe` (#26433).
- Mechanisms deleted by fixes: the ack-on-close flush (#26172); the duplicate initial-claim path (#25778, −4 lines); the per-session metadata-store listener (#25650); the per-send `delayedExecutor` retry timers (#26820); the separate sync and async dispatch paths (#27283, −193 lines). I found no fix that removed a flag or guard added by an earlier fix; chain K3's per-writer guards all remain at HEAD.
- Configuration: none of the fixes added a broker config switch (`git log -S scalableTopic -- ServiceConfiguration.java` lists only #25616, #25619, #25980, #26118, #26434, all feature PRs; 24 distinct `scalableTopic*` names exist).

### 6. Verifiability candidates

Properties:
1. **Per-key publish order.** For any key, messages are stored in send-call order across any sequence of split/merge/rebucket. Violated by the code fixed in #26820 (11–22 reorders per split), and by #27082's sibling #27080 for plain-vs-transactional publishes on segments.
2. **Drain-before-read.** Subscription S never receives a message from segment X while an ancestor of X still holds an unacknowledged/undelivered message for S. Violated before #25642, #26837, #26842, #26850, #27389.
3. **No loss on layout change / GC.** A sealed segment is not deleted while any durable subscription has backlog on it, and every durable subscription of the parents exists on each successor before producers are redirected. Violated before #27687, #27688; PIP-468 step 2 states the second half and the implementation missed QUEUE subscriptions.
4. **At most one serving controller per topic per term; a transition started in term *t* is completed or replayed, never abandoned.** Violated before #26878 (split brain) and #27286 (stranded producers).
5. **Deletion is final.** After `deleteScalableTopic` completes no component re-creates the topic record, its children or its segment topics. Violated before each of the ten PRs in chain K3.
6. **Monotonic application.** A client never applies layout/assignment *n* after *n+1*. Violated before #26857, #26858; lost updates before #26840, #26854.

Ratings:
- (i) Explicit state enum + transition function: **high** for `ScalableTopicController` (a `ControllerPhase` keyed by term would absorb `leaderState`, `electionState`, `reElecting`, `leadership`, `takeOverAttempt`, `closed`; the per-field comments already describe the transitions) and for the three client session classes (one shared "push-once session with late listener" component would replace three copies). **Medium** for `ScalableTopicProducer`, which already has an explicit per-send state but three locks.
- (ii) Small executable model: **high — the best candidate in this slice.** The split/merge protocol is already written as five numbered steps in `pip/pip-468.md:264-307`, the layout is an immutable value with a CAS, and actors are few (controller leader(s), metadata store, one producer, one consumer per subscription type, GC). A TLA+/Quint/P model of {split steps, controller crash and re-election, GC prune, subscription drain, QUEUE vs STREAM subscription, topic delete} would have produced counterexamples for #26842 (prune intermediate segment), #26850 (two generations), #27286 (crash between seal and CAS), #26878 (two leaders), #27687/#27688 (unregistered subscriptions) and chain K3 (resurrection), each within a few steps. The producer-ordering bug (#26820) is equally small as a model: one key, two segments, a retry timer and a layout switch.
- (iii) Stateful property-based testing against a model: **high** for `SegmentLayout` + `SubscriptionCoordinator` (pure, synchronous under one monitor, already unit-tested with fakes) and for `ScalableTopicProducer` with the fake segment producers that `ScalableTopicProducerOrderingTest` already uses: generate random interleavings of send/complete/fail/applyLayout/close and check property 1 and "every send future completes".
- (iv) Deterministic concurrency testing of real code: **medium**. The client classes take injected executors and timers in tests already; the controller uses the shared broker scheduler and metadata-store callbacks, which the existing failover tests gate by hand.

### Evidence for / against the claim in this subsystem

For:
- Fix-on-fix is already established in code first committed on 2026-04-24: chain K1 has eight steps over 6.7 months in one file, including a reversal (#25610 → #26617) and a 759-line mechanism (#26820) to undo the reordering caused by the retry timers the earlier fixes added; `ScalableTopicProducer` went from 378 to 1,956 lines and 69% of it is net growth from `[fix]` commits.
- "Each bug gets its own workaround": chain K3 closed ten separate resurrection paths one at a time over six months (#25719 … #27561), three of them on the same day for one root cause, and #27560 is itself a non-atomic check-then-write. The same lost-update bug was fixed three times in three sibling classes in three days with a copied mechanism (#26840, #26854, #26858), and the same reconcile defects were fixed in three consumers (#26837, #26874).
- The lifecycle is again a product of fields: the controller has ~11 lifecycle-relevant fields (4,608 combinations for about six intended states, `ScalableTopicController.java:113-238`), and the legal combinations are not enumerated. Six of the eight generation/epoch counters now in the code were added by fixes.
- Corner cases of state handling were not addressed up front: controller crash mid-split, leader losing its lock, delete racing election, late disconnect of a replaced connection, and a listener registered after the first push were all found after the 5.0.0 tag (46 of 69 fix commits are post-tag).
- No fix removed an earlier fix's guard; net effect of the fix series is +6,137 lines and ~35 new fields/locks.

Against:
- The design *is* stated, and increasingly so: PIP-468 gives the split/merge protocol with rationale, and `spec/scalable-topics/` is a normative spec with a conformance checklist; fixes from October onwards cite spec sections as the reason a behaviour is a bug (#26837, #26839, #26850, #27283). This is the opposite of "it hasn't been made clear which problem the code is supposed to solve".
- 21 of 50 classified fixes are principled, and the heaviest ones introduce the missing concept rather than a guard: election terms (#26878), a persisted, replayable transition plan with topic incarnation (#27286), reader-attachment fencing (#27284), a single dispatch path for sync and async sends (#27283), removal of ack-on-close (#26172).
- Chain K4 shows review working as intended: each fix's review widened the invariant and produced the next fix within a day or two (#26837 → #26842 → #26850), with the reviewer credited in the PR body.
- Guards are documented per field and re-entrancy/deadlock fixes (RC5) are absent; listener delivery is deliberately done without holding locks (`DagWatchClient.java` `notifyListener`).
- All but one of the bugs were found by audit, review, flaky tests or load tests before any cited user report; the fix rate reflects an active hardening pass in the weeks after first release rather than years of accumulated incidents.

Bottom line: fresh code written quickly against a protocol-level design reproduced the repository's characteristic failure modes within days (missing generations, close/delete races, duplicated sibling paths), and its fixes add mechanisms faster than they remove them. What differs from the legacy subsystems is that the invariants exist in writing and the larger fixes move toward them. The split/merge/failover protocol is the single best target in the repository for a small executable model, because the specification text already exists and at least seven merged fixes correspond to short counterexamples.

---

# Cross-cutting synthesis

All counts below are over the 403 distinct state-related fix PRs classified in the eight sections (`scripts/chains/aggregate.py`).

## 1. Recurring root causes

| Code | Root cause | Count | Share | Densest in | Example PRs |
|---|---|---|---|---|---|
| RC2 | Check-then-act: state read at one time or on one thread, acted on later | 69 | 17% | b (24), d (15), a (14) | #26289 and #26797 (permits vs queued Flow), #24793 (producer added to a closed topic), #19352 (cursor created during an add), #21767 (clear vs enqueue), #24945 (concurrent first snapshot) |
| RC8 | Plain sequential logic error | 62 | 15% | d (21), b (16), a (13) | #24938 → #25037 (backlog off by one, then its fix), #26001 (wrong variable), #27615 (32-bit entry id) |
| RC9 | Unstated contract between components | 61 | 15% | b (16), k (13), c (12) | #25592 (sweep moved into a hook every caller must remember), #24478 (PIP-192 "safe mode" vs the PIP-378 store), #27687 and #27688 (QUEUE subscriptions invisible to GC and split), #25087 → #25110 (trim vs cursor persistence) |
| RC3 | Flag, future or state not reset on an error or alternate path | 60 | 15% | d (18), b (13), a (8) | #27059 (`havePendingRead` stuck after a throw), #23772 (create-ledger timeout), #26025 (init future pending forever), #25317 → #27529 (send never completes), #27563 (second delete never calls back) |
| RC1 | Close, terminate, delete or disconnect racing an in-flight operation | 45 | 11% | k (12), b (11), c (8) | #26678 and #26680 (terminate vs adds and rollover), #27136 (metadata delete during load), #25719 … #27561 (deleted scalable topic re-created), #27007 (replay read pending at last disconnect) |
| RC7 | Accounting drift: permits, counters, sizes, buffers | 34 | 8% | d (19), b (7), a (4) | #26726, #27278 (permit lost on a dropped message), #26455 (buffer ownership on seven failure paths), #25581 (unacked count), #26585 (280k leaked write handles) |
| RC4 | Missing epoch or generation: a stale callback or object acts on a newer incarnation | 30 | 7% | b (8), d (7), a (4), k (4) | #26174 and #27093 (stale read completion), #16647 (late ledger creation replaces the current ledger), #26145 (stale unload removes a newer cache entry), #26132 (old reader's close aborts the new init), #27081 (superseded connect attempt), #26878 (controller ignores a lost election) |
| RC6 | Executor or thread-hop ordering assumption; blocking on the wrong thread | 28 | 7% | d (8), a (7), k (5) | #27062 → #27087 → #27200 (FLOW before ACK on reconnect), #26810 and #26809 (value read after a hop or handoff), #27056 (timer thread touches a recycled op), #26042 (all policy listeners on one thread), #26820 (independent retry timers reorder a key) |
| RC5 | Re-entrancy, lock order, deadlock, recursion | 14 | 3% | c (3), e (3) | #23854 and #27618 (Key_Shared lock order), #26570 (cursor lock vs mark-delete queue), #23786 and #24939 (callbacks inside `ConcurrentHashMap.compute`), #26432 (29,700 re-entrant deletes), #27410 (topic lock vs producer monitor) |

Per subsystem:

| | RC1 | RC2 | RC3 | RC4 | RC5 | RC6 | RC7 | RC8 | RC9 | n |
|---|---|---|---|---|---|---|---|---|---|---|
| a Dispatchers | 3 | 14 | 8 | 4 | 2 | 7 | 4 | 13 | 5 | 60 |
| b Managed ledger | 11 | 24 | 13 | 8 | 2 | 2 | 7 | 16 | 16 | 99 |
| c Topic lifecycle | 8 | 5 | 7 | 3 | 3 | 0 | 0 | 2 | 12 | 40 |
| d Java client | 6 | 15 | 18 | 7 | 2 | 8 | 19 | 21 | 11 | 107 |
| e Topic policies | 1 | 3 | 3 | 2 | 3 | 2 | 1 | 2 | 2 | 19 |
| f Extensible LB | 2 | 1 | 5 | 3 | 2 | 2 | 1 | 1 | 2 | 19 |
| g Transactions | 4 | 4 | 6 | 1 | 2 | 3 | 2 | 0 | 4 | 26 |
| k V5 / scalable | 12 | 5 | 3 | 4 | 0 | 5 | 1 | 7 | 13 | 50 |

Readings:

- **Concurrency and lifecycle faults (RC1–RC7) are 280 of 403 (69%).** The "threading and concurrency" attribution in the claim is right for about two fixes in three.
- **The profile differs by code age.** Legacy broker code is dominated by check-then-act and un-reset flags (RC2, RC3). The client adds accounting drift (RC7) because permits, memory reservations and pooled buffers are released by hand on every exit path. New V5 code is dominated by delete/close races and unstated contracts (RC1, RC9) and has no deadlock fixes at all, which fits code that documented its lock guards from the start but not its failure environment.
- **RC4 is the clearest missing design principle.** Thirty fixes and about twenty separate generation or identity checks were added, each rediscovered locally: `readOpEpoch`, `activeConsumerGeneration`, `ledgerCreationGeneration`, `WaitingRead` identity, future identity in the topic cache, ownership generation, attempt epoch, `seekCount`, `ackGeneration`, init-future identity, `term`, `incarnationId`, read ids. No shared helper or stated rule ("every asynchronous completion carries the generation that issued it") exists.

## 2. Recurring repair patterns

These are patterns in how fixes were made, independent of root cause.

| Pattern | Instances |
|---|---|
| **One rule, applied one call site at a time** | Cache-entry identity at five call sites over 50 months, lost once in a refactor (#17526 → #20527 → #23884 → #26145 → #26197 → #27291). Stale mark-delete properties at three call sites in three PRs (#25165, #25796, #25862). The pending-ack hook forgotten by three callers (#25624, #27415, #27416). Terminal-state check on the unbatched then the batched send path (#25317 → #27529). The same lost-update fix copied into three V5 session classes in three days (#26840, #26854, #26858). "Cannot delete after cluster removal" guarded at three sites (#23360, #24097, #24648). |
| **Deadlock fixed by a hop or a finer lock, which opens a race** | #23786 thread hop → #26513 read served during reload, 20 months later. #23854 monitor split into RW locks → #26471 non-atomic decrement and remove. #25681 adds `synchronized` → #25990 removes it 63 days later. "Never complete a future inside `compute`" learned three times (#23786, #24939 → #24980, #26025). |
| **Lifecycle enum value plus side flags** | `ManagedLedgerImpl.State.Terminated` gained four fields in 66 days. `ManagedCursorImpl` has `SwitchingLedger` as an enum state and a separate three-phase enum. `isFenced` has two meanings told apart by a second flag and has three different guards. `Closing` is documented as terminal by #27478 and left by #27200. The load manager's `INIT` also means "closed" (#27393). |
| **Hand-maintained second copy of a path** | `handleExisting` vs `handleEvent` in the ownership channel (#25379, #27317). Sync vs async send in the V5 producer (#25878, #25882; merged by #27283). Lock-free copy of permit logic for Exclusive/Failover (`Consumer.java:993-1020`). `NonPersistentTopic` close logic. |
| **Timer or watchdog as a backstop for a lost trigger** | `checkAndUnblockIfStuck` (#9789, patched by #24006), `topicFencingTimeoutSeconds`, `topicPoliciesCacheInitTimeoutSeconds` (#26025), the read-back timer (#27369), the syncer reconcile loop (#25946), the 5 × 100 ms add-consumer retry (#24934), the cluster-removal delete timer (#26432). |
| **Fix states what it leaves open** | #27093 ("does not claim to fix every independently created orphan `waitingReadOp` state"), #27007 and #26868 (queued-dispatch limitation, closed by #27197), #27369 (open question on readers without owned bundles). This is honest reporting and also a record that the invariant was not established. |

## 3. Does an explicit state machine help? A natural experiment

The eight subsystems differ in how explicit their state is, and the fix record follows that difference.

| State representation | Where | Fix record |
|---|---|---|
| Enum, transition table, one enforcement point, exhaustive test | `ServiceUnitState` (f) | No rule change since #19683 (2023-03). 0 of 19 fixes inside the table; 17.5 in the unmodelled lifecycle around it. |
| Enum with named CAS transition methods | `TopicTransactionBufferState`, `PendingAckHandleState` (g); `OpAddEntry.State` (b) | Illegal transitions fail visibly (#24945 surfaced as a failed CAS). Serious bugs fixed by adding a named state (#24945, #25073). Remaining fixes are in the queues, executors and close paths beside the enum. |
| Small enum introduced by a recent change | `readMoreEntriesState` (#26539), `ReceiverQueuePermitPhase` (#27068), processor recovery state (#26335) | No follow-up fix found on these in the window. |
| Enum with unconstrained writes | `HandlerState` (24 `setState` sites), `ManagedLedgerImpl.state` (19 write sites), `ManagedCursorImpl.state` | Densest fix histories in the audit; fixes contradict each other about which states are terminal. |
| Flags and futures only | Dispatchers, `PersistentTopic`, topic-policies service, V5 controller | Longest chains; legal combinations cannot be derived from code or documents. |

The V5 code adds a second lesson. It had a protocol document from day one and per-field guard comments, and it still needed 50 state fixes in seven months. The document specified the protocol steps and not the environment: controller crash between steps, a leader that loses its lock, deletion racing every writer, a listener registered after the first push. An explicit state type protects local transitions; the environment needs a model or a generator that produces those events.

## 4. Verifiability roll-up

| | Model or test target | Merged bugs it reproduces | (i) enum + transition function | (ii) executable model | (iii) stateful property testing | (iv) deterministic concurrency testing |
|---|---|---|---|---|---|---|
| a | Read lifecycle vs one cursor waiting-read slot; permit conservation | #26174, #27093, #27007, #27197, #27059; #26289, #26797, #26809 | High (read lifecycle), medium (permits) | High | High for sequential accounting | Medium; high for leaf classes |
| b | Add × rollover × terminate; backlog counter vs precise recomputation | #26678, #26680, #27018, #16647, #25240; nine backlog fixes | High (ledger), medium (cursor) | High | High | Medium |
| c | `BrokerService.topics` cache-entry protocol; delete with partial failure | #22860, #23884, #26145, #27136, #20540, #27291; #19129, #25073, #26432, #27137 | High | High | Medium-high | Medium-low |
| d | Consumer flow control, seek and epoch across app thread, IO thread, executor, broker | #27587, #27301, #20032, #27062, #27087, #27200, #26726, #27081 | Medium-high | High (consumer), medium (producer) | High | Medium |
| e | Per-namespace generation record | #26132, #26513, #27664, #26025, #27369 | High | High | Medium-high | Medium |
| f | PIP-192 protocol plus crash, restart, session loss, `force`, disable | #24478, #25379, #27317, #26520, #27393 | Done for the bundle; high for the lifecycle | High | Medium-high | Medium-low |
| g | Transaction-buffer recovery and first snapshot; credit protocol | #24945, #25073, #27082, #26335, #26234; #23551, #27355 | Present; high value in extending | High | High (buffer), medium (store) | Medium-high |
| k | Split/merge, controller failover, GC, delete; one-key producer across a split | #26842, #26850, #26878, #27286, #27687, #27688, chain K3; #26820 | High (controller, sessions), medium (producer) | High | High | Medium |

Common observations:

- The repository has no property-based, model-based or systematic concurrency testing dependency (no jqwik, jcstress, Lincheck or Fray in `gradle/` or `build-logic/`) and no TLA+, Quint or P specification. #27068 reports an out-of-tree jcstress reproducer that was not committed.
- Tests are scenario replays named after the bug. Since mid-2026 they are deterministic (gated futures, manual executors) and are shown to fail on unpatched code, which is good practice, but each covers one interleaving. Cost per fix is high: the 40 topic-lifecycle fixes added about 7,500 test lines for about 1,600 main lines; #26513 added 832 lines for a 10-line change.
- Many PR bodies already contain the interleaving table a model checker would print as a counterexample (#23551, #27587, #27136, #26432). The modelling work is being done by hand, once per bug, and discarded.
- The main obstacle to deterministic testing of the real code is that executors and timers are fetched from `PulsarService` or a factory at call time instead of being injected.

# Overall verdict on the claim

**"Several parts of the code base have become overly complex." — Supported.**
For: in every subsystem the lifecycle is a product of independently written flags, futures and counters. Nominal state spaces are 1,620 (load-manager lifecycle), about 3,000 (topic policies, per namespace), about 7,000 (consumer), about 70,000 (Shared dispatcher), about 100,000 (topic plus cache entry) and about 2.6 million (managed ledger), each for 5 to 15 intended states. Four files in scope exceed 5,000 lines (`ManagedLedgerImpl` 7,333, `PersistentTopic` 5,892, `BrokerService` 5,461, `ManagedCursorImpl` 5,347). "Have become" is also supported: fix commits account for 55–86% of net growth in the legacy files, and `SystemTopicBasedTopicPoliciesService` went from 729 to 1,731 lines in 24 months.
Against: the system is an asynchronous replicated log with flow control, so some of this is essential. The total footprint of the dispatcher file set is flat because the classic implementations were deleted (#26687). Fix commits added only 8% to the extensible load manager in 24 months.

**"Because of the complex threading and concurrency model, a lot of corner cases in state handling have never been properly addressed." — Supported, with a correction to the cause.**
For: 69% of fixes are concurrency or lifecycle faults. Corner cases were known and left open: #16647 (acknowledged entries lost) was open 1,559 days, #19352 1,363, #20488 1,233, #20814 1,196, and six client PRs opened between Dec 2021 and Jan 2025 merged only in Oct 2026. #27007 fixes a duplicate-delivery race reported in 2022. The dispatcher has carried a periodic "unblock if stuck" watchdog since 2021.
Against: the more accurate statement is that there is no threading model. `ARCHITECTURE.md:63-84` says so directly, and the per-file evidence agrees: `isFenced` has three guards, the consumer's `incomingQueueLock` is a no-op for Shared subscriptions, and lock order is written down only where a deadlock fix wrote it. Also, 31% of the fixes are sequential logic errors or cross-component contract gaps that no threading model would prevent. And "never" stopped being true in Sep 2026: 223 fixes in three months, the majority found by audit.

**"In many places it hasn't been made clear what the design principles are and which problem the code is supposed to solve." — Supported for invariants and threading rules; partly for purpose.**
For: no document states the dispatcher read protocol, the managed-ledger or cursor states, the topic lifecycle, or which client thread owns which field. In most of the subsystems the legal flag combinations could not be determined from code or documents (sections 3 of a, b, c, d, and the lifecycle parts of f and k). Fix PRs cite earlier PRs. Invariants are written into the code by the fixes themselves: every "Guarded by" comment found in the dispatchers, managed ledger and client dates from 2026. Where a rule was stated in prose it was still violated for years because nothing checks it (PIP-84's epoch rule: #25007, #20032, #27301).
Against: Key_Shared ordering has a stated invariant (`pip/pip-379.md:69-73`); bundle ownership has PIP-192 and a transition table; scalable topics have PIP-468 and a normative spec that fixes cite by section. Feature-level purpose is generally documented in PIPs. What is missing is one level down: states, transitions, ownership and failure behaviour.

**"Bug fixing has become a patching activity where each bug gets its own workaround." — Partly supported.**
For: 276 of 403 fixes (68%) add a guard, flag, hop, timer, lock or special case at the symptom site, and 14 are reverts or redos. Before Sep 2026 the split was 72% local to 22% principled. The repair patterns in section 2 are the claim in concrete form. Topic delete is the cleanest example: #19129 un-fences on failure, #26432 finds that un-fencing re-triggers the delete and adds a second guard and a timer, #27137 finds un-fencing is wrong after the ledger is gone and adds a third flag.
Against: 111 fixes (28%) restore an invariant or remove a mechanism, and the share rose to 32% in Sep–Nov 2026 (68% in the topic lifecycle, 30% in the managed ledger, up from 8%). Recent fixes converge on a small set of sound ideas: generation by identity, single compute step, register before publish, callbacks outside locks. "Each bug gets its own workaround" is too strong, and "has become" is not supported as a trend: the client's fix rate was steady for six years before 2026.

**"The individual issues do get addressed, but every patch adds to the complexity." — First half supported; second half partly.**
For: fixes added about 130 state-carrying fields, 12 locks and 20 generation checks and deleted about 40 mechanisms. In `PersistentTopic`, 16 lifecycle fields were added and none removed. Principled fixes add complexity too: they introduce the right concept beside the existing mechanism (client P fixes net +798 lines; three generations now guard one Failover read callback). One cleanup that removed a catch-all (#25592) needed four follow-ups because it turned an invariant into "every caller must call the hook".
Against: "every" is wrong. #24741, #26081, #24089, #26132 and #26775 are net deletions, and the two newest topic-policy fixes replace five cleanup paths with one. On the first half, most issues do get addressed, but not all promptly, and some fixes say what they leave open.

**"This isn't sustainable." — Partly supported.**
For: the interval between a fix and the fix of that fix is now days in several chains; five fixes landed in 24 days on the same 150 dispatcher lines and seven in 12 days on 25 client lines. Each fix needs a hand-built interleaving test several times its own size. Most telling, code first committed in April 2026 with a written protocol showed the same pattern within a week and has tripled through fixes, so the cause is in how state is represented and verified, not only in legacy debt.
Against: the same three months show the project can find and fix this class of bug at scale, and the direction of the fixes is toward explicit identity and state. The two places with an enforced state machine have been stable for years. The fair reading is that continuing fix-by-fix without consolidating flags into state types and without a way to check interleavings mechanically is not sustainable, and that the consolidation is tractable: the fixes have already written most of the invariants down, one comment at a time.

# Appendix: files

- Per-subsystem working files (identical to the sections above): `findings/chains/{a-dispatchers,b-managed-ledger,c-topic-lifecycle,d-client,e-topic-policies,f-extensible-lb,g-transactions,k-v5-scalable}.md`
- Scripts: `scripts/chains/fixlist.py` (fix commits per file set), `prbody.py` (PR bodies), `aggregate.py` (tallies from the section tables), `SPEC.md` (section specification and class/root-cause definitions), plus per-slice classification data (`b_classify.tsv`, `client_classify.py`, `c_lifecycle_stats.py`, `g_table.py`, `k_table.py`).
- All paths are under the session scratchpad `<scratch>/`.
