# 06 — Would formal verification tooling (Quint in particular) help Apache Pulsar?

Slice of the "Pulsar code quality in the AI era" report. Repo state: apache/pulsar master at `c790fbed64ce`.
Written 2026-11-30. Prototype files: `../prototypes/quint/` (see its `README.md`).

## Short answer

**Yes, for a narrow slice, and only with guard rails. No, as a general code-quality tool.**

- A small executable spec is a good fit for the bugs where the lifecycle is an ordering between a few named
  actors (executor queue, BookKeeper callback, metadata callback, producer). The prototype below reproduces
  **three bugs from a two-PR fix chain** in the managed ledger (#26678, and both halves of #27018) with one
  156-line spec, and the simulator finds each in 6 to 10 steps.
- It is a poor fit for bugs that live on an **exception edge** or in resource accounting. The second prototype
  (#27059) shows a model that passes while the bug is present, until "this statement may throw" is added as an
  action. Nothing in the tool tells you that action is missing.
- The spec checks a **design**, never the Java code. Whether an action is atomic is the modeller's claim. One
  of three Pulsar issues filed this month from a TLA+ model was conceded by its reporter as a modelling
  artefact ([#27699](https://github.com/apache/pulsar/issues/27699)).
- Quint is a reasonable choice of language (Apache-2.0, typed, readable by Java engineers, one CLI). The
  tool choice matters less than the operating model. Every in-repo spec I found that lacks a mechanical link
  to the code has drifted or frozen.

One thing went against the ground rules and you should know it first: my first `quint run` **downloaded the
Quint Rust evaluator into `~/.quint/rust-evaluator-v0.8.0`**. Quint 0.34 does that by default without asking.
All results below were then produced with `--backend typescript`, which needs no download. To remove the
download: `rm -r ~/.quint`. `quint verify` was not run, because it would download Apalache or TLC.

---

## Part B — Prototype (the evidence)

### B1. Managed ledger: terminate vs. adds in flight (#26678, #27018)

**The bug, from the PR.** `ManagedLedgerImpl.asyncTerminate` sets `Terminated` at once and then closes the
ledger. An add arriving in between was failed immediately, while earlier adds were still in flight and could
still succeed. `PersistentTopic.addFailed` then told the producer the topic was terminated ahead of the earlier
receipts, the client dropped those receipts, and messages that were persisted were reported as failed. The V5
producer re-sent them to the successor segments: duplicates (PR #27018 body; in the CI run the consumer got
6561 messages where 5860 were sent). #26678, a month earlier, fixed the opposite hole in the same code: in-flight adds that
BookKeeper errored out on the close were never answered at all.

**The spec** is `../prototypes/quint/MlTerminate.qnt`. Its shape:

- State: `mlState`, `pendingAddEntries`, `opState` per add, the ML `executor` queue, the terminate phase,
  what BookKeeper has in flight and has stored, the list of add callbacks, and the producer's view.
- Six actions: `asyncAddEntry`, `asyncTerminate`, `executorRunsTask`, `bkConfirmsAdd`, `bkClosesLedger`,
  `metadataStored`. The executor runs four kinds of task: `InternalAdd`, `RunAdd`, `HandleAddFailure`,
  `TerminateComplete`.
- Three boolean switches, one per code change, so the same file is the pre-fix and the post-fix model.

Every name maps to a field or method; the full table with file:line is in the prototype `README.md`. The
core of the spec, as written:

```quint
  // One task run by the ML executor thread. Each branch is one Java method that runs without yielding the thread.
  pure def runTask(st: State, t: Task): State = match t {
    | InternalAdd(op) =>                         // ManagedLedgerImpl.internalAsyncAddEntry (synchronized)
        if (st.mlState == Terminated) {
          if (QUEUE_REJECTED_ADDS and st.pendingAddEntries.length() > 0)
            { ...st, pendingAddEntries: st.pendingAddEntries.append(op) }   // fail it later, in order
          else deliver(st, op, false)                                       // addOperation.failed(Terminated)
        } else { ...st, pendingAddEntries: st.pendingAddEntries.append(op), // LedgerOpened: addOperation.initiate()
                 opState: st.opState.put(op, INITIATED), bkInFlight: st.bkInFlight.append(op) }
    | RunAdd(op) =>                              // OpAddEntry.run, after BookKeeper confirmed the add
        if (st.pendingAddEntries.length() == 0) st
        else if (st.pendingAddEntries.head() != op)                          // "Unexpected add entry op"
          deliver({ ...st, pendingAddEntries: st.pendingAddEntries.tail() }, st.pendingAddEntries.head(), false)
        else {
          val st1 = deliver({ ...st, pendingAddEntries: st.pendingAddEntries.tail() }, op, true)
          if (QUEUE_REJECTED_ADDS and st1.mlState == Terminated) failAddsQueuedAfterTermination(st1) else st1
        }
    | HandleAddFailure(op) =>                    // OpAddEntry.handleAddFailure -> ManagedLedgerImpl.ledgerClosed
        if (FAIL_INFLIGHT_ON_TERMINATE and st.mlState == Terminated) clearPendingAddEntries(st) else st
    | TerminateComplete =>                       // PersistentTopic.terminate: producers.forEach(Producer::disconnect)
        { ...st, producerCut: true }
  }
```

**The invariants**, in English and in Quint:

| | Plain English | Quint |
|---|---|---|
| I1 | A message that the ledger stored is never reported to the application as failed. | `val noStoredAddReportedFailed = appFailed.intersect(s.bkStored) == Set()` |
| I2 | Add callbacks fire in the order the adds were issued. | `val callbacksInOrder = s.callbacks.indices().forall(i => s.callbacks.indices().forall(j => i < j implies s.callbacks[i].op < s.callbacks[j].op))` |
| I3 | When nothing is left to run, every add got its callback. | `val everyAddAnswered = quiescent implies s.callbacks.length() == s.issued` |

`appFailed` is "once the producer is cut, everything it sent and has no receipt for":
`val appFailed = if (s.producerCut) 1.to(s.issued).exclude(s.appAcked) else Set()`.

**Results.** 20,000 samples of up to 20 steps per cell, 3 adds, `--backend typescript`:

| Model | Code state | I1 stored never failed | I2 callbacks in order | I3 every add answered |
|---|---|---|---|---|
| `pre26678` | before #26678 | violated | violated | **violated** |
| `pre27018` | after #26678, before #27018 | **violated** | violated | holds |
| `halfFixA` | #27018 part 1 only (queue the rejected add) | **violated** | holds | holds |
| `halfFixB` | #27018 part 2 only (terminate callback on the ML executor) | **violated** | violated | holds |
| `fixed` | current master | holds | holds | holds |

The `halfFix` rows match the PR's own statement that its new test fails when either part of the managed
ledger change is removed. The `halfFixA` row also shows why I2 alone is not enough: the ML-level
ordering invariant holds there, and only the end-to-end invariant I1 sees the terminate callback overtaking a
queued completion.

**The counterexample for #27018.** Command, seed and the whole trace (one line per step, only what changed):

```
$ quint run MlTerminate.qnt --main pre27018 --backend typescript --invariant noStoredAddReportedFailed \
    --max-samples 30000 --max-steps 6 --seed 0xbb9 --mbt --out-itf output/pre27018-noStoredAddReportedFailed.itf.json
[violation] Found an issue (10ms at 100 traces/second).
  ❌ noStoredAddReportedFailed
$ python3 -I itf_trace.py output/pre27018-noStoredAddReportedFailed.itf.json
 0 init: (initial state)
 1 asyncAddEntry: executor=[InternalAdd(1)]; issued=1; opState={1: OPEN}
 2 executorRunsTask: bkInFlight=[1]; executor=[]; opState={1: INITIATED}; pendingAddEntries=[1]
 3 asyncAddEntry: executor=[InternalAdd(2)]; issued=2; opState={1: INITIATED, 2: OPEN}
 4 bkConfirmsAdd: bkInFlight=[]; bkStored={1}; executor=[InternalAdd(2), RunAdd(1)]; opState={1: COMPLETED, 2: OPEN}
 5 asyncTerminate: mlState=Terminated; termPhase=AwaitLedgerClose
 6 executorRunsTask: callbacks=[{ok: false, op: 2}]; executor=[RunAdd(1)]; producerCut=true
```

Add 1 is stored (step 4). Add 2 is rejected at step 6 and cuts the producer while add 1's completion is still
queued behind it, so add 1's receipt will be dropped. No shorter violation exists in 30,000 samples of 5 steps.

This is a slightly different interleaving from the one the PR describes (there, add 1 is still in flight to
BookKeeper when add 2 is rejected). The simulator finds that one too, and it is also in the spec as a scripted
test, which is the Quint twin of the JUnit-style test the PR added
(`ManagedLedgerTerminationTest.terminateFailsLaterAddsAfterTheInFlightOnes`,
`managed-ledger/src/test/java/org/apache/bookkeeper/mledger/impl/ManagedLedgerTerminationTest.java:541`):

```quint
  run rejectWaitsForInFlightAddTest = init.then(asyncAddEntry).then(executorRunsTask).then(asyncTerminate)
    .then(asyncAddEntry).then(executorRunsTask).then(bkConfirmsAdd).then(executorRunsTask)
    .expect(s.callbacks == [{ op: 1, ok: true }, { op: 2, ok: false }] and noStoredAddReportedFailed)
```

`quint test MlTerminate.qnt --main pre27018` fails it; `--main fixed` passes it.

**The other counterexamples** (all in `run-all.output.txt`):

- `pre26678`, I3, seed `0x8cb`, 10 steps: add 1 in flight, terminate, BookKeeper closes the ledger,
  `HandleAddFailure(1)` runs and does nothing. Add 1 is never answered. That is #26678.
- `halfFixA`, I1, seed `0x21c1`, 6 steps: add 1 in flight, terminate, BookKeeper confirms add 1 (`RunAdd(1)`
  queued), ledger closed, `metadataStored` disconnects the producer directly, ahead of `RunAdd(1)`.
- `halfFixB`, I1, seed `0xbb9`: same trace as `pre27018`.

**The fixed model.**

```
$ quint run MlTerminate.qnt --main fixed --backend typescript --invariant safety \
    --max-samples 200000 --max-steps 25 --seed 42
[ok] No violation found (56536ms at 3538 traces/second).
```

N = 200,000 random runs, M = 25 steps each, 3 adds, one terminate. A full run of this model needs at most 16
steps, so every sampled run reaches quiescence.

What that shows: no violation among 200,000 random interleavings of a model with 3 adds.
What it does not show:

- It is **not exhaustive**. Random simulation can miss a rare interleaving. This model is finite and small, so
  an exhaustive check is feasible in principle with `quint verify --backend tlc`, or bounded with Apalache.
  I ran neither, because both need a download.
- It says nothing beyond 3 adds, one ledger, no rollover, no fencing, no close, no managed-ledger timeout.
- It says nothing about the Java code. It says the design, as I transcribed it, has the property.

**Non-vacuity.** Two "witness" invariants are written to be violated, to prove the fixed model can reach the
interesting states. Both are violated as expected: `witnessQueuedBehindInFlight` (an add is queued behind an
in-flight one after terminate, 7 steps) and `witnessStoredAfterTerminate` (a full run where one add succeeds
and others fail around a terminate, 13 steps).

### B2. Dispatcher pending-read flag (#27059): a limit case

**The bug, from the PR.** A Shared subscription stalls forever when a `Throwable` escapes `readMoreEntries()`
after `havePendingRead = true` and before the read reaches the cursor. Nothing ever clears the flag. Observed
in production on 3.0.14: 10 of 132 dispatchers stuck.

**The spec** is `../prototypes/quint/DispatcherPendingRead.qnt`, 85 lines, five variables. The invariant:

| | Plain English | Quint |
|---|---|---|
| I1 | If the flag says a read is pending, somebody still owes the dispatcher a callback. | `val noOrphanFlag = havePendingRead implies (cursorReads + queuedCallbacks > 0)` |
| I2 | The dispatcher never has two normal reads outstanding. | `val atMostOneRead = cursorReads + queuedCallbacks <= 1` |

**Results.**

| Model | Throwables injected | I1 | I2 |
|---|---|---|---|
| `happyPathOnly` (pre-fix code) | none | **holds** (50,000 x 20) | holds |
| `pre27059` | at most 1 | violated in 3 steps | holds |
| `post27059` | at most 3 | holds (100,000 x 30) | holds (100,000 x 30) |
| `post27059FaultAfterHandoff` | 1, after the cursor took the read | holds | violated in 3 steps |

```
$ quint run DispatcherPendingRead.qnt --main pre27059 --backend typescript --invariant noOrphanFlag \
    --max-samples 30000 --max-steps 20 --seed 7
 1 readMoreEntries {'parks': 'false'}: havePendingRead=true; cursorReads=1
 2 cursorFinishesRead: cursorReads=0; queuedCallbacks=1
 3 readEntriesFailedThrows: queuedCallbacks=0; faults=1
```

**What this prototype is for.** The first row is the finding. The pre-fix code, modelled without exception
edges, satisfies the invariant in 50,000 runs. The invariant is the obvious one to write. The bug is found
only because I added the actions `readMoreEntriesThrowsBeforeHandoff` and `readEntriesFailedThrows`, and I
added them because the PR told me where the throw happens. A modeller working before the bug was known would
have needed a house rule such as "every step between setting a flag and handing ownership over gets a 'throws'
twin". A code-review rule or a lint check enforces the same thing more cheaply than a spec.

The last row is **not a bug report**. It says: if a Throwable can escape after the cursor has started a real
read, the fixed code clears the flag while the cursor still owns the read, and a second read can start. The
fix's own Javadoc calls its recovery best-effort for that case
(`PersistentDispatcherMultipleConsumers.java:517-519`), and the managed ledger's read path documents that it
never fails synchronously (`ManagedLedgerImpl.java:2971-2975`). I did not check whether such a throw is
reachable. The spec made the question cheap to ask; answering it needs the Java code.

### B3. Honest accounting

**Time.** About 15 minutes of agent wall-clock for both specs, from opening the fix commit to a clean
`run-all.sh`, including reading about 700 lines of Java and two PR descriptions. The first spec typechecked on
the first attempt. Another 10 minutes went to the scripts and the mapping table. This is the cost for an agent
that was **handed PR descriptions explaining the race**. Understanding the race was the expensive part, and
the PR authors had already paid for it.

**Where I got stuck.**

1. `quint run` downloaded the Rust evaluator (see the top of this file).
2. Quint cannot read a primed variable inside an expression (`if (x' > x)`), so a bookkeeping counter for a
   witness had to be dropped.
3. `quint run --help` is cut off when its output is piped.
4. My own harness bug: I grepped for "violation" to find the shortest counterexample, and Quint's success line
   is "No violation found". Every model "failed in 3 steps". I caught it only because the result was
   implausible. A CI wrapper must key on the exit code.
5. The seed Quint prints is not always the seed passed in. The commands in the README were re-run and give
   identical output.

**Atomicity: the modelling choice that decides everything.** The rule I used: *one action = one Java runnable
on one thread, or one synchronized block, with no hand-off inside it.* Every `executor.execute(...)`, every
BookKeeper callback and every metadata-store callback starts a new action. Concretely:

- `internalAsyncAddEntry` is `synchronized` and runs on the ML executor, so it is one task.
- `OpAddEntry.addComplete` (BookKeeper thread) and `OpAddEntry.run` (ML executor) are two steps, with the
  queue between them.
- The metadata callback in `storeTerminatedPosition` is a separate actor, because the PR says that thread has
  no ordering with the add completions.

Choices here that could hide real bugs or invent false ones:

- **BookKeeper callback threading.** The code comment at `ManagedLedgerImpl.java:494-497` says ledger
  callbacks are pinned to the ML executor thread and usually run inline. I model a confirmed add as a task
  appended to the executor queue, and the ledger-close callback as an independent step. If the close callback
  is also ordered on that thread in production, the `halfFixA` counterexample may be reachable only with the
  mock BookKeeper used in tests. I did not read BookKeeper's source to settle this.
- **`synchronized` is modelled as atomic.** Lock ordering and deadlock are invisible.
- **The client is three lines.** "A failure cuts the producer, later receipts are dropped" is taken from the
  PR text, not from a model of `ProducerImpl`.
- **Left out entirely:** ledger rollover (`ClosingLedger`, `CreatingLedger`), fencing, close, add timeouts,
  the retry of a failed terminate, exceptions. The later fixes in the same chain (#26680, #27282, #27382,
  #27763) are in that left-out part.

**Could the spec have been written before the bug was known?**

- I3 (every add is answered): yes, plainly. It is the first liveness-style property anyone would write, and it
  would have caught #26678 as soon as the model contained "BookKeeper closes the ledger with adds in flight".
- I2 (callbacks in order): yes. The code already half-asserts it at run time
  (`OpAddEntry.run`, `if (this != firstInQueue)`, `OpAddEntry.java:263`), but only for successes.
- I1 (stored never reported failed): less obvious. A failed send in Pulsar is generally ambiguous, so nobody
  had promised this. It became a requirement when scalable topics started sealing segments by terminating them
  under load.
- The granularity is the real question. An author who modelled "add" as one atomic step would have had a
  passing spec. I chose the executor queue as the central variable because the PR told me the bug was an
  ordering on it.

So: the invariants were statable in advance; the level of detail needed to violate them was not obvious in
advance.

### B4. Detecting drift: replaying spec traces against the Java class (sketch, not built)

`quint run --mbt --out-itf` writes each state plus the action that produced it. A real excerpt
(`output/pre27018-noStoredAddReportedFailed.itf.json`, state 6, shortened):

```json
{"#meta": {"index": 6}, "mbt::actionTaken": "executorRunsTask", "mbt::nondetPicks": {},
 "pre27018::MlTerminate::s": {
   "bkStored": {"#set": [{"#bigint": "1"}]},
   "callbacks": [{"ok": false, "op": {"#bigint": "2"}}],
   "executor": [{"tag": "RunAdd", "value": {"#bigint": "1"}}],
   "mlState": {"tag": "Terminated", "value": {"#tup": []}},
   "opState": {"#map": [[{"#bigint": "1"}, {"tag": "COMPLETED", "value": {"#tup": []}}],
                        [{"#bigint": "2"}, {"tag": "OPEN", "value": {"#tup": []}}]]},
   "pendingAddEntries": [{"#bigint": "1"}], "producerCut": true, ...}}
```

`quint run MlTerminate.qnt --main fixed --n-traces 100 --mbt --out-itf "output/fixed-sample-{seq}.itf.json"`
produces passing traces in the same format (tried with 3).

A TestNG replayer would be:

1. A generic ITF reader, about 150 lines with Jackson: decode `#bigint`, `#set`, `#map`, `#tup` and variants.
   There is no official JVM library; the community ports have no users (Part A).
2. A per-spec driver that maps each `mbt::actionTaken` to a call:
   - `asyncAddEntry` → `ledger.asyncAddEntry(...)`
   - `asyncTerminate` → `ledger.asyncTerminate(...)`
   - `bkConfirmsAdd` → complete the next gate from `PulsarMockBookKeeper.addEntryResponseGate()`
     (`testmocks/src/main/java/org/apache/bookkeeper/client/PulsarMockBookKeeper.java:502`, added by #27018)
   - `executorRunsTask` → run one task on a manually stepped executor
   - `bkClosesLedger`, `metadataStored` → gates on the mock ledger close and the mock metadata store
3. After each step, compare what is observable: `ledger.getPendingAddEntriesCount()`, the ML state, and the
   list of callbacks received so far. Fail on the first difference.
4. Check in a few hundred generated traces, or generate them in CI from a fixed seed.

The hard part is step 2. The test must own the ML executor, the BookKeeper responses and the metadata
callbacks, one step at a time. Today only the add-response gate exists. A manually stepped executor exists as
a private test class (`BatchingExecutorWrapperTest.ManualExecutor`,
`managed-ledger/src/test/java/org/apache/bookkeeper/mledger/impl/BatchingExecutorWrapperTest.java:56`), not as
a seam of `ManagedLedgerImpl`. MongoDB gave up on exactly this kind of work after 10 weeks, and CCF spent
about two engineer-months on it (Part A.3). My estimate is days per spec, not hours, and I did not test that
estimate.

---

## Part A — Research

Collected by two research sub-agents from the cited pages on 2026-11-30. I re-checked these through the GitHub
API myself: Quint's repo location, licence and star count; Apalache's licence; CCF PR #8663; Pulsar issues
#27690, #27691 and #27699. Items marked *unverified* could not be confirmed.

### A1. Quint today

**Ownership changed in 2026.** Quint spun out of Informal Systems into its own company, announced 2026-04-16,
with Gabriela Moreira as CEO ([post](https://quint.sh/posts/new_era)). The repo is now
[quint-co/quint](https://github.com/quint-co/quint); the npm package is still `@informalsystems/quint`. A
hosted product, Quint Studio, is in open beta with no stated licence or price
([post](https://quint.sh/posts/open-beta)). Apalache moved to the TLA+ Foundation under the Linux Foundation;
Informal's funding of it is listed as 2020–2024 ([README](https://github.com/apalache-mc/apalache#readme)).

**Language.** Typed, based on TLA, with `var`, `action`, `val`, `def`, `pure def`, `temporal`, `run` tests,
`nondet x = S.oneOf()`, `any { }`, `all { }`, modules and instances
([manual](https://quint.sh/docs/lang)). v0.34.0 added `invariant` and `observation` definitions
([release](https://github.com/quint-co/quint/releases/tag/v0.34.0)).

**Tooling.**

- REPL, `quint run` (random simulator), `quint test`, `quint typecheck`, VS Code extension and a language
  server ([getting started](https://quint.sh/docs/getting-started)).
- A Rust evaluator became the default for `run` and `test` in v0.31.0
  ([CHANGELOG](https://github.com/quint-co/quint/blob/main/CHANGELOG.md)). It is downloaded on first use, as I
  found out.
- `quint verify`: Apalache by default, bounded and SMT-based, with `--inductive-invariant` since v0.26.0.
  `--backend=tlc` since v0.31.0. `quint compile --target tlaplus` since v0.19.0
  ([CHANGELOG](https://github.com/quint-co/quint/blob/main/CHANGELOG.md),
  [model checkers](https://quint.sh/docs/model-checkers)).
- v0.35.0 (2026-11-27) added a third backend, Veil, with Lean proofs
  ([release](https://github.com/quint-co/quint/releases/tag/v0.35.0)).
- Apalache is fetched into `~/.quint` on first `verify` and needs JDK 21 or newer
  ([getting started](https://quint.sh/docs/getting-started)).
- ITF traces: `--out-itf`, and `--mbt` (experimental) adds `mbt::actionTaken` and `mbt::nondetPicks`
  ([MBT docs](https://quint.sh/docs/model-based-testing),
  [ITF format](https://apalache-mc.org/docs/adr/015adr-trace.html)).

**Licences.** Quint Apache-2.0, Apalache Apache-2.0, TLC MIT, Veil Apache-2.0. All ASF Category A
([resolved.html](https://www.apache.org/legal/resolved.html)).

**Health.** 2,249 stars, 246 open issues, seven releases in the last 12 months with a gap from April to
September 2026 around the spin-out. About 125 of about 160 commits since 2026-08-30 are by one person
([commits](https://github.com/quint-co/quint/commits/main)). Apalache: v0.63.0 on 2026-11-10, two active
maintainers. Thoughtworks Radar put Quint in "Assess" in November 2026
([radar](https://www.thoughtworks.com/radar/languages-and-frameworks/quint)).

**Model-based testing.** A hand-written driver maps each recorded action to implementation calls and compares
state. The official library, [quint-connect](https://github.com/quint-co/quint-connect), is Rust only. For the
JVM there are three community ports with zero stars
([Java](https://github.com/nsyee/quint-connect-java), [Kotlin](https://github.com/mcbianconi/quint-konnect),
[Scala](https://github.com/usabarashi/quint-connect-4s)). **Pulsar would own a small ITF reader and driver in
Java/TestNG.**

**Agent support.** An [llms.txt](https://quint.sh/llms.txt); official agent skills installable as a Claude
Code plugin ([skills](https://github.com/quint-co/quint/tree/main/skills)); a Docker kit with MCP servers that
carries a disclaimer that it has not been thoroughly evaluated ([repo](https://github.com/quint-co/quint-llm-kit)).
Experience reports are from the vendor: Malachite's Fast Tendermint change took about 2 days of spec work plus
a week of code against an estimate of months, with humans doing the validation
([post](https://quint.sh/posts/llm_era)). No independent report on Java or callback-heavy code was found.

**Limitations.**

- The simulator checks invariants only, never temporal properties
  ([simulator docs](https://quint.sh/docs/simulator)).
- Apalache is bounded and has partial temporal support. Liveness goes through TLC (finite sets only) or Veil,
  which does not cover all of Quint yet ([model checkers](https://quint.sh/docs/model-checkers)).
- No recursion, no refinement proofs, no symmetry sets ([manual](https://quint.sh/docs/lang),
  [FAQ](https://quint.sh/faq)).
- Real-time: nothing found. Performance against TLC: only a vendor claim. Both *unverified*.

### A2. Alternatives for this use

Use case: Java engineers, async state machines in flags and callbacks, agents writing and maintaining specs,
ASF licensing, CI.

| Tool | Verifies | Learning curve for Java devs | CI and tooling | Trace → implementation | Licence (ASF category) | Health in 2026 |
|---|---|---|---|---|---|---|
| Quint | design | low to medium | npm CLI; JDK 21 for `verify`; agent skills | ITF + `--mbt`; Rust library only | Apache-2.0 (A) | active; spun out; one dominant committer |
| TLA+ / TLC | design | high | CLI jar, VS Code, MCP | trace validation, with a Java instrumentation library | MIT (A) | active; stable 1.7.4 from 2024, rolling 1.8.0 |
| Apalache | design, bounded or inductive | high | CLI or Docker; JDK 21 | ITF | Apache-2.0 (A) | active; two maintainers |
| P | design, plus runtime logs | medium | `p` CLI; PeasyAI MCP | PObserve checks real logs; JUnit | MIT (A) | AWS-backed; quiet since August 2026 |
| FizzBee | design | low | CLI; agent skills | MBT, Go documented, Java examples | Apache-2.0 (A) | active; one maintainer |
| Alloy 6 | design, relational | medium | GUI and CLI | none found | MIT / Apache-2.0 (A) | slow |
| Lean / Dafny / Verus | proofs | very high | CLI | not applicable | mixed | active |
| Stateright | Rust code | not applicable | cargo | not applicable | MIT (A) | stale since July 2025 |
| Jepsen | real cluster, black box | medium | heavy infrastructure | history checkers | EPL-1.0 (B) | active |
| Antithesis | real system | low | hosted, commercial | not applicable | proprietary | active; no ASF use found |
| **Fray** | **real JVM code** | low | Gradle and Maven plugins; JUnit 5; **TestNG only through a launcher** | deterministic replay | Apache-2.0 (A) | active, v0.9.3; one maintainer |
| **Lincheck** | **real JVM code** | low to medium (Kotlin API) | JUnit, Maven Central | replayable traces | MPL-2.0 (B) | active; 4.0 in November 2026 |
| jcstress | real code, memory model | medium | own harness | not applicable | GPL-2.0 + Classpath exception (B, PMC review) | no commits since June 2025 |
| Java PathFinder | real bytecode | high | custom VM, Java 11/17 | not applicable | *unverified* | low activity |
| jqwik | real code, properties | low | JUnit Platform | stateful action sequences | EPL-2.0 (B) | maintenance mode |
| Cassandra simulator | real JVM code | high | standalone repo, experimental | seeded replay | *unverified* | experimental |

Sources: [P](https://github.com/p-org/P#readme) and [PObserve](https://p-org.github.io/P/advanced/pobserve/pobserve/);
[FizzBee](https://github.com/fizzbee-io/fizzbee); [Fray](https://github.com/cmu-pasta/fray#readme) and its
[bug list](https://github.com/cmu-pasta/fray/blob/main/docs/bugs.md) (Kafka, Lucene, the JDK);
[Lincheck](https://github.com/JetBrains/lincheck#readme); [jcstress](https://github.com/openjdk/jcstress);
[jqwik](https://github.com/jqwik-team/jqwik#readme); [TLC releases](https://github.com/tlaplus/tlaplus/releases);
[trace validation](https://arxiv.org/abs/2404.16075);
[apache/cassandra-simulator](https://github.com/apache/cassandra-simulator).

Notes for Pulsar:

- Pulsar's tests run on TestNG (`build-logic/conventions/src/main/kotlin/pulsar.java-conventions.gradle.kts:287`).
  Fray has no TestNG integration, so tests would wrap their bodies in its launcher.
- None of Fray, Lincheck, jcstress or jqwik is in `gradle/libs.versions.toml` today.
- P is conceptually the closest match to callback-driven state machines, and PObserve checks logs of real runs
  without step-by-step control of the implementation. That would avoid the test seams of section B4.
- LLM results on TLA+ are mixed. Models get the syntax right; on real systems, conformance is about 46% and
  invariants about 41% ([SysMoBench](https://arxiv.org/abs/2509.23130)). They do better on locks and mutexes
  than on distributed protocols.

### A3. Prior art

**In Pulsar's own neighbourhood.**

- **Pulsar.** No `.tla` or `.qnt` file in the repo (checked with `fd`). One community repo with a single
  compaction spec ([thetumbled/pulsar-tlaplus](https://github.com/thetumbled/pulsar-tlaplus), last pushed
  2025-05). **This month**, an outside contributor filed three issues that say they were found by modelling the code in
  TLA+ and checking it with TLC: [#27690](https://github.com/apache/pulsar/issues/27690) and
  [#27691](https://github.com/apache/pulsar/issues/27691) (`PulsarService` getters racing `closeAsync()`) and
  [#27699](https://github.com/apache/pulsar/issues/27699). On #27699 a second contributor could not build a
  reproducer, and the reporter agreed: the model had mapped the counter by hand as always incrementing, so it
  never saw the three guards that make the interleaving unreachable. That issue is still open.
- **BookKeeper.** TLA+ spec of the replication protocol in an external repo
  ([Vanlightly/bookkeeper-tlaplus](https://github.com/Vanlightly/bookkeeper-tlaplus)). It found a data-loss
  bug in fencing ([#2614](https://github.com/apache/bookkeeper/issues/2614)). BP-46 was modelled before it was
  built. Last pushed 2024-03; nothing ties it to the code.
- **Oxia.** `tlaplus/OxiaReplication.tla` is in the main repo and maintained by hand. A drift between spec and
  coordinator was fixed by hand in October 2026 ([#1834](https://github.com/oxia-db/oxia/pull/1834)). CI runs
  Maelstrom, not TLC.
- **ZooKeeper.** Specs in the Apache repo
  ([zookeeper-specifications](https://github.com/apache/zookeeper/tree/master/zookeeper-specifications)),
  written for 3.7 and untouched since except a typo fix, while the code is at 3.9. The Remix paper
  (EuroSys 2025) wrote finer-grained specs that model the follower's threads, replayed model traces in the
  Java code through AspectJ, and found six bugs in 3.9.1 in about 40 person-hours
  ([paper](https://arxiv.org/abs/2409.14301)). It is not in ZooKeeper's CI.
- **Kafka.** No `.tla` in the repo. External specs for replication, KRaft and the group protocol
  ([Vanlightly/kafka-tlaplus](https://github.com/Vanlightly/kafka-tlaplus)). In the repo, the substitute is a
  seeded simulation test in Java
  ([RaftEventSimulationTest](https://github.com/apache/kafka/blob/trunk/raft/src/test/java/org/apache/kafka/raft/RaftEventSimulationTest.java)).
- **Cassandra.** No TLA+. A deterministic simulator in the JVM that orders all thread and message events
  ([CASSANDRA-17008](https://issues.apache.org/jira/browse/CASSANDRA-17008)), and Harry, a model-based fuzzer.

**Elsewhere.**

- **etcd/raft.** Spec and trace validation in the repo ([tla/](https://github.com/etcd-io/raft/blob/main/tla/README.md)).
  The PR to run it as a test has been open since 2024 ([#204](https://github.com/etcd-io/raft/pull/204)).
- **MongoDB.** Trace-checking the multithreaded server was abandoned after 10 weeks. Generating tests from the
  model worked: 4,913 tests, one real bug ([paper](https://arxiv.org/abs/2006.00915),
  [blog](https://www.mongodb.com/company/blog/engineering/conformance-checking-at-mongodb-testing-our-code-matches-our-tla-specs)).
- **CCF (Microsoft).** TLA+ with trace validation in CI found six bugs; aligning the grain of atomicity took
  about two engineer-months ([paper](https://arxiv.org/abs/2406.17455)). On 2026-11-05 the project **removed
  its TLA+ specs and tooling** in favour of Lean models ([#8663](https://github.com/microsoft/CCF/pull/8663)).
- **AWS.** TLA+ on about ten large systems
  ([summary](https://blog.acolyer.org/2014/11/24/use-of-formal-methods-at-amazon-web-services/)). S3
  ShardStore kept executable reference models in the implementation language, checked with property-based
  tests, so that engineers without formal-methods training could maintain them
  ([paper](https://www.cs.utexas.edu/~bornholt/papers/shardstore-sosp21.pdf)).
- **Informal Systems / Quint.** Tendermint, CometBFT, Malachite, ChonkyBFT and others
  ([use cases](https://quint.sh/docs/use-cases)). Almost no bug counts are published.
- **LLMs writing specs.** Specular (formerly Specula) derives TLA+ from code and claims 249 bugs in 48
  projects, self-reported ([paper](https://arxiv.org/abs/2607.25333)). An Azure Storage engineer found a real
  race with an LLM-derived spec, with heavy steering
  ([post](https://zfhuang99.github.io/github%20copilot/formal%20verification/tla+/2025/05/24/ai-revolution-in-distributed-systems.html)).
  Hillel Wayne documents tautological invariants and specs that were never run
  ([post](https://buttondown.com/hillelwayne/archive/llms-are-bad-at-vibing-specifications)).
- **Lauren Tan's talk.** Only secondary summaries were found
  ([one](https://www.webreactiva.com/blog/all-code-is-slop-poteto)). They describe verification as an added
  layer rather than a cure-all.

**Lessons that transfer.**

1. Specs pay off most at design time. BookKeeper's fencing bug, KIP-966 and BP-46 were all checked before or
   while the design was being written.
2. A spec with no mechanical link to the code rots, in the repo or out of it. ZooKeeper's is frozen two minor
   versions back. Oxia's drifted and was fixed by hand.
3. Trace validation works and is expensive. CCF: two engineer-months. MongoDB: abandoned. etcd: not in CI
   after two years.
4. Tests generated from the model are the cheaper link (MongoDB, Malachite).
5. Deep model checking does not fit PR CI. CCF gated PRs on shallow simulation and ran deep checks on a
   schedule.
6. The JVM projects closest to Pulsar chose executable models and simulation in Java over TLA+ (Cassandra,
   Kafka's Raft test, ShardStore's approach). Maintainers can update what is written in their own language.
7. Thread-level modelling is the exception. Almost all prior art models messages between nodes. Remix is the
   main example of modelling threads inside one Java process, and it needed finer-grained specs to find five
   of its six bugs.
8. Small intra-process models are cheap and produce false positives. Pulsar's own #27699 is the example.
9. LLMs handle syntax and glue code. Properties and fidelity to the implementation still need a human owner.

### A4. Drift and "who maintains it" in a volunteer project

What the evidence supports, from cheapest to most expensive:

1. **Throwaway specs in review.** An agent models a concurrency fix, shows the pre-fix counterexample and the
   post-fix pass, and the spec goes in the PR description. No maintenance, no drift, because nothing is kept.
2. **Specs next to the code, with a cheap CI tripwire.** A path-filtered job runs `quint typecheck`,
   `quint test` and `quint run` with fixed seeds when the spec'd Java files change. Everything in `run-all.sh` takes about four
   minutes on the slow evaluator, and most of that is the two large sample runs. It catches a broken spec. It does **not** catch a spec
   that the code has silently left behind.
3. **A staleness check on the mapping table.** A script verifies that every `Class.method` named in the spec's
   mapping table still exists. Crude, cheap, and it forces a human or agent to look when a method is renamed
   or removed.
4. **Nightly deeper checks** with TLC or Apalache, never on the PR path.
5. **Model-based tests** that replay spec traces against the Java class (section B4). The only real answer to
   drift, and the only expensive item on this list.
6. **PIP template.** An optional "State machine and invariants" section in `pip/TEMPLATE.md`: states,
   transitions and invariants in plain English, a spec only if the author wants one. This is where the prior
   art says the return is highest.

---

## Part C — Recommendation

### Is Quint a good fit?

Compared with the other spec languages: yes, marginally.

- **For Quint:** Apache-2.0; typed, so an agent's mistakes fail at `typecheck`; syntax a Java engineer can
  review; simulator, tests and traces in one CLI with no JVM; an exit path to TLA+ through `quint compile`.
- **Against Quint:** it is now a start-up's product with one dominant committer; there is no JVM library for
  trace replay; without a download it only does random simulation; it downloads binaries unprompted.
- **TLA+** is the safer long-term bet (foundation-governed, exhaustive checker, a Java trace-validation
  library, precedent at ZooKeeper) and the harder one to get reviewed by Pulsar committers.
- **P** deserves a look specifically for log-based conformance. I did not prototype it.
- **FizzBee** is the easiest to read and depends on one maintainer.

Compared with code-level tools: they answer a different question, and for Pulsar's bug class the more urgent
one. A spec says the design is sound. Fray or Lincheck say the Java code survives the interleavings. Prototype
B2 and issue #27699 both show the gap between the two. If I had to choose one investment, I would choose
deterministic control of the real code (response gates like `addEntryResponseGate`, a stepped executor,
schedule exploration with Fray) over specs. Specs are the cheaper second layer for the few state machines
where the design itself is in question.

### Which state machines, in what order

Ordered by how often the area has needed follow-up fixes this year and how well the bug class matches what a
model can see.

1. **Managed ledger write path**: `state` x `pendingAddEntries` x rollover x terminate x close x fence.
   Six fixes since 2026-09-22: #26678, #26680, #27018, #27282, #27382, #27763. Scalable topics terminate
   segments routinely. Prototype B1 covers two of the six; extending it to rollover is the obvious next step.
2. **Consumer seek / redeliver / epoch**, `ConsumerImpl` and `MultiTopicsConsumerImpl`. Eight fixes in the
   seven weeks since 2026-10-15: #26726, #26909, #27067, #27300, #27587, #27592, #27697, #27704. The consumer epoch is a protocol
   concept, which models well.
3. **ServiceUnitStateChannel ownership transfer.** A multi-broker protocol with an explicit transition table
   already in code (`ServiceUnitState.java:51-77`). A spec can be checked against that table mechanically.
4. **Scalable-topic segment layout changes** (split, merge, seal, V5 producer and consumer hand-over). Still
   being designed, so this is where a spec is worth most.
5. **Topic-policies cache initialisation vs. reader close** (#26025, #26132, #27369).
6. **Dispatcher read lifecycle**: `havePendingRead`, `havePendingReplayRead`, `sendInProgress`, cursor
   `pendingReadOps` and `waitingReadOp` (#27059, issue #26454). Worth doing only with exception edges
   modelled as a rule; see B2.
7. **Pending-ack and replicated-subscription cleanup.** "Nothing is stranded" invariants like I3.
8. **`PersistentTopic` fence / close / delete / unload lifecycle.**

I would not go past the first three without evidence that they earned their keep.

### Minimal adoption path

1. **Now, no repo change.** Use agent-written throwaway specs when reviewing concurrency fixes. Cost per spec
   in this exercise: about 15 minutes with the PR description in hand.
2. **Pilot.** Put `MlTerminate.qnt`, extended to rollover, next to the managed ledger with its mapping table.
   Add one path-filtered CI job pinned to a Quint version, using the bundled evaluator so that CI downloads
   nothing at run time. Require an ASF header on `.qnt` files or exclude them from the header check
   explicitly.
3. **Decide after three months** on one question: did the spec catch or prevent anything that tests did not?
   If no, delete it. A frozen spec is worse than none.
4. **Only then** consider the trace replayer and the test seams it needs.
5. **PIP template** section, optional, independent of all the above.

Who writes them: agents draft; a committer who knows the component owns the plain-English invariants and the
atomicity table. Large additions like a `specs/` tree should go to dev@pulsar.apache.org first, per the
project's own contribution rules.

Licensing: Quint, Apalache and TLC are Category A and are build-time tools, not shipped. The specs are original
work. Lincheck and jqwik are Category B, and jcstress needs PMC review; all three would be test-only.

### Failure modes

- **Spec rot.** The default outcome in the prior art.
- **False confidence.** "200,000 samples passed" reads like proof and is not. A happy-path model passes with
  the bug present (B2).
- **False positives.** A model that is finer or looser than the code produces races that cannot happen. They
  cost reviewer time, as #27699 did.
- **Review load.** Few committers read Quint today. A spec nobody can review is decoration.
- **Bikeshedding** over tool choice and style, before any spec has caught anything.

### How agents change the cost, in both directions

Cheaper: writing a spec, keeping it in step with a PR, writing the replay glue. This exercise is one data
point: 15 minutes for two specs.

More dangerous: an agent can produce a spec that typechecks, runs, passes, and proves nothing. Guards, in
order of value:

1. **Every kept spec must reproduce at least one known historical bug through a switch**, as the three
   switches in `MlTerminate.qnt` do. A spec that cannot fail on the old code is not trusted on the new.
2. **Witnesses.** For each invariant, a reachability property that must be violated, checked in CI.
3. **Mutation.** Flip a guard in the spec; some invariant must fail. The `halfFix` rows are this.
4. **A fault checklist.** For every "set flag, then hand off" pair, a "throws in between" action.
5. **A human owns the invariants** in plain English before any Quint is written.
6. **No issue is filed from a model without a code-level reproducer.**
7. **CI keys on exit codes**, not on output text. My own harness got this wrong once (B3, item 4).

### What I did not do

- No exhaustive or bounded model checking (`quint verify`), because it needs a download.
- No Java replayer; B4 is a sketch.
- No client-side prototype; #27697 would be the natural third one.
- No check of BookKeeper's callback threading, which decides whether the `halfFixA` counterexample is
  reachable in production.
- No prototype in TLA+, P or FizzBee for comparison. The comparison in Part C rests on documentation.
