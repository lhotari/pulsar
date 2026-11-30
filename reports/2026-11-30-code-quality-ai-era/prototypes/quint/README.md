# Quint prototypes for Apache Pulsar state machines

Two small Quint specs of real, recently fixed Pulsar bugs (apache/pulsar master at `c790fbed64ce`).
The write-up is in `../../appendix/06-formal-methods.md`.

| File | What it models | PRs |
|---|---|---|
| `MlTerminate.qnt` (156 lines) | `ManagedLedgerImpl` terminate vs. adds in flight | #26678, #27018 |
| `DispatcherPendingRead.qnt` (85 lines) | `PersistentDispatcherMultipleConsumers.havePendingRead` | #27059 (issue #26454) |
| `itf_trace.py` | prints an ITF trace as one line per step | |
| `run-all.sh` | reproduces every result; its output is in `run-all.output.txt` | |
| `output/*.itf.json` | the counterexample and witness traces, ITF JSON | |

## Reproduce

Needs `quint` 0.34.0 and `python3`. Nothing else: no JVM, no Apalache, no TLC.

```sh
cd <this directory>
sh ./run-all.sh            # about 4 minutes; deterministic (fixed seeds)
```

Every command passes `--backend typescript`. Quint 0.34 defaults to a Rust evaluator that it **downloads into
`~/.quint` on first use**; the TypeScript evaluator ships inside the npm package and needs no download.

Single commands:

```sh
quint typecheck MlTerminate.qnt

# The bug of PR #27018: a stored add is reported as failed (6 steps)
quint run MlTerminate.qnt --main pre27018 --backend typescript --invariant noStoredAddReportedFailed \
  --max-samples 30000 --max-steps 6 --seed 0xbb9 --mbt --out-itf output/pre27018-noStoredAddReportedFailed.itf.json
python3 -I itf_trace.py output/pre27018-noStoredAddReportedFailed.itf.json

# The bug of PR #26678: an in-flight add is never answered (10 steps)
quint run MlTerminate.qnt --main pre26678 --backend typescript --invariant everyAddAnswered \
  --max-samples 30000 --max-steps 10 --seed 0x8cb

# Each half of #27018 alone still fails
quint run MlTerminate.qnt --main halfFixA --backend typescript --invariant noStoredAddReportedFailed \
  --max-samples 30000 --max-steps 6 --seed 0x21c1
quint run MlTerminate.qnt --main halfFixB --backend typescript --invariant noStoredAddReportedFailed \
  --max-samples 30000 --max-steps 6 --seed 0xbb9

# The fixed model: 200,000 random runs of up to 25 steps, no violation
quint run MlTerminate.qnt --main fixed --backend typescript --invariant safety \
  --max-samples 200000 --max-steps 25 --seed 42

# The PR scenario as a scripted test: fails on pre27018, passes on fixed
quint test MlTerminate.qnt --main pre27018 --backend typescript
quint test MlTerminate.qnt --main fixed --backend typescript

# Dispatcher: a happy-path-only model passes, a model with an exception edge finds the stall in 3 steps
quint run DispatcherPendingRead.qnt --main happyPathOnly --backend typescript --invariant noOrphanFlag \
  --max-samples 50000 --max-steps 20 --seed 7
quint run DispatcherPendingRead.qnt --main pre27059 --backend typescript --invariant noOrphanFlag \
  --max-samples 30000 --max-steps 20 --seed 7
quint run DispatcherPendingRead.qnt --main post27059 --backend typescript --invariant noOrphanFlag \
  --max-samples 100000 --max-steps 30 --seed 7
```

## Model variants

`MlTerminate.qnt` has three boolean switches, one per code change. A module at the bottom of the file fixes them:

| Module | `FAIL_INFLIGHT_ON_TERMINATE` (#26678) | `QUEUE_REJECTED_ADDS` (#27018, part 1) | `TERMINATE_ON_ML_EXECUTOR` (#27018, part 2) |
|---|---|---|---|
| `pre26678` | false | false | false |
| `pre27018` | true | false | false |
| `halfFixA` | true | true | false |
| `halfFixB` | true | false | true |
| `fixed` | true | true | true |

`DispatcherPendingRead.qnt`: `happyPathOnly` (no Throwable is ever injected), `pre27059`, `post27059`,
`post27059FaultAfterHandoff` (a Throwable escapes after the cursor took the read; unverified against the code).

## Quint name to Java (line numbers at `c790fbed64ce`)

`ML` = `managed-ledger/src/main/java/org/apache/bookkeeper/mledger/impl/ManagedLedgerImpl.java`,
`Op` = `.../mledger/impl/OpAddEntry.java`,
`PT` = `pulsar-broker/src/main/java/org/apache/pulsar/broker/service/persistent/PersistentTopic.java`.

| Quint (`MlTerminate.qnt`) | Java |
|---|---|
| `s.mlState` | `ManagedLedgerImpl.state`, ML:407 (enum at ML:368) |
| `s.pendingAddEntries` | `ManagedLedgerImpl.pendingAddEntries`, ML:436 |
| `s.opState` | `OpAddEntry.state`, Op:72 (enum at Op:77) |
| `s.executor` | `ManagedLedgerImpl.executor`, ML:497 |
| `s.termPhase` | progress of `asyncTerminate`: `lh.asyncClose` at ML:1995, `storeTerminatedPosition` at ML:2080 |
| `s.bkInFlight`, `s.bkStored` | the BookKeeper `LedgerHandle` (`currentLedger`): pending adds and entries up to the last add confirmed |
| `s.callbacks` | `AddEntryCallback.addComplete` / `addFailed` calls, in order (Op:329, Op:193) |
| `s.producerCut`, `s.appAcked` | client view: `ProducerImpl.terminated` (ProducerImpl.java:1552), `ClientCnx.handleSendReceipt` (ClientCnx.java:881) |
| action `asyncAddEntry` | `ManagedLedgerImpl.asyncAddEntry`, hand-over to the executor at ML:1095 |
| task `InternalAdd` | `internalAsyncAddEntry`, ML:1146; `Terminated` branch at ML:1154-1163 (`QUEUE_REJECTED_ADDS` = ML:1155-1161) |
| action `asyncTerminate` | `asyncTerminate`, ML:1932; `state = State.Terminated` at ML:1951 |
| action `bkConfirmsAdd` | `OpAddEntry.addComplete` with `rc == OK`, Op:207-249 |
| task `RunAdd` | `OpAddEntry.run`, Op:254-309; `failAddsQueuedAfterTermination` at Op:307 and ML:2955 |
| action `bkClosesLedger` | BookKeeper fails un-acked adds with `LedgerClosedException`, then the close callback at ML:1995-2008 |
| task `HandleAddFailure` | `OpAddEntry.handleAddFailure`, Op:368, then `ledgerClosed`, ML:2786; `Terminated` branch at ML:2798-2802 (`FAIL_INFLIGHT_ON_TERMINATE`) |
| `clearPendingAddEntries` | ML:2942 |
| action `metadataStored` | `operationComplete` in `storeTerminatedPosition`, ML:2132; hop to the executor at ML:2145-2155 (`TERMINATE_ON_ML_EXECUTOR`) |
| task `TerminateComplete` | `PersistentTopic.terminate`, `producers.values().forEach(Producer::disconnect)`, PT:4965 |
| `deliver(st, op, false)` | `PersistentTopic.addFailed` answers `TopicTerminatedException`, PT:925-927 |

`D` = `pulsar-broker/src/main/java/org/apache/pulsar/broker/service/persistent/PersistentDispatcherMultipleConsumers.java`,
`MC` = `managed-ledger/src/main/java/org/apache/bookkeeper/mledger/impl/ManagedCursorImpl.java`.

| Quint (`DispatcherPendingRead.qnt`) | Java |
|---|---|
| `havePendingRead` | D:121 |
| `cursorReads`, `cursorWaiting` | `ManagedCursorImpl.pendingReadOps` (MC:201) and `waitingReadOp` (MC:189) |
| `queuedCallbacks` | a finished read whose `readEntriesComplete` / `readEntriesFailed` is queued on the executor |
| action `readMoreEntries` | D:490 (`havePendingRead = true`) to D:498 (`cursor.asyncReadEntriesWithSkipOrWait`) |
| action `readMoreEntriesThrowsBeforeHandoff` | a Throwable between D:490 and D:498; fixed code: `handleReadSchedulingFailure`, D:523 |
| action `readCallbackRuns` | `readEntriesComplete`, D:828; `readEntriesFailed`, D:1180 |
| action `readEntriesFailedThrows` | `readEntriesFailed` dies after D:1190; before #27059 the flag reset came after `onReadEnded` |
| action `cancelPendingRead` | D:799, `cursor.cancelPendingReadRequest`, MC:1409 |
