// -*- mode: Bluespec; -*-
// ManagedLedger "terminate vs. adds in flight" as a state machine.
// Models ManagedLedgerImpl + OpAddEntry (managed-ledger module) and the little of BookKeeper, PersistentTopic and
// the producer that is needed to say what "wrong" means. One spec, three switches = the fix chain
// #26678 -> #27018 (two parts). See README.md for the Quint name <-> Java file:line table.
//
// How to read Quint if you know Java: `s` is the whole state (an immutable record), every `action` is one
// atomic step ("one runnable on one thread, or one synchronized block"), `{ ...s, f: v }` is "copy with f = v",
// and the simulator picks any enabled action at random. A bug is a reachable state that breaks an invariant.
module MlTerminate {
  // ---- switches: false = the code before the PR, true = the code after it ----
  const FAIL_INFLIGHT_ON_TERMINATE: bool // #26678  ledgerClosed(): Terminated branch calls clearPendingAddEntries
  const QUEUE_REJECTED_ADDS: bool        // #27018a internalAsyncAddEntry: queue a rejected add behind in-flight ones
  const TERMINATE_ON_ML_EXECUTOR: bool   // #27018b storeTerminatedPosition: terminateComplete hops to the ML executor
  const MAX_ADDS: int                    // how many adds the producer issues (bound of the model)

  type MlState = LedgerOpened | Terminated               // ManagedLedgerImpl.State (the two that matter here)
  type OpState = OPEN | INITIATED | COMPLETED            // OpAddEntry.State
  type TermPhase = NoTerminate | AwaitLedgerClose | AwaitMetadata | TermCompleted
  // A runnable queued on the managed ledger's single-threaded executor (ManagedLedgerImpl.executor)
  type Task = InternalAdd(int) | RunAdd(int) | HandleAddFailure(int) | TerminateComplete
  type Callback = { op: int, ok: bool }                  // AddEntryCallback.addComplete / addFailed

  type State = {
    mlState: MlState,                 // ManagedLedgerImpl.state
    pendingAddEntries: List[int],     // ManagedLedgerImpl.pendingAddEntries (FIFO of op ids)
    opState: int -> OpState,          // OpAddEntry.state, per op
    executor: List[Task],             // tasks queued on ManagedLedgerImpl.executor, FIFO
    termPhase: TermPhase,             // where asyncTerminate is: lh.asyncClose pending / metadata update pending
    bkInFlight: List[int],            // adds handed to LedgerHandle.asyncAddEntry, not yet answered
    bkStored: Set[int],               // ground truth: adds BookKeeper confirmed before the ledger was closed
    issued: int,                      // adds the producer has sent so far (ops are numbered 1..issued)
    callbacks: List[Callback],        // every AddEntryCallback invocation, in the order PersistentTopic saw them
    producerCut: bool,                // the producer got TopicTerminatedError or was disconnected
    appAcked: Set[int],               // sends the application saw succeed (receipt delivered before the cut)
  }
  var s: State

  // PersistentTopic.addComplete / addFailed, plus what the client makes of it: a receipt that arrives after the
  // cut is dropped (ClientCnx.handleSendReceipt), a failure cuts the producer (ProducerImpl.terminated()).
  pure def deliver(st: State, op: int, ok: bool): State = {
    val st1 = { ...st, callbacks: st.callbacks.append({ op: op, ok: ok }) }
    if (not(ok)) { ...st1, producerCut: true }
    else if (st.producerCut) st1
    else { ...st1, appAcked: st.appAcked.union(Set(op)) }
  }
  // ManagedLedgerImpl.clearPendingAddEntries: fail the whole queue, head first
  pure def clearPendingAddEntries(st: State): State =
    st.pendingAddEntries.foldl({ ...st, pendingAddEntries: [] }, (acc, op) => deliver(acc, op, false))
  // ManagedLedgerImpl.failAddsQueuedAfterTermination: fail the never-initiated (OPEN) ops at the head of the queue
  pure def failAddsQueuedAfterTermination(st: State): State = {
    val n = st.pendingAddEntries.foldl({ open: true, n: 0 }, (a, op) =>
      if (a.open and st.opState.get(op) == OPEN) { open: true, n: a.n + 1 } else { open: false, n: a.n }).n
    val failedOps = st.pendingAddEntries.slice(0, n)
    val rest = st.pendingAddEntries.slice(n, st.pendingAddEntries.length())
    failedOps.foldl({ ...st, pendingAddEntries: rest }, (acc, op) => deliver(acc, op, false))
  }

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

  action init = s' = { mlState: LedgerOpened, pendingAddEntries: [], opState: Map(), executor: [],
    termPhase: NoTerminate, bkInFlight: [], bkStored: Set(), issued: 0, callbacks: [], producerCut: false,
    appAcked: Set() }

  // Producer thread: ManagedLedgerImpl.asyncAddEntry hands the add over to the ML executor
  action asyncAddEntry = all {
    s.issued < MAX_ADDS,
    s' = { ...s, issued: s.issued + 1, opState: s.opState.put(s.issued + 1, OPEN),
           executor: s.executor.append(InternalAdd(s.issued + 1)) },
  }
  // Any thread: ManagedLedgerImpl.asyncTerminate sets Terminated at once (synchronized), then lh.asyncClose
  action asyncTerminate = all {
    s.mlState == LedgerOpened,
    s' = { ...s, mlState: Terminated, termPhase: AwaitLedgerClose },
  }
  // ML executor thread runs the task at the head of its queue
  action executorRunsTask = all {
    s.executor.length() > 0,
    s' = runTask({ ...s, executor: s.executor.tail() }, s.executor.head()),
  }
  // BookKeeper confirms the oldest in-flight add: OpAddEntry.addComplete(rc=OK) queues OpAddEntry.run
  action bkConfirmsAdd = all {
    s.bkInFlight.length() > 0,
    val op = s.bkInFlight.head()
    s' = { ...s, bkInFlight: s.bkInFlight.tail(), bkStored: s.bkStored.union(Set(op)),
           opState: s.opState.put(op, COMPLETED), executor: s.executor.append(RunAdd(op)) },
  }
  // BookKeeper closes the ledger: un-confirmed adds get LedgerClosedException (addComplete(rc!=OK) ->
  // handleAddFailure queues a task each); then the close callback starts the metadata update.
  action bkClosesLedger = all {
    s.termPhase == AwaitLedgerClose,
    s' = { ...s, termPhase: AwaitMetadata, bkInFlight: [],
           opState: s.bkInFlight.foldl(s.opState, (m, op) => m.put(op, COMPLETED)),
           executor: s.bkInFlight.foldl(s.executor, (q, op) => q.append(HandleAddFailure(op))) },
  }
  // Metadata-store thread: storeTerminatedPosition's operationComplete -> callback.terminateComplete
  action metadataStored = all {
    s.termPhase == AwaitMetadata,
    s' = if (TERMINATE_ON_ML_EXECUTOR) { ...s, termPhase: TermCompleted, executor: s.executor.append(TerminateComplete) }
         else { ...s, termPhase: TermCompleted, producerCut: true },
  }
  action step = any { asyncAddEntry, asyncTerminate, executorRunsTask, bkConfirmsAdd, bkClosesLedger, metadataStored }

  // ---- invariants ----
  // Sends the application is told failed: once the producer is cut, everything it sent and has no receipt for.
  val appFailed = if (s.producerCut) 1.to(s.issued).exclude(s.appAcked) else Set()
  // I1: a message that the ledger stored is never reported to the application as failed.
  val noStoredAddReportedFailed = appFailed.intersect(s.bkStored) == Set()
  // I2: add callbacks fire in the order the adds were issued (the managed ledger's ordering promise).
  val callbacksInOrder = s.callbacks.indices().forall(i => s.callbacks.indices().forall(j =>
    i < j implies s.callbacks[i].op < s.callbacks[j].op))
  // I3: when nothing is left to run, every add got its callback (no add is stranded).
  val quiescent = s.executor.length() == 0 and s.bkInFlight.length() == 0 and s.issued == MAX_ADDS
    and (s.termPhase == NoTerminate or s.termPhase == TermCompleted)
  val everyAddAnswered = quiescent implies s.callbacks.length() == s.issued
  val safety = noStoredAddReportedFailed and callbacksInOrder and everyAddAnswered

  // ---- witnesses: "invariants" that MUST be violated, to prove the interesting states are reachable ----
  val witnessStoredAfterTerminate = not(s.mlState == Terminated and s.appAcked.size() > 0 and s.callbacks.length() == MAX_ADDS
    and s.callbacks.indices().exists(i => not(s.callbacks[i].ok)) and quiescent)
  val witnessQueuedBehindInFlight = not(s.mlState == Terminated and
    s.pendingAddEntries.indices().exists(i => s.opState.get(s.pendingAddEntries[i]) == OPEN))

  // ---- the scenario of PR #27018 as a scripted test (`quint test`): add 1 is in flight, terminate, add 2
  //      arrives, then BookKeeper confirms add 1. Passes only when the reject of add 2 waits for add 1. ----
  run rejectWaitsForInFlightAddTest = init.then(asyncAddEntry).then(executorRunsTask).then(asyncTerminate)
    .then(asyncAddEntry).then(executorRunsTask).then(bkConfirmsAdd).then(executorRunsTask)
    .expect(s.callbacks == [{ op: 1, ok: true }, { op: 2, ok: false }] and noStoredAddReportedFailed)
}

module pre26678  { import MlTerminate(FAIL_INFLIGHT_ON_TERMINATE=false, QUEUE_REJECTED_ADDS=false, TERMINATE_ON_ML_EXECUTOR=false, MAX_ADDS=3).* }
module pre27018  { import MlTerminate(FAIL_INFLIGHT_ON_TERMINATE=true,  QUEUE_REJECTED_ADDS=false, TERMINATE_ON_ML_EXECUTOR=false, MAX_ADDS=3).* }
module halfFixA  { import MlTerminate(FAIL_INFLIGHT_ON_TERMINATE=true,  QUEUE_REJECTED_ADDS=true,  TERMINATE_ON_ML_EXECUTOR=false, MAX_ADDS=3).* }
module halfFixB  { import MlTerminate(FAIL_INFLIGHT_ON_TERMINATE=true,  QUEUE_REJECTED_ADDS=false, TERMINATE_ON_ML_EXECUTOR=true,  MAX_ADDS=3).* }
module fixed     { import MlTerminate(FAIL_INFLIGHT_ON_TERMINATE=true,  QUEUE_REJECTED_ADDS=true,  TERMINATE_ON_ML_EXECUTOR=true,  MAX_ADDS=3).* }
