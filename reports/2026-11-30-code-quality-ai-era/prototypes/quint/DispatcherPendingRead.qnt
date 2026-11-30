// -*- mode: Bluespec; -*-
// The "pending read" flag of a Shared subscription's dispatcher, PR #27059 (issue #26454).
// Models PersistentDispatcherMultipleConsumers.havePendingRead and the read it stands for in ManagedCursorImpl.
// The point of this second prototype is a LIMIT: the bug is only reachable through an exception edge, so the
// model finds it only if "this statement may throw" is modelled as an action. See README.md for the mapping.
module DispatcherPendingRead {
  const FIXED: bool               // false = before #27059, true = after
  const MAX_FAULTS: int           // how many times a Throwable may escape; 0 = a happy-path-only model
  const FAULT_AFTER_HANDOFF: bool // also let the Throwable escape after the cursor already took the read

  var havePendingRead: bool // PersistentDispatcherMultipleConsumers.havePendingRead
  var cursorReads: int      // reads the cursor owns and will answer (pendingReadOps > 0 or waitingReadOp != null)
  var cursorWaiting: bool   // the owned read is parked as waitingReadOp (no entries yet), so it can be cancelled
  var queuedCallbacks: int  // reads the cursor finished whose readEntriesComplete/Failed has not run yet
  var faults: int           // Throwables injected so far

  action init = all { havePendingRead' = false, cursorReads' = 0, cursorWaiting' = false,
                      queuedCallbacks' = 0, faults' = 0 }

  // readMoreEntries(): sets the flag, then cursor.asyncReadEntriesWithSkipOrWait takes the read. Synchronized,
  // so one atomic step. The read either starts or parks until entries arrive.
  action readMoreEntries = all {
    not(havePendingRead),
    nondet parks = Set(true, false).oneOf()
    all { havePendingRead' = true, cursorReads' = cursorReads + 1, cursorWaiting' = parks,
          queuedCallbacks' = queuedCallbacks, faults' = faults },
  }
  // readMoreEntries(): a Throwable escapes after `havePendingRead = true` and BEFORE the cursor takes the read
  // (updateMinReplayedPosition, onReadStarted, getMaxReadPosition ...). Fixed code: handleReadSchedulingFailure.
  action readMoreEntriesThrowsBeforeHandoff = all {
    not(havePendingRead), faults < MAX_FAULTS,
    havePendingRead' = not(FIXED), faults' = faults + 1,
    cursorReads' = cursorReads, cursorWaiting' = cursorWaiting, queuedCallbacks' = queuedCallbacks,
  }
  // The same, but the Throwable escapes AFTER the cursor took the read. Fixed code clears the flag and calls
  // cursor.cancelPendingReadRequest(), which only takes back a parked read.
  action readMoreEntriesThrowsAfterHandoff = all {
    FAULT_AFTER_HANDOFF, not(havePendingRead), faults < MAX_FAULTS,
    nondet parks = Set(true, false).oneOf()
    all { havePendingRead' = not(FIXED), faults' = faults + 1,
          cursorReads' = if (FIXED and parks) cursorReads else cursorReads + 1,
          cursorWaiting' = if (FIXED) false else parks, queuedCallbacks' = queuedCallbacks },
  }
  // The cursor finishes a read and queues its callback (OpReadEntry releases the read before the callback runs)
  action cursorFinishesRead = all {
    cursorReads > 0,
    cursorReads' = cursorReads - 1, cursorWaiting' = false, queuedCallbacks' = queuedCallbacks + 1,
    havePendingRead' = havePendingRead, faults' = faults,
  }
  // readEntriesComplete / readEntriesFailed run to their end: the flag is cleared
  action readCallbackRuns = all {
    queuedCallbacks > 0,
    queuedCallbacks' = queuedCallbacks - 1, havePendingRead' = false,
    cursorReads' = cursorReads, cursorWaiting' = cursorWaiting, faults' = faults,
  }
  // readEntriesFailed dies midway. Before the fix the flag was cleared after code that can throw.
  action readEntriesFailedThrows = all {
    queuedCallbacks > 0, faults < MAX_FAULTS,
    queuedCallbacks' = queuedCallbacks - 1, havePendingRead' = if (FIXED) false else havePendingRead,
    cursorReads' = cursorReads, cursorWaiting' = cursorWaiting, faults' = faults + 1,
  }
  // cancelPendingRead(): a consumer change takes back a parked read
  action cancelPendingRead = all {
    havePendingRead, cursorWaiting, cursorReads > 0,
    havePendingRead' = false, cursorReads' = cursorReads - 1, cursorWaiting' = false,
    queuedCallbacks' = queuedCallbacks, faults' = faults,
  }
  action step = any { readMoreEntries, readMoreEntriesThrowsBeforeHandoff, readMoreEntriesThrowsAfterHandoff,
                      cursorFinishesRead, readCallbackRuns, readEntriesFailedThrows, cancelPendingRead }

  // I1: if the flag says a read is pending, somebody still owes the dispatcher a callback. Otherwise the
  //     subscription is stalled for good: readMoreEntries refuses to run while the flag is set.
  val noOrphanFlag = havePendingRead implies (cursorReads + queuedCallbacks > 0)
  // I2: the dispatcher never has two normal reads outstanding (they would read the same entries twice).
  val atMostOneRead = cursorReads + queuedCallbacks <= 1
  // Witnesses (must be violated, or the model cannot do the interesting thing at all):
  // a read is handed over and finishes; and the dispatcher reads again after a Throwable escaped.
  val witnessReadFinishes = not(faults == 0 and queuedCallbacks > 0)
  val witnessReadsAgainAfterFault = not(faults > 0 and queuedCallbacks > 0)
}

module happyPathOnly { import DispatcherPendingRead(FIXED=false, MAX_FAULTS=0, FAULT_AFTER_HANDOFF=false).* }
module pre27059      { import DispatcherPendingRead(FIXED=false, MAX_FAULTS=1, FAULT_AFTER_HANDOFF=false).* }
module post27059     { import DispatcherPendingRead(FIXED=true,  MAX_FAULTS=3, FAULT_AFTER_HANDOFF=false).* }
module post27059FaultAfterHandoff { import DispatcherPendingRead(FIXED=true, MAX_FAULTS=1, FAULT_AFTER_HANDOFF=true).* }
