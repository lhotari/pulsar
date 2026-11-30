#!/usr/bin/env python3
# Classification data for subsystem g (transactions), fixes merged since 2024-11-30.
import collections,sys
R=[
(24401,'2025-06-11','deadlock: snapshot recovery waits on a read whose callback needs the same single-thread executor','move recovery to a separate executor provider','L','RC5','not stated'),
(24648,'2025-08-29','topic delete fails after a cluster is removed because the snapshot system topic write fails','tolerate the failure in that case','L','RC9','not stated'),
(24826,'2025-10-22','flaky publish-order test','test seam (setPublishFuture) in main code','T','RC6','flaky test'),
(23551,'2025-11-05','endTxn request stuck in the pending queue: credit CAS vs response interleaving','re-check pending requests when the CAS observes a changed credit count','L','RC2','user issue #23550'),
(24945,'2025-11-11','concurrent first snapshot (lazy since #21406) fails every transactional publish with "state is Ready"','replace the chained publishFuture with a locked pending-append queue; new state FirstSnapshotting','P','RC2','reproduced, logs in PR'),
(25073,'2025-12-15','topic delete retried forever: first attempt closed the buffer, cursor delete failed, retry cannot clear a closed buffer','new terminal state ClosedAndCleared; clearSnapshotAndClose() idempotent','P','RC3','production logs in PR'),
(25528,'2026-05-08','ack state (pending acks, counters) updated before the cursor persisted the ack','defer state updates to the persistence callback (touches PendingAckHandleImpl commit path)','P','RC2','audit'),
(26234,'2026-07-23','publishes during buffer recovery never trigger maxReadPositionMovedForward: replicated-subscription snapshots stall','fire the callback when recovery completes','L','RC3','flaky test'),
(26431,'2026-08-28','topic delete fails (and is retried in a tight loop) when the snapshot tombstone cannot be written','log and close anyway','L','RC3','audit'),
(26335,'2026-09-09','queued/running snapshot recovery survives topic close and retains topic + ledger','processor recovery state enum (IDLE/RECOVERY_QUEUED/RECOVERY_RUNNING/CLOSED), cancellable task, close waits; plus six checkIfClosed() guards in the buffer','P','RC1','not stated'),
(26369,'2026-09-14','pending-ack replay loop sleeps forever: loop bound uses mark-delete, readability uses read position','single notion of progress; stop on closed cursor; handle state returns to None unless closed','P','RC9','issue #26368 (user report)'),
(26565,'2026-09-14','snapshot segment writer schedules the next task before releasing its operating state: queue stalls','release before scheduling; re-check queue','L','RC2','flaky test'),
(27057,'2026-10-23','recycled pooled OpBase reused after recycle in coordinator client paths','capture fields before recycle','L','RC4','audit'),
(22166,'2026-10-23','pending-ack maps (LinkedMap/HashMap) mutated on cursor and store callback threads','hop every continuation to internalPinnedExecutor and take the handle monitor','P','RC6','issue #21304; made worse by #25528'),
(27082,'2026-10-23','plain publish overtakes transactional publishes held back during snapshot/recovery: producer sees out-of-order ack','plain publishes join the pending queue while it is non-empty; appendsQueued fast-path flag','P','RC9','audit'),
(27073,'2026-10-23','close() leaves pending coordinator requests forever pending (permit, buffer, future leaked)','fail and release all pending requests on close; one registerAndSend path','P','RC1','flaky CI'),
(27078,'2026-10-23','NPE instead of failed future after TC client close','state check, failed futures','L','RC1','audit'),
(22749,'2026-10-27','connection closed before first use surfaces as ERROR with stack trace','map to retryable lookup error, lower log level','L','RC1','user issue #14875'),
(27207,'2026-10-31','entry read completes after recovery stopped waiting: buffer leak','release late result via a completion hook','L','RC7','audit'),
(27209,'2026-10-31','follow-up to #27073: completing futures before releasing ops lets user callbacks block shutdown','release first, complete on the default async executor','L','RC5','follow-up'),
(26380,'2026-10-31','pending-ack replay re-issues a failing read ~1000 times/s on a single replay thread','classify failures; fail non-recoverable, back off transient ones','L','RC3','issue #26374'),
(27221,'2026-11-04','failed snapshot never retried on an idle topic (dirty counter cleared before persistence)','restore a dirty floor of one on failure','L','RC3','audit'),
(27355,'2026-11-05','request credit returned after the request future completes','return credit first','L','RC7','flaky test'),
(27222,'2026-11-08','replay-cursor close failure skips ledger/writer cleanup; concurrent closers','one CAS-owned close future; always run every cleanup step','P','RC3','audit'),
(27520,'2026-11-09','append future completed before the log index is trimmed','trim first','L','RC6','flaky test'),
(27378,'2026-11-14','watched coordinator handler goes permanently Failed after the legacy lookup deadline','keep watched handlers reconnectable','L','RC9','audit'),
]
N=[23884,24366,25727,26073,26495,27169,27224,27387,26816]
c=collections.Counter(r[4] for r in R); rc=collections.Counter(r[5] for r in R)
if len(sys.argv)>1:
    print('| PR | merged | what broke | how fixed | class | root cause | found by |\n|---|---|---|---|---|---|---|')
    for r in R: print(f'| #{r[0]} | {r[1]} | {r[2]} | {r[3]} | {r[4]} | {r[5]} | {r[6]} |')
print('classified',len(R),'N',len(N),'total',len(R)+len(N)); print(dict(c)); print(sorted(rc.items()))
