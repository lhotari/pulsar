#!/usr/bin/env python3
# Classification data for subsystem k (V5 / scalable topics). Emits the markdown timeline table and tallies.
import collections,sys
R=[ # pr, date, broke, fixed, class, rc, found
(25610,'2026-04-29','send during a segment seal fails with AlreadyClosed','treat AlreadyClosed like TopicTerminated: drop the cached segment producer, back off, re-route','L','RC1','test'),
(25642,'2026-05-01','consumers joining after a split never read the sealed parent; child readable before parent','coordinator assigns sealed segments and holds a child until its parents are drained (first statement of the drain-before-assign rule in code)','P','RC9','dev test'),
(25650,'2026-05-02','every DagWatchSession leaked a metadata-store listener for the broker lifetime','one shared store listener + per-path registry with deregistration','P','RC7','review'),
(25719,'2026-05-08','client racing a controller-driven delete silently re-creates a segment topic','forbid auto-creation for the segment domain; controller materialises/heals active segments; checkpoint consumer skips missing sealed topics','P','RC1','dev test'),
(25778,'2026-05-15','two code paths claim the initial segments; exclusive producer conflict swallowed','remove the duplicate claim path (skip in onLayoutChange for the initial layout, drop containsKey short-cut)','P','RC2','flaky test'),
(25882,'2026-05-27','async send path missed the migration retry the sync path got in #25878','route creation failures through the same retry; detect segment-gone by type or message; larger retry budget','L','RC9','follow-up'),
(26066,'2026-06-22','reconnecting per-topic watch of a namespace queue consumer resurrects a just-deleted topic','new wire flag create_if_missing=false for namespace queue consumers','L','RC1','audit'),
(26130,'2026-07-01','stale per-topic retry timer re-subscribes a topic already removed from the match set','track the Timeout per topic and cancel on closeTopic/close','L','RC1','audit'),
(26172,'2026-07-10','closeTopic() cumulatively acked the prefetch frontier: unreceived messages lost','delete the ack-on-close flush','P','RC8','audit'),
(26287,'2026-08-10','flush() completes before the caller-facing send future (sibling dependents, LIFO)','register the caller-facing future in inFlightSends','P','RC6','flaky test'),
(26433,'2026-09-02','clean close of a scalable consumer left a zombie group member (shared connection never goes inactive)','new CommandScalableTopicUnsubscribe, consumer-id guarded','P','RC9','follow-up of #26208'),
(26540,'2026-09-11','no backpressure in async producer; unbounded dispatch chain; IO-thread self-deadlock','admission and memory accounting on the caller thread before queueing; dispatch executor','P','RC6','perf test / issue'),
(26613,'2026-09-16','DAG watch keeps reconnecting on a closing client','guard: return if v4Client.isClosed()','L','RC1','perf test'),
(26617,'2026-09-17','retry storm: each segment-gone retry dropped and re-created the producer on a terminated topic (2,958 creations/s)','keep the dead producer until applyLayout drops it (reverses the drop-on-failure rule of #25610)','R','RC9','perf test'),
(26686,'2026-09-22','send future never completes: completion queued on an executor that shutdownNow() drops','complete in place when the client is closing','L','RC1','flaky test'),
(26838,'2026-10-07','checkpoint groups counted as consumers needing buckets: useless rebucket rollovers','exclude checkpoint groups from the consumer-scale count','L','RC8','audit'),
(26806,'2026-10-07','flaky auto-scale test: evaluation coalesced into an in-flight one','test awaits the in-flight evaluation (11 lines of test hook in main)','T','RC6','flaky test'),
(26844,'2026-10-08','checkpoint consumer at latest attaches new segments at latest and skips their first messages','segments created after start are read from earliest','P','RC8','audit'),
(26837,'2026-10-09','ungrouped checkpoint consumer delivers child before parent; sealed readers never end','client-side parent-before-child hold (heldReaders, drainedSegments), end-of-sealed-segment detection','P','RC9','audit vs spec'),
(26840,'2026-10-10','Diff arriving between initial snapshot and setListener is lost for good','single-flight notifyListener that replays what arrived before the listener','P','RC2','audit'),
(26842,'2026-10-10','GC prunes an intermediate sealed segment and cuts the link to a not-yet-drained ancestor','prune ancestors first','P','RC9','review of #26837'),
(26839,'2026-10-10','checkpoint omits segments without a received message; restore replays history','seed a position for every attached segment','P','RC8','audit vs spec'),
(26848,'2026-10-10','failed initial attach dropped for good; topic removed during attach stays attached','track in-flight attaches, retry initial, drop on removal','L','RC1','audit'),
(26850,'2026-10-11','drain check looked one generation back and only at active segments','hold a segment until every ancestor is drained','P','RC8','review of #26842'),
(26851,'2026-10-11','namespace stream consumer re-creates deleted topics (sibling of #26066)','createIfMissing=false on the stream path too','L','RC1','audit'),
(26852,'2026-10-11','deleting a segment topic deleted the scalable topic schema','keep the shared schema on segment delete','L','RC9','audit'),
(26853,'2026-10-11','late metadata read re-adds a deleted topic to the namespace watch','per-topic read id; only the latest read applies; ignore ChildrenChanged','L','RC4','audit'),
(26854,'2026-10-11','layout pushed between initial layout and setListener is lost','same single-flight notifyListener, second copy (DagWatchClient)','P','RC2','audit'),
(26869,'2026-10-12','namespace/tenant delete left scalable topics behind','delete them in the namespace delete path','L','RC9','audit'),
(26857,'2026-10-12','subscribe response written after a newer assignment update with the same epoch','answer the subscribe from inside the coordinator push; answered flag','L','RC6','review of #26836'),
(26858,'2026-10-12','setListener replay (added in #26173) races the IO-thread push: older assignment applied last','same single-flight notifyListener, third copy (ScalableConsumerClient)','P','RC2','audit'),
(26871,'2026-10-12','legacy segments of a migrated topic addressed with the wrong topic name','use the persistent:// name','L','RC8','audit'),
(26874,'2026-10-12','several retry chains per consumer; reconcile stalls behind a pending subscribe','rework single-flight reconcile: retryScheduled, retryGeneration, backoffResetSinceRetry','L','RC3','review of #26837'),
(26876,'2026-10-12','initial listing overwrites events handled while it was in flight','buffer events during listing (changedDuringListing) and settle afterwards','L','RC2','audit'),
(26875,'2026-10-12','recursive delete removes the controller lock and every controller re-elects itself','deleted marker in the topic record, lock/record listeners, reElecting flag','L','RC1','audit, 16/16 repro'),
(26878,'2026-10-12','split brain: a leader ignored later election state changes','election listener drives the controller; term counter; leadership/takeover futures','P','RC4','audit'),
(26882,'2026-10-12','transaction state of a deleted segment left behind','delete it with the segment','L','RC9','audit'),
(26887,'2026-10-13','ack records of open transactions left behind on segment/subscription delete','delete them too','L','RC9','audit'),
(26820,'2026-10-19','async sends of one key stored out of order across a split (independent retry timers)','per-segment send tracking, retiring segments, parked/held sends, three locks (+759 lines)','P','RC6','RC testing'),
(27272,'2026-11-03','subscription delete failed on ZooKeeper and Oxia (non-empty node)','recursive delete','L','RC8','audit'),
(27284,'2026-11-04','buffered message of a revoked reader overwrites the new reader checkpoint position','fence positions by reader-attachment identity','P','RC4','audit'),
(27553,'2026-11-10','segment load report re-creates the node of a deleted topic; namespace delete fails','namespace delete removes record-less nodes','L','RC1','flaky test'),
(27560,'2026-11-10','same root cause: load report after record delete','reporter reads the record and skips the write if missing/deleted (check-then-act)','L','RC1','flaky test'),
(27561,'2026-11-10','same root cause: admin GET/PUT/DELETE cannot handle a record-less node','special-case the empty record in the endpoints','L','RC1','flaky test'),
(27286,'2026-11-10','controller failure between sealing the parent and publishing the new DAG strands producers','persisted PendingLayoutTransition replayed by the next leader; incarnationId; per-term mutation sequencer','P','RC3','audit'),
(27596,'2026-11-15','late close of the previous connection marks a re-registered consumer disconnected and evicts it','compare the session connection with the closed one','L','RC4','issue'),
(27283,'2026-11-18','send waiting for a segment producer outlives sendTimeout and retains payload','logical send deadline; sync and async share one dispatch/recovery path','P','RC3','audit vs spec'),
(27389,'2026-11-19','sealed parent released while an open transaction hides its tail; late read after revoke','require observed end-of-topic plus fresh empty check; claim reader identity under the lifecycle lock','L','RC9','audit'),
(27687,'2026-11-23','GC deleted a sealed segment with QUEUE backlog (queue subscriptions are not registered)','consult the cursors actually present on the segment','L','RC9','audit'),
(27688,'2026-11-23','split/merge/rebucket did not create QUEUE subscriptions on children: loss','create the parents\' durable subscriptions on successors','L','RC9','audit'),
]
N=[25612,25622,25720,25727,26177,26281,26679,26711,26799,26920,26950,26949,26945,24256,26953,27178,27527,27634,27357]
c=collections.Counter(r[4] for r in R); rc=collections.Counter(r[5] for r in R)
if len(sys.argv)>1:
    print('| PR | merged | what broke | how fixed | class | root cause | found by |\n|---|---|---|---|---|---|---|')
    for r in R: print(f'| #{r[0]} | {r[1]} | {r[2]} | {r[3]} | {r[4]} | {r[5]} | {r[6]} |')
print('classified',len(R),'N',len(N),'total',len(R)+len(N)); print(dict(c)); print(sorted(rc.items()))
f=collections.Counter()
for r in R:
    x=r[6]
    k='flaky test' if 'flaky' in x else 'perf/RC test' if ('perf' in x or 'RC test' in x) else 'review' if 'review' in x else 'audit' if 'audit' in x else 'other'
    f[k]+=1
print(dict(f))
