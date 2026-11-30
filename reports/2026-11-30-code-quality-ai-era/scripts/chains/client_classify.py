#!/usr/bin/env python3
"""Classification of client (subsystem d) fix PRs -> markdown table + counts. Data hand-entered after reading diffs/bodies."""
import subprocess,re,collections,sys
S='<scratch>'
FILES="pulsar-client/src/main/java/org/apache/pulsar/client/impl/ConsumerImpl.java MultiTopicsConsumerImpl.java impl/ProducerImpl.java impl/ConsumerBase.java HandlerState.java ConnectionHandler.java ZeroQueueConsumerImpl.java PersistentAcknowledgmentsGroupingTracker.java UnAckedMessageTracker PatternMultiTopicsConsumerImpl.java".split()
# pr: (class, rc, found, what broke, how fixed)
C={
23713:('L','RC8','?','startMessageId wrong for a chunked message id','special-case chunk id when deriving start id'),
23738:('L','RC7','?','payload buffers leaked on early-return paths of sendAsync','add release() on each early return + try/finally'),
23761:('L','RC3','?','pending sends never completed if closeAsync ran with no connection','move closeAndClearPendingMessages out of the cnx!=null branch'),
23693:('L','RC9','?','reader start-id filter dropped messages after blue-green cluster switch','reset filter state on cluster redirect'),
23791:('L','RC7','?','interceptor saw released message data in onSendAcknowledgement','reorder release after interceptor call'),
23824:('L','RC3','?','failed DLQ/retry producer future cached forever; producers leaked','failure counters + recreate under createProducerLock'),
23841:('L','RC3','?','acknowledgeCumulativeAsync blocked with ackReceipt enabled','complete/flush on the missing path'),
23853:('L','RC1','?','close racing reconnect left an orphan producer on the broker','CAS changeToConnecting; add synchronized to closeAsync/failPendingMessages/processOpSendMsg; state re-checks'),
23943:('P','RC2','?','redeliver of 1 message dropped 2 (peek-then-poll on shared queue)','atomic pollIf() replaces peek+poll'),
23859:('L','RC8','?','retry topic broken for Exclusive subscriptions','special case'),
23697:('L','RC9','?','geo-replication dedup vs producer sequence ids (mostly broker)','repl producer marks/keeps source position'),
24061:('L','RC8','?','broken batched message built on a failure path','guard'),
24104:('L','RC8','?','pattern subscription regression when broker-side evaluation disabled','restore client-side filtering path'),
24178:('L','RC3','?','repl producer with several schema versions: leak, lost messages, stuck state','new flag pauseSendingToPreservePublishOrderOnSchemaRegFailure; RegisteringSchema handled at more sites; CAS helper'),
24282:('L','RC3','I','regression of #24178: producer stuck after discarding an incompatible-schema message','extra local flag so the next registration is triggered'),
24366:('L','RC1','?','compaction reader reconnect loop deadlocked topic deletion','connectionFailed() returns boolean to stop retry; unrecoverable-error check'),
24356:('L','RC8','?','undecryptable+compressed message discarded instead of delivered','skip decompression when decryption failed'),
24401:('L','RC3','?','operations on a Failed consumer hung (txn buffer snapshot load deadlock)','new failReason field; fail fast when state==Failed'),
24404:('L','RC8','?','NPE on seek with null topic in TopicMessageId','null check'),
24443:('L','RC7','?','negative unacked count in transactions','add batch size to ack request'),
24189:('L','RC9','?','replicator overran producer send queue','repl-producer special case'),
24476:('L','RC2','?','NPE in negativeAcknowledge when child consumer already removed','null check'),
24537:('L','RC9','?','topics-pattern consumer incompatible with older brokers','compat branch'),
24554:('L','RC9','?','client auto-update re-created a deleted partitioned topic','pass createIfNotExist=false'),
24599:('L','RC8','?','unknown exceptions not retried on create','widen retriable set'),
24610:('L','RC8','?','zero-queue consumer accepted batch via MessagePayloadProcessor','guard'),
24663:('L','RC8','?','DLQ send looped forever on schema validation failure','skip validation for DLQ'),
24698:('L','RC3','?','TopicListWatcher not closed by closeAsync','close on all paths'),
24725:('P','RC2','?','same recyclable bitset recycled by two threads','ConcurrentSkipListMap + atomic pollFirstEntry'),
24752:('R','RC3','?','TopicListWatcher retry behaviour change caused regression','roll back earlier change'),
25006:('L','RC1','I','NPE: listener processed queued messages after close','state check in listener; make unAckedMessageTracker final'),
25007:('L','RC4','A','PIP-84 epoch filter was never applied on the listener path','add the epoch check at the listener site'),
25008:('L','RC7','A','isValidConsumerEpoch released and recycled the same message','drop the extra recycle()'),
25106:('L','RC9','I','numMessagesInBatch=0 from foreign client made resend skip; producer/replicator stuck','clamp count'),
25208:('P','RC2','I','isDuplicate() read a bitset recycled by flush','delete the Recycler use (plain ConcurrentBitSet)'),
25207:('L','RC5','I','sendComplete() callback re-entered and its retry was wiped by pendingMessages.clear()','drain a counted snapshot instead of forEach+clear'),
25188:('P','RC9','I','topic watcher missed changes across metadata session loss','periodic reconciliation + hash check (mostly broker)'),
25229:('L','RC8','I','chunked message not redelivered on Shared (only last chunk id sent)','send all chunk ids'),
25317:('L','RC3','A','send in terminal state sat in pendingMessages until sendTimeout','state check in processOpSendMsg, fail immediately'),
25437:('L','RC9','-','AUTO_PRODUCE producer reconnect with stale schema','refresh schema on IncompatibleSchema'),
25578:('L','RC2','A','receiver-queue autoscale hint computed from racy size()','clamp value'),
25725:('L','RC9','-','close in RegisteringSchema skipped CloseProducer -> broker-side producer leak','add RegisteringSchema to the state condition'),
25805:('L','RC7','-','incomingMessagesSize went negative; close failed','increment size before offer'),
25916:('L','RC8','A','unacked entries kept after unsubscribing a topic (backoff tracker)','call removeTopicMessages on second tracker'),
26009:('L','RC3','I','regression of #25929: redirect URL pinned across reconnects','only keep pin for explicit-host mode'),
26026:('L','RC1','F','compaction raw reader reconnect stall blocked forced delete (follow-up to #26016)','fail pending on non-retriable connect failure'),
26135:('L','RC9','I','client ackSet not synced with broker -> acked messages sent to DLQ','apply broker ackSet to local bitset'),
26001:('L','RC8','A','multi-topic batch ack removed all ids from tracker (wrong variable)','use per-consumer list'),
25857:('L','RC8','I','hasMessageAvailable threw before first receive (null startMessageId)','null-safe comparison'),
26476:('L','RC7','A','regression of #25317: memory released twice in terminal-state path','remove duplicate release'),
26477:('L','RC8','A','DLQ candidate removed with batch-level key, never matched','use entry-level id'),
26456:('L','RC6','-','send timeout released op.cmd on timer thread while event loop still writing it (frame corruption)','new OpSendMsg.writeEventLoop + volatile cmd; defer release to that loop'),
26540:('L','RC6','I','V5 producer applied no backpressure (ProducerImpl hook)','reserve before queueing'),
26548:('L','RC9','A','ack-timeout tracker filled on non-persistent topics (no-op ack tracker never removes)','do not track on non-persistent'),
26455:('P','RC7','A','buffer leaks/double release on 7 send-failure paths','state and enforce single-owner rule per failure point'),
26594:('L','RC8','A','ack group size check ignored batch-index acks','combined size check'),
26641:('P','RC5','V','follow-up to #26455: failure callback closing producer -> double cleanup; chunk loop continued after failure','centralize failed-op cleanup; re-check cnx/epoch/state in recovery loop'),
26733:('L','RC1','I','connection opened after close was never released (unpooled mode)','releaseConnection in the Closing/Closed branch'),
26661:('L','RC7','I','permit of last chunk lost when chunked message discarded','return permit'),
26814:('L','RC7','I','zero-queue receiveAsync never completed after reconnect (issue from 2022)','count pending async receives under the reconnect lock'),
26658:('L','RC7','I','pendingChunkedMessageUuidQueue never shrank','remove on completion'),
26726:('L','RC7','I','seek boundary filter dropped a message without returning its permit','return permit'),
26909:('L','RC7','V','follow-up to #26726: chunk-id map entry leaked for filtered message','register after filter'),
26084:('P','RC2','A','chunk reassembly state mutated from IO thread and pinned executor unsynchronized (UAF)','one lock for all chunk bookkeeping, callbacks outside lock'),
26550:('L','RC8','A','chunking decided (not performed) on non-persistent topics','guard at decision point'),
27001:('L','RC2','V','follow-up to #26814: permit sent for already cancelled receive','isDone() check'),
21767:('P','RC2','O','forEach+clear+reset on incoming queue raced with enqueue/receive: leaks, UAF, size and permit drift','atomic per-message drain; delete resetIncomingMessageSize; return exact discarded count'),
27026:('L','RC3','I','repl producer paused forever after incompatible schema until unload','retry timer + backoff + generation counter + failed flag'),
23830:('L','RC8','O','interceptor close() never called','closeInterceptors() once-flag'),
21928:('L','RC1','O','acks with group time 0 failed/lost while consumer Connecting','treat Connecting as not-subscribed; queue and flush after subscribe'),
27024:('L','RC3','I','producer left registered when encryption key load failed','close + cleanup on that path'),
15144:('L','RC6','O','zero-queue batch rejection closed before failing the pending receive','reorder via executor'),
27062:('L','RC6','F','regression of #21928: flush ran after FLOW -> acked messages redelivered','move flush before flow'),
27067:('P','RC4','A','partial batch acks survived seek / restored by late write failure','generation counter for ack cleanup, new map per generation'),
20032:('L','RC4','O','epoch bumped during reconnect never reached broker; consumer discarded everything','send redeliver with current epoch after subscribe'),
13280:('L','RC7','O','DLQ kept pooled message the app released','unpooled copy'),
27087:('L','RC6','V','follow-up to #27062: zero-queue permits still sent before acks; lock-order fix for interceptors','move flush again; call interceptors outside lock'),
27081:('P','RC4','F','late failure of a superseded subscribe/create attempt tore down the live connection','per-attempt epoch for consumers, isSupersededAttempt/endAttempt under handler lock'),
27068:('P','RC2','A','receiver queue growth during reconnect double-counted permits','explicit ReceiverQueuePermitPhase enum under dedicated lock'),
27063:('L','RC2','A','child consumer created during pause()/resume() kept stale pause state','start paused, reconcile under pauseMutex after publication'),
27162:('L','RC8','A','reconsumeLaterAsync(Messages) completed before work finished','await all'),
27203:('L','RC3','V','follow-up to #27026: producer left in RegisteringSchema after pending op timed out','reset state + bump generation in failPendingMessages'),
27069:('P','RC2','A','batch DLQ forward acked source after first send; candidates published late','restructure candidate bookkeeping; ack after all sends'),
27160:('L','RC8','A','txn dropped on multi-topics cumulative ack','pass txn'),
27161:('L','RC8','A','custom properties dropped on cumulative reconsumeLater','pass properties'),
27210:('L','RC3','V','follow-up to #27079: retained batch after failed flush got wrong messages; empty child batch stalled','guards on retry path'),
27301:('L','RC6','I','multi-topics redeliver bumped epoch on executor; sync receive() returned stale message','bump epoch before returning; epoch check in internalReceive'),
27146:('L','RC2','I','batch-index ack lost between lookup and clear during concurrent flush','retry loop when bitmap replaced'),
27278:('L','RC7','A','permit lost when multi-topics consumer with listener drops queued messages','return permit in discard path'),
27200:('L','RC6','V','follow-up to #27087: listener/resume permits still preceded acks on reconnect','serialize with subscribe; defer credit'),
27112:('L','RC6','V','follow-up to #27024: creation outcome depended on key-load vs connect order','firstKeyLoad future + timeout flag'),
27211:('L','RC4','A','stale resend task marked producer Ready for a superseded attempt','isSupersededAttempt check at one more site'),
27134:('L','RC3','A','topic watcher stuck Failed after one slow WATCH','keep retrying'),
27399:('L','RC8','F','onAckTimeoutSend missed messages (flaky test root cause)','report all redelivered'),
27300:('P','RC2','I','multi-topics seek of one partition dropped other partitions messages, over-credited permits, duplicate loops','global duringSeek flag -> per-instance seekingConsumers set + consumersPausedForSeek'),
27135:('L','RC3','A','failed child stays in consumers map; pattern never re-subscribes','remove failed children; recheck'),
27478:('L','RC2','A','consumer failed inside constructor before client registered it; leaked','re-check terminal state after add'),
27529:('L','RC2','A','same hang as #25317 on the batched path (state checked before lock)','repeat terminal-state check under lock'),
27566:('L','RC7','F','memory reserved after offer; concurrent receive released first (same line as #25805)','reserve before offer'),
27567:('L','RC7','F','timeout completed callback before releasing memory/permit','release before callback'),
27587:('P','RC4','F','pre-seek messages still in executor hop delivered after #27300 seek completed','per-consumer seekCount generation stamped on each message'),
27597:('L','RC3','F','batchReceive waited forever with partitions paused','resume when batch receive pending'),
27592:('L','RC7','A','seek ByteBuf leaked on 3 error returns','release on each'),
27704:('L','RC7','A','messages dropped by seek check (#27300/#27587) not released','release()'),
27452:('L','RC3','A','partitions whose subscribe failed never retried; close missed in-flight children','track pending topics + publications; closeCompletion'),
27728:('L','RC7','V','messages dropped after close not released (found reviewing #27704)','release()'),
27697:('P','RC4','V','seek selected a child that was replaced; discarded the replacement messages (found testing #27452)','snapshot instances; identity checks; reject replaced child'),
}
N={24059,24071,24102,24184,25287,27111,27630,27387}
out=subprocess.run(['python3','-I',S+'/scripts/chains/fixlist.py']+FILES,capture_output=True,text=True).stdout
rows=[]; seen=set()
for l in out.split('\n'):
    m=re.match(r'(\d{4}-\d\d-\d\d) \w+ #(\d+)\s+\+(\d+)\s*/-(\d+)',l)
    if not m: continue
    rows.append((m.group(1),int(m.group(2)),int(m.group(3)),int(m.group(4))))
cls=collections.Counter(); rc=collections.Counter(); fnd=collections.Counter(); rcp=collections.defaultdict(list)
missing=[]
print('| PR | merged | what broke | how fixed | class | RC | found |'); print('|---|---|---|---|---|---|---|')
for d,n,a,dl in rows:
    seen.add(n)
    if n in N: cls['N']+=1; continue
    if n not in C: missing.append(n); continue
    c,r,f,w,h=C[n]; cls[c]+=1; rc[r]+=1; fnd[f]+=1; rcp[r].append(n)
    print(f'| #{n} | {d} | {w} | {h} | {c} | {r} | {f} |')
print(); print('counts',dict(cls),'total',sum(cls.values()),'rows',len(rows)); print('rc',sorted(rc.items())); print('found',dict(fnd)); print('missing',missing,'extra',set(C)-seen)
for r in sorted(rcp): print(r,' '.join('#%d'%x for x in rcp[r]))
recent=[(d,n) for d,n,_,_ in rows if d>='2026-09-01' and n not in N]
print('since 2026-09:',len(recent), collections.Counter(C[n][2] for d,n in recent), collections.Counter(C[n][0] for d,n in recent))
