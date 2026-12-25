/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.broker.transaction.pendingack.impl;

import com.google.common.annotations.VisibleForTesting;
import io.netty.util.Timer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnOp;
import org.apache.pulsar.broker.transaction.metadata.TxnOpKind;
import org.apache.pulsar.broker.transaction.metadata.TxnState;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.TxnAckGeneration;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.util.CleanupTask;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.apache.pulsar.metadata.api.Stat;

/**
 * {@link PendingAckStore} for {@code segment://} subscriptions that reads truth from the
 * metadata-store transaction layout (PIP-473) rather than from a per-subscription log.
 *
 * <p>Lifecycle:
 * <ul>
 *   <li><b>Ack</b> — {@link #appendIndividualAck} / {@link #appendCumulativeAck} write a
 *       {@link TxnOp} record under {@code /txn/op/<txnId>-<seq>} with
 *       {@code kind=ACK, segment, subscription, ledgerId, entryId, cumulative}, and for an individual ack
 *       also {@code ackSet, generation}. The associated {@code PendingAckHandle} keeps the in-memory state
 *       via the legacy interface.</li>
 *   <li><b>Commit / Abort marks</b> — {@link #appendCommitMark} / {@link #appendAbortMark} are
 *       <b>no-ops</b>. In v5 the TC owns the lifecycle: it CAS-updates the header and publishes
 *       subscription events; this store consumes those events.</li>
 *   <li><b>State transitions</b> — driven by {@code /txn/subscription-events/&lt;seg&gt;:&lt;sub&gt;-*}
 *       sequence events. The events are wake-ups; the truth is the header. On each notification
 *       we re-read headers for every currently-open txn this subscription is involved in and
 *       call {@code PendingAckHandleImpl.commitTxn} / {@code abortTxn} for those that have gone
 *       terminal — then delete the corresponding {@code /txn/op} ack records, those of a committed txn's
 *       individual acks only later, see {@link #MAX_KEPT_RECORDS}. Txns that stay open are
 *       checked periodically too, since the TC sends no event for a txn it finds no ack record of.</li>
 *   <li><b>Recovery</b> (Option C) — on {@link #replayAsync}, subscribe to the event stream,
 *       scan {@code idx:acks-by-segment-subscription} for this {@code (segment, sub)}, group by
 *       {@code txnId}, fetch each header, and seed the in-memory open-txn set; then mark the
 *       handle ready and drain any events that fired during recovery.</li>
 * </ul>
 *
 * <p>Same TOCTOU / unbounded-cache caveats documented on {@code MetadataTransactionBuffer} apply
 * here; see that class's javadoc for the TC ordering contract.
 */
@CustomLog
public class MetadataPendingAckStore implements PendingAckStore {

    /**
     * How often the headers of the transactions that stay open are read again. It is only for the transactions whose
     * event doesn't come, see {@link #checkOpenTxns()}.
     */
    @VisibleForTesting
    static final Duration OPEN_TXN_CHECK_INTERVAL = Duration.ofSeconds(30);

    /**
     * How many records of the individual acks of committed txns are kept at most. The cursor confirms an ack before it
     * is written, so a record that is deleted at once can't restore the ack after a crash. If there are more, the
     * oldest are deleted, and a crash can then undo their acks. Each record names its own message, so the others of the
     * same txn still count.
     *
     * <p>The limit isn't only for the memory: a broker of an older version that takes over deletes the records with a
     * scan of all of them for each txn. With 1,000 records on each of ten segments, that made its Oxia client drop the
     * connection.
     */
    @VisibleForTesting
    static final int MAX_KEPT_RECORDS = 500;
    /** How often it is checked whether the cursor has written the acks of the kept records. */
    @VisibleForTesting
    static final Duration KEPT_RECORDS_CHECK_INTERVAL = Duration.ofSeconds(5);
    private static final Duration MIN_KEEP_DURATION = Duration.ofMinutes(1);
    /**
     * Also for longer flush intervals: by default, the TC deletes the headers of ended txns after 15 minutes, and waits
     * with that while they have records.
     */
    private static final Duration MAX_KEEP_DURATION = Duration.ofMinutes(10);

    private final PersistentSubscription subscription;
    private final TxnMetadataStore txnStore;
    private final Timer timer;
    private final String segmentName;
    private final String subscriptionName;

    private final Object lock = new Object();
    /** Set of txnIdKeys we believe are OPEN — populated on append + recovery, drained by reconcile. */
    private final Set<String> openTxns = new HashSet<>();
    /** The txns that were open at the last {@link #checkOpenTxns()}. Guarded by {@link #lock}. */
    private Set<String> openTxnsAtLastCheck = Set.of();
    /** Whether {@link #checkOpenTxns()} is scheduled. Guarded by {@link #lock}. */
    private boolean openTxnCheckScheduled;
    /** The txns taken out of {@link #openTxns} whose terminal state is being applied to the handle. */
    private final Map<String, CompletableFuture<Void>> applyingTxns = new HashMap<>();
    /**
     * The ack appends in progress, which {@link #closeAsync()} waits for: the ack records of a deleted subscription
     * are deleted once it is closed, and none must land after that. Guarded by {@link #lock}, like the
     * {@link #closed} check of an append. The value is the txnIdKey.
     */
    private final Map<CompletableFuture<Void>, String> appendsInProgress = new HashMap<>();
    /** The outcomes that wait for the last append in progress of their txn. Guarded by {@link #lock}. */
    private final Map<String, PostponedOutcome> postponedOutcomes = new HashMap<>();
    /** The txns with an ack that was confirmed to the client, or found by the recovery. Guarded by {@link #lock}. */
    private final Set<String> txnsWithConfirmedAcks = new HashSet<>();

    /** The ack records of the txns that haven't ended yet, by txnIdKey. Guarded by {@link #lock}. */
    private final Map<String, List<AckRecord>> ackRecords = new HashMap<>();
    /**
     * The individual acks that the load has found, by txnIdKey, until their txn has ended. The handle doesn't know
     * them, so their messages can be delivered again until then. Guarded by {@link #lock}.
     */
    private final Map<String, List<LoadedAck>> loadedAcks = new HashMap<>();
    /** The txns with an append that failed, so that it isn't known which records exist. Guarded by {@link #lock}. */
    private final Set<String> txnsWithFailedAppends = new HashSet<>();
    /** The oldest one is the first. Guarded by {@link #lock}. */
    private final Deque<KeptRecord> keptRecords = new ArrayDeque<>();
    /** Whether {@link #checkKeptRecords()} is scheduled. Guarded by {@link #lock}. */
    private boolean keptRecordsCheckScheduled;
    private final Duration keepDuration;

    private final CompletableFuture<Void> recoveryFuture = new CompletableFuture<>();
    private volatile AutoCloseable eventSubscription;
    private volatile PendingAckHandleImpl handle;
    private volatile ExecutorService handleExecutor;
    private volatile boolean closed;

    /** The future completes once the outcome has been applied. */
    private record PostponedOutcome(TxnState state, CompletableFuture<Void> applied) {
    }

    private record AckRecord(TxnMetadataStore.OpRecord op, long ledgerId, long entryId, boolean cumulative) {
    }

    /** @param ackSet the messages of the batch that are left, null if the whole entry is acknowledged */
    private record LoadedAck(Position position, long[] ackSet, String generation) {
    }

    /**
     * The record of an individual ack of a committed txn, until the cursor has written the ack, or any record that
     * couldn't be deleted.
     */
    private record KeptRecord(AckRecord ack, long deadlineNanos) {
    }

    @VisibleForTesting
    MetadataPendingAckStore(PersistentSubscription subscription, TxnMetadataStore txnStore, Timer timer) {
        this(subscription, txnStore, timer, Duration.ofMinutes(3));
    }

    /** @param keepDuration see {@link #getKeepDuration(int)} */
    public MetadataPendingAckStore(PersistentSubscription subscription, TxnMetadataStore txnStore, Timer timer,
                                   Duration keepDuration) {
        this.keepDuration = keepDuration;
        this.subscription = subscription;
        this.txnStore = txnStore;
        this.timer = timer;
        this.segmentName = subscription.getTopicName();
        this.subscriptionName = subscription.getName();
    }

    /**
     * The time after which the cursor has written an ack, unless its writes fail. The mark-delete position alone
     * doesn't tell it: a message that is never acknowledged holds it back.
     */
    static Duration getKeepDuration(int cursorPositionFlushSeconds) {
        Duration keep = Duration.ofSeconds(3L * cursorPositionFlushSeconds);
        return keep.compareTo(MIN_KEEP_DURATION) < 0 ? MIN_KEEP_DURATION
                : keep.compareTo(MAX_KEEP_DURATION) > 0 ? MAX_KEEP_DURATION : keep;
    }

    // ---- Replay / recovery -------------------------------------------------

    @Override
    public void replayAsync(PendingAckHandleImpl pendingAckHandle, ExecutorService executorService) {
        this.handle = pendingAckHandle;
        this.handleExecutor = executorService;
        try {
            this.eventSubscription = txnStore.subscribeSubscriptionEvents(
                    segmentName, subscriptionName, path -> triggerReconcile());
        } catch (MetadataStoreException e) {
            recoveryFuture.completeExceptionally(e);
            pendingAckHandle.exceptionHandleFuture(e);
            return;
        }

        // Scan all ack op records for this (segment, sub) and seed openTxns from the headers.
        // The store delivers per-entry errors via this scan's returned future as well — recovery
        // still fails loudly via the terminal whenComplete below — but we log here so the cause
        // is captured with the segment/subscription context.
        Set<String> txnIdKeys = ConcurrentHashMap.newKeySet();
        txnStore.listAcksBySegmentSubscription(segmentName, subscriptionName, new ScanConsumer() {
            @Override
            public void onNext(GetResult r) {
                TxnOp op = TxnMetadataStore.fromJson(r.getValue(), TxnOp.class);
                if (op.getKind() != TxnOpKind.ACK) {
                    return;
                }
                String txnIdKey = org.apache.pulsar.broker.transaction.metadata.TxnPaths
                        .txnIdFromOpPath(r.getStat().getPath());
                if (txnIdKey != null) {
                    txnIdKeys.add(txnIdKey);
                    addAckRecord(txnIdKey, op, r.getStat());
                    addLoadedAck(txnIdKey, op);
                }
            }

            @Override
            public void onError(Throwable throwable) {
                log.warn().attr("segment", segmentName).attr("sub", subscriptionName)
                        .exception(throwable).log("PendingAckStore recovery scan errored");
            }

            @Override
            public void onCompleted() {
            }
        })
        .exceptionally(e -> {
            // Oxia's timeout and connection failures come as they are, and the handle only retries this one
            throw new CompletionException(MetadataStoreException.wrap(FutureUtil.unwrapCompletionException(e)));
        })
        .thenCompose(__ -> {
            Map<String, TxnState> endedTxns = new ConcurrentHashMap<>();
            List<CompletableFuture<Void>> reads = new ArrayList<>(txnIdKeys.size());
            for (String txnIdKey : txnIdKeys) {
                reads.add(txnStore.getHeader(txnIdKey).thenAccept(opt -> {
                    TxnState state = opt.map(v -> v.value().getState()).orElse(TxnState.ABORTED);
                    synchronized (lock) {
                        txnsWithConfirmedAcks.add(txnIdKey);
                        trackOpenTxn(txnIdKey);
                    }
                    if (state.isTerminal()) {
                        endedTxns.put(txnIdKey, state);
                    }
                }));
            }
            return FutureUtil.waitForAll(reads).thenApply(ignore -> endedTxns);
        })
        // Before the handle is ready, since a consumer would get the messages again
        .thenCompose(endedTxns -> applyLoadedAcks(endedTxns.keySet().stream()
                .filter(txnIdKey -> endedTxns.get(txnIdKey) == TxnState.COMMITTED).toList())
                // Schedule cleanup — applyTerminal's "remove → applied" gate fires once
                // and processes (handle commit/abort + delete op records).
                .thenRun(() -> endedTxns.forEach(this::applyTerminal)))
        .whenComplete((__, err) -> {
            if (err != null) {
                log.error().attr("segment", segmentName).attr("sub", subscriptionName)
                        .exception(err).log("PendingAckStore recovery failed");
                closeSubscriptionQuietly();
                recoveryFuture.completeExceptionally(err);
                pendingAckHandle.exceptionHandleFuture(err);
                return;
            }
            recoveryFuture.complete(null);
            // Mirror the legacy MLPendingAckStore completion: flip the handle to Ready and
            // complete the handle future — PersistentSubscription.addConsumer blocks on that
            // future, so skipping it hangs every subscribe on a segment topic — then drain any
            // ack requests queued during recovery. Run on the pinned executor so the
            // state-machine transition and the cache drain stay single-threaded. A CleanupTask, so that
            // ExecutorProvider.shutdownNow() runs it instead of discarding it when it is still queued.
            try {
                executorService.execute((CleanupTask) () -> {
                    if (pendingAckHandle.changeToReadyState()) {
                        pendingAckHandle.completeHandleFuture();
                    } else {
                        pendingAckHandle.exceptionHandleFuture(
                                new BrokerServiceException.ServiceUnitNotReadyException(
                                        "Failed to change PendingAckHandle state to Ready"));
                    }
                    pendingAckHandle.handleCacheRequest();
                });
            } catch (RejectedExecutionException e) {
                // The executor was shut down (the broker is closing) after the recovery scan finished. Fail the
                // handle on this thread, otherwise its future and the requests queued during recovery stay pending.
                // A RejectedExecutionException is not retryable in PendingAckHandleImpl#isRetryableException, so
                // this fails the handle for good; a retry would go to the same shut down executor.
                closeSubscriptionQuietly();
                pendingAckHandle.exceptionHandleFuture(e);
            }
            // Drain any events that fired during recovery.
            triggerReconcile();
        });
    }

    // ---- Acks from before the load -----------------------------------------

    /** Cumulative acks aren't restored: one can cover a message that its consumer never got. */
    private void addLoadedAck(String txnIdKey, TxnOp op) {
        if (Boolean.TRUE.equals(op.getCumulative()) || op.getGeneration() == null) {
            return;
        }
        LoadedAck ack = new LoadedAck(PositionFactory.create(op.getLedgerId(), op.getEntryId()), op.getAckSet(),
                op.getGeneration());
        synchronized (lock) {
            loadedAcks.computeIfAbsent(txnIdKey, __ -> new ArrayList<>(1)).add(ack);
        }
    }

    /** Acknowledges the messages of the loaded acks of committed txns. If it fails, it can be called again. */
    private CompletableFuture<Void> applyLoadedAcks(Collection<String> committedTxns) {
        synchronized (lock) {
            if (Collections.disjoint(loadedAcks.keySet(), committedTxns)) {
                return CompletableFuture.completedFuture(null);
            }
        }
        CompletableFuture<Void> applied = new CompletableFuture<>();
        // A reset of the cursor waits for a task that is running there already. A CleanupTask, so that a shutdown runs
        // it, and the load ends
        handleExecutor.execute((CleanupTask) () -> FutureUtil.completeAfter(applied,
                FutureUtil.supplySafely(() -> acknowledgeLoadedAcks(committedTxns))));
        return applied;
    }

    /** Runs on the handle's executor, see {@link TxnAckGeneration.Reset#start}. */
    private CompletableFuture<Void> acknowledgeLoadedAcks(Collection<String> committedTxns) {
        if (subscription.getPendingAckHandle() == null) {
            // The handle starts the load in the subscription's constructor, and retries this exception
            return FutureUtil.failedFuture(new MetadataStoreException("The subscription isn't initialized yet"));
        }
        List<LoadedAck> acks = new ArrayList<>();
        synchronized (lock) {
            if (closed) {
                // The records stay for the next owner of the topic
                return FutureUtil.failedFuture(new IllegalStateException("PendingAckStore is closed"));
            }
            committedTxns.forEach(txnIdKey -> acks.addAll(loadedAcks.getOrDefault(txnIdKey, List.of())));
        }
        Position lastEntry = subscription.getCursor().getManagedLedger().getLastConfirmedEntry();
        Map<String, Boolean> currentGenerations = new HashMap<>();
        // The messages of each entry that are left, none if the whole entry is acknowledged. The parts of a batch are
        // merged, since a cursor without batch index acks only takes whole entries
        Map<Position, BitSet> entries = new TreeMap<>();
        for (LoadedAck ack : acks) {
            if (ack.position().compareTo(lastEntry) <= 0 && currentGenerations.computeIfAbsent(ack.generation(),
                    subscription.getTxnAckGeneration()::isCurrent)) {
                entries.merge(ack.position(), ack.ackSet() == null ? new BitSet() : BitSet.valueOf(ack.ackSet()),
                        (left, other) -> {
                            left.and(other);
                            return left;
                        });
            }
        }
        log.info().attr("segment", segmentName).attr("sub", subscriptionName).attr("txns", committedTxns.size())
                .attr("acks", acks.size()).attr("entries", entries.size())
                .log("Applying the acks that committed transactions had before the load");
        CompletableFuture<Void> acknowledged = entries.isEmpty() ? CompletableFuture.completedFuture(null)
                : subscription.acknowledgeMessageAsync(entries.entrySet().stream()
                        .map(entry -> entry.getValue().isEmpty() ? entry.getKey()
                                : AckSetStateUtil.createPositionWithAckSet(entry.getKey().getLedgerId(),
                                        entry.getKey().getEntryId(), entry.getValue().toLongArray()))
                        .toList(), AckType.Individual, Map.of());
        return acknowledged.thenRun(() -> {
            synchronized (lock) {
                loadedAcks.keySet().removeAll(committedTxns);
            }
        });
    }

    // ---- Ack append --------------------------------------------------------

    @Override
    public CompletableFuture<Void> appendIndividualAck(TxnID txnID,
                                                       List<MutablePair<Position, Integer>> positions) {
        return appendAcks(txnID, positions, false);
    }

    @Override
    public CompletableFuture<Void> appendCumulativeAck(TxnID txnID, Position position) {
        return appendAcks(txnID, Collections.singletonList(MutablePair.of(position, 1)), true);
    }

    private CompletableFuture<Void> appendAcks(TxnID txnID, List<MutablePair<Position, Integer>> positions,
                                               boolean cumulative) {
        CompletableFuture<Void> appended = new CompletableFuture<>();
        String txnIdKey = TxnIds.toKey(txnID);
        synchronized (lock) {
            if (closed) {
                return FutureUtil.failedFuture(new IllegalStateException("PendingAckStore is closed"));
            }
            appendsInProgress.put(appended, txnIdKey);
            // The handle has the acks already, and keeps them if the append fails: the outcome of the txn must reach
            // it in any case.
            trackOpenTxn(txnIdKey);
        }
        // Nothing has checked that the txn is still open: if it isn't, the next check of the open txns applies its
        // outcome to these acks too.
        CompletableFuture<Void> appends = cumulative ? appendAckOps(txnIdKey, positions, true, null)
                : FutureUtil.supplySafely(() -> subscription.getTxnAckGeneration().getOrCreate())
                        .thenCompose(generation -> appendAckOps(txnIdKey, positions, false, generation));
        appends.whenComplete((__, err) -> {
            // Completed while the append still counts as in progress, so that an outcome can't be applied before the
            // completion of the ack is queued on the handle's executor.
            if (err != null) {
                appended.completeExceptionally(err);
            } else {
                appended.complete(null);
            }
            PostponedOutcome postponedOutcome;
            synchronized (lock) {
                appendsInProgress.remove(appended);
                if (err == null) {
                    txnsWithConfirmedAcks.add(txnIdKey);
                } else {
                    txnsWithFailedAppends.add(txnIdKey);
                }
                // Checked in this order, so that the appends are searched only for the few txns that have ended
                postponedOutcome = postponedOutcomes.containsKey(txnIdKey)
                        && !appendsInProgress.containsValue(txnIdKey) ? postponedOutcomes.remove(txnIdKey) : null;
            }
            if (postponedOutcome != null) {
                FutureUtil.completeAfter(postponedOutcome.applied(),
                        applyTerminal(txnIdKey, postponedOutcome.state()));
            }
        });
        return appended;
    }

    /** Append one {@link TxnOp} per position. */
    private CompletableFuture<Void> appendAckOps(String txnIdKey, List<MutablePair<Position, Integer>> positions,
                                                 boolean cumulative, String generation) {
        CompletableFuture<?>[] appends = new CompletableFuture<?>[positions.size()];
        for (int i = 0; i < positions.size(); i++) {
            Position p = positions.get(i).getLeft();
            long[] ackSet = cumulative ? null : AckSetStateUtil.getAckSetArrayOrNull(p);
            TxnOp op = new TxnOp(TxnOpKind.ACK, segmentName, subscriptionName,
                    p.getLedgerId(), p.getEntryId(), cumulative ? Boolean.TRUE : null,
                    ackSet == null || ackSet.length == 0 ? null : ackSet, generation);
            appends[i] = txnStore.appendOp(txnIdKey, op).thenAccept(stat -> addAckRecord(txnIdKey, op, stat));
        }
        return CompletableFuture.allOf(appends);
    }

    private void addAckRecord(String txnIdKey, TxnOp op, Stat stat) {
        AckRecord ack = new AckRecord(new TxnMetadataStore.OpRecord(stat.getPath(), txnIdKey, stat.getVersion()),
                op.getLedgerId(), op.getEntryId(), Boolean.TRUE.equals(op.getCumulative()));
        synchronized (lock) {
            ackRecords.computeIfAbsent(txnIdKey, __ -> new ArrayList<>(1)).add(ack);
        }
    }

    @Override
    public CompletableFuture<Void> appendCommitMark(TxnID txnID, AckType ackType) {
        // No-op for the metadata-driven store: v5 commits are driven by the TC writing the
        // /txn header CAS and publishing the subscription event, not by direct SPI calls.
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<Void> appendAbortMark(TxnID txnID, AckType ackType) {
        // No-op (see appendCommitMark).
        return CompletableFuture.completedFuture(null);
    }

    // ---- Reconcile (event-driven) -----------------------------------------

    private void triggerReconcile() {
        Set<String> snapshot;
        synchronized (lock) {
            snapshot = new HashSet<>(openTxns);
        }
        reconcile(snapshot);
    }

    private void trackOpenTxn(String txnIdKey) {
        synchronized (lock) {
            openTxns.add(txnIdKey);
            scheduleOpenTxnCheck();
        }
    }

    /** The handle then opens a new store, which finds the records too, and doesn't close this one. */
    private boolean hasLoadFailed() {
        return recoveryFuture.isCompletedExceptionally();
    }

    private void scheduleOpenTxnCheck() {
        synchronized (lock) {
            if (closed || openTxnCheckScheduled || openTxns.isEmpty() || hasLoadFailed()) {
                return;
            }
            try {
                timer.newTimeout(__ -> checkOpenTxns(), OPEN_TXN_CHECK_INTERVAL.toMillis(), TimeUnit.MILLISECONDS);
                openTxnCheckScheduled = true;
            } catch (IllegalStateException | RejectedExecutionException e) {
                // The timer is stopped, because the broker is closing
                log.debug().attr("segment", segmentName).attr("sub", subscriptionName).exception(e)
                        .log("Not scheduling the check of the open transactions");
            }
        }
    }

    /**
     * Reads the headers of the txns that were open at the last check already. The TC finds the participants of a txn by
     * their ack records, so no event comes for a txn whose record couldn't be written, or was written after the end of
     * the txn. The acks of such a txn would stay pending. Txns end by their timeout at the latest, so this ends too.
     */
    @VisibleForTesting
    void checkOpenTxns() {
        Set<String> stillOpen;
        synchronized (lock) {
            openTxnCheckScheduled = false;
            stillOpen = new HashSet<>(openTxns);
            stillOpen.retainAll(openTxnsAtLastCheck);
            openTxnsAtLastCheck = Set.copyOf(openTxns);
            scheduleOpenTxnCheck();
        }
        reconcile(stillOpen);
    }

    private void reconcile(Set<String> txnIdKeys) {
        if (txnIdKeys.isEmpty() || closed || !recoveryFuture.isDone() || hasLoadFailed()) {
            return;
        }
        List<CompletableFuture<Void>> reads = new ArrayList<>(txnIdKeys.size());
        for (String txnIdKey : txnIdKeys) {
            reads.add(txnStore.getHeader(txnIdKey).thenAccept(opt -> {
                TxnState state = opt.map(v -> v.value().getState()).orElse(TxnState.ABORTED);
                if (state.isTerminal()) {
                    applyTerminal(txnIdKey, state);
                }
            }));
        }
        FutureUtil.waitForAll(reads).whenComplete((__, err) -> {
            if (err != null) {
                log.warn().attr("segment", segmentName).attr("sub", subscriptionName)
                        .exception(err).log("Reconcile encountered error");
            }
        });
    }

    /**
     * The TC sends the end-txn response once the header is terminal, before the event reaches this store. Until the
     * reconcile has applied it, the handle still holds the txn's acks, which conflict with the acks of the next txn:
     * the handle calls this to apply the txn first when the header is already terminal.
     */
    @Override
    public CompletableFuture<Void> applyIfTerminal(TxnID txnID) {
        String txnIdKey = TxnIds.toKey(txnID);
        synchronized (lock) {
            CompletableFuture<Void> applying = applyingTxns.get(txnIdKey);
            if (applying != null) {
                return applying;
            }
            if (!openTxns.contains(txnIdKey)) {
                return CompletableFuture.completedFuture(null);
            }
        }
        return txnStore.getHeader(txnIdKey).thenCompose(opt -> {
            TxnState state = opt.map(v -> v.value().getState()).orElse(TxnState.ABORTED);
            return state.isTerminal() ? applyTerminal(txnIdKey, state) : CompletableFuture.completedFuture(null);
        });
    }

    /**
     * Apply a terminal state for {@code txnIdKey} — call the handle to advance / clear its state,
     * delete the matching op records, drop from {@link #openTxns}. Idempotent: if the handle
     * doesn't know the txn (already applied / was never on this sub), the calls are inexpensive.
     *
     * <p>While an ack of the txn is being appended, the state is postponed until the append is done, which the
     * metadata store limits by its timeouts. The consumer changes its own pending acks when an ack completes, and an
     * abort that has already released the message would make it remove the entry of the redelivered message. For a
     * commit, it isn't known before whether an ack gets confirmed.
     *
     * @return a future that completes once the handle has applied the state, also if it is postponed, or the one of the
     *         apply in progress if another caller is already applying it
     */
    private CompletableFuture<Void> applyTerminal(String txnIdKey, TxnState state) {
        CompletableFuture<Void> applied = new CompletableFuture<>();
        boolean unconfirmed;
        synchronized (lock) {
            if (closed) {
                // The records stay for the next owner of the topic
                return FutureUtil.failedFuture(new IllegalStateException("PendingAckStore is closed"));
            }
            CompletableFuture<Void> applying = applyingTxns.get(txnIdKey);
            if (applying != null) {
                // If the txn is tracked again meanwhile, it stays tracked for the next check
                return applying;
            }
            if (appendsInProgress.containsValue(txnIdKey)) {
                return postponedOutcomes.computeIfAbsent(txnIdKey,
                        __ -> new PostponedOutcome(state, new CompletableFuture<>())).applied();
            }
            if (!openTxns.remove(txnIdKey)) {
                return CompletableFuture.completedFuture(null);
            }
            unconfirmed = state == TxnState.COMMITTED && !txnsWithConfirmedAcks.contains(txnIdKey);
            applyingTxns.put(txnIdKey, applied);
        }
        TxnID txnID = TxnIds.fromKey(txnIdKey);
        PendingAckHandleImpl h = handle;
        CompletableFuture<Void> handleCall;
        try {
            if (h == null) {
                handleCall = CompletableFuture.completedFuture(null);
            } else if (unconfirmed) {
                // The client got an error for each ack, so it expects the messages again. The records are deleted
                // first: one may exist in spite of the error, and a reload would take it for a committed ack.
                handleCall = deleteRecordsFoundByScan(txnIdKey)
                        .thenCompose(__ -> h.abortTxn(txnID, null, 0L));
            } else if (state == TxnState.COMMITTED) {
                handleCall = applyLoadedAcks(List.of(txnIdKey)).thenCompose(__ -> h.commitTxn(txnID, Map.of(), 0L));
            } else {
                handleCall = h.abortTxn(txnID, null, 0L);
            }
        } catch (Throwable t) {
            // For example, the handle's executor rejects the task: fail this apply like a failed handle call, so
            // the txn is tracked again and the callers waiting for this apply are not left hanging.
            handleCall = FutureUtil.failedFuture(t);
        }
        handleCall.whenComplete((__, err) -> {
            List<AckRecord> records = List.of();
            boolean failedAppends = false;
            synchronized (lock) {
                applyingTxns.remove(txnIdKey);
                if (err == null) {
                    records = Objects.requireNonNullElse(ackRecords.remove(txnIdKey), List.of());
                    failedAppends = txnsWithFailedAppends.remove(txnIdKey);
                    loadedAcks.remove(txnIdKey);
                }
                if (err != null) {
                    // Re-add so a future event or check can retry.
                    trackOpenTxn(txnIdKey);
                } else if (!openTxns.contains(txnIdKey)) {
                    txnsWithConfirmedAcks.remove(txnIdKey);
                }
            }
            if (err != null) {
                log.warn().attr("segment", segmentName).attr("sub", subscriptionName).attr("txn", txnID)
                        .exception(err).log("Handle terminal-callback failed; will retry on next reconcile");
                applied.completeExceptionally(err);
                return;
            }
            applied.complete(null);
            // Successful handle call → clean up the ack op records on disk.
            if (failedAppends) {
                deleteUnknownRecords(txnIdKey);
            } else {
                deleteOrKeepRecords(records, state == TxnState.COMMITTED);
            }
        });
        return applied;
    }

    // ---- Ack record cleanup -------------------------------------------------

    private void deleteUnknownRecords(String txnIdKey) {
        deleteRecordsFoundByScan(txnIdKey)
                .exceptionally(e -> {
                    log.warn().attr("segment", segmentName).attr("sub", subscriptionName).attr("txn", txnIdKey)
                            .exception(e).log("Op-record cleanup failed; will retry on next reconcile");
                    synchronized (lock) {
                        txnsWithFailedAppends.add(txnIdKey);
                        trackOpenTxn(txnIdKey);
                    }
                    return null;
                });
    }

    /**
     * Without the kept records: their acks count, also if the txn got another ack after its end that couldn't be
     * stored.
     */
    private CompletableFuture<Void> deleteRecordsFoundByScan(String txnIdKey) {
        return txnStore.collectAckOpsForSegmentSubscription(segmentName, subscriptionName).thenCompose(ops -> {
            Set<String> kept;
            synchronized (lock) {
                kept = keptRecords.stream().map(record -> record.ack().op().path()).collect(Collectors.toSet());
            }
            return txnStore.deleteOps(ops.stream()
                    .filter(op -> op.txnId().equals(txnIdKey) && !kept.contains(op.path())).toList());
        });
    }

    /** Cumulative acks aren't restored after a reload, so their records are of no use once the txn has ended. */
    private void deleteOrKeepRecords(List<AckRecord> records, boolean committed) {
        if (hasLoadFailed()) {
            return;
        }
        long now = System.nanoTime();
        List<KeptRecord> toDelete = new ArrayList<>();
        List<KeptRecord> toKeep = new ArrayList<>();
        for (AckRecord ack : records) {
            if (committed && !ack.cumulative()) {
                toKeep.add(new KeptRecord(ack, now + keepDuration.toNanos()));
            } else {
                toDelete.add(new KeptRecord(ack, now));
            }
        }
        if (!toKeep.isEmpty()) {
            toDelete.addAll(keepRecords(toKeep));
        }
        deleteKeptRecords(toDelete);
    }

    /** @return the records that have to be deleted because of the limit */
    private List<KeptRecord> keepRecords(List<KeptRecord> records) {
        synchronized (lock) {
            keptRecords.addAll(records);
            List<KeptRecord> tooMany = new ArrayList<>();
            while (keptRecords.size() > MAX_KEPT_RECORDS) {
                tooMany.add(keptRecords.removeFirst());
            }
            scheduleKeptRecordsCheck();
            return tooMany;
        }
    }

    private void scheduleKeptRecordsCheck() {
        synchronized (lock) {
            if (closed || keptRecordsCheckScheduled || keptRecords.isEmpty() || hasLoadFailed()) {
                return;
            }
            try {
                timer.newTimeout(__ -> checkKeptRecords(), KEPT_RECORDS_CHECK_INTERVAL.toMillis(),
                        TimeUnit.MILLISECONDS);
                keptRecordsCheckScheduled = true;
            } catch (IllegalStateException | RejectedExecutionException e) {
                // The timer is stopped, because the broker is closing
                log.debug().attr("segment", segmentName).attr("sub", subscriptionName).exception(e)
                        .log("Not scheduling the check of the kept ack records");
            }
        }
    }

    /** Deletes the records whose acks the cursor has written. The next owner of the topic finds those that are left. */
    @VisibleForTesting
    void checkKeptRecords() {
        Position written = subscription.getCursor().getPersistentMarkDeletedPosition();
        long now = System.nanoTime();
        List<KeptRecord> toDelete = new ArrayList<>();
        synchronized (lock) {
            keptRecordsCheckScheduled = false;
            if (closed || hasLoadFailed()) {
                return;
            }
            keptRecords.removeIf(kept -> {
                boolean delete = kept.deadlineNanos() - now <= 0
                        || written != null && written.compareTo(kept.ack().ledgerId(), kept.ack().entryId()) >= 0;
                if (delete) {
                    toDelete.add(kept);
                }
                return delete;
            });
            scheduleKeptRecordsCheck();
        }
        deleteKeptRecords(toDelete);
    }

    private void deleteKeptRecords(List<KeptRecord> records) {
        if (records.isEmpty()) {
            return;
        }
        txnStore.deleteOps(records.stream().map(kept -> kept.ack().op()).toList()).exceptionally(e -> {
            log.warn().attr("segment", segmentName).attr("sub", subscriptionName).attr("records", records.size())
                    .exception(e).log("Failed to delete ack records of ended transactions; will retry");
            synchronized (lock) {
                // The next check tries again, whatever the reason to delete them was
                records.forEach(kept -> keptRecords.addFirst(new KeptRecord(kept.ack(), System.nanoTime())));
                scheduleKeptRecordsCheck();
            }
            return null;
        });
    }

    // ---- Close -------------------------------------------------------------

    /**
     * Completes once the ack appends in progress are done; no append starts after it is called, and no outcome of a
     * txn is applied. A failed append fails the ack it was for, not the close.
     */
    @Override
    public CompletableFuture<Void> closeAsync() {
        CompletableFuture<?>[] inProgress;
        synchronized (lock) {
            closed = true;
            inProgress = appendsInProgress.keySet().toArray(new CompletableFuture<?>[0]);
        }
        closeSubscriptionQuietly();
        return CompletableFuture.allOf(inProgress).exceptionally(__ -> null);
    }

    private void closeSubscriptionQuietly() {
        AutoCloseable h = eventSubscription;
        if (h == null) {
            return;
        }
        eventSubscription = null;
        try {
            h.close();
        } catch (Throwable t) {
            log.warn().attr("segment", segmentName).attr("sub", subscriptionName).exception(t)
                    .log("Failed to close event subscription");
        }
    }

    // ---- Test seams --------------------------------------------------------

    /** @return future that completes when initial recovery has finished. Intended for tests. */
    public CompletableFuture<Void> recoveryFuture() {
        return recoveryFuture;
    }
}
