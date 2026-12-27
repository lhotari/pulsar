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
package org.apache.pulsar.broker.transaction.buffer.impl;

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.PublishTrace;
import org.apache.bookkeeper.mledger.PublishTrace.Stage;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.Topic.PublishContext;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.buffer.AbortedTxnProcessor;
import org.apache.pulsar.broker.transaction.buffer.TransactionBuffer;
import org.apache.pulsar.broker.transaction.buffer.TransactionBufferReader;
import org.apache.pulsar.broker.transaction.buffer.TransactionMeta;
import org.apache.pulsar.broker.transaction.metadata.AbortedTxnRecord;
import org.apache.pulsar.broker.transaction.metadata.SegmentWatermark;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore.OpRecord;
import org.apache.pulsar.broker.transaction.metadata.TxnOp;
import org.apache.pulsar.broker.transaction.metadata.TxnOpKind;
import org.apache.pulsar.broker.transaction.metadata.TxnPaths;
import org.apache.pulsar.broker.transaction.metadata.TxnState;
import org.apache.pulsar.broker.transaction.metadata.Versioned;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.policies.data.TransactionBufferStats;
import org.apache.pulsar.common.policies.data.TransactionInBufferStats;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.Runnables;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.apache.pulsar.metadata.api.Stat;

/**
 * {@link TransactionBuffer} for {@code segment://} topics that reads truth from the
 * metadata-store transaction layout (PIP-473).
 *
 * <p><b>Publish-path ordering.</b> {@link #appendBufferToTxn} writes the {@code /txn/op} record
 * <em>before</em> the managed-ledger append. This eliminates the orphan class — a crash between
 * the two writes leaves either (a) no entry and no op record, or (b) an op record with no entry
 * (TC times out → ABORTED → cleanup). There's never a ledger entry with no op record. The invariant
 * <i>every transactional entry in the segment has a corresponding {@code /txn/op} record at the
 * time of append</i> lets recovery scan {@code /txn/op} authoritatively without segment-replay.
 * The op records of concurrent appends can be written in any order, but their entries go to the
 * ledger in publish order, so that publishes are acknowledged in the order they were made: a
 * producer acknowledged out of order drops its connection and re-sends its pending messages. For
 * the same reason, a non-transactional publish made while appends are pending goes to the ledger
 * after their entries (see {@link #addEntryInPublishOrder}).
 *
 * <p><b>Durable visibility state.</b> The TB persists a per-segment
 * {@code /txn/segment-state/<segment>/watermark} record (the resolved-below mark) plus one
 * {@code aborted/<txnId>} record per aborted txn with still-readable data. Together they let
 * {@link #isTxnAborted} answer correctly for as long as the data is in the segment ML, even after
 * the original {@code /txn/id/<txnId>} headers have been GC'd. The aborted records carry the txn's
 * max position via a secondary index so the TB can range-delete them when the segment ML trims its
 * older data.
 *
 * <p><b>Recovery.</b> Load the durable watermark; scan {@code /txn/op} for this segment to discover any
 * txns still open at the time of the previous shutdown (their first positions aren't known — the
 * in-memory watermark stays pinned at the durable value until they resolve, or below the whole segment
 * when there is no durable value); load the aborted set, last because the previous owner may still be
 * storing outcomes. The buffer subscribes to the segment-event stream before all this. Nothing is
 * readable, and no watermark is stored, before all of those txns
 * are known. The broker makes a segment available only once its recovery succeeded.
 *
 * <p><b>Two owners.</b> A broker that lost its metadata session can go on with a segment that another broker has
 * taken over, and apply the outcome of a txn first. It doesn't know the entries of the new owner, so the position in
 * its aborted record can be too low. The op records of the new owner have to stay until the new owner, or the one
 * after it, has stored the outcome: a buffer deletes only the op records that it has written or found in its recovery.
 * The segment can also be taken over after this buffer's ledger was opened and before its recovery has read the op
 * records. Those of the new owner could then be among them, so the recovery fails (see
 * {@link #checkLedgerNotTakenOver}).
 *
 * <p><b>TC ordering contract.</b> There is a TOCTOU window between the header authorization read
 * and the {@code /txn/op} write: the TC may flip the header (commit or abort) in between. The op
 * record still lands. On commit that's harmless. On abort, the subsequent segment-event delivery
 * marks the txn ABORTED and the per-txn aborted record is written before the op record is deleted,
 * so {@link #isTxnAborted} filters subsequent reads. This relies on the TC publishing the segment
 * event <em>after</em> the header CAS. The TC only sends the event to segments with an op record of the
 * txn, so after the txn's first op record on this segment the TB reads the header once more (see
 * {@link #checkEndAfterFirstOp}).
 */
@CustomLog
public class MetadataTransactionBuffer implements TransactionBuffer {

    /**
     * How often the txn that holds the readers back is checked, see {@link #checkHoldingTxn()}. Shorter than the check
     * of the pending acks in {@code MetadataPendingAckStore}: a missed outcome hides all later messages here.
     */
    @VisibleForTesting
    static final Duration HOLDING_TXN_CHECK_INTERVAL = Duration.ofSeconds(10);

    /** The most txns whose outcomes are stored together, and the most op records deleted with them. */
    @VisibleForTesting
    static final int MAX_OUTCOMES_STORED_TOGETHER = 100;
    /** A txn with more op records is stored alone. */
    @VisibleForTesting
    static final int MAX_OP_RECORDS_DELETED_TOGETHER = 1_000;
    /**
     * The pause before failed outcomes are stored again. There is one pause for all that failed. It doubles with each
     * failure of the one that has failed most often, up to the maximum. Outcomes that haven't failed don't wait.
     */
    private static final Duration FIRST_STORE_RETRY = Duration.ofSeconds(1);
    private static final Duration MAX_STORE_RETRY = Duration.ofMinutes(1);

    private final PersistentTopic topic;
    private final ManagedLedger ledger;
    private final TxnMetadataStore txnStore;
    private final String segmentName;
    private final TopicTransactionBuffer.MaxReadPositionCallBack maxReadPositionCallBack;

    private volatile long recoveryEndNs;
    private final CompletableFuture<Void> recoveryFuture = new CompletableFuture<>();
    private volatile AutoCloseable subscription;
    private volatile boolean closed;
    /**
     * Set once the segment topic is being deleted: its durable state is deleted after the topic, so the
     * buffer stops updating it (see {@link #clearSnapshotAndClose()}).
     */
    private volatile boolean deleted;

    private final boolean legacyAppend = TransactionBufferTrace.usesLegacyAppend(getClass(),
            MetadataTransactionBuffer.class);
    /**
     * Guards mutable state below. The topic isn't called with it held: the topic takes its own monitor, and
     * calls {@link #getMaxReadPosition} with that held.
     */
    private final Object lock = new Object();

    /** In-memory per-txn state for txns this segment is involved in. */
    private final Map<String, TxnEntry> txns = new HashMap<>();

    /** Aborted-txn set hydrated from durable state at recovery, updated on abort-apply. */
    private final Set<String> abortedTxns = new HashSet<>();

    /**
     * Aborted txns whose aborted record this buffer still has to store, with the number of applies that will store it:
     * 0 between the recovery and its apply. A record with a lower position, of a previous owner or of another apply,
     * must not be pruned meanwhile. The txn stays here until its record is stored, or until the segment is loaded again
     * if this buffer gives it up, which at worst keeps a record longer than needed.
     */
    private final Map<String, Integer> abortsToStore = new HashMap<>();

    /** Txns whose aborted record is being pruned. An abort that is added meanwhile removes the txn from here. */
    private final Set<String> abortsBeingPruned = new HashSet<>();

    /** Count of OPEN txns we discovered at recovery whose first position we don't know. */
    private int recoveryDiscoveredOpen;

    /** The next {@link #checkHoldingTxn()}, or null if none is scheduled. Guarded by {@link #lock}. */
    private ScheduledFuture<?> holdingTxnCheck;
    /** Whether a {@link #checkHoldingTxn()} is reading headers. Guarded by {@link #lock}. */
    private boolean holdingTxnCheckRunning;
    /** The txn that held the readers back at the last {@link #checkHoldingTxn()}. Guarded by {@link #lock}. */
    private TxnEntry holdingTxnAtLastCheck;

    /** Durable watermark, mirrored in memory. May be null on a fresh segment. */
    private SegmentWatermark watermark;
    /** Version of the durable watermark record; -1 if it doesn't exist yet. */
    private long watermarkVersion = -1L;

    /** Whether recovery found all the txns of the segment. Guarded by {@link #lock}. */
    private boolean recovered;

    /**
     * Current maxReadPosition. {@link PositionFactory#EARLIEST} until recovery ends. Then, while
     * recovery-discovered opens exist, it's the watermark that recovery found, and stays
     * {@link PositionFactory#EARLIEST} when there was none.
     */
    private Position maxReadPosition = PositionFactory.EARLIEST;

    /**
     * Serialised chain for watermark-persist + op-record-cleanup. Storing outcomes is enqueued on the
     * tail (see {@link #enqueueStateUpdate}) so we never have two in-flight watermark CASes racing.
     */
    private CompletableFuture<Void> stateTail = CompletableFuture.completedFuture(null);

    /**
     * Applied outcomes that wait to be stored. {@link #storeOutcomes} takes several of them at a time, so that a
     * segment keeps up with more txns than the metadata store has round trips for. Guarded by {@link #lock}.
     */
    private final ArrayDeque<EndedTxn> outcomesToStore = new ArrayDeque<>();
    /** Whether a {@link #storeOutcomes} is enqueued or running. Its end enqueues the next. Guarded by {@link #lock}. */
    private boolean storingOutcomes;
    /** Outcomes that couldn't be stored, until {@link #storeFailedOutcomesAgain}. Guarded by {@link #lock}. */
    private final List<EndedTxn> failedOutcomes = new ArrayList<>();
    /** The next {@link #storeFailedOutcomesAgain}, or null if none is scheduled. Guarded by {@link #lock}. */
    private ScheduledFuture<?> failedOutcomesRetry;

    /**
     * Publishes waiting to be handed to the managed ledger, in publish order: the entry of an
     * {@link #appendBufferToTxn} goes once its op record is written and the publishes before it were
     * handed over, unless its txn was resolved meanwhile (see {@link #appendToLedgerIfOpen}).
     * Non-transactional entries published while it's not empty join it (see
     * {@link #addEntryInPublishOrder}). A publish is queued under {@link #lock} before any metadata
     * call, which may complete or reenter inline, and handed over outside it by
     * {@link #handOverPendingPublishes}. Guarded by {@link #lock}.
     */
    private final ArrayDeque<PendingPublish> pendingPublishes = new ArrayDeque<>();

    /**
     * Whether a thread is in {@link #handOverPendingPublishes}. The publishes queued or made ready
     * meanwhile are left to it, so a burst is handed over in a loop rather than with one nested call
     * per publish. Guarded by {@link #lock}.
     */
    private boolean handingOver;

    /**
     * Failures of appends that the ledger reported while this thread held {@link #lock}. When the ledger's
     * executor rejects an append, the ledger also fails the ones queued before it, in the thread that submits
     * the rejected one. Their callbacks call the topic, so they run once the lock is released. Guarded by
     * {@link #lock}.
     */
    private final ArrayDeque<Runnable> deferredFailures = new ArrayDeque<>();

    /** The callback of the last non-transactional publish, which is the topic for all of them. */
    private volatile PlainPublishCallback plainPublishCallback;

    /** A retryable pre-ledger failure retires this topic generation before a higher sequence can land. */
    private Throwable publishFailure;

    private final LongAdder committedCount = new LongAdder();
    private final LongAdder abortedCount = new LongAdder();

    /** Periodic task that range-deletes aborted-txn records once the segment ML trims past them. */
    private final ScheduledFuture<?> abortedGcTask;
    /** Guards against a new GC cycle starting while the previous async one is still in flight. */
    private final AtomicBoolean gcRunning = new AtomicBoolean(false);

    public MetadataTransactionBuffer(PersistentTopic topic, TxnMetadataStore txnStore) {
        this.topic = topic;
        this.ledger = topic.getManagedLedger();
        this.txnStore = txnStore;
        this.segmentName = topic.getName();
        this.maxReadPositionCallBack = topic.getMaxReadPositionCallBack();
        recover();
        this.abortedGcTask = scheduleAbortedGc();
    }

    /**
     * Schedule the periodic aborted-record GC on the broker executor. Returns {@code null} when no
     * executor is reachable (e.g. a unit test with a mocked topic); such callers drive
     * {@link #pruneTrimmedAbortedTxns()} directly.
     */
    private ScheduledFuture<?> scheduleAbortedGc() {
        ScheduledExecutorService executor = brokerExecutor();
        if (executor == null) {
            return null;
        }
        long intervalSeconds = Math.max(1, topic.getBrokerService().getPulsar().getConfiguration()
                .getTransactionCoordinatorScalableTopicsGcIntervalSeconds());
        long intervalMs = TimeUnit.SECONDS.toMillis(intervalSeconds);
        // Wrap in catchingAndLoggingThrowables so an unexpected RuntimeException doesn't cancel the
        // fixed-delay schedule. The gcRunning guard skips a cycle while the previous async sweep is
        // still in flight (slow metadata store) rather than overlapping sweeps.
        return executor.scheduleWithFixedDelay(Runnables.catchingAndLoggingThrowables(() -> {
            if (closed || !gcRunning.compareAndSet(false, true)) {
                return;
            }
            CompletableFuture<Void> sweep;
            try {
                sweep = pruneTrimmedAbortedTxns();
            } catch (Throwable t) {
                gcRunning.set(false);
                throw t;
            }
            sweep.whenComplete((__, ex) -> {
                gcRunning.set(false);
                if (ex != null) {
                    log.warn().attr("segment", segmentName).exception(ex)
                            .log("Aborted-txn GC sweep failed; will retry next cycle");
                }
            });
        }), intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    private ScheduledExecutorService brokerExecutor() {
        try {
            if (topic.getBrokerService() != null && topic.getBrokerService().getPulsar() != null) {
                return topic.getBrokerService().getPulsar().getExecutor();
            }
        } catch (Throwable t) {
            // Mocked topic in unit tests — no broker executor; GC is driven directly.
        }
        return null;
    }

    // ---- Recovery ----------------------------------------------------------

    private void recover() {
        AutoCloseable handle;
        try {
            handle = txnStore.subscribeSegmentEvents(segmentName, path -> triggerReconcile());
        } catch (MetadataStoreException e) {
            recoveryFuture.completeExceptionally(e);
            return;
        }
        subscription = handle;
        boolean sealed = ledger.isTerminated();

        // 1. Load durable watermark.
        CompletableFuture<Void> watermarkLoad = txnStore.getSegmentWatermark(segmentName)
                .thenAccept(opt -> {
                    if (opt.isPresent()) {
                        synchronized (lock) {
                            watermark = opt.get().value();
                            watermarkVersion = opt.get().version();
                        }
                    }
                });

        // The previous owner may still be storing the outcome of a txn: the aborted record, then the delete of
        // the op records. So read in the opposite order: if the op records are gone already, the aborted scan
        // that comes after finds the abort.

        // 2. Scan /txn/op for this segment to discover txns that were open at last shutdown.
        Map<String, List<OpRecord>> writeOpsByTxn = new ConcurrentHashMap<>();
        CompletableFuture<Void> opsLoad = watermarkLoad.thenCompose(__ ->
                txnStore.listWritesBySegment(segmentName, new ScanConsumer() {
                    @Override
                    public void onNext(GetResult r) {
                        String txnIdKey = TxnPaths.txnIdFromOpPath(r.getStat().getPath());
                        // The scan doesn't have to filter by the segment itself, and these records are deleted later
                        // One that can't be read fails the load: without it, an aborted txn could stay unknown
                        if (txnIdKey != null && isWriteOpOfThisSegment(r)) {
                            writeOpsByTxn.computeIfAbsent(txnIdKey,
                                            key -> Collections.synchronizedList(new ArrayList<>()))
                                    .add(new OpRecord(r.getStat().getPath(), txnIdKey, r.getStat().getVersion()));
                        }
                    }

                    @Override
                    public void onError(Throwable throwable) {
                        log.warn().attr("segment", segmentName).exception(throwable)
                                .log("Op-scan errored during recovery");
                    }

                    @Override
                    public void onCompleted() {
                    }
                }));

        // Nobody can append to a segment that is sealed already
        CompletableFuture<Void> ownerCheck = opsLoad.thenCompose(__ -> writeOpsByTxn.isEmpty() || sealed
                ? CompletableFuture.completedFuture(null) : checkLedgerNotTakenOver());

        // 3. For each discovered txn, fetch its header and seed the in-memory state.
        Map<String, TxnState> terminalTxns = new ConcurrentHashMap<>();
        CompletableFuture<Void> headersLoad = ownerCheck.thenCompose(__ -> {
            List<CompletableFuture<Void>> reads = new ArrayList<>();
            writeOpsByTxn.forEach((txnIdKey, opRecords) -> reads.add(readStateUnlessApplied(txnIdKey)
                    .thenAccept(state -> state.ifPresent(s ->
                            addRecoveredTxn(txnIdKey, s, opRecords, terminalTxns)))));
            return FutureUtil.waitForAll(reads);
        });

        // 4. Load the aborted-txn set (scan by segment-scoped index range).
        CompletableFuture<Void> abortedLoad = headersLoad.thenCompose(__ ->
                txnStore.scanAbortedTxns(segmentName,
                        TxnPaths.abortedByPositionSegmentLowerBound(segmentName),
                        TxnPaths.abortedByPositionSegmentUpperBound(segmentName),
                        new ScanConsumer() {
                            @Override
                            public void onNext(GetResult r) {
                                String txnIdKey = TxnPaths.txnIdFromAbortedPath(r.getStat().getPath());
                                if (txnIdKey != null) {
                                    synchronized (lock) {
                                        abortedTxns.add(txnIdKey);
                                    }
                                }
                            }

                            @Override
                            public void onError(Throwable throwable) {
                                log.warn().attr("segment", segmentName).exception(throwable)
                                        .log("Aborted-txn scan errored during recovery");
                            }

                            @Override
                            public void onCompleted() {
                            }
                        }));

        abortedLoad.thenAccept(__ -> {
            Position readable;
            synchronized (lock) {
                recovered = true;
                if (watermark != null) {
                    maxReadPosition = PositionFactory.create(watermark.ledgerId(), watermark.entryId());
                }
                recomputeMaxReadPositionLocked();
                readable = maxReadPosition;
                if (recoveryDiscoveredOpen > 0) {
                    scheduleHoldingTxnCheckLocked();
                }
            }
            if (!readable.equals(PositionFactory.EARLIEST)) {
                maxReadPositionAdvanced(readable);
                resetLastDispatchablePosition();
            }
            // Terminal txns with leftover /txn/op records still need their outcome stored and the
            // records cleaned up. That stores the watermark, so it can only start now that all open txns
            // are known.
            terminalTxns.forEach((txnIdKey, state) -> applyOutcome(txnIdKey, state, null));
        })
        .whenComplete((__, err) -> {
            if (err != null) {
                log.error().attr("segment", segmentName).exception(err).log("TB recovery failed");
                closeSubscriptionQuietly();
                recoveryFuture.completeExceptionally(err);
                return;
            }
            recoveryEndNs = System.nanoTime();
            recoveryFuture.complete(null);
            // Drain any events that fired between subscribe and now.
            triggerReconcile();
        });
    }

    /**
     * Fails if another broker has opened the ledger since this one did. Opening it stores the list of ledgers before
     * the new owner can write an op record. So if the metadata still has the version that this ledger knows, no op
     * record read before this is one of a new owner.
     *
     * <p>Storing the unchanged properties compares the version, and excludes the ledger's own updates meanwhile. On a
     * conflict it fences the ledger. The recovery has to fail with that exception: by it, the broker knows that it has
     * to look its ownership up again before it loads the segment once more.
     */
    private CompletableFuture<Void> checkLedgerNotTakenOver() {
        CompletableFuture<Void> checked = new CompletableFuture<>();
        ledger.asyncSetProperties(Map.of(), new AsyncCallbacks.UpdatePropertiesCallback() {
            @Override
            public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                checked.complete(null);
            }

            @Override
            public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                checked.completeExceptionally(exception);
            }
        }, null);
        return checked;
    }

    /**
     * The state of a txn that had op records on this segment, or empty if the previous owner applied its outcome
     * and the header is deleted. The coordinator deletes a header only when the txn has no op records left, so a
     * missing header alone doesn't tell the outcome: if the op records are gone too, the aborted records do.
     */
    private CompletableFuture<Optional<TxnState>> readStateUnlessApplied(String txnIdKey) {
        return txnStore.getHeader(txnIdKey).thenCompose(header -> {
            if (header.isPresent()) {
                return CompletableFuture.completedFuture(Optional.of(header.get().value().getState()));
            }
            // An op record that is still there was written after the header was deleted, long after the txn ended.
            return hasWriteOps(txnIdKey).thenApply(exists ->
                    exists ? Optional.of(TxnState.ABORTED) : Optional.<TxnState>empty());
        });
    }

    /**
     * The state of a txn that is open in this buffer. A previous owner that hasn't noticed the takeover can still
     * apply the outcome, and without op records the coordinator then doesn't announce it here.
     */
    private CompletableFuture<StateOfOpenTxn> readStateOfOpenTxn(String txnIdKey, TxnEntry entry) {
        int opRecordsBefore;
        synchronized (lock) {
            opRecordsBefore = entry.opRecords.size();
        }
        return readStateUnlessApplied(txnIdKey).thenCompose(state -> state.isPresent()
                ? CompletableFuture.completedFuture(new StateOfOpenTxn(entry, state.get(), false, opRecordsBefore))
                : txnStore.getAbortedTxn(segmentName, txnIdKey).thenApply(aborted -> aborted.isPresent()
                        ? new StateOfOpenTxn(entry, TxnState.ABORTED, false, opRecordsBefore)
                        : new StateOfOpenTxn(entry, TxnState.COMMITTED, true, opRecordsBefore)));
    }

    /**
     * What {@link #readStateOfOpenTxn} found.
     *
     * @param nothingFound the txn is taken for committed because no record of it was found
     * @param opRecordsBefore the number of the entry's op records before the read. It only grows while the txn is open
     */
    private record StateOfOpenTxn(TxnEntry entry, TxnState state, boolean nothingFound, int opRecordsBefore) {

        /**
         * Whether this buffer has written an op record of the txn since the read began: it has accepted another
         * message then, and the txn can be an aborted one. The next read finds that op record without a header, and
         * takes the txn for aborted. That is a choice, since nothing tells the outcome any more: a client goes on
         * with a txn that timed out rather than with one that it has committed. Called under {@link #lock}.
         */
        boolean isOutdated() {
            return nothingFound && entry.opRecords.size() != opRecordsBefore;
        }
    }

    private CompletableFuture<Boolean> hasWriteOps(String txnIdKey) {
        AtomicBoolean found = new AtomicBoolean();
        return txnStore.listOpsByTxn(txnIdKey, new ScanConsumer() {
            @Override
            public void onNext(GetResult r) {
                if (isWriteOpOfThisSegment(r)) {
                    found.set(true);
                }
            }

            @Override
            public void onError(Throwable throwable) {
                log.warn().attr("segment", segmentName).attr("txnId", txnIdKey).exception(throwable)
                        .log("Op-scan of a txn errored");
            }

            @Override
            public void onCompleted() {
            }
        }).thenApply(__ -> found.get());
    }

    private boolean isWriteOpOfThisSegment(GetResult opRecord) {
        TxnOp op = TxnMetadataStore.fromJson(opRecord.getValue(), TxnOp.class);
        return op.getKind() == TxnOpKind.WRITE && segmentName.equals(op.getSegment());
    }

    private void addRecoveredTxn(String txnIdKey, TxnState state, List<OpRecord> opRecords,
                                 Map<String, TxnState> terminalTxns) {
        synchronized (lock) {
            TxnEntry entry = new TxnEntry(state);
            entry.opRecords.addAll(opRecords);
            if (state == TxnState.OPEN) {
                entry.recoveryDiscovered = true;
                // Its header was read after its op records
                entry.opStored = true;
                entry.endChecked = true;
                recoveryDiscoveredOpen++;
            } else if (state == TxnState.ABORTED) {
                // Hydrate the aborted set now, under the lock, so isTxnAborted is correct the
                // instant recovery ends. The outcomes are applied only after the topic got to know
                // the first maxReadPosition, leaving a window in which the txn's data — which isn't
                // watermark-pinned, since ABORTED entries don't set recoveryDiscovered — would read
                // as visible. add() is idempotent with
                // applyOutcome's aborted-set update.
                addAbortToStoreLocked(txnIdKey, 0);
            }
            txns.put(txnIdKey, entry);
        }
        if (state.isTerminal()) {
            terminalTxns.put(txnIdKey, state);
        }
    }

    // ---- Publish path ------------------------------------------------------

    @Override
    public CompletableFuture<Position> appendBufferToTxn(TxnID txnId, long sequenceId, ByteBuf buffer) {
        return append(txnId, sequenceId, buffer, null);
    }

    @Override
    public String publishTracePath() {
        return legacyAppend ? "custom_txn" : "topic_v5_txn";
    }

    @Override
    public CompletableFuture<Position> appendBufferToTxn(TxnID txnId, long sequenceId, ByteBuf buffer,
                                                         PublishContext context) {
        if (legacyAppend) {
            return TransactionBuffer.super.appendBufferToTxn(txnId, sequenceId, buffer, context);
        }
        return append(txnId, sequenceId, buffer, context);
    }

    private CompletableFuture<Position> append(TxnID txnId, long sequenceId, ByteBuf buffer, PublishContext context) {
        PublishTrace trace = PublishTrace.from(context);
        if (trace != null) {
            trace.path(publishTracePath());
        }
        buffer.retain();
        String txnIdKey = TxnIds.toKey(txnId);
        TxnAppend append = new TxnAppend(txnId, txnIdKey, buffer, context);
        // Before the entry can go to the ledger, so that the positions are tracked in the ledger's order: a later
        // entry's position known without this one's would let maxReadPosition move over this entry
        CompletableFuture<Position> published = append.result.whenComplete((position, failure) -> {
                    long start = PublishTrace.now(trace);
                    ledgerAppendCompleted(append, position, failure);
                    if (failure == null) {
                        PublishTrace.finish(trace, Stage.TRANSACTION_BUFFER_TRACK_POSITION, start);
                    }
                })
                .whenComplete((p, ex) -> buffer.release());
        long lockStart = PublishTrace.now(trace);
        synchronized (lock) {
            PublishTrace.finish(trace, Stage.TRANSACTION_BUFFER_LOCK_WAIT, lockStart);
            append.enqueued = PublishTrace.now(trace);
            pendingPublishes.add(append);
        }
        // Queue the append before invoking metadata code, which may complete or reenter inline.
        long recoveryWait = PublishTrace.now(trace);
        recoveryFuture.thenCompose(__ -> {
            if (trace != null && recoveryEndNs > recoveryWait) {
                trace.interval(Stage.TRANSACTION_BUFFER_RECOVERY_WAIT, recoveryWait, recoveryEndNs);
            }
            return writeOpRecord(append);
        })
                .whenComplete((opRecord, opWriteFailure) -> {
                    append.opWriteCompleted(opRecord, opWriteFailure);
                    if (opWriteFailure == null) {
                        checkEndAfterFirstOp(append);
                    }
                });
        return published;
    }

    /**
     * The txn can end between the read of its header and the write of its first op record here. The TC then finds no
     * op record of this segment and doesn't announce the outcome, so look for it once such a record is written: a txn
     * that is still open then is announced when it ends. The publish doesn't wait for this.
     */
    private void checkEndAfterFirstOp(TxnAppend append) {
        String txnIdKey = append.txnIdKey;
        TxnEntry entry;
        synchronized (lock) {
            entry = append.entry;
            if (closed || entry.state != TxnState.OPEN) {
                return;
            }
            entry.opStored = true;
            if (entry.endChecked) {
                return;
            }
            entry.endChecked = true;
        }
        readStateOfOpenTxn(txnIdKey, entry).whenComplete((read, err) -> {
            if (err != null) {
                log.warn().attr("segment", segmentName).attr("txnId", txnIdKey).exception(err)
                        .log("Checking whether a transaction ended failed; its next append retries it");
                synchronized (lock) {
                    entry.endChecked = false;
                }
            } else if (read.state().isTerminal()) {
                applyOutcome(txnIdKey, read.state(), read);
            }
        });
    }

    /**
     * Hand the queued publishes over in publish order, as long as the one at the head is ready or the
     * publish generation failed. Only one thread does so at a time, in a loop, outside {@link #lock}:
     * the publishes queued or made ready meanwhile, including by the callbacks it runs, are left to
     * it, so the stack doesn't grow with the queue.
     */
    private void handOverPendingPublishes() {
        synchronized (lock) {
            if (handingOver) {
                return;
            }
            handingOver = true;
        }
        while (true) {
            PendingPublish next;
            Throwable failure;
            synchronized (lock) {
                next = pendingPublishes.peek();
                failure = next == null ? null : currentPublishFailure();
                if (next == null || (failure == null && !next.isReady())) {
                    handingOver = false;
                    return;
                }
                pendingPublishes.poll();
                next.dequeued();
            }
            try {
                next.handOver(failure);
            } catch (Throwable t) {
                // Only this publish fails: the ones behind it still go to the ledger.
                log.warn().attr("segment", segmentName).exception(t).log("Failed to hand a publish over");
            }
        }
    }

    /** A publish queued in {@link #pendingPublishes}. */
    private interface PendingPublish {

        /** Whether it can go once the publishes before it went. Called under {@link #lock}. */
        boolean isReady();

        void dequeued();

        /** Hand it to the ledger, or fail it with {@code failure} when set. Called outside {@link #lock}. */
        void handOver(Throwable failure);
    }

    /** The entry of an {@link #appendBufferToTxn}: it's ready once its op record write completed. */
    private final class TxnAppend implements PendingPublish {
        private final TxnID txnId;
        private final String txnIdKey;
        private final ByteBuf buffer;
        private final CompletableFuture<Position> result = new CompletableFuture<>();
        /** The txn's entry, once the append went to the ledger. Guarded by {@link #lock}. */
        private TxnEntry appendedTo;
        /** Whether the call that hands it to the ledger threw: the ledger didn't get it. Guarded by {@link #lock}. */
        private boolean rejected;
        /** Set under {@link #lock} before it's ready, and not changed after. */
        private boolean opWriteDone;
        private Throwable opWriteFailure;
        /** The txn's entry that the op record was written for. Set under {@link #lock} before the write. */
        private TxnEntry entry;

        private final PublishContext context;
        private final PublishTrace trace;
        private long enqueued;

        @Override
        public void dequeued() {
            PublishTrace.finish(trace, Stage.TRANSACTION_BUFFER_PUBLISH_QUEUE, enqueued);
        }

        TxnAppend(TxnID txnId, String txnIdKey, ByteBuf buffer, PublishContext context) {
            this.context = context;
            this.trace = PublishTrace.from(context);
            this.txnId = txnId;
            this.txnIdKey = txnIdKey;
            this.buffer = buffer;
        }

        void opWriteCompleted(Stat stat, Throwable failure) {
            OpRecord writtenAfterEnd = null;
            synchronized (lock) {
                if (failure == null) {
                    OpRecord opRecord = new OpRecord(stat.getPath(), txnIdKey, stat.getVersion());
                    if (entry.state == TxnState.OPEN) {
                        // Before the append is ready: once it is in the ledger, the outcome can be applied at any time
                        entry.opRecords.add(opRecord);
                    } else {
                        writtenAfterEnd = opRecord;
                    }
                }
                opWriteDone = true;
                opWriteFailure = failure;
            }
            handOverPendingPublishes();
            if (writtenAfterEnd != null) {
                deleteOpRecordWrittenAfterEnd(writtenAfterEnd);
            }
        }

        @Override
        public boolean isReady() {
            return opWriteDone;
        }

        @Override
        public void handOver(Throwable failure) {
            if (failure != null) {
                result.completeExceptionally(failure);
            } else if (opWriteFailure != null) {
                Throwable cause = FutureUtil.unwrapCompletionException(opWriteFailure);
                try {
                    if (!(cause instanceof BrokerServiceException.NotAllowedException)) {
                        retirePublishGeneration(cause);
                    }
                } finally {
                    result.completeExceptionally(cause);
                }
            } else {
                // A failed earlier append must not leave a sequence hole below a later
                // dedup high watermark, even when this op record was already written.
                appendToLedgerIfOpen(this);
            }
        }
    }

    /** A non-transactional entry published while {@link #pendingPublishes} wasn't empty. */
    private static final class PlainPublish implements PendingPublish {
        private final ManagedLedger ledger;
        private final ByteBuf headersAndPayload;
        private final int numberOfMessages;
        private final AsyncCallbacks.AddEntryCallback callback;
        private final Object ctx;

        private final PublishTrace trace;
        private final long enqueued;

        @Override
        public void dequeued() {
            PublishTrace.finish(trace, Stage.TRANSACTION_BUFFER_PUBLISH_QUEUE, enqueued);
        }

        PlainPublish(ManagedLedger ledger, ByteBuf headersAndPayload, int numberOfMessages,
                     AsyncCallbacks.AddEntryCallback callback, Object ctx) {
            trace = PublishTrace.from(ctx);
            enqueued = PublishTrace.now(trace);
            this.ledger = ledger;
            this.headersAndPayload = headersAndPayload;
            this.numberOfMessages = numberOfMessages;
            this.callback = callback;
            this.ctx = ctx;
        }

        @Override
        public boolean isReady() {
            return true;
        }

        @Override
        public void handOver(Throwable failure) {
            try {
                if (failure != null) {
                    callback.addFailed(ManagedLedgerException.getManagedLedgerException(failure), ctx);
                    return;
                }
                try {
                    ledger.asyncAddEntry(headersAndPayload, numberOfMessages, callback, ctx);
                } catch (RuntimeException e) {
                    // Only this publish fails: the ones behind it still go to the ledger.
                    callback.addFailed(ManagedLedgerException.getManagedLedgerException(e), ctx);
                }
            } finally {
                headersAndPayload.release();
            }
        }
    }

    private Throwable currentPublishFailure() {
        synchronized (lock) {
            if (publishFailure != null) {
                return publishFailure;
            }
            return closed ? new BrokerServiceException.ServiceUnitNotReadyException("Transaction buffer is closed")
                    : null;
        }
    }

    private void retirePublishGeneration(Throwable cause) {
        synchronized (lock) {
            if (publishFailure != null) {
                return;
            }
            publishFailure = cause;
        }
        // Install this topic's close admission barrier before reporting any failed publish.
        // close(true) fences synchronously and completes asynchronously. Calling it outside the
        // buffer lock also permits closeAsync to reenter this buffer without a lock cycle.
        FutureUtil.supplySafely(() -> topic.close(true)).whenComplete((__, error) -> {
            if (error != null) {
                log.debug().attr("segment", segmentName).exception(error)
                        .log("Failed to close the failed publish generation");
            }
        });
    }

    private CompletableFuture<Stat> writeOpRecord(TxnAppend append) {
        TxnID txnId = append.txnId;
        String txnIdKey = append.txnIdKey;
        PublishTrace trace = append.trace;
        if (closed) {
            return FutureUtil.failedFuture(new BrokerServiceException.ServiceUnitNotReadyException(
                    "Transaction buffer is closed"));
        }
        long check = PublishTrace.now(trace);
        return readStateCacheFirst(txnIdKey)
                .thenCompose(state -> {
                    boolean terminal = state.isTerminal();
                    PublishTrace.finish(trace, Stage.TRANSACTION_BUFFER_TXN_STATE_CHECK, check);
                    if (terminal) {
                        return FutureUtil.failedFuture(new BrokerServiceException.NotAllowedException(
                                "Transaction " + txnId + " is already " + state + " — TxnConflict"));
                    }
                    synchronized (lock) {
                        TxnEntry entry = txns.get(txnIdKey);
                        if (entry == null || entry.state != TxnState.OPEN) {
                            // Its outcome was applied since the state was read
                            return FutureUtil.failedFuture(txnConflict(append, entry));
                        }
                        append.entry = entry;
                    }
                    // 1. Write /txn/op first. Positions are unknown at this point; the WRITE-kind
                    // record uses sentinel 0/0 (positions live in the TB's in-memory tracking).
                    TxnOp op = new TxnOp(TxnOpKind.WRITE, segmentName, null, 0L, 0L, null);
                    long write = PublishTrace.now(trace);
                    var result = txnStore.appendOp(txnIdKey, op);
                    return trace == null ? result : result.thenApply(stat -> {
                        PublishTrace.finish(trace, Stage.TRANSACTION_BUFFER_WRITE_OP_RECORD, write);
                        return stat;
                    });
                });
    }

    private CompletableFuture<TxnState> readStateCacheFirst(String txnIdKey) {
        synchronized (lock) {
            TxnEntry cached = txns.get(txnIdKey);
            if (cached != null) {
                return CompletableFuture.completedFuture(cached.state);
            }
        }
        return txnStore.getHeader(txnIdKey).thenApply(opt -> {
            TxnState state = opt.map(v -> v.value().getState()).orElse(TxnState.ABORTED);
            synchronized (lock) {
                if (abortsToStore.containsKey(txnIdKey)) {
                    // Applied since the header was read, but not stored yet. With a new entry, the abort would be
                    // stored without the appends that it waits for, see applyOutcome.
                    return TxnState.ABORTED;
                }
                // Not a txn that has ended: nothing would remove it
                if (state == TxnState.OPEN && txns.putIfAbsent(txnIdKey, new TxnEntry(state)) == null) {
                    scheduleHoldingTxnCheckLocked();
                }
            }
            return state;
        });
    }

    /**
     * Hand an append's entry to the ledger, unless its txn was resolved while the append waited for
     * the ones before it. The outcome is applied with the positions known by then, so an entry
     * appended afterwards would escape it: an aborted txn's would sit above its aborted record, and be
     * read as committed once the record is pruned because the ledger trimmed past it. The txn is
     * checked, and the entry handed over, under the lock {@link #applyOutcome} reads the positions
     * under, so no outcome is applied in between. The txn can have another entry by then, from a header that was read
     * before the end. The op record of this append isn't among those of that entry, so the append is refused too.
     */
    private void appendToLedgerIfOpen(TxnAppend append) {
        Throwable failure = null;
        List<Runnable> deferred;
        PublishTrace trace = append.trace;
        long start = PublishTrace.now(trace);
        synchronized (lock) {
            PublishTrace.finish(trace, Stage.TRANSACTION_BUFFER_HANDOFF_LOCK_WAIT, start);
            TxnEntry entry = txns.get(append.txnIdKey);
            if (publishFailure != null) {
                failure = publishFailure;
            } else if (closed) {
                failure = new BrokerServiceException.ServiceUnitNotReadyException("Transaction buffer is closed");
            } else if (entry != append.entry || entry.state != TxnState.OPEN) {
                failure = txnConflict(append, append.entry);
            } else {
                append.appendedTo = entry;
                // Confirmed before this append is submitted, so the txn's entry is above it. Not below
                // maxReadPosition either, which is never above the last confirmed entry.
                entry.appendHandedOver(ledger.getLastConfirmedEntry());
                try {
                    // Only queues the add: it completes on the ledger's thread.
                    appendToLedger(append.buffer, append.result, append.context);
                } catch (RuntimeException e) {
                    failure = e;
                    append.rejected = true;
                }
            }
            deferred = takeDeferredFailuresLocked();
        }
        runDeferredFailures(deferred);
        if (failure != null) {
            // Only this append fails: the ones behind it still go to the ledger.
            append.result.completeExceptionally(failure);
        }
    }

    private static BrokerServiceException txnConflict(TxnAppend append, TxnEntry entry) {
        return new BrokerServiceException.NotAllowedException("Transaction " + append.txnId + " is already "
                + (entry == null ? "resolved" : entry.state.toString()) + " — TxnConflict");
    }

    /**
     * The outcome was applied while the op record was being written, so it isn't among those deleted with the outcome,
     * and its append is refused. Nothing else deletes it before the segment is loaded again, and the TC keeps the
     * header of a txn with op records.
     *
     * <p>Not for a record whose write completes after this buffer was closed while the txn is open: the next owner may
     * have found it, and relies on it to learn the outcome. Without it, an entry of an aborted txn could get readable.
     */
    private void deleteOpRecordWrittenAfterEnd(OpRecord opRecord) {
        txnStore.deleteOps(List.of(opRecord)).exceptionally(err -> {
            log.warn().attr("segment", segmentName).attr("txnId", opRecord.txnId()).exception(err)
                    .log("Deleting the operation record of a refused append failed");
            return null;
        });
    }

    private void appendToLedger(ByteBuf buffer, CompletableFuture<Position> result, PublishContext context) {
        ledger.asyncAddEntry(buffer, new AsyncCallbacks.AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                result.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                failOutsideLock(() -> result.completeExceptionally(exception));
            }
        }, context);
    }

    private void failOutsideLock(Runnable failure) {
        if (Thread.holdsLock(lock)) {
            deferredFailures.add(failure);
        } else {
            failure.run();
        }
    }

    /** The {@link #deferredFailures}, to run after releasing the lock. */
    private List<Runnable> takeDeferredFailuresLocked() {
        if (deferredFailures.isEmpty()) {
            return List.of();
        }
        List<Runnable> failures = new ArrayList<>(deferredFailures);
        deferredFailures.clear();
        return failures;
    }

    private void runDeferredFailures(List<Runnable> failures) {
        for (Runnable failure : failures) {
            try {
                failure.run();
            } catch (Throwable t) {
                log.warn().attr("segment", segmentName).exception(t).log("Failed to report a failed append");
            }
        }
    }

    /** Calls the publisher's callback, but not with {@link #lock} held when the append failed. */
    private final class PlainPublishCallback implements AsyncCallbacks.AddEntryCallback {
        private final AsyncCallbacks.AddEntryCallback publisher;

        PlainPublishCallback(AsyncCallbacks.AddEntryCallback publisher) {
            this.publisher = publisher;
        }

        @Override
        public void addComplete(Position position, ByteBuf entryData, Object ctx) {
            publisher.addComplete(position, entryData, ctx);
        }

        @Override
        public void addFailed(ManagedLedgerException exception, Object ctx) {
            failOutsideLock(() -> publisher.addFailed(exception, ctx));
        }
    }

    private PlainPublishCallback plainPublishCallback(AsyncCallbacks.AddEntryCallback publisher) {
        PlainPublishCallback callback = plainPublishCallback;
        if (callback == null || callback.publisher != publisher) {
            callback = new PlainPublishCallback(publisher);
            plainPublishCallback = callback;
        }
        return callback;
    }

    @Override
    public void addEntryInPublishOrder(ManagedLedger ledger, ByteBuf headersAndPayload, int numberOfMessages,
                                       AsyncCallbacks.AddEntryCallback publisher, Object ctx) {
        AsyncCallbacks.AddEntryCallback callback = plainPublishCallback(publisher);
        List<Runnable> deferred = List.of();
        RuntimeException rejection = null;
        boolean submitted = false;
        PublishTrace trace = PublishTrace.from(ctx);
        long lockStart = PublishTrace.now(trace);
        synchronized (lock) {
            PublishTrace.finish(trace, Stage.TRANSACTION_BUFFER_LOCK_WAIT, lockStart);
            // A publish being handed over outside the lock has already left the queue.
            if (pendingPublishes.isEmpty() && !handingOver && publishFailure == null && !closed) {
                // Keep the healthy path allocation-free. Hand it over under the same lock the
                // publishes are queued under, so a newer publish cannot pass it.
                submitted = true;
                try {
                    ledger.asyncAddEntry(headersAndPayload, numberOfMessages, callback, ctx);
                } catch (RuntimeException e) {
                    rejection = e;
                }
                deferred = takeDeferredFailuresLocked();
            } else {
                headersAndPayload.retain();
                pendingPublishes.add(new PlainPublish(ledger, headersAndPayload, numberOfMessages, callback, ctx));
            }
        }
        if (!submitted) {
            handOverPendingPublishes();
            return;
        }
        runDeferredFailures(deferred);
        if (rejection != null) {
            throw rejection;
        }
    }

    /**
     * An append ended: tracks its position, or null when it failed. The txn can have been resolved since. An abort is
     * stored once the last append ended (see {@link #applyOutcome}).
     */
    private void ledgerAppendCompleted(TxnAppend append, Position position, Throwable failure) {
        Position advancedTo;
        boolean startStoring = false;
        synchronized (lock) {
            TxnEntry entry = append.appendedTo;
            if (entry == null) {
                return;
            }
            if (position != null) {
                entry.appendCompleted(position);
            } else if (append.rejected) {
                entry.appendRejected();
            } else {
                entry.appendFailed(highestPositionOfFailedAppend());
                entry.ledgerFenced |= failure instanceof ManagedLedgerException.ManagedLedgerFencedException;
            }
            // Also when the txn was resolved meanwhile: its outcome was applied with maxReadPosition below this
            // entry, and on a sealed segment nothing else moves it.
            advancedTo = recomputeMaxReadPositionLocked();
            if (entry.appendsInLedger == 0 && entry.abortToStore != null) {
                startStoring = addOutcomeToStoreLocked(entry.abortToStore);
                entry.abortToStore = null;
            }
        }
        if (advancedTo != null) {
            readersCanAdvance(advancedTo);
        }
        if (startStoring) {
            enqueueStoreOutcomes();
        }
    }

    /**
     * An upper bound of the position that the entry of a failed append can have. The bookies may have it, and the
     * ledger's recovery can then bring it back. The managed ledger doesn't write it again, so it isn't in a later
     * ledger than the last one of now.
     */
    private Position highestPositionOfFailedAppend() {
        Position lastConfirmed = ledger.getLastConfirmedEntry();
        Map.Entry<Long, LedgerInfo> lastLedger = ledger.getLedgersInfo().lastEntry();
        long ledgerId = Math.max(lastConfirmed == null ? -1 : lastConfirmed.getLedgerId(),
                lastLedger == null ? -1 : lastLedger.getKey());
        return ledgerId < 0 ? null : PositionFactory.create(ledgerId, Long.MAX_VALUE);
    }

    // ---- Reconcile (event-driven) -----------------------------------------

    /**
     * Reads the headers of the open txns. The header of a txn isn't read again while a read of it is in progress, but
     * once more afterwards: that read can have come before the end that this event is about. So the number of reads
     * in progress is limited by the number of open txns, also while the metadata store is slow.
     */
    private void triggerReconcile() {
        if (closed || !recoveryFuture.isDone() || recoveryFuture.isCompletedExceptionally()) {
            return;
        }
        Map<String, TxnEntry> toRead = new HashMap<>();
        synchronized (lock) {
            for (Map.Entry<String, TxnEntry> e : txns.entrySet()) {
                TxnEntry entry = e.getValue();
                // Without a stored op record, a missing header would be taken for an applied commit, see
                // readStateOfOpenTxn. Such a txn is checked once its first op record is stored.
                if (entry.state != TxnState.OPEN || !entry.opStored) {
                    continue;
                }
                if (entry.readForEvent) {
                    entry.eventDuringRead = true;
                } else {
                    entry.readForEvent = true;
                    toRead.put(e.getKey(), entry);
                }
            }
        }
        readStatesForEvent(toRead);
    }

    private void readStatesForEvent(Map<String, TxnEntry> toRead) {
        if (toRead.isEmpty()) {
            return;
        }
        List<CompletableFuture<Void>> reads = new ArrayList<>(toRead.size());
        toRead.forEach((txnIdKey, entry) -> reads.add(readStateForEvent(txnIdKey, entry)));
        FutureUtil.waitForAll(reads).whenComplete((__, err) -> {
            if (err != null) {
                log.warn().attr("segment", segmentName).exception(err).log("Reconcile encountered error");
            }
        });
    }

    private CompletableFuture<Void> readStateForEvent(String txnIdKey, TxnEntry entry) {
        return FutureUtil.supplySafely(() -> readStateOfOpenTxn(txnIdKey, entry)).thenAccept(read -> {
            if (read.state().isTerminal()) {
                applyOutcome(txnIdKey, read.state(), read);
            }
        }).whenComplete((__, err) -> {
            boolean again;
            synchronized (lock) {
                // Also after a close: the topic goes on with this buffer if its delete fails, without further events
                again = entry.eventDuringRead && entry.state == TxnState.OPEN;
                entry.eventDuringRead = false;
                entry.readForEvent = again;
            }
            if (again) {
                readStatesForEvent(Map.of(txnIdKey, entry));
            }
        });
    }

    // ---- Check of the txn that holds the readers back ---------------------

    /** An open txn that {@link #maxReadPosition} stays below. */
    private record HoldingTxn(String txnIdKey, TxnEntry entry) {
    }

    /** The check is scheduled while any txn is open, also one without an entry in the ledger: it can get one later. */
    private void scheduleHoldingTxnCheckLocked() {
        if (closed || holdingTxnCheck != null || holdingTxnCheckRunning) {
            return;
        }
        ScheduledExecutorService executor = brokerExecutor();
        if (executor == null) {
            return;
        }
        try {
            holdingTxnCheck = executor.schedule(Runnables.catchingAndLoggingThrowables(this::checkHoldingTxn),
                    HOLDING_TXN_CHECK_INTERVAL.toMillis(), TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            log.debug().attr("segment", segmentName).exception(e)
                    .log("Not scheduling the check of the open transactions, because the broker is closing");
        }
    }

    /**
     * Reads the header of the txn that holds the readers back, if it already did at the last check. The event of its
     * end can be missing for good: the TC writes it after the outcome, and can crash or fail in between. Without the
     * event, no reader would get a later message of the segment, until another txn ends here or the TC's GC announces
     * the outcome again. The open txns above don't matter before they hold the readers back themselves. If the txn has
     * ended, the next one is checked too, until one is open.
     */
    @VisibleForTesting
    void checkHoldingTxn() {
        HoldingTxn holding;
        synchronized (lock) {
            holdingTxnCheck = null;
            if (closed || !recovered || holdingTxnCheckRunning) {
                return;
            }
            TxnEntry previous = holdingTxnAtLastCheck;
            holding = holdingTxnLocked();
            holdingTxnAtLastCheck = holding == null ? null : holding.entry();
            if (holding == null || holding.entry() != previous) {
                scheduleNextHoldingTxnCheckLocked();
                return;
            }
            holdingTxnCheckRunning = true;
        }
        resolveHoldingTxn(holding);
    }

    /** The continuations run on an executor, so the stack doesn't grow with the number of txns that have ended. */
    private void resolveHoldingTxn(HoldingTxn holding) {
        ScheduledExecutorService brokerExecutor = brokerExecutor();
        Executor executor = brokerExecutor != null ? brokerExecutor : ForkJoinPool.commonPool();
        FutureUtil.supplySafely(() -> readStateOfOpenTxn(holding.txnIdKey(), holding.entry())).thenApply(read -> {
            if (!read.state().isTerminal()) {
                return false;
            }
            log.info().attr("segment", segmentName).attr("txnId", holding.txnIdKey()).attr("state", read.state())
                    .log("Applying the outcome of a transaction whose event is missing or late");
            applyOutcome(holding.txnIdKey(), read.state(), read);
            synchronized (lock) {
                // Still open if the read was outdated: the next check repeats it
                return holding.entry().state.isTerminal();
            }
        }).whenCompleteAsync((ended, err) -> {
            if (err != null) {
                log.warn().attr("segment", segmentName).attr("txnId", holding.txnIdKey()).exceptionMessage(err)
                        .log("Checking an open transaction failed; the next check repeats it");
            }
            HoldingTxn next = null;
            synchronized (lock) {
                if (err == null && ended && !closed) {
                    next = holdingTxnLocked();
                    holdingTxnAtLastCheck = next == null ? null : next.entry();
                }
                if (next == null) {
                    holdingTxnCheckRunning = false;
                    scheduleNextHoldingTxnCheckLocked();
                }
            }
            if (next != null) {
                resolveHoldingTxn(next);
            }
        }, executor);
    }

    private void scheduleNextHoldingTxnCheckLocked() {
        for (TxnEntry entry : txns.values()) {
            if (entry.state == TxnState.OPEN) {
                scheduleHoldingTxnCheckLocked();
                return;
            }
        }
    }

    /**
     * One of the txns that {@link #recomputeMaxReadPositionLocked} stays below, or null. If there are several, the one
     * of the last check, so that it is the same one at two checks.
     */
    private HoldingTxn holdingTxnLocked() {
        HoldingTxn holding = null;
        Position lowest = null;
        for (Map.Entry<String, TxnEntry> e : txns.entrySet()) {
            TxnEntry entry = e.getValue();
            if (entry.state != TxnState.OPEN) {
                continue;
            }
            Position limit = null;
            if (recoveryDiscoveredOpen > 0) {
                // Each of these holds the readers back, whatever the positions of the other txns are
                if (!entry.recoveryDiscovered) {
                    continue;
                }
            } else {
                limit = entry.readLimit(ledger);
                if (limit == null) {
                    continue;
                }
            }
            int order = holding == null ? -1 : limit == null ? 0 : limit.compareTo(lowest);
            if (order < 0 || order == 0 && entry == holdingTxnAtLastCheck) {
                holding = new HoldingTxn(e.getKey(), entry);
                lowest = limit;
            }
        }
        return holding;
    }

    /**
     * Runs the update after the ones enqueued before it. Not to be called with {@link #lock} held: without an
     * earlier update in progress, the update starts before this returns, and it calls the metadata store.
     */
    private void enqueueStateUpdate(Supplier<CompletableFuture<Void>> update, Consumer<Throwable> onFailure) {
        CompletableFuture<Void> lockReleased = new CompletableFuture<>();
        synchronized (lock) {
            stateTail = stateTail.thenCombine(lockReleased, (__, ___) -> null)
                    .thenCompose(__ -> update.get())
                    .exceptionally(err -> {
                        onFailure.accept(err);
                        return null;
                    });
        }
        lockReleased.complete(null);
    }

    /**
     * Applies the outcome in memory at once, and leaves it to {@link #storeOutcomes} to store it. It doesn't wait for
     * that: until it is applied, each event reads the header again, and readers don't get the messages. Not to be
     * called with {@link #lock} held.
     *
     * <p>An abort is stored only once the txn's appends handed to the ledger ended: the aborted record must not be
     * pruned before the last of their entries is trimmed. Until then the txn's op records stay, so that recovery finds
     * the abort after a crash. {@link #stateTail} doesn't wait for the appends.
     *
     * @param read if not null, nothing is applied unless its entry is still the one of the txn, and the read isn't
     *             outdated. Another entry doesn't know the positions of the first one: storing an abort for it would
     *             delete the op records too early.
     */
    private void applyOutcome(String txnIdKey, TxnState newState, StateOfOpenTxn read) {
        // Snapshot the entry under the lock — we need its positions / recovery flag to decide
        // what to persist.
        boolean alreadyTerminal;
        Position advancedTo = null;
        TxnEntry entry;
        boolean startStoring = false;
        synchronized (lock) {
            entry = txns.get(txnIdKey);
            if (entry == null || read != null && entry != read.entry()) {
                return;
            }
            if (read != null && read.isOutdated()) {
                if (!entry.commitDropped) {
                    entry.commitDropped = true;
                    log.warn().attr("segment", segmentName).attr("txnId", txnIdKey)
                            .log("Treating a transaction as aborted without having found its outcome, because another"
                                    + " message of it was accepted during the look for the outcome");
                }
                return;
            }
            alreadyTerminal = entry.state.isTerminal();
            // Mark in-memory now so subsequent appendBufferToTxn for this txn fail with TxnConflict.
            if (!alreadyTerminal) {
                entry.state = newState;
                if (entry.recoveryDiscovered) {
                    recoveryDiscoveredOpen = Math.max(0, recoveryDiscoveredOpen - 1);
                    entry.recoveryDiscovered = false;
                }
                if (newState == TxnState.COMMITTED) {
                    committedCount.increment();
                } else if (newState == TxnState.ABORTED) {
                    abortedCount.increment();
                    addAbortToStoreLocked(txnIdKey, 1);
                }
                advancedTo = recomputeMaxReadPositionLocked();
            } else if (newState == TxnState.ABORTED) {
                // Recovery found the abort and added it already, without an apply that stores it. This is the one.
                addAbortToStoreLocked(txnIdKey, 1);
            }
            // Drop the now-terminal entry so the cache stays bounded by the open-txn count rather
            // than growing for the segment's lifetime. This is safe: recomputeMaxReadPositionLocked
            // only consults OPEN entries, and isTxnAborted reads the separate abortedTxns set (an
            // aborted txn stays there, a committed/unknown one correctly reads as visible). The
            // appends still on their way to the ledger, and the durable side-effects below, hold the entry itself.
            txns.remove(txnIdKey);
            EndedTxn ended = new EndedTxn(txnIdKey, newState, entry);
            if (newState == TxnState.ABORTED && entry.appendsInLedger > 0) {
                entry.abortToStore = ended;
            } else {
                startStoring = addOutcomeToStoreLocked(ended);
            }
        }
        if (advancedTo != null) {
            readersCanAdvance(advancedTo);
        }
        if (startStoring) {
            enqueueStoreOutcomes();
        }
    }

    /**
     * Tells the topic that maxReadPosition moved, also over entries that were hidden. A failure there doesn't keep the
     * caller from storing an outcome. Not to be called with {@link #lock} held.
     */
    private void readersCanAdvance(Position advancedTo) {
        try {
            maxReadPositionAdvanced(advancedTo);
            resetLastDispatchablePosition();
        } catch (RuntimeException e) {
            log.warn().attr("segment", segmentName).attr("position", advancedTo).exception(e)
                    .log("Telling the topic about a new max read position failed");
        }
    }

    private void addAbortToStoreLocked(String txnIdKey, int applies) {
        abortedTxns.add(txnIdKey);
        abortsToStore.merge(txnIdKey, applies, Integer::sum);
        abortsBeingPruned.remove(txnIdKey);
    }

    /** Returns whether the caller has to call {@link #enqueueStoreOutcomes} once it has released {@link #lock}. */
    private boolean addOutcomeToStoreLocked(EndedTxn ended) {
        if (deleted || closed) {
            // The segment is being deleted along with its state, or its next owner may be recovering already: skip
            // the durable side effects. The op records left in place let the transaction be recovered when the topic
            // is loaded again, also if the delete fails.
            return false;
        }
        outcomesToStore.add(ended);
        return startStoringLocked();
    }

    private boolean startStoringLocked() {
        if (storingOutcomes || outcomesToStore.isEmpty()) {
            return false;
        }
        storingOutcomes = true;
        return true;
    }

    private void enqueueStoreOutcomes() {
        enqueueStateUpdate(this::storeOutcomes, err -> log.warn().attr("segment", segmentName).exception(err)
                .log("Storing the outcomes of transactions failed"));
    }

    /**
     * A turn: stores the outcomes of several txns. It stores their aborted records, then the watermark once, and then
     * deletes their op records. For each txn, the op records go last, since recovery finds an outcome that isn't stored
     * only through them. The watermark may be above an abort that isn't stored yet, for the same reason. It's stored if
     * the applied outcomes have moved it forward: not while an earlier txn is open, for example.
     *
     * <p>The outcomes that couldn't be stored are kept, and stored again after a pause; the others go on. Only after a
     * version conflict of the watermark, the op records of all outcomes of the turn are left to the next load of the
     * segment. Another owner of the segment can have caused it, or an earlier write of this buffer that was stored but
     * reported as failed.
     */
    private CompletableFuture<Void> storeOutcomes() {
        List<EndedTxn> turn = takeOutcomesToStore();
        Map<EndedTxn, Throwable> failed = new ConcurrentHashMap<>();
        return FutureUtil.supplySafely(() -> forEachOutcome(turn, failed, this::storeAbortedRecord))
                .thenCompose(__ -> turn.isEmpty()
                        ? CompletableFuture.completedFuture(null) : persistWatermarkIfAdvanced())
                .thenCompose(__ -> forEachOutcome(turn.stream().filter(ended -> !failed.containsKey(ended)).toList(),
                        failed, this::deleteKnownOpRecords))
                .handle((__, err) -> {
                    outcomesStored(turn, failed, err);
                    return null;
                });
    }

    private List<EndedTxn> takeOutcomesToStore() {
        List<EndedTxn> turn = new ArrayList<>();
        synchronized (lock) {
            if (deleted || closed) {
                // Left to the next owner. Not kept here: the end of the turn would start the next one at once.
                outcomesToStore.clear();
                return turn;
            }
            int opRecords = 0;
            while (!outcomesToStore.isEmpty() && turn.size() < MAX_OUTCOMES_STORED_TOGETHER) {
                EndedTxn next = outcomesToStore.peek();
                int ofNext = next.entry.opRecords.size();
                if (!turn.isEmpty() && opRecords + ofNext > MAX_OP_RECORDS_DELETED_TOGETHER) {
                    break;
                }
                outcomesToStore.poll();
                // After a fenced append, another broker may own the segment, with later entries of the txn. The topic
                // closes this buffer soon, but the failure gets here first: leave the outcome to the next owner.
                if (!next.entry.ledgerFenced) {
                    turn.add(next);
                    opRecords += ofNext;
                }
            }
        }
        return turn;
    }

    /** Runs the step for each of the txns, whether it fails for others or not, and adds those that failed. */
    private CompletableFuture<Void> forEachOutcome(List<EndedTxn> txns, Map<EndedTxn, Throwable> failed,
                                                   Function<EndedTxn, CompletableFuture<Void>> step) {
        List<CompletableFuture<Void>> steps = new ArrayList<>(txns.size());
        for (EndedTxn ended : txns) {
            steps.add(FutureUtil.supplySafely(() -> step.apply(ended)).exceptionally(err -> {
                failed.put(ended, err);
                return null;
            }));
        }
        return FutureUtil.waitForAll(steps);
    }

    private void outcomesStored(List<EndedTxn> turn, Map<EndedTxn, Throwable> failed, Throwable err) {
        boolean conflict = FutureUtil.unwrapCompletionException(err)
                instanceof MetadataStoreException.BadVersionException;
        Collection<EndedTxn> again = err == null ? failed.keySet() : conflict ? List.of() : turn;
        if (conflict) {
            log.warn().attr("segment", segmentName).attr("transactions", turn.size()).exception(err)
                    .log("The watermark has another version than expected. The operation records of the transactions"
                            + " that ended stay until the next load of the segment");
        } else if (!again.isEmpty()) {
            Map.Entry<EndedTxn, Throwable> first = failed.isEmpty() ? null : failed.entrySet().iterator().next();
            log.warn().attr("segment", segmentName).attr("transactions", turn.size()).attr("failed", again.size())
                    .attr("txnId", err != null ? null : first.getKey().txnIdKey)
                    .exception(err != null ? err : first.getValue())
                    .log("Storing the outcomes of transactions failed. They are stored again after a pause,"
                            + " or by the next load of the segment");
        }
        boolean next;
        synchronized (lock) {
            if (!again.isEmpty() && !closed && !deleted) {
                again.forEach(ended -> ended.failures++);
                failedOutcomes.addAll(again);
                scheduleFailedOutcomesRetryLocked();
            }
            storingOutcomes = false;
            next = startStoringLocked();
        }
        if (next) {
            enqueueStoreOutcomes();
        }
    }

    private void scheduleFailedOutcomesRetryLocked() {
        ScheduledExecutorService executor = brokerExecutor();
        if (failedOutcomesRetry != null || executor == null) {
            return;
        }
        int failures = failedOutcomes.stream().mapToInt(ended -> ended.failures).max().orElse(1);
        // No overflow: the maximum is reached long before
        long pauseMs = Math.min(FIRST_STORE_RETRY.toMillis() << Math.min(failures - 1, 10),
                MAX_STORE_RETRY.toMillis());
        try {
            failedOutcomesRetry = executor.schedule(
                    Runnables.catchingAndLoggingThrowables(this::storeFailedOutcomesAgain),
                    pauseMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            log.debug().attr("segment", segmentName).exception(e)
                    .log("Not storing failed outcomes again, because the broker is closing");
        }
    }

    @VisibleForTesting
    void storeFailedOutcomesAgain() {
        boolean start;
        synchronized (lock) {
            failedOutcomesRetry = null;
            if (closed || deleted) {
                return;
            }
            outcomesToStore.addAll(failedOutcomes);
            failedOutcomes.clear();
            start = startStoringLocked();
        }
        if (start) {
            enqueueStoreOutcomes();
        }
    }

    private CompletableFuture<Void> storeAbortedRecord(EndedTxn ended) {
        Position lastPos;
        synchronized (lock) {
            // Not again after a later step failed: it can have been pruned since
            if (ended.state != TxnState.ABORTED || ended.abortedRecordStored) {
                return CompletableFuture.completedFuture(null);
            }
            lastPos = ended.entry.lastPosition;
        }
        return persistAbortedRecord(ended.txnIdKey, lastPos).thenRun(() -> {
            synchronized (lock) {
                ended.abortedRecordStored = true;
                abortsToStore.computeIfPresent(ended.txnIdKey, (__, applies) -> applies > 1 ? applies - 1 : null);
            }
        });
    }

    /**
     * Not the op records of another owner of the segment, see the class description. A record that isn't there as
     * expected isn't an error, and isn't tried again: it is gone, or it isn't the one of this buffer.
     */
    private CompletableFuture<Void> deleteKnownOpRecords(EndedTxn ended) {
        List<OpRecord> opRecords;
        boolean firstTime;
        synchronized (lock) {
            opRecords = List.copyOf(ended.entry.opRecords);
            firstTime = !ended.deleteStarted;
            ended.deleteStarted = true;
        }
        return txnStore.deleteOpsAtVersion(opRecords).thenAccept(notFound -> {
            // The first try can have deleted some of them, also one that failed
            if (notFound > 0 && firstTime) {
                log.warn().attr("segment", segmentName).attr("txnId", ended.txnIdKey).attr("notFound", notFound)
                        .attr("records", opRecords.size())
                        .log("Operation records of a transaction were deleted by someone else."
                                + " Another broker may own the segment too, or have owned it until just now");
            }
        });
    }

    /**
     * Write {@code /txn/segment-state/<segment>/aborted/<txnId>} with the txn's max position in
     * this segment. The stored position is the prune key: trim-driven pruning drops an aborted
     * record once the segment trims past it, so it must be at least as high as the txn's highest
     * data position, or the record would be dropped while its data is still readable.
     *
     * <p>When the positions are unknown (a recovery-discovered txn with no new appends) we fall
     * back to the current segment LAC. The txn's data was written in a prior epoch, so it cannot
     * sit above the LAC — that makes the LAC a correct conservative upper bound. The durable
     * watermark would be wrong here: the txn's data sits <em>above</em> the watermark, so pruning
     * keyed on the watermark would discard the record too early.
     */
    private CompletableFuture<Void> persistAbortedRecord(String txnIdKey, Position lastPos) {
        long maxLedger;
        long maxEntry;
        if (lastPos != null) {
            maxLedger = lastPos.getLedgerId();
            maxEntry = lastPos.getEntryId();
        } else {
            Position lac = ledger.getLastConfirmedEntry();
            maxLedger = lac == null ? 0L : lac.getLedgerId();
            maxEntry = lac == null ? 0L : lac.getEntryId();
        }
        return txnStore.putAbortedTxn(segmentName, txnIdKey, maxLedger, maxEntry);
    }

    /**
     * If the in-memory watermark position has advanced beyond the durable one, CAS-write the new
     * value. Idempotent and self-skipping when there's nothing to do.
     */
    private CompletableFuture<Void> persistWatermarkIfAdvanced() {
        SegmentWatermark toWrite;
        long expectedVersion;
        synchronized (lock) {
            Position desired = maxReadPosition;
            // Without a durable watermark, recovery-discovered open txns hold the position below the whole
            // segment: there is nothing to store until they resolve.
            if (deleted || !recovered || desired == null || desired.equals(PositionFactory.EARLIEST)) {
                return CompletableFuture.completedFuture(null);
            }
            if (watermark != null
                    && watermark.ledgerId() == desired.getLedgerId()
                    && watermark.entryId() == desired.getEntryId()) {
                return CompletableFuture.completedFuture(null);
            }
            // Only advance forward.
            if (watermark != null) {
                Position existing = PositionFactory.create(watermark.ledgerId(), watermark.entryId());
                if (desired.compareTo(existing) <= 0) {
                    return CompletableFuture.completedFuture(null);
                }
            }
            toWrite = new SegmentWatermark(desired.getLedgerId(), desired.getEntryId());
            expectedVersion = watermarkVersion;
        }
        Optional<Long> expected = Optional.of(expectedVersion);
        return FutureUtil.supplySafely(() -> txnStore.casSegmentWatermark(segmentName, toWrite, expected))
                .thenAccept(stat -> {
                    synchronized (lock) {
                        watermark = toWrite;
                        watermarkVersion = stat.getVersion();
                    }
                })
                .exceptionallyCompose(ex -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(ex);
                    if (cause instanceof MetadataStoreException.BadVersionException) {
                        // Our in-memory version is stale (a concurrent writer moved the record).
                        // Re-read so the next enqueued update CASes against the current version
                        // instead of looping on the stale one. Still propagate this failure: the
                        // caller doesn't delete op records then, see storeOutcomes.
                        var stored = FutureUtil.supplySafely(() -> txnStore.getSegmentWatermark(segmentName));
                        return stored.thenAccept(opt -> {
                            synchronized (lock) {
                                if (opt.isPresent()) {
                                    watermark = opt.get().value();
                                    watermarkVersion = opt.get().version();
                                } else {
                                    // The record was deleted (a versioned write of a missing record fails
                                    // with BadVersion too): the next CAS creates it again.
                                    watermarkVersion = -1L;
                                }
                            }
                        }).exceptionally(readFailure -> {
                            // The next write then finds the conflict again. It's a conflict for the caller too.
                            log.warn().attr("segment", segmentName).exception(readFailure)
                                    .log("Reading the watermark after a version conflict failed");
                            return null;
                        }).thenCompose(__ -> FutureUtil.failedFuture(cause));
                    }
                    return FutureUtil.failedFuture(cause);
                });
    }

    // ---- maxReadPosition ---------------------------------------------------

    /**
     * Returns maxReadPosition if it moved forward, for {@link #maxReadPositionAdvanced}, and null otherwise.
     * {@link #holdingTxnLocked} and {@link TxnEntry#readLimit} have to follow the same rules.
     */
    private Position recomputeMaxReadPositionLocked() {
        Position next;
        if (!recovered || recoveryDiscoveredOpen > 0) {
            // Held where recovery started while any recovery-discovered open txn remains: we don't know
            // their first positions and mustn't advance past them.
            next = maxReadPosition;
        } else {
            Position min = null;
            Position lastBeforeUntracked = null;
            for (TxnEntry e : txns.values()) {
                if (e.state != TxnState.OPEN) {
                    continue;
                }
                if (e.lastConfirmedBefore != null) {
                    // It may have an entry at an unknown position, above the last one confirmed before its
                    // first append. Not held at the current maxReadPosition: with a steady flow of new txns
                    // there may always be one.
                    lastBeforeUntracked = lower(lastBeforeUntracked, e.lastConfirmedBefore);
                } else if (e.firstPosition != null) {
                    min = lower(min, e.firstPosition);
                }
                // Otherwise no append of the txn went to the ledger: it has no entry, and a later one will be
                // above the last confirmed entry of then.
            }
            if (min != null) {
                // Pin just below the lowest open txn's first write.
                next = lower(lastBeforeUntracked, ledger.getPreviousPosition(min));
            } else if (lastBeforeUntracked != null) {
                next = lastBeforeUntracked;
            } else {
                // No open txns with entries: every written entry is resolved — committed data is visible and
                // aborted data is filtered by isTxnAborted — so advance to the last written entry.
                next = ledger.getLastConfirmedEntry();
            }
        }
        Position prev = maxReadPosition;
        maxReadPosition = next;
        return next.compareTo(prev) > 0 ? next : null;
    }

    /** The lower of the two positions; the first may be null. */
    private static Position lower(Position a, Position b) {
        return a == null || b.compareTo(a) < 0 ? b : a;
    }

    /** Tells the topic that maxReadPosition moved forward. Not to be called with {@link #lock} held. */
    private void maxReadPositionAdvanced(Position advancedTo) {
        if (maxReadPositionCallBack != null) {
            maxReadPositionCallBack.maxReadPositionMovedForward(null, advancedTo);
        }
    }

    /**
     * Makes the topic look up its last dispatchable position again, after maxReadPosition moved over entries
     * that were hidden. Not to be called with {@link #lock} held.
     */
    private void resetLastDispatchablePosition() {
        topic.updateLastDispatchablePosition(null);
    }

    // ---- SPI surface -------------------------------------------------------

    @Override
    public Position getMaxReadPosition() {
        synchronized (lock) {
            return maxReadPosition;
        }
    }

    @Override
    public boolean isTxnAborted(TxnID txnID, Position readPosition) {
        String key = TxnIds.toKey(txnID);
        synchronized (lock) {
            // New semantics (P3.5): default is committed/visible; only txns explicitly in the
            // aborted set are filtered. maxReadPosition caps what the dispatcher delivers — at the
            // lowest open txn's first write in steady state, or pinned at the watermark while
            // recovery-discovered opens remain — so reads above that cap don't reach this check.
            return abortedTxns.contains(key);
        }
    }

    @Override
    public boolean isTxnOngoing(TxnID txnID) {
        String key = TxnIds.toKey(txnID);
        synchronized (lock) {
            TxnEntry entry = txns.get(key);
            return entry != null && entry.state == TxnState.OPEN;
        }
    }

    @Override
    public void syncMaxReadPositionForNormalPublish(Position position, boolean isMarkerMessage) {
        if (isMarkerMessage) {
            return;
        }
        Position advancedTo;
        synchronized (lock) {
            advancedTo = recomputeMaxReadPositionLocked();
        }
        if (advancedTo != null) {
            maxReadPositionAdvanced(advancedTo);
        }
        // Persist the new watermark if it advanced as a result of the non-txn append.
        enqueueStateUpdate(this::persistWatermarkIfAdvanced,
                err -> log.warn().attr("segment", segmentName).exception(err)
                        .log("Watermark persist on normal publish failed; the next update of the state stores it"));
        // Ignored by the topic when the position is above maxReadPosition, so it comes after the recomputation
        topic.updateLastDispatchablePosition(position);
    }

    @Override
    public CompletableFuture<Void> checkIfTBRecoverCompletely() {
        return recoveryFuture;
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        closed = true;
        if (abortedGcTask != null) {
            abortedGcTask.cancel(false);
        }
        synchronized (lock) {
            if (holdingTxnCheck != null) {
                holdingTxnCheck.cancel(false);
                holdingTxnCheck = null;
            }
            if (failedOutcomesRetry != null) {
                failedOutcomesRetry.cancel(false);
                failedOutcomesRetry = null;
            }
            // The next owner finds them through their op records
            outcomesToStore.clear();
            failedOutcomes.clear();
        }
        closeSubscriptionQuietly();
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Range-delete aborted-txn records — and drop their in-memory {@link #abortedTxns} entries —
     * whose highest position in this segment is below the ML's first still-valid position, i.e. whose
     * data has been fully trimmed. Safe because a trimmed position is never dispatched, so its abort
     * filtering is no longer needed; records for still-readable data (max position at or above the
     * first valid position) are retained. Without this the durable aborted set and the heap set grow
     * for the segment's whole lifetime even as the underlying data is trimmed away.
     */
    @VisibleForTesting
    CompletableFuture<Void> pruneTrimmedAbortedTxns() {
        if (closed) {
            return CompletableFuture.completedFuture(null);
        }
        Position firstValid = ledger.getFirstPosition();
        if (firstValid == null) {
            return CompletableFuture.completedFuture(null);
        }
        List<Versioned<String>> toPrune = Collections.synchronizedList(new ArrayList<>());
        return txnStore.scanAbortedTxns(segmentName,
                TxnPaths.abortedByPositionSegmentLowerBound(segmentName),
                TxnPaths.abortedByPositionSegmentUpperBound(segmentName),
                new ScanConsumer() {
                    @Override
                    public void onNext(GetResult r) {
                        String txnIdKey = TxnPaths.txnIdFromAbortedPath(r.getStat().getPath());
                        if (txnIdKey == null) {
                            return;
                        }
                        AbortedTxnRecord rec = TxnMetadataStore.fromJson(r.getValue(), AbortedTxnRecord.class);
                        Position maxPos = PositionFactory.create(rec.maxLedgerId(), rec.maxEntryId());
                        // Strictly below the first valid position → fully trimmed (conservative).
                        if (maxPos.compareTo(firstValid) < 0) {
                            toPrune.add(new Versioned<>(txnIdKey, r.getStat().getVersion()));
                        }
                    }

                    @Override
                    public void onError(Throwable throwable) {
                        log.warn().attr("segment", segmentName).exception(throwable)
                                .log("Aborted-txn GC scan errored");
                    }

                    @Override
                    public void onCompleted() {
                    }
                }).thenCompose(__ -> {
                    synchronized (lock) {
                        // A previous owner stored it, without the entries of this one. It tells this buffer about the
                        // abort if the header is gone (see readStateOfOpenTxn).
                        toPrune.removeIf(txn -> {
                            TxnEntry entry = txns.get(txn.value());
                            return entry != null && entry.state == TxnState.OPEN
                                    || abortsToStore.containsKey(txn.value());
                        });
                        toPrune.forEach(txn -> abortsBeingPruned.add(txn.value()));
                    }
                    if (toPrune.isEmpty()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    List<CompletableFuture<Void>> deletes = new ArrayList<>(toPrune.size());
                    for (Versioned<String> txn : toPrune) {
                        deletes.add(pruneAbortedTxn(txn.value(), txn.version()));
                    }
                    return FutureUtil.waitForAll(deletes);
                });
    }

    private CompletableFuture<Void> pruneAbortedTxn(String txnIdKey, long version) {
        return txnStore.deleteAbortedTxn(segmentName, txnIdKey, Optional.of(version)).whenComplete((__, ex) -> {
            synchronized (lock) {
                // Not if the abort was added since: its record can be stored before this delete's result gets here.
                if (abortsBeingPruned.remove(txnIdKey) && ex == null) {
                    abortedTxns.remove(txnIdKey);
                }
            }
        }).exceptionallyCompose(ex -> {
            // The position was raised since the scan: a later sweep checks the record again.
            return FutureUtil.unwrapCompletionException(ex) instanceof MetadataStoreException.BadVersionException
                    ? CompletableFuture.completedFuture(null) : FutureUtil.failedFuture(ex);
        });
    }

    private void closeSubscriptionQuietly() {
        AutoCloseable handle = subscription;
        if (handle == null) {
            return;
        }
        subscription = null;
        try {
            handle.close();
        } catch (Throwable t) {
            log.warn().attr("segment", segmentName).exception(t).log("Failed to close subscription");
        }
    }

    @Override
    public CompletableFuture<Void> commitTxn(TxnID txnID, long lowWaterMark) {
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<Void> abortTxn(TxnID txnID, long lowWaterMark) {
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<TransactionMeta> getTransactionMeta(TxnID txnID) {
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<TransactionBufferReader> openTransactionBufferReader(TxnID txnID, long startSequenceId) {
        return FutureUtil.failedFuture(new BrokerServiceException.NotAllowedException(
                "openTransactionBufferReader is not supported on segment topics"));
    }

    @Override
    public CompletableFuture<Void> purgeTxns(List<Long> dataLedgers) {
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<Void> clearSnapshot() {
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Called when the segment topic is deleted. The durable state of the segment is not deleted here but once the
     * segment's data is gone (see {@code Segments#deleteSegment}): the aborted-txn records are what hides the data
     * of aborted transactions, and the topic delete can still fail. Stop updating the state and wait for the update
     * in progress, so that none lands after the state is deleted.
     */
    @Override
    public CompletableFuture<Void> clearSnapshotAndClose() {
        CompletableFuture<Void> updateInProgress;
        synchronized (lock) {
            deleted = true;
            updateInProgress = stateTail;
        }
        return closeAsync().thenCompose(__ -> updateInProgress);
    }

    @Override
    public AbortedTxnProcessor.SnapshotType getSnapshotType() {
        return null;
    }

    @Override
    public TransactionInBufferStats getTransactionInBufferStats(TxnID txnID) {
        return null;
    }

    @Override
    public TransactionBufferStats getStats(boolean lowWaterMarks, boolean segmentStats) {
        return null;
    }

    @Override
    public TransactionBufferStats getStats(boolean lowWaterMarks) {
        return null;
    }

    @Override
    public long getOngoingTxnCount() {
        synchronized (lock) {
            long n = 0;
            for (TxnEntry e : txns.values()) {
                if (e.state == TxnState.OPEN) {
                    n++;
                }
            }
            return n;
        }
    }

    /** Size of the in-memory per-txn cache; bounded by the open-txn count once terminals are pruned. */
    @VisibleForTesting
    int trackedTxnCount() {
        synchronized (lock) {
            return txns.size();
        }
    }

    @Override
    public long getAbortedTxnCount() {
        return abortedCount.sum();
    }

    @Override
    public long getCommittedTxnCount() {
        return committedCount.sum();
    }

    // ---- helpers ----------------------------------------------------------

    /** A txn whose outcome was applied, until it is stored. Its fields are guarded by {@link #lock}. */
    private static final class EndedTxn {
        final String txnIdKey;
        final TxnState state;
        final TxnEntry entry;
        boolean abortedRecordStored;
        boolean deleteStarted;
        /** How many times storing the outcome failed. */
        int failures;

        EndedTxn(String txnIdKey, TxnState state, TxnEntry entry) {
            this.txnIdKey = txnIdKey;
            this.state = state;
            this.entry = entry;
        }
    }

    private static final class TxnEntry {
        TxnState state;
        /**
         * The op records to delete with the outcome: those that the recovery found, and those that this buffer wrote
         * while the txn was open. Guarded by {@link #lock}, and not changed once the txn has ended.
         */
        final List<OpRecord> opRecords = new ArrayList<>();
        /** Whether an op record of the txn is known to be stored on this segment. */
        boolean opStored;
        /** Whether a commit was dropped and logged, see {@link StateOfOpenTxn#isOutdated}. */
        boolean commitDropped;
        /** Whether the header was read again after an op record was written (see {@link #checkEndAfterFirstOp}). */
        boolean endChecked;
        /** Whether the header is being read because of an event (see {@link #triggerReconcile}). */
        boolean readForEvent;
        /** Whether another event came during that read. */
        boolean eventDuringRead;
        /** Earliest position the TB itself has seen on this segment for this txn. */
        Position firstPosition;
        /** Appends handed to the ledger that haven't completed or failed. */
        int appendsInLedger;
        /**
         * The ledger's last confirmed entry just before the txn's first append was handed over, while the ledger may
         * hold an entry of the txn below {@link #firstPosition}, or one without a known position; otherwise null.
         */
        Position lastConfirmedBefore;
        /** Whether the ledger failed an append of the txn. It may hold the entry nevertheless. */
        boolean appendFailed;
        /** Whether an append of the txn failed because the ledger was fenced. */
        boolean ledgerFenced;
        /** Set when the txn is aborted with {@link #appendsInLedger}, until the last of them ended. */
        EndedTxn abortToStore;
        /**
         * Latest position the TB itself has seen on this segment for this txn, or an upper bound of it after a
         * failed append.
         */
        Position lastPosition;
        /**
         * True if this entry was created by recovery from a leftover {@code /txn/op} record —
         * the TB doesn't know the real positions and pins {@code maxReadPosition} at the watermark
         * until this txn resolves.
         */
        boolean recoveryDiscovered;

        TxnEntry(TxnState state) {
            this.state = state;
        }

        /**
         * The highest position that readers can get to while the txn is open, or null if it has no entry in the ledger:
         * a later one will be above the last confirmed entry of then.
         */
        Position readLimit(ManagedLedger ledger) {
            if (lastConfirmedBefore != null) {
                // It may have an entry at an unknown position, above the last one confirmed before its first append.
                // Not held at the current maxReadPosition: with a steady flow of new txns there may always be one.
                return lastConfirmedBefore;
            }
            return firstPosition != null ? ledger.getPreviousPosition(firstPosition) : null;
        }

        void appendHandedOver(Position lastConfirmed) {
            appendsInLedger++;
            if (firstPosition == null && lastConfirmedBefore == null) {
                lastConfirmedBefore = lastConfirmed;
            }
        }

        /** The append handed over last never came to the ledger. */
        void appendRejected() {
            appendsInLedger--;
            if (appendsInLedger == 0 && firstPosition == null && !appendFailed) {
                lastConfirmedBefore = null;
            }
        }

        void appendCompleted(Position position) {
            appendsInLedger--;
            // Appends complete in order, so entries of later ones are above the first position. When it's in another
            // ledger, the append may have been retried there after a timeout, with its entry in the earlier one too.
            if (firstPosition == null && !appendFailed && lastConfirmedBefore != null
                    && lastConfirmedBefore.getLedgerId() == position.getLedgerId()) {
                lastConfirmedBefore = null;
            }
            if (firstPosition == null || position.compareTo(firstPosition) < 0) {
                firstPosition = position;
            }
            raiseLastPosition(position);
        }

        void appendFailed(Position highestPosition) {
            appendsInLedger--;
            // Not a proof that the entry isn't in the ledger: a recovery of the ledger, by a seal or by the next load,
            // can still find it. So lastConfirmedBefore stays until the txn ends.
            appendFailed = true;
            raiseLastPosition(highestPosition);
        }

        private void raiseLastPosition(Position position) {
            if (position != null && (lastPosition == null || position.compareTo(lastPosition) > 0)) {
                lastPosition = position;
            }
        }
    }
}
