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
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.PublishTrace;
import org.apache.bookkeeper.mledger.PublishTrace.Stage;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.Topic.PublishContext;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.buffer.AbortedTxnProcessor;
import org.apache.pulsar.broker.transaction.buffer.TransactionBuffer;
import org.apache.pulsar.broker.transaction.buffer.TransactionBufferReader;
import org.apache.pulsar.broker.transaction.buffer.TransactionMeta;
import org.apache.pulsar.broker.transaction.metadata.AbortedTxnRecord;
import org.apache.pulsar.broker.transaction.metadata.SegmentWatermark;
import org.apache.pulsar.broker.transaction.metadata.TxnHeader;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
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
 * older data. The end of a txn stores the watermark. Publishes without a txn store it at once only when
 * there is none, and otherwise at most once per {@link #WATERMARK_WRITE_INTERVAL_MS}: it only matters when
 * the segment is loaded again while a txn is open, whose recovery then hides the entries published since the
 * last write until that txn ends.
 *
 * <p><b>Recovery.</b> Load the durable watermark + aborted set; scan {@code /txn/op} for this
 * segment to discover any txns still open at the time of the previous shutdown (their first
 * positions aren't known — the in-memory watermark stays pinned at the durable value until they
 * resolve, or below the whole segment when there is no durable value); subscribe to the
 * segment-event stream. Nothing is readable, and no watermark is stored, before all of those txns
 * are known. The broker makes a segment available only once its recovery succeeded.
 *
 * <p><b>TC ordering contract.</b> There is a TOCTOU window between the header authorization read
 * and the {@code /txn/op} write: the TC may flip the header (commit or abort) in between. The op
 * record still lands. On commit that's harmless. On abort, the subsequent segment-event delivery
 * marks the txn ABORTED and the per-txn aborted record is written before the op record is deleted,
 * so {@link #isTxnAborted} filters subsequent reads. This relies on the TC publishing the segment
 * event <em>after</em> the header CAS.
 */
@CustomLog
public class MetadataTransactionBuffer implements TransactionBuffer {

    /** How long the watermark write for publishes without a txn waits, for those that follow. */
    @VisibleForTesting
    static final long WATERMARK_WRITE_INTERVAL_MS = 1000;

    private final PersistentTopic topic;
    private final ManagedLedger ledger;
    private final TxnMetadataStore txnStore;
    private final String segmentName;
    private final TopicTransactionBuffer.MaxReadPositionCallBack maxReadPositionCallBack;

    /** Null when no executor is reachable, see {@link #scheduleAbortedGc()}. */
    private final ScheduledExecutorService executor;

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

    /** Count of OPEN txns we discovered at recovery whose first position we don't know. */
    private int recoveryDiscoveredOpen;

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
     * Serialised chain for watermark-persist + op-record-cleanup. Each apply enqueues itself on the
     * tail (see {@link #enqueueStateUpdate}) so we never have two in-flight watermark CASes racing.
     */
    private CompletableFuture<Void> stateTail = CompletableFuture.completedFuture(null);

    /**
     * Whether a watermark write that {@link #requestWatermarkWriteLocked} asked for is scheduled or in progress.
     * Publishes meanwhile leave the watermark to it or to the one after it. Guarded by {@link #lock}.
     */
    private boolean watermarkWriteRequested;
    /** The latest scheduled watermark write. Guarded by {@link #lock}. */
    private ScheduledFuture<?> watermarkWriteTask;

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
        this.executor = brokerExecutor();
        recover();
        this.abortedGcTask = scheduleAbortedGc();
    }

    /**
     * Schedule the periodic aborted-record GC on the broker executor. Returns {@code null} when no
     * executor is reachable (e.g. a unit test with a mocked topic); such callers drive
     * {@link #pruneTrimmedAbortedTxns()} directly.
     */
    private ScheduledFuture<?> scheduleAbortedGc() {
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

        // 2. Load the aborted-txn set (scan by segment-scoped index range).
        CompletableFuture<Void> abortedLoad = watermarkLoad.thenCompose(__ ->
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

        // 3. Scan /txn/op for this segment to discover txns that were open at last shutdown.
        Map<String, Boolean> writeOpsByTxn = new ConcurrentHashMap<>();
        CompletableFuture<Void> opsLoad = abortedLoad.thenCompose(__ ->
                txnStore.listWritesBySegment(segmentName, new ScanConsumer() {
                    @Override
                    public void onNext(GetResult r) {
                        String txnIdKey = TxnPaths.txnIdFromOpPath(r.getStat().getPath());
                        if (txnIdKey != null) {
                            writeOpsByTxn.put(txnIdKey, Boolean.TRUE);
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

        // 4. For each discovered txn, fetch its header and seed the in-memory state.
        Map<String, TxnState> terminalTxns = new ConcurrentHashMap<>();
        opsLoad.thenCompose(__ -> {
            List<CompletableFuture<Void>> reads = new ArrayList<>();
            writeOpsByTxn.keySet().forEach(txnIdKey -> reads.add(
                    txnStore.getHeader(txnIdKey).thenAccept(opt ->
                            applyHeaderForRecovery(txnIdKey, opt, terminalTxns))));
            return FutureUtil.waitForAll(reads);
        })
        .thenAccept(__ -> {
            Position readable;
            synchronized (lock) {
                recovered = true;
                if (watermark != null) {
                    maxReadPosition = PositionFactory.create(watermark.ledgerId(), watermark.entryId());
                }
                recomputeMaxReadPositionLocked();
                readable = maxReadPosition;
                if (watermark != null) {
                    // For the plain entries that the previous owner of the segment didn't cover any more: without this,
                    // they could stay uncovered over any number of loads, and be hidden by a much later open txn
                    requestWatermarkWriteLocked(false);
                }
            }
            if (!readable.equals(PositionFactory.EARLIEST)) {
                maxReadPositionAdvanced(readable);
                resetLastDispatchablePosition();
            }
            // Terminal txns with leftover /txn/op records still need their outcome materialised and the
            // records cleaned up. That stores the watermark, so it can only start now that all open txns
            // are known.
            terminalTxns.forEach(this::enqueueApplyTerminal);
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

    private void applyHeaderForRecovery(String txnIdKey, Optional<Versioned<TxnHeader>> opt,
                                        Map<String, TxnState> terminalTxns) {
        TxnState state = opt.map(v -> v.value().getState()).orElse(TxnState.ABORTED);
        synchronized (lock) {
            TxnEntry entry = new TxnEntry(state);
            if (state == TxnState.OPEN) {
                entry.recoveryDiscovered = true;
                recoveryDiscoveredOpen++;
            } else if (state == TxnState.ABORTED) {
                // Hydrate the aborted set now, under the lock, so isTxnAborted is correct the
                // instant recoveryFuture completes. The terminal apply that would otherwise add
                // this txn runs later on stateTail (after recovery completes), leaving a window
                // in which the txn's data — which isn't watermark-pinned, since ABORTED entries
                // don't set recoveryDiscovered — would read as visible. add() is idempotent with
                // applyTerminalNow's aborted-set update.
                abortedTxns.add(txnIdKey);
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
                    ledgerAppendCompleted(append, position);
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
            return writeOpRecord(txnId, txnIdKey, trace);
        })
                .whenComplete((__, opWriteFailure) -> append.opWriteCompleted(opWriteFailure));
        return published;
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

        void opWriteCompleted(Throwable failure) {
            synchronized (lock) {
                opWriteDone = true;
                opWriteFailure = failure;
            }
            handOverPendingPublishes();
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

    private CompletableFuture<Stat> writeOpRecord(TxnID txnId, String txnIdKey, PublishTrace trace) {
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
                txns.putIfAbsent(txnIdKey, new TxnEntry(state));
            }
            return state;
        });
    }

    /**
     * Hand an append's entry to the ledger, unless its txn was resolved while the append waited for
     * the ones before it. The outcome is applied with the positions known by then, so an entry
     * appended afterwards would escape it: an aborted txn's would sit above its aborted record, and be
     * read as committed once the record is pruned because the ledger trimmed past it. The txn is
     * checked, and the entry handed over, under the lock {@link #applyTerminalNow} reads the positions
     * under, so no outcome is applied in between.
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
            } else if (entry == null || entry.state != TxnState.OPEN) {
                failure = new BrokerServiceException.NotAllowedException("Transaction " + append.txnId
                        + " is already " + (entry == null ? "resolved" : entry.state.toString()) + " — TxnConflict");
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

    /** Tracks the position of an append, or null when it failed. */
    private void ledgerAppendCompleted(TxnAppend append, Position position) {
        Position advancedTo;
        synchronized (lock) {
            TxnEntry entry = append.appendedTo;
            // Only an OPEN, non-recovery entry tracks positions. Recovery-discovered entries pin
            // at the watermark and shouldn't be re-keyed by later appends (we don't know the
            // earliest position).
            if (entry == null || entry != txns.get(append.txnIdKey) || entry.state != TxnState.OPEN
                    || entry.recoveryDiscovered) {
                return;
            }
            if (position != null) {
                entry.appendCompleted(position);
            } else if (append.rejected) {
                entry.appendRejected();
            } else {
                entry.appendFailed();
            }
            advancedTo = recomputeMaxReadPositionLocked();
            if (advancedTo != null) {
                // Over entries published without a txn while this txn's first position wasn't known
                requestWatermarkWriteLocked(false);
            }
        }
        if (advancedTo != null) {
            maxReadPositionAdvanced(advancedTo);
            resetLastDispatchablePosition();
        }
    }

    // ---- Reconcile (event-driven) -----------------------------------------

    private void triggerReconcile() {
        if (closed || !recoveryFuture.isDone() || recoveryFuture.isCompletedExceptionally()) {
            return;
        }
        Set<String> snapshot;
        synchronized (lock) {
            snapshot = new HashSet<>();
            for (Map.Entry<String, TxnEntry> e : txns.entrySet()) {
                if (e.getValue().state == TxnState.OPEN) {
                    snapshot.add(e.getKey());
                }
            }
        }
        if (snapshot.isEmpty()) {
            return;
        }
        List<CompletableFuture<Void>> reads = new ArrayList<>(snapshot.size());
        for (String txnIdKey : snapshot) {
            reads.add(txnStore.getHeader(txnIdKey).thenAccept(opt -> {
                TxnState newState = opt.map(v -> v.value().getState()).orElse(TxnState.ABORTED);
                if (newState.isTerminal()) {
                    enqueueApplyTerminal(txnIdKey, newState);
                }
            }));
        }
        FutureUtil.waitForAll(reads).whenComplete((__, err) -> {
            if (err != null) {
                log.warn().attr("segment", segmentName).exception(err).log("Reconcile encountered error");
            }
        });
    }

    /**
     * Enqueue the durable side-effects for a txn that has been observed terminal: write the
     * aborted record (if any), advance the persisted watermark, delete the {@code /txn/op}
     * records. Serialised through {@link #stateTail} so concurrent applies don't race the
     * watermark CAS.
     */
    private void enqueueApplyTerminal(String txnIdKey, TxnState newState) {
        enqueueStateUpdate(() -> applyTerminalNow(txnIdKey, newState),
                err -> log.warn().attr("segment", segmentName).attr("txnId", txnIdKey)
                        .exception(err).log("Apply-terminal failed; will retry on next reconcile"));
    }

    /**
     * Runs the update after the ones enqueued before it. Not to be called with {@link #lock} held: without an
     * earlier update in progress, the update starts before this returns, and it calls the topic.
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

    private CompletableFuture<Void> applyTerminalNow(String txnIdKey, TxnState newState) {
        // Snapshot the entry under the lock — we need its positions / recovery flag to decide
        // what to persist.
        boolean alreadyTerminal;
        Position advancedTo = null;
        Position lastPos;
        synchronized (lock) {
            TxnEntry entry = txns.get(txnIdKey);
            if (entry == null) {
                return CompletableFuture.completedFuture(null);
            }
            alreadyTerminal = entry.state.isTerminal();
            lastPos = entry.lastPosition;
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
                    abortedTxns.add(txnIdKey);
                }
                advancedTo = recomputeMaxReadPositionLocked();
            } else if (newState == TxnState.ABORTED) {
                // Idempotent path — header re-confirms ABORTED. Make sure the in-memory set holds
                // it (e.g. after an in-memory rebuild that lost the set).
                abortedTxns.add(txnIdKey);
            }
            // Drop the now-terminal entry so the cache stays bounded by the open-txn count rather
            // than growing for the segment's lifetime. This is safe: recomputeMaxReadPositionLocked
            // only consults OPEN entries, and isTxnAborted reads the separate abortedTxns set (an
            // aborted txn stays there, a committed/unknown one correctly reads as visible). The
            // positions needed for the durable side-effects below were already captured above.
            txns.remove(txnIdKey);
        }
        if (advancedTo != null) {
            maxReadPositionAdvanced(advancedTo);
            resetLastDispatchablePosition();
        }
        if (deleted) {
            // The segment is being deleted along with its state: skip the durable side effects. Should the topic
            // delete fail, the topic keeps serving with the outcome applied in memory, and the op records left in
            // place let the transaction be recovered when the topic is loaded again.
            return CompletableFuture.completedFuture(null);
        }

        // Persist aborted record if this is an abort.
        CompletableFuture<Void> persistAborted = (newState == TxnState.ABORTED)
                ? persistAbortedRecord(txnIdKey, lastPos)
                : CompletableFuture.completedFuture(null);

        return persistAborted
                .thenCompose(__ -> persistWatermarkIfAdvanced())
                .thenCompose(__ -> txnStore.deleteWriteOpsForSegmentAndTxn(segmentName, txnIdKey));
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
        return txnStore.putAbortedTxn(segmentName, txnIdKey, maxLedger, maxEntry).thenApply(s -> null);
    }

    /**
     * If the in-memory watermark position has advanced beyond the durable one, CAS-write the new
     * value. Idempotent and self-skipping when there's nothing to do.
     */
    private CompletableFuture<Void> persistWatermarkIfAdvanced() {
        SegmentWatermark toWrite;
        long expectedVersion;
        synchronized (lock) {
            if (!hasWatermarkToWriteLocked()) {
                return CompletableFuture.completedFuture(null);
            }
            toWrite = new SegmentWatermark(maxReadPosition.getLedgerId(), maxReadPosition.getEntryId());
            expectedVersion = watermarkVersion;
        }
        Optional<Long> expected = Optional.of(expectedVersion);
        return txnStore.casSegmentWatermark(segmentName, toWrite, expected)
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
                        // Re-read so the next enqueued apply CASes against the current version
                        // instead of looping on the stale one. Still propagate this failure so the
                        // caller logs+retries; the retry now has a fresh version to work with.
                        return txnStore.getSegmentWatermark(segmentName).thenAccept(opt -> {
                            synchronized (lock) {
                                if (opt.isPresent()) {
                                    watermark = opt.get().value();
                                    watermarkVersion = opt.get().version();
                                } else {
                                    // The record was deleted (a versioned write of a missing record fails
                                    // with BadVersion too): the next CAS creates it again.
                                    watermark = null;
                                    watermarkVersion = -1L;
                                }
                            }
                        }).thenCompose(__ -> FutureUtil.failedFuture(cause));
                    }
                    return FutureUtil.failedFuture(cause);
                });
    }

    /** Whether maxReadPosition is above the durable watermark. */
    private boolean hasWatermarkToWriteLocked() {
        // Without a durable watermark, recovery-discovered open txns hold the position below the whole segment:
        // there is nothing to store until they resolve.
        if (deleted || !recovered || maxReadPosition == null || maxReadPosition.equals(PositionFactory.EARLIEST)) {
            return false;
        }
        return watermark == null || maxReadPosition.compareTo(
                PositionFactory.create(watermark.ledgerId(), watermark.entryId())) > 0;
    }

    /**
     * Has the watermark written after {@link #WATERMARK_WRITE_INTERVAL_MS} with the position of that time, unless
     * such a write is already on its way.
     *
     * @param atOnceIfMissing write it now when there is no durable watermark
     * @return whether the caller is to call {@link #writeRequestedWatermark} once it released {@link #lock}
     */
    private boolean requestWatermarkWriteLocked(boolean atOnceIfMissing) {
        if (watermarkWriteRequested || closed || !hasWatermarkToWriteLocked()) {
            return false;
        }
        if (atOnceIfMissing && watermark == null) {
            watermarkWriteRequested = true;
            return true;
        }
        if (executor == null) {
            return false;
        }
        try {
            watermarkWriteTask = executor.schedule(
                    Runnables.catchingAndLoggingThrowables(this::writeRequestedWatermark),
                    WATERMARK_WRITE_INTERVAL_MS, TimeUnit.MILLISECONDS);
            watermarkWriteRequested = true;
        } catch (RejectedExecutionException e) {
            log.debug().attr("segment", segmentName).log("No watermark write, the broker is shutting down");
        }
        return false;
    }

    /** Not to be called with {@link #lock} held, see {@link #enqueueStateUpdate}. */
    private void writeRequestedWatermark() {
        Consumer<Throwable> onFailure = err -> log.warn().attr("segment", segmentName).exception(err)
                .log("Watermark persist failed; will retry");
        enqueueStateUpdate(() ->
                // Not once the topic is closed: the segment's next owner may have read the watermark by then
                FutureUtil.supplySafely(() -> closed ? CompletableFuture.<Void>completedFuture(null)
                                : persistWatermarkIfAdvanced())
                        .handle((__, err) -> {
                            if (err != null) {
                                onFailure.accept(err);
                            }
                            synchronized (lock) {
                                watermarkWriteRequested = false;
                                // For the publishes since the write began, or after it failed
                                requestWatermarkWriteLocked(false);
                            }
                            return null;
                        }), onFailure);
    }

    // ---- maxReadPosition ---------------------------------------------------

    /** Returns maxReadPosition if it moved forward, for {@link #maxReadPositionAdvanced}, and null otherwise. */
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
        boolean writeWatermark;
        synchronized (lock) {
            advancedTo = recomputeMaxReadPositionLocked();
            writeWatermark = requestWatermarkWriteLocked(true);
        }
        if (advancedTo != null) {
            maxReadPositionAdvanced(advancedTo);
        }
        if (writeWatermark) {
            writeRequestedWatermark();
        }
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
            if (watermarkWriteTask != null) {
                watermarkWriteTask.cancel(false);
            }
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
        List<String> toPrune = Collections.synchronizedList(new ArrayList<>());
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
                            toPrune.add(txnIdKey);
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
                    if (toPrune.isEmpty()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    synchronized (lock) {
                        toPrune.forEach(abortedTxns::remove);
                    }
                    List<CompletableFuture<Void>> deletes = new ArrayList<>(toPrune.size());
                    for (String txnIdKey : toPrune) {
                        deletes.add(txnStore.deleteAbortedTxn(segmentName, txnIdKey));
                    }
                    return FutureUtil.waitForAll(deletes);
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

    private static final class TxnEntry {
        TxnState state;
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
        /** Latest position the TB itself has seen on this segment for this txn. */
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
            if (lastPosition == null || position.compareTo(lastPosition) > 0) {
                lastPosition = position;
            }
        }

        void appendFailed() {
            appendsInLedger--;
            // Not a proof that the entry isn't in the ledger: a recovery of the ledger, by a seal or by the next load,
            // can still find it. So lastConfirmedBefore stays until the txn ends.
            appendFailed = true;
        }
    }
}
