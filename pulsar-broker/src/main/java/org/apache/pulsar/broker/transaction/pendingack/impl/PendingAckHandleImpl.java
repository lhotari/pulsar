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

import static org.apache.bookkeeper.mledger.impl.AckSetStateUtil.createPositionWithAckSet;
import static org.apache.bookkeeper.mledger.impl.AckSetStateUtil.getAckSetArrayOrNull;
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.andAckSet;
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.compareToWithAckSet;
import static org.apache.bookkeeper.mledger.util.PositionAckSetUtil.isAckSetOverlap;
import com.google.common.annotations.VisibleForTesting;
import io.github.merlimat.slog.Logger;
import io.netty.util.Timer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import lombok.Getter;
import org.apache.bookkeeper.client.api.BKException;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorResetInProgressException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetState;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.collections4.map.LinkedMap;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.NotAllowedException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckHandle;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckHandleStats;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TransactionInPendingAckStats;
import org.apache.pulsar.common.policies.data.TransactionPendingAckStats;
import org.apache.pulsar.common.stats.PositionInPendingAckStats;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.RecoverTimeRecord;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.transaction.common.exception.TransactionConflictException;

/**
 * The default implementation of {@link PendingAckHandle}.
 */
public class PendingAckHandleImpl extends PendingAckHandleState implements PendingAckHandle {

    private static final Logger LOG = Logger.get(PendingAckHandleImpl.class);
    private final Logger log;

    /**
     * Each open transaction keeps its own positions, ack sets and batch sizes. The merged mask in
     * {@link #individualAckPositions} may be pruned before the transaction finishes. The position used as
     * the key holds the transaction's ack set, which is updated in place for subsequent acks of the same batch.
     * It is a copy if it has an ack set: the record of a request is written after its acks were added here.
     * <p>
     * All mutations, including store replay on {@link #internalPinnedExecutor}, must hold the handle's
     * monitor because the cursor reset callback iterates both maps on another thread.
     */
    private LinkedMap<TxnID, Map<Position, MutablePair<Position, Integer>>> individualAckOfTransaction;

    /**
     * The committed transactions of {@link #individualAckOfTransaction} whose acks the cursor has got. They are removed
     * on {@link #internalPinnedExecutor} after the cursor has answered. A reset that completes before that removes them
     * itself: it has undone the acks, or the cursor has got them after it was reset. Guarded by this.
     */
    private final Set<TxnID> individualCommitsInCursor = new HashSet<>();

    /** Counts the calls of {@link #rebuildIndividualAckPositionsAfterReset()}. Guarded by this. */
    private long completedCursorResets;

    /**
     * The map is for individual ack of positions for transaction.
     * <p>
     *     When no batch position was acked by transaction, it will be checked to see if it exists in the map.
     *     If it exits in the map, prove than it has been acked by another transaction. Broker will throw the
     *     TransactionConflictException {@link TransactionConflictException}.
     *     If it does not exits int the map, the position will be added to the map.
     * <p>
     *     When batch position was acked by transaction, it will be checked to see if it exists in the map.
     *     <p>
     *         If it exits in the map, it will checked to see if it duplicates the existing bit set point.
     *         If it exits at the bit set point, broker will throw the
     *         TransactionConflictException {@link TransactionConflictException}.
     *         If it exits at the bit set point, the bit set of the acked position will do the operation `and` for the
     *         two positions bit set.
     *     <p>
     *         If it does not exits the map, the position will be added to the map.
     */
    private volatile ConcurrentSkipListMap<Position, MutablePair<Position, Integer>> individualAckPositions;

    /**
     * The map is for transaction with position witch was cumulative acked by this transaction.
     * Only one cumulative ack position was acked by one transaction at the same time.
     */
    private Pair<TxnID, Position> cumulativeAckOfTransaction;

    /**
     * Used during the replay of the entries from before a cursor reset: the mark-delete position that the commits had
     * reached. The replay doesn't move the cursor there, and needs the position for cumulative acks that were rejected
     * because of it. Older versions wrote records of them, and nothing in the log releases these acks.
     */
    Position markDeletedBeforeCursorReset = PositionFactory.EARLIEST;

    private final String topicName;

    private final String subName;

    private final PersistentSubscription persistentSubscription;

    /**
     * Whether the cursor keeps acks of a part of a batch. If not, only {@link #individualAckPositions} has those of
     * committed transactions and those without a transaction, so it can't be built again without losing them.
     */
    private final boolean cursorKeepsBatchIndexAcks;

    private CompletableFuture<PendingAckStore> pendingAckStoreFuture;

    private final CompletableFuture<PendingAckHandle> pendingAckHandleCompletableFuture = new CompletableFuture<>();

    private final TransactionPendingAckStoreProvider pendingAckStoreProvider;

    private final BlockingQueue<Runnable> acceptQueue = new LinkedBlockingDeque<>();

    /**
     * The map is used to store the lowWaterMarks which key is TC ID and value is lowWaterMark of the TC.
     */
    private final ConcurrentHashMap<Long, Long> lowWaterMarks = new ConcurrentHashMap<>();

    private final Semaphore handleLowWaterMark = new Semaphore(1);

    @Getter
    private final ExecutorService internalPinnedExecutor;

    private final PendingAckHandleStats handleStats;

    public final RecoverTimeRecord recoverTime = new RecoverTimeRecord();

    private final long pendingAckInitFailureBackoffInitialTimeInMs = 100;

    public final Backoff backoff = Backoff.builder()
            .initialDelay(Duration.ofMillis(pendingAckInitFailureBackoffInitialTimeInMs))
            .build();

    private final Timer transactionOpTimer;

    public PendingAckHandleImpl(PersistentSubscription persistentSubscription) {
        super(State.None);
        this.topicName = persistentSubscription.getTopicName();
        this.subName = persistentSubscription.getName();
        this.persistentSubscription = persistentSubscription;
        this.log = LOG.with()
                .attr("topic", topicName)
                .attr("subscription", subName)
                .build();
        var pulsar = persistentSubscription.getTopic().getBrokerService().getPulsar();
        internalPinnedExecutor = pulsar.getTransactionExecutorProvider().getExecutor(this);

        this.cursorKeepsBatchIndexAcks = pulsar.getConfig().isAcknowledgmentAtBatchIndexLevelEnabled();
        this.handleStats = PendingAckHandleStats.create(
                topicName, subName, pulsar.getConfig().isExposeTopicLevelMetricsInPrometheus());

        this.pendingAckStoreProvider = pulsar.getTransactionPendingAckStoreProvider();
        transactionOpTimer = pulsar.getTransactionTimer();
        init();
    }

    private void init() {
        pendingAckStoreProvider.checkInitializedBefore(persistentSubscription)
                .thenAcceptAsync(init -> {
                    if (init) {
                        initPendingAckStore();
                    } else {
                        completeHandleFuture();
                    }
                }, internalPinnedExecutor)
                .exceptionallyAsync(e -> {
                    Throwable t = FutureUtil.unwrapCompletionException(e);
                    // Handling the exceptions in `exceptionHandleFuture`,
                    // it will be helpful to make the exception handling clearer.
                    exceptionHandleFuture(t);
                    return null;
                }, internalPinnedExecutor)
                .exceptionally(this::failHandleFutureIfRejected);
    }

    /**
     * The init stages above are handed to {@link #internalPinnedExecutor}, which is shut down when the broker closes.
     * A rejected stage fails its future without running the handler, so no stage on that executor completes the
     * handle future. This plain (non-async) fallback ends the chain on the calling thread so that the handle future
     * is never left pending.
     */
    private Void failHandleFutureIfRejected(Throwable e) {
        if (!pendingAckHandleCompletableFuture.isDone()) {
            exceptionHandleFuture(FutureUtil.unwrapCompletionException(e));
        }
        return null;
    }

    /**
     * A closed handle doesn't open or replay its store, so nothing else completes the handle future. The consumers that
     * wait for it need the error to subscribe again once the topic is loaded. {@link #closeAsync()} must not fail the
     * future itself: without a store, {@link #init()} still completes it, and the subscription needs that to accept
     * consumers again if the close or the deletion fails afterwards.
     */
    private void failHandleFutureIfClosed() {
        if (checkIfClose()) {
            pendingAckHandleCompletableFuture.completeExceptionally(
                    new ServiceUnitNotReadyException("PendingAckHandle have been closed!"));
        }
    }

    private void initPendingAckStore() {
        CompletableFuture<PendingAckStore> storeFuture = null;
        synchronized (this) {
            if (changeToInitializingState()) {
                // Publish ownership before calling the provider so closeAsync() also waits for a store
                // whose creation has started but whose future has not yet been returned.
                storeFuture = new CompletableFuture<>();
                this.pendingAckStoreFuture = storeFuture;
            }
        }
        if (storeFuture == null) {
            // Outside the lock, because this runs the callbacks of the waiting consumers.
            failHandleFutureIfClosed();
            return;
        }
        storeFuture.thenAccept(pendingAckStore -> {
            if (!checkIfClose()) {
                recoverTime.setRecoverStartTime(System.currentTimeMillis());
                pendingAckStore.replayAsync(this, internalPinnedExecutor);
            } else {
                failHandleFutureIfClosed();
            }
        }).exceptionallyAsync(e -> {
            exceptionHandleFuture(FutureUtil.unwrapCompletionException(e));
            return null;
        }, internalPinnedExecutor).exceptionally(this::failHandleFutureIfRejected);
        try {
            FutureUtil.completeAfter(storeFuture, pendingAckStoreProvider.newPendingAckStore(persistentSubscription));
        } catch (Exception e) {
            storeFuture.completeExceptionally(e);
        }
    }

    private void addIndividualAcknowledgeMessageRequest(TxnID txnID,
                                                        List<MutablePair<Position, Integer>> positions,
                                                        CompletableFuture<Void> completableFuture) {
        acceptQueue.add(() -> internalIndividualAcknowledgeMessage(txnID, positions, completableFuture));
    }

    private void internalIndividualAcknowledgeMessage(TxnID txnID, List<MutablePair<Position, Integer>> positions,
                                                      CompletableFuture<Void> completableFuture) {
        if (txnID == null) {
            completableFuture.completeExceptionally(new NotAllowedException("txnID can not be null."));
            return;

        }
        if (positions == null) {
            completableFuture.completeExceptionally(new NotAllowedException("Positions can not be null."));
            return;
        }

        List<MutablePair<Position, Integer>> acks = withoutPartsOfWholeMessages(positions);
        completeOnPinnedExecutor(readyStore().thenCompose(pendingAckStore ->
                reserveIndividualAcks(pendingAckStore, txnID, acks, true).thenCompose(__ ->
                        pendingAckStore.appendIndividualAck(txnID, acks))), completableFuture);
    }

    /**
     * Removes the acks of parts of a message that the same request acknowledges as a whole, so that they are neither
     * added to the pending acks nor recorded.
     */
    private static List<MutablePair<Position, Integer>> withoutPartsOfWholeMessages(
            List<MutablePair<Position, Integer>> positions) {
        long wholeCount = positions.stream().filter(ack -> getAckSetArrayOrNull(ack.left) == null).count();
        if (wholeCount == 0 || wholeCount == positions.size()) {
            return positions;
        }
        Set<Position> wholeMessages = positions.stream().filter(ack -> getAckSetArrayOrNull(ack.left) == null)
                .map(MutablePair::getLeft).collect(Collectors.toSet());
        return positions.stream().filter(ack -> getAckSetArrayOrNull(ack.left) == null
                || !wholeMessages.contains(ack.left)).toList();
    }

    /**
     * Completes on the pinned executor, so that the caller can append the record before anything else happens there.
     */
    private CompletableFuture<Void> reserveIndividualAcks(PendingAckStore pendingAckStore, TxnID txnID,
                                                          List<MutablePair<Position, Integer>> positions,
                                                          boolean applyOtherTxnsIfTerminal) {
        String conflict;
        List<TxnID> otherTxns = List.of();
        synchronized (this) {
            conflict = findIndividualAckConflict(txnID, positions);
            if (conflict == null) {
                handleIndividualAck(txnID, positions);
                return CompletableFuture.completedFuture(null);
            }
            if (applyOtherTxnsIfTerminal && individualAckOfTransaction != null) {
                otherTxns = individualAckOfTransaction.entrySet().stream()
                        .filter(entry -> !entry.getKey().equals(txnID)
                                && positions.stream().anyMatch(ack -> entry.getValue().containsKey(ack.left)))
                        .map(Map.Entry::getKey).toList();
            }
        }
        if (otherTxns.isEmpty()) {
            log.error(conflict);
            return CompletableFuture.failedFuture(new TransactionConflictException(conflict));
        }
        // The other transactions may already be committed or aborted, with the outcome not applied here yet: apply it
        // first, then check again.
        return checkAgainAfter(
                FutureUtil.waitForAll(otherTxns.stream().map(pendingAckStore::applyIfTerminal).toList()), (__, e) -> {
                    if (e != null) {
                        log.warn()
                                .attr("txnId", txnID)
                                .exception(e)
                                .log("Failed to apply the outcome of the transactions holding the messages");
                    }
                    return reserveIndividualAcks(pendingAckStore, txnID, positions, false);
                });
    }

    /**
     * Runs the second check of an ack that was in conflict, on the pinned executor like the first one. If there is
     * nothing to wait for, as with the store of regular topics, it runs at once: an abort of the ack's own transaction
     * that is queued already would otherwise write its mark first, and nothing would release the ack after a reload.
     */
    private CompletableFuture<Void> checkAgainAfter(CompletableFuture<Void> applied,
            BiFunction<Void, Throwable, CompletableFuture<Void>> secondCheck) {
        return (applied.isDone() ? applied.handle(secondCheck)
                : applied.handleAsync(secondCheck, internalPinnedExecutor)).thenCompose(reserved -> reserved);
    }

    /**
     * Fails unless the handle is ready. The acks that are queued during the replay also run if the replay fails, on
     * the thread that reports it, and must not be reserved then. All others run on the pinned executor.
     */
    private CompletableFuture<PendingAckStore> readyStore() {
        return this.pendingAckStoreFuture.thenCompose(pendingAckStore -> checkIfReady()
                ? CompletableFuture.completedFuture(pendingAckStore)
                : CompletableFuture.failedFuture(new ServiceUnitNotReadyException("PendingAckHandle isn't ready!")));
    }

    /**
     * Completes the future of an ack after its record was written. The ack is reserved before that: it is checked and
     * added to the state in one step, and then its record is written. A rejected ack has no record, the records and the
     * marks are in the order of the decisions, and no other ack can get in between.
     *
     * <p>If the write fails, the ack stays reserved, since it isn't known whether the record exists. The end of the
     * transaction releases it.
     */
    private void completeOnPinnedExecutor(CompletableFuture<Void> written, CompletableFuture<Void> ackFuture) {
        written.whenCompleteAsync((__, e) -> {
            if (e != null) {
                ackFuture.completeExceptionally(FutureUtil.unwrapCompletionException(e));
            } else {
                ackFuture.complete(null);
            }
        }, internalPinnedExecutor).exceptionally(e -> {
            // The executor may have rejected the task
            ackFuture.completeExceptionally(FutureUtil.unwrapCompletionException(e));
            return null;
        });
    }

    /**
     * Returns why the acks can't be accepted: a message is acknowledged already, by a committed transaction or without
     * one, or it is in the pending ack state. Returns null if there is no conflict.
     */
    private String findIndividualAckConflict(TxnID txnID, List<MutablePair<Position, Integer>> positions) {
        for (MutablePair<Position, Integer> ack : positions) {
            Position position = ack.left;
            log.debug()
                    .attr("position", position)
                    .attr("txnId", txnID)
                    .log("individualAcknowledgeMessage");
            String errorPrefix = "[" + topicName + "][" + subName + "] Transaction:" + txnID + " try to ack ";
            if (persistentSubscription.getCursor().isMessageDeleted(position)) {
                return errorPrefix + "message:" + position + " already acked before.";
            }
            MutablePair<Position, Integer> pending =
                    individualAckPositions != null ? individualAckPositions.get(position) : null;
            long[] positionAckSet = getAckSetArrayOrNull(position);
            if (positionAckSet == null) {
                if (pending != null) {
                    return errorPrefix + "message:" + position + " in pending ack status.";
                }
                continue;
            }
            // The bits above the batch size are set, so that they don't count as an overlap
            BitSetRecyclable bitSetRecyclable = BitSetRecyclable.valueOf(positionAckSet);
            if (ack.right > bitSetRecyclable.size()) {
                bitSetRecyclable.set(ack.right);
            }
            bitSetRecyclable.set(ack.right, bitSetRecyclable.size());
            long[] ackSetOverlap = bitSetRecyclable.toLongArray();
            bitSetRecyclable.recycle();
            if (isAckSetOverlap(ackSetOverlap,
                    persistentSubscription.getCursor().getBatchPositionAckSet(position))) {
                return errorPrefix + "message:" + position + " already acked before.";
            }
            long[] pendingAckSet = pending != null ? getAckSetArrayOrNull(pending.getLeft()) : null;
            if (pending != null && (pendingAckSet == null || isAckSetOverlap(pendingAckSet, ackSetOverlap))) {
                return errorPrefix + "batch message:" + position + " in pending ack status.";
            }
        }
        return null;
    }

    @Override
    public CompletableFuture<Void> individualAcknowledgeMessage(TxnID txnID,
                                                                List<MutablePair<Position, Integer>> positions) {
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        internalPinnedExecutor.execute(() -> {
            if (!checkIfReady()) {
                switch (state) {
                    case Initializing:
                        addIndividualAcknowledgeMessageRequest(txnID, positions, completableFuture);
                        return;
                    case None:
                        addIndividualAcknowledgeMessageRequest(txnID, positions, completableFuture);
                        initPendingAckStore();
                        return;
                    case Error:
                        completableFuture.completeExceptionally(
                                new ServiceUnitNotReadyException("PendingAckHandle not replay error!"));
                        return;
                    case Close:
                        completableFuture.completeExceptionally(
                                new ServiceUnitNotReadyException("PendingAckHandle have been closed!"));
                        return;
                    default:
                        break;
                }
            }
            internalIndividualAcknowledgeMessage(txnID, positions, completableFuture);
        });
        return completableFuture;
    }

    private void addCumulativeAcknowledgeMessageRequest(TxnID txnID,
                                                        List<Position> positions,
                                                        CompletableFuture<Void> completableFuture) {
        acceptQueue.add(() -> internalCumulativeAcknowledgeMessage(txnID, positions, completableFuture));
    }

    public void internalCumulativeAcknowledgeMessage(TxnID txnID,
                                                     List<Position> positions,
                                                     CompletableFuture<Void> completableFuture) {
        if (txnID == null) {
            completableFuture.completeExceptionally(new NotAllowedException("TransactionID can not be null."));
            return;
        }
        if (positions == null) {
            completableFuture.completeExceptionally(new NotAllowedException("Positions can not be null."));
            return;
        }

        if (positions.size() != 1) {
            String errorMsg = "[" + topicName + "][" + subName + "] Transaction:" + txnID
                    + " invalid cumulative ack received with multiple message ids.";
            log.error(errorMsg);
            completableFuture.completeExceptionally(new NotAllowedException(errorMsg));
            return;
        }

        Position position = positions.get(0);

        completeOnPinnedExecutor(readyStore().thenCompose(pendingAckStore ->
                reserveCumulativeAck(pendingAckStore, txnID, position, true).thenCompose(__ ->
                        pendingAckStore.appendCumulativeAck(txnID, position))), completableFuture);
    }

    /**
     * Completes on the pinned executor, so that the caller can append the record before anything else happens there.
     */
    private CompletableFuture<Void> reserveCumulativeAck(PendingAckStore pendingAckStore, TxnID txnID,
                                                         Position position, boolean applyOtherTxnIfTerminal) {
        log.debug()
                .attr("txnId", txnID)
                .attr("position", position)
                .log("cumulativeAcknowledgeMessage");
        if (position.compareTo(persistentSubscription.getCursor().getMarkDeletedPosition()) <= 0) {
            String errorMsg = "[" + topicName + "][" + subName + "] Transaction:" + txnID
                    + " try to cumulative ack position: " + position + " within range of cursor's "
                    + "markDeletePosition: "
                    + persistentSubscription.getCursor().getMarkDeletedPosition();
            log.error(errorMsg);
            return CompletableFuture.failedFuture(new TransactionConflictException(errorMsg));
        }

        if (cumulativeAckOfTransaction != null && (!cumulativeAckOfTransaction.getKey().equals(txnID)
                || compareToWithAckSet(position, cumulativeAckOfTransaction.getValue()) <= 0)) {
            TxnID otherTxnID = cumulativeAckOfTransaction.getKey();
            if (applyOtherTxnIfTerminal && !otherTxnID.equals(txnID)) {
                // The other transaction may already be committed or aborted, with the outcome not applied here
                // yet: apply it first, then check again.
                return checkAgainAfter(pendingAckStore.applyIfTerminal(otherTxnID), (__, e) -> {
                    if (e != null) {
                        log.warn()
                                .attr("txnId", otherTxnID)
                                .exception(e)
                                .log("Failed to apply the outcome of the transaction holding the cumulative ack");
                    }
                    return reserveCumulativeAck(pendingAckStore, txnID, position, false);
                });
            }
            String errorMsg = "[" + topicName + "][" + subName + "] Transaction:" + txnID
                    + " try to cumulative batch ack position: " + position + " within range of current "
                    + "currentPosition: " + cumulativeAckOfTransaction.getValue();
            log.error(errorMsg);
            return CompletableFuture.failedFuture(new TransactionConflictException(errorMsg));
        }

        handleCumulativeAck(txnID, position);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<Void> cumulativeAcknowledgeMessage(TxnID txnID, List<Position> positions) {
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        internalPinnedExecutor.execute(() -> {
            if (!checkIfReady()) {
                switch (state) {
                    case Initializing:
                        addCumulativeAcknowledgeMessageRequest(txnID, positions, completableFuture);
                        return;
                    case None:
                        addCumulativeAcknowledgeMessageRequest(txnID, positions, completableFuture);
                        initPendingAckStore();
                        return;
                    case Error:
                        completableFuture.completeExceptionally(
                                new ServiceUnitNotReadyException("PendingAckHandle not replay error!"));
                        return;
                    case Close:
                        completableFuture.completeExceptionally(
                                new ServiceUnitNotReadyException("PendingAckHandle have been closed!"));
                        return;
                    default:
                        break;
                }
            }
            internalCumulativeAcknowledgeMessage(txnID, positions, completableFuture);
        });

        return completableFuture;
    }

    private void addCommitTxnRequest(TxnID txnId, Map<String, Long> properties, long lowWaterMark,
                                    CompletableFuture<Void> completableFuture) {
        acceptQueue.add(() -> internalCommitTxn(txnId, properties, lowWaterMark, completableFuture));
    }

    /**
     * Commits what the transaction itself holds: its cumulative ack, then its individual acks, each with a mark of its
     * own. Each part is cleared after its own success, so that a retry after a failure does only the rest.
     */
    private void internalCommitTxn(TxnID txnID, Map<String, Long> properties, long lowWaterMark,
                                   CompletableFuture<Void> commitFuture) {
        boolean hasCumulativeAck = hasCumulativeAck(txnID);
        boolean hasIndividualAcks = hasIndividualAcks(txnID);
        pendingAckStoreFuture.thenCompose(pendingAckStore -> {
            CompletableFuture<Void> cumulativeAckCommitted = hasCumulativeAck
                    ? commitCumulativeAck(pendingAckStore, txnID, properties)
                    : CompletableFuture.completedFuture(null);
            // It's valid to commit a transaction without any acks here
            return hasCumulativeAck && !hasIndividualAcks ? cumulativeAckCommitted
                    : cumulativeAckCommitted.thenCompose(__ ->
                            commitIndividualAcks(pendingAckStore, txnID, properties));
        }).whenComplete((__, e) -> {
            if (e != null) {
                log.error()
                        .attr("txnId", txnID)
                        .exception(e)
                        .log("Transaction pending ack store commit fail!");
                commitFuture.completeExceptionally(FutureUtil.unwrapCompletionException(e));
                return;
            }
            commitFuture.complete(null);
            handleLowWaterMark(txnID, lowWaterMark);
        });
    }

    private CompletableFuture<Void> commitCumulativeAck(PendingAckStore pendingAckStore, TxnID txnID,
                                                        Map<String, Long> properties) {
        return pendingAckStore.appendCommitMark(txnID, AckType.Cumulative).thenComposeAsync(__ -> {
            log.debug()
                    .attr("txnId", txnID)
                    .log("Transaction pending ack store commit cumulative success");
            // another commit or abort may have cleared it while the commit mark was being written
            return hasCumulativeAck(txnID) ? acknowledgeCumulativeAckOfTransaction(properties)
                    : CompletableFuture.<Void>completedFuture(null);
        }, internalPinnedExecutor).thenRunAsync(() -> clearCumulativeAck(txnID), internalPinnedExecutor);
    }

    private CompletableFuture<Void> commitIndividualAcks(PendingAckStore pendingAckStore, TxnID txnID,
                                                         Map<String, Long> properties) {
        return pendingAckStore.appendCommitMark(txnID, AckType.Individual).thenComposeAsync(__ -> {
            log.debug()
                    .attr("txnId", txnID)
                    .log("Transaction pending ack store commit individual success");
            // Not under the lock, see releaseAcks. Only this executor changes the acks of the transaction: other
            // threads change the ack sets of individualAckPositions, which are copies.
            return individualAckCommitCommon(txnID, getIndividualAcks(txnID), properties);
        }, internalPinnedExecutor);
    }

    private synchronized Map<Position, MutablePair<Position, Integer>> getIndividualAcks(TxnID txnID) {
        return hasIndividualAcks(txnID) ? individualAckOfTransaction.get(txnID) : null;
    }

    private boolean hasCumulativeAck(TxnID txnID) {
        return cumulativeAckOfTransaction != null && cumulativeAckOfTransaction.getKey().equals(txnID);
    }

    private synchronized boolean hasIndividualAcks(TxnID txnID) {
        return individualAckOfTransaction != null && individualAckOfTransaction.containsKey(txnID);
    }

    private void clearCumulativeAck(TxnID txnID) {
        if (hasCumulativeAck(txnID)) {
            cumulativeAckOfTransaction = null;
        }
    }

    /**
     * The mark-delete position may have passed the ack while it was pending, for example because messages expired. The
     * cursor rejects such an ack, but there is nothing left to acknowledge. A position that is equal is written again,
     * since a failed write also moves the mark-delete position. With an ack set the cursor can reject it.
     */
    private CompletableFuture<Void> acknowledgeCumulativeAckOfTransaction(Map<String, Long> properties) {
        Position position = cumulativeAckOfTransaction.getValue();
        int comparison = position.compareTo(persistentSubscription.getCursor().getMarkDeletedPosition());
        if (comparison < 0 || comparison == 0 && getAckSetArrayOrNull(position) != null) {
            return CompletableFuture.completedFuture(null);
        }
        return persistentSubscription.acknowledgeMessageAsync(Collections.singletonList(position),
                AckType.Cumulative, properties);
    }

    @Override
    public CompletableFuture<Void> commitTxn(TxnID txnID, Map<String, Long> properties, long lowWaterMark) {
        long start = System.nanoTime();
        CompletableFuture<Void> commitFuture = new CompletableFuture<>();
        internalPinnedExecutor.execute(() -> {
            if (!checkIfReady()) {
                switch (state) {
                    case Initializing:
                        addCommitTxnRequest(txnID, properties, lowWaterMark, commitFuture);
                        return;
                    case None:
                        addCommitTxnRequest(txnID, properties, lowWaterMark, commitFuture);
                        initPendingAckStore();
                        return;
                    case Error:
                        if (state == State.Error) {
                            commitFuture.completeExceptionally(
                                    new ServiceUnitNotReadyException("PendingAckHandle not replay error!"));
                        } else {
                            commitFuture.completeExceptionally(
                                    new ServiceUnitNotReadyException("PendingAckHandle have been closed!"));
                        }
                        return;
                }
            }
            internalCommitTxn(txnID, properties, lowWaterMark, commitFuture);
        });
        return commitFuture.whenComplete((__, t) ->
                this.handleStats.recordCommitTxn(t == null, System.nanoTime() - start)
        );
    }

    private void addAbortTxnRequest(TxnID txnId, Consumer consumer, long lowWaterMark,
                                    CompletableFuture<Void> completableFuture) {
        acceptQueue.add(() -> internalAbortTxn(txnId, consumer, lowWaterMark, completableFuture));
    }

    /**
     * Releases what the transaction itself holds, after writing a mark for each kind of ack that it has.
     */
    private CompletableFuture<Void> internalAbortTxn(TxnID txnId, Consumer consumer,
                                 long lowWaterMark, CompletableFuture<Void> abortFuture) {
        boolean hasCumulativeAck = hasCumulativeAck(txnId);
        boolean hasIndividualAcks = hasIndividualAcks(txnId);
        pendingAckStoreFuture.thenCompose(pendingAckStore -> {
            CompletableFuture<Void> marksAppended = hasCumulativeAck
                    ? pendingAckStore.appendAbortMark(txnId, AckType.Cumulative)
                    : CompletableFuture.completedFuture(null);
            // The mark is also written without any acks: older versions wrote records of rejected acks too, and a
            // replay could restore one.
            if (!hasCumulativeAck || hasIndividualAcks) {
                marksAppended = marksAppended.thenCompose(__ ->
                        pendingAckStore.appendAbortMark(txnId, AckType.Individual));
            }
            return marksAppended.thenRunAsync(() -> releaseAcks(txnId, consumer), internalPinnedExecutor);
        }).whenComplete((__, e) -> {
            if (e != null) {
                log.error()
                        .attr("txnId", txnId)
                        .exception(e)
                        .log("Transaction pending ack store abort fail!");
                abortFuture.completeExceptionally(FutureUtil.unwrapCompletionException(e));
                return;
            }
            abortFuture.complete(null);
            handleLowWaterMark(txnId, lowWaterMark);
        });
        return abortFuture.whenComplete((__, t) -> this.handleStats.recordAbortTxn(t == null));
    }

    /**
     * Releases both kinds of acks, also a kind that the transaction didn't have when the abort started: an ack may have
     * been accepted while the marks were written.
     *
     * <p>The subscription and its dispatcher must not be called while holding the lock of this handle. The dispatcher
     * holds its own lock when it acknowledges a message that it skips, for example an aborted one, and that ack takes
     * the lock of this handle, see {@link #clearIndividualPosition}. Closing the subscription takes the locks of the
     * subscription and of this handle in that order too.
     */
    private void releaseAcks(TxnID txnId, Consumer consumer) {
        log.debug()
                .attr("txnId", txnId)
                .log("Transaction pending ack store abort success");
        // The acks are released before the redelivery is requested: the dispatcher skips messages with a pending ack
        List<Position> positionsToRedeliver = releaseAcksOfTransaction(txnId);
        if (!positionsToRedeliver.isEmpty()) {
            releaseConsumersPendingAcks(positionsToRedeliver);
            persistentSubscription.redeliverUnacknowledgedMessages(consumer, positionsToRedeliver);
        }
    }

    /**
     * @return the positions of the individual acks, to be redelivered
     */
    private synchronized List<Position> releaseAcksOfTransaction(TxnID txnId) {
        // in cumulative ack with transaction, don't depend on server redeliver message,
        // it will cause the messages to be out of order
        clearCumulativeAck(txnId);
        if (!hasIndividualAcks(txnId)) {
            return Collections.emptyList();
        }
        var individualAcks = individualAckOfTransaction.get(txnId);
        if (cursorKeepsBatchIndexAcks) {
            removeIndividualTransaction(txnId);
            releaseIndividualAcks(individualAcks.keySet());
        } else {
            individualAckAbortCommon(txnId, individualAcks);
        }
        return new ArrayList<>(individualAcks.keySet());
    }

    @Override
    public CompletableFuture<Void> abortTxn(TxnID txnId, Consumer consumer, long lowWaterMark) {
        CompletableFuture<Void> abortFuture = new CompletableFuture<>();
        internalPinnedExecutor.execute(() -> {
            if (!checkIfReady()) {
                switch (state) {
                    case Initializing:
                        addAbortTxnRequest(txnId, consumer, lowWaterMark, abortFuture);
                        return;
                    case None:
                        addAbortTxnRequest(txnId, consumer, lowWaterMark, abortFuture);
                        initPendingAckStore();
                        return;
                    default:
                        if (state == State.Error) {
                            abortFuture.completeExceptionally(
                                    new ServiceUnitNotReadyException("PendingAckHandle not replay error!"));
                        } else {
                            abortFuture.completeExceptionally(
                                    new ServiceUnitNotReadyException("PendingAckHandle have been closed!"));
                        }
                        return;
                }
            }
            internalAbortTxn(txnId, consumer, lowWaterMark, abortFuture);
        });
        return abortFuture;
    }

    /**
     * Releases an ack that arrived after its transaction had ended. The coordinator keeps a transaction until each
     * participant has confirmed the end, so none up to its low water mark is open, or has a commit on its way here.
     */
    private void handleLowWaterMark(TxnID txnID, long lowWaterMark) {
        if (TopicName.get(topicName).isSegment()) {
            // Segments have no low water mark and pass 0, which is also the number of a coordinator's first transaction
            return;
        }
        lowWaterMarks.merge(txnID.getMostSigBits(), lowWaterMark, Long::max);

        if (handleLowWaterMark.tryAcquire()) {
            TxnID endedTxn = findTxnUpToLowWaterMark();
            if (endedTxn == null) {
                handleLowWaterMark.release();
                return;
            }
            long lowWaterMarkOfEndedTxn = lowWaterMarks.get(endedTxn.getMostSigBits());
            abortTxn(endedTxn, null, lowWaterMarkOfEndedTxn).thenRun(() -> {
                log.warn()
                        .attr("txnId", endedTxn)
                        .attr("lowWatermark", lowWaterMarkOfEndedTxn)
                        .log("Transaction pending ack handle low water mark success");
                handleLowWaterMark.release();
            }).exceptionally(ex -> {
                log.warn()
                        .attr("txnId", endedTxn)
                        .attr("lowWatermark", lowWaterMarkOfEndedTxn)
                        .log("Transaction pending ack handle low water mark failed");
                handleLowWaterMark.release();
                return null;
            });
        }
    }

    private synchronized TxnID findTxnUpToLowWaterMark() {
        if (cumulativeAckOfTransaction != null && isUpToLowWaterMark(cumulativeAckOfTransaction.getKey())) {
            return cumulativeAckOfTransaction.getKey();
        }
        return individualAckOfTransaction != null && !individualAckOfTransaction.isEmpty()
                && isUpToLowWaterMark(individualAckOfTransaction.firstKey())
                ? individualAckOfTransaction.firstKey() : null;
    }

    private boolean isUpToLowWaterMark(TxnID txnID) {
        Long lowWaterMark = lowWaterMarks.get(txnID.getMostSigBits());
        return lowWaterMark != null && txnID.getLeastSigBits() <= lowWaterMark;
    }

    @Override
    public synchronized void syncBatchPositionAckSetForTransaction(Position position) {
        if (individualAckPositions == null) {
            individualAckPositions = new ConcurrentSkipListMap<>();
        }
        // sync don't carry the batch size
        // when one position is ack by transaction the batch size is for `and` operation.
        if (!individualAckPositions.containsKey(position)) {
            this.individualAckPositions.put(position, new MutablePair<>(position, 0));
        } else if (getAckSetArrayOrNull(this.individualAckPositions.get(position).left) != null) {
            andAckSet(this.individualAckPositions.get(position).left, position);
        }
        // A pending ack of the whole message covers the part, which only the cursor has to know
    }

    @Override
    public synchronized boolean checkIsCanDeleteConsumerPendingAck(Position position) {
        if (!individualAckPositions.containsKey(position)) {
            return true;
        } else {
            position = individualAckPositions.get(position).left;
            long[] positionAckSet = getAckSetArrayOrNull(position);
            if (positionAckSet != null) {
                BitSetRecyclable bitSetRecyclable = BitSetRecyclable.valueOf(positionAckSet);
                if (bitSetRecyclable.isEmpty()) {
                    bitSetRecyclable.recycle();
                    return true;
                } else {
                    bitSetRecyclable.recycle();
                    return false;
                }
            } else {
                return true;
            }
        }
    }

    /**
     * Replays an abort mark. An abort is final, so a mark of either type releases all acks of the transaction. The type
     * can't be relied on: older versions wrote a cumulative mark for a transaction with individual acks when another
     * transaction had a cumulative ack pending, which must stay.
     */
    protected synchronized void handleAbort(TxnID txnID, AckType ackType) {
        clearCumulativeAck(txnID);
        if (hasIndividualAcks(txnID)) {
            individualAckAbortCommon(txnID, individualAckOfTransaction.get(txnID));
        }
    }

    /**
     * The entries of an aborted transaction are redelivered by the dispatcher, possibly to another consumer. A
     * consumer that received an entry and acknowledged part of it in the transaction still holds its pending ack
     * and the unacked messages of it, which nothing else releases once the entry is acknowledged through the
     * consumer that receives the redelivery.
     */
    private void releaseConsumersPendingAcks(List<Position> positions) {
        if (!Subscription.isIndividualAckMode(persistentSubscription.getType())) {
            return;
        }
        for (Consumer subscriptionConsumer : persistentSubscription.getConsumers()) {
            for (Position position : positions) {
                subscriptionConsumer.removePendingAckAndDecrementUnacked(position.getLedgerId(),
                        position.getEntryId());
            }
        }
    }

    /**
     * For the replay, and if the cursor doesn't keep batch index acks. The bits of an aborted ack without a batch size
     * stay. The replay needs them until its end, since older versions decided about the later acks with them. An ack
     * that they rejected must not be restored: a commit would acknowledge it.
     */
    private void individualAckAbortCommon(TxnID txnID, Map<Position, MutablePair<Position, Integer>> currentTxn) {
        for (Position position : currentTxn.keySet()) {
            long[] entryValueAckSet = getAckSetArrayOrNull(position);
            MutablePair<Position, Integer> merged = individualAckPositions.get(position);
            if (entryValueAckSet != null && merged != null) {
                BitSetRecyclable thisBitSet =
                        BitSetRecyclable.valueOf(entryValueAckSet);
                int batchSize = merged.right;
                thisBitSet.flip(0, batchSize);
                AckSetState individualAckPositionAckSetState =
                        AckSetStateUtil.getAckSetState(merged.left);
                BitSetRecyclable otherBitSet =
                        BitSetRecyclable.valueOf(individualAckPositionAckSetState.getAckSet());
                otherBitSet.or(thisBitSet);
                if (otherBitSet.cardinality() == batchSize) {
                    individualAckPositions.remove(position);
                } else {
                    individualAckPositionAckSetState.setAckSet(otherBitSet.toLongArray());
                }
                otherBitSet.recycle();
                thisBitSet.recycle();
            } else {
                individualAckPositions.remove(position);
            }
        }
        removeIndividualTransaction(txnID);
    }

    /**
     * Without the batch size, the bits of an aborted ack can't be told from those above the end of the batch, and
     * another transaction can have the same ones. Therefore, the merged acks are built again from what the cursor and
     * the other transactions have.
     */
    private void releaseIndividualAcks(Set<Position> positions) {
        // No other transaction has a message that isn't in a batch, or the same whole batch
        List<Position> partsOfBatches = positions.stream().filter(AckSetStateUtil::hasAckSet).toList();
        if (partsOfBatches.isEmpty()) {
            positions.forEach(individualAckPositions::remove);
            return;
        }
        Map<Position, MutablePair<Position, Integer>> remaining = new HashMap<>();
        for (var txnAcks : individualAckOfTransaction.values()) {
            for (Position position : partsOfBatches) {
                var ack = txnAcks.get(position);
                if (ack != null) {
                    mergeIndividualAckPosition(remaining, ack);
                }
            }
        }
        for (Position position : partsOfBatches) {
            long[] ackSet = persistentSubscription.getCursor().getBatchPositionAckSet(position);
            if (ackSet != null) {
                var merged = remaining.get(position);
                mergeIndividualAckPosition(remaining, MutablePair.of(createPositionWithAckSet(position.getLedgerId(),
                        position.getEntryId(), ackSet), merged == null ? 0 : merged.right));
            }
        }
        for (Position position : positions) {
            // The dispatcher reads the map without the lock, so the entry is replaced in one step
            var merged = remaining.get(position);
            if (merged == null) {
                individualAckPositions.remove(position);
            } else {
                individualAckPositions.put(position, merged);
            }
        }
    }

    private void removeIndividualTransaction(TxnID txnID) {
        individualAckOfTransaction.remove(txnID);
        individualCommitsInCursor.remove(txnID);
    }

    /** Releases the acks like {@link #handleCommit}. The reset has replaced the result of the commit in the cursor. */
    protected synchronized void handleCommitBeforeCursorReset(TxnID txnID, AckType ackType) {
        if (ackType != AckType.Cumulative) {
            handleAbort(txnID, ackType);
            return;
        }
        if (hasCumulativeAck(txnID)) {
            Position acked = cumulativeAckOfTransaction.getValue();
            // The ack of a part of a batch moves the mark-delete position to the entry before it
            markDeletedBeforeCursorReset = getAckSetArrayOrNull(acked) == null ? acked
                    : PositionFactory.create(acked.getLedgerId(), acked.getEntryId() - 1);
        }
        this.cumulativeAckOfTransaction = null;
    }

    protected synchronized void handleCommit(TxnID txnID, AckType ackType, Map<String, Long> properties) {
        if (ackType == AckType.Cumulative) {
            if (hasCumulativeAck(txnID)) {
                acknowledgeCumulativeAckOfTransaction(properties);
            }
            // The mark was written while this transaction had the pending cumulative ack. If the replay has restored
            // the one of another transaction instead, that ack was rejected, and must be neither applied nor kept.
            this.cumulativeAckOfTransaction = null;
        } else {
            // The mark of a pending cumulative ack comes before this one, so one that is still here was rejected
            clearCumulativeAck(txnID);
            var currentTxn = individualAckOfTransaction == null ? null : individualAckOfTransaction.get(txnID);
            if (currentTxn != null) {
                // Reset waits for replay. Submit the historical ACK now, even during a timestamp lookup.
                applyIndividualAck(txnID, currentTxn, null);
            }
        }
    }

    private CompletableFuture<Void> applyIndividualAck(TxnID txnID,
                                                       Map<Position, MutablePair<Position, Integer>> currentTxn,
                                                       Map<String, Long> properties) {
        long resetsBefore = getCompletedCursorResets();
        CompletableFuture<Void> acknowledged = persistentSubscription.acknowledgeMessageAsync(
                new ArrayList<>(currentTxn.keySet()), AckType.Individual, properties);
        // The cursor rejects an ack during a reset at once. The reset must keep the transaction then, since the commit
        // still has to be applied.
        if (!isRejectedByReset(acknowledged) && !addIndividualCommitInCursor(txnID, resetsBefore)) {
            // The cursor may have got the ack before or after the reset. If it still has the ack, the second one
            // changes nothing.
            return commitIndividualAckAfterReset(txnID, properties, acknowledged);
        }
        return acknowledged.thenRunAsync(() -> {
            synchronized (PendingAckHandleImpl.this) {
                // Not if a reset has already removed it: a late ack may have added the transaction again
                if (individualCommitsInCursor.contains(txnID)) {
                    removeIndividualTransaction(txnID);
                }
            }
        }, internalPinnedExecutor);
    }

    private synchronized long getCompletedCursorResets() {
        return completedCursorResets;
    }

    /**
     * @return false if a reset has completed since then. It has taken the transaction for an open one, so its messages
     *         can still be pending.
     */
    private synchronized boolean addIndividualCommitInCursor(TxnID txnID, long resetsBefore) {
        if (completedCursorResets != resetsBefore) {
            return false;
        }
        individualCommitsInCursor.add(txnID);
        return true;
    }

    private static boolean isRejectedByReset(CompletableFuture<Void> acknowledged) {
        return acknowledged.isCompletedExceptionally()
                && FutureUtil.unwrapCompletionException(acknowledged.exceptionNow())
                        instanceof CursorResetInProgressException;
    }

    private CompletableFuture<Void> individualAckCommitCommon(TxnID txnID,
                                                              Map<Position, MutablePair<Position, Integer>> currentTxn,
                                                              Map<String, Long> properties) {
        if (currentTxn == null) {
            return CompletableFuture.completedFuture(null);
        }
        // COMMIT is already in the pending-ack log. A reset rebuilds the masks of open transactions,
        // so apply this ACK against the resulting cursor state, even if the reset fails.
        CompletableFuture<Void> reset = persistentSubscription.getLastCursorResetFuture();
        if (reset != null && !reset.isDone()) {
            return commitIndividualAckAfterReset(txnID, properties, reset);
        }
        return applyIndividualAck(txnID, currentTxn, properties).exceptionallyCompose(error -> {
            // A new reset can start between the check and cursor admission. Only retry a
            // rejected ACK. A persistence failure may have already changed the cursor.
            if (FutureUtil.unwrapCompletionException(error) instanceof CursorResetInProgressException) {
                CompletableFuture<Void> latest = persistentSubscription.getLastCursorResetFuture();
                if (latest != null && latest != reset) {
                    return commitIndividualAckAfterReset(txnID, properties, latest);
                }
            }
            return CompletableFuture.failedFuture(error);
        });
    }

    /** @param previous the reset, or the ack that it may have undone */
    private CompletableFuture<Void> commitIndividualAckAfterReset(TxnID txnID, Map<String, Long> properties,
                                                                   CompletableFuture<Void> previous) {
        return previous.handle((__, error) -> null).thenComposeAsync(__ -> {
            if (checkIfClose()) {
                return CompletableFuture.failedFuture(new ServiceUnitNotReadyException("Pending ack handle closed"));
            }
            // A duplicate commit may have finished, or another reset may have been admitted. Not under the lock, see
            // releaseAcks.
            return individualAckCommitCommon(txnID, getIndividualAcks(txnID), properties);
        }, internalPinnedExecutor);
    }

    private void handleIndividualAck(TxnID txnID, List<MutablePair<Position, Integer>> positions) {
        if (positions.isEmpty()) {
            return;
        }
        log.debug()
                .attr("txnId", txnID.toString())
                .attr("positions", positions)
                .log("Individual acks");
        if (individualAckOfTransaction == null) {
            individualAckOfTransaction = new LinkedMap<>();
        }
        if (individualAckPositions == null) {
            individualAckPositions = new ConcurrentSkipListMap<>();
        }

        var txnAcks = individualAckOfTransaction.computeIfAbsent(txnID, txn -> new HashMap<>());
        for (MutablePair<Position, Integer> ack : positions) {
            MutablePair<Position, Integer> previous = txnAcks.get(ack.left);
            if (previous == null) {
                MutablePair<Position, Integer> own = copyIfPartOfBatch(ack);
                // The commit reads the ack set from the key, so it must be the position that later acks are merged into
                txnAcks.put(own.left, own);
            } else if (getAckSetArrayOrNull(previous.left) != null && getAckSetArrayOrNull(ack.left) != null) {
                andAckSet(previous.left, ack.left);
            }
            mergeIndividualAckPosition(individualAckPositions, ack);
        }
    }

    /** Acks of other parts of the batch are merged into the copy, which must not change the position of a request. */
    private static MutablePair<Position, Integer> copyIfPartOfBatch(MutablePair<Position, Integer> ack) {
        long[] ackSet = getAckSetArrayOrNull(ack.left);
        return ackSet == null ? ack : MutablePair.of(createPositionWithAckSet(ack.left.getLedgerId(),
                ack.left.getEntryId(), Arrays.copyOf(ackSet, ackSet.length)), ack.right);
    }

    /**
     * Merges an ack into the acks of all transactions. If there is an ack of the whole message and one of a part of it,
     * the first one stays. Only records of older versions have both.
     */
    private static void mergeIndividualAckPosition(Map<Position, MutablePair<Position, Integer>> positions,
                                                   MutablePair<Position, Integer> ack) {
        MutablePair<Position, Integer> merged = positions.get(ack.left);
        if (merged == null) {
            positions.put(ack.left, copyIfPartOfBatch(ack));
        } else if (getAckSetArrayOrNull(merged.left) != null && getAckSetArrayOrNull(ack.left) != null) {
            merged.setRight(ack.right);
            andAckSet(merged.left, ack.left);
        }
    }

    private void handleCumulativeAck(TxnID txnID, Position position) {
        if (this.cumulativeAckOfTransaction == null) {
            this.cumulativeAckOfTransaction = MutablePair.of(txnID, position);
        } else if (this.cumulativeAckOfTransaction.getKey().equals(txnID)
                && compareToWithAckSet(position, this.cumulativeAckOfTransaction.getValue()) > 0) {
            this.cumulativeAckOfTransaction.setValue(position);
        }
    }

    protected void handleCumulativeAckRecover(TxnID txnID, Position position) {
        if ((position.compareTo(persistentSubscription.getCursor()
                .getMarkDeletedPosition()) > 0) && position.compareTo(markDeletedBeforeCursorReset) > 0
                && (cumulativeAckOfTransaction == null || (cumulativeAckOfTransaction.getKey().equals(txnID)
                && compareToWithAckSet(position, cumulativeAckOfTransaction.getValue()) > 0))) {
            handleCumulativeAck(txnID, position);
        }
    }

    protected synchronized void handleIndividualAckRecover(TxnID txnID,
                                                           List<MutablePair<Position, Integer>> positions) {
        for (MutablePair<Position, Integer> positionIntegerMutablePair : positions) {
            Position position = positionIntegerMutablePair.left;

            // If try to ack message already acked by committed transaction or
            // normal acknowledge,throw exception.
            if (persistentSubscription.getCursor().isMessageDeleted(position)) {
                return;
            }

            long[] positionAckSet = getAckSetArrayOrNull(position);

            if (positionAckSet != null) {
                //in order to jude the bit set is over lap, so set the covering
                // the batch size bit to 1,should know the two
                // bit set don't have the same point is 0
                BitSetRecyclable bitSetRecyclable =
                        BitSetRecyclable.valueOf(positionAckSet);
                if (positionIntegerMutablePair.right > bitSetRecyclable.size()) {
                    bitSetRecyclable.set(positionIntegerMutablePair.right);
                }
                bitSetRecyclable.set(positionIntegerMutablePair.right, bitSetRecyclable.size());
                long[] ackSetOverlap = bitSetRecyclable.toLongArray();
                bitSetRecyclable.recycle();
                if (isAckSetOverlap(ackSetOverlap,
                        persistentSubscription.getCursor().getBatchPositionAckSet(position))) {
                    return;
                }

                MutablePair<Position, Integer> pending =
                        individualAckPositions != null ? individualAckPositions.get(position) : null;
                long[] pendingAckSet = pending != null ? getAckSetArrayOrNull(pending.getLeft()) : null;
                if (pending != null && (pendingAckSet == null || isAckSetOverlap(pendingAckSet, ackSetOverlap))) {
                    return;
                }
            } else {
                if (individualAckPositions != null
                        && individualAckPositions.containsKey(position)) {
                    return;
                }
            }
        }
        handleIndividualAck(txnID, positions);
    }

    public String getTopicName() {
        return topicName;
    }

    public String getSubName() {
        return subName;
    }

    @Override
    public synchronized void clearIndividualPosition(Position position) {
        // The cursor is checked under the lock: a reset changes the cursor before it rebuilds the positions, and one
        // that it has restored for another transaction must stay.
        if (individualAckPositions == null || !persistentSubscription.getCursor().isMessageDeleted(position)) {
            return;
        }

        individualAckPositions.remove(position);

        while (individualAckPositions.firstEntry() != null) {
            if (individualAckPositions.firstKey().compareTo(persistentSubscription
                    .getCursor().getMarkDeletedPosition()) < 0) {
                individualAckPositions.remove(individualAckPositions.firstKey());
            } else {
                break;
            }
        }
    }

    /** Releases what is left of the aborted acks: from here on, only those of the open transactions count. */
    synchronized void completeReplayOfIndividualAcks() {
        if (cursorKeepsBatchIndexAcks) {
            rebuildIndividualAckPositions();
        }
    }

    @Override
    public synchronized void rebuildIndividualAckPositionsAfterReset() {
        completedCursorResets++;
        // A successful reset supersedes the acks that the cursor got before it, from the replay or from a commit
        individualCommitsInCursor.forEach(txnID -> individualAckOfTransaction.remove(txnID));
        individualCommitsInCursor.clear();
        rebuildIndividualAckPositions();
    }

    /** Keeps the commits that the cursor hasn't answered yet: only a reset replaces them. */
    private void rebuildIndividualAckPositions() {
        var previous = individualAckPositions;
        if (previous == null) {
            return;
        }
        // An individual ack can prune entries below mark-delete even while a transaction is open.
        // Rebuild solely from open transactions, including entries missing from the old map.
        ConcurrentSkipListMap<Position, MutablePair<Position, Integer>> rebuilt = new ConcurrentSkipListMap<>();
        if (individualAckOfTransaction != null) {
            for (var txnAcks : individualAckOfTransaction.values()) {
                for (var ack : txnAcks.values()) {
                    mergeIndividualAckPosition(rebuilt, ack);
                }
            }
        }
        individualAckPositions = rebuilt;
        log.debug(e -> {
            long retained = previous.keySet().stream().filter(rebuilt::containsKey).count();
            e.attr("readPosition", persistentSubscription.getCursor().getReadPosition())
                    .attr("droppedPositions", previous.size() - retained)
                    .attr("retainedPositions", retained)
                    .attr("restoredPositions", rebuilt.size() - retained)
                    .log("Rebuilt individual pending acks");
        });
    }

    @Override
    public CompletableFuture<Void> saveCursorReset(Duration timeout) {
        if (TopicName.get(topicName).isSegment()) {
            // The replay of a segment applies no commits to the cursor
            return CompletableFuture.completedFuture(null);
        }
        // The log is opened again and again if that fails, so without a timeout the reset might never end
        CompletableFuture<Void> saved =
                new CompletableFuture<Void>().orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS);
        // If the handle failed, it is unknown what the log contains, and only the next load of the topic tries again.
        // Without a store, the subscription has no transactional acks yet, and there is no log.
        FutureUtil.completeAfter(saved, pendingAckHandleCompletableFuture.exceptionally(e -> {
            throw new CompletionException(new BrokerServiceException(checkIfClose()
                    ? "The subscription was closed while the log was loading. The reset can be tried again after "
                            + "the topic has been unloaded"
                    : "The log failed to load. The topic has to be unloaded before the reset can be tried again",
                    FutureUtil.unwrapCompletionException(e)));
        }).thenComposeAsync(__ -> pendingAckStoreFuture == null
                ? CompletableFuture.completedFuture(null)
                : pendingAckStoreFuture.thenCompose(store -> saved.isDone()
                        // The reset has failed with a timeout, so the commits still count
                        ? CompletableFuture.completedFuture(null)
                        : store.saveCursorReset()), internalPinnedExecutor)
                .exceptionallyCompose(this::succeedIfLogIsDeleted));
        return saved;
    }

    /**
     * A subscription whose deletion has failed stays in service, but its handle is closed, and its log can be deleted
     * already. The next load then has no old commits to apply. In doubt, the log counts as existing.
     */
    private CompletableFuture<Void> succeedIfLogIsDeleted(Throwable saveFailure) {
        if (!checkIfClose()) {
            return CompletableFuture.failedFuture(saveFailure);
        }
        return FutureUtil.supplySafely(() -> pendingAckStoreProvider.checkInitializedBefore(persistentSubscription))
                .handleAsync((exists, e) -> {
                    if (e == null && !exists) {
                        log.info("The transaction pending ack log is deleted, so the cursor reset isn't saved there");
                        return null;
                    }
                    Throwable cause = FutureUtil.unwrapCompletionException(saveFailure);
                    throw new CompletionException(cause instanceof BrokerServiceException ? cause
                            : new BrokerServiceException("The log is closed. The reset can be tried again after the "
                                    + "topic has been unloaded", cause));
                }, internalPinnedExecutor);
    }

    @Override
    public CompletableFuture<PendingAckHandle> pendingAckHandleFuture() {
        return pendingAckHandleCompletableFuture;
    }

    @Override
    public synchronized TransactionPendingAckStats getStats(boolean lowWaterMarks) {
        TransactionPendingAckStats transactionPendingAckStats = new TransactionPendingAckStats();
        transactionPendingAckStats.state = this.getState().name();
        if (lowWaterMarks) {
            transactionPendingAckStats.lowWaterMarks = this.lowWaterMarks;
        }
        if (individualAckOfTransaction != null) {
            transactionPendingAckStats.ongoingTxnSize = individualAckOfTransaction.size();
        } else {
            transactionPendingAckStats.ongoingTxnSize = 0;
        }
        transactionPendingAckStats.recoverStartTime = recoverTime.getRecoverStartTime();
        transactionPendingAckStats.recoverEndTime = recoverTime.getRecoverEndTime();
        return transactionPendingAckStats;
    }

    public void completeHandleFuture() {
        this.pendingAckHandleCompletableFuture.complete(PendingAckHandleImpl.this);
        if (recoverTime.getRecoverStartTime() != 0L && recoverTime.getRecoverEndTime() == 0L) {
            recoverTime.setRecoverEndTime(System.currentTimeMillis());
        }
    }

    public void exceptionHandleFuture(Throwable t) {
        // Preserve Close atomically: closeAsync() changes the state outside the handle monitor.
        // Resetting it after a separate close check could allow initPendingAckStore() to reopen the store.
        boolean retryable = isRetryableException(t);
        if (retryable && changeToNoneStateIfNotClosed()) {
            long retryTime = backoff.next().toMillis();
            log.warn()
                    .attr("name", persistentSubscription.getTopic().getName())
                    .attr("retryTimeMs", retryTime)
                    .exception(t)
                    .log("Failed to init transaction pending ack. It will be retried");
            transactionOpTimer.newTimeout((timeout) -> init(), retryTime, TimeUnit.MILLISECONDS);
            return;
        }
        log.error()
                .exception(t)
                .log("PendingAckHandleImpl init fail!");
        handleCacheRequest();
        changeToErrorState();
        // ToDo: Add a new serverError `TransactionComponentLoadFailedException`
        //  and before that a `Unknown` will be returned first.
        // Keep the original store future, including for non-retryable replay failures, so closeAsync()
        // can still close the store. Report initialization failure through the handle future below.
        final boolean completedNow = this.pendingAckHandleCompletableFuture.completeExceptionally(
                new BrokerServiceException(
                String.format("[%s][%s] Failed to init transaction pending ack.", topicName, subName)));
        if (completedNow) {
            recoverTime.setRecoverEndTime(System.currentTimeMillis());
        }
    }

    private static boolean isRetryableException(Throwable ex) {
        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
        return (realCause instanceof ManagedLedgerException
                && !(realCause instanceof ManagedLedgerException.ManagedLedgerFencedException)
                && !(realCause instanceof ManagedLedgerException.NonRecoverableLedgerException))
                || realCause instanceof PulsarClientException.BrokerPersistenceException
                || realCause instanceof PulsarClientException.LookupException
                || realCause instanceof PulsarClientException.ConnectException
                || realCause instanceof MetadataStoreException
                || realCause instanceof BKException;
    }

    @Override
    public TransactionInPendingAckStats getTransactionInPendingAckStats(TxnID txnID) {
        TransactionInPendingAckStats transactionInPendingAckStats = new TransactionInPendingAckStats();
        if (cumulativeAckOfTransaction != null && cumulativeAckOfTransaction.getLeft().equals(txnID)) {
            Position position = cumulativeAckOfTransaction.getRight();
            StringBuilder stringBuilder = new StringBuilder()
                    .append(position.getLedgerId())
                    .append(':')
                    .append(position.getEntryId());
            long[] positionAckSet = getAckSetArrayOrNull(position);
            if (positionAckSet != null) {
                BitSetRecyclable bitSetRecyclable =
                        BitSetRecyclable.valueOf(positionAckSet);
                if (!bitSetRecyclable.isEmpty()) {
                    stringBuilder.append(":").append(bitSetRecyclable.nextSetBit(0) - 1);
                }
            }
            transactionInPendingAckStats.cumulativeAckPosition = stringBuilder.toString();
        }
        return transactionInPendingAckStats;
    }

    @Override
    public PendingAckHandleStats getPendingAckHandleStats() {
        return handleStats;
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        changeToCloseState();
        handleStats.close();
        synchronized (PendingAckHandleImpl.this) {
            if (this.pendingAckStoreFuture != null) {
                CompletableFuture<Void> closeFuture = new CompletableFuture<>();
                this.pendingAckStoreFuture.whenComplete((pendingAckStore, e) -> {
                    if (e != null) {
                        // init pending ack store fail, close don't need to
                        // retry and throw exception, complete directly
                        closeFuture.complete(null);
                    } else {
                        pendingAckStore.closeAsync().whenComplete((q, ex) -> {
                            if (ex != null) {
                                Throwable t = FutureUtil.unwrapCompletionException(ex);
                                closeFuture.completeExceptionally(t);
                            } else {
                                closeFuture.complete(null);
                            }
                        });
                    }
                });

                return closeFuture;
            } else {
                return CompletableFuture.completedFuture(null);
            }
        }
    }

    public CompletableFuture<ManagedLedger> getStoreManageLedger() {
        if (this.pendingAckStoreFuture != null && this.pendingAckStoreFuture.isDone()) {
            return this.pendingAckStoreFuture.thenCompose(pendingAckStore -> {
                if (pendingAckStore instanceof MLPendingAckStore) {
                    return ((MLPendingAckStore) pendingAckStore).getManagedLedger();
                } else {
                    return FutureUtil.failedFuture(
                            new NotAllowedException("Pending ack handle don't use managedLedger!"));
                }
            });
        } else {
            return FutureUtil.failedFuture(new ServiceUnitNotReadyException("Pending ack have not init success!"));
        }
    }

    @Override
    public PositionInPendingAckStats checkPositionInPendingAckState(Position position, Integer batchIndex) {
        if (!state.equals(State.Ready)) {
            return new PositionInPendingAckStats(PositionInPendingAckStats.State.PendingAckNotReady);
        }
        if (persistentSubscription.getCursor().getPersistentMarkDeletedPosition() != null && position.compareTo(
                        persistentSubscription.getCursor().getPersistentMarkDeletedPosition()) <= 0) {
            return new PositionInPendingAckStats(PositionInPendingAckStats.State.MarkDelete);
        } else if (individualAckPositions == null) {
            return new PositionInPendingAckStats(PositionInPendingAckStats.State.NotInPendingAck);
        }
        MutablePair<Position, Integer> positionIntegerMutablePair = individualAckPositions.get(position);
        if (positionIntegerMutablePair != null) {
            if (batchIndex == null) {
                return new PositionInPendingAckStats(PositionInPendingAckStats.State.PendingAck);
            } else {
                if (batchIndex < 0 || batchIndex >= positionIntegerMutablePair.right) {
                    return new PositionInPendingAckStats(PositionInPendingAckStats.State.InvalidPosition);
                }
                BitSetRecyclable bitSetRecyclable = BitSetRecyclable
                        .valueOf(getAckSetArrayOrNull(positionIntegerMutablePair.left));
                if (bitSetRecyclable.get(batchIndex)) {
                    bitSetRecyclable.recycle();
                    return new PositionInPendingAckStats(PositionInPendingAckStats.State.NotInPendingAck);
                } else {
                    bitSetRecyclable.recycle();
                    return new PositionInPendingAckStats(PositionInPendingAckStats.State.PendingAck);
                }
            }
        } else {
            return new PositionInPendingAckStats(PositionInPendingAckStats.State.NotInPendingAck);
        }
    }

    @VisibleForTesting
    public Map<Position, MutablePair<Position, Integer>> getIndividualAckPositions() {
        return individualAckPositions;
    }

    @Override
    public boolean checkIfPendingAckStoreInit() {
        return this.pendingAckStoreFuture != null && this.pendingAckStoreFuture.isDone();
    }

    @Override
    public Position getPositionInPendingAck(Position position) {
        if (individualAckPositions != null) {
            MutablePair<Position, Integer> positionPair = this.individualAckPositions.get(position);
            if (positionPair != null) {
                return positionPair.getLeft();
            }
        }
        return null;
    }

    protected void handleCacheRequest() {
        while (true) {
            Runnable runnable = acceptQueue.poll();

            if (runnable != null) {
                runnable.run();
            } else {
                break;
            }
        }
    }
}
