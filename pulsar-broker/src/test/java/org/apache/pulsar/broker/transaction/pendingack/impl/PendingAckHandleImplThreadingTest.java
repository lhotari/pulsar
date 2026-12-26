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
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.CursorResetInProgressException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetState;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.broker.transaction.pendingack.proto.PendingAckOp;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.awaitility.Awaitility;
import org.mockito.InOrder;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Verifies that {@link PendingAckHandleImpl} only changes its in-memory pending-ack state on its pinned executor,
 * even when the pending-ack store or the cursor completes on another thread.
 */
@Test(groups = "broker")
public class PendingAckHandleImplThreadingTest {

    private ExecutorService pinnedExecutor;
    private PersistentSubscription subscription;
    private PendingAckStore store;
    private PendingAckHandleImpl handle;

    @BeforeMethod
    public void setUp() throws Exception {
        pinnedExecutor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pending-ack-pinned"));
        subscription = mock(PersistentSubscription.class, RETURNS_DEEP_STUBS);
        when(subscription.getTopicName()).thenReturn("persistent://public/default/pending-ack-threading");
        when(subscription.getName()).thenReturn("sub");
        when(subscription.getLastCursorResetFuture()).thenReturn(null);
        var pulsar = subscription.getTopic().getBrokerService().getPulsar();
        when(pulsar.getTransactionExecutorProvider().getExecutor(any(PendingAckHandleImpl.class)))
                .thenReturn(pinnedExecutor);
        TransactionPendingAckStoreProvider provider = mock(TransactionPendingAckStoreProvider.class);
        when(pulsar.getTransactionPendingAckStoreProvider()).thenReturn(provider);
        when(pulsar.getConfig().isAcknowledgmentAtBatchIndexLevelEnabled()).thenReturn(true);
        when(provider.checkInitializedBefore(subscription)).thenReturn(CompletableFuture.completedFuture(true));
        store = mock(PendingAckStore.class);
        when(provider.newPendingAckStore(subscription)).thenReturn(CompletableFuture.completedFuture(store));
        doAnswer(invocation -> {
            PendingAckHandleImpl h = invocation.getArgument(0);
            h.changeToReadyState();
            h.completeHandleFuture();
            return null;
        }).when(store).replayAsync(any(), any());
        when(store.appendCommitMark(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(store.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));

        handle = new PendingAckHandleImpl(subscription);
        handle.pendingAckHandleFuture().get(10, TimeUnit.SECONDS);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (handle != null) {
            handle.closeAsync().get(10, TimeUnit.SECONDS);
        }
        pinnedExecutor.shutdownNow();
    }

    @Test
    public void testAckIsReservedAndCompletedOnPinnedExecutor() throws Exception {
        CompletableFuture<Void> appended = new CompletableFuture<>();
        when(store.appendIndividualAck(any(), anyList())).thenReturn(appended);
        TxnID txnID = new TxnID(1, 1);
        CompletableFuture<Void> ackFuture;
        CountDownLatch release = blockPinnedExecutor();
        try {
            ackFuture = handle.individualAcknowledgeMessage(txnID, positions(5, 1));
            assertThat(handle.getStats(false).ongoingTxnSize)
                    .as("The ack must not be reserved on the caller's thread").isEqualTo(0);
        } finally {
            release.countDown();
        }
        verify(store, timeout(10000)).appendIndividualAck(eq(txnID), anyList());
        assertThat(handle.getStats(false).ongoingTxnSize)
                .as("The ack must be reserved before its record is written").isEqualTo(1);

        release = blockPinnedExecutor();
        try {
            // Completed here, as the store's own thread would.
            appended.complete(null);
            assertThat(ackFuture).as("The ack must not be completed on the store's thread").isNotDone();
        } finally {
            release.countDown();
        }
        ackFuture.get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testCommitCompletedByCursorOnAnotherThreadIsAppliedOnPinnedExecutor() throws Exception {
        when(store.appendIndividualAck(any(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
        TxnID txnID = new TxnID(1, 2);
        handle.individualAcknowledgeMessage(txnID, positions(5, 2)).get(10, TimeUnit.SECONDS);
        assertThat(handle.getStats(false).ongoingTxnSize).isEqualTo(1);

        CompletableFuture<Void> cursorAck = new CompletableFuture<>();
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any())).thenReturn(cursorAck);
        CompletableFuture<Void> commitFuture = handle.commitTxn(txnID, Map.of(), 0L);
        verify(subscription, timeout(10000)).acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any());

        CountDownLatch release = blockPinnedExecutor();
        try {
            // Completed here, as the cursor's mark-delete callback thread would.
            cursorAck.complete(null);
            assertThat(handle.getStats(false).ongoingTxnSize)
                    .as("The committed transaction must not be removed on the cursor's thread").isEqualTo(1);
            assertThat(commitFuture).isNotDone();
        } finally {
            release.countDown();
        }
        commitFuture.get(10, TimeUnit.SECONDS);
        assertThat(handle.getStats(false).ongoingTxnSize).isEqualTo(0);
    }

    @Test
    public void testResetStartsDuringCommitAdmissionAndFails() throws Exception {
        when(store.appendIndividualAck(any(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
        TxnID txnID = new TxnID(1, 3);
        handle.individualAcknowledgeMessage(txnID, positions(5, 3)).get(10, TimeUnit.SECONDS);
        // No reset at the first check, but the cursor rejects the ACK before changing state.
        CompletableFuture<Void> reset = new CompletableFuture<>();
        when(subscription.getLastCursorResetFuture()).thenReturn(null).thenReturn(reset);
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any()))
                .thenReturn(CompletableFuture.failedFuture(new CursorResetInProgressException()))
                .thenReturn(CompletableFuture.completedFuture(null));
        var commit = handle.commitTxn(txnID, Map.of(), 0L);
        verify(subscription, timeout(10000).times(2)).getLastCursorResetFuture();
        assertThat(commit).isNotDone();
        assertThat(handle.getStats(false).ongoingTxnSize).isOne();

        reset.completeExceptionally(new ManagedLedgerException("reset failed"));
        commit.get(10, TimeUnit.SECONDS);
        verify(store).appendCommitMark(txnID, AckType.Individual);
        verify(subscription, times(2)).acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any());
        assertThat(handle.getStats(false).ongoingTxnSize).isZero();
    }

    @Test
    public void testResetDoesNotMaskCommitPersistenceFailure() throws Exception {
        when(store.appendIndividualAck(any(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
        TxnID txnID = new TxnID(1, 4);
        handle.individualAcknowledgeMessage(txnID, positions(5, 4)).get(10, TimeUnit.SECONDS);
        when(subscription.getLastCursorResetFuture()).thenReturn(null)
                .thenReturn(CompletableFuture.completedFuture(null));
        var failure = new ManagedLedgerException("cursor write failed");
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any()))
                .thenReturn(CompletableFuture.failedFuture(failure))
                .thenReturn(CompletableFuture.completedFuture(null));

        var commit = handle.commitTxn(txnID, Map.of(), 0L);
        assertThat(commit).failsWithin(10, TimeUnit.SECONDS).withThrowableThat().withCause(failure);
        verify(subscription).acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any());
        assertThat(handle.getStats(false).ongoingTxnSize).isOne();
    }

    @DataProvider
    public Object[][] cursorAnswers() {
        return new Object[][] {{true}, {false}};
    }

    /** The cursor has got the ack before the reset, so the transaction has nothing pending after it. */
    @Test(dataProvider = "cursorAnswers")
    public void testResetBetweenCursorAckAndEndOfCommit(boolean stored) throws Exception {
        TxnID txnID = new TxnID(1, 6);
        acknowledge(txnID, positions(5, 6));
        CompletableFuture<Void> cursorAck = new CompletableFuture<>();
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any())).thenReturn(cursorAck);
        var commit = handle.commitTxn(txnID, Map.of(), 0L);
        awaitAcksOfCommits(1);
        if (!stored) {
            cursorAck.completeExceptionally(new ManagedLedgerException("not stored"));
            assertThat(commit).failsWithin(10, TimeUnit.SECONDS);
        }

        handle.rebuildIndividualAckPositionsAfterReset();
        assertThat(handle.getIndividualAckPositions()).as("The reset asked for the message again").isEmpty();
        assertThat(handle.getStats(false).ongoingTxnSize).isZero();

        if (stored) {
            cursorAck.complete(null);
            commit.get(10, TimeUnit.SECONDS);
        }
        // The coordinator can repeat a commit. It must not undo the reset.
        handle.commitTxn(txnID, Map.of(), 0L).get(10, TimeUnit.SECONDS);
        verify(subscription).acknowledgeMessageAsync(anyList(), any(), any());
        assertThat(handle.getIndividualAckPositions()).isEmpty();
    }

    /** The cursor hasn't got the ack, so the reset must neither show the message nor drop the commit. */
    @Test
    public void testResetCompletesAfterItRejectedAckOfCommit() throws Exception {
        TxnID txnID = new TxnID(1, 7);
        acknowledge(txnID, positions(5, 7));
        CompletableFuture<Void> reset = new CompletableFuture<>();
        when(subscription.getLastCursorResetFuture()).thenReturn(null).thenReturn(reset);
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any()))
                .thenReturn(CompletableFuture.failedFuture(new CursorResetInProgressException()))
                .thenReturn(CompletableFuture.completedFuture(null));
        var commit = handle.commitTxn(txnID, Map.of(), 0L);
        awaitAcksOfCommits(1);

        handle.rebuildIndividualAckPositionsAfterReset();
        assertThat(handle.getIndividualAckPositions()).containsOnlyKeys(PositionFactory.create(5, 7));
        assertThat(commit).isNotDone();

        reset.complete(null);
        commit.get(10, TimeUnit.SECONDS);
        verify(subscription, times(2)).acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any());
        assertThat(handle.getStats(false).ongoingTxnSize).isZero();
    }

    /** The coordinator repeats a commit. The cursor has got the ack of the first one, and rejects the second. */
    @Test
    public void testResetRejectsAckOfRepeatedCommit() throws Exception {
        TxnID txnID = new TxnID(1, 8);
        acknowledge(txnID, positions(5, 8));
        CompletableFuture<Void> cursorAck = new CompletableFuture<>();
        CompletableFuture<Void> reset = new CompletableFuture<>();
        when(subscription.getLastCursorResetFuture()).thenReturn(null, null, reset);
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any())).thenReturn(cursorAck)
                .thenReturn(CompletableFuture.failedFuture(new CursorResetInProgressException()));
        var commit = handle.commitTxn(txnID, Map.of(), 0L);
        var repeated = handle.commitTxn(txnID, Map.of(), 0L);
        awaitAcksOfCommits(2);

        handle.rebuildIndividualAckPositionsAfterReset();
        reset.complete(null);
        repeated.get(10, TimeUnit.SECONDS);
        cursorAck.complete(null);
        commit.get(10, TimeUnit.SECONDS);
        assertThat(handle.getIndividualAckPositions()).isEmpty();
        assertThat(handle.getStats(false).ongoingTxnSize).isZero();
        verify(subscription, times(2)).acknowledgeMessageAsync(anyList(), any(), any());
    }

    /** The end of the first commit must not remove an ack that came after the reset. */
    @Test
    public void testLateAckBetweenResetAndEndOfCommit() throws Exception {
        TxnID txnID = new TxnID(1, 9);
        acknowledge(txnID, positions(5, 9));
        CompletableFuture<Void> cursorAck = new CompletableFuture<>();
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any())).thenReturn(cursorAck)
                .thenReturn(CompletableFuture.completedFuture(null));
        var commit = handle.commitTxn(txnID, Map.of(), 0L);
        awaitAcksOfCommits(1);
        handle.rebuildIndividualAckPositionsAfterReset();
        acknowledge(txnID, positions(5, 10));
        cursorAck.complete(null);
        commit.get(10, TimeUnit.SECONDS);
        assertThat(handle.getIndividualAckPositions()).containsOnlyKeys(PositionFactory.create(5, 10));
        assertThat(handle.getStats(false).ongoingTxnSize).isOne();

        handle.commitTxn(txnID, Map.of(), 0L).get(10, TimeUnit.SECONDS);
        verify(subscription).acknowledgeMessageAsync(List.of(PositionFactory.create(5, 10)), AckType.Individual,
                Map.of());
        assertThat(handle.getStats(false).ongoingTxnSize).isZero();
    }

    @DataProvider
    public Object[][] ordersOfAckAndReset() {
        return new Object[][] {{true}, {false}};
    }

    /**
     * Two resets can overlap, and then one of them can complete while the commit gives its ack to the cursor. The
     * commit is applied after that reset, whether the reset has undone the ack or not.
     */
    @Test(dataProvider = "ordersOfAckAndReset")
    public void testResetCompletesWhileCursorGetsAck(boolean ackUndoneByReset) throws Exception {
        TxnID txnID = new TxnID(1, 10);
        Position position = PositionFactory.create(5, 11);
        acknowledge(txnID, positions(5, 11));
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any())).thenAnswer(__ -> {
            handle.rebuildIndividualAckPositionsAfterReset();
            if (!ackUndoneByReset) {
                deleteInCursor(position);
            }
            return CompletableFuture.completedFuture(null);
        }).thenAnswer(__ -> {
            deleteInCursor(position);
            return CompletableFuture.completedFuture(null);
        });

        handle.commitTxn(txnID, Map.of(), 0L).get(10, TimeUnit.SECONDS);
        assertThat(handle.getIndividualAckPositions()).isEmpty();
        assertThat(handle.getStats(false).ongoingTxnSize).isZero();
        verify(subscription, times(2)).acknowledgeMessageAsync(List.of(position), AckType.Individual, Map.of());
        verify(store).appendCommitMark(any(), any());
    }

    /** Does what the subscription does with an ack once the cursor has it. */
    private void deleteInCursor(Position position) {
        when(subscription.getCursor().isMessageDeleted(position)).thenReturn(true);
        handle.clearIndividualPosition(position);
    }

    @Test
    public void testManyResetsCompleteWhileCursorGetsAck() throws Exception {
        int resets = 5000;
        TxnID txnID = new TxnID(1, 11);
        acknowledge(txnID, positions(5, 12));
        AtomicInteger acks = new AtomicInteger();
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any())).thenAnswer(__ -> {
            if (acks.incrementAndGet() <= resets) {
                handle.rebuildIndividualAckPositionsAfterReset();
            }
            return CompletableFuture.completedFuture(null);
        });
        handle.commitTxn(txnID, Map.of(), 0L).get(30, TimeUnit.SECONDS);
        assertThat(acks).hasValue(resets + 1);
        assertThat(handle.getStats(false).ongoingTxnSize).isZero();
    }

    /** The ack isn't given to the cursor again, and the commit ends. */
    @Test
    public void testCloseAfterResetCompletedWhileCursorGotAck() throws Exception {
        TxnID txnID = new TxnID(1, 12);
        acknowledge(txnID, positions(5, 13));
        CompletableFuture<Void> cursorAck = new CompletableFuture<>();
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any())).thenAnswer(__ -> {
            handle.rebuildIndividualAckPositionsAfterReset();
            return cursorAck;
        });
        var commit = handle.commitTxn(txnID, Map.of(), 0L);
        awaitAcksOfCommits(1);
        handle.closeAsync().get(10, TimeUnit.SECONDS);
        cursorAck.complete(null);
        assertThat(commit).failsWithin(10, TimeUnit.SECONDS).withThrowableThat()
                .withCauseInstanceOf(ServiceUnitNotReadyException.class);
        verify(subscription).acknowledgeMessageAsync(anyList(), any(), any());
    }

    private void acknowledge(TxnID txnID, List<MutablePair<Position, Integer>> positions) throws Exception {
        when(store.appendIndividualAck(any(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
        handle.individualAcknowledgeMessage(txnID, positions).get(10, TimeUnit.SECONDS);
    }

    /** Also waits until the handle has finished the tasks that gave the acks to the cursor. */
    private void awaitAcksOfCommits(int count) throws Exception {
        verify(subscription, timeout(10000).times(count))
                .acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any());
        pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testCloseWhileCommitWaitsForReset() throws Exception {
        when(store.appendIndividualAck(any(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
        TxnID txnID = new TxnID(1, 5);
        handle.individualAcknowledgeMessage(txnID, positions(5, 5)).get(10, TimeUnit.SECONDS);
        var reset = new CompletableFuture<Void>();
        when(subscription.getLastCursorResetFuture()).thenReturn(reset);
        var commit = handle.commitTxn(txnID, Map.of(), 0L);
        verify(subscription, timeout(10000)).getLastCursorResetFuture();
        assertThat(commit).isNotDone();

        handle.closeAsync().get(10, TimeUnit.SECONDS);
        handle = null;
        reset.complete(null);
        assertThat(commit).failsWithin(10, TimeUnit.SECONDS).withThrowableThat()
                .withCauseInstanceOf(ServiceUnitNotReadyException.class);
        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
    }

    @Test
    public void testResetCoversReplayedCommitBeforeCursorCallback() throws Exception {
        TxnID committed = new TxnID(1, 1);
        TxnID open = new TxnID(1, 2);
        var reset = new CompletableFuture<Void>();
        var cursorAck = new CompletableFuture<Void>();
        when(subscription.getLastCursorResetFuture()).thenReturn(reset);
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any())).thenReturn(cursorAck);
        pinnedExecutor.submit(() -> {
            handle.handleIndividualAckRecover(committed, positions(5, 1));
            handle.handleIndividualAckRecover(open, positions(5, 2));
            handle.handleCommit(committed, AckType.Individual, Map.of());
        }).get(10, TimeUnit.SECONDS);
        verify(subscription).acknowledgeMessageAsync(List.of(PositionFactory.create(5, 1)), AckType.Individual, null);

        handle.rebuildIndividualAckPositionsAfterReset();
        reset.complete(null);
        assertThat(handle.getIndividualAckPositions()).containsOnlyKeys(PositionFactory.create(5, 2));
        assertThat(handle.getStats(false).ongoingTxnSize).isOne();

        cursorAck.complete(null);
        pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
        assertThat(handle.getIndividualAckPositions()).containsOnlyKeys(PositionFactory.create(5, 2));
        verify(subscription).acknowledgeMessageAsync(anyList(), any(), any());
    }

    @DataProvider
    public Object[][] resetBeforeAnswer() {
        return new Object[][]{{false}, {true}};
    }

    /** Only a reset replaces the commits of the replay that the cursor hasn't answered yet. */
    @Test(dataProvider = "resetBeforeAnswer")
    public void testReplayedCommitIsKeptUntilCursorAnswers(boolean reset) throws Exception {
        TxnID committed = new TxnID(1, 1);
        CompletableFuture<Void> cursorAck = new CompletableFuture<>();
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any())).thenReturn(cursorAck);
        pinnedExecutor.submit(() -> {
            handle.handleIndividualAckRecover(committed, positions(5, 1));
            handle.handleCommit(committed, AckType.Individual, Map.of());
            handle.completeReplayOfIndividualAcks();
        }).get(10, TimeUnit.SECONDS);
        assertThat(handle.getStats(false).ongoingTxnSize).isOne();

        if (reset) {
            handle.rebuildIndividualAckPositionsAfterReset();
            assertThat(handle.getStats(false).ongoingTxnSize).isZero();
            assertThat(handle.getIndividualAckPositions()).isEmpty();
        }
        cursorAck.complete(null);
        pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
        assertThat(handle.getStats(false).ongoingTxnSize).isZero();
    }

    /**
     * The dispatcher acknowledges the messages that it skips while it holds its lock, and such an ack takes the lock of
     * the handle. So the handle must not call the subscription, the dispatcher or a consumer while it holds its lock.
     */
    @Test
    public void testAbortCallsSubscriptionWithoutHoldingLock() throws Exception {
        when(store.appendIndividualAck(any(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
        when(store.appendAbortMark(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        Consumer consumer = mock(Consumer.class);
        when(subscription.getType()).thenReturn(SubType.Shared);
        when(subscription.getConsumers()).thenReturn(List.of(consumer));
        doAnswer(invocation -> assertLockNotHeld()).when(consumer).removePendingAckAndDecrementUnacked(5, 4);
        Position position = PositionFactory.create(5, 4);
        doAnswer(invocation -> {
            assertThat(handle.getPositionInPendingAck(position))
                    .as("The ack must be released before the redelivery, or the dispatcher skips the message").isNull();
            return assertLockNotHeld();
        }).when(subscription).redeliverUnacknowledgedMessages(any(), anyList());

        TxnID txnID = new TxnID(1, 4);
        handle.individualAcknowledgeMessage(txnID, positions(5, 4)).get(10, TimeUnit.SECONDS);
        assertThat(handle.getPositionInPendingAck(position)).isNotNull();
        handle.abortTxn(txnID, null, 0L).get(10, TimeUnit.SECONDS);

        // The consumer's pending ack is released first: the redelivery can add one for the same message
        InOrder inOrder = inOrder(consumer, subscription);
        inOrder.verify(consumer).removePendingAckAndDecrementUnacked(5, 4);
        inOrder.verify(subscription).redeliverUnacknowledgedMessages(any(), eq(List.of(position)));
    }

    @DataProvider
    public Object[][] duringReset() {
        return new Object[][]{{false}, {true}};
    }

    /** The ack can disconnect the consumers of a topic that was migrated, which takes the lock of the dispatcher. */
    @Test(dataProvider = "duringReset")
    public void testCommitCallsSubscriptionWithoutHoldingLock(boolean duringReset) throws Exception {
        CompletableFuture<Void> reset = new CompletableFuture<>();
        when(subscription.getLastCursorResetFuture()).thenReturn(duringReset ? reset : null);
        when(store.appendIndividualAck(any(), anyList())).thenReturn(CompletableFuture.completedFuture(null));
        // The transaction acknowledges index 0 of a batch of 3 messages
        Position position = createPositionWithAckSet(5, 5, new long[]{0b110});
        doAnswer(invocation -> {
            assertLockNotHeld();
            // Another thread can acknowledge index 1 without a transaction meanwhile
            CompletableFuture.runAsync(() -> handle.syncBatchPositionAckSetForTransaction(
                    createPositionWithAckSet(5, 5, new long[]{0b101}))).get(10, TimeUnit.SECONDS);
            assertThat(getAckSetArrayOrNull(handle.getPositionInPendingAck(position))).containsExactly(0b100L);
            List<Position> acknowledged = invocation.getArgument(0);
            assertThat(acknowledged).containsExactly(position);
            assertThat(getAckSetArrayOrNull(acknowledged.get(0)))
                    .as("The commit must acknowledge only the messages of the transaction").containsExactly(0b110L);
            return CompletableFuture.completedFuture(null);
        }).when(subscription).acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any());

        TxnID txnID = new TxnID(1, 5);
        handle.individualAcknowledgeMessage(txnID, List.of(MutablePair.of(position, 3))).get(10, TimeUnit.SECONDS);
        CompletableFuture<Void> commit = handle.commitTxn(txnID, Map.of(), 0L);
        if (duringReset) {
            verify(subscription, timeout(10_000)).getLastCursorResetFuture();
            verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
            reset.complete(null);
        }
        commit.get(10, TimeUnit.SECONDS);

        verify(subscription).acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any());
        assertThat(handle.getStats(false).ongoingTxnSize).isEqualTo(0);
    }

    /** The callbacks of an ack belong to the consumer and the connection. */
    @Test
    public void testAckIsCompletedWithoutHoldingLock() throws Exception {
        TxnID txnID = new TxnID(1, 6);
        TxnID failingTxnID = new TxnID(1, 7);
        when(store.appendIndividualAck(eq(txnID), anyList())).thenReturn(CompletableFuture.completedFuture(null));
        when(store.appendIndividualAck(eq(failingTxnID), anyList()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("injected")));

        List<CompletableFuture<Void>> acks;
        List<CompletableFuture<Void>> callbacks;
        CountDownLatch release = blockPinnedExecutor();
        try {
            // Accepted, failed to be written, and rejected
            acks = List.of(handle.individualAcknowledgeMessage(txnID, positions(5, 6)),
                    handle.individualAcknowledgeMessage(failingTxnID, positions(5, 7)),
                    handle.individualAcknowledgeMessage(failingTxnID, positions(5, 6)));
            // Registered before the acks are completed, so that they run on the thread that completes them
            callbacks = acks.stream().map(ack -> ack.handle((__, e) -> assertLockNotHeld())).toList();
        } finally {
            release.countDown();
        }

        for (CompletableFuture<Void> callback : callbacks) {
            callback.get(10, TimeUnit.SECONDS);
        }
        assertThat(acks.get(0)).isCompleted();
        assertThat(acks.get(1)).isCompletedExceptionally();
        assertThat(acks.get(2)).isCompletedExceptionally();
    }

    private Void assertLockNotHeld() {
        assertThat(Thread.holdsLock(handle)).as("The lock of the handle is held").isFalse();
        return null;
    }

    @DataProvider
    public Object[][] replayMutations() {
        return new Object[][]{{PendingAckOp.ACK}, {PendingAckOp.ABORT}};
    }

    @Test(dataProvider = "replayMutations")
    public void testResetWhileReplayingIndividualAcks(PendingAckOp op) throws Exception {
        // Without an ack set, since the handle copies a position that has one
        Position first = spy(PositionFactory.create(5, 1));
        TxnID secondTxn = new TxnID(1, 2);
        Thread replayThread = pinnedExecutor.submit(() -> {
            handle.handleIndividualAckRecover(new TxnID(1, 1), List.of(MutablePair.of(first, 2)));
            handle.handleIndividualAckRecover(secondTxn, positions(5, 2));
            return Thread.currentThread();
        }).get(10, TimeUnit.SECONDS);

        CompletableFuture<Void> resumeReplay = new CompletableFuture<>();
        CompletableFuture<Void> replay = resumeReplay.thenRunAsync(() -> {
            if (op == PendingAckOp.ABORT) {
                handle.handleAbort(secondTxn, AckType.Individual);
            } else {
                handle.handleIndividualAckRecover(new TxnID(1, 3), positions(5, 3));
            }
        }, pinnedExecutor);

        // Resume replay while the reset is copying the first transaction, before it visits the second.
        long resetThreadId = Thread.currentThread().threadId();
        doAnswer(invocation -> {
            resumeReplay.complete(null);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> {
                ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(replayThread.threadId());
                return replay.isDone() || (info != null && info.getLockOwnerId() == resetThreadId);
            });
            return invocation.callRealMethod();
        }).when(first).getExtension(AckSetState.class);

        handle.rebuildIndividualAckPositionsAfterReset();
        replay.get(10, TimeUnit.SECONDS);
        assertThat(handle.getPositionInPendingAck(first)).isSameAs(first);
        if (op == PendingAckOp.ABORT) {
            assertThat(handle.getIndividualAckPositions()).containsOnlyKeys(PositionFactory.create(5, 1));
        } else {
            assertThat(handle.getIndividualAckPositions()).containsOnlyKeys(
                    PositionFactory.create(5, 1), PositionFactory.create(5, 2), PositionFactory.create(5, 3));
        }
    }

    @DataProvider
    public Object[][] topics() {
        return new Object[][]{{"persistent://public/default/pending-ack-reset", true},
                {"segment://public/default/pending-ack-reset/0000-ffff-0", false}};
    }

    /** If the log can't be opened, a reset must not go on as if it was saved. Segments have no such log. */
    @Test(dataProvider = "topics")
    public void testSaveCursorResetWhenHandleFailed(String topic, boolean fails) throws Exception {
        when(subscription.getTopicName()).thenReturn(topic);
        var provider = subscription.getTopic().getBrokerService().getPulsar().getTransactionPendingAckStoreProvider();
        CompletableFuture<Boolean> initialized = new CompletableFuture<>();
        when(provider.checkInitializedBefore(subscription)).thenReturn(initialized);
        PendingAckHandleImpl failedHandle = new PendingAckHandleImpl(subscription);
        CompletableFuture<Void> saved = failedHandle.saveCursorReset(Duration.ofMinutes(1));
        assertThat(saved.isDone()).isEqualTo(!fails);

        initialized.completeExceptionally(new IllegalStateException("Failed to open the log"));
        if (fails) {
            assertThat(saved).failsWithin(10, TimeUnit.SECONDS);
        } else {
            assertThat(saved).isCompleted();
        }
        verify(store, never()).saveCursorReset();
        failedHandle.closeAsync().get(10, TimeUnit.SECONDS);
    }

    private static List<MutablePair<Position, Integer>> positions(long ledgerId, long entryId) {
        return List.of(MutablePair.of(PositionFactory.create(ledgerId, entryId), 1));
    }

    /**
     * Occupies the pinned executor until the returned latch is released, so that any work handed to it stays queued.
     */
    private CountDownLatch blockPinnedExecutor() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        pinnedExecutor.execute(() -> {
            started.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
        return release;
    }
}
