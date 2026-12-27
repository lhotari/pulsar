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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.util.Timer;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.metadata.TxnEvent;
import org.apache.pulsar.broker.transaction.metadata.TxnHeader;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnState;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.transaction.common.exception.TransactionConflictException;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The v5 coordinator sends the end-txn response once the transaction header is terminal and the subscription events
 * are published, before the ack participants have applied the outcome. In that window the handle still holds the
 * finished transaction in {@code cumulativeAckOfTransaction}; the cumulative ack of the next transaction on the same
 * (segment, subscription) must not be rejected because of it.
 *
 * <p>The tests pin the window: the outcome is published as {@code TransactionCoordinatorV5#endTransaction} does,
 * and the header read of the reconcile that the event triggers is held, so the handle has not applied the outcome
 * when the next transaction acks.
 */
@Test(groups = "broker")
public class PendingAckHandleImplCumulativeAckConflictTest {

    private static final String SEGMENT = "segment://public/default/topic/0000-ffff-0";
    private static final String REGULAR_TOPIC = "persistent://public/default/topic";
    private static final String SUB = "my-sub";

    private MetadataStore store;
    private TxnMetadataStore txnStore;
    private TxnMetadataStore gatingStore;
    private PersistentSubscription subscription;
    private ExecutorService pinnedExecutor;
    private TransactionPendingAckStoreProvider provider;
    private PendingAckHandleImpl handle;

    private TxnID txn1;
    private TxnID txn2;
    private String txn1Key;

    /**
     * Holds the first header read of txn1, which is the reconcile triggered by the commit event, so the decision
     * stays published-but-unapplied until the test releases it. Later reads pass through. TestNG runs all the tests
     * of the class on one instance, so {@link #setUp()} creates the gate anew for each test.
     */
    private CompletableFuture<Void> releaseReconcile;
    private CountDownLatch reconcileReadStarted;
    private AtomicInteger txn1HeaderReads;

    @BeforeMethod
    public void setUp() throws Exception {
        txn1 = new TxnID(1, 1);
        txn2 = new TxnID(2, 0);
        txn1Key = TxnIds.toKey(txn1);
        releaseReconcile = new CompletableFuture<>();
        reconcileReadStarted = new CountDownLatch(1);
        txn1HeaderReads = new AtomicInteger();

        store = MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        txnStore = new TxnMetadataStore(store);

        pinnedExecutor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pending-ack-pinned"));
        subscription = mock(PersistentSubscription.class, RETURNS_DEEP_STUBS);
        when(subscription.getTopicName()).thenReturn(SEGMENT);
        when(subscription.getName()).thenReturn(SUB);
        when(subscription.getLastCursorResetFuture()).thenReturn(null);
        // The cursor is before m0; both cumulative acks are past the mark-delete position.
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(PositionFactory.create(2, -1));
        when(subscription.getTxnAckGeneration().getOrCreate())
                .thenReturn(CompletableFuture.completedFuture("generation"));
        // The cursor ack completes at once, so a commit that gets applied is not held up by the mock.
        when(subscription.acknowledgeMessageAsync(anyList(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));

        gatingStore = spy(txnStore);
        doAnswer(invocation -> {
            String txnIdKey = invocation.getArgument(0);
            if (txn1Key.equals(txnIdKey) && txn1HeaderReads.incrementAndGet() == 1) {
                reconcileReadStarted.countDown();
                return releaseReconcile.thenCompose(ignored -> txnStore.getHeader(txnIdKey));
            }
            return invocation.callRealMethod();
        }).when(gatingStore).getHeader(anyString());

        provider = mock(TransactionPendingAckStoreProvider.class);
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, gatingStore, mock(Timer.class));
        when(provider.checkInitializedBefore(subscription)).thenReturn(CompletableFuture.completedFuture(true));
        when(provider.newPendingAckStore(subscription)).thenReturn(CompletableFuture.completedFuture(ackStore));

        var pulsar = subscription.getTopic().getBrokerService().getPulsar();
        when(pulsar.getTransactionExecutorProvider().getExecutor(any(PendingAckHandleImpl.class)))
                .thenReturn(pinnedExecutor);
        when(pulsar.getTransactionPendingAckStoreProvider()).thenReturn(provider);
        when(pulsar.getConfig().isAcknowledgmentAtBatchIndexLevelEnabled()).thenReturn(true);

        handle = new PendingAckHandleImpl(subscription);
        handle.pendingAckHandleFuture().get(10, TimeUnit.SECONDS);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (releaseReconcile != null) {
            releaseReconcile.complete(null);
        }
        if (handle != null) {
            handle.closeAsync().get(10, TimeUnit.SECONDS);
        }
        if (pinnedExecutor != null) {
            pinnedExecutor.shutdownNow();
        }
        if (store != null) {
            store.close();
        }
    }

    @Test
    public void testNextTransactionCumulativeAckAcceptedWhilePreviousCommitApplies() throws Exception {
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);

        // txn1 is open and cumulative-acks m0 on this (segment, subscription).
        createOpenHeader(txn1);
        handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS);

        // The coordinator commits txn1: CAS the header to COMMITTED and publish the subscription event —
        // what TransactionCoordinatorV5#endTransaction does; the client's commit() returns once this completes,
        // while applying the decision to the participants happens afterwards.
        endHeader(txn1, TxnState.COMMITTED);
        txnStore.publishSubscriptionEvent(SEGMENT, SUB, new TxnEvent(txn1Key, TxnState.COMMITTED))
                .get(10, TimeUnit.SECONDS);

        // The reconcile the event triggered has started but its header read is held: the decision is published,
        // yet the handle has not applied it — cumulativeAckOfTransaction still holds txn1.
        assertThat(reconcileReadStarted.await(10, TimeUnit.SECONDS))
                .as("the commit event must trigger the pending-ack reconcile").isTrue();

        // The next transaction cumulative-acks m1, past the committed position. The previous commit() has
        // already returned, so this must be accepted (apache/pulsar#28035).
        handle.cumulativeAcknowledgeMessage(txn2, List.of(m1)).get(10, TimeUnit.SECONDS);

        // The previous transaction's commit is applied to the cursor.
        releaseReconcile.complete(null);
        verify(subscription, timeout(10_000))
                .acknowledgeMessageAsync(eq(List.of(m0)), eq(AckType.Cumulative), any());
    }

    @Test
    public void testNextTransactionCumulativeAckAcceptedWhilePreviousAbortApplies() throws Exception {
        Position m0 = PositionFactory.create(3, 0);

        createOpenHeader(txn1);
        handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS);

        endHeader(txn1, TxnState.ABORTED);
        txnStore.publishSubscriptionEvent(SEGMENT, SUB, new TxnEvent(txn1Key, TxnState.ABORTED))
                .get(10, TimeUnit.SECONDS);
        assertThat(reconcileReadStarted.await(10, TimeUnit.SECONDS))
                .as("the abort event must trigger the pending-ack reconcile").isTrue();

        // txn1 was aborted, so the next transaction may cumulative-ack the same message again.
        handle.cumulativeAcknowledgeMessage(txn2, List.of(m0)).get(10, TimeUnit.SECONDS);

        releaseReconcile.complete(null);
        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
    }

    /** A client that retries after an abort acknowledges the messages that it still has. */
    @Test
    public void testNextTransactionIndividualAckAcceptedWhilePreviousAbortApplies() throws Exception {
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);
        createOpenHeader(txn1);
        handle.individualAcknowledgeMessage(txn1, List.of(MutablePair.of(m0, 0), MutablePair.of(m1, 0)))
                .get(10, TimeUnit.SECONDS);

        endHeader(txn1, TxnState.ABORTED);
        txnStore.publishSubscriptionEvent(SEGMENT, SUB, new TxnEvent(txn1Key, TxnState.ABORTED))
                .get(10, TimeUnit.SECONDS);
        assertThat(reconcileReadStarted.await(10, TimeUnit.SECONDS))
                .as("the abort event must trigger the pending-ack reconcile").isTrue();

        handle.individualAcknowledgeMessage(txn2, List.of(MutablePair.of(m0, 0), MutablePair.of(m1, 0)))
                .get(10, TimeUnit.SECONDS);
    }

    /** The outcome of the first transaction waits for its ack, and the ack of the second one waits for the outcome. */
    @Test(dataProvider = "ackTypes")
    public void testNextTransactionAckAcceptedAfterAbortDuringAck(AckType ackType) throws Exception {
        releaseReconcile.complete(null);
        CompletableFuture<Stat> append = new CompletableFuture<>();
        doReturn(append).when(gatingStore).appendOp(eq(txn1Key), any());
        createOpenHeader(txn1);
        CompletableFuture<Void> firstAck = acknowledge(ackType, txn1);
        verify(gatingStore, timeout(10_000)).appendOp(eq(txn1Key), any());
        endHeader(txn1, TxnState.ABORTED);

        CompletableFuture<Void> nextAck = acknowledge(ackType, txn2);
        verify(gatingStore, timeout(10_000)).getHeader(txn1Key);
        // The header is read on the handle's executor, and the outcome is postponed there before this task runs
        pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
        assertThat(nextAck).isNotDone();

        append.complete(new Stat("/txn/op/" + txn1Key + "-00000000000000000001", 0, 0, 0, false, false));

        firstAck.get(10, TimeUnit.SECONDS);
        nextAck.get(10, TimeUnit.SECONDS);
    }

    @DataProvider
    public Object[][] ackTypes() {
        return new Object[][] {{AckType.Individual}, {AckType.Cumulative}};
    }

    @DataProvider
    public Object[][] lateAcks() {
        return new Object[][] {
                {AckType.Individual, true, false}, {AckType.Individual, false, false}, {AckType.Individual, true, true},
                {AckType.Cumulative, true, false}, {AckType.Cumulative, false, false},
                {AckType.Cumulative, true, true}};
    }

    /** The ack arrives after its transaction was aborted. A later end of any transaction on the subscription helps. */
    @Test(dataProvider = "lateAcks")
    public void testLowWaterMarkReleasesLateAck(AckType ackType, boolean commit, boolean reload) throws Exception {
        when(subscription.getTopicName()).thenReturn(REGULAR_TOPIC);
        InMemoryPendingAckLog log = new InMemoryPendingAckLog();
        replaceHandle(log);
        TxnID ended = new TxnID(1, 5);
        handle.abortTxn(ended, null, 4).get(10, TimeUnit.SECONDS);
        acknowledge(ackType, ended).get(10, TimeUnit.SECONDS);
        if (reload) {
            replaceHandle(log);
        }

        // Too low, and another coordinator
        handle.abortTxn(new TxnID(1, 6), null, 4).get(10, TimeUnit.SECONDS);
        handle.abortTxn(new TxnID(2, 8), null, 7).get(10, TimeUnit.SECONDS);
        // A wrong release would be done after two more tasks
        pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
        pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
        TxnID next = new TxnID(1, 9);
        assertConflict(acknowledge(ackType, next));

        TxnID other = new TxnID(1, 8);
        if (commit) {
            handle.commitTxn(other, Map.of(), 7).get(10, TimeUnit.SECONDS);
        } else {
            handle.abortTxn(other, null, 7).get(10, TimeUnit.SECONDS);
        }
        Awaitility.await().untilAsserted(() -> assertThat(holdsAck(ended)).isFalse());
        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());

        // The low water mark has written the abort, so a reload doesn't restore the ack
        replaceHandle(log);
        acknowledge(ackType, next).get(10, TimeUnit.SECONDS);
    }

    @DataProvider
    public Object[][] endOfTransaction() {
        return new Object[][] {{true}, {false}};
    }

    /**
     * An older version rejected the cumulative ack of a transaction, because another one had one, but wrote its record.
     * It wrote no mark when the transaction ended. The replay restores the ack, since the mark-delete position has
     * passed the one of the other transaction. All later cumulative acks conflict with it, so only the end of a
     * transaction that has no ack can release it.
     */
    @Test(dataProvider = "endOfTransaction")
    public void testLowWaterMarkReleasesRejectedCumulativeAckOfOldLog(boolean commit) throws Exception {
        Position passed = PositionFactory.create(3, 0);
        Position last = PositionFactory.create(3, 2);
        TxnID rejected = new TxnID(1, 5);
        InMemoryPendingAckLog log = new InMemoryPendingAckLog();
        log.appendCumulativeAck(new TxnID(1, 4), passed);
        log.appendCumulativeAck(rejected, PositionFactory.create(3, 1));
        log.appendAbortMark(new TxnID(1, 4), AckType.Cumulative);
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(passed);
        when(subscription.getTopicName()).thenReturn(REGULAR_TOPIC);
        replaceHandle(log);
        TxnID next = new TxnID(1, 9);
        assertConflict(handle.cumulativeAcknowledgeMessage(next, List.of(last)));

        // The low water mark is too low while an older transaction is open, or is the one of another coordinator
        endTransaction(new TxnID(1, 7), commit, 4);
        endTransaction(new TxnID(2, 9), commit, 8);
        pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
        pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
        assertConflict(handle.cumulativeAcknowledgeMessage(next, List.of(last)));

        endTransaction(next, commit, 5);
        Awaitility.await().untilAsserted(() ->
                assertThat(handle.getTransactionInPendingAckStats(rejected).cumulativeAckPosition).isNull());
        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());

        // The next ack is accepted without a reload, and is the one that a reload restores
        TxnID accepted = new TxnID(1, 10);
        handle.cumulativeAcknowledgeMessage(accepted, List.of(last)).get(10, TimeUnit.SECONDS);
        replaceHandle(log);
        endTransaction(accepted, true, 9);
        verify(subscription).acknowledgeMessageAsync(eq(List.of(last)), eq(AckType.Cumulative), any());
    }

    private void endTransaction(TxnID txnID, boolean commit, long lowWaterMark) throws Exception {
        (commit ? handle.commitTxn(txnID, Map.of(), lowWaterMark) : handle.abortTxn(txnID, null, lowWaterMark))
                .get(10, TimeUnit.SECONDS);
    }

    /** Segments pass 0 as the low water mark, and the IDs of their transactions start with 0. */
    @Test(dataProvider = "ackTypes")
    public void testFirstTransactionIsNotReleasedWithoutLowWaterMark(AckType ackType) throws Exception {
        replaceHandle(new InMemoryPendingAckLog());
        TxnID first = new TxnID(1, 0);
        acknowledge(ackType, first).get(10, TimeUnit.SECONDS);
        TxnID other = new TxnID(1, 1);
        handle.individualAcknowledgeMessage(other, List.of(MutablePair.of(PositionFactory.create(3, 7), 1)))
                .get(10, TimeUnit.SECONDS);

        handle.abortTxn(other, null, 0).get(10, TimeUnit.SECONDS);

        // Both tasks of a release would have run before this one
        pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
        pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
        assertThat(holdsAck(first)).isTrue();
    }

    private boolean holdsAck(TxnID txnID) {
        return handle.getTransactionInPendingAckStats(txnID).cumulativeAckPosition != null
                || handle.getPositionInPendingAck(PositionFactory.create(3, 0)) != null;
    }

    private CompletableFuture<Void> acknowledge(AckType ackType, TxnID txnID) {
        Position m0 = PositionFactory.create(3, 0);
        return ackType == AckType.Cumulative ? handle.cumulativeAcknowledgeMessage(txnID, List.of(m0))
                : handle.individualAcknowledgeMessage(txnID, List.of(MutablePair.of(m0, 1)));
    }

    /** The header of the other transaction is read once, and only because of the conflict. */
    @Test
    public void testIndividualAckOfOpenTransactionStillConflicts() throws Exception {
        releaseReconcile.complete(null);
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);
        createOpenHeader(txn1);
        handle.individualAcknowledgeMessage(txn1, List.of(MutablePair.of(m0, 0))).get(10, TimeUnit.SECONDS);
        handle.individualAcknowledgeMessage(txn2, List.of(MutablePair.of(m1, 0))).get(10, TimeUnit.SECONDS);
        verify(gatingStore, never()).getHeader(anyString());

        assertConflict(handle.individualAcknowledgeMessage(txn2, List.of(MutablePair.of(m0, 0))));

        verify(gatingStore).getHeader(anyString());
        verify(gatingStore).getHeader(txn1Key);
    }

    @Test
    public void testAbortKeepsPartOfBatchThatOtherTransactionAcknowledged() throws Exception {
        InMemoryPendingAckLog log = new InMemoryPendingAckLog();
        replaceHandle(log);
        log.hold = true;
        handle.individualAcknowledgeMessage(txn1, List.of(partOfBatch(0b10)));
        handle.individualAcknowledgeMessage(txn2, List.of(partOfBatch(0b01)));
        CompletableFuture<Void> abort = handle.abortTxn(txn1, null, 0);
        log.awaitHeld(3);

        log.release();
        abort.get(10, TimeUnit.SECONDS);

        TxnID txn3 = new TxnID(3, 0);
        assertConflict(handle.individualAcknowledgeMessage(txn3, List.of(partOfBatch(0b01))));
        handle.individualAcknowledgeMessage(txn3, List.of(partOfBatch(0b10))).get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testCumulativeAckOfOpenTransactionStillConflicts() throws Exception {
        // No reconcile to hold in this test.
        releaseReconcile.complete(null);
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);

        createOpenHeader(txn1);
        handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS);

        // txn1 is still open: the cumulative ack of another transaction conflicts with it.
        assertThatThrownBy(() -> handle.cumulativeAcknowledgeMessage(txn2, List.of(m1)).get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(TransactionConflictException.class);
        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
    }

    /** The coordinator finds no record of the ack, so it sends no event for the segment. */
    @Test
    public void testNextTransactionCumulativeAckAcceptedAfterAbortOfFailedAck() throws Exception {
        releaseReconcile.complete(null);
        Position m0 = PositionFactory.create(3, 0);
        doReturn(CompletableFuture.failedFuture(new MetadataStoreException("injected")))
                .when(gatingStore).appendOp(eq(txn1Key), any());
        createOpenHeader(txn1);
        assertThatThrownBy(() -> handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(MetadataStoreException.class);

        endHeader(txn1, TxnState.ABORTED);

        handle.cumulativeAcknowledgeMessage(txn2, List.of(m0)).get(10, TimeUnit.SECONDS);
        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
    }

    /** The client got errors for the acks, so it expects the messages again, although it commits. */
    @Test
    public void testCommitReleasesAcksOfTransactionWithoutConfirmedAck() throws Exception {
        releaseReconcile.complete(null);
        when(subscription.getType()).thenReturn(SubType.Exclusive);
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);
        doReturn(CompletableFuture.failedFuture(new MetadataStoreException("injected")))
                .when(gatingStore).appendOp(eq(txn1Key), any());
        createOpenHeader(txn1);
        assertThatThrownBy(() -> handle.individualAcknowledgeMessage(txn1, List.of(MutablePair.of(m1, 1)))
                .get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(MetadataStoreException.class);
        assertThatThrownBy(() -> handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(MetadataStoreException.class);

        endHeader(txn1, TxnState.COMMITTED);

        handle.cumulativeAcknowledgeMessage(txn2, List.of(m0)).get(10, TimeUnit.SECONDS);
        assertThat(handle.getIndividualAckPositions()).isEmpty();
        verify(subscription).redeliverUnacknowledgedMessages(any(), eq(List.of(m1)));
        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
    }

    /**
     * A segment that consumers shared has individual acks pending. One consumer gets the whole segment and acks
     * cumulatively in the next transaction, while the previous one is still open.
     */
    @Test
    public void testCommitAppliesIndividualAcksWhileOtherTransactionHoldsCumulativeAck() throws Exception {
        releaseReconcile.complete(null);
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);

        createOpenHeader(txn1);
        handle.individualAcknowledgeMessage(txn1, List.of(MutablePair.of(m1, 1))).get(10, TimeUnit.SECONDS);
        createOpenHeader(txn2);
        handle.cumulativeAcknowledgeMessage(txn2, List.of(m0)).get(10, TimeUnit.SECONDS);

        handle.commitTxn(txn1, Map.of(), 0).get(10, TimeUnit.SECONDS);

        verify(subscription).acknowledgeMessageAsync(eq(List.of(m1)), eq(AckType.Individual), any());
    }

    @Test
    public void testAbortReleasesIndividualAcksWhileOtherTransactionHoldsCumulativeAck() throws Exception {
        releaseReconcile.complete(null);
        when(subscription.getType()).thenReturn(SubType.Exclusive);
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);

        createOpenHeader(txn1);
        handle.individualAcknowledgeMessage(txn1, List.of(MutablePair.of(m1, 1))).get(10, TimeUnit.SECONDS);
        createOpenHeader(txn2);
        handle.cumulativeAcknowledgeMessage(txn2, List.of(m0)).get(10, TimeUnit.SECONDS);

        handle.abortTxn(txn1, null, 0).get(10, TimeUnit.SECONDS);

        // Nobody has the message any more, so another transaction can acknowledge it
        handle.individualAcknowledgeMessage(new TxnID(3, 0), List.of(MutablePair.of(m1, 1)))
                .get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testCommitAppliesIndividualAndCumulativeAcksOfOneTransaction() throws Exception {
        releaseReconcile.complete(null);
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);

        createOpenHeader(txn1);
        handle.individualAcknowledgeMessage(txn1, List.of(MutablePair.of(m1, 1))).get(10, TimeUnit.SECONDS);
        handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS);

        handle.commitTxn(txn1, Map.of(), 0).get(10, TimeUnit.SECONDS);

        verify(subscription).acknowledgeMessageAsync(eq(List.of(m0)), eq(AckType.Cumulative), any());
        verify(subscription).acknowledgeMessageAsync(eq(List.of(m1)), eq(AckType.Individual), any());
    }

    @Test
    public void testAbortReleasesOnlyAcksOfTheTransaction() throws Exception {
        releaseReconcile.complete(null);
        when(subscription.getType()).thenReturn(SubType.Exclusive);
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);
        Position m2 = PositionFactory.create(3, 2);

        createOpenHeader(txn1);
        handle.individualAcknowledgeMessage(txn1, List.of(MutablePair.of(m1, 1))).get(10, TimeUnit.SECONDS);
        handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS);
        createOpenHeader(txn2);
        handle.individualAcknowledgeMessage(txn2, List.of(MutablePair.of(m2, 1))).get(10, TimeUnit.SECONDS);

        handle.abortTxn(txn1, null, 0).get(10, TimeUnit.SECONDS);

        assertThat(handle.getIndividualAckPositions()).containsOnlyKeys(m2);
        handle.cumulativeAcknowledgeMessage(txn2, List.of(m0)).get(10, TimeUnit.SECONDS);
        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
    }

    @Test
    public void testCommitIsRetriedForTheRestAfterIndividualAcksFailed() throws Exception {
        releaseReconcile.complete(null);
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);
        when(subscription.acknowledgeMessageAsync(anyList(), eq(AckType.Individual), any()))
                .thenReturn(CompletableFuture.failedFuture(new ManagedLedgerException("injected")))
                .thenReturn(CompletableFuture.completedFuture(null));

        createOpenHeader(txn1);
        handle.individualAcknowledgeMessage(txn1, List.of(MutablePair.of(m1, 1))).get(10, TimeUnit.SECONDS);
        handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS);

        assertThatThrownBy(() -> handle.commitTxn(txn1, Map.of(), 0).get(10, TimeUnit.SECONDS))
                .hasRootCauseMessage("injected");
        handle.commitTxn(txn1, Map.of(), 0).get(10, TimeUnit.SECONDS);

        verify(subscription).acknowledgeMessageAsync(eq(List.of(m0)), eq(AckType.Cumulative), any());
        verify(subscription, times(2)).acknowledgeMessageAsync(eq(List.of(m1)), eq(AckType.Individual), any());
    }

    /** Messages can expire while the ack is pending. The cursor rejects an ack below the mark-delete position. */
    @Test
    public void testCommitOfCumulativeAckBelowMarkDeletePosition() throws Exception {
        releaseReconcile.complete(null);
        createOpenHeader(txn1);
        handle.cumulativeAcknowledgeMessage(txn1, List.of(PositionFactory.create(3, 0))).get(10, TimeUnit.SECONDS);
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(PositionFactory.create(3, 1));

        handle.commitTxn(txn1, Map.of(), 0).get(10, TimeUnit.SECONDS);

        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
        handle.cumulativeAcknowledgeMessage(txn2, List.of(PositionFactory.create(3, 2))).get(10, TimeUnit.SECONDS);
    }

    /** Older versions wrote this mark for a transaction with individual acks, if another one had a cumulative ack. */
    @Test
    public void testReplayOfCumulativeAbortMarkKeepsAckOfOtherTransaction() throws Exception {
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);
        handle.handleIndividualAckRecover(txn1, List.of(MutablePair.of(m1, 1)));
        handle.handleCumulativeAckRecover(txn2, m0);

        handle.handleAbort(txn1, AckType.Cumulative);

        assertThat(handle.getIndividualAckPositions()).isEmpty();
        handle.commitTxn(txn2, Map.of(), 0).get(10, TimeUnit.SECONDS);
        verify(subscription).acknowledgeMessageAsync(eq(List.of(m0)), eq(AckType.Cumulative), any());
    }

    /**
     * The logs of older versions also have the acks that were rejected. The replay restores one if it doesn't restore
     * the ack that it was in conflict with, because the mark-delete position has passed that one.
     */
    @Test
    public void testReplayOfCumulativeCommitMarkDropsRejectedAckOfOtherTransaction() throws Exception {
        handle.handleCumulativeAckRecover(txn1, PositionFactory.create(2, -1));
        handle.handleCumulativeAckRecover(txn2, PositionFactory.create(3, 1));

        handle.handleCommit(txn1, AckType.Cumulative, Map.of());

        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
        handle.cumulativeAcknowledgeMessage(new TxnID(3, 0), List.of(PositionFactory.create(3, 0)))
                .get(10, TimeUnit.SECONDS);
    }

    /** A failed write of the cursor leaves the mark-delete position at the ack, so the retry has to write it again. */
    @Test
    public void testCommitOfCumulativeAckAtMarkDeletePosition() throws Exception {
        releaseReconcile.complete(null);
        Position m0 = PositionFactory.create(3, 0);
        Position partOfM1 = AckSetStateUtil.createPositionWithAckSet(3, 1, new long[] {0b1100});
        createOpenHeader(txn1);
        handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS);
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(m0);
        handle.commitTxn(txn1, Map.of(), 0).get(10, TimeUnit.SECONDS);
        verify(subscription).acknowledgeMessageAsync(eq(List.of(m0)), eq(AckType.Cumulative), any());

        // The rest of the batch was acknowledged too. The cursor rejects the ack of a part then.
        createOpenHeader(txn2);
        handle.cumulativeAcknowledgeMessage(txn2, List.of(partOfM1)).get(10, TimeUnit.SECONDS);
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(PositionFactory.create(3, 1));
        handle.commitTxn(txn2, Map.of(), 0).get(10, TimeUnit.SECONDS);
        verify(subscription, times(1)).acknowledgeMessageAsync(anyList(), any(), any());
    }

    /** The coordinator can abort a transaction, after its timeout, while the record of an ack is being written. */
    @Test
    public void testAbortReleasesCumulativeAckWhoseRecordWasInProgress() throws Exception {
        InMemoryPendingAckLog log = new InMemoryPendingAckLog();
        replaceHandle(log);
        Position m0 = PositionFactory.create(3, 0);

        log.hold = true;
        CompletableFuture<Void> ack = handle.cumulativeAcknowledgeMessage(txn1, List.of(m0));
        log.awaitHeld(1);
        CompletableFuture<Void> abort = handle.abortTxn(txn1, null, 0);
        log.awaitHeld(2);
        log.release();
        ack.get(10, TimeUnit.SECONDS);
        abort.get(10, TimeUnit.SECONDS);

        handle.cumulativeAcknowledgeMessage(txn2, List.of(m0)).get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testAbortReleasesIndividualAckWhoseRecordWasInProgress() throws Exception {
        InMemoryPendingAckLog log = new InMemoryPendingAckLog();
        replaceHandle(log);
        when(subscription.getType()).thenReturn(SubType.Exclusive);
        Position m1 = PositionFactory.create(3, 1);
        handle.cumulativeAcknowledgeMessage(txn1, List.of(PositionFactory.create(3, 0))).get(10, TimeUnit.SECONDS);

        log.hold = true;
        CompletableFuture<Void> ack = handle.individualAcknowledgeMessage(txn1, List.of(MutablePair.of(m1, 1)));
        log.awaitHeld(1);
        CompletableFuture<Void> abort = handle.abortTxn(txn1, null, 0);
        log.awaitHeld(2);
        log.release();
        ack.get(10, TimeUnit.SECONDS);
        abort.get(10, TimeUnit.SECONDS);

        assertThat(handle.getIndividualAckPositions()).isEmpty();
        verify(subscription).redeliverUnacknowledgedMessages(any(), eq(List.of(m1)));
    }

    @Test
    public void testAckIsReservedWhileItsRecordIsWritten() throws Exception {
        InMemoryPendingAckLog log = new InMemoryPendingAckLog();
        replaceHandle(log);
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);

        log.hold = true;
        CompletableFuture<Void> individualAck =
                handle.individualAcknowledgeMessage(txn1, List.of(MutablePair.of(m1, 1)));
        CompletableFuture<Void> cumulativeAck = handle.cumulativeAcknowledgeMessage(txn1, List.of(m0));
        log.awaitHeld(2);

        // The dispatcher skips the messages in the pending ack state
        assertThat(handle.getIndividualAckPositions()).containsOnlyKeys(m1);
        assertConflict(handle.individualAcknowledgeMessage(txn2, List.of(MutablePair.of(m1, 1))));
        assertConflict(handle.cumulativeAcknowledgeMessage(txn2, List.of(m1)));
        assertThat(individualAck).isNotDone();
        assertThat(cumulativeAck).isNotDone();

        log.release();
        individualAck.get(10, TimeUnit.SECONDS);
        cumulativeAck.get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testAckOfPartOfMessageThatOtherTransactionAcknowledged() throws Exception {
        replaceHandle(new InMemoryPendingAckLog());
        handle.individualAcknowledgeMessage(txn1, List.of(MutablePair.of(PositionFactory.create(3, 1), 1)))
                .get(10, TimeUnit.SECONDS);

        assertConflict(handle.individualAcknowledgeMessage(txn2, List.of(
                MutablePair.of(AckSetStateUtil.createPositionWithAckSet(3, 1, new long[] {0b10}), 2))));
    }

    /** The Java client sends one position for each message of a list. The record is written after the reservation. */
    @Test
    public void testRecordHasTheAckSetsOfTheRequest() throws Exception {
        InMemoryPendingAckLog log = new InMemoryPendingAckLog();
        replaceHandle(log);
        MutablePair<Position, Integer> first = partOfBatch(0b10);
        MutablePair<Position, Integer> second = partOfBatch(0b01);

        handle.individualAcknowledgeMessage(txn1, List.of(first, second)).get(10, TimeUnit.SECONDS);

        assertThat(AckSetStateUtil.getAckSetArrayOrNull(first.left)).containsExactly(0b10);
        assertThat(AckSetStateUtil.getAckSetArrayOrNull(second.left)).containsExactly(0b01);

        replaceHandle(log);
        assertConflict(handle.individualAcknowledgeMessage(txn2,
                List.of(MutablePair.of(PositionFactory.create(3, 0), 2))));
        when(subscription.acknowledgeMessageAsync(anyList(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        handle.commitTxn(txn1, Map.of(), 0).get(10, TimeUnit.SECONDS);
        verify(subscription).acknowledgeMessageAsync(argThat(positions -> positions.size() == 1
                        && AckSetStateUtil.getAckSetArrayOrNull(positions.get(0)).length == 0),
                eq(AckType.Individual), any());
    }

    /** Older versions wrote records of rejected acks, also for a part of a message that is pending as a whole. */
    @Test
    public void testReplayDropsAckOfPartOfMessageThatOtherTransactionAcknowledged() throws Exception {
        Position m0 = PositionFactory.create(3, 0);
        handle.handleIndividualAckRecover(txn1, List.of(MutablePair.of(m0, 2)));
        handle.handleIndividualAckRecover(txn2, List.of(partOfBatch(0b10)));

        handle.handleAbort(txn2, AckType.Individual);

        assertThat(handle.getIndividualAckPositions()).containsOnlyKeys(m0);
        handle.handleAbort(txn1, AckType.Individual);
        assertThat(handle.getIndividualAckPositions()).isEmpty();
    }

    /** Older versions recorded this, although they failed to apply it. */
    @Test
    public void testReplayOfWholeMessageAndPartInOneRecord() throws Exception {
        Position batch = PositionFactory.create(3, 0);
        handle.handleIndividualAckRecover(txn1, List.of(MutablePair.of(batch, 2), partOfBatch(0b10)));

        assertThat(AckSetStateUtil.getAckSetArrayOrNull(handle.getPositionInPendingAck(batch))).isNull();
        handle.handleAbort(txn1, AckType.Individual);
        assertThat(handle.getIndividualAckPositions()).isEmpty();
    }

    @Test
    public void testAcksQueuedDuringFailedReplayAreRejected() throws Exception {
        CompletableFuture<PendingAckHandleImpl> replaying = new CompletableFuture<>();
        InMemoryPendingAckLog log = new InMemoryPendingAckLog() {
            @Override
            public void replayAsync(PendingAckHandleImpl handle, ExecutorService executor) {
                replaying.complete(handle);
            }
        };
        handle.closeAsync().get(10, TimeUnit.SECONDS);
        when(provider.newPendingAckStore(subscription)).thenReturn(CompletableFuture.completedFuture(log));
        handle = new PendingAckHandleImpl(subscription);
        PendingAckHandleImpl replayingHandle = replaying.get(10, TimeUnit.SECONDS);
        CompletableFuture<Void> cumulativeAck =
                handle.cumulativeAcknowledgeMessage(txn1, List.of(PositionFactory.create(3, 0)));
        CompletableFuture<Void> individualAck = handle.individualAcknowledgeMessage(txn1,
                List.of(MutablePair.of(PositionFactory.create(3, 1), 1)));
        CompletableFuture<Void> invalidAck = handle.individualAcknowledgeMessage(txn1, null);
        List<CompletableFuture<Boolean>> lockHeld =
                Stream.of(cumulativeAck, individualAck, invalidAck, handle.pendingAckHandleFuture())
                        .map(future -> future.handle((__, e) -> Thread.holdsLock(replayingHandle))).toList();
        pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);

        // Reported on this thread, as a store's own thread would
        new MLPendingAckReplyCallBack(replayingHandle).replayFailed(new IllegalStateException("injected"));

        for (CompletableFuture<Boolean> callback : lockHeld) {
            assertThat(callback.get(10, TimeUnit.SECONDS)).as("completed under the lock of the handle").isFalse();
        }
        for (CompletableFuture<Void> ack : List.of(cumulativeAck, individualAck)) {
            assertThatThrownBy(() -> ack.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(ServiceUnitNotReadyException.class);
        }
        assertThat(log.records).isEmpty();
    }

    /** The transaction that the rejected acks were in conflict with is aborted, so nothing of either is left. */
    @Test
    public void testRejectedAckIsNotRestored() throws Exception {
        InMemoryPendingAckLog log = new InMemoryPendingAckLog();
        replaceHandle(log);
        when(subscription.getType()).thenReturn(SubType.Exclusive);
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);
        handle.individualAcknowledgeMessage(txn1, List.of(MutablePair.of(m1, 1))).get(10, TimeUnit.SECONDS);
        handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS);

        assertConflict(handle.individualAcknowledgeMessage(txn2, List.of(MutablePair.of(m1, 1))));
        assertConflict(handle.cumulativeAcknowledgeMessage(txn2, List.of(m1)));
        assertThat(log.records).as("records of the accepted acks").hasSize(2);
        handle.abortTxn(txn1, null, 0).get(10, TimeUnit.SECONDS);
        replaceHandle(log);

        // The second transaction is still open
        TxnID txn3 = new TxnID(3, 0);
        handle.individualAcknowledgeMessage(txn3, List.of(MutablePair.of(m1, 1))).get(10, TimeUnit.SECONDS);
        handle.cumulativeAcknowledgeMessage(txn3, List.of(m0)).get(10, TimeUnit.SECONDS);
    }

    /**
     * The broker stops before the cursor has written the last commit. The replay skips the first ack, which the
     * mark-delete position has passed. A record of the rejected ack would take its place, and the last one be dropped.
     */
    @Test
    public void testReplayAppliesCommittedAckAfterRejectedOne() throws Exception {
        InMemoryPendingAckLog log = new InMemoryPendingAckLog();
        replaceHandle(log);
        Position m0 = PositionFactory.create(3, 0);
        Position m2 = PositionFactory.create(3, 2);
        TxnID txn3 = new TxnID(3, 0);
        handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS);
        CompletableFuture<Void> cursorWrite = new CompletableFuture<>();
        when(subscription.acknowledgeMessageAsync(eq(List.of(m0)), any(), any())).thenReturn(cursorWrite);
        CompletableFuture<Void> commit = handle.commitTxn(txn1, Map.of(), 0);
        verify(subscription, timeout(10_000)).acknowledgeMessageAsync(eq(List.of(m0)), any(), any());
        // The commit mark of the first ack is written already, so the replay doesn't drop a record that comes now
        assertConflict(handle.cumulativeAcknowledgeMessage(txn2, List.of(PositionFactory.create(3, 1))));
        cursorWrite.complete(null);
        commit.get(10, TimeUnit.SECONDS);
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(m0);
        handle.cumulativeAcknowledgeMessage(txn3, List.of(m2)).get(10, TimeUnit.SECONDS);
        handle.commitTxn(txn3, Map.of(), 0).get(10, TimeUnit.SECONDS);
        verify(subscription, times(1)).acknowledgeMessageAsync(eq(List.of(m2)), eq(AckType.Cumulative), any());

        replaceHandle(log);

        verify(subscription, times(2)).acknowledgeMessageAsync(eq(List.of(m2)), eq(AckType.Cumulative), any());
    }

    /** It isn't known whether the record exists, so the acks stay reserved until the end of the transaction. */
    @Test
    public void testAbortReleasesAcksWhoseRecordsFailed() throws Exception {
        InMemoryPendingAckLog log = new InMemoryPendingAckLog();
        replaceHandle(log);
        when(subscription.getType()).thenReturn(SubType.Exclusive);
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);

        log.hold = true;
        CompletableFuture<Void> individualAck =
                handle.individualAcknowledgeMessage(txn1, List.of(MutablePair.of(m1, 1)));
        CompletableFuture<Void> cumulativeAck = handle.cumulativeAcknowledgeMessage(txn1, List.of(m0));
        log.awaitHeld(2);
        log.fail(new ManagedLedgerException("injected"));
        for (CompletableFuture<Void> ack : List.of(individualAck, cumulativeAck)) {
            assertThatThrownBy(() -> ack.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(ManagedLedgerException.class);
        }
        assertConflict(handle.individualAcknowledgeMessage(txn2, List.of(MutablePair.of(m1, 1))));
        assertConflict(handle.cumulativeAcknowledgeMessage(txn2, List.of(m0)));

        handle.abortTxn(txn1, null, 0).get(10, TimeUnit.SECONDS);

        handle.individualAcknowledgeMessage(txn2, List.of(MutablePair.of(m1, 1))).get(10, TimeUnit.SECONDS);
        handle.cumulativeAcknowledgeMessage(txn2, List.of(m0)).get(10, TimeUnit.SECONDS);
    }

    /**
     * Older versions wrote records of rejected acks. The replay restores a rejected ack if the ack that it was in
     * conflict with was committed in the meantime.
     */
    @Test
    public void testReplayReleasesRejectedAckOfAbortedTransaction() throws Exception {
        InMemoryPendingAckLog log = new InMemoryPendingAckLog();
        replaceHandle(log);
        Position m0 = PositionFactory.create(3, 0);
        Position m1 = PositionFactory.create(3, 1);
        CompletableFuture<Void> cursorWrite = new CompletableFuture<>();
        when(subscription.acknowledgeMessageAsync(anyList(), any(), any())).thenReturn(cursorWrite);

        handle.cumulativeAcknowledgeMessage(txn1, List.of(m0)).get(10, TimeUnit.SECONDS);
        CompletableFuture<Void> commit = handle.commitTxn(txn1, Map.of(), 0);
        verify(subscription, timeout(10_000)).acknowledgeMessageAsync(eq(List.of(m0)), any(), any());
        assertConflict(handle.cumulativeAcknowledgeMessage(txn2, List.of(m1)));
        log.appendCumulativeAck(txn2, m1).get(10, TimeUnit.SECONDS);
        cursorWrite.complete(null);
        commit.get(10, TimeUnit.SECONDS);
        handle.abortTxn(txn2, null, 0).get(10, TimeUnit.SECONDS);
        assertThat(log.records).hasSize(4);

        replaceHandle(log);

        handle.cumulativeAcknowledgeMessage(new TxnID(3, 0), List.of(m1)).get(10, TimeUnit.SECONDS);
    }

    /** Other clients than the Java client may commit a transaction although an ack was rejected. */
    @Test
    public void testReplayDropsRejectedAckOfCommittedTransaction() throws Exception {
        Position m0 = PositionFactory.create(3, 0);
        handle.handleCumulativeAckRecover(txn2, m0);

        handle.handleCommit(txn2, AckType.Individual, Map.of());

        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
        handle.cumulativeAcknowledgeMessage(new TxnID(3, 0), List.of(m0)).get(10, TimeUnit.SECONDS);
    }

    // ---- helpers ----------------------------------------------------------

    /** An ack in a batch of two messages. The bits of the acknowledged messages are 0. */
    private static MutablePair<Position, Integer> partOfBatch(long ackSet) {
        return MutablePair.of(AckSetStateUtil.createPositionWithAckSet(3, 0, new long[] {ackSet}), 2);
    }

    private static void assertConflict(CompletableFuture<Void> ack) {
        assertThatThrownBy(() -> ack.get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TransactionConflictException.class);
    }

    private void replaceHandle(PendingAckStore ackStore) throws Exception {
        handle.closeAsync().get(10, TimeUnit.SECONDS);
        when(provider.newPendingAckStore(subscription)).thenReturn(CompletableFuture.completedFuture(ackStore));
        handle = new PendingAckHandleImpl(subscription);
        handle.pendingAckHandleFuture().get(10, TimeUnit.SECONDS);
    }

    private void createOpenHeader(TxnID txnId) throws Exception {
        txnStore.createHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.OPEN, Duration.ofMillis(60_000),
                        Instant.ofEpochMilli(1000), null, null)).get(10, TimeUnit.SECONDS);
    }

    private void endHeader(TxnID txnId, TxnState state) throws Exception {
        var versioned = txnStore.getHeader(TxnIds.toKey(txnId)).get(10, TimeUnit.SECONDS).orElseThrow();
        TxnHeader open = versioned.value();
        txnStore.updateHeader(TxnIds.toKey(txnId),
                new TxnHeader(state, open.getTimeout(), open.getCreatedAt(), Instant.now(), null),
                versioned.version()).get(10, TimeUnit.SECONDS);
    }
}