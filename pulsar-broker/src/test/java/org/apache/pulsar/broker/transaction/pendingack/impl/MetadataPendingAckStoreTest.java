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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.metadata.TxnHeader;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnOp;
import org.apache.pulsar.broker.transaction.metadata.TxnOpKind;
import org.apache.pulsar.broker.transaction.metadata.TxnState;
import org.apache.pulsar.broker.transaction.metadata.Versioned;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckHandle;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.broker.transaction.pendingack.TxnAckGeneration;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.Stat;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.invocation.InvocationOnMock;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link MetadataPendingAckStore} against the in-memory {@code MetadataStore}.
 * The {@link PersistentSubscription} and {@link PendingAckHandleImpl} collaborators are mocked so
 * the test focuses on the store's state machine, append behaviour, and event-driven reconcile.
 */
public class MetadataPendingAckStoreTest {

    private static final String SEGMENT = "segment://public/default/topic/0000-ffff-0";
    private static final String SUB = "my-sub";
    /** The result of an append that writes no record. */
    private static final Stat APPENDED = new Stat("/txn/op/1_1-00000000000000000001", 0, 0, 0, false, false);

    private MetadataStore store;
    private TxnMetadataStore txnStore;
    private PersistentSubscription subscription;
    private ManagedCursor cursor;
    private Map<String, String> cursorProperties;
    private PendingAckHandleImpl handle;
    private Timer timer;
    private ExecutorService handleExecutor;

    /** Returns the URL of a metadata store without any data. */
    protected String startMetadataStore() {
        return "memory:local";
    }

    @BeforeMethod
    public void setUp() throws Exception {
        store = MetadataStoreFactory.create(startMetadataStore(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        txnStore = new TxnMetadataStore(store);
        subscription = mock(PersistentSubscription.class);
        when(subscription.getTopicName()).thenReturn(SEGMENT);
        when(subscription.getName()).thenReturn(SUB);
        cursor = mock(ManagedCursor.class);
        cursorProperties = new ConcurrentHashMap<>();
        when(subscription.getTxnAckGeneration()).thenReturn(new TxnAckGeneration(cursor));
        when(subscription.getCursor()).thenReturn(cursor);
        when(cursor.getCursorProperties()).thenReturn(cursorProperties);
        when(cursor.putCursorProperty(any(), any())).thenAnswer(this::storeCursorProperty);
        timer = mock(Timer.class);
        handleExecutor = Executors.newSingleThreadExecutor();
        ManagedLedger managedLedger = mock(ManagedLedger.class);
        when(cursor.getManagedLedger()).thenReturn(managedLedger);
        when(managedLedger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(3, 99));
        when(subscription.acknowledgeMessageAsync(any(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        handle = mock(PendingAckHandleImpl.class);
        when(subscription.getPendingAckHandle()).thenReturn(handle);
        when(handle.changeToReadyState()).thenReturn(true);
        when(handle.commitTxn(any(), any(), org.mockito.ArgumentMatchers.anyLong()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(handle.abortTxn(any(), any(), org.mockito.ArgumentMatchers.anyLong()))
                .thenReturn(CompletableFuture.completedFuture(null));
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (handleExecutor != null) {
            handleExecutor.shutdownNow();
            handleExecutor = null;
        }
        if (store != null) {
            store.close();
            store = null;
        }
    }

    @Test
    public void appendIndividualAck_writesTxnOpsAndTracksOpenTxn() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        List<MutablePair<Position, Integer>> positions = new ArrayList<>();
        positions.add(MutablePair.of(PositionFactory.create(1, 1), 1));
        positions.add(MutablePair.of(PositionFactory.create(1, 2), 1));
        ackStore.appendIndividualAck(txnId, positions).get();

        // Two ack op records on disk for this (segment, sub, txn).
        List<TxnOp> hits = new ArrayList<>();
        txnStore.listAcksBySegmentSubscription(SEGMENT, SUB,
                collectOps(hits)).get();
        assertThat(hits).hasSize(2);
        assertThat(hits).allMatch(o -> o.getKind() == TxnOpKind.ACK
                && SEGMENT.equals(o.getSegment())
                && SUB.equals(o.getSubscription())
                && !Boolean.TRUE.equals(o.getCumulative()));
    }

    @Test
    public void appendCumulativeAck_writesSingleRecordWithCumulativeTrue() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(5, 9)).get();

        List<TxnOp> hits = new ArrayList<>();
        txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(hits)).get();
        assertThat(hits).hasSize(1);
        assertThat(hits.get(0).getCumulative()).isTrue();
    }

    @Test
    public void appendedAcks_recordTheMessagesOfTheBatchAndTheGeneration() throws Exception {
        MetadataPendingAckStore ackStore = replayedStore();
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        long[] partOfBatch = {0b1011L};
        long[] partOfLargeBatch = {-1L, 0b0111L};
        ackStore.appendIndividualAck(txnId, List.of(
                MutablePair.of(PositionFactory.create(1, 1), 0),
                MutablePair.of(AckSetStateUtil.createPositionWithAckSet(1, 2, partOfBatch), 4),
                MutablePair.of(AckSetStateUtil.createPositionWithAckSet(1, 3, new long[0]), 4),
                MutablePair.of(AckSetStateUtil.createPositionWithAckSet(1, 4, partOfLargeBatch), 100))).get();

        String generation = cursorProperties.get(TxnAckGeneration.PROPERTY);
        assertThat(generation).matches("[0-9a-f]{16}");
        assertThat(storedAcks()).containsExactlyInAnyOrder(
                new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 1, 1, null, null, generation),
                new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 1, 2, null, partOfBatch, generation),
                new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 1, 3, null, null, generation),
                new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 1, 4, null, partOfLargeBatch, generation));
        verify(cursor, times(1)).putCursorProperty(any(), any());
    }

    @Test
    public void appendedCumulativeAck_needsNoGeneration() throws Exception {
        createOpenHeader(new TxnID(1, 1));
        MetadataPendingAckStore ackStore = replayedStore();

        ackStore.appendCumulativeAck(new TxnID(1, 1),
                AckSetStateUtil.createPositionWithAckSet(1, 1, new long[] {0b1011L})).get(5, TimeUnit.SECONDS);

        // It isn't restored after a reload, so the record stays as it was
        assertThat(storedAcks()).containsExactly(new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 1, 1, true));
        verify(cursor, never()).putCursorProperty(any(), any());
    }

    @Test
    public void appendedAcks_useTheGenerationThatTheCursorHas() throws Exception {
        createOpenHeader(new TxnID(1, 1));
        cursorProperties.put(TxnAckGeneration.PROPERTY, "stored-before");
        MetadataPendingAckStore ackStore = replayedStore();

        ackStore.appendIndividualAck(new TxnID(1, 1), ackOf(1, 1)).get();

        assertThat(storedAcks()).extracting(TxnOp::getGeneration).containsExactly("stored-before");
        verify(cursor, never()).putCursorProperty(any(), any());
    }

    @Test
    public void appendedAcks_waitForTheGeneration() throws Exception {
        createOpenHeader(new TxnID(1, 1));
        CompletableFuture<Void> storing = new CompletableFuture<>();
        doReturn(storing).when(cursor).putCursorProperty(any(), any());
        MetadataPendingAckStore ackStore = replayedStore();

        CompletableFuture<Void> first = ackStore.appendIndividualAck(new TxnID(1, 1), ackOf(1, 1));
        CompletableFuture<Void> second = ackStore.appendIndividualAck(new TxnID(1, 1), ackOf(1, 2));
        CompletableFuture<Void> closed = ackStore.closeAsync();

        // An ack whose generation isn't stored yet couldn't be told from one of another cursor after a reload
        assertThat(storedAcks()).isEmpty();
        assertThat(closed).as("close while the generation is being stored").isNotDone();

        storing.complete(null);
        closed.get(5, TimeUnit.SECONDS);
        first.get(5, TimeUnit.SECONDS);
        second.get(5, TimeUnit.SECONDS);
        assertThat(storedAcks()).hasSize(2).extracting(TxnOp::getGeneration).doesNotContainNull()
                .containsOnly(storedAcks().get(0).getGeneration());
        verify(cursor, times(1)).putCursorProperty(any(), any());
    }

    @DataProvider
    public Object[][] firstGenerationStored() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "firstGenerationStored")
    public void appendedAcks_duringResetDoNotNameItsGeneration(boolean stored) throws Exception {
        createOpenHeader(new TxnID(1, 1));
        CompletableFuture<Void> storing = new CompletableFuture<>();
        doAnswer(invocation -> storing.thenCompose(__ -> storeCursorProperty(invocation)))
                .doAnswer(this::storeCursorProperty).when(cursor).putCursorProperty(any(), any());
        MetadataPendingAckStore ackStore = replayedStore();
        TxnAckGeneration generation = subscription.getTxnAckGeneration();

        CompletableFuture<Void> first = ackStore.appendIndividualAck(new TxnID(1, 1), ackOf(1, 1));
        TxnAckGeneration.Reset reset = generation.newReset();
        CompletableFuture<Void> started = reset.start(Duration.ofSeconds(30), handleExecutor);
        assertThat(started).as("reset while the first generation is being stored").isNotDone();
        if (stored) {
            storing.complete(null);
            first.get(5, TimeUnit.SECONDS);
        } else {
            storing.completeExceptionally(new ManagedLedgerException("not stored"));
            assertThatThrownBy(() -> first.get(5, TimeUnit.SECONDS)).hasRootCauseMessage("not stored");
        }
        started.get(5, TimeUnit.SECONDS);
        ackStore.appendIndividualAck(new TxnID(1, 1), ackOf(1, 2)).get(5, TimeUnit.SECONDS);

        String ofReset = cursorProperties.get(TxnAckGeneration.PROPERTY);
        assertThat(ofReset).isNotNull();
        assertThat(storedAcks()).hasSize(stored ? 2 : 1).extracting(TxnOp::getGeneration).doesNotContain(ofReset);

        reset.end();
        ackStore.appendIndividualAck(new TxnID(1, 1), ackOf(1, 3)).get(5, TimeUnit.SECONDS);
        assertThat(storedAcks()).filteredOn(ack -> ack.getEntryId() == 3).extracting(TxnOp::getGeneration)
                .containsExactly(ofReset);
    }

    @Test
    public void appendedAck_failsWithoutTheGenerationAndTheNextOneTriesAgain() throws Exception {
        createOpenHeader(new TxnID(1, 1));
        doReturn(CompletableFuture.failedFuture(new ManagedLedgerException("not stored")))
                .doAnswer(this::storeCursorProperty).when(cursor).putCursorProperty(any(), any());
        MetadataPendingAckStore ackStore = replayedStore();

        assertThatThrownBy(() ->
                ackStore.appendIndividualAck(new TxnID(1, 1), ackOf(1, 1)).get(5, TimeUnit.SECONDS))
                .hasRootCauseMessage("not stored");
        assertThat(storedAcks()).isEmpty();

        ackStore.appendIndividualAck(new TxnID(1, 1), ackOf(1, 2)).get(5, TimeUnit.SECONDS);
        assertThat(storedAcks()).extracting(TxnOp::getGeneration)
                .containsExactly(cursorProperties.get(TxnAckGeneration.PROPERTY));
    }

    @DataProvider
    public Object[][] headerExists() {
        return new Object[][] {{true}, {false}};
    }

    /**
     * At the end of the load, the store looks up the open txns once more. An ack can come before that. The other tests
     * need a header for their txns because of this.
     */
    @Test(dataProvider = "headerExists")
    public void lookupAtTheEndOfTheLoad_abortsOnlyTxnsWithoutHeader(boolean headerExists) throws Exception {
        TxnID txnId = new TxnID(1, 1);
        if (headerExists) {
            createOpenHeader(txnId);
        }
        TxnMetadataStore slowStore = spy(txnStore);
        CompletableFuture<Optional<Versioned<TxnHeader>>> lookup = new CompletableFuture<>();
        doReturn(lookup).when(slowStore).getHeader(TxnIds.toKey(txnId));
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, slowStore, timer);
        CompletableFuture<Void> ack = new CompletableFuture<>();
        // The load gives its last step to the handle's executor right before the lookup
        ExecutorService executor = mock(ExecutorService.class);
        doAnswer(__ -> {
            FutureUtil.completeAfter(ack, ackStore.appendIndividualAck(txnId, ackOf(1, 1)));
            return null;
        }).when(executor).execute(any());

        ackStore.replayAsync(handle, executor);
        ack.get(5, TimeUnit.SECONDS);
        Awaitility.await().until(() -> lookup.getNumberOfDependents() > 0);
        assertThat(storedAcks()).hasSize(1);
        lookup.complete(txnStore.getHeader(TxnIds.toKey(txnId)).get(5, TimeUnit.SECONDS));

        if (headerExists) {
            verify(handle, never()).abortTxn(any(), any(), anyLong());
            assertThat(storedAcks()).hasSize(1);
        } else {
            verify(handle, timeout(5_000)).abortTxn(eq(txnId), any(), anyLong());
            Awaitility.await().untilAsserted(() -> assertThat(storedAcks()).isEmpty());
        }
    }

    @Test
    public void closeAsync_waitsForTheAcksBeingAppended() throws Exception {
        TxnMetadataStore slowStore = spy(txnStore);
        CompletableFuture<Stat> appending = new CompletableFuture<>();
        doReturn(appending).when(slowStore).appendOp(any(), any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, slowStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        CompletableFuture<Void> ack = ackStore.appendIndividualAck(new TxnID(1, 1), Collections.singletonList(
                MutablePair.of(PositionFactory.create(3, 5), 1)));
        CompletableFuture<Void> closed = ackStore.closeAsync();

        // The ack records of a deleted subscription are deleted once it is closed: none must land after that.
        assertThat(closed).as("close while an ack is being appended").isNotDone();
        assertThatThrownBy(() -> ackStore.appendIndividualAck(new TxnID(1, 2), Collections.singletonList(
                MutablePair.of(PositionFactory.create(3, 6), 1))).get())
                .as("ack after the close")
                .hasCauseInstanceOf(IllegalStateException.class);

        appending.complete(APPENDED);
        closed.get(5, TimeUnit.SECONDS);
        ack.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void closeAsync_completesWhenAnAckBeingAppendedFails() throws Exception {
        TxnMetadataStore slowStore = spy(txnStore);
        CompletableFuture<Stat> appending = new CompletableFuture<>();
        doReturn(appending).when(slowStore).appendOp(any(), any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, slowStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        CompletableFuture<Void> ack = ackStore.appendIndividualAck(new TxnID(1, 1), Collections.singletonList(
                MutablePair.of(PositionFactory.create(3, 5), 1)));
        CompletableFuture<Void> closed = ackStore.closeAsync();
        appending.completeExceptionally(new MetadataStoreException("append failed"));

        closed.get(5, TimeUnit.SECONDS);
        assertThatThrownBy(() -> ack.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(MetadataStoreException.class);
    }

    @Test
    public void replayAsync_failsTheHandleWhenTheExecutorIsShutDown() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        executor.shutdownNow();
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore, timer);
        ackStore.replayAsync(handle, executor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        // The handle future must not stay pending: the hand-off to the shut down executor is rejected.
        Awaitility.await().atMost(Duration.ofSeconds(5)).ignoreExceptions().untilAsserted(() ->
                verify(handle).exceptionHandleFuture(any(RejectedExecutionException.class)));
        verify(handle, never()).completeHandleFuture();
    }

    @Test
    public void replayAsync_completesTheHandleWhenShutdownNowDiscardsTheQueuedHandOff() throws Exception {
        when(handle.changeToReadyState()).thenReturn(true);
        ExecutorProvider provider = new ExecutorProvider(1, "pending-ack-test");
        ExecutorService executor = provider.getExecutor();
        CountDownLatch blockerStarted = new CountDownLatch(1);
        executor.execute(() -> {
            blockerStarted.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(blockerStarted.await(5, TimeUnit.SECONDS)).isTrue();

        // The executor is busy, so the hand-off of the replay completion stays queued.
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore, timer);
        ackStore.replayAsync(handle, executor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        verify(handle, never()).completeHandleFuture();

        // shutdownNow() must not discard the queued hand-off, otherwise the handle future stays pending.
        provider.shutdownNow();
        Awaitility.await().atMost(Duration.ofSeconds(5)).ignoreExceptions().untilAsserted(() ->
                verify(handle).completeHandleFuture());
    }

    @Test
    public void appendCommitMarkAndAbortMark_areNoOps() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        // The TC drives commits/aborts via subscription events; SPI-level marks are intentional
        // no-ops on the metadata-driven store.
        ackStore.appendCommitMark(new TxnID(1, 1), null).get();
        ackStore.appendAbortMark(new TxnID(1, 1), null).get();
    }

    @Test
    public void commitEvent_callsHandleCommitTxn_andDeletesOpRecords() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendIndividualAck(txnId, Collections.singletonList(
                MutablePair.of(PositionFactory.create(3, 5), 1))).get();

        // TC flips header to COMMITTED + publishes the subscription event.
        commitHeader(txnId);
        txnStore.publishSubscriptionEvent(SEGMENT, SUB,
                new org.apache.pulsar.broker.transaction.metadata.TxnEvent(
                        TxnIds.toKey(txnId), TxnState.COMMITTED)).get();

        Awaitility.await().untilAsserted(() ->
                verify(handle).commitTxn(eq(txnId), eq(Map.of()), eq(0L)));

        // The record stays until the cursor has written the ack.
        Awaitility.await().untilAsserted(() -> verifyScheduledKeptRecordsChecks(1));
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(3, 4));
        ackStore.checkKeptRecords();
        assertThat(storedAcks()).hasSize(1);
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(3, 5));
        ackStore.checkKeptRecords();
        Awaitility.await().untilAsserted(() -> assertThat(storedAcks()).isEmpty());
        verifyScheduledKeptRecordsChecks(2);
    }

    @Test
    public void abortEvent_callsHandleAbortTxn_andDeletesOpRecords() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendIndividualAck(txnId, Collections.singletonList(
                MutablePair.of(PositionFactory.create(3, 5), 1))).get();

        abortHeader(txnId);
        txnStore.publishSubscriptionEvent(SEGMENT, SUB,
                new org.apache.pulsar.broker.transaction.metadata.TxnEvent(
                        TxnIds.toKey(txnId), TxnState.ABORTED)).get();

        Awaitility.await().untilAsserted(() ->
                verify(handle).abortTxn(eq(txnId), eq(null), eq(0L)));

        Awaitility.await().untilAsserted(() -> {
            List<TxnOp> remaining = new ArrayList<>();
            txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(remaining)).get();
            assertThat(remaining).isEmpty();
        });
    }

    @Test
    public void applyIfTerminal_failsAndKeepsTheTxnTrackedWhenTheHandleRejectsTheApply() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 5)).get();
        commitHeader(txnId);

        // The handle's executor is shut down: commitTxn throws instead of returning a future.
        doThrow(new RejectedExecutionException("executor shut down"))
                .when(handle).commitTxn(any(), any(), anyLong());
        assertThatThrownBy(() -> ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(RejectedExecutionException.class);

        // The failed apply is not left in progress: the next attempt applies the txn instead of waiting forever.
        doReturn(CompletableFuture.completedFuture(null)).when(handle).commitTxn(any(), any(), anyLong());
        ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);
        verify(handle, times(2)).commitTxn(eq(txnId), eq(Map.of()), eq(0L));
    }

    @Test
    public void applyIfTerminal_waitsForTheApplyInProgress() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 5)).get();
        commitHeader(txnId);

        // The handle is still applying the commit, for example when the reconcile started it.
        CompletableFuture<Void> handleApply = new CompletableFuture<>();
        doReturn(handleApply).when(handle).commitTxn(any(), any(), anyLong());

        CompletableFuture<Void> first = ackStore.applyIfTerminal(txnId);
        Awaitility.await().untilAsserted(() ->
                verify(handle).commitTxn(eq(txnId), eq(Map.of()), eq(0L)));
        CompletableFuture<Void> second = ackStore.applyIfTerminal(txnId);

        // The second caller waits for the apply in progress instead of re-applying or returning at once.
        assertThat(second).isNotDone();
        assertThat(first).isNotDone();
        verify(handle, times(1)).commitTxn(any(), any(), anyLong());

        handleApply.complete(null);
        first.get(5, TimeUnit.SECONDS);
        second.get(5, TimeUnit.SECONDS);
        verify(handle, times(1)).commitTxn(any(), any(), anyLong());
    }

    @Test
    public void recovery_rebuildsOpenTxnStateFromAckRecords() throws Exception {
        // Pre-populate: an OPEN txn with two acks on this (seg, sub), and a terminal txn with a
        // lingering ack that the store should drive to cleanup during recovery.
        TxnID openTxn = new TxnID(1, 1);
        TxnID committedTxn = new TxnID(1, 2);

        createOpenHeader(openTxn);
        txnStore.appendOp(TxnIds.toKey(openTxn),
                new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 7L, 1L, false)).get();
        txnStore.appendOp(TxnIds.toKey(openTxn),
                new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 7L, 2L, false)).get();

        txnStore.createHeader(TxnIds.toKey(committedTxn),
                new TxnHeader(TxnState.COMMITTED, Duration.ofMillis(5000),
                        Instant.ofEpochMilli(1000), Instant.ofEpochMilli(2000), null)).get();
        txnStore.appendOp(TxnIds.toKey(committedTxn),
                new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 7L, 3L, false)).get();

        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);

        // Terminal txn was discovered during recovery → commitTxn fired and its op record cleaned up.
        Awaitility.await().untilAsserted(() ->
                verify(handle).commitTxn(eq(committedTxn), eq(Map.of()), eq(0L)));
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(7, 3));
        Awaitility.await().untilAsserted(() -> verifyScheduledKeptRecordsChecks(1));
        ackStore.checkKeptRecords();
        Awaitility.await().untilAsserted(() -> {
            List<TxnOp> remaining = new ArrayList<>();
            txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(remaining)).get();
            // Only the open txn's two ack records remain.
            assertThat(remaining).hasSize(2);
            assertThat(remaining).allMatch(o ->
                    SEGMENT.equals(o.getSegment()) && SUB.equals(o.getSubscription()));
        });
    }

    /** The TC finds no record of the ack, so it sends no event for this subscription. */
    @Test
    public void checkOpenTxns_appliesTheOutcomeOfATxnWhoseAppendFailed() throws Exception {
        TxnMetadataStore failingStore = spy(txnStore);
        doReturn(CompletableFuture.failedFuture(new MetadataStoreException("append failed")))
                .when(failingStore).appendOp(any(), any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, failingStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        assertThatThrownBy(() -> ackStore.appendIndividualAck(txnId, Collections.singletonList(
                MutablePair.of(PositionFactory.create(3, 5), 1))).get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(MetadataStoreException.class);
        abortHeader(txnId);

        // Only the headers of the txns that were open at the check before are read.
        runScheduledCheck();
        verify(failingStore, never()).getHeader(any());
        runScheduledCheck();

        Awaitility.await().untilAsserted(() -> verify(handle).abortTxn(eq(txnId), any(), eq(0L)));
    }

    /** The consumer must have handled the end of the ack before the abort releases the message. */
    @Test
    public void abortOfATxnWhoseAppendsAreInProgress_isAppliedAfterTheLastOne() throws Exception {
        TxnMetadataStore slowStore = spy(txnStore);
        List<CompletableFuture<Void>> releaseAppends = List.of(new CompletableFuture<>(), new CompletableFuture<>());
        AtomicInteger appends = new AtomicInteger();
        doAnswer(invocation -> {
            String txnIdKey = invocation.getArgument(0);
            TxnOp op = invocation.getArgument(1);
            return releaseAppends.get(appends.getAndIncrement()).thenCompose(__ -> txnStore.appendOp(txnIdKey, op));
        }).when(slowStore).appendOp(any(), any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, slowStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Void> ack1 = ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 5));
        CompletableFuture<Void> ack2 = ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 6));
        abortHeader(txnId);
        AtomicBoolean ackDoneAtAbort = new AtomicBoolean();
        doAnswer(invocation -> {
            ackDoneAtAbort.set(ack1.isDone() && ack2.isDone());
            return CompletableFuture.completedFuture(null);
        }).when(handle).abortTxn(any(), any(), anyLong());

        CompletableFuture<Void> applied = ackStore.applyIfTerminal(txnId);
        // The read of the header before this one has postponed the outcome
        txnStore.getHeader(TxnIds.toKey(txnId)).get(5, TimeUnit.SECONDS);
        releaseAppends.get(0).complete(null);
        ack1.get(5, TimeUnit.SECONDS);
        verify(handle, never()).abortTxn(any(), any(), anyLong());
        assertThat(applied).isNotDone();
        releaseAppends.get(1).complete(null);
        ack2.get(5, TimeUnit.SECONDS);
        applied.get(5, TimeUnit.SECONDS);

        Awaitility.await().untilAsserted(() -> {
            verify(handle).abortTxn(eq(txnId), any(), eq(0L));
            List<TxnOp> remaining = new ArrayList<>();
            txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(remaining)).get();
            assertThat(remaining).isEmpty();
        });
        assertThat(ackDoneAtAbort).isTrue();
    }

    /** The append is done, but the thread that completes the ack is held back while the outcome arrives. */
    @Test
    public void abortOfATxnWhoseAckIsBeingCompleted_isAppliedAfterIt() throws Exception {
        TxnMetadataStore slowStore = spy(txnStore);
        CompletableFuture<Stat> append = new CompletableFuture<>();
        doReturn(append).when(slowStore).appendOp(any(), any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, slowStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CountDownLatch completing = new CountDownLatch(1);
        CompletableFuture<Void> resume = new CompletableFuture<>();
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 5)).thenRun(() -> {
            completing.countDown();
            resume.join();
        });

        CompletableFuture<Void> appendDone = CompletableFuture.runAsync(() -> append.complete(APPENDED));
        CompletableFuture<Void> applied;
        try {
            assertThat(completing.await(5, TimeUnit.SECONDS)).isTrue();
            abortHeader(txnId);
            applied = ackStore.applyIfTerminal(txnId);
            // The read of the header before this one has postponed the outcome
            txnStore.getHeader(TxnIds.toKey(txnId)).get(5, TimeUnit.SECONDS);
            verify(handle, never()).abortTxn(any(), any(), anyLong());
            assertThat(applied).isNotDone();
        } finally {
            resume.complete(null);
        }

        appendDone.get(5, TimeUnit.SECONDS);
        applied.get(5, TimeUnit.SECONDS);
        verify(handle).abortTxn(eq(txnId), any(), eq(0L));
    }

    @Test
    public void checkOpenTxns_keepsTheTxnTrackedWhileItsOutcomeIsBeingApplied() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 5)).get(5, TimeUnit.SECONDS);
        commitHeader(txnId);
        CompletableFuture<Void> handleApply = new CompletableFuture<>();
        doReturn(handleApply).when(handle).commitTxn(any(), any(), anyLong());
        CompletableFuture<Void> applied = ackStore.applyIfTerminal(txnId);
        Awaitility.await().untilAsserted(() -> verify(handle, times(1)).commitTxn(any(), any(), anyLong()));

        // Another ack of the txn arrives meanwhile
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 6)).get(5, TimeUnit.SECONDS);
        assertThat(ackStore.applyIfTerminal(txnId)).isNotDone();
        verify(handle, times(1)).commitTxn(any(), any(), anyLong());

        handleApply.complete(null);
        applied.get(5, TimeUnit.SECONDS);
        ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);
        verify(handle, times(2)).commitTxn(any(), any(), anyLong());
    }

    @Test
    public void checkOpenTxns_isScheduledOnceWhileTxnsAreOpen() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        verifyScheduledChecks(0);

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 5)).get(5, TimeUnit.SECONDS);
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 6)).get(5, TimeUnit.SECONDS);
        verifyScheduledChecks(1);
        ackStore.checkOpenTxns();
        verifyScheduledChecks(2);

        commitHeader(txnId);
        ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);
        ackStore.checkOpenTxns();
        verifyScheduledChecks(2);

        TxnID nextTxnId = new TxnID(1, 2);
        createOpenHeader(nextTxnId);
        ackStore.appendCumulativeAck(nextTxnId, PositionFactory.create(3, 7)).get(5, TimeUnit.SECONDS);
        verifyScheduledChecks(3);
        ackStore.closeAsync().get(5, TimeUnit.SECONDS);
        ackStore.checkOpenTxns();
        verifyScheduledChecks(3);
    }

    @Test
    public void checkOpenTxns_appliesNothingWhenTheStoreIsClosedMeanwhile() throws Exception {
        TxnMetadataStore slowStore = spy(txnStore);
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, slowStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 5)).get(5, TimeUnit.SECONDS);
        commitHeader(txnId);
        CompletableFuture<Object> headerRead = new CompletableFuture<>();
        doReturn(headerRead).when(slowStore).getHeader(any());
        ackStore.checkOpenTxns();
        ackStore.checkOpenTxns();
        verify(slowStore).getHeader(any());

        ackStore.closeAsync().get(5, TimeUnit.SECONDS);
        headerRead.complete(txnStore.getHeader(TxnIds.toKey(txnId)).get(5, TimeUnit.SECONDS));

        verify(handle, never()).commitTxn(any(), any(), anyLong());
        List<TxnOp> remaining = new ArrayList<>();
        txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(remaining)).get(5, TimeUnit.SECONDS);
        assertThat(remaining).as("records for the next owner of the topic").hasSize(1);
    }

    /** The client got an error for the ack, and may commit the transaction all the same. */
    @Test
    public void commitOfATxnWithoutConfirmedAcks_releasesTheAcks() throws Exception {
        TxnMetadataStore failingStore = spy(txnStore);
        doAnswer(invocation -> {
            // The record is written in spite of the error
            return txnStore.appendOp(invocation.getArgument(0), invocation.<TxnOp>getArgument(1))
                    .thenCompose(__ -> CompletableFuture.failedFuture(new MetadataStoreException("append failed")));
        }).when(failingStore).appendOp(any(), any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, failingStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        assertThatThrownBy(() -> ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 5))
                .get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(MetadataStoreException.class);
        commitHeader(txnId);
        List<TxnOp> recordsAtRelease = new ArrayList<>();
        doAnswer(invocation -> txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(recordsAtRelease)))
                .when(handle).abortTxn(any(), any(), anyLong());

        ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);

        verify(handle).abortTxn(eq(txnId), any(), eq(0L));
        verify(handle, never()).commitTxn(any(), any(), anyLong());
        assertThat(recordsAtRelease).as("a reload would take a record for a committed ack").isEmpty();
    }

    /** The handle doesn't know which ack failed, so the commit applies all of them. */
    @Test
    public void commitOfATxnWithAConfirmedAndAFailedAck_appliesBoth() throws Exception {
        TxnMetadataStore failingStore = spy(txnStore);
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, failingStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 5)).get(5, TimeUnit.SECONDS);
        doReturn(CompletableFuture.failedFuture(new MetadataStoreException("append failed")))
                .when(failingStore).appendOp(any(), any());
        assertThatThrownBy(() -> ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 6))
                .get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(MetadataStoreException.class);
        commitHeader(txnId);

        ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);

        verify(handle).commitTxn(eq(txnId), any(), eq(0L));
        verify(handle, never()).abortTxn(any(), any(), anyLong());
    }

    @DataProvider
    public static Object[][] appendSucceeds() {
        return new Object[][] {{true}, {false}};
    }

    /** Whether the commit applies the ack or releases it depends on the append. */
    @Test(dataProvider = "appendSucceeds")
    public void commitOfATxnWhoseAppendIsInProgress_isAppliedAfterIt(boolean appendSucceeds) throws Exception {
        TxnMetadataStore slowStore = spy(txnStore);
        CompletableFuture<Stat> appending = new CompletableFuture<>();
        doReturn(appending).when(slowStore).appendOp(any(), any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, slowStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Void> ack = ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 5));
        commitHeader(txnId);

        CompletableFuture<Void> applied = ackStore.applyIfTerminal(txnId);
        // The read of the header before this one has postponed the outcome
        txnStore.getHeader(TxnIds.toKey(txnId)).get(5, TimeUnit.SECONDS);
        verify(handle, never()).commitTxn(any(), any(), anyLong());
        verify(handle, never()).abortTxn(any(), any(), anyLong());
        assertThat(applied).isNotDone();

        if (appendSucceeds) {
            appending.complete(APPENDED);
            ack.get(5, TimeUnit.SECONDS);
            Awaitility.await().untilAsserted(() -> verify(handle).commitTxn(eq(txnId), any(), eq(0L)));
            verify(handle, never()).abortTxn(any(), any(), anyLong());
        } else {
            appending.completeExceptionally(new MetadataStoreException("append failed"));
            Awaitility.await().untilAsserted(() -> verify(handle).abortTxn(eq(txnId), any(), eq(0L)));
            verify(handle, never()).commitTxn(any(), any(), anyLong());
            assertThat(ack).isCompletedExceptionally();
        }
        applied.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void keptRecords_areDeletedAfterTheKeepDuration() throws Exception {
        // As with a message that is never acknowledged: the mark-delete position doesn't pass the acks
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(3, 0));
        for (Duration keepDuration : List.of(Duration.ofMinutes(1), Duration.ZERO)) {
            MetadataPendingAckStore ackStore =
                    new MetadataPendingAckStore(subscription, txnStore, timer, keepDuration);
            ackStore.replayAsync(handle, handleExecutor);
            ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
            if (!keepDuration.isZero()) {
                commitWithAcks(ackStore, new TxnID(1, 1), 5);
            }
            ackStore.checkKeptRecords();
            if (keepDuration.isZero()) {
                Awaitility.await().untilAsserted(() -> assertThat(storedAcks()).isEmpty());
            } else {
                assertThat(storedAcks()).hasSize(1);
            }
            ackStore.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void keepDuration_isThreeFlushIntervalsWithinBounds() {
        assertThat(MetadataPendingAckStore.getKeepDuration(60)).isEqualTo(Duration.ofMinutes(3));
        assertThat(MetadataPendingAckStore.getKeepDuration(1)).isEqualTo(Duration.ofMinutes(1));
        assertThat(MetadataPendingAckStore.getKeepDuration(Integer.MAX_VALUE)).isEqualTo(Duration.ofMinutes(10));
    }

    /** The limit counts records, so it also holds within a txn. The records that stay are those of the last acks. */
    @Test
    public void keptRecords_areLimitedAlsoWithinATxn() throws Exception {
        MetadataPendingAckStore ackStore = replayedStore();
        commitWithAcks(ackStore, new TxnID(1, 1), 1, 2);
        commitWithAcks(ackStore, new TxnID(1, 2), LongStream.range(10, 5010).toArray());
        int limit = MetadataPendingAckStore.MAX_KEPT_RECORDS;
        Awaitility.await().untilAsserted(() -> assertThat(storedAcks()).hasSize(limit));
        assertThat(storedAcks()).extracting(TxnOp::getEntryId)
                .containsExactlyInAnyOrderElementsOf(LongStream.range(5010 - limit, 5010).boxed().toList());

        commitWithAcks(ackStore, new TxnID(1, 3), 6000);
        Awaitility.await().untilAsserted(() -> assertThat(storedAcks()).hasSize(limit)
                .extracting(TxnOp::getEntryId).contains(6000L).doesNotContain(5010L - limit));
    }

    @Test
    public void recordsOfCumulativeAcks_areDeletedAtOnce() throws Exception {
        MetadataPendingAckStore ackStore = replayedStore();
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 5)).get(5, TimeUnit.SECONDS);
        commitHeader(txnId);
        ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> assertThat(storedAcks()).isEmpty());
        verifyScheduledKeptRecordsChecks(0);
    }

    @Test
    public void records_areDeletedWithoutAScan() throws Exception {
        TxnMetadataStore spyStore = spy(txnStore);
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, spyStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendIndividualAck(txnId, ackOf(3, 5)).get(5, TimeUnit.SECONDS);
        abortHeader(txnId);
        ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> assertThat(storedAcks()).isEmpty());
        // The one of the recovery
        verify(spyStore, times(1)).listAcksBySegmentSubscription(any(), any(), any());
    }

    /** An append that fails can have written its record. */
    @Test
    public void recordOfAFailedAppend_isDeletedWithTheOthersOfTheTxn() throws Exception {
        TxnMetadataStore failingStore = spy(txnStore);
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, failingStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendIndividualAck(txnId, ackOf(3, 5)).get(5, TimeUnit.SECONDS);
        doAnswer(invocation -> txnStore.appendOp(invocation.getArgument(0), invocation.getArgument(1))
                .thenCompose(__ -> CompletableFuture.failedFuture(new MetadataStoreException("response lost"))))
                .when(failingStore).appendOp(any(), any());
        assertThatThrownBy(() -> ackStore.appendIndividualAck(txnId, ackOf(3, 6)).get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(MetadataStoreException.class);
        assertThat(storedAcks()).hasSize(2);
        commitHeader(txnId);
        ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> assertThat(storedAcks()).isEmpty());
    }

    @Test
    public void keptRecords_areDeletedAtTheNextCheckAfterAFailure() throws Exception {
        TxnMetadataStore failingStore = spy(txnStore);
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, failingStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        commitWithAcks(ackStore, new TxnID(1, 1), 5, 6);
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(3, 6));
        doReturn(CompletableFuture.failedFuture(new MetadataStoreException("delete failed")))
                .doCallRealMethod().when(failingStore).deleteOps(any());
        ackStore.checkKeptRecords();
        assertThat(storedAcks()).hasSize(2);
        verifyScheduledKeptRecordsChecks(2);
        ackStore.checkKeptRecords();
        Awaitility.await().untilAsserted(() -> assertThat(storedAcks()).isEmpty());
    }

    @Test
    public void keptRecordsAboveTheLimit_areDeletedAtTheNextCheckAfterAFailure() throws Exception {
        TxnMetadataStore failingStore = spy(txnStore);
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, failingStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        doReturn(CompletableFuture.failedFuture(new MetadataStoreException("delete failed")))
                .doCallRealMethod().when(failingStore).deleteOps(any());
        int limit = MetadataPendingAckStore.MAX_KEPT_RECORDS;
        commitWithAcks(ackStore, new TxnID(1, 1), LongStream.range(0, limit + 5).toArray());
        assertThat(storedAcks()).hasSize(limit + 5);
        ackStore.checkKeptRecords();
        Awaitility.await().untilAsserted(() -> assertThat(storedAcks()).hasSize(limit));
    }

    /** The retry of one record must not take the kept ones of the same txn along. */
    @Test
    public void failedDeleteOfACumulativeAck_leavesTheKeptRecordsOfItsTxn() throws Exception {
        TxnMetadataStore failingStore = spy(txnStore);
        doReturn(CompletableFuture.failedFuture(new MetadataStoreException("delete failed")))
                .doCallRealMethod().when(failingStore).deleteOps(any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, failingStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        ackStore.appendCumulativeAck(txnId, PositionFactory.create(3, 4)).get(5, TimeUnit.SECONDS);
        commitOpenTxnWithAcks(ackStore, txnId, 5);
        verify(failingStore, times(1)).deleteOps(any());
        assertThat(storedAcks()).hasSize(2);

        ackStore.checkOpenTxns();
        ackStore.checkOpenTxns();
        ackStore.checkKeptRecords();

        Awaitility.await().untilAsserted(() ->
                assertThat(storedAcks()).extracting(TxnOp::getEntryId).containsExactly(5L));
        verify(handle, times(1)).commitTxn(any(), any(), anyLong());
        verify(handle, never()).abortTxn(any(), any(), anyLong());
    }

    @Test
    public void failedAckAfterTheCommit_leavesTheKeptRecordsOfItsTxn() throws Exception {
        TxnMetadataStore failingStore = spy(txnStore);
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, failingStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        TxnID txnId = new TxnID(1, 1);
        commitWithAcks(ackStore, txnId, 5);
        // The record is written in spite of the error
        doAnswer(invocation -> txnStore.appendOp(invocation.getArgument(0), invocation.getArgument(1))
                .thenCompose(__ -> CompletableFuture.failedFuture(new MetadataStoreException("response lost"))))
                .when(failingStore).appendOp(any(), any());

        assertThatThrownBy(() -> ackStore.appendIndividualAck(txnId, ackOf(3, 6)).get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(MetadataStoreException.class);
        assertThat(storedAcks()).hasSize(2);
        ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);

        verify(handle).abortTxn(eq(txnId), any(), anyLong());
        Awaitility.await().untilAsserted(() ->
                assertThat(storedAcks()).extracting(TxnOp::getEntryId).containsExactly(5L));
    }

    /** The handle opens a new store after that, and doesn't close the old one. */
    @Test
    public void storeWhoseLoadHasFailed_deletesNothing() throws Exception {
        TxnID committed = new TxnID(1, 1);
        TxnID aborted = new TxnID(1, 2);
        TxnID unreadable = new TxnID(1, 3);
        MetadataPendingAckStore previous = replayedStore();
        for (TxnID txnId : List.of(committed, aborted, unreadable)) {
            createOpenHeader(txnId);
            previous.appendIndividualAck(txnId, ackOf(3, txnId.getLeastSigBits())).get(5, TimeUnit.SECONDS);
        }
        previous.closeAsync().get(5, TimeUnit.SECONDS);
        commitHeader(committed);
        abortHeader(aborted);
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(3, 9));
        TxnMetadataStore failingStore = spy(txnStore);
        CompletableFuture<Object> reading = new CompletableFuture<>();
        doReturn(reading).when(failingStore).getHeader(TxnIds.toKey(unreadable));
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, failingStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        verify(failingStore, timeout(5_000).times(3)).getHeader(any());

        reading.completeExceptionally(new MetadataStoreException("read failed"));
        assertThatThrownBy(() -> ackStore.recoveryFuture().get(5, TimeUnit.SECONDS))
                .hasRootCauseMessage("read failed");
        ackStore.checkKeptRecords();

        assertThat(acknowledged()).isEmpty();
        verify(handle, never()).commitTxn(any(), any(), anyLong());
        verify(handle, never()).abortTxn(any(), any(), anyLong());

        verify(failingStore, never()).deleteOps(any());
        verifyScheduledKeptRecordsChecks(0);
        assertThat(storedAcks()).hasSize(3);
    }

    /** The records then don't count any more because of their generation, but nothing deletes them earlier. */
    @Test
    public void keptRecords_stayDuringAResetUntilTheCursorHasPassedThem() throws Exception {
        MetadataPendingAckStore ackStore = replayedStore();
        commitWithAcks(ackStore, new TxnID(1, 1), 5);
        String before = storedAcks().get(0).getGeneration();

        // The cursor has no written position while it is reset
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(null);
        TxnAckGeneration.Reset reset = subscription.getTxnAckGeneration().newReset();
        reset.start(Duration.ofSeconds(30), handleExecutor).get(5, TimeUnit.SECONDS);
        ackStore.checkKeptRecords();
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(3, 0));
        reset.end();
        ackStore.checkKeptRecords();

        assertThat(storedAcks()).extracting(TxnOp::getGeneration).containsExactly(before);
        assertThat(cursorProperties.get(TxnAckGeneration.PROPERTY)).isNotEqualTo(before);
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(3, 5));
        ackStore.checkKeptRecords();
        Awaitility.await().untilAsserted(() -> assertThat(storedAcks()).isEmpty());
    }

    @Test
    public void close_leavesTheKeptRecordsToTheNextOwner() throws Exception {
        MetadataPendingAckStore ackStore = replayedStore();
        commitWithAcks(ackStore, new TxnID(1, 1), 5);
        when(cursor.getPersistentMarkDeletedPosition()).thenReturn(PositionFactory.create(3, 5));
        ackStore.closeAsync().get(5, TimeUnit.SECONDS);
        ackStore.checkKeptRecords();
        verifyScheduledKeptRecordsChecks(1);
        assertThat(storedAcks()).hasSize(1);

        replayedStore().checkKeptRecords();
        Awaitility.await().untilAsserted(() -> assertThat(storedAcks()).isEmpty());
    }

    // ---- Acks from before the load -----------------------------------------

    @Test
    public void load_acknowledgesTheIndividualAcksOfCommittedTxnsBeforeTheHandleIsReady() throws Exception {
        cursorProperties.put(TxnAckGeneration.PROPERTY, "current");
        TxnID committed = new TxnID(1, 1);
        TxnID alsoCommitted = new TxnID(1, 2);
        TxnID aborted = new TxnID(1, 3);
        TxnID open = new TxnID(1, 4);
        for (TxnID txnId : List.of(committed, alsoCommitted, aborted, open)) {
            createOpenHeader(txnId);
        }
        storeAck(committed, 3, 1, null, null, "current");
        storeAck(committed, 3, 2, null, new long[] {0b1110L}, "current");
        storeAck(alsoCommitted, 3, 2, null, new long[] {0b1011L}, "current");
        storeAck(committed, 3, 3, null, new long[] {0b10L}, "current");
        storeAck(alsoCommitted, 3, 3, null, new long[] {0b01L}, "current");
        // Of another cursor, from before the generation, cumulative, and after the end of the segment
        storeAck(committed, 3, 4, null, null, "other");
        storeAck(committed, 3, 5, null, null, null);
        storeAck(committed, 3, 6, true, null, null);
        storeAck(committed, 3, 100, null, null, "current");
        storeAck(aborted, 3, 7, null, null, "current");
        storeAck(open, 3, 8, null, null, "current");
        commitHeader(committed);
        commitHeader(alsoCommitted);
        abortHeader(aborted);

        replayedStore();

        assertThat(acknowledged()).containsExactly(List.of("3:1", "3:2 [10]", "3:3"));
        InOrder inOrder = inOrder(subscription, handle);
        inOrder.verify(subscription).acknowledgeMessageAsync(any(), eq(AckType.Individual), any());
        inOrder.verify(handle, timeout(5_000)).changeToReadyState();
        verify(handle, timeout(5_000)).completeHandleFuture();
        // Those of the cursor stay until it has written the acks, and so does the open one
        Awaitility.await().untilAsserted(() -> assertThat(storedAcks()).extracting(TxnOp::getEntryId)
                .containsExactlyInAnyOrder(1L, 2L, 2L, 3L, 3L, 4L, 5L, 100L, 8L));
    }

    @DataProvider
    public Object[][] outcomes() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "outcomes")
    public void outcomeAfterTheLoad_acknowledgesTheLoadedAcksOnlyIfCommitted(boolean commit) throws Exception {
        TxnID txnId = new TxnID(1, 1);
        openTxnWithStoredAck(txnId);
        MetadataPendingAckStore ackStore = replayedStore();
        assertThat(acknowledged()).isEmpty();

        if (commit) {
            commitHeader(txnId);
        } else {
            abortHeader(txnId);
        }
        ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);

        if (commit) {
            assertThat(acknowledged()).containsExactly(List.of("3:1"));
            InOrder inOrder = inOrder(subscription, handle);
            inOrder.verify(subscription).acknowledgeMessageAsync(any(), any(), any());
            inOrder.verify(handle).commitTxn(eq(txnId), any(), anyLong());
        } else {
            assertThat(acknowledged()).isEmpty();
            verify(handle).abortTxn(eq(txnId), any(), anyLong());
            Awaitility.await().untilAsserted(() -> assertThat(storedAcks()).isEmpty());
        }
    }

    @Test
    public void ackOfCommittedTxn_isAppliedAgainAfterACrash() throws Exception {
        cursorProperties.put(TxnAckGeneration.PROPERTY, "current");
        commitWithAcks(replayedStore(), new TxnID(1, 1), 1);
        assertThat(acknowledged()).as("acks of this load, which the handle applies").isEmpty();

        // The first store isn't closed, and the cursor hasn't written the ack
        replayedStore();

        assertThat(acknowledged()).containsExactly(List.of("3:1"));
    }

    @Test
    public void loadedAcks_areNotAppliedAfterAReset() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        openTxnWithStoredAck(txnId);
        MetadataPendingAckStore ackStore = replayedStore();

        TxnAckGeneration.Reset reset = subscription.getTxnAckGeneration().newReset();
        reset.start(Duration.ofSeconds(30), handleExecutor).get(5, TimeUnit.SECONDS);
        reset.end();
        commitHeader(txnId);
        ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);
        replayedStore();

        assertThat(acknowledged()).isEmpty();
    }

    @Test
    public void loadedAcks_areNotAppliedDuringAReset() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        openTxnWithStoredAck(txnId);
        MetadataPendingAckStore ackStore = replayedStore();
        // Its generation isn't stored yet
        doReturn(new CompletableFuture<>()).when(cursor).putCursorProperty(any(), any());
        subscription.getTxnAckGeneration().newReset().start(Duration.ofSeconds(30), handleExecutor);

        commitHeader(txnId);
        ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);
        replayedStore();

        assertThat(acknowledged()).isEmpty();
    }

    @Test
    public void reset_waitsForLoadedAcksThatAreBeingApplied() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        openTxnWithStoredAck(txnId);
        MetadataPendingAckStore ackStore = replayedStore();
        CountDownLatch applying = new CountDownLatch(1);
        CountDownLatch proceed = new CountDownLatch(1);
        when(subscription.acknowledgeMessageAsync(any(), any(), any())).thenAnswer(__ -> {
            applying.countDown();
            assertThat(proceed.await(30, TimeUnit.SECONDS)).isTrue();
            return CompletableFuture.completedFuture(null);
        });

        commitHeader(txnId);
        CompletableFuture<Void> applied = ackStore.applyIfTerminal(txnId);
        assertThat(applying.await(5, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<Void> started =
                subscription.getTxnAckGeneration().newReset().start(Duration.ofSeconds(30), handleExecutor);

        // Otherwise the cursor could be reset before it gets the acks, and would then acknowledge the messages again
        verify(cursor, never()).putCursorProperty(any(), any());
        assertThat(started).isNotDone();
        proceed.countDown();
        started.get(5, TimeUnit.SECONDS);
        applied.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void load_failsIfTheCursorFailsAndTheNextOneAppliesTheAcks() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        openTxnWithStoredAck(txnId);
        commitHeader(txnId);
        ManagedLedgerException failure = new ManagedLedgerException("not written");
        when(subscription.acknowledgeMessageAsync(any(), any(), any()))
                .thenReturn(CompletableFuture.failedFuture(failure))
                .thenReturn(CompletableFuture.completedFuture(null));

        assertThatThrownBy(this::replayedStore).hasRootCause(failure);
        verify(handle, timeout(5_000)).exceptionHandleFuture(argThat(e ->
                FutureUtil.unwrapCompletionException(e) == failure));
        verify(handle, never()).changeToReadyState();
        assertThat(storedAcks()).hasSize(1);

        replayedStore();
        assertThat(acknowledged()).containsExactly(List.of("3:1"), List.of("3:1"));
        verify(handle, timeout(5_000)).completeHandleFuture();
    }

    @Test
    public void commitAfterTheLoad_isAppliedAgainIfTheCursorFails() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        openTxnWithStoredAck(txnId);
        MetadataPendingAckStore ackStore = replayedStore();
        when(subscription.acknowledgeMessageAsync(any(), any(), any()))
                .thenReturn(CompletableFuture.failedFuture(new ManagedLedgerException("not written")))
                .thenReturn(CompletableFuture.completedFuture(null));

        commitHeader(txnId);
        Awaitility.await().ignoreExceptions().untilAsserted(() -> {
            ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);
            verify(handle).commitTxn(eq(txnId), any(), anyLong());
        });

        assertThat(acknowledged()).containsExactly(List.of("3:1"), List.of("3:1"));
    }

    @Test
    public void closeDuringTheLoad_endsTheLoadAndLeavesTheAcks() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        openTxnWithStoredAck(txnId);
        commitHeader(txnId);
        TxnMetadataStore slowStore = spy(txnStore);
        CompletableFuture<Void> reading = new CompletableFuture<>();
        doAnswer(invocation -> reading.thenCompose(__ -> txnStore.getHeader(invocation.getArgument(0))))
                .when(slowStore).getHeader(any());
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, slowStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        verify(slowStore, timeout(5_000)).getHeader(any());

        ackStore.closeAsync().get(5, TimeUnit.SECONDS);
        reading.complete(null);

        verify(handle, timeout(5_000)).exceptionHandleFuture(any());
        verify(handle, never()).changeToReadyState();
        assertThat(acknowledged()).isEmpty();
        assertThat(storedAcks()).hasSize(1);
    }

    @Test
    public void load_canBeRetriedAfterATimeoutOfTheScan() throws Exception {
        TxnMetadataStore slowStore = spy(txnStore);
        // Oxia's scan fails with this one, and the handle retries a MetadataStoreException
        doReturn(CompletableFuture.failedFuture(new TimeoutException("scan"))).when(slowStore)
                .listAcksBySegmentSubscription(any(), any(), any());

        new MetadataPendingAckStore(subscription, slowStore, timer).replayAsync(handle, handleExecutor);

        verify(handle, timeout(5_000)).exceptionHandleFuture(argThat(e ->
                FutureUtil.unwrapCompletionException(e) instanceof MetadataStoreException));
    }

    @DataProvider
    public Object[][] failedLoads() {
        return new Object[][] {{true, false}, {true, true}, {false, false}, {false, true}};
    }

    /**
     * With a real handle, whose first attempt fails: the scan has a timeout, or the constructor of the subscription, in
     * which the handle starts the load, hasn't ended.
     */
    @Test(dataProvider = "failedLoads")
    public void failedLoad_isTriedAgainUnlessTheHandleIsClosed(boolean scanFails, boolean closed) throws Exception {
        TxnID txnId = new TxnID(1, 1);
        openTxnWithStoredAck(txnId);
        commitHeader(txnId);
        TxnMetadataStore slowStore = spy(txnStore);
        if (scanFails) {
            doReturn(CompletableFuture.failedFuture(new TimeoutException("scan"))).doCallRealMethod().when(slowStore)
                    .listAcksBySegmentSubscription(any(), any(), any());
        }
        TransactionPendingAckStoreProvider provider = mock(TransactionPendingAckStoreProvider.class);
        when(provider.checkInitializedBefore(subscription)).thenReturn(CompletableFuture.completedFuture(true));
        when(provider.newPendingAckStore(subscription)).thenAnswer(__ -> CompletableFuture.completedFuture(
                new MetadataPendingAckStore(subscription, slowStore, timer)));
        HashedWheelTimer handleTimer = mock(HashedWheelTimer.class);
        PersistentTopic topic = mock(PersistentTopic.class, RETURNS_DEEP_STUBS);
        when(subscription.getTopic()).thenReturn(topic);
        PulsarService pulsar = topic.getBrokerService().getPulsar();
        when(pulsar.getTransactionExecutorProvider().getExecutor(any(PendingAckHandleImpl.class)))
                .thenReturn(handleExecutor);
        when(pulsar.getTransactionPendingAckStoreProvider()).thenReturn(provider);
        when(pulsar.getTransactionTimer()).thenReturn(handleTimer);
        AtomicReference<PendingAckHandle> handleOfSubscription = new AtomicReference<>();
        when(subscription.getPendingAckHandle()).thenAnswer(__ -> handleOfSubscription.get());

        PendingAckHandleImpl realHandle = new PendingAckHandleImpl(subscription);
        ArgumentCaptor<TimerTask> retry = ArgumentCaptor.forClass(TimerTask.class);
        verify(handleTimer, timeout(5_000)).newTimeout(retry.capture(), anyLong(), any());
        assertThat(realHandle.pendingAckHandleFuture()).as("future that the consumers wait for").isNotDone();
        assertThat(acknowledged()).isEmpty();
        handleOfSubscription.set(realHandle);
        if (closed) {
            realHandle.closeAsync().get(5, TimeUnit.SECONDS);
        }
        retry.getValue().run(null);

        if (closed) {
            assertThat(realHandle.pendingAckHandleFuture()).failsWithin(5, TimeUnit.SECONDS)
                    .withThrowableThat().withCauseInstanceOf(ServiceUnitNotReadyException.class);
            assertThat(acknowledged()).isEmpty();
            assertThat(storedAcks()).hasSize(1);
        } else {
            assertThat(realHandle.pendingAckHandleFuture()).succeedsWithin(5, TimeUnit.SECONDS);
            assertThat(acknowledged()).containsExactly(List.of("3:1"));
        }
        verify(provider, times(closed ? 1 : 2)).newPendingAckStore(subscription);
        verify(handleTimer, times(1)).newTimeout(any(), anyLong(), any());
    }

    // ---- helpers ----------------------------------------------------------

    /** Its ack of 3:1 is of the present generation. */
    private void openTxnWithStoredAck(TxnID txnId) throws Exception {
        cursorProperties.put(TxnAckGeneration.PROPERTY, "current");
        createOpenHeader(txnId);
        storeAck(txnId, 3, 1, null, null, "current");
    }

    private void storeAck(TxnID txnId, long ledgerId, long entryId, Boolean cumulative, long[] ackSet,
                          String generation) throws Exception {
        txnStore.appendOp(TxnIds.toKey(txnId), new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, ledgerId, entryId, cumulative,
                ackSet, generation)).get(5, TimeUnit.SECONDS);
    }

    /** The acks that the cursor got from the store, for each call, with the messages left of a batch. */
    private List<List<String>> acknowledged() {
        return mockingDetails(subscription).getInvocations().stream()
                .filter(call -> call.getMethod().getName().equals("acknowledgeMessageAsync"))
                .map(call -> call.<List<Position>>getArgument(0).stream().map(position -> {
                    long[] left = AckSetStateUtil.getAckSetArrayOrNull(position);
                    return position.getLedgerId() + ":" + position.getEntryId()
                            + (left == null ? "" : " " + Arrays.toString(left));
                }).toList()).toList();
    }

    /** Commits a txn with an individual ack of each entry of ledger 3, and waits until its records are kept. */
    private void commitWithAcks(MetadataPendingAckStore ackStore, TxnID txnId, long... entryIds) throws Exception {
        createOpenHeader(txnId);
        commitOpenTxnWithAcks(ackStore, txnId, entryIds);
    }

    /** Like {@link #commitWithAcks} for a txn that has a header already. */
    private void commitOpenTxnWithAcks(MetadataPendingAckStore ackStore, TxnID txnId, long... entryIds)
            throws Exception {
        List<MutablePair<Position, Integer>> positions = new ArrayList<>();
        for (long entryId : entryIds) {
            positions.add(MutablePair.of(PositionFactory.create(3, entryId), 0));
        }
        ackStore.appendIndividualAck(txnId, positions).get(60, TimeUnit.SECONDS);
        commitHeader(txnId);
        ackStore.applyIfTerminal(txnId).get(5, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> verify(timer, atLeastOnce()).newTimeout(any(),
                eq(MetadataPendingAckStore.KEPT_RECORDS_CHECK_INTERVAL.toMillis()), eq(TimeUnit.MILLISECONDS)));
    }

    private void verifyScheduledKeptRecordsChecks(int count) {
        verify(timer, times(count)).newTimeout(any(),
                eq(MetadataPendingAckStore.KEPT_RECORDS_CHECK_INTERVAL.toMillis()), eq(TimeUnit.MILLISECONDS));
    }

    private MetadataPendingAckStore replayedStore() throws Exception {
        MetadataPendingAckStore ackStore = new MetadataPendingAckStore(subscription, txnStore, timer);
        ackStore.replayAsync(handle, handleExecutor);
        ackStore.recoveryFuture().get(5, TimeUnit.SECONDS);
        return ackStore;
    }

    private static List<MutablePair<Position, Integer>> ackOf(long ledgerId, long entryId) {
        return List.of(MutablePair.of(PositionFactory.create(ledgerId, entryId), 0));
    }

    private List<TxnOp> storedAcks() throws Exception {
        List<TxnOp> acks = Collections.synchronizedList(new ArrayList<>());
        txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, collectOps(acks)).get();
        return acks;
    }

    private CompletableFuture<Void> storeCursorProperty(InvocationOnMock invocation) {
        cursorProperties.put(invocation.getArgument(0), invocation.getArgument(1));
        return CompletableFuture.completedFuture(null);
    }

    /** Runs the last task that was given to the timer. */
    private void runScheduledCheck() throws Exception {
        ArgumentCaptor<TimerTask> task = ArgumentCaptor.forClass(TimerTask.class);
        verify(timer, atLeastOnce()).newTimeout(task.capture(), anyLong(), any());
        task.getValue().run(null);
    }

    private void verifyScheduledChecks(int count) {
        verify(timer, times(count)).newTimeout(any(),
                eq(MetadataPendingAckStore.OPEN_TXN_CHECK_INTERVAL.toMillis()), eq(TimeUnit.MILLISECONDS));
    }

    private static org.apache.pulsar.metadata.api.ScanConsumer collectOps(List<TxnOp> out) {
        return new org.apache.pulsar.metadata.api.ScanConsumer() {
            @Override
            public void onNext(org.apache.pulsar.metadata.api.GetResult r) {
                out.add(TxnMetadataStore.fromJson(r.getValue(), TxnOp.class));
            }

            @Override
            public void onError(Throwable throwable) {
            }

            @Override
            public void onCompleted() {
            }
        };
    }

    private void createOpenHeader(TxnID txnId) throws Exception {
        txnStore.createHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.OPEN, Duration.ofMillis(60_000),
                        Instant.ofEpochMilli(1000), null, null)).get();
    }

    private void commitHeader(TxnID txnId) throws Exception {
        Stat created;
        var v = txnStore.getHeader(TxnIds.toKey(txnId)).get().orElseThrow();
        var h = v.value();
        created = txnStore.updateHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.COMMITTED, h.getTimeout(), h.getCreatedAt(), Instant.now(), null),
                v.version()).get();
        assertThat(created.getVersion()).isPositive();
    }

    private void abortHeader(TxnID txnId) throws Exception {
        var v = txnStore.getHeader(TxnIds.toKey(txnId)).get().orElseThrow();
        var h = v.value();
        txnStore.updateHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.ABORTED, h.getTimeout(), h.getCreatedAt(), Instant.now(), null),
                v.version()).get();
    }
}
