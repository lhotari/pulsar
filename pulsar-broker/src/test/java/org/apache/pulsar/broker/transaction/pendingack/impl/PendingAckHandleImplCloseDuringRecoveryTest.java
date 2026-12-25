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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.metadata.TxnHeader;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnOp;
import org.apache.pulsar.broker.transaction.metadata.TxnOpKind;
import org.apache.pulsar.broker.transaction.metadata.TxnState;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Closes a pending ack handle and its {@link MetadataPendingAckStore} while they recover the acknowledgments of two
 * ended transactions. A closed handle can report the end of a transaction as applied without having applied anything,
 * so the ack records have to be left for the next owner.
 */
@Test(groups = "broker")
public class PendingAckHandleImplCloseDuringRecoveryTest {

    private static final String SEGMENT = "segment://public/default/topic/0000-ffff-0";
    private static final String SUB = "my-sub";
    private static final TxnID TXN1 = new TxnID(1, 1);
    private static final TxnID TXN2 = new TxnID(1, 2);

    private MetadataStore store;
    private TxnMetadataStore txnStore;
    private TxnMetadataStore gatingStore;
    private PersistentSubscription subscription;
    private ExecutorService pinnedExecutor;
    private PendingAckHandleImpl handle;
    private MetadataPendingAckStore ackStore;
    /** Returned for the commit marks of the store, which are otherwise complete at once. */
    private volatile CompletableFuture<Void> commitMark;
    private CountDownLatch commitMarkRequested;
    /** The results of the commits and aborts that the store requests from the handle. */
    private BlockingQueue<CompletableFuture<Void>> ends;

    @BeforeMethod
    public void setUp() throws Exception {
        store = MetadataStoreFactory.create("memory:local", MetadataStoreConfig.builder().fsyncEnable(false).build());
        txnStore = new TxnMetadataStore(store);
        gatingStore = spy(txnStore);
        pinnedExecutor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pending-ack-pinned"));
        commitMark = CompletableFuture.completedFuture(null);
        commitMarkRequested = new CountDownLatch(1);
        ends = new LinkedBlockingQueue<>();

        subscription = mock(PersistentSubscription.class, RETURNS_DEEP_STUBS);
        when(subscription.getTopicName()).thenReturn(SEGMENT);
        when(subscription.getName()).thenReturn(SUB);
        when(subscription.getCursor().isDurable()).thenReturn(true);
        ackStore = new MetadataPendingAckStore(subscription, gatingStore) {
            @Override
            public CompletableFuture<Void> appendCommitMark(TxnID txnID, AckType ackType) {
                commitMarkRequested.countDown();
                return commitMark;
            }
        };
        TransactionPendingAckStoreProvider provider = mock(TransactionPendingAckStoreProvider.class);
        when(provider.checkInitializedBefore(subscription)).thenReturn(CompletableFuture.completedFuture(true));
        when(provider.newPendingAckStore(subscription)).thenReturn(CompletableFuture.completedFuture(ackStore));
        var pulsar = subscription.getTopic().getBrokerService().getPulsar();
        when(pulsar.getTransactionExecutorProvider().getExecutor(any(PendingAckHandleImpl.class)))
                .thenReturn(pinnedExecutor);
        when(pulsar.getTransactionPendingAckStoreProvider()).thenReturn(provider);
        // The first handle in a JVM decides the layout of the static metrics, which other tests check
        when(pulsar.getConfig().isExposeTopicLevelMetricsInPrometheus()).thenReturn(true);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (pinnedExecutor != null) {
            pinnedExecutor.shutdownNow();
        }
        if (store != null) {
            store.close();
        }
    }

    @Test
    public void testCloseWhileSubscribingToEvents() throws Exception {
        createEndedTransactions(TxnState.COMMITTED);
        closeWhileSubscribing();

        assertRecordsLeft();
        assertHandleFailed();
    }

    @Test
    public void testSubscriptionOpenedDuringTheCloseIsClosed() throws Exception {
        AtomicInteger openSubscriptions = closeWhileSubscribing();

        assertHandleFailed();
        assertThat(openSubscriptions).as("event subscriptions left open").hasValue(0);
    }

    /** Returns the number of event subscriptions that are open. */
    private AtomicInteger closeWhileSubscribing() throws Exception {
        CountDownLatch subscribing = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        AtomicInteger openSubscriptions = new AtomicInteger();
        doAnswer(invocation -> {
            subscribing.countDown();
            assertThat(resume.await(10, TimeUnit.SECONDS)).isTrue();
            openSubscriptions.incrementAndGet();
            return (AutoCloseable) openSubscriptions::decrementAndGet;
        }).when(gatingStore).subscribeSubscriptionEvents(any(), any(), any());

        openHandle();
        assertThat(subscribing.await(10, TimeUnit.SECONDS)).isTrue();
        handle.closeAsync().get(10, TimeUnit.SECONDS);
        resume.countDown();
        return openSubscriptions;
    }

    @Test
    public void testCloseWhileScanningTheRecords() throws Exception {
        createEndedTransactions(TxnState.COMMITTED);
        CompletableFuture<Void> resume = new CompletableFuture<>();
        doAnswer(invocation -> {
            CompletableFuture<Void> scan = txnStore.listAcksBySegmentSubscription(invocation.getArgument(0),
                    invocation.getArgument(1), invocation.getArgument(2));
            return scan.thenCompose(ignored -> resume);
        }).when(gatingStore).listAcksBySegmentSubscription(any(), any(), any());

        openHandle();
        verify(gatingStore, timeout(10_000)).listAcksBySegmentSubscription(any(), any(), any());
        handle.closeAsync().get(10, TimeUnit.SECONDS);
        resume.complete(null);

        assertRecordsLeft();
        assertHandleFailed();
    }

    @Test
    public void testCloseWhileReadingTheHeaders() throws Exception {
        createEndedTransactions(TxnState.COMMITTED);
        CompletableFuture<Void> resume = holdHeaders(TXN1, TXN2);
        openHandle();
        verify(gatingStore, timeout(10_000)).getHeader(TxnIds.toKey(TXN1));
        verify(gatingStore, timeout(10_000)).getHeader(TxnIds.toKey(TXN2));
        handle.closeAsync().get(10, TimeUnit.SECONDS);
        resume.complete(null);

        assertRecordsLeft();
        assertHandleFailed();
    }

    @DataProvider
    public Object[][] outcomes() {
        return new Object[][] {{TxnState.COMMITTED}, {TxnState.ABORTED}};
    }

    /** The end of the first transaction waits in the handle until the recovery has ended. */
    @Test(dataProvider = "outcomes")
    public void testCloseWhileTheEndOfATransactionIsQueued(TxnState outcome) throws Exception {
        createEndedTransactions(outcome);
        CompletableFuture<Void> resume = holdHeaders(TXN2);
        openHandle();
        CompletableFuture<Void> queuedEnd = ends.poll(10, TimeUnit.SECONDS);
        assertThat(queuedEnd).isNotNull();
        ends.add(queuedEnd);
        // The handle's task has run and left the request pending, which it does only by queueing it
        awaitExecutor();
        assertThat(handle.getState()).isEqualTo(PendingAckHandleState.State.Initializing);
        assertThat(queuedEnd).isNotDone();
        handle.closeAsync().get(10, TimeUnit.SECONDS);
        assertThat(queuedEnd).isNotDone();
        resume.complete(null);

        assertRecordsLeft();
        assertHandleFailed();
    }

    /** The commits were admitted before the close, and look for the positions to acknowledge after it. */
    @Test
    public void testCloseWhileACommitIsApplied() throws Exception {
        closeWhileCommitsAreApplied();

        assertRecordsLeft();
    }

    /** Nobody takes over a non-durable subscription, or deletes its records later. */
    @Test
    public void testRecordsOfANonDurableSubscriptionAreDeletedAfterAClose() throws Exception {
        when(subscription.getCursor().isDurable()).thenReturn(false);
        closeWhileCommitsAreApplied();

        Awaitility.await().untilAsserted(() -> assertThat(countRecords()).isZero());
    }

    private void closeWhileCommitsAreApplied() throws Exception {
        createEndedTransactions(TxnState.COMMITTED);
        commitMark = new CompletableFuture<>();
        openHandle();
        handle.pendingAckHandleFuture().get(10, TimeUnit.SECONDS);
        assertThat(commitMarkRequested.await(10, TimeUnit.SECONDS)).isTrue();
        handle.closeAsync().get(10, TimeUnit.SECONDS);
        commitMark.complete(null);
    }

    /** The control: without a close, the records are deleted. */
    @Test(dataProvider = "outcomes")
    public void testRecordsAreDeletedWithoutAClose(TxnState outcome) throws Exception {
        createEndedTransactions(outcome);
        openHandle();
        handle.pendingAckHandleFuture().get(10, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> assertThat(countRecords()).isZero());
        handle.closeAsync().get(10, TimeUnit.SECONDS);
    }

    private void createEndedTransactions(TxnState outcome) throws Exception {
        for (TxnID txnId : List.of(TXN1, TXN2)) {
            String key = TxnIds.toKey(txnId);
            txnStore.createHeader(key, new TxnHeader(outcome, Duration.ofMillis(60_000),
                    Instant.ofEpochMilli(1000), Instant.now(), null)).get(10, TimeUnit.SECONDS);
            txnStore.appendOp(key, new TxnOp(TxnOpKind.ACK, SEGMENT, SUB, 3L, txnId.getLeastSigBits(), null))
                    .get(10, TimeUnit.SECONDS);
        }
    }

    private void openHandle() {
        handle = new PendingAckHandleImpl(subscription) {
            @Override
            public CompletableFuture<Void> commitTxn(TxnID txnID, Map<String, Long> properties, long lowWaterMark) {
                CompletableFuture<Void> future = super.commitTxn(txnID, properties, lowWaterMark);
                ends.add(future);
                return future;
            }

            @Override
            public CompletableFuture<Void> abortTxn(TxnID txnId, Consumer consumer, long lowWaterMark) {
                CompletableFuture<Void> future = super.abortTxn(txnId, consumer, lowWaterMark);
                ends.add(future);
                return future;
            }
        };
    }

    private CompletableFuture<Void> holdHeaders(TxnID... txnIds) {
        CompletableFuture<Void> resume = new CompletableFuture<>();
        for (TxnID txnId : txnIds) {
            String key = TxnIds.toKey(txnId);
            doAnswer(invocation -> resume.thenCompose(ignored -> txnStore.getHeader(key)))
                    .when(gatingStore).getHeader(key);
        }
        return resume;
    }

    /** Waits for the tasks that are queued on the executor, and those that they queue. */
    private void awaitExecutor() throws Exception {
        for (int i = 0; i < 4; i++) {
            pinnedExecutor.submit(() -> { }).get(10, TimeUnit.SECONDS);
        }
    }

    /** Waits until the handle has answered the end of both transactions, then checks that nothing was deleted. */
    private void assertRecordsLeft() throws Exception {
        for (int i = 0; i < 2; i++) {
            CompletableFuture<Void> end = ends.poll(10, TimeUnit.SECONDS);
            assertThat(end).as("end of transaction requested from the handle").isNotNull();
            // The handle may answer with a success or a failure
            end.handle((ignored, error) -> null).get(10, TimeUnit.SECONDS);
        }
        ackStore.recoveryFuture().get(10, TimeUnit.SECONDS);
        awaitExecutor();
        assertThat(countRecords()).as("ack records left for the next owner").isEqualTo(2);
        verify(gatingStore, never()).deleteAckOpsForSegmentSubscriptionAndTxn(anyString(), anyString(), anyString());
    }

    /** Nobody is left waiting for a handle that was closed during its recovery. */
    private void assertHandleFailed() {
        assertThatThrownBy(() -> handle.pendingAckHandleFuture().get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class);
    }

    private int countRecords() throws Exception {
        AtomicInteger records = new AtomicInteger();
        txnStore.listAcksBySegmentSubscription(SEGMENT, SUB, new ScanConsumer() {
            @Override
            public void onNext(GetResult result) {
                records.incrementAndGet();
            }

            @Override
            public void onError(Throwable throwable) {
            }

            @Override
            public void onCompleted() {
            }
        }).get(10, TimeUnit.SECONDS);
        return records.get();
    }
}
