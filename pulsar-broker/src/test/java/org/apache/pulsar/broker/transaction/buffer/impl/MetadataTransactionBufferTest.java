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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.PublishTrace;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.Topic.PublishContext;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.coordinator.v5.TransactionCoordinatorV5;
import org.apache.pulsar.broker.transaction.metadata.AbortedTxnRecord;
import org.apache.pulsar.broker.transaction.metadata.SegmentWatermark;
import org.apache.pulsar.broker.transaction.metadata.TxnEvent;
import org.apache.pulsar.broker.transaction.metadata.TxnHeader;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore.OpRecord;
import org.apache.pulsar.broker.transaction.metadata.TxnOp;
import org.apache.pulsar.broker.transaction.metadata.TxnOpKind;
import org.apache.pulsar.broker.transaction.metadata.TxnPaths;
import org.apache.pulsar.broker.transaction.metadata.TxnState;
import org.apache.pulsar.broker.transaction.metadata.Versioned;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.coordination.impl.CoordinationServiceImpl;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.awaitility.Awaitility;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link MetadataTransactionBuffer} against the in-memory {@code MetadataStore}.
 * The TB's collaborators ({@link PersistentTopic}, {@link ManagedLedger}) are mocked so the test
 * focuses on the buffer's state machine and metadata interactions.
 */
public class MetadataTransactionBufferTest {

    private static final String SEGMENT = "segment://public/default/topic/0000-ffff-0";

    private MetadataStore store;
    private TxnMetadataStore txnStore;
    private ManagedLedger ledger;
    private PersistentTopic topic;
    private AtomicLong nextEntryId;

    @BeforeMethod
    public void setUp() throws Exception {
        store = MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        txnStore = new TxnMetadataStore(store);
        nextEntryId = new AtomicLong(1);
        ledger = mockManagedLedger();
        topic = mockTopic(SEGMENT, ledger);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (store != null) {
            store.close();
        }
    }

    @Test
    public void openTxnAppend_pinsMaxReadPosition() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        Position firstPos = tb.appendBufferToTxn(txnId, 0, payload("a")).get();

        // maxReadPosition should be just before the first txn entry.
        assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getPreviousPosition(firstPos));
        assertThat(tb.isTxnAborted(txnId, firstPos)).isFalse();
        assertThat(tb.getOngoingTxnCount()).isOne();
    }

    @Test
    public void concurrentOpenTxns_minPositionPins() throws Exception {
        TxnID t1 = new TxnID(1, 1);
        TxnID t2 = new TxnID(1, 2);
        createOpenHeader(t1);
        createOpenHeader(t2);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        Position p1 = tb.appendBufferToTxn(t1, 0, payload("a")).get();
        tb.appendBufferToTxn(t2, 0, payload("b")).get();

        assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getPreviousPosition(p1));
    }

    @Test
    public void commitEvent_dropsTxn_advancesMaxReadPosition() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        tb.appendBufferToTxn(txnId, 0, payload("a")).get();

        // TC-side: flip header to COMMITTED + publish segment event.
        commitTxn(txnId);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(txnId), TxnState.COMMITTED)).get();

        Awaitility.await().untilAsserted(() -> {
            assertThat(tb.getOngoingTxnCount()).isZero();
            assertThat(tb.getCommittedTxnCount()).isOne();
        });

        // No OPEN txns pin the read position — should now sit at LAC.
        assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getLastConfirmedEntry());
    }

    @Test
    public void abortEvent_marksAborted_isTxnAbortedTrue() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        Position firstPos = tb.appendBufferToTxn(txnId, 0, payload("a")).get();

        abortTxn(txnId);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(txnId), TxnState.ABORTED)).get();

        Awaitility.await().untilAsserted(() -> {
            assertThat(tb.isTxnAborted(txnId, firstPos)).isTrue();
            assertThat(tb.getAbortedTxnCount()).isOne();
            assertThat(tb.getOngoingTxnCount()).isZero();
        });
    }

    @Test
    public void terminalTxns_prunedFromCache_visibilityUnchanged() throws Exception {
        // Resolve many transactions (mixed commit/abort) and confirm the in-memory per-txn cache is
        // pruned back to empty rather than growing for the segment's lifetime, while visibility stays
        // correct: aborted txns remain filtered (via the durable aborted set) and committed/unknown
        // txns remain visible.
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        int n = 20;
        TxnID lastAborted = null;
        Position lastAbortedPos = null;
        TxnID lastCommitted = null;
        for (int i = 1; i <= n; i++) {
            TxnID txnId = new TxnID(1, i);
            createOpenHeader(txnId);
            Position p = tb.appendBufferToTxn(txnId, 0, payload("v" + i)).get();
            if (i % 2 == 0) {
                commitTxn(txnId);
                txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(txnId), TxnState.COMMITTED)).get();
                lastCommitted = txnId;
            } else {
                abortTxn(txnId);
                txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(txnId), TxnState.ABORTED)).get();
                lastAborted = txnId;
                lastAbortedPos = p;
            }
        }

        // Once every txn is terminal, the cache holds nothing (no OPEN txns remain).
        Awaitility.await().untilAsserted(() -> {
            assertThat(tb.getOngoingTxnCount()).isZero();
            assertThat(tb.trackedTxnCount()).isZero();
        });

        // Visibility correctness survives pruning.
        assertThat(tb.isTxnAborted(lastAborted, lastAbortedPos)).isTrue();
        assertThat(tb.isTxnAborted(lastCommitted, PositionFactory.create(1, 0))).isFalse();
        assertThat(tb.getCommittedTxnCount()).isEqualTo(n / 2);
        assertThat(tb.getAbortedTxnCount()).isEqualTo(n / 2);
    }

    @Test
    public void appendToCommittedTxn_failsTxnConflict() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        // Pre-set header to COMMITTED — txn is terminal before any append.
        Stat created = txnStore.createHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.COMMITTED, Duration.ofMillis(5000),
                        Instant.ofEpochMilli(1000), Instant.ofEpochMilli(2000), null)).get();
        assertThat(created.getVersion()).isZero();

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        assertThatThrownBy(() -> tb.appendBufferToTxn(txnId, 0, payload("a")).get())
                .hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
    }

    @Test
    public void unknownTxn_isTxnAbortedReturnsFalse() throws Exception {
        // P3.5 semantics: "below watermark + not in aborted set → visible". Unknown txns default
        // visible — orphans are eliminated by the publish-path ordering reversal (op-record
        // before ML append), so a txnId we have no record of is either long-cleaned-up
        // (committed) or never existed. Either way: visible/committed-default.
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        assertThat(tb.isTxnAborted(new TxnID(99, 99), PositionFactory.create(1, 0))).isFalse();
    }

    @Test
    public void restartAfterCommit_committedDataStillVisible() throws Exception {
        // The bug P3.5 fixes: after a TB restart on a topic with old committed transactional
        // data, the original /txn/id/<txnId> headers may have been GC'd. With P3's
        // "unknown → aborted" default + cleanup-on-apply, the committed messages would be
        // wrongly filtered. With P3.5's "unknown → visible (committed) below watermark", they
        // are not.
        //
        // Simulate: pre-populate the durable per-segment watermark (representing a TB instance
        // that previously processed commits and persisted the resolved-below mark). The header
        // and /txn/op records are absent — GC ran. Construct a fresh TB and verify the
        // committed txn's messages are visible.

        TxnID oldCommittedTxn = new TxnID(7, 42);
        // Watermark sits at 5:0 — below this is fully resolved per the previous TB instance.
        txnStore.casSegmentWatermark(SEGMENT,
                new org.apache.pulsar.broker.transaction.metadata.SegmentWatermark(5, 0),
                Optional.of(-1L)).get();

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        // The bug fix: isTxnAborted no longer treats unknown-below-watermark as aborted, so
        // committed messages whose original /txn/id headers have been GC'd are still visible.
        assertThat(tb.isTxnAborted(oldCommittedTxn, PositionFactory.create(3, 5))).isFalse();
        // With no open txns recovered, maxReadPosition can advance past the watermark to LAC —
        // the absence of /txn/op records is positive evidence (by the orphan-elimination
        // invariant) that no unresolved txn data sits above the watermark.
        assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getLastConfirmedEntry());
    }

    @Test
    public void restartAfterAbort_abortedTxnStillFiltered() throws Exception {
        // Mirror of the commit scenario: an aborted txn's durable record persists in
        // /txn/segment-state/<segment>/aborted/<txnId> with an index entry on max position.
        // Across restarts, isTxnAborted continues to return true even if the original
        // /txn/id/<txnId> header has been GC'd.

        TxnID oldAbortedTxn = new TxnID(7, 99);
        String txnIdKey = TxnIds.toKey(oldAbortedTxn);
        txnStore.casSegmentWatermark(SEGMENT,
                new org.apache.pulsar.broker.transaction.metadata.SegmentWatermark(5, 0),
                Optional.of(-1L)).get();
        // Persisted aborted record. Header doesn't exist (GC'd).
        txnStore.putAbortedTxn(SEGMENT, txnIdKey, 3L, 5L).get();

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        assertThat(tb.isTxnAborted(oldAbortedTxn, PositionFactory.create(3, 5))).isTrue();
    }

    @Test
    public void pruneTrimmedAborted_dropsBelowFirstValid_retainsAbove() throws Exception {
        // An aborted txn whose data the ML has fully trimmed (max position below the first valid
        // position) is dropped from both the durable aborted records and the in-memory set; an
        // aborted txn whose data is still readable is retained.
        TxnID trimmedTxn = new TxnID(1, 100);   // max position on ledger 1 — will be trimmed away
        TxnID liveTxn = new TxnID(1, 200);      // max position on ledger 10 — still readable
        txnStore.putAbortedTxn(SEGMENT, TxnIds.toKey(trimmedTxn), 1L, 5L).get();
        txnStore.putAbortedTxn(SEGMENT, TxnIds.toKey(liveTxn), 10L, 5L).get();

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        assertThat(tb.isTxnAborted(trimmedTxn, PositionFactory.create(1, 5))).isTrue();
        assertThat(tb.isTxnAborted(liveTxn, PositionFactory.create(10, 5))).isTrue();

        // The ML has trimmed everything below ledger 5.
        when(ledger.getFirstPosition()).thenReturn(PositionFactory.create(5, 0));
        tb.pruneTrimmedAbortedTxns().get();

        // In-memory: trimmed dropped, live retained.
        assertThat(tb.isTxnAborted(trimmedTxn, PositionFactory.create(1, 5))).isFalse();
        assertThat(tb.isTxnAborted(liveTxn, PositionFactory.create(10, 5))).isTrue();

        // Durable record also deleted: a fresh TB recovers only the live txn.
        MetadataTransactionBuffer tb2 = new MetadataTransactionBuffer(topic, txnStore);
        tb2.checkIfTBRecoverCompletely().get();
        assertThat(tb2.isTxnAborted(trimmedTxn, PositionFactory.create(1, 5))).isFalse();
        assertThat(tb2.isTxnAborted(liveTxn, PositionFactory.create(10, 5))).isTrue();
    }

    @Test
    public void clearSnapshotAndClose_waitsForStateUpdateInProgress_thenStopsUpdates() throws Exception {
        // The segment delete deletes the durable state after the topic: deleting the topic must wait for the
        // state update in progress, and no update may start afterwards, or it would re-create the state.
        TxnMetadataStore spyStore = spy(txnStore);
        CompletableFuture<Stat> watermarkWrite = new CompletableFuture<>();
        doReturn(watermarkWrite).when(spyStore).casSegmentWatermark(eq(SEGMENT), any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);
        tb.checkIfTBRecoverCompletely().get();

        when(ledger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(10, 1));
        tb.syncMaxReadPositionForNormalPublish(PositionFactory.create(10, 1), false);
        verify(spyStore).casSegmentWatermark(eq(SEGMENT), any(), any());

        CompletableFuture<Void> deleted = tb.clearSnapshotAndClose();
        assertThat(deleted).as("topic delete with a watermark write in progress").isNotDone();
        watermarkWrite.complete(new Stat(TxnPaths.segmentWatermarkPath(SEGMENT), 0, 0, 0, false, true));
        deleted.get();

        // No update starts once the topic delete has started
        when(ledger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(10, 2));
        tb.syncMaxReadPositionForNormalPublish(PositionFactory.create(10, 2), false);
        verify(spyStore, times(1)).casSegmentWatermark(eq(SEGMENT), any(), any());
    }

    @Test
    public void clearSnapshotAndClose_leavesStateOfTxnRecoveredAfterwards() throws Exception {
        // A terminal txn that recovery finds only once the topic delete has started: its outcome is neither
        // persisted nor are its op records deleted, so that it is recovered when the topic is loaded again, should
        // the delete fail.
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        Stat opRecord = txnStore.appendOp(TxnIds.toKey(txnId),
                new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        abortTxn(txnId);
        TxnMetadataStore spyStore = spy(txnStore);
        CompletableFuture<Void> opScanReleased = new CompletableFuture<>();
        doAnswer(inv -> opScanReleased.thenCompose(__ ->
                txnStore.listWritesBySegment(SEGMENT, inv.getArgument(1))))
                .when(spyStore).listWritesBySegment(eq(SEGMENT), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);

        tb.clearSnapshotAndClose().get();
        opScanReleased.complete(null);
        // Recovery applies the terminal txns it finds before it completes
        tb.checkIfTBRecoverCompletely().get();

        verify(spyStore, never()).putAbortedTxn(any(), any(), anyLong(), anyLong());
        assertThat(store.exists(opRecord.getPath()).get()).as("op record of the recovered txn").isTrue();
    }

    @Test
    public void clearSnapshotAndClose_keepsWaitingOutcomeInMemory() throws Exception {
        // An outcome queued behind the state update in progress when the topic delete starts. Should the delete
        // fail, the topic keeps serving with this buffer: the outcome must still apply in memory, or the txn stays
        // open and keeps pinning maxReadPosition. Only its durable side effects are skipped.
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        TxnMetadataStore spyStore = spy(txnStore);
        CompletableFuture<Stat> watermarkWrite = new CompletableFuture<>();
        doReturn(watermarkWrite).when(spyStore).casSegmentWatermark(eq(SEGMENT), any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);
        tb.checkIfTBRecoverCompletely().get();
        Position txnPos = tb.appendBufferToTxn(txnId, 0, payload("a")).get();
        when(ledger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(10, 2));
        tb.syncMaxReadPositionForNormalPublish(PositionFactory.create(10, 2), false);
        verify(spyStore).casSegmentWatermark(eq(SEGMENT), any(), any());

        abortTxn(txnId);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(txnId), TxnState.ABORTED)).get();
        // The reconcile triggered by the event reads the header (the first read is the append's, the second one the
        // check after the first op record) and queues the outcome behind the watermark write
        verify(spyStore, timeout(10_000).atLeast(3)).getHeader(TxnIds.toKey(txnId));
        CompletableFuture<Void> deleted = tb.clearSnapshotAndClose();
        watermarkWrite.complete(new Stat(TxnPaths.segmentWatermarkPath(SEGMENT), 0, 0, 0, false, true));
        deleted.get();

        Awaitility.await().untilAsserted(() -> {
            assertThat(tb.getOngoingTxnCount()).as("open txns once the abort is applied").isZero();
            assertThat(tb.isTxnAborted(txnId, txnPos)).isTrue();
        });
        assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.create(10, 2));
        verify(spyStore, never()).putAbortedTxn(any(), any(), anyLong(), anyLong());
        List<String> writeRecords = new ArrayList<>();
        txnStore.listWritesBySegment(SEGMENT, new ScanConsumer() {
            @Override
            public void onNext(GetResult r) {
                writeRecords.add(r.getStat().getPath());
            }

            @Override
            public void onError(Throwable throwable) {
            }

            @Override
            public void onCompleted() {
            }
        }).get();
        assertThat(writeRecords).as("op records of the aborted txn").hasSize(1);
    }

    @Test
    public void watermarkRecordDeletedUnderLiveBuffer_isCreatedAgain() throws Exception {
        // A versioned write of a record that is gone fails with BadVersion, like one against a newer version: the
        // buffer must then create the record again rather than keep writing against the version of the deleted one.
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        publish(tb, 1);
        Awaitility.await().untilAsserted(() -> assertThat(txnStore.getSegmentWatermark(SEGMENT).get()).isPresent());
        txnStore.deleteSegmentWatermark(SEGMENT).get();

        // The write after the delete finds the record gone, the next one creates it again
        publish(tb, 2);
        publish(tb, 3);

        Awaitility.await().untilAsserted(() -> assertThat(txnStore.getSegmentWatermark(SEGMENT).get())
                .as("watermark record after it was deleted under the live buffer")
                .hasValueSatisfying(v -> assertThat(v.value()).isEqualTo(new SegmentWatermark(10, 3))));
    }

    private enum RecoveryRead { OP_RECORDS, HEADER, ABORTED_RECORDS }

    @DataProvider
    public Object[][] outcomesStoredDuringRecovery() {
        List<Object[]> cases = new ArrayList<>();
        for (RecoveryRead read : RecoveryRead.values()) {
            for (TxnState outcome : List.of(TxnState.COMMITTED, TxnState.ABORTED)) {
                cases.add(new Object[]{read, outcome, true});
                cases.add(new Object[]{read, outcome, false});
            }
        }
        return cases.toArray(Object[][]::new);
    }

    /**
     * The previous owner stores the outcome of a txn, and the coordinator deletes the header, just before one of the
     * reads of the new owner's recovery.
     */
    @Test(dataProvider = "outcomesStoredDuringRecovery")
    public void outcomeStoredByPreviousOwnerDuringRecovery(RecoveryRead heldRead, TxnState outcome,
                                                           boolean headerDeleted) throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        txnStore.appendOp(key, new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        if (outcome == TxnState.COMMITTED) {
            commitTxn(txnId);
        } else {
            abortTxn(txnId);
        }
        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletableFuture<Void> reached = new CompletableFuture<>();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic,
                holdRecoveryRead(heldRead, key, reached, release));
        reached.get(10, TimeUnit.SECONDS);
        if (outcome == TxnState.ABORTED) {
            txnStore.putAbortedTxn(SEGMENT, key, 10, 0).get();
        }
        deleteOpRecords(key);
        if (headerDeleted) {
            txnStore.deleteHeader(key, txnStore.getHeader(key).get().orElseThrow().version()).get();
        }
        release.complete(null);
        tb.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);

        assertThat(tb.isTxnAborted(txnId, PositionFactory.create(10, 0))).isEqualTo(outcome == TxnState.ABORTED);
        assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getLastConfirmedEntry());
        tb.clearSnapshotAndClose().get(10, TimeUnit.SECONDS);
        MetadataTransactionBuffer reloaded = new MetadataTransactionBuffer(topic, txnStore);
        reloaded.checkIfTBRecoverCompletely().get();
        assertThat(reloaded.isTxnAborted(txnId, PositionFactory.create(10, 0))).as("after another load")
                .isEqualTo(outcome == TxnState.ABORTED);
    }

    /**
     * The previous owner looks up the header for an abort's event, and is closed before it gets the answer, while the
     * new owner recovers. It leaves the abort to the new owner.
     */
    @Test(dataProvider = "recoveryReads")
    public void abortFoundByClosedBufferIsLeftToTheNextOwner(RecoveryRead heldRead) throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        TxnMetadataStore previousStore = spy(txnStore);
        MetadataTransactionBuffer previous = new MetadataTransactionBuffer(topic, previousStore);
        previous.checkIfTBRecoverCompletely().get();
        ByteBuf entry = Unpooled.copiedBuffer("txn".getBytes());
        Position position = previous.appendBufferToTxn(txnId, 0, entry).get();
        entry.release();
        CompletableFuture<Void> lookupReached = new CompletableFuture<>();
        CompletableFuture<Void> lookupReleased = new CompletableFuture<>();
        doAnswer(inv -> {
            lookupReached.complete(null);
            return lookupReleased.thenCompose(__ -> txnStore.getHeader(key));
        }).when(previousStore).getHeader(key);
        abortTxn(txnId);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(key, TxnState.ABORTED)).get();
        lookupReached.get(10, TimeUnit.SECONDS);
        previous.closeAsync().get();

        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletableFuture<Void> reached = new CompletableFuture<>();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic,
                holdRecoveryRead(heldRead, key, reached, release));
        reached.get(10, TimeUnit.SECONDS);
        lookupReleased.complete(null);
        Awaitility.await().untilAsserted(() -> assertThat(previous.getOngoingTxnCount()).isZero());
        release.complete(null);
        tb.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);

        assertThat(tb.isTxnAborted(txnId, position)).isTrue();
        verify(previousStore, never()).putAbortedTxn(any(), any(), anyLong(), anyLong());
        verify(previousStore, never()).deleteOpsAtVersion(any());
    }

    @DataProvider
    public Object[][] recoveryReads() {
        return new Object[][]{{RecoveryRead.OP_RECORDS}, {RecoveryRead.HEADER}, {RecoveryRead.ABORTED_RECORDS}};
    }

    /**
     * A previous owner that hasn't noticed the takeover applies the outcome of a transaction that the new owner
     * recovered as open, so the coordinator finds no operation records to announce it for, and deletes the header.
     * The new owner looks at the transaction again when another one ends.
     */
    @Test(dataProvider = "outcomes")
    public void outcomeAppliedByPreviousOwnerAfterRecovery(TxnState outcome) throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        txnStore.appendOp(key, new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        assertThat(tb.getOngoingTxnCount()).isOne();

        applyAsPreviousOwner(key, outcome);
        txnStore.deleteHeader(key, txnStore.getHeader(key).get().orElseThrow().version()).get();
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(new TxnID(1, 2)), TxnState.COMMITTED)).get();

        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isZero());
        assertThat(tb.isTxnAborted(txnId, PositionFactory.create(10, 0))).isEqualTo(outcome == TxnState.ABORTED);
        assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getLastConfirmedEntry());
    }

    /** The recovery reads the header as open, and the previous owner stores the outcome before the next read. */
    @Test(dataProvider = "outcomesWithAndWithoutHeader")
    public void outcomeStoredAfterRecoveryReadTheOpenHeader(TxnState outcome, boolean headerDeleted)
            throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        txnStore.appendOp(key, new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletableFuture<Void> reached = new CompletableFuture<>();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic,
                holdRecoveryRead(RecoveryRead.ABORTED_RECORDS, key, reached, release));
        reached.get(10, TimeUnit.SECONDS);

        applyAsPreviousOwner(key, outcome);
        if (outcome == TxnState.COMMITTED) {
            commitTxn(txnId);
        } else {
            abortTxn(txnId);
        }
        if (headerDeleted) {
            txnStore.deleteHeader(key, txnStore.getHeader(key).get().orElseThrow().version()).get();
        }
        release.complete(null);
        tb.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);

        assertThat(tb.isTxnAborted(txnId, PositionFactory.create(10, 0))).isEqualTo(outcome == TxnState.ABORTED);
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isZero());
        assertThat(tb.isTxnAborted(txnId, PositionFactory.create(10, 0))).isEqualTo(outcome == TxnState.ABORTED);
        assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getLastConfirmedEntry());
    }

    @DataProvider
    public Object[][] outcomesWithAndWithoutHeader() {
        return new Object[][]{{TxnState.COMMITTED, false}, {TxnState.COMMITTED, true},
                {TxnState.ABORTED, false}, {TxnState.ABORTED, true}};
    }

    private void applyAsPreviousOwner(String key, TxnState outcome) throws Exception {
        if (outcome == TxnState.ABORTED) {
            txnStore.putAbortedTxn(SEGMENT, key, 10, 0).get();
        }
        deleteOpRecords(key);
    }

    /** The previous owner stores a newer watermark after the recovery read it. */
    @Test
    public void watermarkStoredByPreviousOwnerDuringRecoveryIsNotLowered() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        txnStore.appendOp(TxnIds.toKey(txnId), new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        long version = txnStore.casSegmentWatermark(SEGMENT, new SegmentWatermark(10, 1), Optional.of(-1L)).get()
                .getVersion();
        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletableFuture<Void> reached = new CompletableFuture<>();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic,
                holdRecoveryRead(RecoveryRead.OP_RECORDS, TxnIds.toKey(txnId), reached, release));
        reached.get(10, TimeUnit.SECONDS);
        txnStore.casSegmentWatermark(SEGMENT, new SegmentWatermark(10, 5), Optional.of(version)).get();
        release.complete(null);
        tb.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);
        assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.create(10, 1));

        when(ledger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(10, 6));
        endAndPublishEvent(txnId, TxnState.COMMITTED);
        Awaitility.await().untilAsserted(() ->
                assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.create(10, 6)));
        assertThat(txnStore.getSegmentWatermark(SEGMENT).get().orElseThrow().value().entryId())
                .isGreaterThanOrEqualTo(5);
        // The write with the outdated version failed, and the next one has the current version
        publish(tb, 7);
        Awaitility.await().untilAsserted(() -> assertThat(txnStore.getSegmentWatermark(SEGMENT).get())
                .hasValueSatisfying(v -> assertThat(v.value()).isEqualTo(new SegmentWatermark(10, 7))));
    }

    @Test(dataProvider = "recoveryReads")
    public void failedReadFailsTheRecovery(RecoveryRead failedRead) throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        txnStore.appendOp(TxnIds.toKey(txnId), new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, holdRecoveryRead(failedRead,
                TxnIds.toKey(txnId), new CompletableFuture<>(),
                CompletableFuture.failedFuture(new MetadataStoreException("injected"))));

        assertThatThrownBy(() -> tb.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS))
                .hasRootCauseMessage("injected");
        assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.EARLIEST);
    }

    @Test
    public void failedReadOfOperationsOfTxnWithoutHeaderFailsTheRecovery() throws Exception {
        String key = TxnIds.toKey(new TxnID(1, 1));
        txnStore.appendOp(key, new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        TxnMetadataStore failing = spy(txnStore);
        doReturn(CompletableFuture.failedFuture(new MetadataStoreException("injected")))
                .when(failing).listOpsByTxn(any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, failing);

        assertThatThrownBy(() -> tb.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS))
                .hasRootCauseMessage("injected");
    }

    /** A store in which one of the reads of a recovery waits. */
    private TxnMetadataStore holdRecoveryRead(RecoveryRead heldRead, String key, CompletableFuture<Void> reached,
                                              CompletableFuture<Void> release) {
        TxnMetadataStore held = spy(txnStore);
        switch (heldRead) {
            case OP_RECORDS -> doAnswer(inv -> {
                reached.complete(null);
                return release.thenCompose(__ -> txnStore.listWritesBySegment(SEGMENT, inv.getArgument(1)));
            }).when(held).listWritesBySegment(any(), any());
            case HEADER -> doAnswer(inv -> {
                reached.complete(null);
                return release.thenCompose(__ -> txnStore.getHeader(key));
            }).when(held).getHeader(any());
            case ABORTED_RECORDS -> doAnswer(inv -> {
                reached.complete(null);
                return release.thenCompose(__ -> txnStore.scanAbortedTxns(SEGMENT, inv.getArgument(1),
                        inv.getArgument(2), inv.getArgument(3)));
            }).when(held).scanAbortedTxns(any(), any(), any(), any());
            default -> throw new IllegalArgumentException(heldRead.toString());
        }
        return held;
    }

    /**
     * Both owners of a segment apply an abort, the previous one last. It doesn't know the new owner's entry: with its
     * position, the record would be pruned before that entry is trimmed.
     */
    @Test
    public void previousOwnerDoesNotLowerThePositionOfAnAbortedRecord() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        TxnMetadataStore previousStore = spy(txnStore);
        MetadataTransactionBuffer previous = new MetadataTransactionBuffer(topic, previousStore);
        previous.checkIfTBRecoverCompletely().get();
        assertThat(previous.appendBufferToTxn(txnId, 0, payload("a")).get().getLedgerId()).isEqualTo(10);
        CompletableFuture<Void> release = new CompletableFuture<>();
        doAnswer(inv -> release.thenCompose(__ -> txnStore.getHeader(key))).when(previousStore).getHeader(key);
        ManagedLedger newLedger = mockManagedLedger();
        doAnswer(inv -> {
            AsyncCallbacks.AddEntryCallback cb = inv.getArgument(1);
            cb.addComplete(PositionFactory.create(11, 0), inv.getArgument(0), inv.getArgument(2));
            return null;
        }).when(newLedger).asyncAddEntry(any(ByteBuf.class), any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(mockTopic(SEGMENT, newLedger), txnStore);
        tb.checkIfTBRecoverCompletely().get();
        tb.appendBufferToTxn(txnId, 1, payload("b")).get();
        abortTxn(txnId);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(key, TxnState.ABORTED)).get();
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).isEmpty());
        assertThat(txnStore.getAbortedTxn(SEGMENT, key).get().orElseThrow().value())
                .isEqualTo(new AbortedTxnRecord(11, 0));

        release.complete(null);
        // Its last step, after the record: the new owner has stored the watermark, so its own write fails, and it
        // reads the watermark again
        verify(previousStore, timeout(10_000).times(2)).getSegmentWatermark(SEGMENT);

        assertThat(txnStore.getAbortedTxn(SEGMENT, key).get().orElseThrow().value())
                .isEqualTo(new AbortedTxnRecord(11, 0));
    }

    /** The record of a previous owner is what tells the outcome once the header is gone. */
    @Test
    public void abortedRecordOfTxnThatIsOpenHereIsNotPruned() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        Position position = tb.appendBufferToTxn(txnId, 0, payload("a")).get();
        txnStore.putAbortedTxn(SEGMENT, key, 5, 0).get();
        deleteOpRecords(key);
        when(ledger.getFirstPosition()).thenReturn(PositionFactory.create(10, 0));

        tb.pruneTrimmedAbortedTxns().get();
        txnStore.deleteHeader(key, txnStore.getHeader(key).get().orElseThrow().version()).get();
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(new TxnID(1, 2)), TxnState.COMMITTED)).get();

        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isZero());
        assertThat(tb.isTxnAborted(txnId, position)).isTrue();
    }

    /** The abort is stored once the entry on its way is done, with a higher position than the previous owner's. */
    @Test
    public void abortedRecordIsNotPrunedWhileTheAbortWaitsForAnEntry() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        List<AsyncCallbacks.AddEntryCallback> submitted = holdLedgerAppends();
        appendAndAwaitSubmission(tb, txnId, new ArrayList<>(), submitted);
        endAndPublishEvent(txnId, TxnState.ABORTED);
        Awaitility.await().untilAsserted(() -> assertThat(tb.getAbortedTxnCount()).isOne());
        txnStore.putAbortedTxn(SEGMENT, key, 5, 0).get();
        when(ledger.getFirstPosition()).thenReturn(PositionFactory.create(10, 0));

        tb.pruneTrimmedAbortedTxns().get();

        assertThat(tb.isTxnAborted(txnId, PositionFactory.create(10, 21))).isTrue();
        confirm(submitted.get(0), 21);
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOf(txnId)).isZero());
        assertThat(txnStore.getAbortedTxn(SEGMENT, key).get().orElseThrow().value())
                .isEqualTo(new AbortedTxnRecord(10, 21));
        when(ledger.getFirstPosition()).thenReturn(PositionFactory.create(11, 0));
        tb.pruneTrimmedAbortedTxns().get();
        assertThat(txnStore.getAbortedTxn(SEGMENT, key).get()).isEmpty();
        assertThat(tb.isTxnAborted(txnId, PositionFactory.create(10, 21))).isFalse();
    }

    /**
     * The abort is applied, a message is refused, and then another lookup finds the abort too. It must not store the
     * abort with a lower position, and must not delete the operation records: after a crash, nothing else would tell
     * the next owner that the append in progress was aborted.
     */
    @Test
    public void laterLookupDoesNotStoreTheAbortWhileItWaitsForAnEntry() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        TxnMetadataStore spyStore = spy(txnStore);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);
        tb.checkIfTBRecoverCompletely().get();
        when(ledger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(5, 0));
        List<AsyncCallbacks.AddEntryCallback> submitted = holdLedgerAppends();
        appendAndAwaitSubmission(tb, txnId, new ArrayList<>(), submitted);
        verify(spyStore, timeout(10_000).times(2)).getHeader(key);
        // A reconcile and the check of the holding txn read the header while the txn is open here
        List<CompletableFuture<Void>> reads = Collections.synchronizedList(new ArrayList<>());
        doAnswer(inv -> {
            CompletableFuture<Void> release = new CompletableFuture<>();
            reads.add(release);
            return release.thenCompose(__ -> txnStore.getHeader(key));
        }).when(spyStore).getHeader(key);
        endAndPublishEvent(txnId, TxnState.ABORTED);
        Awaitility.await().untilAsserted(() -> assertThat(reads).hasSize(1));
        tb.checkHoldingTxn();
        tb.checkHoldingTxn();
        Awaitility.await().untilAsserted(() -> assertThat(reads).hasSize(2));
        doAnswer(inv -> txnStore.getHeader(key)).when(spyStore).getHeader(key);
        // The first apply waits for the entry. The second one comes after it, and after a refused append.
        reads.get(0).complete(null);
        Awaitility.await().untilAsserted(() -> assertThat(tb.isTxnAborted(txnId, null)).isTrue());
        assertThat(tb.appendBufferToTxn(txnId, 1, payload("b"))).failsWithin(Duration.ofSeconds(10));
        reads.get(1).complete(null);
        // Applied after it
        TxnID later = new TxnID(1, 2);
        createOpenHeader(later);
        appendAndAwaitSubmission(tb, later, new ArrayList<>(), submitted);
        endAndPublishEvent(later, TxnState.COMMITTED);
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(TxnIds.toKey(later))).isEmpty());
        assertThat(txnStore.getAbortedTxn(SEGMENT, key).get()).isEmpty();
        assertThat(opRecords(key)).isNotEmpty();
        when(ledger.getFirstPosition()).thenReturn(PositionFactory.create(10, 0));

        tb.pruneTrimmedAbortedTxns().get();

        assertThat(tb.isTxnAborted(txnId, PositionFactory.create(10, 21))).isTrue();
        confirm(submitted.get(0), 21);
        Awaitility.await().untilAsserted(() -> assertThat(txnStore.getAbortedTxn(SEGMENT, key).get().orElseThrow()
                .value()).isEqualTo(new AbortedTxnRecord(10, 21)));
        // Released after the last apply
        when(ledger.getFirstPosition()).thenReturn(PositionFactory.create(11, 0));
        Awaitility.await().untilAsserted(() -> {
            tb.pruneTrimmedAbortedTxns().get();
            assertThat(txnStore.getAbortedTxn(SEGMENT, key).get()).isEmpty();
        });
        assertThat(tb.isTxnAborted(txnId, PositionFactory.create(10, 21))).isFalse();
    }

    @Test
    public void abortedRecordRaisedDuringTheSweepIsNotPruned() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        txnStore.putAbortedTxn(SEGMENT, key, 5, 0).get();
        TxnMetadataStore spyStore = spy(txnStore);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);
        tb.checkIfTBRecoverCompletely().get();
        when(ledger.getFirstPosition()).thenReturn(PositionFactory.create(10, 0));
        doAnswer(inv -> txnStore.scanAbortedTxns(inv.getArgument(0), inv.getArgument(1), inv.getArgument(2),
                inv.getArgument(3)).thenCompose(__ -> txnStore.putAbortedTxn(SEGMENT, key, 11, 0))
                .thenApply(__ -> null))
                .when(spyStore).scanAbortedTxns(any(), any(), any(), any());

        tb.pruneTrimmedAbortedTxns().get();

        assertThat(txnStore.getAbortedTxn(SEGMENT, key).get().orElseThrow().value())
                .isEqualTo(new AbortedTxnRecord(11, 0));
        assertThat(tb.isTxnAborted(txnId, PositionFactory.create(11, 0))).isTrue();
    }

    /** The txn has ended, but its op records and the previous owner's lower position were left behind. */
    @Test
    public void abortedRecordIsNotPrunedWhileTheRecoveredAbortIsNotStored() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        txnStore.appendOp(key, new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        abortTxn(txnId);
        txnStore.putAbortedTxn(SEGMENT, key, 5, 0).get();
        when(ledger.getFirstPosition()).thenReturn(PositionFactory.create(10, 0));
        when(ledger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(10, 1));
        TxnMetadataStore spyStore = spy(txnStore);
        CompletableFuture<Void> release = new CompletableFuture<>();
        doAnswer(inv -> release.thenCompose(__ -> txnStore.putAbortedTxn(SEGMENT, key, inv.getArgument(2),
                inv.getArgument(3)))).when(spyStore).putAbortedTxn(any(), any(), anyLong(), anyLong());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);
        tb.checkIfTBRecoverCompletely().get();
        verify(spyStore, timeout(10_000)).putAbortedTxn(any(), any(), anyLong(), anyLong());

        tb.pruneTrimmedAbortedTxns().get();

        assertThat(txnStore.getAbortedTxn(SEGMENT, key).get()).isPresent();
        assertThat(tb.isTxnAborted(txnId, PositionFactory.create(10, 1))).isTrue();
        release.complete(null);
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).isEmpty());
        assertThat(txnStore.getAbortedTxn(SEGMENT, key).get().orElseThrow().value())
                .isEqualTo(new AbortedTxnRecord(10, 1));
    }

    /** The result of the delete gets to the buffer only after the txn was aborted here, and its record stored. */
    @Test
    public void abortStoredBeforeTheResultOfThePruningStaysAborted() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        txnStore.putAbortedTxn(SEGMENT, key, 5, 0).get();
        when(ledger.getFirstPosition()).thenReturn(PositionFactory.create(10, 0));
        TxnMetadataStore spyStore = spy(txnStore);
        CompletableFuture<Void> release = new CompletableFuture<>();
        doAnswer(inv -> txnStore.deleteAbortedTxn(SEGMENT, key, inv.getArgument(2)).thenCompose(__ -> release))
                .when(spyStore).deleteAbortedTxn(any(), any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);
        tb.checkIfTBRecoverCompletely().get();
        CompletableFuture<Void> pruning = tb.pruneTrimmedAbortedTxns();
        Awaitility.await().untilAsserted(() -> assertThat(txnStore.getAbortedTxn(SEGMENT, key).get()).isEmpty());
        Position position = tb.appendBufferToTxn(txnId, 0, payload("a")).get();
        endAndPublishEvent(txnId, TxnState.ABORTED);
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).isEmpty());
        assertThat(pruning).isNotDone();

        release.complete(null);
        pruning.get();

        assertThat(tb.isTxnAborted(txnId, position)).isTrue();
        assertThat(txnStore.getAbortedTxn(SEGMENT, key).get().orElseThrow().value())
                .isEqualTo(new AbortedTxnRecord(position.getLedgerId(), position.getEntryId()));
    }

    @DataProvider
    public Object[][] endsBeforeFirstOpRecord() {
        // The outcome, and whether the coordinator has deleted the header as well
        return new Object[][]{{TxnState.COMMITTED, false}, {TxnState.ABORTED, false}, {TxnState.ABORTED, true}};
    }

    /** The coordinator finds no op record of the segment then, so it doesn't announce the outcome. */
    @Test(dataProvider = "endsBeforeFirstOpRecord")
    public void txnEndedBeforeItsFirstOpRecordIsResolved(TxnState outcome, boolean headerDeleted) throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        CompletableFuture<Void> release = new CompletableFuture<>();
        TxnMetadataStore held = spy(txnStore);
        doAnswer(inv -> release.thenCompose(__ -> txnStore.appendOp(key, inv.getArgument(1))))
                .when(held).appendOp(any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, held);
        tb.checkIfTBRecoverCompletely().get();
        CompletableFuture<Position> appended = tb.appendBufferToTxn(txnId, 0, payload("a"));
        verify(held, timeout(10_000)).appendOp(any(), any());
        if (outcome == TxnState.COMMITTED) {
            commitTxn(txnId);
        } else {
            abortTxn(txnId);
        }
        if (headerDeleted) {
            txnStore.deleteHeader(key, txnStore.getHeader(key).get().orElseThrow().version()).get();
        }

        release.complete(null);
        Position position = appended.get();
        publish(tb, 20);

        Awaitility.await().untilAsserted(() -> {
            assertThat(tb.getOngoingTxnCount()).isZero();
            assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.create(10, 20));
            assertThat(opRecords(key)).isEmpty();
        });
        assertThat(tb.isTxnAborted(txnId, position)).isEqualTo(outcome == TxnState.ABORTED);
    }

    @Test
    public void headerIsReadAgainOnlyAfterTheFirstOpRecord() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        TxnMetadataStore spyStore = spy(txnStore);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);
        tb.checkIfTBRecoverCompletely().get();

        for (int i = 0; i < 3; i++) {
            tb.appendBufferToTxn(txnId, i, payload("a")).get();
        }

        verify(spyStore, timeout(10_000).times(2)).getHeader(TxnIds.toKey(txnId));
        assertThat(tb.getOngoingTxnCount()).isOne();
    }

    @Test
    public void failedReadAfterTheFirstOpRecordIsRepeatedByTheNextAppend() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        TxnMetadataStore spyStore = spy(txnStore);
        doCallRealMethod().doReturn(CompletableFuture.failedFuture(new MetadataStoreException("injected")))
                .doCallRealMethod().when(spyStore).getHeader(key);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);
        tb.checkIfTBRecoverCompletely().get();
        tb.appendBufferToTxn(txnId, 0, payload("a")).get();
        verify(spyStore, timeout(10_000).times(2)).getHeader(key);
        // Not announced: only the read after an append can find it
        abortTxn(txnId);

        Awaitility.await().untilAsserted(() -> {
            tb.appendBufferToTxn(txnId, 1, payload("b")).exceptionally(ex -> null).get();
            assertThat(tb.getOngoingTxnCount()).isZero();
        });
        assertThat(tb.isTxnAborted(txnId, PositionFactory.create(10, 1))).isTrue();
    }

    /** Nothing else would delete the record, and the coordinator keeps the header as long as there is one. */
    @Test
    public void opRecordWrittenAfterTheOutcomeWasAppliedIsDeleted() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        CompletableFuture<Void> release = new CompletableFuture<>();
        TxnMetadataStore held = spy(txnStore);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, held);
        tb.checkIfTBRecoverCompletely().get();
        tb.appendBufferToTxn(txnId, 0, payload("a")).get();
        CompletableFuture<Stat> written = new CompletableFuture<>();
        doAnswer(inv -> release.thenCompose(__ -> txnStore.appendOp(key, inv.getArgument(1)))
                .whenComplete((stat, ex) -> written.complete(stat))).when(held).appendOp(any(), any());
        CompletableFuture<Position> late = tb.appendBufferToTxn(txnId, 1, payload("b"));
        abortTxn(txnId);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(key, TxnState.ABORTED)).get();
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).isEmpty());

        release.complete(null);

        assertThatThrownBy(late::get).hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
        assertThat(written.get()).as("the late op record").isNotNull();
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).isEmpty());
    }

    /** Two appends wait for the abort, one with its op record written before it, and one with it written after it. */
    @Test
    public void opRecordsOfRefusedAppendsAreDeletedOnce() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        CompletableFuture<Void> release = new CompletableFuture<>();
        TxnMetadataStore held = holdingFirstOpRecordWrite(release);
        List<OpRecord> deleted = Collections.synchronizedList(new ArrayList<>());
        doAnswer(inv -> {
            deleted.addAll(inv.getArgument(0));
            return inv.callRealMethod();
        }).when(held).deleteOpsAtVersion(any());
        MetadataTransactionBuffer tb = newBuffer(held);
        CompletableFuture<Position> first = tb.appendBufferToTxn(txnId, 0, payload("a"));
        CompletableFuture<Position> second = tb.appendBufferToTxn(txnId, 1, payload("b"));
        assertThat(opRecords(key)).hasSize(2);

        endAndPublishEvent(txnId, TxnState.ABORTED);
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).hasSize(1));
        release.complete(null);

        assertThatThrownBy(first::get).hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
        assertThatThrownBy(second::get).hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).isEmpty());
        assertThat(deleted).hasSize(2).doesNotHaveDuplicates();
    }

    @DataProvider
    public Object[][] writtenBeforeOrAfterTheNextLoad() {
        return new Object[][]{{true}, {false}};
    }

    /**
     * The write of an op record completes after the buffer was closed. If the next owner has found the record, it needs
     * it to be told the outcome. Otherwise the record stays, and the header with it, until the segment is loaded again.
     *
     * <p>The closed buffer must not delete it, although its append is refused. An abort may then not be announced to
     * the next owner, and the header be deleted. The next owner's check of the open txn finds nothing and takes it for
     * committed. If it has accepted another append of the txn meanwhile, that entry of an aborted txn gets readable.
     */
    @Test(dataProvider = "writtenBeforeOrAfterTheNextLoad")
    public void closedBufferLeavesItsLateOpRecord(boolean foundByNextOwner) throws Exception {
        @Cleanup("close")
        TransactionCoordinatorV5 coordinator = startCoordinatorWithoutRetention();
        TxnID txnId = coordinator.newTransaction(TransactionCoordinatorID.get(0), 60_000, null).get();
        String key = TxnIds.toKey(txnId);
        CompletableFuture<Void> release = new CompletableFuture<>();
        TxnMetadataStore held = spy(txnStore);
        doAnswer(inv -> foundByNextOwner
                ? txnStore.appendOp(key, inv.getArgument(1)).thenCombine(release, (stat, __) -> stat)
                : release.thenCompose(__ -> txnStore.appendOp(key, inv.getArgument(1))))
                .when(held).appendOp(any(), any());
        MetadataTransactionBuffer closed = newBuffer(held);
        CompletableFuture<Position> late = closed.appendBufferToTxn(txnId, 0, payload("a"));
        closed.closeAsync().get();
        MetadataTransactionBuffer next = newBuffer(txnStore);
        assertThat(next.isTxnOngoing(txnId)).isEqualTo(foundByNextOwner);

        release.complete(null);
        assertThatThrownBy(late::get)
                .hasCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class);
        verify(held, never()).deleteOpsAtVersion(any());
        assertThat(opRecords(key)).hasSize(1);
        coordinator.endTransaction(txnId, TxnAction.ABORT_VALUE).get();

        if (!foundByNextOwner) {
            // Longer than two cleanups of the coordinator
            Awaitility.await().during(Duration.ofMillis(2500)).untilAsserted(() -> {
                assertThat(opRecords(key)).hasSize(1);
                assertThat(txnStore.getHeader(key).get()).isPresent();
            });
            assertThat(next.getMaxReadPosition()).isEqualTo(ledger.getLastConfirmedEntry());
            next.closeAsync().get();
            next = newBuffer(txnStore);
        }
        Awaitility.await().untilAsserted(() -> {
            assertThat(opRecords(key)).isEmpty();
            assertThat(txnStore.getHeader(key).get()).isEmpty();
        });
        assertThat(next.isTxnOngoing(txnId)).isFalse();
        assertThat(next.getMaxReadPosition()).isEqualTo(ledger.getLastConfirmedEntry());
        verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), any(), any());
    }

    /** Its cleanup runs every second and deletes the header of an ended txn as soon as there is no op record of it. */
    private TransactionCoordinatorV5 startCoordinatorWithoutRetention() {
        ServiceConfiguration config = new ServiceConfiguration();
        config.setTransactionCoordinatorScalableTopicsParallelism(1);
        config.setTransactionCoordinatorScalableTopicsGcRetentionSeconds(0);
        config.setTransactionCoordinatorScalableTopicsGcIntervalSeconds(1);
        MetadataStoreExtended extendedStore = (MetadataStoreExtended) store;
        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getConfiguration()).thenReturn(config);
        when(pulsar.getLocalMetadataStore()).thenReturn(extendedStore);
        when(pulsar.getCoordinationService()).thenReturn(new CoordinationServiceImpl(extendedStore));
        when(pulsar.getBrokerId()).thenReturn("broker:8080");
        when(pulsar.getBrokerServiceUrl()).thenReturn("pulsar://broker:6650");
        when(pulsar.getSafeWebServiceAddress()).thenReturn("http://broker:8080");
        TransactionCoordinatorV5 coordinator = new TransactionCoordinatorV5(pulsar);
        coordinator.start();
        Awaitility.await().until(() -> coordinator.isLeaderFor(0));
        return coordinator;
    }

    @Test
    public void opRecordsStayUntilTheAbortIsStored() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        TxnMetadataStore failing = spy(txnStore);
        doReturn(FutureUtil.failedFuture(new MetadataStoreException("not connected")))
                .when(failing).putAbortedTxn(any(), any(), anyLong(), anyLong());
        MetadataTransactionBuffer tb = newBuffer(failing);
        Position position = tb.appendBufferToTxn(txnId, 0, payload("a")).get();
        endAndPublishEvent(txnId, TxnState.ABORTED);
        verify(failing, timeout(10_000)).putAbortedTxn(any(), any(), anyLong(), anyLong());
        // Stored by a later turn, or by the same one
        TxnID other = new TxnID(1, 2);
        createOpenHeader(other);
        tb.appendBufferToTxn(other, 0, payload("b")).get();
        endAndPublishEvent(other, TxnState.COMMITTED);
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOf(other)).isZero());
        assertThat(opRecords(key)).hasSize(1);
        tb.closeAsync().get();

        MetadataTransactionBuffer reloaded = newBuffer(txnStore);

        assertThat(reloaded.isTxnAborted(txnId, position)).isTrue();
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).isEmpty());
        assertThat(txnStore.getAbortedTxn(SEGMENT, key).get()).isPresent();
    }

    /** One that is missing is reported as a sign of another owner. */
    @Test(dataProvider = "outcomes")
    public void singleOwnerFindsAllOpRecordsThatItDeletes(TxnState outcome) throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        MetadataTransactionBuffer previous = newBuffer(txnStore);
        previous.appendBufferToTxn(txnId, 0, payload("a")).get();
        previous.closeAsync().get();
        TxnMetadataStore spyStore = spy(txnStore);
        CompletableFuture<Integer> notFound = new CompletableFuture<>();
        doAnswer(inv -> {
            assertThat((List<?>) inv.getArgument(0)).hasSize(3);
            CompletableFuture<Integer> deleted = txnStore.deleteOpsAtVersion(inv.getArgument(0));
            deleted.thenAccept(notFound::complete);
            return deleted;
        }).when(spyStore).deleteOpsAtVersion(any());
        MetadataTransactionBuffer tb = newBuffer(spyStore);
        tb.appendBufferToTxn(txnId, 1, payload("b")).get();
        tb.appendBufferToTxn(txnId, 2, payload("c")).get();

        endAndPublishEvent(txnId, outcome);

        assertThat(notFound.get(10, TimeUnit.SECONDS)).isZero();
    }

    /** The write is reported as failed, so the buffer doesn't know the record. The next load of the segment does. */
    @Test
    public void opRecordStoredByAFailedWriteIsDeletedAfterTheNextLoad() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        TxnMetadataStore failing = spy(txnStore);
        doAnswer(inv -> ((CompletableFuture<?>) inv.callRealMethod()).thenCompose(__ ->
                FutureUtil.failedFuture(new MetadataStoreException("timeout")))).when(failing).appendOp(any(), any());
        MetadataTransactionBuffer failed = newBuffer(failing);
        assertThatThrownBy(() -> failed.appendBufferToTxn(txnId, 0, payload("a")).get());
        failed.closeAsync().get();
        assertThat(opRecords(key)).hasSize(1);

        MetadataTransactionBuffer tb = newBuffer(txnStore);
        tb.appendBufferToTxn(txnId, 0, payload("a")).get();
        assertThat(opRecords(key)).hasSize(2);
        endAndPublishEvent(txnId, TxnState.ABORTED);

        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).isEmpty());
    }

    /**
     * An append waits for the one of another txn when its own txn is aborted. A header read from before the abort then
     * gives the txn a second entry, which doesn't know the append's op record: that one is deleted already.
     */
    @Test
    public void appendFromBeforeTheEndIsRefusedWhenTheTxnHasAnotherEntry() throws Exception {
        TxnID blocking = new TxnID(1, 1);
        TxnID txnId = new TxnID(1, 2);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(blocking);
        createOpenHeader(txnId);
        CompletableFuture<Void> releaseQueue = new CompletableFuture<>();
        TxnMetadataStore held = holdingFirstOpRecordWrite(releaseQueue);
        var openHeader = txnStore.getHeader(key).get();
        CompletableFuture<Void> releaseOldRead = new CompletableFuture<>();
        CompletableFuture<Void> releaseLaterReads = new CompletableFuture<>();
        AtomicBoolean holdLaterReads = new AtomicBoolean();
        AtomicInteger reads = new AtomicInteger();
        MetadataTransactionBuffer tb = newBuffer(held);
        CompletableFuture<Position> blocked = tb.appendBufferToTxn(blocking, 0, payload("x"));
        // Until the second append has started its own read: it would find the entry in memory otherwise
        CompletableFuture<Void> releaseFirstRead = new CompletableFuture<>();
        doAnswer(inv -> {
            int read = reads.incrementAndGet();
            if (read == 1) {
                return releaseFirstRead.thenApply(__ -> openHeader);
            }
            if (read == 2) {
                return releaseOldRead.thenApply(__ -> openHeader);
            }
            return holdLaterReads.get() ? releaseLaterReads.thenCompose(__ -> txnStore.getHeader(key))
                    : txnStore.getHeader(key);
        }).when(held).getHeader(key);
        CompletableFuture<Position> beforeTheEnd = tb.appendBufferToTxn(txnId, 0, payload("a"));
        CompletableFuture<Position> withOldRead = tb.appendBufferToTxn(txnId, 1, payload("b"));
        releaseFirstRead.complete(null);
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).hasSize(1));
        endAndPublishEvent(txnId, TxnState.ABORTED);
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).isEmpty());

        holdLaterReads.set(true);
        releaseOldRead.complete(null);
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).hasSize(1));
        releaseQueue.complete(null);

        blocked.get();
        assertThatThrownBy(beforeTheEnd::get).hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
        Position late = withOldRead.get();
        releaseLaterReads.complete(null);
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).isEmpty());
        assertThat(tb.isTxnAborted(txnId, late)).isTrue();
        assertThat(txnStore.getAbortedTxn(SEGMENT, key).get().orElseThrow().value())
                .isEqualTo(new AbortedTxnRecord(late.getLedgerId(), late.getEntryId()));
    }

    @Test
    public void recoveryDiscoveredTxnWithoutHeader_isAborted() throws Exception {
        // The op record is still there, so it was written after the coordinator deleted the header.
        TxnID txnId = new TxnID(1, 1);
        txnStore.appendOp(TxnIds.toKey(txnId), new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        assertThat(tb.isTxnAborted(txnId, PositionFactory.create(10, 0))).isTrue();
    }

    @Test
    public void recoveryDiscoveredOpenTxn_pinsAtWatermark() throws Exception {
        // /txn/op records exist for an open txn (broker was processing publishes for txn T;
        // T's resolution hadn't yet completed; watermark was persisted at 5:0 before the crash).
        // On restart the TB pins maxReadPosition at the persisted watermark — it doesn't know
        // T's real positions and must not expose any segment data above the watermark until T
        // resolves.

        TxnID openTxn = new TxnID(1, 1);
        createOpenHeader(openTxn);
        // Position values in the legacy /txn/op format are no longer read by recovery; only the
        // existence of the record matters (it tells recovery this txn is involved on this segment).
        txnStore.appendOp(TxnIds.toKey(openTxn),
                new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        // An OPEN txn whose only op record is on a *different* segment must not be recovered here.
        TxnID otherSegmentTxn = new TxnID(2, 2);
        createOpenHeader(otherSegmentTxn);
        txnStore.appendOp(TxnIds.toKey(otherSegmentTxn),
                new TxnOp(TxnOpKind.WRITE, "segment://public/default/topic/0000-ffff-1",
                        null, 0L, 0L, null)).get();
        txnStore.casSegmentWatermark(SEGMENT,
                new org.apache.pulsar.broker.transaction.metadata.SegmentWatermark(5, 0),
                Optional.of(-1L)).get();

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.create(5, 0));
        // Only the same-segment txn is tracked; the other-segment op record isn't recovered here.
        assertThat(tb.getOngoingTxnCount()).isOne();
        // An OPEN recovery-discovered txn is not in the aborted set.
        assertThat(tb.isTxnAborted(openTxn, PositionFactory.create(5, 0))).isFalse();
    }

    @DataProvider
    public Object[][] recoveredTxns() {
        return new Object[][] {{TxnState.COMMITTED, true}, {TxnState.COMMITTED, false}, {TxnState.ABORTED, true},
                {TxnState.ABORTED, false}};
    }

    @Test(dataProvider = "recoveredTxns")
    public void recoveryWithoutWatermark_storesNoneBeforeTheOpenTxnEnds(TxnState otherOutcome,
                                                                        boolean openTxnFoundLast) throws Exception {
        // Recovery finds an open txn and a terminal one whose op record is left, and no watermark, in either order.
        // Applying the outcome of the terminal one must not store a watermark that covers the open txn's data.
        TxnID openTxn = new TxnID(1, 1);
        TxnID otherTxn = new TxnID(1, 2);
        for (TxnID txn : new TxnID[] {openTxn, otherTxn}) {
            createOpenHeader(txn);
            txnStore.appendOp(TxnIds.toKey(txn), new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        }
        if (otherOutcome == TxnState.COMMITTED) {
            commitTxn(otherTxn);
        } else {
            abortTxn(otherTxn);
        }
        TxnMetadataStore spyStore = spy(txnStore);
        CompletableFuture<Optional<Versioned<TxnHeader>>> openHeader = new CompletableFuture<>();
        CompletableFuture<Optional<Versioned<TxnHeader>>> otherHeader = new CompletableFuture<>();
        doReturn(openHeader).when(spyStore).getHeader(TxnIds.toKey(openTxn));
        doReturn(otherHeader).when(spyStore).getHeader(TxnIds.toKey(otherTxn));

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);
        // With the recovery waiting for both headers, completing one processes it before this continues
        Awaitility.await().untilAsserted(() -> {
            assertThat(openHeader.getNumberOfDependents()).isPositive();
            assertThat(otherHeader.getNumberOfDependents()).isPositive();
        });
        if (openTxnFoundLast) {
            otherHeader.complete(txnStore.getHeader(TxnIds.toKey(otherTxn)).get());
        } else {
            openHeader.complete(txnStore.getHeader(TxnIds.toKey(openTxn)).get());
        }
        assertThat(tb.checkIfTBRecoverCompletely()).isNotDone();
        assertThat(tb.getMaxReadPosition()).as("during the recovery").isEqualTo(PositionFactory.EARLIEST);
        if (openTxnFoundLast) {
            openHeader.complete(txnStore.getHeader(TxnIds.toKey(openTxn)).get());
        } else {
            otherHeader.complete(txnStore.getHeader(TxnIds.toKey(otherTxn)).get());
        }
        tb.checkIfTBRecoverCompletely().get();

        assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.EARLIEST);
        assertThat(tb.isTxnAborted(otherTxn, PositionFactory.create(10, 0)))
                .isEqualTo(otherOutcome == TxnState.ABORTED);
        // The outcome of the other txn is applied, and a plain publish doesn't store a watermark either
        publish(tb, 1);
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isEqualTo(1));
        verify(spyStore, never()).casSegmentWatermark(any(), any(), any());

        // The next load finds the same
        MetadataTransactionBuffer reloaded = new MetadataTransactionBuffer(topic, txnStore);
        reloaded.checkIfTBRecoverCompletely().get();
        assertThat(reloaded.getMaxReadPosition()).isEqualTo(PositionFactory.EARLIEST);
        commitTxn(openTxn);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(openTxn), TxnState.COMMITTED)).get();
        Awaitility.await().untilAsserted(() ->
                assertThat(reloaded.getMaxReadPosition()).isEqualTo(PositionFactory.create(10, 1)));
        Awaitility.await().untilAsserted(() -> assertThat(txnStore.getSegmentWatermark(SEGMENT).get())
                .hasValueSatisfying(v -> assertThat(v.value()).isEqualTo(new SegmentWatermark(10, 1))));
    }

    @DataProvider
    public Object[][] outcomes() {
        return new Object[][] {{TxnState.COMMITTED}, {TxnState.ABORTED}};
    }

    @Test(dataProvider = "outcomes")
    public void outcomeDeliveredDuringTheRecovery_isAppliedWithoutAPublish(TxnState outcome) throws Exception {
        TxnID openTxn = new TxnID(1, 1);
        TxnID endingTxn = new TxnID(1, 2);
        for (TxnID txn : new TxnID[] {openTxn, endingTxn}) {
            createOpenHeader(txn);
            txnStore.appendOp(TxnIds.toKey(txn), new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        }
        TxnMetadataStore spyStore = spy(txnStore);
        AtomicInteger events = new AtomicInteger();
        doAnswer(inv -> {
            Consumer<String> listener = inv.getArgument(1);
            return txnStore.subscribeSegmentEvents(inv.getArgument(0), path -> {
                listener.accept(path);
                events.incrementAndGet();
            });
        }).when(spyStore).subscribeSegmentEvents(any(), any());
        CompletableFuture<Optional<Versioned<TxnHeader>>> held = new CompletableFuture<>();
        doReturn(held).doCallRealMethod().when(spyStore).getHeader(TxnIds.toKey(openTxn));
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);
        // The recovery finds the ending transaction open
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isOne());

        endAndPublishEvent(endingTxn, outcome);
        Awaitility.await().untilAsserted(() -> assertThat(events).hasValue(1));
        assertThat(tb.getOngoingTxnCount()).as("open transactions during the recovery").isOne();
        held.complete(txnStore.getHeader(TxnIds.toKey(openTxn)).get());
        tb.checkIfTBRecoverCompletely().get();

        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isEqualTo(1));
        assertThat(tb.isTxnAborted(endingTxn, PositionFactory.create(10, 0))).isEqualTo(outcome == TxnState.ABORTED);
        assertThat(tb.getMaxReadPosition()).as("with one transaction still open").isEqualTo(PositionFactory.EARLIEST);
        endAndPublishEvent(openTxn, outcome);
        Awaitility.await().untilAsserted(() ->
                assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.create(10, 0)));
    }

    @Test
    public void nothingIsReadableUntilTheRecoveredStateIsComplete() throws Exception {
        txnStore.casSegmentWatermark(SEGMENT, new SegmentWatermark(5, 0), Optional.of(-1L)).get();
        TxnMetadataStore spyStore = spy(txnStore);
        CompletableFuture<Void> scanned = new CompletableFuture<>();
        doReturn(scanned).when(spyStore).scanAbortedTxns(any(), any(), any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);

        // The watermark has been read once the scan starts
        verify(spyStore, timeout(10_000)).scanAbortedTxns(any(), any(), any(), any());
        assertThat(tb.getMaxReadPosition()).as("during the recovery").isEqualTo(PositionFactory.EARLIEST);
        verify(topic, never()).updateLastDispatchablePosition(any());
        scanned.complete(null);
        tb.checkIfTBRecoverCompletely().get();

        assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.create(10, 0));
        // What the topic found below the earlier limit doesn't stay
        verify(topic).updateLastDispatchablePosition(null);
    }

    @Test(timeOut = 60_000)
    public void theTopicIsNotCalledWithTheLockHeld() throws Exception {
        // The topic takes its monitor, and reads the buffer's max read position with the monitor held. A buffer that
        // calls the topic with its own lock held deadlocks with that, so another thread has to get the position here.
        AtomicReference<MetadataTransactionBuffer> buffer = new AtomicReference<>();
        List<String> calls = Collections.synchronizedList(new ArrayList<>());
        List<String> blocked = Collections.synchronizedList(new ArrayList<>());
        Consumer<String> readFromAnotherThread = call -> {
            calls.add(call);
            try {
                CompletableFuture.supplyAsync(() -> buffer.get().getMaxReadPosition()).get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                blocked.add(call);
            }
        };
        when(topic.getMaxReadPositionCallBack()).thenReturn((from, to) -> readFromAnotherThread.accept("callback"));
        TxnID recovered = new TxnID(1, 1);
        createOpenHeader(recovered);
        txnStore.appendOp(TxnIds.toKey(recovered), new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        buffer.set(tb);
        tb.checkIfTBRecoverCompletely().get();
        doAnswer(inv -> {
            readFromAnotherThread.accept(inv.getArgument(0) == null ? "reset" : "publish");
            return null;
        }).when(topic).updateLastDispatchablePosition(any());

        endAndPublishEvent(recovered, TxnState.COMMITTED);
        Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(calls).containsExactly("callback", "reset"));
        Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(writeOpsOnSegment()).isZero());
        publish(tb, 1);

        assertThat(calls).containsExactly("callback", "reset", "callback", "publish");
        assertThat(blocked).as("calls of the topic with the buffer's lock held").isEmpty();
    }

    @DataProvider
    public Object[][] queuedAndRejectedAppends() {
        return new Object[][] {{true, true}, {true, false}, {false, true}, {false, false}};
    }

    @Test(dataProvider = "queuedAndRejectedAppends", timeOut = 60_000)
    public void appendsFailedByTheRejectionOfAnother_areReportedOnceInOrderWithoutTheLockHeld(
            boolean queuedAreTxn, boolean rejectedIsTxn) throws Exception {
        // When the ledger's executor rejects an append, the ledger fails the ones queued before it in the thread that
        // submits the rejected one, which holds the buffer's lock. The publisher's callback takes the topic's monitor.
        TxnID txn = new TxnID(1, 1);
        createOpenHeader(txn);
        List<String> reported = Collections.synchronizedList(new ArrayList<>());
        List<String> blocked = Collections.synchronizedList(new ArrayList<>());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        Consumer<String> report = append -> {
            reported.add(append);
            try {
                CompletableFuture.supplyAsync(tb::getMaxReadPosition).get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                blocked.add(append);
            }
        };
        int queuedAppends = 2;
        List<AsyncCallbacks.AddEntryCallback> queued = Collections.synchronizedList(new ArrayList<>());
        doAnswer(inv -> queueOrReject(queued, queuedAppends, inv.getArgument(1)))
                .when(ledger).asyncAddEntry(any(ByteBuf.class), any(), any());
        doAnswer(inv -> queueOrReject(queued, queuedAppends, inv.getArgument(2)))
                .when(ledger).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());

        for (int i = 1; i <= queuedAppends; i++) {
            String name = "queued " + i;
            if (queuedAreTxn) {
                tb.appendBufferToTxn(txn, i, payload(name)).whenComplete((__, ___) -> report.accept(name));
            } else {
                addPlainEntry(tb, name, report);
            }
            int submitted = i;
            Awaitility.await().untilAsserted(() -> assertThat(queued).hasSize(submitted));
        }
        if (rejectedIsTxn) {
            assertThat(tb.appendBufferToTxn(txn, 3, payload("rejected"))
                    .whenComplete((__, ___) -> report.accept("rejected"))).failsWithin(Duration.ofSeconds(20));
        } else {
            assertThatThrownBy(() -> addPlainEntry(tb, "rejected", report))
                    .isInstanceOf(RejectedExecutionException.class);
        }

        // A plain publish that is rejected itself is reported by the exception only
        assertThat(reported).containsExactlyElementsOf(rejectedIsTxn
                ? List.of("queued 1", "queued 2", "rejected") : List.of("queued 1", "queued 2"));
        assertThat(blocked).as("reported with the buffer's lock held").isEmpty();
    }

    private static Void queueOrReject(List<AsyncCallbacks.AddEntryCallback> queued, int limit,
                                      AsyncCallbacks.AddEntryCallback callback) {
        if (queued.size() < limit) {
            queued.add(callback);
            return null;
        }
        RejectedExecutionException rejection = new RejectedExecutionException("injected");
        queued.forEach(append -> append.addFailed(new ManagedLedgerException("rejected", rejection), null));
        throw rejection;
    }

    private void addPlainEntry(MetadataTransactionBuffer tb, String entry, Consumer<String> report) {
        tb.addEntryInPublishOrder(ledger, payload(entry), 1, new AsyncCallbacks.AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                report.accept(entry);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                report.accept(entry);
            }
        }, null);
    }

    @Test(timeOut = 60_000)
    public void watermarkStaysBelowAnOpenTxnWhoseAppendIsStillReturning() throws Exception {
        // While the append of the open txn's first entry is still in the call, a later txn's entry and a plain one go
        // to the ledger behind it, and the txn that recovery found ends.
        TxnID recovered = new TxnID(1, 1);
        TxnID open = new TxnID(1, 2);
        TxnID later = new TxnID(1, 3);
        for (TxnID txn : new TxnID[] {recovered, open, later}) {
            createOpenHeader(txn);
        }
        txnStore.appendOp(TxnIds.toKey(recovered), new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        // Completed when they return, for the append to go to the ledger within the call
        TxnMetadataStore inline = spy(txnStore);
        doAnswer(inv -> CompletableFuture.completedFuture(((CompletableFuture<?>) inv.callRealMethod()).get()))
                .when(inline).getHeader(any());
        doAnswer(inv -> CompletableFuture.completedFuture(((CompletableFuture<?>) inv.callRealMethod()).get()))
                .when(inline).appendOp(any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, inline);
        tb.checkIfTBRecoverCompletely().get();

        ByteBuf plain = payload("plain");
        AtomicBoolean first = new AtomicBoolean(true);
        AtomicReference<CompletableFuture<Position>> laterAppend = new AtomicReference<>();
        doAnswer(inv -> {
            AsyncCallbacks.AddEntryCallback callback = inv.getArgument(1);
            if (first.getAndSet(false)) {
                laterAppend.set(tb.appendBufferToTxn(later, 0, payload("later")));
                addPlainEntry(tb, plain);
            }
            Position position = PositionFactory.create(10, nextEntryId.getAndIncrement());
            when(ledger.getLastConfirmedEntry()).thenReturn(position);
            callback.addComplete(position, inv.getArgument(0), inv.getArgument(2));
            return null;
        }).when(ledger).asyncAddEntry(any(ByteBuf.class), any(), any());
        AtomicReference<Position> readableMeanwhile = new AtomicReference<>();
        doAnswer(inv -> {
            // Handed over last, without the buffer's lock
            endAndPublishEvent(recovered, TxnState.COMMITTED);
            Awaitility.await().untilAsserted(() -> assertThat(writeOpsOf(recovered)).isZero());
            readableMeanwhile.set(tb.getMaxReadPosition());
            return null;
        }).when(ledger).asyncAddEntry(eq(plain), anyInt(), any(), any());

        Position openPosition = tb.appendBufferToTxn(open, 0, payload("open")).get();

        assertThat(laterAppend.get().get()).isGreaterThan(openPosition);
        assertThat(readableMeanwhile.get()).as("readable while the append returns").isLessThan(openPosition);
        assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getPreviousPosition(openPosition));
        assertThat(txnStore.getSegmentWatermark(SEGMENT).get()).as("stored watermark").hasValueSatisfying(v ->
                assertThat(PositionFactory.create(v.value().ledgerId(), v.value().entryId()))
                        .isLessThan(openPosition));
    }

    @Test
    public void overlappingTxns_keepTheLimitBelowTheirFirstEntriesWithoutStoppingIt() throws Exception {
        // With a steady flow of new transactions, one of them is always waiting for its first entry
        List<AsyncCallbacks.AddEntryCallback> submitted = holdLedgerAppends();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        publish(tb, 1);
        assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.create(10, 1));

        int txns = 5;
        List<CompletableFuture<Position>> appends = new ArrayList<>();
        for (int i = 0; i < txns; i++) {
            createOpenHeader(new TxnID(1, i));
        }
        appendAndAwaitSubmission(tb, new TxnID(1, 0), appends, submitted);
        for (int i = 0; i < txns - 1; i++) {
            // Submitted before the entry of the previous append is confirmed
            appendAndAwaitSubmission(tb, new TxnID(1, i + 1), appends, submitted);
            Position belowEntry = PositionFactory.create(10, i + 1);
            confirm(submitted.get(i), i + 2);
            appends.get(i).get();
            assertThat(tb.getMaxReadPosition()).as("below the entry of transaction %s", i).isEqualTo(belowEntry);

            endAndPublishEvent(new TxnID(1, i), TxnState.COMMITTED);
            Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isOne());
            assertThat(tb.getMaxReadPosition()).as("after transaction %s, with the next append in the ledger", i)
                    .isEqualTo(belowEntry);
        }
        Position last = PositionFactory.create(10, txns + 1);
        confirm(submitted.get(txns - 1), last.getEntryId());
        appends.get(txns - 1).get();
        endAndPublishEvent(new TxnID(1, txns - 1), TxnState.COMMITTED);
        awaitLimitAndStoredWatermark(tb, last);
    }

    @Test
    public void openTxnWithoutAnEntry_doesntHoldTheLimit() throws Exception {
        CompletableFuture<Void> opRecordHeld = new CompletableFuture<>();
        TxnID txn = new TxnID(1, 1);
        createOpenHeader(txn);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, holdingFirstOpRecordWrite(opRecordHeld));
        tb.checkIfTBRecoverCompletely().get();
        doThrow(new RejectedExecutionException("injected"))
                .when(ledger).asyncAddEntry(any(ByteBuf.class), any(), any());

        // Its append hasn't come to the ledger, and may never do
        CompletableFuture<Position> rejected = tb.appendBufferToTxn(txn, 0, payload("a"));
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isOne());
        publish(tb, 2);
        assertThat(tb.getMaxReadPosition()).as("before the append is in the ledger")
                .isEqualTo(PositionFactory.create(10, 2));

        opRecordHeld.complete(null);
        assertThat(rejected).failsWithin(Duration.ofSeconds(20));
        publish(tb, 3);
        assertThat(tb.getOngoingTxnCount()).isOne();
        assertThat(tb.getMaxReadPosition()).as("after the ledger refused the append")
                .isEqualTo(PositionFactory.create(10, 3));

        // The next append holds it, where it is by then
        List<AsyncCallbacks.AddEntryCallback> submitted = holdLedgerAppends();
        appendAndAwaitSubmission(tb, txn, new ArrayList<>(), submitted);
        publish(tb, 4);
        assertThat(tb.getMaxReadPosition()).as("with an append in the ledger")
                .isEqualTo(PositionFactory.create(10, 3));
    }

    @Test(dataProvider = "outcomes")
    public void failedFirstAppend_holdsTheLimitUntilTheTxnEnds(TxnState outcome) throws Exception {
        // The ledger may hold the entry of an append that it failed: a recovery of the ledger finds it
        List<AsyncCallbacks.AddEntryCallback> submitted = holdLedgerAppends();
        TxnID txn = new TxnID(1, 1);
        TxnID other = new TxnID(1, 2);
        createOpenHeader(txn);
        createOpenHeader(other);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        publish(tb, 1);
        Position beforeAppend = PositionFactory.create(10, 1);
        List<CompletableFuture<Position>> appends = new ArrayList<>();
        appendAndAwaitSubmission(tb, txn, appends, submitted);
        appendAndAwaitSubmission(tb, txn, appends, submitted);
        appendAndAwaitSubmission(tb, txn, appends, submitted);
        appendAndAwaitSubmission(tb, other, appends, submitted);

        submitted.get(0).addFailed(new ManagedLedgerException.ManagedLedgerTerminatedException("injected"), null);
        assertThat(appends.get(0)).isCompletedExceptionally();
        // 10:2 is the entry of the failed append
        publish(tb, 3);
        assertThat(tb.getMaxReadPosition()).as("after the append failed").isEqualTo(beforeAppend);

        confirm(submitted.get(1), 4);
        confirm(submitted.get(2), 5);
        confirm(submitted.get(3), 6);
        appends.get(3).get();
        endAndPublishEvent(other, TxnState.COMMITTED);
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isOne());
        assertThat(tb.getMaxReadPosition()).as("after later appends succeeded").isEqualTo(beforeAppend);
        assertThat(storedWatermark()).as("stored watermark").isEqualTo(beforeAppend);

        endAndPublishEvent(txn, outcome);
        awaitLimitAndStoredWatermark(tb, PositionFactory.create(10, 6));
    }

    @Test
    public void severalAppendsOfATxnInTheLedger_holdTheLimitBelowTheFirst() throws Exception {
        List<AsyncCallbacks.AddEntryCallback> submitted = holdLedgerAppends();
        TxnID txn = new TxnID(1, 1);
        createOpenHeader(txn);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        publish(tb, 1);
        List<CompletableFuture<Position>> appends = new ArrayList<>();
        appendAndAwaitSubmission(tb, txn, appends, submitted);
        appendAndAwaitSubmission(tb, txn, appends, submitted);
        // A plain entry that went to the ledger before them
        publish(tb, 2);
        assertThat(tb.getMaxReadPosition()).as("before the first is confirmed")
                .isEqualTo(PositionFactory.create(10, 1));

        confirm(submitted.get(0), 3);
        assertThat(tb.getMaxReadPosition()).as("with one in the ledger").isEqualTo(PositionFactory.create(10, 2));
        submitted.get(1).addFailed(new ManagedLedgerException("injected"), null);
        publish(tb, 5);
        assertThat(tb.getMaxReadPosition()).as("after the second failed").isEqualTo(PositionFactory.create(10, 2));

        endAndPublishEvent(txn, TxnState.COMMITTED);
        awaitLimitAndStoredWatermark(tb, PositionFactory.create(10, 5));
    }

    private void awaitLimitAndStoredWatermark(MetadataTransactionBuffer tb, Position expected) {
        Awaitility.await().untilAsserted(() -> {
            assertThat(tb.getOngoingTxnCount()).isZero();
            assertThat(tb.getMaxReadPosition()).isEqualTo(expected);
            assertThat(storedWatermark()).as("stored watermark").isEqualTo(expected);
        });
    }

    private Position storedWatermark() throws Exception {
        SegmentWatermark stored = txnStore.getSegmentWatermark(SEGMENT).get().orElseThrow().value();
        return PositionFactory.create(stored.ledgerId(), stored.entryId());
    }

    /** The first two messages read the header at once, and one of the reads ends after the abort was applied. */
    @Test
    public void lateHeaderReadDoesNotStoreTheAbortWhileItWaitsForAnEntry() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        String key = TxnIds.toKey(txnId);
        createOpenHeader(txnId);
        TxnMetadataStore spyStore = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(spyStore);
        List<AsyncCallbacks.AddEntryCallback> submitted = holdLedgerAppends();
        List<CompletableFuture<Void>> reads = Collections.synchronizedList(new ArrayList<>());
        doAnswer(inv -> {
            CompletableFuture<Void> release = new CompletableFuture<>();
            reads.add(release);
            return txnStore.getHeader(key).thenCombine(release, (header, __) -> header);
        }).when(spyStore).getHeader(key);
        CompletableFuture<Position> first = tb.appendBufferToTxn(txnId, 0, payload("a"));
        CompletableFuture<Position> second = tb.appendBufferToTxn(txnId, 1, payload("b"));
        Awaitility.await().untilAsserted(() -> assertThat(reads).hasSize(2));
        doAnswer(inv -> txnStore.getHeader(key)).when(spyStore).getHeader(key);
        reads.get(0).complete(null);
        Awaitility.await().untilAsserted(() -> assertThat(submitted).hasSize(1));
        endAndPublishEvent(txnId, TxnState.ABORTED);
        Awaitility.await().untilAsserted(() -> assertThat(tb.isTxnAborted(txnId, null)).isTrue());

        reads.get(1).complete(null);

        assertThat(second).failsWithin(Duration.ofSeconds(10)).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
        assertThat(submitted).hasSize(1);
        assertThat(tb.trackedTxnCount()).isZero();
        assertThat(txnStore.getAbortedTxn(SEGMENT, key).get()).isEmpty();
        assertThat(opRecords(key)).isNotEmpty();
        confirm(submitted.get(0), 21);
        assertThat(first.get()).isEqualTo(PositionFactory.create(10, 21));
        Awaitility.await().untilAsserted(() -> assertThat(txnStore.getAbortedTxn(SEGMENT, key).get().orElseThrow()
                .value()).isEqualTo(new AbortedTxnRecord(10, 21)));
    }

    @Test(dataProvider = "outcomes")
    public void refusedMessageOfAnEndedTxnLeavesNoEntry(TxnState outcome) throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        MetadataTransactionBuffer tb = newBuffer(txnStore);
        endAndPublishEvent(txnId, outcome);

        assertThatThrownBy(() -> tb.appendBufferToTxn(txnId, 0, payload("a")).get())
                .hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class);

        assertThat(tb.trackedTxnCount()).isZero();
    }

    /** Another transaction ends while the first operation record is on its way for so long that the header is gone. */
    @Test
    public void txnWithoutStoredOpRecordIsNotTakenForCommittedWhenItsHeaderIsGone() throws Exception {
        CompletableFuture<Void> releaseOp = new CompletableFuture<>();
        TxnMetadataStore holdingStore = spy(txnStore);
        doAnswer(inv -> releaseOp.thenCompose(__ -> txnStore.appendOp(inv.getArgument(0), inv.getArgument(1))))
                .when(holdingStore).appendOp(any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, holdingStore);
        tb.checkIfTBRecoverCompletely().get();
        TxnID late = new TxnID(1, 1);
        createOpenHeader(late);
        CompletableFuture<Position> append = tb.appendBufferToTxn(late, 0, payload("a"));
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isOne());
        abortTxn(late);
        String key = TxnIds.toKey(late);
        txnStore.deleteHeader(key, txnStore.getHeader(key).get().orElseThrow().version()).get();
        clearInvocations(holdingStore);

        // The end of another transaction on the segment
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent("1-2", TxnState.COMMITTED)).get();
        verify(holdingStore, after(500).never()).getHeader(key);
        assertThat(tb.getCommittedTxnCount()).isZero();

        releaseOp.complete(null);
        Awaitility.await().untilAsserted(() -> assertThat(tb.getAbortedTxnCount()).isOne());
        assertThat(append).isCompleted();
        assertThat(tb.isTxnAborted(late, append.get())).isTrue();
        assertThat(tb.getCommittedTxnCount()).isZero();
    }

    @Test
    public void ledgerIsOnlyWrittenByARecoveryThatFoundOpRecords() throws Exception {
        newBuffer(txnStore);
        verify(ledger, never()).asyncSetProperties(any(), any(), any());

        TxnID txn = new TxnID(1, 1);
        createOpenHeader(txn);
        txnStore.appendOp(TxnIds.toKey(txn), new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        when(ledger.isTerminated()).thenReturn(true);
        assertThat(newBuffer(txnStore).isTxnOngoing(txn)).isTrue();
        verify(ledger, never()).asyncSetProperties(any(), any(), any());

        when(ledger.isTerminated()).thenReturn(false);
        assertThat(newBuffer(txnStore).isTxnOngoing(txn)).isTrue();
        verify(ledger).asyncSetProperties(eq(Map.of()), any(), any());
    }

    @DataProvider
    public Object[][] outcomesByCheckOrEvent() {
        return new Object[][]{{TxnState.ABORTED, true}, {TxnState.ABORTED, false},
                {TxnState.COMMITTED, true}, {TxnState.COMMITTED, false}};
    }

    /**
     * This owner found an op record of the previous one, which has applied the outcome since and has nothing left of
     * the txn. The look for the outcome finds no record at all, and this owner accepts its first message meanwhile.
     * It can't know the outcome then, and takes the txn for aborted, also if it was committed.
     */
    @Test(dataProvider = "outcomesByCheckOrEvent")
    public void txnIsNotTakenForCommittedWhenAMessageIsAcceptedDuringTheRead(TxnState outcome, boolean check)
            throws Exception {
        TxnID txn = new TxnID(1, 1);
        String key = TxnIds.toKey(txn);
        createOpenHeader(txn);
        txnStore.appendOp(key, new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        CompletableFuture<Void> reading = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        TxnMetadataStore held = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(held);
        assertThat(tb.isTxnOngoing(txn)).isTrue();
        // By the recovery, and once more right after it
        verify(held, timeout(10_000).times(2)).getHeader(key);
        end(txn, outcome);
        deleteOpRecords(key);
        txnStore.deleteHeader(key, txnStore.getHeader(key).get().orElseThrow().version()).get();
        doAnswer(inv -> {
            reading.complete(null);
            return release.thenCompose(__ -> txnStore.getAbortedTxn(SEGMENT, key));
        }).when(held).getAbortedTxn(SEGMENT, key);

        if (check) {
            tb.checkHoldingTxn();
            tb.checkHoldingTxn();
        } else {
            // The end of another transaction on the segment
            txnStore.publishSegmentEvent(SEGMENT, new TxnEvent("1-2", TxnState.COMMITTED)).get();
        }
        reading.get(10, TimeUnit.SECONDS);
        Position accepted = tb.appendBufferToTxn(txn, 0, payload("a")).get();
        when(ledger.getLastConfirmedEntry()).thenReturn(accepted);
        release.complete(null);

        Awaitility.await().during(Duration.ofMillis(300)).until(() -> tb.isTxnOngoing(txn));
        assertThat(tb.getMaxReadPosition()).isLessThan(accepted);
        Awaitility.await().untilAsserted(() -> {
            tb.checkHoldingTxn();
            assertThat(tb.isTxnOngoing(txn)).isFalse();
        });
        assertThat(tb.isTxnAborted(txn, accepted)).isTrue();
        assertThat(tb.getCommittedTxnCount()).isZero();
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).isEmpty());
        assertThat(txnStore.getAbortedTxn(SEGMENT, key).get()).isPresent();
    }

    /** The result of the look is applied while the outcome of another txn is being stored: no message fits between. */
    @Test
    public void messageIsRefusedOnceTheLookHasEndedWhileAnotherOutcomeIsBeingStored() throws Exception {
        TxnID txn = new TxnID(1, 1);
        String key = TxnIds.toKey(txn);
        createOpenHeader(txn);
        txnStore.appendOp(key, new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        TxnMetadataStore held = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(held);
        TxnID other = new TxnID(1, 2);
        createOpenHeader(other);
        tb.appendBufferToTxn(other, 0, payload("b")).get();
        CompletableFuture<Void> storing = new CompletableFuture<>();
        CompletableFuture<Void> stored = new CompletableFuture<>();
        doAnswer(inv -> {
            storing.complete(null);
            return stored.thenCompose(__ -> txnStore.putAbortedTxn(inv.getArgument(0), inv.getArgument(1),
                    inv.getArgument(2), inv.getArgument(3)));
        }).when(held).putAbortedTxn(any(), any(), anyLong(), anyLong());
        endAndPublishEvent(other, TxnState.ABORTED);
        storing.get(10, TimeUnit.SECONDS);
        // By the recovery, right after it, and at the end of the other txn
        verify(held, timeout(10_000).times(3)).getHeader(key);

        abortTxn(txn);
        deleteOpRecords(key);
        txnStore.deleteHeader(key, txnStore.getHeader(key).get().orElseThrow().version()).get();
        CompletableFuture<Optional<?>> look = new CompletableFuture<>();
        doReturn(look).when(held).getAbortedTxn(SEGMENT, key);
        tb.checkHoldingTxn();
        tb.checkHoldingTxn();
        verify(held, timeout(10_000)).getAbortedTxn(SEGMENT, key);
        look.complete(Optional.empty());

        Awaitility.await().untilAsserted(() -> assertThat(tb.isTxnOngoing(txn)).isFalse());
        assertThat(stored).as("storing the other outcome").isNotDone();
        assertThatThrownBy(() -> tb.appendBufferToTxn(txn, 0, payload("a")).get())
                .hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
        stored.complete(null);
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isZero());
    }

    /** The metadata store doesn't answer the write of the first outcome. */
    @Test
    public void outcomesAreVisibleWhileAnEarlierOneIsBeingStored() throws Exception {
        TxnMetadataStore held = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(held);
        List<TxnID> txns = appendedTxns(tb, 4);
        CompletableFuture<Void> release = holdAbortedRecords(held);
        endAndPublishEvent(txns.get(0), TxnState.ABORTED);
        verify(held, timeout(10_000)).putAbortedTxn(any(), any(), anyLong(), anyLong());

        endAndPublishEvent(txns.get(1), TxnState.COMMITTED);
        endAndPublishEvent(txns.get(2), TxnState.ABORTED);

        Position lastHidden = ledger.getPreviousPosition(positionOf(txns.get(3)));
        Awaitility.await().untilAsserted(() -> assertThat(tb.getMaxReadPosition()).isEqualTo(lastHidden));
        assertThat(tb.isTxnAborted(txns.get(1), positionOf(txns.get(1)))).isFalse();
        assertThat(tb.isTxnAborted(txns.get(2), positionOf(txns.get(2)))).isTrue();
        assertThatThrownBy(() -> tb.appendBufferToTxn(txns.get(1), 0, payload("late")).get())
                .hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
        assertThat(txnStore.getAbortedTxn(SEGMENT, TxnIds.toKey(txns.get(2))).get()).isEmpty();
        assertThat(writeOpsOfTxns(txns)).as("nothing deleted").isEqualTo(4);

        release.complete(null);
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOfTxns(txns)).isEqualTo(1));
        assertThat(txnStore.getAbortedTxn(SEGMENT, TxnIds.toKey(txns.get(2))).get()).isPresent();
    }

    @Test
    public void eventsDoNotReadATxnAgainWhileItsOutcomeWaitsToBeStored() throws Exception {
        TxnMetadataStore held = spy(txnStore);
        Runnable event = captureSegmentEvents(held);
        MetadataTransactionBuffer tb = newBuffer(held);
        List<TxnID> txns = appendedTxns(tb, 3);
        awaitReadsOfFirstAppends(held, txns);
        String waiting = TxnIds.toKey(txns.get(1));
        String open = TxnIds.toKey(txns.get(2));
        CompletableFuture<Void> release = holdAbortedRecords(held);
        end(txns.get(0), TxnState.ABORTED);
        event.run();
        verify(held, timeout(10_000)).putAbortedTxn(any(), any(), anyLong(), anyLong());
        end(txns.get(1), TxnState.COMMITTED);
        event.run();
        Awaitility.await().untilAsserted(() -> assertThat(tb.isTxnOngoing(txns.get(1))).isFalse());
        clearInvocations(held);

        for (int i = 0; i < 50; i++) {
            event.run();
        }

        verify(held, timeout(10_000).atLeastOnce()).getHeader(open);
        verify(held, never()).getHeader(waiting);
        release.complete(null);
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOfTxns(txns)).isEqualTo(1));
        assertThat(tb.getCommittedTxnCount()).isOne();
    }

    @DataProvider
    public Object[][] failedRead() {
        return new Object[][]{{false}, {true}};
    }

    /** The end of a txn can come after the header was read, so an event during the read needs another one. */
    @Test(dataProvider = "failedRead")
    public void eventsDuringTheReadOfAHeaderCauseOneMoreRead(boolean failed) throws Exception {
        TxnMetadataStore held = spy(txnStore);
        Runnable event = captureSegmentEvents(held);
        MetadataTransactionBuffer tb = newBuffer(held);
        List<TxnID> txns = appendedTxns(tb, 2);
        awaitReadsOfFirstAppends(held, txns);
        List<CompletableFuture<Optional<Versioned<TxnHeader>>>> reads =
                Collections.synchronizedList(new ArrayList<>());
        doAnswer(inv -> {
            CompletableFuture<Optional<Versioned<TxnHeader>>> read = new CompletableFuture<>();
            reads.add(read);
            return read;
        }).when(held).getHeader(any());
        Optional<Versioned<TxnHeader>> open = txnStore.getHeader(TxnIds.toKey(txns.get(0))).get();

        for (int i = 0; i < 50; i++) {
            event.run();
        }
        assertThat(reads).as("one of each open transaction").hasSize(2);

        doCallRealMethod().when(held).getHeader(any());
        for (TxnID txn : txns) {
            end(txn, TxnState.COMMITTED);
        }
        clearInvocations(held);
        for (CompletableFuture<Optional<Versioned<TxnHeader>>> read : List.copyOf(reads)) {
            if (failed) {
                read.completeExceptionally(new MetadataStoreException("not connected"));
            } else {
                read.complete(open);
            }
        }

        Awaitility.await().untilAsserted(() -> assertThat(tb.getCommittedTxnCount()).isEqualTo(2));
        for (TxnID txn : txns) {
            verify(held, times(1)).getHeader(TxnIds.toKey(txn));
        }
    }

    /** The state of the read in progress is cleared, also when the read fails and no event came meanwhile. */
    @Test
    public void nextEventReadsTheHeaderAgainAfterAFailedRead() throws Exception {
        TxnMetadataStore failing = spy(txnStore);
        Runnable event = captureSegmentEvents(failing);
        MetadataTransactionBuffer tb = newBuffer(failing);
        TxnID txn = appendedTxns(tb, 1).get(0);
        awaitReadsOfFirstAppends(failing, List.of(txn));
        end(txn, TxnState.COMMITTED);
        doReturn(FutureUtil.failedFuture(new MetadataStoreException("not connected")))
                .when(failing).getHeader(any());
        event.run();
        assertThat(tb.isTxnOngoing(txn)).isTrue();
        doThrow(new IllegalStateException("closed")).when(failing).getHeader(any());
        event.run();
        assertThat(tb.isTxnOngoing(txn)).isTrue();

        doCallRealMethod().when(failing).getHeader(any());
        event.run();

        Awaitility.await().untilAsserted(() -> assertThat(tb.isTxnOngoing(txn)).isFalse());
    }

    @DataProvider
    public Object[][] lastAppendEndsAfterTheAbort() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "lastAppendEndsAfterTheAbort")
    public void outcomeIsStoredWhenTheTopicFailsToTakeTheNewPosition(boolean appendEndsLater) throws Exception {
        MetadataTransactionBuffer tb = newBuffer(txnStore);
        TxnID txn = new TxnID(1, 1);
        createOpenHeader(txn);
        List<AsyncCallbacks.AddEntryCallback> submitted = holdLedgerAppends();
        appendAndAwaitSubmission(tb, txn, new ArrayList<>(), submitted);
        AtomicInteger failures = new AtomicInteger();
        doAnswer(inv -> {
            failures.incrementAndGet();
            throw new IllegalStateException("topic");
        }).when(topic).updateLastDispatchablePosition(any());

        if (appendEndsLater) {
            endAndPublishEvent(txn, TxnState.ABORTED);
            Awaitility.await().untilAsserted(() -> assertThat(tb.isTxnAborted(txn, null)).isTrue());
            confirm(submitted.get(0), 1);
        } else {
            confirm(submitted.get(0), 1);
            endAndPublishEvent(txn, TxnState.ABORTED);
        }

        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOf(txn)).isZero());
        assertThat(failures).hasValue(1);
        assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.create(10, 1));
        assertThat(txnStore.getAbortedTxn(SEGMENT, TxnIds.toKey(txn)).get()).isPresent();
    }

    /**
     * The topic goes on with the closed buffer when its delete fails. No event comes any more then, so the one that
     * came during the read must not get lost.
     */
    @Test
    public void eventDuringAReadIsFollowedAfterTheTopicsDeleteHasStarted() throws Exception {
        TxnMetadataStore held = spy(txnStore);
        Runnable event = captureSegmentEvents(held);
        MetadataTransactionBuffer tb = newBuffer(held);
        TxnID txn = appendedTxns(tb, 1).get(0);
        when(ledger.getLastConfirmedEntry()).thenReturn(positionOf(txn));
        awaitReadsOfFirstAppends(held, List.of(txn));
        Optional<Versioned<TxnHeader>> open = txnStore.getHeader(TxnIds.toKey(txn)).get();
        CompletableFuture<Optional<Versioned<TxnHeader>>> read = new CompletableFuture<>();
        doReturn(read).doCallRealMethod().when(held).getHeader(any());
        event.run();
        end(txn, TxnState.COMMITTED);
        event.run();

        tb.clearSnapshotAndClose().get(10, TimeUnit.SECONDS);
        read.complete(open);

        Awaitility.await().untilAsserted(() -> assertThat(tb.getMaxReadPosition()).isEqualTo(positionOf(txn)));
        assertThat(writeOpsOf(txn)).as("nothing is stored after the close").isOne();
    }

    @Test
    public void waitingOutcomesAreStoredTogetherUpToTheLimit() throws Exception {
        TxnMetadataStore held = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(held);
        int limit = MetadataTransactionBuffer.MAX_OUTCOMES_STORED_TOGETHER;
        List<TxnID> txns = appendedTxns(tb, 1 + 2 * limit + limit / 2);
        when(ledger.getLastConfirmedEntry()).thenReturn(positionOf(txns.get(txns.size() - 1)));
        HeldDeletes deletes = new HeldDeletes(held);
        endAndPublishEvent(txns.get(0), TxnState.COMMITTED);
        assertThat(deletes.nextTurn(1)).hasSize(1);
        clearInvocations(held);
        for (TxnID txn : txns.subList(1, txns.size())) {
            end(txn, txn.getLeastSigBits() % 2 == 0 ? TxnState.COMMITTED : TxnState.ABORTED);
        }
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(txns.get(1)), TxnState.COMMITTED)).get();
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isZero());

        deletes.release();
        assertThat(deletes.nextTurn(limit)).hasSize(limit);
        deletes.release();
        assertThat(deletes.nextTurn(limit)).hasSize(limit);
        deletes.release();
        assertThat(deletes.nextTurn(limit / 2)).hasSize(limit / 2);
        deletes.release();

        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isZero());
        verify(held, times(1)).casSegmentWatermark(any(), any(), any());
        assertThat(txnStore.getSegmentWatermark(SEGMENT).get().orElseThrow().value())
                .isEqualTo(new SegmentWatermark(10, txns.size()));
    }

    /** A txn with more records than the limit is stored alone, and the ones after it aren't held back. */
    @Test
    public void outcomesAreStoredTogetherUpToTheLimitOfTheirOpRecords() throws Exception {
        int limit = MetadataTransactionBuffer.MAX_OP_RECORDS_DELETED_TOGETHER;
        int[] opRecords = {1, limit / 2, limit + 1, limit / 2, limit / 2, 1};
        List<TxnID> txns = new ArrayList<>();
        for (int i = 0; i < opRecords.length; i++) {
            TxnID txn = new TxnID(1, i + 1);
            createOpenHeader(txn);
            for (int j = 0; j < opRecords[i]; j++) {
                txnStore.appendOp(TxnIds.toKey(txn), new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
            }
            txns.add(txn);
        }
        TxnMetadataStore held = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(held);
        HeldDeletes deletes = new HeldDeletes(held);
        for (TxnID txn : txns) {
            endAndPublishEvent(txn, TxnState.COMMITTED);
            Awaitility.await().untilAsserted(() -> assertThat(tb.isTxnOngoing(txn)).isFalse());
        }

        for (List<Integer> turn : List.of(List.of(1), List.of(limit / 2), List.of(limit + 1),
                List.of(limit / 2, limit / 2), List.of(1))) {
            assertThat(deletes.nextTurn(turn.size())).isEqualTo(turn);
            deletes.release();
        }
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isZero());
    }

    @Test
    public void opRecordsAreDeletedAfterTheAbortedRecordsAndTheWatermark() throws Exception {
        TxnMetadataStore held = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(held);
        List<TxnID> txns = appendedTxns(tb, 5);
        when(ledger.getLastConfirmedEntry()).thenReturn(positionOf(txns.get(4)));
        HeldDeletes deletes = new HeldDeletes(held);
        endAndPublishEvent(txns.get(0), TxnState.COMMITTED);
        deletes.nextTurn(1);
        List<CompletableFuture<Void>> abortedRecords = new ArrayList<>();
        doAnswer(inv -> {
            CompletableFuture<Void> release = new CompletableFuture<>();
            abortedRecords.add(release);
            return release;
        }).when(held).putAbortedTxn(any(), any(), anyLong(), anyLong());
        CompletableFuture<Stat> watermark = new CompletableFuture<>();
        doReturn(watermark).when(held).casSegmentWatermark(any(), any(), any());
        clearInvocations(held);
        for (TxnID txn : txns.subList(1, 5)) {
            end(txn, txn.getLeastSigBits() <= 3 ? TxnState.ABORTED : TxnState.COMMITTED);
        }
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent("event", TxnState.COMMITTED)).get();
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isZero());

        deletes.release();
        verify(held, timeout(10_000).times(2)).putAbortedTxn(any(), any(), anyLong(), anyLong());
        abortedRecords.get(0).complete(null);
        verify(held, after(200).never()).casSegmentWatermark(any(), any(), any());
        abortedRecords.get(1).complete(null);
        verify(held, timeout(10_000)).casSegmentWatermark(SEGMENT, new SegmentWatermark(10, 5), Optional.of(0L));
        assertThat(deletes.pending()).isEmpty();
        watermark.complete(new Stat(TxnPaths.segmentWatermarkPath(SEGMENT), 1, 0, 0, false, true));
        assertThat(deletes.nextTurn(4)).hasSize(4);
        deletes.release();
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isZero());
    }

    /** No event comes after the last outcome, so the turn before it has to start the one that stores it. */
    @Test
    public void outcomeThatArrivesAtTheEndOfATurnIsStored() throws Exception {
        TxnMetadataStore held = spy(txnStore);
        Runnable event = captureSegmentEvents(held);
        MetadataTransactionBuffer tb = newBuffer(held);
        HeldDeletes deletes = new HeldDeletes(held);
        for (int i = 0; i < 300; i++) {
            TxnID first = new TxnID(2, i);
            TxnID second = new TxnID(3, i);
            for (TxnID txn : List.of(first, second)) {
                createOpenHeader(txn);
                tb.appendBufferToTxn(txn, 0, payload("txn")).get();
            }
            end(first, TxnState.COMMITTED);
            event.run();
            deletes.nextTurn(1);
            end(second, TxnState.ABORTED);
            // The first turn ends on another thread while the second outcome is applied on this one
            CompletableFuture<Void> released = CompletableFuture.runAsync(deletes::release);
            event.run();
            released.get(10, TimeUnit.SECONDS);
            deletes.nextTurn(1);
            deletes.release();
        }
    }

    private enum Step { ABORTED_RECORD, WATERMARK, DELETE }

    @DataProvider
    public Object[][] failingSteps() {
        List<Object[]> cases = new ArrayList<>();
        for (Step step : Step.values()) {
            cases.add(new Object[]{step, false});
            cases.add(new Object[]{step, true});
        }
        return cases.toArray(Object[][]::new);
    }

    /** The first turn fails, by a failed future or by an exception. The next one is stored without another event. */
    @Test(dataProvider = "failingSteps")
    public void outcomesWaitingBehindAFailedTurnAreStored(Step step, boolean thrown) throws Exception {
        TxnMetadataStore held = spy(txnStore);
        Runnable event = captureSegmentEvents(held);
        MetadataTransactionBuffer tb = newBuffer(held);
        List<TxnID> txns = appendedTxns(tb, 3);
        awaitReadsOfFirstAppends(held, txns);
        when(ledger.getLastConfirmedEntry()).thenReturn(positionOf(txns.get(2)));
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        for (Step each : Step.values()) {
            AtomicBoolean first = new AtomicBoolean(true);
            fail(held, each, inv -> {
                if (!first.getAndSet(false)) {
                    return callRealMethod(inv);
                }
                if (each != step) {
                    // The next step of the first turn starts on the same thread
                    return CompletableFuture.completedFuture(callRealMethod(inv).get(10, TimeUnit.SECONDS));
                }
                started.countDown();
                assertThat(release.await(10, TimeUnit.SECONDS)).isTrue();
                if (thrown) {
                    throw new IllegalStateException("not connected");
                }
                return FutureUtil.failedFuture(new MetadataStoreException("not connected"));
            });
        }
        // The first turn runs on this thread, which the failing step blocks
        CompletableFuture<Optional<Versioned<TxnHeader>>> read = new CompletableFuture<>();
        doReturn(read).when(held).getHeader(TxnIds.toKey(txns.get(0)));
        event.run();
        end(txns.get(0), TxnState.ABORTED);
        Optional<Versioned<TxnHeader>> ended = txnStore.getHeader(TxnIds.toKey(txns.get(0))).get();
        CompletableFuture<Void> firstTurn = CompletableFuture.runAsync(() -> read.complete(ended));
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
        end(txns.get(1), TxnState.ABORTED);
        end(txns.get(2), TxnState.COMMITTED);
        event.run();
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isZero());
        release.countDown();
        firstTurn.get(10, TimeUnit.SECONDS);

        Awaitility.await().untilAsserted(() ->
                assertThat(writeOpsOfTxns(txns.subList(1, 3))).isZero());
        assertThat(writeOpsOf(txns.get(0))).as("not stored").isOne();
        tb.storeFailedOutcomesAgain();
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isZero());
        for (TxnID aborted : txns.subList(0, 2)) {
            assertThat(txnStore.getAbortedTxn(SEGMENT, TxnIds.toKey(aborted)).get()).isPresent();
        }
        assertAbortsNotKeptForStoring(tb, txns.subList(0, 2));
    }

    @Test
    public void failedOutcomeDoesNotHoldTheOthersOfItsTurnBack() throws Exception {
        TxnMetadataStore failing = spy(txnStore);
        Runnable event = captureSegmentEvents(failing);
        MetadataTransactionBuffer tb = newBuffer(failing);
        List<TxnID> txns = appendedTxns(tb, 6);
        HeldDeletes deletes = new HeldDeletes(failing);
        end(txns.get(0), TxnState.COMMITTED);
        event.run();
        deletes.nextTurn(1);
        TxnID abortFails = txns.get(1);
        TxnID deleteFails = txns.get(2);
        doReturn(FutureUtil.failedFuture(new MetadataStoreException("not connected"))).when(failing)
                .putAbortedTxn(eq(SEGMENT), eq(TxnIds.toKey(abortFails)), anyLong(), anyLong());
        for (TxnID txn : txns.subList(1, 6)) {
            end(txn, txn.getLeastSigBits() <= 4 ? TxnState.ABORTED : TxnState.COMMITTED);
        }
        event.run();
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isZero());
        deletes.release();
        deletes.nextTurn(4);
        deletes.fail(TxnIds.toKey(deleteFails));
        deletes.release();

        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isEqualTo(2));
        assertThat(writeOpsOf(abortFails)).isOne();
        assertThat(writeOpsOf(deleteFails)).isOne();
        deletes.stopHolding();
        // One that ends later isn't held back either
        TxnID later = new TxnID(1, 7);
        createOpenHeader(later);
        tb.appendBufferToTxn(later, 0, payload("txn")).get();
        end(later, TxnState.ABORTED);
        event.run();
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOf(later)).isZero());
        assertThat(writeOpsOnSegment()).isEqualTo(2);

        // The one that can't be stored yet is kept from being pruned with a lower position of another owner
        txnStore.putAbortedTxn(SEGMENT, TxnIds.toKey(abortFails), 5, 0).get();
        when(ledger.getFirstPosition()).thenReturn(PositionFactory.create(10, 0));
        tb.pruneTrimmedAbortedTxns().get();
        assertThat(tb.isTxnAborted(abortFails, positionOf(abortFails))).isTrue();

        doCallRealMethod().when(failing).putAbortedTxn(any(), any(), anyLong(), anyLong());
        clearInvocations(failing);
        tb.storeFailedOutcomesAgain();
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isZero());
        verify(failing, times(1)).putAbortedTxn(any(), any(), anyLong(), anyLong());
        verify(failing).putAbortedTxn(SEGMENT, TxnIds.toKey(abortFails), 10, abortFails.getLeastSigBits());
        assertAbortsNotKeptForStoring(tb, List.of(abortFails, deleteFails, txns.get(3), later));
    }

    @Test
    public void failedOutcomesAreStoredAgainAfterAPauseThatGetsLonger() throws Exception {
        List<Runnable> retries = Collections.synchronizedList(new ArrayList<>());
        List<Long> pauses = Collections.synchronizedList(new ArrayList<>());
        ScheduledFuture<?> scheduled = mock(ScheduledFuture.class);
        mockBrokerExecutor((command, delayMs) -> {
            if (delayMs == MetadataTransactionBuffer.HOLDING_TXN_CHECK_INTERVAL.toMillis()) {
                return mock(ScheduledFuture.class);
            }
            pauses.add(delayMs);
            retries.add(command);
            return scheduled;
        });
        TxnMetadataStore failing = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(failing);
        List<TxnID> txns = appendedTxns(tb, 2);
        doReturn(FutureUtil.failedFuture(new MetadataStoreException("not connected"))).when(failing)
                .putAbortedTxn(any(), any(), anyLong(), anyLong());
        endAndPublishEvent(txns.get(0), TxnState.ABORTED);
        for (int i = 1; i <= 8; i++) {
            int expected = i;
            Awaitility.await().untilAsserted(() -> assertThat(retries).hasSize(expected));
            if (i < 8) {
                retries.get(i - 1).run();
            }
        }
        assertThat(pauses).containsExactly(1_000L, 2_000L, 4_000L, 8_000L, 16_000L, 32_000L, 60_000L, 60_000L);
        // Waits for the retry that is scheduled already
        endAndPublishEvent(txns.get(1), TxnState.ABORTED);
        verify(failing, timeout(10_000)).putAbortedTxn(eq(SEGMENT), eq(TxnIds.toKey(txns.get(1))), anyLong(),
                anyLong());
        assertThat(retries).hasSize(8);

        tb.closeAsync().get();
        verify(scheduled).cancel(false);
        clearInvocations(failing);
        retries.get(7).run();
        verify(failing, after(200).never()).putAbortedTxn(any(), any(), anyLong(), anyLong());
        assertThat(writeOpsOnSegment()).as("left to the next owner").isEqualTo(2);
    }

    @Test
    public void outcomesAreStoredAgainAfterAWatermarkWriteFailed() throws Exception {
        TxnMetadataStore failing = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(failing);
        List<TxnID> txns = appendedTxns(tb, 2);
        when(ledger.getLastConfirmedEntry()).thenReturn(positionOf(txns.get(1)));
        CompletableFuture<Stat> watermark = new CompletableFuture<>();
        doReturn(watermark).doCallRealMethod().when(failing).casSegmentWatermark(any(), any(), any());
        endAndPublishEvent(txns.get(0), TxnState.ABORTED);
        verify(failing, timeout(10_000)).casSegmentWatermark(any(), any(), any());
        watermark.completeExceptionally(new MetadataStoreException("timeout"));
        assertThat(writeOpsOf(txns.get(0))).isOne();

        endAndPublishEvent(txns.get(1), TxnState.COMMITTED);
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOf(txns.get(1))).isZero());
        assertThat(writeOpsOf(txns.get(0))).isOne();
        tb.storeFailedOutcomesAgain();
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isZero());
        // The aborted record was stored the first time
        verify(failing, times(1)).putAbortedTxn(any(), any(), anyLong(), anyLong());
        assertThat(txnStore.getSegmentWatermark(SEGMENT).get().orElseThrow().value())
                .isEqualTo(new SegmentWatermark(10, 2));
    }

    private enum VersionRead { WORKS, FAILS, THROWS }

    @DataProvider
    public Object[][] versionReads() {
        return Arrays.stream(VersionRead.values()).map(read -> new Object[]{read}).toArray(Object[][]::new);
    }

    /** The write is stored but reported as failed, so the next one finds a version that this buffer doesn't know. */
    @Test(dataProvider = "versionReads")
    public void laterOutcomesAreStoredAfterAWatermarkWriteThatTimedOutButWasStored(VersionRead versionRead)
            throws Exception {
        TxnMetadataStore failing = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(failing);
        List<TxnID> txns = appendedTxns(tb, 13);
        doAnswer(inv -> txnStore.casSegmentWatermark(inv.getArgument(0), inv.getArgument(1), inv.getArgument(2))
                .thenCompose(__ -> FutureUtil.failedFuture(new MetadataStoreException("timeout"))))
                .doCallRealMethod().when(failing).casSegmentWatermark(any(), any(), any());
        if (versionRead == VersionRead.FAILS) {
            doReturn(FutureUtil.failedFuture(new MetadataStoreException("timeout"))).doCallRealMethod()
                    .when(failing).getSegmentWatermark(any());
        } else if (versionRead == VersionRead.THROWS) {
            doThrow(new IllegalStateException("closed")).doCallRealMethod()
                    .when(failing).getSegmentWatermark(any());
        }
        when(ledger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(10, 13));
        endAndPublishEvent(txns.get(0), TxnState.COMMITTED);
        verify(failing, timeout(10_000)).casSegmentWatermark(any(), any(), any());
        Awaitility.await().untilAsserted(() ->
                assertThat(txnStore.getSegmentWatermark(SEGMENT).get()).isPresent());

        // Finds the conflict, and the second one too if the version wasn't read
        int conflicts = versionRead == VersionRead.WORKS ? 1 : 2;
        for (int i = 1; i < txns.size(); i++) {
            TxnID txn = txns.get(i);
            endAndPublishEvent(txn, i % 2 == 0 ? TxnState.COMMITTED : TxnState.ABORTED);
            Awaitility.await().untilAsserted(() -> assertThat(tb.isTxnOngoing(txn)).isFalse());
            verify(failing, timeout(10_000).times(i + 1)).casSegmentWatermark(any(), any(), any());
            if (i > conflicts) {
                Awaitility.await().untilAsserted(() -> assertThat(writeOpsOf(txn)).isZero());
            }
        }
        tb.storeFailedOutcomesAgain();
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOf(txns.get(0))).isZero());
        assertThat(writeOpsOnSegment()).as("those of the conflicts").isEqualTo(conflicts);

        tb.closeAsync().get();
        assertEverythingIsStoredAfterALoad(txns.stream().filter(txn -> txn.getLeastSigBits() % 2 == 0).toList(),
                txns.stream().filter(txn -> txn.getLeastSigBits() % 2 != 0).toList());
    }

    /** The conflict can come from another owner of the segment, which may still need the op records. */
    @Test
    public void opRecordsStayUntilTheNextLoadAfterAnotherOwnerStoredTheWatermark() throws Exception {
        TxnMetadataStore held = spy(txnStore);
        Runnable event = captureSegmentEvents(held);
        MetadataTransactionBuffer tb = newBuffer(held);
        List<TxnID> txns = appendedTxns(tb, 5);
        HeldDeletes deletes = new HeldDeletes(held);
        end(txns.get(0), TxnState.COMMITTED);
        event.run();
        deletes.nextTurn(1);
        long version = txnStore.getSegmentWatermark(SEGMENT).get().orElseThrow().version();
        txnStore.casSegmentWatermark(SEGMENT, new SegmentWatermark(9, 7), Optional.of(version)).get();
        for (TxnID txn : txns.subList(1, 4)) {
            end(txn, txn.getLeastSigBits() == 3 ? TxnState.COMMITTED : TxnState.ABORTED);
        }
        event.run();
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isEqualTo(1));
        deletes.stopHolding();
        deletes.release();
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOf(txns.get(0))).isZero());

        when(ledger.getLastConfirmedEntry()).thenReturn(positionOf(txns.get(4)));
        endAndPublishEvent(txns.get(4), TxnState.ABORTED);
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOf(txns.get(4))).isZero());
        tb.storeFailedOutcomesAgain();
        assertThat(writeOpsOfTxns(txns.subList(1, 4))).as("not tried again").isEqualTo(3);

        tb.closeAsync().get();
        assertEverythingIsStoredAfterALoad(List.of(txns.get(1), txns.get(3), txns.get(4)),
                List.of(txns.get(0), txns.get(2)));
    }

    /** The conflict counts for the whole turn, also for an outcome that would be tried again otherwise. */
    @Test
    public void abortThatFailedIsLeftToTheNextLoadAfterAVersionConflict() throws Exception {
        TxnMetadataStore failing = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(failing);
        TxnID txn = appendedTxns(tb, 1).get(0);
        when(ledger.getLastConfirmedEntry()).thenReturn(positionOf(txn));
        doReturn(FutureUtil.failedFuture(new MetadataStoreException("not connected"))).doCallRealMethod()
                .when(failing).putAbortedTxn(any(), any(), anyLong(), anyLong());
        txnStore.casSegmentWatermark(SEGMENT, new SegmentWatermark(9, 7), Optional.of(-1L)).get();
        endAndPublishEvent(txn, TxnState.ABORTED);
        // By the recovery, and after the conflict
        verify(failing, timeout(10_000).times(2)).getSegmentWatermark(any());

        // The end of another turn, so that of the first one has come too
        TxnID later = new TxnID(1, 2);
        createOpenHeader(later);
        tb.appendBufferToTxn(later, 0, payload("txn")).get();
        when(ledger.getLastConfirmedEntry()).thenReturn(positionOf(later));
        endAndPublishEvent(later, TxnState.COMMITTED);
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOf(later)).isZero());
        tb.storeFailedOutcomesAgain();
        verify(failing, after(200).times(1)).putAbortedTxn(any(), any(), anyLong(), anyLong());
        assertThat(writeOpsOf(txn)).isOne();
        assertThat(tb.isTxnAborted(txn, positionOf(txn))).isTrue();

        tb.closeAsync().get();
        assertEverythingIsStoredAfterALoad(List.of(txn), List.of(later));
    }

    /** The delete that throws doesn't end the turn while another one is in progress. */
    @Test
    public void turnWaitsForItsDeletesWhenOneThrows() throws Exception {
        MetadataStore spiedStore = spy(store);
        TxnMetadataStore metadata = new TxnMetadataStore(spiedStore);
        MetadataTransactionBuffer tb = newBuffer(metadata);
        TxnID txn = appendedTxns(tb, 1).get(0);
        tb.appendBufferToTxn(txn, 1, payload("second")).get();
        tb.appendBufferToTxn(txn, 2, payload("third")).get();
        CompletableFuture<Void> first = new CompletableFuture<>();
        doReturn(first).doThrow(new IllegalStateException("closed")).doCallRealMethod()
                .when(spiedStore).delete(any(), any(), any());
        endAndPublishEvent(txn, TxnState.COMMITTED);
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOf(txn)).as("the third is deleted").isEqualTo(2));

        CompletableFuture<Void> deleted = tb.clearSnapshotAndClose();
        assertThat(deleted).isNotDone();
        first.complete(null);
        deleted.get(10, TimeUnit.SECONDS);
    }

    /** A plain publish's watermark gets its turn between two turns of outcomes. */
    @Test
    public void nextTurnComesAfterTheStateUpdatesThatWaitAlready() throws Exception {
        TxnMetadataStore held = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(held);
        List<TxnID> txns = appendedTxns(tb, 2);
        HeldDeletes deletes = new HeldDeletes(held);
        endAndPublishEvent(txns.get(0), TxnState.COMMITTED);
        deletes.nextTurn(1);
        endAndPublishEvent(txns.get(1), TxnState.ABORTED);
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isZero());
        List<String> writes = Collections.synchronizedList(new ArrayList<>());
        fail(held, Step.WATERMARK, inv -> {
            writes.add("watermark");
            return callRealMethod(inv);
        });
        fail(held, Step.ABORTED_RECORD, inv -> {
            writes.add("aborted record");
            return callRealMethod(inv);
        });
        when(ledger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(10, 3));
        tb.syncMaxReadPositionForNormalPublish(PositionFactory.create(10, 3), false);

        deletes.stopHolding();
        deletes.release();
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isZero());
        assertThat(writes).containsExactly("watermark", "aborted record");
    }

    @Test
    public void stackDoesNotGrowWithTheNumberOfTurns() throws Exception {
        TxnMetadataStore held = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(held);
        int turns = 20;
        List<TxnID> txns = appendedTxns(tb, 1 + turns * MetadataTransactionBuffer.MAX_OUTCOMES_STORED_TOGETHER);
        HeldDeletes deletes = new HeldDeletes(held);
        endAndPublishEvent(txns.get(0), TxnState.COMMITTED);
        deletes.nextTurn(1);
        for (TxnID txn : txns.subList(1, txns.size())) {
            end(txn, TxnState.COMMITTED);
        }
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent("event", TxnState.COMMITTED)).get();
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isZero());
        List<Integer> depths = Collections.synchronizedList(new ArrayList<>());
        doAnswer(inv -> {
            depths.add(Thread.currentThread().getStackTrace().length);
            return CompletableFuture.completedFuture(0);
        }).when(held).deleteOpsAtVersion(any());

        deletes.release();

        Awaitility.await().untilAsserted(() -> assertThat(depths).hasSize(txns.size() - 1));
        assertThat(Collections.max(depths)).isLessThan(depths.get(0) + 50);
    }

    /** Its append ends while a turn is running: it's stored by the next one, with the position of its entry. */
    @Test
    public void abortWhoseAppendEndsDuringATurnIsStoredByTheNext() throws Exception {
        TxnMetadataStore held = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(held);
        TxnID first = appendedTxns(tb, 1).get(0);
        TxnID late = new TxnID(1, 2);
        createOpenHeader(late);
        List<AsyncCallbacks.AddEntryCallback> submitted = holdLedgerAppends();
        appendAndAwaitSubmission(tb, late, new ArrayList<>(), submitted);
        HeldDeletes deletes = new HeldDeletes(held);
        endAndPublishEvent(late, TxnState.ABORTED);
        Awaitility.await().untilAsserted(() -> assertThat(tb.isTxnAborted(late, null)).isTrue());
        endAndPublishEvent(first, TxnState.COMMITTED);
        deletes.nextTurn(1);

        confirm(submitted.get(0), 21);
        assertThat(txnStore.getAbortedTxn(SEGMENT, TxnIds.toKey(late)).get()).isEmpty();
        deletes.stopHolding();
        deletes.release();

        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isZero());
        assertThat(txnStore.getAbortedTxn(SEGMENT, TxnIds.toKey(late)).get().orElseThrow().value())
                .isEqualTo(new AbortedTxnRecord(10, 21));
    }

    private enum StopAfter { NOTHING, SOME_ABORTED_RECORDS, ABORTED_RECORDS, WATERMARK, SOME_DELETES, FAILED_DELETE }

    @DataProvider
    public Object[][] stopAfter() {
        return Arrays.stream(StopAfter.values()).map(step -> new Object[]{step}).toArray(Object[][]::new);
    }

    /** The broker stops in the middle of a turn with commits and aborts, and the segment is loaded again. */
    @Test(dataProvider = "stopAfter")
    public void loadAfterACrashDuringATurnFindsAllOutcomes(StopAfter stopAfter) throws Exception {
        TxnMetadataStore stopping = spy(txnStore);
        Runnable event = captureSegmentEvents(stopping);
        MetadataTransactionBuffer tb = newBuffer(stopping);
        List<TxnID> txns = appendedTxns(tb, 6);
        for (TxnID txn : txns) {
            // Another record each, so that a txn can be half deleted
            tb.appendBufferToTxn(txn, 1, payload("second")).get();
        }
        when(ledger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(10, 12));
        HeldDeletes deletes = new HeldDeletes(stopping);
        end(txns.get(0), TxnState.COMMITTED);
        event.run();
        deletes.nextTurn(1);
        // The last one stays open
        List<TxnID> aborted = List.of(txns.get(1), txns.get(3));
        List<TxnID> committed = List.of(txns.get(0), txns.get(2), txns.get(4));
        for (TxnID txn : txns.subList(1, 5)) {
            end(txn, aborted.contains(txn) ? TxnState.ABORTED : TxnState.COMMITTED);
        }
        event.run();
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isEqualTo(1));

        AtomicInteger stopped = new AtomicInteger();
        AtomicInteger abortedRecords = new AtomicInteger();
        int abortedRecordsStored = switch (stopAfter) {
            case NOTHING -> 0;
            case SOME_ABORTED_RECORDS -> 1;
            default -> 2;
        };
        fail(stopping, Step.ABORTED_RECORD, inv -> {
            if (abortedRecords.incrementAndGet() <= abortedRecordsStored) {
                return callRealMethod(inv);
            }
            stopped.incrementAndGet();
            return new CompletableFuture<>();
        });
        if (stopAfter == StopAfter.ABORTED_RECORDS) {
            fail(stopping, Step.WATERMARK, inv -> {
                stopped.incrementAndGet();
                return new CompletableFuture<>();
            });
        }
        AtomicInteger deleted = new AtomicInteger();
        fail(stopping, Step.DELETE, inv -> {
            List<OpRecord> records = inv.getArgument(0);
            int number = deleted.incrementAndGet();
            if (stopAfter == StopAfter.FAILED_DELETE) {
                return number != 1 ? callRealMethod(inv)
                        : FutureUtil.failedFuture(new MetadataStoreException("not connected"));
            }
            stopped.incrementAndGet();
            if (stopAfter == StopAfter.SOME_DELETES && number <= 2) {
                txnStore.deleteOpsAtVersion(number == 1 ? records : records.subList(0, 1)).get();
            }
            return new CompletableFuture<>();
        });
        deletes.release();
        int left = switch (stopAfter) {
            case SOME_DELETES -> 7;
            case FAILED_DELETE -> 4;
            default -> 10;
        };
        int stoppedCalls = switch (stopAfter) {
            case NOTHING -> 2;
            case SOME_ABORTED_RECORDS, ABORTED_RECORDS -> 1;
            case WATERMARK, SOME_DELETES -> 4;
            case FAILED_DELETE -> 0;
        };
        Awaitility.await().untilAsserted(() -> {
            assertThat(stopped).hasValue(stoppedCalls);
            assertThat(writeOpsOnSegment()).isEqualTo(left);
        });
        // Not a clean close: that wouldn't store anything either
        tb.closeAsync().get();

        TxnID open = txns.get(5);
        MetadataTransactionBuffer next = newBuffer(txnStore);
        assertThat(next.isTxnOngoing(open)).isTrue();
        assertThat(next.getMaxReadPosition()).isLessThan(positionOf(open));
        assertVisible(next, aborted, committed);
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isEqualTo(2));
        endAndPublishEvent(open, TxnState.COMMITTED);
        Awaitility.await().untilAsserted(() -> assertThat(next.getMaxReadPosition())
                .isEqualTo(ledger.getLastConfirmedEntry()));
        assertVisible(next, aborted, committed);
        next.closeAsync().get();
        List<TxnID> committedNow = new ArrayList<>(committed);
        committedNow.add(open);
        assertEverythingIsStoredAfterALoad(aborted, committedNow);
    }

    /** The watermark is above the entries of an abort that isn't stored. Only its op record tells the next load. */
    @Test
    public void abortBelowTheWatermarkStaysHiddenAfterACrashBeforeItIsStored() throws Exception {
        TxnMetadataStore failing = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(failing);
        TxnID txn = appendedTxns(tb, 1).get(0);
        doReturn(FutureUtil.failedFuture(new MetadataStoreException("not connected"))).when(failing)
                .putAbortedTxn(any(), any(), anyLong(), anyLong());
        endAndPublishEvent(txn, TxnState.ABORTED);
        verify(failing, timeout(10_000)).putAbortedTxn(any(), any(), anyLong(), anyLong());
        Position plain = PositionFactory.create(10, 2);
        when(ledger.getLastConfirmedEntry()).thenReturn(plain);
        tb.syncMaxReadPositionForNormalPublish(plain, false);
        Awaitility.await().untilAsserted(() -> assertThat(txnStore.getSegmentWatermark(SEGMENT).get().orElseThrow()
                .value()).isEqualTo(new SegmentWatermark(10, 2)));
        tb.closeAsync().get();

        MetadataTransactionBuffer next = newBuffer(txnStore);
        assertThat(next.isTxnAborted(txn, positionOf(txn))).isTrue();
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isZero());
        when(ledger.getFirstPosition()).thenReturn(positionOf(txn));
        next.pruneTrimmedAbortedTxns().get();
        next.closeAsync().get();
        assertEverythingIsStoredAfterALoad(List.of(txn), List.of());
    }

    @Test
    public void closeDoesNotWaitForATurnAndLeavesTheOthersToTheNextOwner() throws Exception {
        TxnMetadataStore held = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(held);
        List<TxnID> txns = appendedTxns(tb, 3);
        when(ledger.getLastConfirmedEntry()).thenReturn(positionOf(txns.get(2)));
        CompletableFuture<Void> release = holdAbortedRecords(held);
        endAndPublishEvent(txns.get(0), TxnState.ABORTED);
        verify(held, timeout(10_000)).putAbortedTxn(any(), any(), anyLong(), anyLong());
        endAndPublishEvent(txns.get(1), TxnState.ABORTED);
        endAndPublishEvent(txns.get(2), TxnState.COMMITTED);
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isZero());

        assertThat(tb.closeAsync()).isCompleted();
        MetadataTransactionBuffer next = newBuffer(txnStore);
        assertVisible(next, txns.subList(0, 2), txns.subList(2, 3));
        assertThat(next.getMaxReadPosition()).isEqualTo(positionOf(txns.get(2)));
        release.complete(null);
        verify(held, after(200).times(1)).putAbortedTxn(any(), any(), anyLong(), anyLong());
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isZero());
        next.closeAsync().get();
        assertEverythingIsStoredAfterALoad(txns.subList(0, 2), txns.subList(2, 3));
    }

    @Test
    public void deleteWaitsOnlyForTheTurnInProgress() throws Exception {
        TxnMetadataStore held = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(held);
        List<TxnID> txns = appendedTxns(tb, 2);
        HeldDeletes deletes = new HeldDeletes(held);
        endAndPublishEvent(txns.get(0), TxnState.COMMITTED);
        deletes.nextTurn(1);
        endAndPublishEvent(txns.get(1), TxnState.ABORTED);
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isZero());

        CompletableFuture<Void> deleted = tb.clearSnapshotAndClose();
        assertThat(deleted).isNotDone();
        deletes.release();
        deleted.get(10, TimeUnit.SECONDS);

        verify(held, after(200).never()).putAbortedTxn(any(), any(), anyLong(), anyLong());
        assertThat(writeOpsOf(txns.get(0))).isZero();
        // The topic's delete failed
        assertEverythingIsStoredAfterALoad(txns.subList(1, 2), txns.subList(0, 1));
    }

    /** Opens the txns (1, 1) to (1, n), each with one entry at the position of {@link #positionOf}. */
    private List<TxnID> appendedTxns(MetadataTransactionBuffer tb, int count) throws Exception {
        List<TxnID> txns = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            TxnID txn = new TxnID(1, i);
            createOpenHeader(txn);
            assertThat(tb.appendBufferToTxn(txn, 0, payload("txn")).get()).isEqualTo(positionOf(txn));
            txns.add(txn);
        }
        return txns;
    }

    /** The header is read before the first append of a txn, and once more after its op record was written. */
    private static void awaitReadsOfFirstAppends(TxnMetadataStore spied, List<TxnID> txns) {
        for (TxnID txn : txns) {
            verify(spied, timeout(10_000).times(2)).getHeader(TxnIds.toKey(txn));
        }
    }

    private static Position positionOf(TxnID txn) {
        return PositionFactory.create(10, txn.getLeastSigBits());
    }

    /** Holds the deletes of op records back, to see which outcomes are stored together. */
    private final class HeldDeletes {
        private record Delete(List<OpRecord> records, CompletableFuture<Integer> result) {
        }

        private final List<Delete> pending = new ArrayList<>();
        private boolean holding = true;

        HeldDeletes(TxnMetadataStore spied) {
            doAnswer(inv -> {
                List<OpRecord> records = inv.getArgument(0);
                synchronized (pending) {
                    if (holding) {
                        Delete delete = new Delete(records, new CompletableFuture<>());
                        pending.add(delete);
                        return delete.result();
                    }
                }
                return txnStore.deleteOpsAtVersion(records);
            }).when(spied).deleteOpsAtVersion(any());
        }

        List<Integer> pending() {
            synchronized (pending) {
                return pending.stream().map(delete -> delete.records().size()).toList();
            }
        }

        /** Waits for the deletes of a turn, and returns the number of records of each. */
        List<Integer> nextTurn(int txns) {
            Awaitility.await().pollInterval(Duration.ofMillis(5))
                    .untilAsserted(() -> assertThat(pending()).hasSize(txns));
            return pending();
        }

        void fail(String txnIdKey) {
            synchronized (pending) {
                Delete delete = pending.stream()
                        .filter(d -> d.records().get(0).txnId().equals(txnIdKey)).findFirst().orElseThrow();
                pending.remove(delete);
                pending.add(new Delete(List.of(), delete.result()));
                delete.result().completeExceptionally(new MetadataStoreException("not connected"));
            }
        }

        /** Deletes the records of the turn. */
        void release() {
            List<Delete> turn;
            synchronized (pending) {
                turn = List.copyOf(pending);
                pending.clear();
            }
            turn.forEach(delete -> txnStore.deleteOpsAtVersion(delete.records())
                    .thenAccept(delete.result()::complete));
        }

        void stopHolding() {
            synchronized (pending) {
                holding = false;
            }
        }
    }

    private static void fail(TxnMetadataStore spied, Step step, Answer<?> answer) {
        switch (step) {
            case ABORTED_RECORD ->
                    doAnswer(answer).when(spied).putAbortedTxn(any(), any(), anyLong(), anyLong());
            case WATERMARK -> doAnswer(answer).when(spied).casSegmentWatermark(any(), any(), any());
            case DELETE -> doAnswer(answer).when(spied).deleteOpsAtVersion(any());
            default -> throw new IllegalArgumentException(step.toString());
        }
    }

    private static void assertVisible(MetadataTransactionBuffer tb, List<TxnID> aborted, List<TxnID> committed) {
        for (TxnID txn : aborted) {
            assertThat(tb.isTxnAborted(txn, positionOf(txn))).as("%s hidden", txn).isTrue();
        }
        for (TxnID txn : committed) {
            assertThat(tb.isTxnAborted(txn, positionOf(txn))).as("%s hidden", txn).isFalse();
        }
    }

    /** All of the segment's txns have ended. The second load has only the aborted records to go by. */
    private void assertEverythingIsStoredAfterALoad(List<TxnID> aborted, List<TxnID> committed) throws Exception {
        for (int i = 0; i < 2; i++) {
            MetadataTransactionBuffer tb = newBuffer(txnStore);
            assertVisible(tb, aborted, committed);
            assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getLastConfirmedEntry());
            Awaitility.await().untilAsserted(() -> assertThat(writeOpsOnSegment()).isZero());
            tb.closeAsync().get();
        }
        for (TxnID txn : aborted) {
            assertThat(txnStore.getAbortedTxn(SEGMENT, TxnIds.toKey(txn)).get()).as("record of %s", txn).isPresent();
        }
    }

    /** An abort is pruned with its data once it's stored: it was counted down as often as it was applied. */
    private void assertAbortsNotKeptForStoring(MetadataTransactionBuffer tb, List<TxnID> aborted) throws Exception {
        when(ledger.getFirstPosition()).thenReturn(PositionFactory.create(11, 0));
        Awaitility.await().untilAsserted(() -> {
            tb.pruneTrimmedAbortedTxns().get();
            for (TxnID txn : aborted) {
                assertThat(tb.isTxnAborted(txn, positionOf(txn))).as("%s kept", txn).isFalse();
            }
        });
    }

    private void mockBrokerExecutor(BiFunction<Runnable, Long, ScheduledFuture<?>> schedule) {
        ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        doAnswer(inv -> schedule.apply(inv.getArgument(0),
                inv.<TimeUnit>getArgument(2).toMillis(inv.getArgument(1))))
                .when(executor).schedule(any(Runnable.class), anyLong(), any());
        doAnswer(inv -> {
            inv.<Runnable>getArgument(0).run();
            return null;
        }).when(executor).execute(any());
        BrokerService brokerService = mock(BrokerService.class);
        PulsarService pulsar = mock(PulsarService.class);
        when(topic.getBrokerService()).thenReturn(brokerService);
        when(brokerService.getPulsar()).thenReturn(pulsar);
        when(pulsar.getExecutor()).thenReturn(executor);
        when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
    }

    private static CompletableFuture<Void> holdAbortedRecords(TxnMetadataStore spied) {
        CompletableFuture<Void> release = new CompletableFuture<>();
        doAnswer(inv -> release.thenCompose(__ -> callRealMethod(inv)))
                .when(spied).putAbortedTxn(any(), any(), anyLong(), anyLong());
        return release;
    }

    private static CompletableFuture<?> callRealMethod(InvocationOnMock inv) {
        try {
            return (CompletableFuture<?>) inv.callRealMethod();
        } catch (Throwable e) {
            return FutureUtil.failedFuture(e);
        }
    }

    /** Returns what delivers an event to the buffer that is created next with the store. */
    private static Runnable captureSegmentEvents(TxnMetadataStore spied) throws Exception {
        AtomicReference<Consumer<String>> listener = new AtomicReference<>();
        doAnswer(inv -> {
            listener.set(inv.getArgument(1));
            return inv.callRealMethod();
        }).when(spied).subscribeSegmentEvents(any(), any());
        return () -> listener.get().accept("event");
    }

    private long writeOpsOfTxns(List<TxnID> txns) throws Exception {
        long count = 0;
        for (TxnID txn : txns) {
            count += writeOpsOf(txn);
        }
        return count;
    }

    /** The previous owner's aborted record tells the outcome, and has to cover the message accepted meanwhile. */
    @Test
    public void abortFoundInTheAbortedRecordIsAppliedAlsoWhenAMessageIsAcceptedDuringTheRead() throws Exception {
        TxnID txn = new TxnID(1, 1);
        String key = TxnIds.toKey(txn);
        createOpenHeader(txn);
        txnStore.appendOp(key, new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        TxnMetadataStore held = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(held);
        // By the recovery, and once more right after it
        verify(held, timeout(10_000).times(2)).getHeader(key);
        abortTxn(txn);
        applyAsPreviousOwner(key, TxnState.ABORTED);
        txnStore.deleteHeader(key, txnStore.getHeader(key).get().orElseThrow().version()).get();
        CompletableFuture<Void> release = new CompletableFuture<>();
        doAnswer(inv -> txnStore.getAbortedTxn(SEGMENT, key).thenCombine(release, (aborted, __) -> aborted))
                .when(held).getAbortedTxn(SEGMENT, key);
        clearInvocations(held);

        tb.checkHoldingTxn();
        tb.checkHoldingTxn();
        verify(held, timeout(10_000)).getAbortedTxn(SEGMENT, key);
        Position accepted = tb.appendBufferToTxn(txn, 0, payload("a")).get();
        release.complete(null);

        // Without another check
        Awaitility.await().untilAsserted(() -> assertThat(tb.isTxnAborted(txn, accepted)).isTrue());
        verify(held).getHeader(key);
        Awaitility.await().untilAsserted(() -> assertThat(opRecords(key)).isEmpty());
        AbortedTxnRecord record = txnStore.getAbortedTxn(SEGMENT, key).get().orElseThrow().value();
        assertThat(PositionFactory.create(record.maxLedgerId(), record.maxEntryId())).isEqualTo(accepted);
    }

    /** The header tells the outcome, whatever this owner has written since the read began. */
    @Test
    public void commitFoundInTheHeaderIsAppliedAlsoWhenAMessageIsAcceptedDuringTheRead() throws Exception {
        TxnID txn = new TxnID(1, 1);
        String key = TxnIds.toKey(txn);
        createOpenHeader(txn);
        txnStore.appendOp(key, new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        TxnMetadataStore held = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(held);
        // By the recovery, and once more right after it
        verify(held, timeout(10_000).times(2)).getHeader(key);
        commitTxn(txn);
        CompletableFuture<Void> release = new CompletableFuture<>();
        doAnswer(inv -> txnStore.getHeader(key).thenCombine(release, (header, __) -> header))
                .when(held).getHeader(key);
        clearInvocations(held);

        tb.checkHoldingTxn();
        tb.checkHoldingTxn();
        verify(held).getHeader(key);
        Position accepted = tb.appendBufferToTxn(txn, 0, payload("a")).get();
        when(ledger.getLastConfirmedEntry()).thenReturn(accepted);
        release.complete(null);

        Awaitility.await().untilAsserted(() -> assertThat(tb.getCommittedTxnCount()).isOne());
        assertThat(tb.isTxnAborted(txn, accepted)).isFalse();
        assertThat(tb.getMaxReadPosition()).isEqualTo(accepted);
    }

    @Test(dataProvider = "outcomes")
    public void outcomeWithoutEventIsAppliedByTheSecondCheck(TxnState outcome) throws Exception {
        TxnMetadataStore spyStore = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(spyStore);
        TxnID txn = new TxnID(1, 1);
        createOpenHeader(txn);
        Position first = tb.appendBufferToTxn(txn, 0, payload("a")).get();
        end(txn, outcome);
        clearInvocations(spyStore);

        tb.checkHoldingTxn();
        verify(spyStore, never()).getHeader(any());
        assertThat(tb.getOngoingTxnCount()).isOne();
        tb.checkHoldingTxn();

        Awaitility.await().untilAsserted(() -> {
            assertThat(tb.getOngoingTxnCount()).isZero();
            assertThat(writeOpsOf(txn)).isZero();
        });
        assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getLastConfirmedEntry());
        assertThat(tb.isTxnAborted(txn, first)).isEqualTo(outcome == TxnState.ABORTED);
        verify(spyStore, times(1)).getHeader(TxnIds.toKey(txn));
    }

    @Test
    public void checkGoesOnUntilATxnIsOpen() throws Exception {
        TxnMetadataStore spyStore = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(spyStore);
        int ended = 200;
        List<TxnID> txns = new ArrayList<>();
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < ended + 2; i++) {
            TxnID txn = new TxnID(1, i);
            txns.add(txn);
            createOpenHeader(txn);
            positions.add(tb.appendBufferToTxn(txn, 0, payload("a")).get());
        }
        for (int i = 0; i < ended; i++) {
            end(txns.get(i), i % 2 == 0 ? TxnState.COMMITTED : TxnState.ABORTED);
        }
        // Ended too, but behind one that is open
        end(txns.get(ended + 1), TxnState.COMMITTED);
        clearInvocations(spyStore);

        tb.checkHoldingTxn();
        tb.checkHoldingTxn();

        Awaitility.await().untilAsserted(() -> {
            assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getPreviousPosition(positions.get(ended)));
            verify(spyStore).getHeader(TxnIds.toKey(txns.get(ended)));
        });
        verify(spyStore, never()).getHeader(TxnIds.toKey(txns.get(ended + 1)));
        assertThat(tb.getCommittedTxnCount()).isEqualTo(ended / 2);
        assertThat(tb.getAbortedTxnCount()).isEqualTo(ended / 2);
    }

    /** Which of the two is checked first isn't known, so both orders are covered by ending the one or the other. */
    @Test(dataProvider = "outcomes")
    public void checkOfTxnsFoundOpenAtRecovery(TxnState outcome) throws Exception {
        for (int endedFirst = 0; endedFirst < 2; endedFirst++) {
            List<TxnID> txns = List.of(new TxnID(2 + endedFirst, 1), new TxnID(2 + endedFirst, 2));
            for (TxnID txn : txns) {
                createOpenHeader(txn);
                txnStore.appendOp(TxnIds.toKey(txn), new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0, 0, null)).get();
            }
            MetadataTransactionBuffer tb = newBuffer(txnStore);
            assertThat(tb.getOngoingTxnCount()).isEqualTo(2);
            Position held = tb.getMaxReadPosition();

            end(txns.get(endedFirst), outcome);
            tb.checkHoldingTxn();
            tb.checkHoldingTxn();
            // The other one is open, so the readers are held in any case
            assertThat(tb.getMaxReadPosition()).isEqualTo(held);

            end(txns.get(1 - endedFirst), outcome);
            Awaitility.await().untilAsserted(() -> {
                tb.checkHoldingTxn();
                assertThat(tb.getOngoingTxnCount()).isZero();
                assertThat(writeOpsOnSegment()).isZero();
            });
            assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getLastConfirmedEntry());
            tb.closeAsync().get();
        }
    }

    @Test
    public void eventAndCheckApplyTheOutcomeOnce() throws Exception {
        TxnMetadataStore spyStore = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(spyStore);
        TxnID txn = new TxnID(1, 1);
        createOpenHeader(txn);
        tb.appendBufferToTxn(txn, 0, payload("a")).get();
        String key = TxnIds.toKey(txn);
        CompletableFuture<Void> readOfCheck = new CompletableFuture<>();
        AtomicInteger reads = new AtomicInteger();
        doAnswer(inv -> {
            CompletableFuture<?> read = (CompletableFuture<?>) inv.callRealMethod();
            return reads.getAndIncrement() == 0 ? readOfCheck.thenCompose(__ -> read) : read;
        }).when(spyStore).getHeader(key);
        tb.checkHoldingTxn();
        abortTxn(txn);
        tb.checkHoldingTxn();
        assertThat(reads).hasValue(1);

        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(key, TxnState.ABORTED)).get();
        Awaitility.await().untilAsserted(() -> assertThat(writeOpsOf(txn)).isZero());
        assertThatThrownBy(() -> tb.appendBufferToTxn(txn, 1, payload("b")).get())
                .hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
        readOfCheck.complete(null);

        TxnID next = new TxnID(1, 2);
        createOpenHeader(next);
        tb.appendBufferToTxn(next, 0, payload("c")).get();
        commitTxn(next);
        Awaitility.await().untilAsserted(() -> {
            tb.checkHoldingTxn();
            assertThat(tb.getOngoingTxnCount()).isZero();
        });
        assertThat(tb.getAbortedTxnCount()).isOne();
        verify(spyStore, times(1)).putAbortedTxn(any(), eq(key), anyLong(), anyLong());
    }

    @Test
    public void failedReadOfTheCheckIsRepeated() throws Exception {
        TxnMetadataStore spyStore = spy(txnStore);
        MetadataTransactionBuffer tb = newBuffer(spyStore);
        TxnID txn = new TxnID(1, 1);
        createOpenHeader(txn);
        tb.appendBufferToTxn(txn, 0, payload("a")).get();
        commitTxn(txn);
        doReturn(FutureUtil.failedFuture(new MetadataStoreException("injected"))).doCallRealMethod()
                .when(spyStore).getHeader(TxnIds.toKey(txn));

        tb.checkHoldingTxn();
        tb.checkHoldingTxn();
        Awaitility.await().untilAsserted(() -> {
            tb.checkHoldingTxn();
            assertThat(tb.getOngoingTxnCount()).isZero();
        });
    }

    /** Several first appends on their way have the same limit: the check has to stay with one of them. */
    @Test
    public void checkOfTxnsWithAppendsInProgress() throws Exception {
        MetadataTransactionBuffer tb = newBuffer(txnStore);
        List<AsyncCallbacks.AddEntryCallback> submitted = holdLedgerAppends();
        List<CompletableFuture<Position>> appends = new ArrayList<>();
        int count = 5;
        for (int i = 0; i < count; i++) {
            TxnID txn = new TxnID(1, i);
            createOpenHeader(txn);
            appendAndAwaitSubmission(tb, txn, appends, submitted);
            commitTxn(txn);
        }

        tb.checkHoldingTxn();
        tb.checkHoldingTxn();

        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isZero());
        for (int i = 0; i < count; i++) {
            confirm(submitted.get(i), i + 1);
        }
        assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.create(10, count));
    }

    @Test
    public void checkIsOnlyScheduledWhileATxnIsOpen() throws Exception {
        ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        ScheduledFuture<?> scheduled = mock(ScheduledFuture.class);
        List<Runnable> checks = Collections.synchronizedList(new ArrayList<>());
        doAnswer(inv -> {
            checks.add(inv.getArgument(0));
            return scheduled;
        }).when(executor).schedule(any(Runnable.class), anyLong(), any());
        doAnswer(inv -> {
            inv.<Runnable>getArgument(0).run();
            return null;
        }).when(executor).execute(any());
        BrokerService brokerService = mock(BrokerService.class);
        PulsarService pulsar = mock(PulsarService.class);
        when(topic.getBrokerService()).thenReturn(brokerService);
        when(brokerService.getPulsar()).thenReturn(pulsar);
        when(pulsar.getExecutor()).thenReturn(executor);
        when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());

        MetadataTransactionBuffer tb = newBuffer(txnStore);
        addPlainEntry(tb, payload("plain")).get();
        assertThat(checks).as("no transaction").isEmpty();

        TxnID first = new TxnID(1, 1);
        TxnID second = new TxnID(1, 2);
        createOpenHeader(first);
        createOpenHeader(second);
        tb.appendBufferToTxn(first, 0, payload("a")).get();
        tb.appendBufferToTxn(second, 0, payload("b")).get();
        assertThat(checks).as("two transactions").hasSize(1);
        checks.get(0).run();
        assertThat(checks).as("still open").hasSize(2);
        commitTxn(first);
        commitTxn(second);
        checks.get(1).run();
        Awaitility.await().untilAsserted(() -> assertThat(tb.getOngoingTxnCount()).isZero());
        assertThat(checks).as("none is open any more").hasSize(2);

        TxnID third = new TxnID(1, 3);
        createOpenHeader(third);
        tb.appendBufferToTxn(third, 0, payload("c")).get();
        // At the end of the second check, if that hasn't ended yet
        Awaitility.await().untilAsserted(() -> assertThat(checks).as("another transaction").hasSize(3));
        tb.closeAsync().get();
        verify(scheduled).cancel(false);
        checks.get(2).run();
        assertThat(checks).as("closed").hasSize(3);
    }

    private MetadataTransactionBuffer newBuffer(TxnMetadataStore metadata) throws Exception {
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, metadata);
        tb.checkIfTBRecoverCompletely().get();
        return tb;
    }

    private void end(TxnID txn, TxnState outcome) throws Exception {
        if (outcome == TxnState.COMMITTED) {
            commitTxn(txn);
        } else {
            abortTxn(txn);
        }
    }

    /** The ledger's appends of transactions from now on complete only when the test completes them. */
    private List<AsyncCallbacks.AddEntryCallback> holdLedgerAppends() {
        List<AsyncCallbacks.AddEntryCallback> submitted = Collections.synchronizedList(new ArrayList<>());
        doAnswer(inv -> {
            submitted.add(inv.getArgument(1));
            return null;
        }).when(ledger).asyncAddEntry(any(ByteBuf.class), any(), any());
        return submitted;
    }

    private void appendAndAwaitSubmission(MetadataTransactionBuffer tb, TxnID txn,
                                          List<CompletableFuture<Position>> appends,
                                          List<AsyncCallbacks.AddEntryCallback> submitted) {
        int before = submitted.size();
        appends.add(tb.appendBufferToTxn(txn, 0, payload("a")));
        Awaitility.await().untilAsserted(() -> assertThat(submitted).hasSize(before + 1));
    }

    private void confirm(AsyncCallbacks.AddEntryCallback append, long entryId) {
        Position position = PositionFactory.create(10, entryId);
        when(ledger.getLastConfirmedEntry()).thenReturn(position);
        append.addComplete(position, null, null);
    }

    private void endAndPublishEvent(TxnID txn, TxnState outcome) throws Exception {
        end(txn, outcome);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(txn), outcome)).get();
    }

    private long writeOpsOf(TxnID txn) throws Exception {
        List<GetResult> ops = Collections.synchronizedList(new ArrayList<>());
        txnStore.listWritesBySegment(SEGMENT, ScanConsumer.collectInto(ops)).get();
        return ops.stream().filter(op -> TxnIds.toKey(txn).equals(TxnPaths.txnIdFromOpPath(op.getStat().getPath())))
                .count();
    }

    private int writeOpsOnSegment() throws Exception {
        List<GetResult> ops = Collections.synchronizedList(new ArrayList<>());
        txnStore.listWritesBySegment(SEGMENT, ScanConsumer.collectInto(ops)).get();
        return ops.size();
    }

    /**
     * Aborted txns whose aborted records the previous owner hasn't stored: only their op records are left. They must be
     * known as aborted when the topic is told what is readable, which is before their outcomes are applied.
     */
    @Test
    public void recoveryDiscoveredAbortedTxns_filteredWhenTheTopicCanRead() throws Exception {
        List<TxnID> aborted = List.of(new TxnID(7, 42), new TxnID(7, 43));
        for (TxnID txn : aborted) {
            createOpenHeader(txn);
            abortTxn(txn);
            txnStore.appendOp(TxnIds.toKey(txn), new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        }
        // Until the test has the buffer
        TxnMetadataStore held = spy(txnStore);
        CompletableFuture<Void> scan = new CompletableFuture<>();
        doAnswer(inv -> scan.thenCompose(__ -> callRealMethod(inv))).when(held).listWritesBySegment(any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, held);
        List<Boolean> filtered = Collections.synchronizedList(new ArrayList<>());
        doAnswer(inv -> {
            aborted.forEach(txn -> filtered.add(tb.isTxnAborted(txn, PositionFactory.create(10, 0))));
            return null;
        }).when(topic).updateLastDispatchablePosition(any());

        scan.complete(null);
        tb.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);

        assertThat(filtered).hasSizeGreaterThanOrEqualTo(2).containsOnly(true);
        aborted.forEach(txn -> assertThat(tb.isTxnAborted(txn, PositionFactory.create(10, 0))).isTrue());
    }

    @Test
    public void recoveryDiscoveredAbortedTxn_persistsAbortedRecordAtSegmentLac() throws Exception {
        // Regression for the prune-key bug: a recovery-discovered aborted txn has unknown
        // positions, so persistAbortedRecord falls back to the segment LAC — NOT the durable
        // watermark. The txn's data sits above the watermark, so keying the record on the
        // watermark would let trim-pruning drop it while the data is still readable.
        TxnID abortedTxn = new TxnID(8, 99);
        String txnIdKey = TxnIds.toKey(abortedTxn);
        createOpenHeader(abortedTxn);
        abortTxn(abortedTxn);
        txnStore.appendOp(txnIdKey, new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        // Watermark (5,0) is well below the segment LAC (10,0).
        txnStore.casSegmentWatermark(SEGMENT,
                new org.apache.pulsar.broker.transaction.metadata.SegmentWatermark(5, 0),
                Optional.of(-1L)).get();

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        // The aborted record is persisted on stateTail after recovery completes; await it and
        // assert its stored max position is the LAC (10,0), not the watermark (5,0).
        Awaitility.await().untilAsserted(() -> {
            var opt = store.get(TxnPaths.segmentAbortedTxnPath(SEGMENT, txnIdKey)).get();
            assertThat(opt).isPresent();
            AbortedTxnRecord rec = TxnMetadataStore.fromJson(opt.get().getValue(), AbortedTxnRecord.class);
            assertThat(rec.maxLedgerId()).isEqualTo(10L);
            assertThat(rec.maxEntryId()).isEqualTo(0L);
        });
    }

    @Test
    public void publishOrdering_opRecordWrittenBeforeMlAppend() throws Exception {
        // The orphan-elimination invariant: when appendBufferToTxn returns, both /txn/op and
        // the ML entry exist. With the reversed ordering, the op record is written first; if
        // the ML append then fails, the op record is still present and the TC's timeout sweep
        // will abort the txn and clean up. The reverse — entry without op — cannot happen by
        // construction.

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        tb.appendBufferToTxn(txnId, 0, payload("a")).get();

        // /txn/op record should exist for this txn on this segment.
        java.util.List<TxnOp> hits = new java.util.ArrayList<>();
        txnStore.listWritesBySegment(SEGMENT,
                new org.apache.pulsar.metadata.api.ScanConsumer() {
                    @Override
                    public void onNext(org.apache.pulsar.metadata.api.GetResult r) {
                        hits.add(TxnMetadataStore.fromJson(r.getValue(), TxnOp.class));
                    }
                    @Override public void onError(Throwable t) { }
                    @Override public void onCompleted() { }
                }).get();
        assertThat(hits).hasSize(1);
        assertThat(hits.get(0).getKind()).isEqualTo(TxnOpKind.WRITE);
        // The WRITE op record carries sentinel positions (0/0); positions live in TB's
        // in-memory tracking, not in the op record.
        assertThat(hits.get(0).getLedgerId()).isZero();
        assertThat(hits.get(0).getEntryId()).isZero();
    }

    @Test
    public void publishOrdering_entriesLandInPublishOrderWhenOpRecordsAreWrittenOutOfOrder() throws Exception {
        // The op records of concurrent appends can be written in any order: on a store without native
        // sequence keys, two appends to a txn race on its sequence counter and the loser retries. The
        // entries must still land, and the publishes be acknowledged, in publish order: a producer
        // acknowledged out of order drops its connection and re-sends its pending messages.
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Void> firstOpRecordHeld = new CompletableFuture<>();
        TxnMetadataStore store = holdingFirstOpRecordWrite(firstOpRecordHeld);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        tb.checkIfTBRecoverCompletely().get();

        var firstTrace = new PublishTrace(0);
        var secondTrace = new PublishTrace(0);
        var firstContext = mock(PublishContext.class);
        var secondContext = mock(PublishContext.class);
        when(firstContext.getPublishTrace()).thenReturn(firstTrace);
        when(secondContext.getPublishTrace()).thenReturn(secondTrace);
        ByteBuf firstBytes = payload("a");
        ByteBuf secondBytes = payload("b");
        CompletableFuture<Position> first = tb.appendBufferToTxn(txnId, 0, firstBytes, firstContext);
        CompletableFuture<Position> second = tb.appendBufferToTxn(txnId, 1, secondBytes, secondContext);

        // The in-memory store has written the second op record, while the first one is held back.
        verify(store, times(2)).appendOp(any(), any());
        assertThat(second).as("the append whose op record is written first").isNotDone();
        verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), any(), any());

        firstOpRecordHeld.complete(null);
        assertThat(first.get()).isLessThan(second.get());
        verify(ledger).asyncAddEntry(eq(firstBytes), any(), eq(firstContext));
        verify(ledger).asyncAddEntry(eq(secondBytes), any(), eq(secondContext));
        for (var trace : List.of(firstTrace, secondTrace)) {
            long now = System.nanoTime();
            assertThat(trace.receipt(SEGMENT, now, now)).contains("topic_v5_txn", "transaction_buffer_write_op_record",
                    "transaction_buffer_publish_queue", "transaction_buffer_handoff_lock_wait",
                    "transaction_buffer_track_position");
        }
        firstBytes.release();
        secondBytes.release();
    }

    @Test
    public void publishOrdering_metadataFailureRejectsTheQueuedPublishGeneration() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Stat> firstOpRecordWrite = new CompletableFuture<>();
        TxnMetadataStore store = spy(txnStore);
        doReturn(firstOpRecordWrite).doCallRealMethod().when(store).appendOp(any(), any());
        List<CompletableFuture<Void>> closes = captureTopicCloses();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        tb.checkIfTBRecoverCompletely().get();
        ByteBuf firstBytes = payload("a");
        ByteBuf secondBytes = payload("b");
        ByteBuf plainBytes = payload("plain");
        try {
            CompletableFuture<Position> first = tb.appendBufferToTxn(txnId, 120, firstBytes);
            CompletableFuture<Position> second = tb.appendBufferToTxn(txnId, 121, secondBytes);
            AtomicInteger plainCallbacks = new AtomicInteger();
            CompletableFuture<Position> plain = addPlainEntry(tb, plainBytes, plainCallbacks);
            assertThat(second).isNotDone();
            MetadataStoreException injected = new MetadataStoreException("injected pre-ledger failure");
            firstOpRecordWrite.completeExceptionally(injected);
            assertThatThrownBy(first::get).hasCause(injected);
            assertThatThrownBy(second::get).hasCause(injected);
            assertThatThrownBy(plain::get).hasRootCauseInstanceOf(MetadataStoreException.class);
            verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), any(), any());
            verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
            assertThat(firstBytes.refCnt()).isOne();
            assertThat(secondBytes.refCnt()).isOne();
            assertThat(plainBytes.refCnt()).isOne();
            assertThat(plainCallbacks).hasValue(1);
            assertThat(closes).hasSize(1);
            verify(topic, times(1)).close(true);
            closes.get(0).complete(null);
            verify(topic, times(1)).close(true);
            assertThat(plainCallbacks).hasValue(1);

            // A loaded replacement buffer has a new ordering generation. No permanent poisoned
            // tail or persisted format change prevents its lower sequence from reaching the ledger.
            MetadataTransactionBuffer replacement = new MetadataTransactionBuffer(topic, store);
            replacement.checkIfTBRecoverCompletely().get();
            ByteBuf retry = payload("a");
            try {
                assertThat(replacement.appendBufferToTxn(txnId, 120, retry).get())
                        .isEqualTo(PositionFactory.create(10, 1));
            } finally {
                retry.release();
                replacement.closeAsync().get();
            }
        } finally {
            firstBytes.release();
            secondBytes.release();
            plainBytes.release();
            tb.closeAsync().get();
        }
    }

    @Test
    public void publishOrdering_queuedFailureDoesNotWaitForAnotherMetadataWriteOrClose() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Stat> firstWrite = new CompletableFuture<>();
        CompletableFuture<Stat> laterWrite = new CompletableFuture<>();
        TxnMetadataStore store = spy(txnStore);
        doReturn(firstWrite, laterWrite).when(store).appendOp(any(), any());
        List<CompletableFuture<Void>> closes = captureTopicCloses();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        tb.checkIfTBRecoverCompletely().get();
        ByteBuf firstBytes = payload("first");
        ByteBuf laterBytes = payload("later");
        try {
            CompletableFuture<Position> first = tb.appendBufferToTxn(txnId, 120, firstBytes);
            CompletableFuture<Position> later = tb.appendBufferToTxn(txnId, 121, laterBytes);
            AtomicInteger laterCompletions = new AtomicInteger();
            later.whenComplete((__, error) -> laterCompletions.incrementAndGet());
            MetadataStoreException injected = new MetadataStoreException("metadata unavailable");
            firstWrite.completeExceptionally(injected);
            assertThatThrownBy(first::get).hasCause(injected);
            assertThat(later).isCompletedExceptionally();
            assertThatThrownBy(later::get).hasCause(injected);
            assertThat(laterWrite).isNotDone();
            laterWrite.completeExceptionally(new MetadataStoreException("late metadata failure"));
            assertThat(laterCompletions).hasValue(1);
            assertThat(closes).hasSize(1);
            verify(topic, times(1)).close(true);
            assertThat(firstBytes.refCnt()).isOne();
            assertThat(laterBytes.refCnt()).isOne();
        } finally {
            laterWrite.completeExceptionally(new MetadataStoreException("late metadata failure"));
            firstBytes.release();
            laterBytes.release();
            tb.closeAsync().get();
        }
    }

    @Test
    public void publishOrdering_metadataStoreReentryCannotPassTheFailedFirstPublish() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Stat> firstWrite = new CompletableFuture<>();
        TxnMetadataStore store = spy(txnStore);
        AtomicReference<MetadataTransactionBuffer> buffer = new AtomicReference<>();
        AtomicReference<CompletableFuture<Position>> reentered = new AtomicReference<>();
        AtomicInteger writes = new AtomicInteger();
        List<CompletableFuture<Void>> closes = captureTopicCloses();
        ByteBuf firstBytes = payload("first");
        ByteBuf laterBytes = payload("reentered");
        doAnswer(invocation -> {
            if (writes.getAndIncrement() == 0) {
                reentered.set(buffer.get().appendBufferToTxn(txnId, 121, laterBytes));
                return firstWrite;
            }
            return invocation.callRealMethod();
        }).when(store).appendOp(any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        buffer.set(tb);
        tb.checkIfTBRecoverCompletely().get();
        try {
            CompletableFuture<Position> first = tb.appendBufferToTxn(txnId, 120, firstBytes);
            assertThat(reentered.get()).isNotDone();
            verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), any(), any());
            MetadataStoreException injected = new MetadataStoreException("reentered metadata failure");
            firstWrite.completeExceptionally(injected);
            assertThatThrownBy(first::get).hasCause(injected);
            assertThatThrownBy(() -> reentered.get().get()).hasCause(injected);
            assertThat(closes).hasSize(1);
            assertThat(firstBytes.refCnt()).isOne();
            assertThat(laterBytes.refCnt()).isOne();
            verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), any(), any());
        } finally {
            firstBytes.release();
            laterBytes.release();
            tb.closeAsync().get();
        }
    }

    @Test
    public void publishOrdering_closeAdmissionPrecedesFailureCallbacks() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        captureTopicCloses();
        AtomicBoolean closeStarted = new AtomicBoolean();
        CompletableFuture<Void> close = new CompletableFuture<>();
        when(topic.close(true)).thenAnswer(invocation -> {
            closeStarted.set(true);
            return close;
        });
        TxnMetadataStore store = spy(txnStore);
        CompletableFuture<Stat> nativeWrite = new CompletableFuture<>();
        doReturn(nativeWrite).when(store).appendOp(any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        tb.checkIfTBRecoverCompletely().get();
        ByteBuf bytes = payload("first");
        AtomicReference<Boolean> closeAtFailure = new AtomicReference<>();
        try {
            CompletableFuture<Position> append = tb.appendBufferToTxn(txnId, 120, bytes);
            append.whenComplete((__, error) -> closeAtFailure.set(closeStarted.get()));
            MetadataStoreException injected = new MetadataStoreException("metadata unavailable");
            nativeWrite.completeExceptionally(injected);
            assertThatThrownBy(append::get).hasCause(injected);
            assertThat(closeAtFailure.get()).as("topic admission must close before the failed send callback").isTrue();
            assertThat(close).as("the send failure need not await asynchronous close completion").isNotDone();
            assertThat(bytes.refCnt()).isOne();
            verify(topic, times(1)).close(true);
        } finally {
            close.complete(null);
            bytes.release();
            tb.closeAsync().get();
        }
    }

    @Test
    public void publishOrdering_synchronousCloseFailurePreservesTheOriginalMetadataFailure() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        captureTopicCloses();
        doThrow(new RejectedExecutionException("close rejected")).when(topic).close(true);
        TxnMetadataStore store = spy(txnStore);
        MetadataStoreException injected = new MetadataStoreException("metadata unavailable");
        doReturn(CompletableFuture.failedFuture(injected)).when(store).appendOp(any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        tb.checkIfTBRecoverCompletely().get();
        ByteBuf bytes = payload("first");
        try {
            assertThatThrownBy(() -> tb.appendBufferToTxn(txnId, 120, bytes).get()).hasCause(injected);
            assertThat(bytes.refCnt()).isOne();
            verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), any(), any());
        } finally {
            bytes.release();
            tb.closeAsync().get();
        }
    }

    @Test
    public void publishOrdering_appendQueuedPastTheAbortOfItsTxnIsRejected() throws Exception {
        // An append whose op record is written waits for the appends before it. An abort of its txn
        // applied meanwhile records the positions known then (none here, so the LAC): an entry
        // appended afterwards would sit above the aborted record, and be read as committed once the
        // record is pruned because the ledger trimmed past it.
        TxnID heldTxn = new TxnID(1, 1);
        TxnID abortedTxn = new TxnID(1, 2);
        createOpenHeader(heldTxn);
        createOpenHeader(abortedTxn);
        CompletableFuture<Void> firstOpRecordHeld = new CompletableFuture<>();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic,
                holdingFirstOpRecordWrite(firstOpRecordHeld));
        tb.checkIfTBRecoverCompletely().get();

        CompletableFuture<Position> first = tb.appendBufferToTxn(heldTxn, 0, payload("a"));
        CompletableFuture<Position> second = tb.appendBufferToTxn(abortedTxn, 0, payload("b"));
        abortTxn(abortedTxn);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(abortedTxn), TxnState.ABORTED)).get();
        Awaitility.await().untilAsserted(() -> assertThat(tb.getAbortedTxnCount()).isOne());

        firstOpRecordHeld.complete(null);
        assertThat(first.get()).isEqualTo(PositionFactory.create(10, 1));
        assertThatThrownBy(second::get).hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
        verify(ledger, times(1)).asyncAddEntry(any(ByteBuf.class), any(), any());
    }

    @Test
    public void publishOrdering_plainEntriesLandAfterTheTransactionalAppendsPublishedBeforeThem() throws Exception {
        // A transactional append writes its op record before its entry goes to the ledger, while a non-transactional
        // entry would go right away. One published after a pending append must still land, and its publish be
        // acknowledged, after it: a producer acknowledged out of order drops its connection and re-sends.
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Void> opRecordHeld = new CompletableFuture<>();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, holdingFirstOpRecordWrite(opRecordHeld));
        tb.checkIfTBRecoverCompletely().get();

        CompletableFuture<Position> txnAppend = tb.appendBufferToTxn(txnId, 0, payload("a"));
        ByteBuf plain = payload("b");
        CompletableFuture<Position> plainAdd = addPlainEntry(tb, plain);
        CompletableFuture<Position> laterPlainAdd = addPlainEntry(tb, payload("c"));
        // The publisher releases the entry once the publish call returns: the buffer holds it until it adds it.
        plain.release();
        assertThat(plain.refCnt()).isOne();
        assertThat(plainAdd).isNotDone();
        verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());

        opRecordHeld.complete(null);
        assertThat(txnAppend.get()).isEqualTo(PositionFactory.create(10, 1));
        assertThat(plainAdd).isCompletedWithValue(PositionFactory.create(10, 2));
        assertThat(laterPlainAdd).isCompletedWithValue(PositionFactory.create(10, 3));
        assertThat(plain.refCnt()).isZero();
    }

    @Test
    public void publishOrdering_plainEntryGoesStraightToTheLedgerWhenNoAppendIsPending() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        ByteBuf plain = payload("a");
        assertThat(addPlainEntry(tb, plain)).isCompletedWithValue(PositionFactory.create(10, 1));
        assertThat(plain.refCnt()).as("not retained by the buffer").isOne();
        // The in-memory store writes the op record right away, so the append's entry is already in the ledger.
        assertThat(tb.appendBufferToTxn(txnId, 0, payload("b"))).isCompletedWithValue(PositionFactory.create(10, 2));
        assertThat(addPlainEntry(tb, payload("c"))).isCompletedWithValue(PositionFactory.create(10, 3));
    }

    @Test
    public void publishOrdering_permanentTxnRejectionDoesNotHoldUpThePlainEntriesBehindIt() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Stat> opRecordWrite = new CompletableFuture<>();
        TxnMetadataStore store = spy(txnStore);
        doReturn(opRecordWrite).when(store).appendOp(any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        tb.checkIfTBRecoverCompletely().get();
        ByteBuf txnBytes = payload("a");
        ByteBuf firstPlain = payload("b");
        ByteBuf secondPlain = payload("c");
        try {
            CompletableFuture<Position> txnAppend = tb.appendBufferToTxn(txnId, 0, txnBytes);
            CompletableFuture<Position> firstAdd = addPlainEntry(tb, firstPlain);
            CompletableFuture<Position> secondAdd = addPlainEntry(tb, secondPlain);
            assertThat(firstAdd).isNotDone();
            assertThat(secondAdd).isNotDone();

            // A typed terminal rejection is a permanent SDK failure, not a retryable sequence gap.
            opRecordWrite.completeExceptionally(new BrokerServiceException.NotAllowedException("TxnConflict"));
            assertThatThrownBy(txnAppend::get).hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
            assertThat(firstAdd).isCompletedWithValue(PositionFactory.create(10, 1));
            assertThat(secondAdd).isCompletedWithValue(PositionFactory.create(10, 2));
            verify(topic, never()).close(true);
            assertThat(txnBytes.refCnt()).isOne();
            assertThat(firstPlain.refCnt()).isOne();
            assertThat(secondPlain.refCnt()).isOne();
        } finally {
            txnBytes.release();
            firstPlain.release();
            secondPlain.release();
            tb.closeAsync().get();
        }
    }

    @Test
    public void publishOrdering_burstQueuedBehindAWrittenOpRecordIsHandedOverWithoutGrowingTheStack()
            throws Exception {
        // The publishes queued behind a pending op-record write all go once it completes, on the thread
        // completing it: handing each one over from the callback of the one before overflows the stack.
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Void> opRecordHeld = new CompletableFuture<>();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, holdingFirstOpRecordWrite(opRecordHeld));
        tb.checkIfTBRecoverCompletely().get();
        ByteBuf txnBytes = payload("txn");
        List<ByteBuf> plainBytes = new ArrayList<>();
        try {
            CompletableFuture<Position> txnAppend = tb.appendBufferToTxn(txnId, 0, txnBytes);
            AtomicInteger plainCallbacks = new AtomicInteger();
            List<CompletableFuture<Position>> plainAdds = addPlainEntryBurst(tb, plainBytes, plainCallbacks);
            assertThat(plainAdds).noneMatch(CompletableFuture::isDone);

            opRecordHeld.complete(null);

            assertThat(txnAppend.get()).isEqualTo(PositionFactory.create(10, 1));
            assertThat(plainCallbacks).hasValue(PUBLISH_BURST);
            for (int i = 0; i < PUBLISH_BURST; i++) {
                assertThat(plainAdds.get(i)).isCompletedWithValue(PositionFactory.create(10, i + 2));
                assertThat(plainBytes.get(i).refCnt()).as("released by the buffer").isOne();
            }
            assertThat(txnBytes.refCnt()).isOne();
        } finally {
            txnBytes.release();
            plainBytes.forEach(ByteBuf::release);
            tb.closeAsync().get();
        }
    }

    @Test
    public void publishOrdering_burstQueuedBehindAFailedOpRecordIsRejectedWithoutGrowingTheStack()
            throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Stat> opRecordWrite = new CompletableFuture<>();
        TxnMetadataStore store = spy(txnStore);
        doReturn(opRecordWrite).when(store).appendOp(any(), any());
        captureTopicCloses();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        tb.checkIfTBRecoverCompletely().get();
        ByteBuf txnBytes = payload("txn");
        List<ByteBuf> plainBytes = new ArrayList<>();
        try {
            CompletableFuture<Position> txnAppend = tb.appendBufferToTxn(txnId, 0, txnBytes);
            AtomicInteger plainCallbacks = new AtomicInteger();
            List<CompletableFuture<Position>> plainAdds = addPlainEntryBurst(tb, plainBytes, plainCallbacks);
            assertThat(plainAdds).noneMatch(CompletableFuture::isDone);

            MetadataStoreException injected = new MetadataStoreException("injected pre-ledger failure");
            opRecordWrite.completeExceptionally(injected);

            assertThatThrownBy(txnAppend::get).hasCause(injected);
            assertThat(plainCallbacks).hasValue(PUBLISH_BURST);
            for (int i = 0; i < PUBLISH_BURST; i++) {
                assertThat(plainAdds.get(i)).isCompletedExceptionally();
                assertThat(plainBytes.get(i).refCnt()).as("released by the buffer").isOne();
            }
            assertThatThrownBy(plainAdds.get(PUBLISH_BURST - 1)::get)
                    .hasRootCauseInstanceOf(MetadataStoreException.class);
            verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
            verify(topic, times(1)).close(true);
            assertThat(txnBytes.refCnt()).isOne();
        } finally {
            txnBytes.release();
            plainBytes.forEach(ByteBuf::release);
            tb.closeAsync().get();
        }
    }

    // ---- helpers -----------------------------------------------------------

    /** Enough publishes queued at once to overflow the stack if each is handed over by the one before. */
    private static final int PUBLISH_BURST = 4096;

    /** Queue {@link #PUBLISH_BURST} non-transactional entries, adding each one's bytes to {@code entries}. */
    private List<CompletableFuture<Position>> addPlainEntryBurst(MetadataTransactionBuffer tb, List<ByteBuf> entries,
                                                                 AtomicInteger callbacks) {
        List<CompletableFuture<Position>> adds = new ArrayList<>(PUBLISH_BURST);
        for (int i = 0; i < PUBLISH_BURST; i++) {
            ByteBuf entry = payload("plain-" + i);
            entries.add(entry);
            adds.add(addPlainEntry(tb, entry, callbacks));
        }
        return adds;
    }

    private List<CompletableFuture<Void>> captureTopicCloses() {
        ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getExecutor()).thenReturn(executor);
        when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
        BrokerService broker = mock(BrokerService.class);
        when(broker.getPulsar()).thenReturn(pulsar);
        when(topic.getBrokerService()).thenReturn(broker);
        List<CompletableFuture<Void>> closes = new ArrayList<>();
        when(topic.close(true)).thenAnswer(invocation -> {
            CompletableFuture<Void> closing = new CompletableFuture<>();
            closes.add(closing);
            return closing;
        });
        return closes;
    }

    private static ByteBuf payload(String s) {
        return Unpooled.copiedBuffer(s.getBytes());
    }

    /** {@link #txnStore}, with the first op-record write completing only once {@code release} does. */
    private TxnMetadataStore holdingFirstOpRecordWrite(CompletableFuture<Void> release) {
        AtomicInteger opRecordWrites = new AtomicInteger();
        TxnMetadataStore store = spy(txnStore);
        doAnswer(inv -> {
            CompletableFuture<?> written = (CompletableFuture<?>) inv.callRealMethod();
            return opRecordWrites.getAndIncrement() == 0
                    ? written.thenCombine(release, (stat, __) -> stat) : written;
        }).when(store).appendOp(any(), any());
        return store;
    }

    /** Add a non-transactional entry through the buffer, as a publish on the topic does. */
    private CompletableFuture<Position> addPlainEntry(MetadataTransactionBuffer tb, ByteBuf entry) {
        return addPlainEntry(tb, entry, null);
    }

    private CompletableFuture<Position> addPlainEntry(MetadataTransactionBuffer tb, ByteBuf entry,
                                                     AtomicInteger callbacks) {
        CompletableFuture<Position> added = new CompletableFuture<>();
        tb.addEntryInPublishOrder(ledger, entry, 1, new AsyncCallbacks.AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                if (callbacks != null) {
                    callbacks.incrementAndGet();
                }
                added.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                if (callbacks != null) {
                    callbacks.incrementAndGet();
                }
                added.completeExceptionally(exception);
            }
        }, null);
        return added;
    }

    /** A non-transactional publish at {@code 10:entryId}, the last entry of the segment from then on. */
    private void publish(MetadataTransactionBuffer tb, long entryId) {
        Position position = PositionFactory.create(10, entryId);
        when(ledger.getLastConfirmedEntry()).thenReturn(position);
        tb.syncMaxReadPositionForNormalPublish(position, false);
    }

    private List<GetResult> opRecords(String txnIdKey) throws Exception {
        List<GetResult> records = new ArrayList<>();
        txnStore.listOpsByTxn(txnIdKey, ScanConsumer.collectInto(records)).get();
        return records;
    }

    private void deleteOpRecords(String txnIdKey) throws Exception {
        txnStore.deleteOps(opRecords(txnIdKey).stream()
                .map(r -> new OpRecord(r.getStat().getPath(), txnIdKey, r.getStat().getVersion())).toList()).get();
    }

    private void createOpenHeader(TxnID txnId) throws Exception {
        txnStore.createHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.OPEN, Duration.ofMillis(60_000),
                        Instant.ofEpochMilli(1000), null, null)).get();
    }

    private void commitTxn(TxnID txnId) throws Exception {
        var v = txnStore.getHeader(TxnIds.toKey(txnId)).get().orElseThrow();
        var h = v.value();
        txnStore.updateHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.COMMITTED, h.getTimeout(), h.getCreatedAt(), Instant.now(), null),
                v.version()).get();
    }

    private void abortTxn(TxnID txnId) throws Exception {
        var v = txnStore.getHeader(TxnIds.toKey(txnId)).get().orElseThrow();
        var h = v.value();
        txnStore.updateHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.ABORTED, h.getTimeout(), h.getCreatedAt(), Instant.now(), null),
                v.version()).get();
    }

    private ManagedLedger mockManagedLedger() {
        ManagedLedger ml = mock(ManagedLedger.class);
        when(ml.getLedgersInfo()).thenReturn(new TreeMap<>());
        when(ml.getLastConfirmedEntry()).thenReturn(PositionFactory.create(10, 0));
        // asyncAddEntry: synthesize a unique increasing position, invoke addComplete.
        doAnswer(inv -> {
            AsyncCallbacks.AddEntryCallback cb = inv.getArgument(1);
            Position p = PositionFactory.create(10, nextEntryId.getAndIncrement());
            cb.addComplete(p, inv.getArgument(0), inv.getArgument(2));
            return null;
        }).when(ml).asyncAddEntry(any(ByteBuf.class), any(), any());
        doAnswer(inv -> {
            AsyncCallbacks.AddEntryCallback cb = inv.getArgument(2);
            Position p = PositionFactory.create(10, nextEntryId.getAndIncrement());
            cb.addComplete(p, inv.getArgument(0), inv.getArgument(3));
            return null;
        }).when(ml).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
        when(ml.getPreviousPosition(any())).thenAnswer(inv -> {
            Position p = inv.getArgument(0);
            return PositionFactory.create(p.getLedgerId(), p.getEntryId() - 1);
        });
        doAnswer(inv -> {
            inv.<AsyncCallbacks.UpdatePropertiesCallback>getArgument(1)
                    .updatePropertiesComplete(inv.getArgument(0), inv.getArgument(2));
            return null;
        }).when(ml).asyncSetProperties(any(), any(), any());
        return ml;
    }

    private PersistentTopic mockTopic(String name, ManagedLedger ml) {
        PersistentTopic t = mock(PersistentTopic.class);
        when(t.getName()).thenReturn(name);
        when(t.getManagedLedger()).thenReturn(ml);
        when(t.getMaxReadPositionCallBack()).thenReturn(null);
        return t;
    }

    @SuppressWarnings("unused") // referenced from Optional to suppress unused-imports
    private static <T> Optional<T> emptyOpt() {
        return Optional.empty();
    }
}
