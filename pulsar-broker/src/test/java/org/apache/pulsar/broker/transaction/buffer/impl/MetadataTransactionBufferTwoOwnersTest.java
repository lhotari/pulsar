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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.oxia.testcontainers.OxiaContainer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.metadata.AbortedTxnRecord;
import org.apache.pulsar.broker.transaction.metadata.TxnEvent;
import org.apache.pulsar.broker.transaction.metadata.TxnHeader;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnState;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A broker that hasn't noticed that another one has taken its segment over applies the abort of a transaction with
 * entries of both. Each owner has its own managed ledger factory on a mocked BookKeeper, and the transactions are
 * stored in Oxia.
 */
public class MetadataTransactionBufferTwoOwnersTest extends MockedBookKeeperTestCase {

    private static final String SEGMENT = "segment://public/default/topic/0000-ffff-0";
    private static final TxnID TXN = new TxnID(1, 1);
    private static final String TXN_KEY = TxnIds.toKey(TXN);
    private static final TxnID OTHER_TXN = new TxnID(1, 2);

    private OxiaContainer oxiaServer;
    private MetadataStore store;
    private TxnMetadataStore txnStore;
    private final List<ManagedLedgerFactoryImpl> laterFactories = new ArrayList<>();

    @BeforeClass(alwaysRun = true)
    public void startOxia() {
        oxiaServer = OxiaTestServer.start(1);
    }

    @AfterClass(alwaysRun = true)
    public void stopOxia() {
        if (oxiaServer != null) {
            oxiaServer.close();
            oxiaServer = null;
        }
    }

    @BeforeMethod(alwaysRun = true, dependsOnMethods = "setUp")
    public void openTxn() throws Exception {
        store = MetadataStoreFactory.create("oxia://" + oxiaServer.getServiceAddress(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        txnStore = new TxnMetadataStore(store);
        // The server is shared by the tests of the class
        store.deleteRecursive("/txn").get();
        txnStore.createHeader(TXN_KEY, new TxnHeader(TxnState.OPEN, Duration.ofMinutes(1), Instant.now(), null, null))
                .get();
    }

    @Override
    protected void cleanUpTestCase() throws Exception {
        for (ManagedLedgerFactoryImpl laterFactory : laterFactories) {
            laterFactory.shutdownAsync().get(10, TimeUnit.SECONDS);
        }
        laterFactories.clear();
    }

    @AfterMethod(alwaysRun = true)
    public void closeStore() throws Exception {
        if (store != null) {
            store.close();
            store = null;
        }
    }

    /** The new owner is gone before it has applied the abort. The next one must still find its entry. */
    @Test
    public void entryOfNewOwnerStaysHiddenAfterPreviousOwnerStoredTheAbort() throws Exception {
        ManagedLedgerImpl previousLedger = (ManagedLedgerImpl) factory.open("segment");
        previousLedger.openCursor("sub");
        MetadataTransactionBuffer previous = recoveredBuffer(previousLedger, txnStore);
        Position ofPrevious = append(previous);
        List<String> opRecordsOfPrevious = opRecords();

        ManagedLedgerImpl newLedger = openAsNextOwner();
        TxnMetadataStore newOwnersStore = spy(txnStore);
        MetadataTransactionBuffer newOwner = recoveredBuffer(newLedger, newOwnersStore);
        Position ofNewOwner = append(newOwner);
        assertThat(ofNewOwner.getLedgerId()).isGreaterThan(ofPrevious.getLedgerId());

        abortAppliedOnlyBy(previous, newOwner, newOwnersStore, opRecordsOfPrevious);
        newOwner.closeAsync().get();

        ManagedLedgerImpl ledger = openAsNextOwner();
        MetadataTransactionBuffer buffer = recoveredBuffer(ledger, txnStore);
        assertThat(buffer.isTxnAborted(TXN, ofNewOwner)).as("hidden before the trimming").isTrue();
        Awaitility.await().untilAsserted(() -> assertThat(opRecords()).isEmpty());
        ManagedCursor cursor = ledger.openCursor("sub");
        trim(ledger, cursor, ofPrevious);
        buffer.pruneTrimmedAbortedTxns().get();

        List<Entry> unread = cursor.readEntries(10);
        assertThat(unread).extracting(Entry::getPosition).containsExactly(ofNewOwner);
        unread.forEach(Entry::release);
        assertThat(buffer.isTxnAborted(TXN, ofNewOwner)).as("hidden").isTrue();
        assertThat(recoveredBuffer(ledger, txnStore).isTxnAborted(TXN, ofNewOwner)).as("hidden after a reload")
                .isTrue();
    }

    /**
     * The previous owner has trimmed its entry of the transaction, so its cleanup deletes the aborted record that it
     * has just stored. The new owner looks the transaction up only when another one ends.
     */
    @Test
    public void abortIsFoundByNewOwnerAfterPreviousOwnerPrunedItsAbortedRecord() throws Exception {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        config.setMaxEntriesPerLedger(1);
        ManagedLedgerImpl previousLedger = (ManagedLedgerImpl) factory.open("segment", config);
        ManagedCursor cursor = previousLedger.openCursor("sub");
        MetadataTransactionBuffer previous = recoveredBuffer(previousLedger, txnStore);
        Position ofPrevious = append(previous);
        Awaitility.await().until(() -> previousLedger.getLedgersInfo().lastKey() > ofPrevious.getLedgerId());
        // The cleanup needs an entry that isn't trimmed
        previousLedger.addEntry("plain".getBytes());
        trim(previousLedger, cursor, ofPrevious);
        List<String> opRecordsOfPrevious = opRecords();

        TxnMetadataStore newOwnersStore = spy(txnStore);
        MetadataTransactionBuffer newOwner = recoveredBuffer(openAsNextOwner(), newOwnersStore);
        Position ofNewOwner = append(newOwner);
        abortAppliedOnlyBy(previous, newOwner, newOwnersStore, opRecordsOfPrevious);
        previous.pruneTrimmedAbortedTxns().get();
        assertThat(txnStore.getAbortedTxn(SEGMENT, TXN_KEY).get()).as("aborted record").isEmpty();
        if (opRecords().isEmpty()) {
            // As the coordinator's cleanup does
            txnStore.deleteHeader(TXN_KEY, txnStore.getHeader(TXN_KEY).get().orElseThrow().version()).get();
        }

        doAnswer(inv -> inv.callRealMethod()).when(newOwnersStore).getHeader(TXN_KEY);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(OTHER_TXN), TxnState.COMMITTED)).get();

        Awaitility.await().until(() -> !newOwner.isTxnOngoing(TXN));
        assertThat(newOwner.isTxnAborted(TXN, ofNewOwner)).isTrue();
    }

    /**
     * The segment is taken over while the previous owner has applied an abort and not stored it. It stores it after the
     * new owner has.
     */
    @Test
    public void abortThatPreviousOwnerHasAppliedButNotStoredStaysHidden() throws Exception {
        TxnMetadataStore previousStore = spy(txnStore);
        CompletableFuture<Void> release = new CompletableFuture<>();
        doAnswer(inv -> release.thenCompose(__ -> txnStore.putAbortedTxn(inv.getArgument(0), inv.getArgument(1),
                inv.getArgument(2), inv.getArgument(3))))
                .when(previousStore).putAbortedTxn(any(), any(), anyLong(), anyLong());
        ManagedLedgerImpl previousLedger = (ManagedLedgerImpl) factory.open("segment");
        MetadataTransactionBuffer previous = recoveredBuffer(previousLedger, previousStore);
        Position ofPrevious = append(previous);
        end(TxnState.ABORTED);
        verify(previousStore, timeout(10_000)).putAbortedTxn(any(), any(), anyLong(), anyLong());
        assertThat(previous.isTxnAborted(TXN, ofPrevious)).isTrue();

        ManagedLedgerImpl newLedger = openAsNextOwner();
        MetadataTransactionBuffer newOwner = recoveredBuffer(newLedger, txnStore);
        assertThat(newOwner.isTxnAborted(TXN, ofPrevious)).as("hidden after the load").isTrue();
        Awaitility.await().untilAsserted(() -> assertThat(opRecords()).isEmpty());
        AbortedTxnRecord stored = txnStore.getAbortedTxn(SEGMENT, TXN_KEY).get().orElseThrow().value();

        release.complete(null);
        // By its load, and after the conflict with the watermark of the new owner. It stops there.
        verify(previousStore, timeout(10_000).times(2)).getSegmentWatermark(SEGMENT);
        // Waits for the end of the update
        previous.clearSnapshotAndClose().get(10, TimeUnit.SECONDS);
        verify(previousStore, never()).deleteOpsAtVersion(any());
        assertThat(txnStore.getAbortedTxn(SEGMENT, TXN_KEY).get().orElseThrow().value()).isEqualTo(stored);
        assertThat(newOwner.isTxnAborted(TXN, ofPrevious)).as("hidden").isTrue();
        assertThat(recoveredBuffer(newLedger, txnStore).isTxnAborted(TXN, ofPrevious)).as("hidden after a reload")
                .isTrue();
    }

    @DataProvider
    public Object[][] endedBeforeTheScan() {
        return new Object[][]{{true}, {false}};
    }

    /**
     * The segment is taken over between the open of the previous owner's ledger and the scan of its recovery, which
     * then finds the operation record of the new owner. If the transaction has ended by then, that recovery would
     * apply the abort too, before the new owner does.
     */
    @Test(dataProvider = "endedBeforeTheScan")
    public void recoveryFailsWhenTheSegmentWasTakenOverBeforeItsScan(boolean ended) throws Exception {
        ManagedLedgerImpl previousLedger = (ManagedLedgerImpl) factory.open("segment");
        CompletableFuture<Void> scan = new CompletableFuture<>();
        TxnMetadataStore previousStore = scanningAfter(scan);
        MetadataTransactionBuffer previous = newBuffer(previousLedger, previousStore);
        // The new owner learns of the end only by its event, not by the look at the header after its first append
        TxnMetadataStore newOwnersStore = spy(txnStore);
        doReturn(CompletableFuture.completedFuture(txnStore.getHeader(TXN_KEY).get()))
                .when(newOwnersStore).getHeader(TXN_KEY);
        MetadataTransactionBuffer newOwner = recoveredBuffer(openAsNextOwner(), newOwnersStore);
        Position ofNewOwner = append(newOwner);
        List<String> opRecordsOfNewOwner = opRecords();
        assertThat(opRecordsOfNewOwner).hasSize(1);

        if (ended) {
            endWithoutEvent(TxnState.ABORTED);
        }
        scan.complete(null);
        // The broker looks for this cause before it loads the segment again
        assertThatThrownBy(() -> previous.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(ManagedLedgerException.BadVersionException.class);
        assertThat(previousLedger.getState()).isEqualTo(ManagedLedgerImpl.State.Fenced);
        verify(previousStore, never()).putAbortedTxn(any(), any(), anyLong(), anyLong());
        assertThat(txnStore.getAbortedTxn(SEGMENT, TXN_KEY).get()).as("aborted record").isEmpty();
        assertThat(opRecords()).isEqualTo(opRecordsOfNewOwner);

        if (!ended) {
            endWithoutEvent(TxnState.ABORTED);
        }
        doAnswer(inv -> inv.callRealMethod()).when(newOwnersStore).getHeader(TXN_KEY);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TXN_KEY, TxnState.ABORTED)).get();
        Awaitility.await().untilAsserted(() -> assertThat(newOwner.isTxnAborted(TXN, ofNewOwner)).isTrue());
    }

    /** The ledger's own updates change the version of its metadata too. */
    @Test
    public void ownUpdatesOfTheLedgerDuringTheRecoveryDoNotFailIt() throws Exception {
        ManagedLedgerImpl previousLedger = (ManagedLedgerImpl) factory.open("segment");
        append(recoveredBuffer(previousLedger, txnStore));
        ManagedLedgerImpl ledger = openAsNextOwner();
        CompletableFuture<Void> scan = new CompletableFuture<>();
        MetadataTransactionBuffer buffer = newBuffer(ledger, scanningAfter(scan));

        ledger.setProperty("before", "1");
        ledger.addEntry("plain".getBytes());
        long ledgerBefore = ledger.getLedgersInfo().lastKey();
        ledger.getConfig().setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        ledger.getConfig().setMaxEntriesPerLedger(1);
        ledger.addEntry("plain".getBytes());
        List<CompletableFuture<Void>> updates = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            CompletableFuture<Void> updated = new CompletableFuture<>();
            ledger.asyncSetProperties(Map.of("during", "" + i), new AsyncCallbacks.UpdatePropertiesCallback() {
                @Override
                public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                    updated.complete(null);
                }

                @Override
                public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                    updated.completeExceptionally(exception);
                }
            }, null);
            updates.add(updated);
            if (i == 10) {
                scan.complete(null);
            }
        }

        buffer.checkIfTBRecoverCompletely().get(30, TimeUnit.SECONDS);
        assertThat(buffer.isTxnOngoing(TXN)).isTrue();
        FutureUtil.waitForAll(updates).get(30, TimeUnit.SECONDS);
        Awaitility.await().until(() -> ledger.getLedgersInfo().lastKey() > ledgerBefore);
        assertThat(ledger.getProperties()).containsEntry("before", "1").containsKey("during");
    }

    private TxnMetadataStore scanningAfter(CompletableFuture<Void> scan) {
        TxnMetadataStore held = spy(txnStore);
        doAnswer(inv -> scan.thenCompose(__ -> txnStore.listWritesBySegment(inv.getArgument(0), inv.getArgument(1))))
                .when(held).listWritesBySegment(any(), any());
        return held;
    }

    private void end(TxnState outcome) throws Exception {
        endWithoutEvent(outcome);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TXN_KEY, outcome)).get();
    }

    private void endWithoutEvent(TxnState outcome) throws Exception {
        var header = txnStore.getHeader(TXN_KEY).get().orElseThrow();
        txnStore.updateHeader(TXN_KEY, new TxnHeader(outcome, header.value().getTimeout(),
                header.value().getCreatedAt(), Instant.now(), null), header.version()).get();
    }

    /** The new owner can't read the transaction's state when the abort is announced, and leaves it open. */
    private void abortAppliedOnlyBy(MetadataTransactionBuffer previous, MetadataTransactionBuffer newOwner,
                                    TxnMetadataStore newOwnersStore, List<String> opRecordsOfPrevious)
            throws Exception {
        clearInvocations(newOwnersStore);
        doReturn(FutureUtil.failedFuture(new MetadataStoreException("not connected")))
                .when(newOwnersStore).getHeader(TXN_KEY);
        end(TxnState.ABORTED);

        verify(newOwnersStore, timeout(10_000)).getHeader(TXN_KEY);
        // The operation records are deleted last
        Awaitility.await().untilAsserted(() ->
                assertThat(opRecords()).doesNotContainAnyElementsOf(opRecordsOfPrevious));
        assertThat(previous.isTxnOngoing(TXN)).isFalse();
        assertThat(newOwner.isTxnOngoing(TXN)).isTrue();
    }

    /** The previous owner's ledger isn't closed: it learns of the new one only when it writes. */
    private ManagedLedgerImpl openAsNextOwner() throws Exception {
        ManagedLedgerFactoryImpl nextFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        laterFactories.add(nextFactory);
        return (ManagedLedgerImpl) nextFactory.open("segment");
    }

    private static void trim(ManagedLedgerImpl ledger, ManagedCursor cursor, Position consumed) throws Exception {
        cursor.markDelete(consumed);
        CompletableFuture<Void> trimmed = new CompletableFuture<>();
        ledger.trimConsumedLedgersInBackground(trimmed);
        trimmed.get();
        assertThat(ledger.getLedgersInfo()).doesNotContainKey(consumed.getLedgerId());
    }

    private static MetadataTransactionBuffer recoveredBuffer(ManagedLedgerImpl ledger, TxnMetadataStore txnStore)
            throws Exception {
        MetadataTransactionBuffer buffer = newBuffer(ledger, txnStore);
        buffer.checkIfTBRecoverCompletely().get();
        return buffer;
    }

    private static MetadataTransactionBuffer newBuffer(ManagedLedgerImpl ledger, TxnMetadataStore txnStore) {
        PersistentTopic topic = mock(PersistentTopic.class);
        when(topic.getName()).thenReturn(SEGMENT);
        when(topic.getManagedLedger()).thenReturn(ledger);
        return new MetadataTransactionBuffer(topic, txnStore);
    }

    private static Position append(MetadataTransactionBuffer buffer) throws Exception {
        ByteBuf entry = Unpooled.copiedBuffer("txn".getBytes());
        try {
            return buffer.appendBufferToTxn(TXN, 0, entry).get();
        } finally {
            entry.release();
        }
    }

    private List<String> opRecords() throws Exception {
        List<GetResult> records = new ArrayList<>();
        txnStore.listOpsByTxn(TXN_KEY, ScanConsumer.collectInto(records)).get();
        return records.stream().map(result -> result.getStat().getPath()).toList();
    }
}
