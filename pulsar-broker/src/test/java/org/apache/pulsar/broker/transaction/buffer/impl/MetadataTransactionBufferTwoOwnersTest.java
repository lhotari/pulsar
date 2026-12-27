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
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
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

    /** The new owner can't read the transaction's state when the abort is announced, and leaves it open. */
    private void abortAppliedOnlyBy(MetadataTransactionBuffer previous, MetadataTransactionBuffer newOwner,
                                    TxnMetadataStore newOwnersStore, List<String> opRecordsOfPrevious)
            throws Exception {
        clearInvocations(newOwnersStore);
        doReturn(FutureUtil.failedFuture(new MetadataStoreException("not connected")))
                .when(newOwnersStore).getHeader(TXN_KEY);
        var header = txnStore.getHeader(TXN_KEY).get().orElseThrow();
        txnStore.updateHeader(TXN_KEY, new TxnHeader(TxnState.ABORTED, header.value().getTimeout(),
                header.value().getCreatedAt(), Instant.now(), null), header.version()).get();
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TXN_KEY, TxnState.ABORTED)).get();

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
        PersistentTopic topic = mock(PersistentTopic.class);
        when(topic.getName()).thenReturn(SEGMENT);
        when(topic.getManagedLedger()).thenReturn(ledger);
        MetadataTransactionBuffer buffer = new MetadataTransactionBuffer(topic, txnStore);
        buffer.checkIfTBRecoverCompletely().get();
        return buffer;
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
