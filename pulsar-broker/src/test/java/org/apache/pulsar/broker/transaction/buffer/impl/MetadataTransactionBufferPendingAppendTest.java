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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.buffer.Unpooled;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.metadata.TxnEvent;
import org.apache.pulsar.broker.transaction.metadata.TxnHeader;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnPaths;
import org.apache.pulsar.broker.transaction.metadata.TxnState;
import org.apache.pulsar.client.api.transaction.TxnID;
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
 * Tests the abort of a transaction while an entry of it is on its way to the ledger, with a real managed ledger on a
 * mocked BookKeeper.
 */
public class MetadataTransactionBufferPendingAppendTest extends MockedBookKeeperTestCase {

    private static final String SEGMENT = "segment://public/default/topic/0000-ffff-0";
    private static final TxnID TXN = new TxnID(1, 1);
    private static final TxnID OTHER_TXN = new TxnID(1, 2);

    private MetadataStore store;
    private TxnMetadataStore txnStore;
    private ManagedLedgerImpl ledger;
    private MetadataTransactionBuffer buffer;

    @BeforeMethod(alwaysRun = true, dependsOnMethods = "setUp")
    public void openSegment() throws Exception {
        // The store of the ledgers doesn't support index queries
        store = MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        txnStore = new TxnMetadataStore(store);
        ledger = (ManagedLedgerImpl) factory.open("segment");
        buffer = recoveredBuffer();
        for (TxnID txn : List.of(TXN, OTHER_TXN)) {
            txnStore.createHeader(TxnIds.toKey(txn), new TxnHeader(TxnState.OPEN, Duration.ofMinutes(1),
                    Instant.now(), null, null)).get();
        }
    }

    @AfterMethod(alwaysRun = true)
    public void closeStore() throws Exception {
        if (store != null) {
            store.close();
        }
    }

    @DataProvider
    public Object[][] earlierEntries() {
        // Whether the transaction has an earlier entry, and whether the segment was loaded again after it
        return new Object[][]{{true, false}, {true, true}, {false, false}};
    }

    /**
     * The write to BookKeeper fails, so the managed ledger writes the entry to its next ledger. The abort must hide it
     * once the ledger with the transaction's earlier entries is trimmed.
     */
    @Test(dataProvider = "earlierEntries")
    public void abortedEntryInNextLedgerStaysHiddenAfterTrimming(boolean hasEarlierEntry, boolean reloaded)
            throws Exception {
        ManagedCursor cursor = ledger.openCursor("sub");
        Position consumed = ledger.addEntry("plain".getBytes());
        if (hasEarlierEntry) {
            consumed = append(TXN).get();
        }
        if (reloaded) {
            buffer.closeAsync().get();
            buffer = recoveredBuffer();
        }
        CompletableFuture<Void> bookieWrite = bkc.promiseAfter(0);
        CompletableFuture<Position> pending = appendAndAwaitPending(TXN, 1);
        end(TXN, TxnState.ABORTED);
        awaitAborted(1);
        bookieWrite.completeExceptionally(BKException.create(BKException.Code.NotEnoughBookiesException));
        Position late = pending.get();
        assertThat(late.getLedgerId()).as("ledger of the late entry").isGreaterThan(consumed.getLedgerId());
        awaitStored(TXN);

        assertHiddenAfterTrimming(cursor, consumed, late);
    }

    /**
     * Sealing a segment fails the entries on their way as terminated. If the ledger can't be closed, the seal fails as
     * well, and the next attempt recovers the ledger, with the entries that reached the bookies.
     */
    @Test
    public void abortedEntryRecoveredAfterFailedTerminationStaysHiddenAfterTrimming() throws Exception {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        config.setMaxEntriesPerLedger(1);
        // Fails the entry without a response, as the close of a real ledger does
        config.setAddEntryTimeoutSeconds(1);
        buffer.closeAsync().get();
        ledger = (ManagedLedgerImpl) factory.open("sealed-segment", config);
        buffer = recoveredBuffer();
        ManagedCursor cursor = ledger.openCursor("sub");
        Position consumed = append(TXN).get();
        Awaitility.await().until(() -> ledger.getLedgersInfo().lastKey() > consumed.getLedgerId());
        config.setMaxEntriesPerLedger(100);
        long lastLedgerId = ledger.getLedgersInfo().lastKey();
        bkc.addEntryResponseGate();
        CompletableFuture<Position> pending = appendAndAwaitPending(TXN, 1);
        Awaitility.await().until(() -> bkc.getLedgerMap().get(lastLedgerId).getLastAddConfirmed() == 0);
        bkc.failNow(BKException.Code.MetaStoreException);
        assertThatThrownBy(ledger::terminate);
        assertThatThrownBy(pending::get).hasRootCauseMessage("Managed ledger was terminated");

        end(TXN, TxnState.ABORTED);
        awaitStored(TXN);

        Position late = ledger.terminate();
        assertThat(late).isEqualTo(PositionFactory.create(lastLedgerId, 0));
        assertHiddenAfterTrimming(cursor, consumed, late);
    }

    /** The entries still unread stay hidden once the ledger with the consumed ones is deleted. */
    private void assertHiddenAfterTrimming(ManagedCursor cursor, Position consumed, Position late) throws Exception {
        trimAndPrune(cursor, consumed);

        List<Entry> unread = cursor.readEntries(10);
        assertThat(unread).extracting(Entry::getPosition).containsExactly(late);
        unread.forEach(Entry::release);
        assertThat(buffer.isTxnAborted(TXN, late)).as("hidden").isTrue();
        assertThat(recoveredBuffer().isTxnAborted(TXN, late)).as("hidden after a reload").isTrue();
    }

    private void trimAndPrune(ManagedCursor cursor, Position consumed) throws Exception {
        cursor.markDelete(consumed);
        CompletableFuture<Void> trimmed = new CompletableFuture<>();
        ledger.trimConsumedLedgersInBackground(trimmed);
        trimmed.get();
        assertThat(ledger.getLedgersInfo()).doesNotContainKey(consumed.getLedgerId());
        buffer.pruneTrimmedAbortedTxns().get();
    }

    /**
     * One of two pending entries is written, the other one fails, as no new ledger can be created. The topic stays
     * loaded: the abort is stored, and its record is deleted with the ledger.
     */
    @Test
    public void abortIsStoredOnceTheLastPendingEntryFailed() throws Exception {
        ManagedCursor cursor = ledger.openCursor("sub");
        List<CompletableFuture<Void>> bookieWrites = List.of(bkc.promiseAfter(0), bkc.promiseAfter(1));
        // The next operations are the close of the ledger and the creation of a new one
        bkc.failAfter(3, BKException.Code.NotEnoughBookiesException);
        CompletableFuture<Position> written = appendAndAwaitPending(TXN, 1);
        CompletableFuture<Position> failed = appendAndAwaitPending(TXN, 2);
        end(TXN, TxnState.ABORTED);
        awaitAborted(1);

        bookieWrites.get(0).complete(null);
        Position first = written.get();
        assertThat(operations(TXN)).as("operation records while an entry is pending").hasSize(2);
        assertThat(abortedRecords()).isEmpty();
        bookieWrites.get(1).completeExceptionally(
                BKException.create(BKException.Code.NotEnoughBookiesException));
        assertThatThrownBy(failed::get);
        awaitStored(TXN);
        assertThat(abortedRecords()).containsExactly(TxnIds.toKey(TXN));
        buffer.pruneTrimmedAbortedTxns().get();
        assertThat(buffer.isTxnAborted(TXN, first)).isTrue();

        ledger.readyToCreateNewLedger();
        Position next = ledger.addEntry("plain".getBytes());
        assertThat(next.getLedgerId()).isGreaterThan(first.getLedgerId());
        trimAndPrune(cursor, first);
        assertThat(abortedRecords()).as("aborted records after the trimming").isEmpty();
    }

    /** The first entry of the aborted transaction is pending, while another open transaction holds the read limit. */
    @Test
    public void abortWithFirstEntryPendingKeepsTheReadLimitOfOthers() throws Exception {
        Position plain = ledger.addEntry("plain".getBytes());
        append(OTHER_TXN).get();
        CompletableFuture<Void> bookieWrite = bkc.promiseAfter(0);
        CompletableFuture<Position> pending = appendAndAwaitPending(TXN, 1);

        end(TXN, TxnState.ABORTED);
        awaitAborted(1);
        assertThat(buffer.getMaxReadPosition()).isEqualTo(plain);
        bookieWrite.complete(null);
        Position late = pending.get();
        awaitStored(TXN);

        assertThat(buffer.getMaxReadPosition()).isEqualTo(plain);
        assertThat(buffer.isTxnAborted(TXN, late)).isTrue();
    }

    /**
     * The transaction ends before its last entry is written, and the segment is sealed: no later publish or outcome
     * moves the read limit. Consumers have to get past the entry to finish the segment.
     */
    @Test(dataProvider = "outcomes")
    public void readLimitOfSealedSegmentPassesEntryWrittenAfterTheOutcome(TxnState outcome) throws Exception {
        Position plain = ledger.addEntry("plain".getBytes());
        CompletableFuture<Void> bookieWrite = bkc.promiseAfter(0);
        CompletableFuture<Position> pending = appendAndAwaitPending(TXN, 1);
        end(TXN, outcome);
        Awaitility.await().until(() -> !buffer.isTxnOngoing(TXN));
        assertThat(buffer.getMaxReadPosition()).isEqualTo(plain);

        bookieWrite.complete(null);
        Position late = pending.get();
        assertThat(ledger.terminate()).isEqualTo(late);

        assertThat(buffer.getMaxReadPosition()).isEqualTo(late);
        awaitStored(TXN);
        assertThat(recoveredBuffer().getMaxReadPosition()).as("after a reload").isEqualTo(late);
    }

    @DataProvider
    public Object[][] outcomes() {
        return new Object[][]{{TxnState.ABORTED}, {TxnState.COMMITTED}};
    }

    /** The segment is unloaded, and its next owner may be recovering: it finds the abort through the op records. */
    @Test
    public void entryWrittenAfterTheCloseLeavesTheAbortToTheNextLoad() throws Exception {
        CompletableFuture<Void> bookieWrite = bkc.promiseAfter(0);
        CompletableFuture<Position> pending = appendAndAwaitPending(TXN, 1);
        end(TXN, TxnState.ABORTED);
        awaitAborted(1);

        buffer.closeAsync().get();
        bookieWrite.complete(null);
        Position late = pending.get();
        // An update of the state would be queued by now, and is done once this returns
        buffer.clearSnapshotAndClose().get(5, TimeUnit.SECONDS);
        assertThat(operations(TXN)).as("operation records after the close").hasSize(1);
        assertThat(abortedRecords()).isEmpty();

        buffer = recoveredBuffer();
        assertThat(buffer.isTxnAborted(TXN, late)).isTrue();
        awaitStored(TXN);
        assertThat(abortedRecords()).containsExactly(TxnIds.toKey(TXN));
    }

    /** Another broker has fenced the ledger, and this one's topic isn't closed yet: the new owner stores the abort. */
    @Test(dataProvider = "abortBeforeTheAppendFails")
    public void abortWithEntryFailedByFencedLedgerIsLeftToTheNextOwner(boolean abortBefore) throws Exception {
        append(OTHER_TXN).get();
        bkc.promiseAfter(0);
        CompletableFuture<Position> pending = appendAndAwaitPending(TXN, 1);
        if (abortBefore) {
            end(TXN, TxnState.ABORTED);
            awaitAborted(1);
        }

        ledger.setFenced();
        assertThatThrownBy(pending::get)
                .hasCauseInstanceOf(ManagedLedgerException.ManagedLedgerFencedException.class);
        if (!abortBefore) {
            end(TXN, TxnState.ABORTED);
            awaitAborted(1);
        }

        // Outcomes are stored one after the other
        end(OTHER_TXN, TxnState.COMMITTED);
        awaitStored(OTHER_TXN);
        assertThat(operations(TXN)).as("operation records for the next owner").hasSize(1);
        assertThat(abortedRecords()).isEmpty();
    }

    @DataProvider
    public Object[][] abortBeforeTheAppendFails() {
        return new Object[][]{{true}, {false}};
    }

    @Test
    public void abortWithPendingEntryTakesEffectAtOnceAndDoesNotHoldUpOthers() throws Exception {
        Position first = append(TXN).get();
        Position other = append(OTHER_TXN).get();
        CompletableFuture<Void> bookieWrite = bkc.promiseAfter(0);
        CompletableFuture<Position> pending = appendAndAwaitPending(TXN, 1);

        end(TXN, TxnState.ABORTED);
        awaitAborted(1);
        assertThat(buffer.isTxnAborted(TXN, first)).isTrue();
        assertThat(buffer.isTxnOngoing(TXN)).isFalse();
        // The outcome of another transaction is applied and stored meanwhile
        end(OTHER_TXN, TxnState.COMMITTED);
        awaitStored(OTHER_TXN);
        assertThat(buffer.getMaxReadPosition()).isEqualTo(other);
        assertThat(pending).isNotDone();
        assertThat(operations(TXN)).as("operation records while an entry is pending").hasSize(2);
        assertThat(abortedRecords()).isEmpty();

        bookieWrite.complete(null);
        pending.get();
        awaitStored(TXN);
        assertThat(abortedRecords()).containsExactly(TxnIds.toKey(TXN));
    }

    /** The write never ends, and the ledger is closed: the next load of the segment stores the abort. */
    @Test
    public void abortWithEntryThatNeverCompletesIsStoredAtTheNextLoad() throws Exception {
        Position first = append(TXN).get();
        bkc.promiseAfter(0);
        CompletableFuture<Position> pending = appendAndAwaitPending(TXN, 1);
        end(TXN, TxnState.ABORTED);
        awaitAborted(1);

        buffer.closeAsync().get(5, TimeUnit.SECONDS);
        ledger.close();
        assertThatThrownBy(() -> pending.get(5, TimeUnit.SECONDS));
        // An update of the state would be queued by now, and is done once this returns
        buffer.clearSnapshotAndClose().get(5, TimeUnit.SECONDS);
        assertThat(operations(TXN)).as("operation records after the close").hasSize(2);
        assertThat(abortedRecords()).isEmpty();

        ledger = (ManagedLedgerImpl) factory.open("segment");
        buffer = recoveredBuffer();
        assertThat(buffer.isTxnAborted(TXN, first)).isTrue();
        awaitStored(TXN);
        assertThat(abortedRecords()).containsExactly(TxnIds.toKey(TXN));
    }

    /** A sealed segment isn't loaded again soon: the abort is stored. */
    @Test
    public void abortAfterAppendRefusedByTerminatedLedgerIsStored() throws Exception {
        append(TXN).get();
        ledger.terminate();
        assertThatThrownBy(append(TXN)::get).hasRootCauseMessage("Managed ledger was already terminated");

        end(TXN, TxnState.ABORTED);

        awaitStored(TXN);
        assertThat(abortedRecords()).containsExactly(TxnIds.toKey(TXN));
    }

    /** The segment's state is deleted after its topic: the end of the append must not create it again. */
    @Test
    public void deletedSegmentDoesNotWaitForPendingEntry() throws Exception {
        CompletableFuture<Void> bookieWrite = bkc.promiseAfter(0);
        CompletableFuture<Position> pending = appendAndAwaitPending(TXN, 1);
        end(TXN, TxnState.ABORTED);
        awaitAborted(1);

        buffer.clearSnapshotAndClose().get(5, TimeUnit.SECONDS);
        bookieWrite.complete(null);
        pending.get();

        buffer.clearSnapshotAndClose().get(5, TimeUnit.SECONDS);
        assertThat(abortedRecords()).isEmpty();
    }

    /**
     * The coordinator doesn't announce an abort that comes before the first operation record. The buffer finds it when
     * the entry is on its way already.
     */
    @Test
    public void abortFoundAfterTheFirstOperationRecordWaitsForThePendingEntry() throws Exception {
        CompletableFuture<Void> release = new CompletableFuture<>();
        TxnMetadataStore held = spy(txnStore);
        doAnswer(inv -> release.thenCompose(__ -> txnStore.appendOp(inv.getArgument(0), inv.getArgument(1))))
                .when(held).appendOp(any(), any());
        buffer.closeAsync().get();
        buffer = recoveredBuffer(held);
        Position plain = ledger.addEntry("plain".getBytes());
        CompletableFuture<Void> bookieWrite = bkc.promiseAfter(0);
        CompletableFuture<Position> pending = append(TXN);
        verify(held, timeout(10_000)).appendOp(any(), any());
        changeHeader(TXN, TxnState.ABORTED);

        release.complete(null);
        awaitAborted(1);
        assertThat(ledger.getPendingAddEntriesCount()).isOne();
        assertThat(buffer.isTxnOngoing(TXN)).isFalse();
        assertThat(buffer.getMaxReadPosition()).isEqualTo(plain);
        assertThat(operations(TXN)).as("operation records while an entry is pending").hasSize(1);
        assertThat(abortedRecords()).isEmpty();

        bookieWrite.complete(null);
        Position late = pending.get();
        awaitStored(TXN);
        assertThat(buffer.isTxnAborted(TXN, late)).isTrue();
        assertThat(buffer.getMaxReadPosition()).isEqualTo(late);
        assertThat(abortedRecords()).containsExactly(TxnIds.toKey(TXN));
    }

    private MetadataTransactionBuffer recoveredBuffer() throws Exception {
        return recoveredBuffer(txnStore);
    }

    private MetadataTransactionBuffer recoveredBuffer(TxnMetadataStore txnStore) throws Exception {
        PersistentTopic topic = mock(PersistentTopic.class);
        when(topic.getName()).thenReturn(SEGMENT);
        when(topic.getManagedLedger()).thenReturn(ledger);
        MetadataTransactionBuffer recovered = new MetadataTransactionBuffer(topic, txnStore);
        recovered.checkIfTBRecoverCompletely().get();
        return recovered;
    }

    private CompletableFuture<Position> append(TxnID txn) {
        return buffer.appendBufferToTxn(txn, 0, Unpooled.copiedBuffer("txn".getBytes()));
    }

    private CompletableFuture<Position> appendAndAwaitPending(TxnID txn, int count) {
        CompletableFuture<Position> pending = append(txn);
        Awaitility.await().until(() -> ledger.getPendingAddEntriesCount() == count);
        return pending;
    }

    /** As the coordinator does it: change the header, then announce it to the segment. */
    private void end(TxnID txn, TxnState state) throws Exception {
        changeHeader(txn, state);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(txn), state)).get();
    }

    private void changeHeader(TxnID txn, TxnState state) throws Exception {
        String key = TxnIds.toKey(txn);
        var header = txnStore.getHeader(key).get().orElseThrow();
        txnStore.updateHeader(key, new TxnHeader(state, header.value().getTimeout(), header.value().getCreatedAt(),
                Instant.now(), null), header.version()).get();
    }

    private void awaitAborted(int count) {
        Awaitility.await().untilAsserted(() -> assertThat(buffer.getAbortedTxnCount()).isEqualTo(count));
    }

    /** The operation records are deleted last. */
    private void awaitStored(TxnID txn) {
        Awaitility.await().untilAsserted(() -> assertThat(operations(txn)).isEmpty());
    }

    private List<String> operations(TxnID txn) throws Exception {
        return paths(consumer -> txnStore.listOpsByTxn(TxnIds.toKey(txn), consumer));
    }

    private List<String> abortedRecords() throws Exception {
        return paths(consumer -> txnStore.scanAbortedTxns(SEGMENT,
                TxnPaths.abortedByPositionSegmentLowerBound(SEGMENT),
                TxnPaths.abortedByPositionSegmentUpperBound(SEGMENT), consumer)).stream()
                .map(TxnPaths::txnIdFromAbortedPath).toList();
    }

    private static List<String> paths(Function<ScanConsumer, CompletableFuture<Void>> scan) throws Exception {
        List<GetResult> results = new ArrayList<>();
        scan.apply(ScanConsumer.collectInto(results)).get();
        return results.stream().map(result -> result.getStat().getPath()).toList();
    }
}
