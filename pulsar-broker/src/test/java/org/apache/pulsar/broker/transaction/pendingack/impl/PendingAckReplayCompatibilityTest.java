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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.google.common.util.concurrent.Uninterruptibles;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.pendingack.TransactionPendingAckStoreProvider;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.transaction.common.exception.TransactionConflictException;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A record of an older version doesn't tell whether its ack was accepted, so the replay has to make the same decision
 * as the version that wrote it, even where that decision was wrong. Otherwise an ack of another message in the same
 * record can get lost. These tests also pass on the versions that write the record of an ack before they check it.
 */
@Test(groups = "broker")
public class PendingAckReplayCompatibilityTest {

    private static final Position BATCH = PositionFactory.create(3, 0);
    private static final MutablePair<Position, Integer> Y = MutablePair.of(PositionFactory.create(3, 1), 1);
    private static final TxnID TXN1 = new TxnID(0, 1);
    private static final TxnID TXN2 = new TxnID(0, 2);
    private static final TxnID TXN3 = new TxnID(0, 3);
    private static final TxnID TXN4 = new TxnID(0, 4);

    private PersistentSubscription subscription;
    private ExecutorService pinnedExecutor;
    private InMemoryPendingAckLog log;
    private PendingAckHandleImpl handle;

    @BeforeMethod
    public void setUp() throws Exception {
        pinnedExecutor = Executors.newSingleThreadExecutor(new DefaultThreadFactory("pending-ack-pinned"));
        subscription = mock(PersistentSubscription.class, RETURNS_DEEP_STUBS);
        when(subscription.getTopicName()).thenReturn("persistent://public/default/topic");
        when(subscription.getName()).thenReturn("sub");
        when(subscription.getLastCursorResetFuture()).thenReturn(null);
        when(subscription.getCursor().getMarkDeletedPosition()).thenReturn(PositionFactory.create(2, -1));
        when(subscription.acknowledgeMessageAsync(anyList(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        log = new InMemoryPendingAckLog();
        TransactionPendingAckStoreProvider provider = mock(TransactionPendingAckStoreProvider.class);
        when(provider.checkInitializedBefore(subscription)).thenReturn(CompletableFuture.completedFuture(true));
        when(provider.newPendingAckStore(subscription)).thenReturn(CompletableFuture.completedFuture(log));
        var pulsar = subscription.getTopic().getBrokerService().getPulsar();
        when(pulsar.getTransactionExecutorProvider().getExecutor(any(PendingAckHandleImpl.class)))
                .thenReturn(pinnedExecutor);
        when(pulsar.getTransactionPendingAckStoreProvider()).thenReturn(provider);
        cursorKeepsBatchIndexAcks(true);
        load();
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (handle != null) {
            handle.closeAsync().get(10, TimeUnit.SECONDS);
        }
        if (pinnedExecutor != null) {
            pinnedExecutor.shutdownNow();
        }
    }

    /** The last word of the ack set is trimmed, so the second ack of the last message isn't noticed. */
    @Test
    public void testLastMessageOfLargeBatchTwice() throws Exception {
        accept(TXN1, part(65, -1));
        accept(TXN1, part(65, -1), Y);

        reload();

        assertThat(commit(TXN1)).containsOnlyKeys(BATCH, Y.left);
    }

    @Test
    public void testLastMessageOfLargeBatchThatTheCursorHas() throws Exception {
        when(subscription.getCursor().getBatchPositionAckSet(BATCH)).thenReturn(new long[] {-1});
        accept(TXN1, part(65, -1), Y);

        reload();

        assertThat(commit(TXN1)).containsOnlyKeys(BATCH, Y.left);
    }

    @Test
    public void testAckOfBatchThatOtherTransactionsAcknowledgedCompletely() throws Exception {
        accept(TXN1, part(2, 0b10));
        accept(TXN2, part(2, 0b01));
        accept(TXN3, part(2, 0b01), Y);

        reload();

        assertThat(commit(TXN3)).containsOnlyKeys(BATCH, Y.left);
    }

    @Test
    public void testAbortOfSameMessageWithoutBatchSize() throws Exception {
        accept(TXN1, part(2, 0b10));
        accept(TXN2, part(0, 0b10));
        abort(TXN2);
        assertThat(pending()).containsEntry(BATCH, "[2]");
        reject(TXN3, MutablePair.of(BATCH, 2));
        abort(TXN3);

        reload();

        abort(TXN1);
        reload();
    }

    @DataProvider
    public Object[][] endsOfRejectedAck() {
        return new Object[][] {{false}, {true}};
    }

    /**
     * Older versions kept the aborted ack of transaction 1, since transaction 2 has no batch size, and therefore
     * rejected the ack of transaction 3. Its record is still in the log, and the client can commit in spite of that.
     */
    @Test(dataProvider = "endsOfRejectedAck")
    public void testAckRejectedAfterAbortNextToAckWithoutBatchSize(boolean commit) throws Exception {
        log.appendIndividualAck(TXN1, List.of(part(2, 0b10)));
        log.appendIndividualAck(TXN2, List.of(part(0, 0b01)));
        log.appendAbortMark(TXN1, AckType.Individual);
        log.appendIndividualAck(TXN3, List.of(part(2, 0b10), Y));
        if (commit) {
            log.appendCommitMark(TXN3, AckType.Individual);
        } else {
            log.appendIndividualAck(TXN4, List.of(Y));
            log.appendAbortMark(TXN3, AckType.Individual);
        }

        load();

        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
        if (commit) {
            assertThat(pending()).containsOnly(Map.entry(BATCH, "[1]"));
        } else {
            assertThat(commit(TXN4)).containsOnlyKeys(Y.left);
        }
        // The aborted ack is released after the replay
        accept(new TxnID(0, 5), part(2, 0b10));
    }

    @Test
    public void testAckAfterAbortNextToAckWithoutBatchSize() throws Exception {
        accept(TXN1, part(2, 0b10));
        accept(TXN2, part(0, 0b01));
        abort(TXN1);
        assertThat(pending()).containsOnly(Map.entry(BATCH, "[1]"));
        accept(TXN3, part(2, 0b10));
        assertThat(commit(TXN3)).containsOnlyKeys(BATCH);
    }

    /**
     * A known limit: the replay takes the ack of transaction 3 for one that an older version rejected. The messages are
     * delivered again, although transaction 3 commits.
     */
    @Test
    public void testReloadAfterAckAfterAbortNextToAckWithoutBatchSize() throws Exception {
        accept(TXN1, part(2, 0b10));
        accept(TXN2, part(0, 0b01));
        abort(TXN1);
        accept(TXN3, part(2, 0b10), Y);
        load();
        assertThat(pending()).containsOnly(Map.entry(BATCH, "[1]"));
        handle.commitTxn(TXN3, Map.of(), 0).get(10, TimeUnit.SECONDS);
        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
    }

    /** Only the pending acks have the ack of the committed transaction 1, which must stay after an abort and a load. */
    @Test
    public void testAbortIfCursorDoesNotKeepBatchIndexAcks() throws Exception {
        cursorKeepsBatchIndexAcks(false);
        load();
        accept(TXN1, part(3, 0b110));
        accept(TXN2, part(3, 0b101));
        accept(TXN3, part(3, 0b011));
        commit(TXN1);
        abort(TXN2);
        assertThat(pending()).containsOnly(Map.entry(BATCH, "[2]"));
        reload();
        abort(TXN3);
        assertThat(pending()).containsOnly(Map.entry(BATCH, "[6]"));
        reload();
    }

    /** Neither the cursor nor the log has the plain ack. The first ack of a transaction opens the empty log. */
    @Test
    public void testPlainAckBeforeLogIsOpenedIfCursorDoesNotKeepBatchIndexAcks() throws Exception {
        cursorKeepsBatchIndexAcks(false);
        TransactionPendingAckStoreProvider provider =
                subscription.getTopic().getBrokerService().getPulsar().getTransactionPendingAckStoreProvider();
        when(provider.checkInitializedBefore(subscription)).thenReturn(CompletableFuture.completedFuture(false));
        load();
        handle.syncBatchPositionAckSetForTransaction(part(3, 0b110).left);
        accept(TXN1, Y);
        assertThat(pending()).containsKey(Y.left).containsEntry(BATCH, "[6]");
    }

    @Test
    public void testDisjointAcksWithoutBatchSizeOrWithZeroWords() throws Exception {
        accept(TXN1, part(65, -2, 1));
        accept(TXN2, part(0, -1), Y);
        Position otherBatch = PositionFactory.create(3, 2);
        accept(TXN1, MutablePair.of(AckSetStateUtil.createPositionWithAckSet(3, 2, new long[] {0b10, 0}), 2));
        accept(TXN2, MutablePair.of(AckSetStateUtil.createPositionWithAckSet(3, 2, new long[] {0b01}), 2));

        reload();

        assertThat(commit(TXN2)).containsOnlyKeys(BATCH, Y.left, otherBatch);
    }

    /** The first one counts. New requests have no such record. */
    @Test
    public void testPartAndWholeMessageInOneRecord() throws Exception {
        log.appendIndividualAck(TXN1, List.of(part(2, 0b10), MutablePair.of(BATCH, 2)));
        log.appendIndividualAck(TXN2, List.of(part(2, 0b01), Y));
        log.appendAbortMark(TXN1, AckType.Individual);

        load();

        assertThat(commit(TXN2)).containsEntry(BATCH, "[1]").containsOnlyKeys(BATCH, Y.left);
    }

    @DataProvider
    public Object[][] conflictingAcks() {
        var part = part(2, 0b10);
        return new Object[][] {
                {AckType.Individual, List.of(Y), List.of(Y)},
                {AckType.Individual, List.of(part), List.of(Y, part)},
                {AckType.Cumulative, List.of(Y), List.of(Y)}};
    }

    /**
     * The abort of transaction 2 is requested right after its ack, which conflicts with transaction 1. The record of
     * the ack must not come after the mark of the abort.
     */
    @Test(dataProvider = "conflictingAcks")
    public void testConflictingAckIsNotRecordedAfterAbort(AckType ackType, List<MutablePair<Position, Integer>> acks,
            List<MutablePair<Position, Integer>> conflictingAcks) throws Exception {
        acknowledge(ackType, TXN1, acks).get(10, TimeUnit.SECONDS);
        log.hold = true;
        CompletableFuture<Void> abort1 = handle.abortTxn(TXN1, null, 0);
        log.awaitHeld(1);
        CountDownLatch resume = new CountDownLatch(1);
        pinnedExecutor.execute(() -> Uninterruptibles.awaitUninterruptibly(resume));

        CompletableFuture<Void> ack2 = acknowledge(ackType, TXN2, conflictingAcks);
        log.release();
        CompletableFuture<Void> abort2 = handle.abortTxn(TXN2, null, 0);
        resume.countDown();
        abort1.get(10, TimeUnit.SECONDS);
        abort2.get(10, TimeUnit.SECONDS);
        assertThatThrownBy(() -> ack2.get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TransactionConflictException.class);

        load();
        acknowledge(ackType, TXN3, conflictingAcks).get(10, TimeUnit.SECONDS);
    }

    @DataProvider
    public Object[][] cumulativeAcksBeforeCursorReset() {
        return new Object[][] {
                // The first number is the entry that transaction 1 acknowledges and commits
                {"rejected after the commit", List.of(List.of(1, 5), List.of(2, 5)), false},
                {"rejected because of an ack without a transaction", List.of(List.of(2, 3), List.of(1, 5)), false},
                {"pending", List.of(List.of(1, 5), List.of(2, 6)), true}
        };
    }

    /** Older versions wrote records of rejected cumulative acks, and no mark for them if they were the only acks. */
    @Test(dataProvider = "cumulativeAcksBeforeCursorReset")
    public void testCumulativeAckBeforeCursorReset(String name, List<List<Integer>> acks, boolean pending)
            throws Exception {
        for (List<Integer> ack : acks) {
            TxnID txn = new TxnID(0, ack.get(0));
            log.appendCumulativeAck(txn, PositionFactory.create(3, ack.get(1)));
        }
        log.appendCommitMark(TXN1, AckType.Cumulative);
        if (acks.get(0).get(0) == 1) {
            // The other ack came after the commit
            log.records.add(1, log.records.remove(2));
        }
        log.saveCursorReset();
        load();

        CompletableFuture<Void> ack = handle.cumulativeAcknowledgeMessage(TXN3, List.of(PositionFactory.create(3, 1)));
        if (pending) {
            assertThatThrownBy(() -> ack.get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(
                    TransactionConflictException.class);
        } else {
            ack.get(10, TimeUnit.SECONDS);
        }
        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
    }

    /** Messages that were acknowledged before the reset can be acknowledged again after it. */
    @Test
    public void testCumulativeAckAfterCursorReset() throws Exception {
        log.appendCumulativeAck(TXN1, PositionFactory.create(3, 5));
        log.appendCommitMark(TXN1, AckType.Cumulative);
        log.saveCursorReset();
        log.appendCumulativeAck(TXN2, PositionFactory.create(3, 2));
        load();
        assertThatThrownBy(() -> handle.cumulativeAcknowledgeMessage(TXN3, List.of(PositionFactory.create(3, 1)))
                .get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(TransactionConflictException.class);
        handle.commitTxn(TXN2, Map.of(), 0).get(10, TimeUnit.SECONDS);
        verify(subscription).acknowledgeMessageAsync(eq(List.of(PositionFactory.create(3, 2))),
                eq(AckType.Cumulative), any());
    }

    /** The commit is only released, and that also has to work for the acks of clients that send no batch size. */
    @Test
    public void testPartOfBatchWithoutBatchSizeBeforeCursorReset() throws Exception {
        log.appendIndividualAck(TXN1, List.of(part(0, 0b101)));
        log.appendCommitMark(TXN1, AckType.Individual);
        log.saveCursorReset();
        load();
        assertThat(pending()).isEmpty();
        accept(TXN2, part(3, 0b101));
    }

    @DataProvider
    public Object[][] logsWithCursorReset() {
        // Whether the cursor keeps batch index acks, and whether the log has an entry after the reset
        return new Object[][] {{true, true}, {true, false}, {false, true}, {false, false}};
    }

    /** As in the broker that did the reset, only the acks of the open transactions are left. */
    @Test(dataProvider = "logsWithCursorReset")
    public void testPartsOfBatchAfterCursorReset(boolean batchIndexAcks, boolean laterEntry) throws Exception {
        log.appendIndividualAck(TXN1, List.of(part(0, 0b101)));
        log.appendCommitMark(TXN1, AckType.Individual);
        log.appendIndividualAck(TXN2, List.of(part(3, 0b110)));
        log.saveCursorReset();
        if (laterEntry) {
            log.appendIndividualAck(TXN3, List.of(Y));
        }
        cursorKeepsBatchIndexAcks(batchIndexAcks);
        load();
        assertThat(pending().get(BATCH)).isEqualTo("[6]");
    }

    /** The reset releases what is left of aborted and committed acks without a batch size, before the later acks. */
    @Test
    public void testAckOfWholeBatchAfterCursorReset() throws Exception {
        log.appendIndividualAck(TXN1, List.of(part(0, 0b101)));
        log.appendCommitMark(TXN1, AckType.Individual);
        log.appendIndividualAck(TXN2, List.of(part(0, 0b110)));
        log.appendAbortMark(TXN2, AckType.Individual);
        log.saveCursorReset();
        log.appendIndividualAck(TXN3, List.of(MutablePair.of(BATCH, 3), Y));
        load();
        assertThat(commit(TXN3)).containsOnlyKeys(BATCH, Y.left);
    }

    /**
     * A known limit: the replay takes the ack of transaction 2 for one that was rejected because of transaction 1. The
     * messages are delivered again, although transaction 2 commits.
     */
    @Test
    public void testCumulativeAckBetweenTwoCursorResets() throws Exception {
        log.appendCumulativeAck(TXN1, PositionFactory.create(3, 5));
        log.appendCommitMark(TXN1, AckType.Cumulative);
        log.saveCursorReset();
        log.appendCumulativeAck(TXN2, PositionFactory.create(3, 3));
        log.saveCursorReset();
        load();
        handle.commitTxn(TXN2, Map.of(), 0).get(10, TimeUnit.SECONDS);
        verify(subscription, never()).acknowledgeMessageAsync(anyList(), any(), any());
    }

    /** After the commit of a part of a batch, the rest of the batch can still be acknowledged. */
    @Test
    public void testPartOfBatchBeforeCursorReset() {
        handle.handleCumulativeAckRecover(TXN1, part(3, 0b110).left);
        handle.handleCommitBeforeCursorReset(TXN1, AckType.Cumulative);
        handle.handleCumulativeAckRecover(TXN2, part(3, 0b100).left);
        assertThatThrownBy(() -> handle.cumulativeAcknowledgeMessage(TXN3, List.of(Y.left)).get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TransactionConflictException.class);
    }

    private CompletableFuture<Void> acknowledge(AckType ackType, TxnID txn,
                                                List<MutablePair<Position, Integer>> acks) {
        return ackType == AckType.Cumulative ? handle.cumulativeAcknowledgeMessage(txn, List.of(acks.get(0).left))
                : handle.individualAcknowledgeMessage(txn, acks);
    }

    /** An ack in {@link #BATCH}. The bits of the acknowledged messages are 0. */
    private static MutablePair<Position, Integer> part(int batchSize, long... ackSet) {
        return MutablePair.of(AckSetStateUtil.createPositionWithAckSet(3, 0, ackSet), batchSize);
    }

    @SafeVarargs
    private void accept(TxnID txn, MutablePair<Position, Integer>... acks) throws Exception {
        handle.individualAcknowledgeMessage(txn, List.of(acks)).get(10, TimeUnit.SECONDS);
    }

    /** Adds the record of the rejected ack that older versions write. */
    @SafeVarargs
    private void reject(TxnID txn, MutablePair<Position, Integer>... acks) {
        int records = log.records.size();
        assertThatThrownBy(() -> handle.individualAcknowledgeMessage(txn, List.of(acks)).get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TransactionConflictException.class);
        if (log.records.size() == records) {
            log.appendIndividualAck(txn, List.of(acks));
        }
    }

    private void abort(TxnID txn) throws Exception {
        handle.abortTxn(txn, null, 0).get(10, TimeUnit.SECONDS);
    }

    /** Returns the acks that the commit passes to the cursor. */
    private Map<Position, String> commit(TxnID txn) throws Exception {
        handle.commitTxn(txn, Map.of(), 0).get(10, TimeUnit.SECONDS);
        ArgumentCaptor<List<Position>> positions = ArgumentCaptor.captor();
        verify(subscription).acknowledgeMessageAsync(positions.capture(), eq(AckType.Individual), any());
        Map<Position, String> acks = new TreeMap<>();
        positions.getValue().forEach(position -> acks.put(position, ackSet(position)));
        return acks;
    }

    private Map<Position, String> pending() {
        Map<Position, String> acks = new TreeMap<>();
        handle.getIndividualAckPositions().forEach((position, ack) -> acks.put(position, ackSet(ack.left)));
        return acks;
    }

    private static String ackSet(Position position) {
        long[] ackSet = AckSetStateUtil.getAckSetArrayOrNull(position);
        return ackSet == null ? "whole" : Arrays.toString(ackSet);
    }

    private void cursorKeepsBatchIndexAcks(boolean enabled) {
        when(subscription.getTopic().getBrokerService().getPulsar().getConfig()
                .isAcknowledgmentAtBatchIndexLevelEnabled()).thenReturn(enabled);
    }

    /** The replay must restore the same pending acks. */
    private void reload() throws Exception {
        Map<Position, String> before = pending();
        load();
        assertThat(pending()).isEqualTo(before);
    }

    private void load() throws Exception {
        if (handle != null) {
            handle.closeAsync().get(10, TimeUnit.SECONDS);
        }
        handle = new PendingAckHandleImpl(subscription);
        handle.pendingAckHandleFuture().get(10, TimeUnit.SECONDS);
    }
}
