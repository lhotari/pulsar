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
package org.apache.pulsar.broker.transaction.pendingack;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.TransactionTestBase;
import org.apache.pulsar.broker.transaction.pendingack.impl.MLPendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.impl.MLPendingAckStoreProvider;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleImpl;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.MockZooKeeper;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Tests for apache/pulsar#27752: a successful cursor reset must not keep hiding the batch
 * indexes of committed transactional ACKs on the live owner.
 */
@CustomLog
@Test(groups = "broker")
public class PendingAckCursorResetTest extends TransactionTestBase {

    private static final int NUM_PARTITIONS = 16;

    @BeforeClass(alwaysRun = true)
    protected void setup() throws Exception {
        // Some tests hold the answers to the next writes. This keeps other cursors from writing meanwhile.
        conf.setManagedLedgerCursorPositionFlushSeconds(3600);
        setUpBase(1, NUM_PARTITIONS, NAMESPACE1 + "/test", 0);
    }

    @AfterClass(alwaysRun = true)
    protected void cleanup() {
        super.internalCleanup();
    }

    /**
     * Reproduces apache/pulsar#27752. Produce a batched entry of 4 messages, acknowledge
     * batch index 0 in a transaction and commit it, then seek the subscription to earliest.
     * A consumer reconnecting to the same owner broker must receive all 4 messages,
     * including the index that was acknowledged in the committed transaction. Before the
     * fix, the reset leaves the committed position in {@code individualAckPositions}, so
     * {@code AbstractBaseDispatcher.filterEntriesForConsumer} keeps applying its merged batch
     * mask and index 0 is never delivered.
     */
    @Test
    public void testSeekAfterCommittedTxnBatchAckDeliversAckedBatchIndex() throws Exception {
        String normalTopic = NAMESPACE1 + "/testSeekAfterCommittedTxnBatchAck";
        String subscriptionName = "test";

        // 1. Subscribe a shared subscription, then produce a batched entry of 4 messages.
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(normalTopic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(normalTopic)
                .enableBatching(true)
                .batchingMaxMessages(4)
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES)
                .create();
        for (int i = 0; i < 4; i++) {
            producer.newMessage().value(("msg-" + i).getBytes(StandardCharsets.UTF_8)).sendAsync();
        }
        producer.flush();

        // 2. Receive the batch on the shared subscription.
        List<Message<byte[]>> received = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            received.add(message);
        }
        MessageIdAdv firstMessageId = (MessageIdAdv) received.get(0).getMessageId();
        // sanity: all 4 messages share one batch entry, so acking index 0 is a partial-batch ack
        assertEquals(firstMessageId.getBatchSize(), 4);

        // 3. Acknowledge batch index 0 in a transaction and commit it.
        Transaction txn = getTxn();
        consumer.acknowledgeAsync(received.get(0).getMessageId(), txn).get();
        txn.commit().get();

        // The position is in pending-ack state after the commit; a successful reset must drop it.
        PendingAckHandleImpl pendingAckHandle = getPendingAckHandle(normalTopic, subscriptionName);
        Position batchPosition = PositionFactory.create(firstMessageId.getLedgerId(), firstMessageId.getEntryId());
        Awaitility.await().untilAsserted(() -> assertTrue(
                pendingAckHandle.getIndividualAckPositions().containsKey(batchPosition)));

        // 4. Seek the subscription to earliest.
        consumer.close();
        admin.topics().resetCursor(normalTopic, subscriptionName, MessageId.earliest);

        // 5. A consumer reconnecting to the same owner must receive all 4 messages, including
        // the index acknowledged in the committed transaction.
        @Cleanup
        Consumer<byte[]> reconnectedConsumer = pulsarClient.newConsumer()
                .topic(normalTopic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
        Set<String> payloads = new HashSet<>();
        for (int i = 0; i < 4; i++) {
            Message<byte[]> message = reconnectedConsumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message, "After the seek, expected all 4 batch messages but only received " + payloads);
            payloads.add(new String(message.getValue(), StandardCharsets.UTF_8));
        }
        assertEquals(payloads, Set.of("msg-0", "msg-1", "msg-2", "msg-3"));
    }

    /**
     * A reset keeps only the open transaction's index hidden when two transactions ack the same batch.
     */
    @Test
    public void testSeekKeepsBatchIndexOfOpenTxnHidden() throws Exception {
        String normalTopic = NAMESPACE1 + "/testSeekKeepsBatchIndexOfOpenTxnHidden";
        String subscriptionName = "test";

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(normalTopic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(normalTopic)
                .enableBatching(true)
                .batchingMaxMessages(4)
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES)
                .create();
        for (int i = 0; i < 4; i++) {
            producer.newMessage().value(("msg-" + i).getBytes(StandardCharsets.UTF_8)).sendAsync();
        }
        producer.flush();
        List<Message<byte[]>> received = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            received.add(message);
        }

        // index 0 is acknowledged by a transaction that stays open
        Transaction openTxn = getTxn();
        try {
            consumer.acknowledgeAsync(received.get(0).getMessageId(), openTxn).get();
            Transaction committedTxn = getTxn();
            consumer.acknowledgeAsync(received.get(1).getMessageId(), committedTxn).get();
            committedTxn.commit().get();

            consumer.close();
            admin.topics().resetCursor(normalTopic, subscriptionName, MessageId.earliest);

            @Cleanup
            Consumer<byte[]> reconnectedConsumer = pulsarClient.newConsumer()
                    .topic(normalTopic)
                    .subscriptionName(subscriptionName)
                    .subscriptionType(SubscriptionType.Shared)
                    .subscribe();
            Set<String> payloads = new HashSet<>();
            for (int i = 0; i < 3; i++) {
                Message<byte[]> message = reconnectedConsumer.receive(10, TimeUnit.SECONDS);
                assertNotNull(message);
                payloads.add(new String(message.getValue(), StandardCharsets.UTF_8));
            }
            assertEquals(payloads, Set.of("msg-1", "msg-2", "msg-3"));
            assertNoMoreMessages(reconnectedConsumer);
        } finally {
            openTxn.abort().get();
        }
    }

    @Test
    public void testSeekRestoresOpenTxnBatchAckAfterMarkDelete() throws Exception {
        String topic = NAMESPACE1 + "/testSeekRestoresOpenTxnBatchAckAfterMarkDelete";
        String subscription = "test";
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Exclusive)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .isAckReceiptEnabled(true)
                .subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .enableBatching(true)
                .batchingMaxMessages(4)
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES)
                .create();
        for (int i = 0; i < 12; i++) {
            producer.sendAsync(new byte[]{(byte) i});
        }
        producer.flush();
        List<MessageId> ids = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            ids.add(message.getMessageId());
        }
        MessageIdAdv first = (MessageIdAdv) ids.get(0);
        assertEquals(first.getBatchSize(), 4);
        Position position = PositionFactory.create(first.getLedgerId(), first.getEntryId());
        PendingAckHandleImpl handle = getPendingAckHandle(topic, subscription);
        Transaction openTxn = getTxn();
        try {
            consumer.acknowledgeAsync(first, openTxn).get();
            assertNotNull(handle.getPositionInPendingAck(position));

            // Move mark-delete past the first batch, then let an individual ack prune its cached mask.
            consumer.acknowledgeCumulative(ids.get(7));
            for (int i = 8; i < 12; i++) {
                consumer.acknowledge(ids.get(i));
            }
            Awaitility.await().untilAsserted(() -> assertNull(handle.getPositionInPendingAck(position)));
            consumer.close();
            admin.topics().resetCursor(topic, subscription, MessageId.earliest);

            @Cleanup
            Consumer<byte[]> reconnected = pulsarClient.newConsumer()
                    .topic(topic)
                    .subscriptionName(subscription)
                    .subscriptionType(SubscriptionType.Exclusive)
                    .subscribe();
            Message<byte[]> next = reconnected.receive(10, TimeUnit.SECONDS);
            assertNotNull(next);
            assertEquals(next.getMessageId(), ids.get(1), "Index 0 is still held by the open transaction");
            assertEquals(handle.getIndividualAckPositions().get(position).getRight().intValue(), first.getBatchSize());
        } finally {
            openTxn.abort().get();
        }
    }

    @DataProvider
    public Object[][] resetSavedInLog() {
        return new Object[][] {{true}, {false}};
    }

    /** The log doesn't have the first reset if an older broker did it. The replay then applies the old commit. */
    @Test(dataProvider = "resetSavedInLog", timeOut = 60000)
    public void testTimestampSeekDuringCommittedAckReplay(boolean resetSavedInLog) throws Exception {
        String topic = NAMESPACE1 + "/testTimestampSeekDuringCommittedAckReplay-" + resetSavedInLog;
        var builder = pulsarClient.newConsumer().topic(topic).subscriptionName("test")
                .subscriptionType(SubscriptionType.Shared);
        MessageIdAdv first;
        MessageId second;
        try (Consumer<byte[]> consumer = builder.subscribe();
             Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(true)
                     .batchingMaxMessages(2).batchingMaxPublishDelay(1, TimeUnit.MINUTES).create()) {
            producer.sendAsync(new byte[]{0});
            producer.sendAsync(new byte[]{1});
            producer.flush();
            first = (MessageIdAdv) consumer.receive(10, TimeUnit.SECONDS).getMessageId();
            second = consumer.receive(10, TimeUnit.SECONDS).getMessageId();
            assertThat(first.getBatchSize()).isEqualTo(2);
            Transaction txn = getTxn();
            consumer.acknowledgeAsync(first, txn).get(10, TimeUnit.SECONDS);
            txn.commit().get(10, TimeUnit.SECONDS);
        }

        // Clear the cursor bitmap while the pending-ack log still contains the historical ACK and COMMIT.
        var original = getSubscription(topic, "test");
        long logLedger = original.getPendingAckManageLedger().get(10, TimeUnit.SECONDS)
                .getLastConfirmedEntry().getLedgerId();
        Position batch = PositionFactory.create(first.getLedgerId(), first.getEntryId());
        if (resetSavedInLog) {
            original.resetCursor(batch).get(10, TimeUnit.SECONDS);
        } else {
            original.getCursor().resetCursor(batch);
            original.getPendingAckHandle().rebuildIndividualAckPositionsAfterReset();
        }
        admin.topics().unload(topic);

        var bkc = pulsarTestContexts.get(0).getMockBookKeeper();
        var replayStarted = new CompletableFuture<Void>();
        var releaseReplay = new CompletableFuture<Void>();
        var releaseLookup = new CompletableFuture<Void>();
        bkc.setReadHandleInterceptor((ledgerId, from, to, entries) -> {
            if (ledgerId == logLedger) {
                replayStarted.complete(null);
                return releaseReplay.thenApply(__ -> entries);
            }
            return CompletableFuture.completedFuture(entries);
        });
        try {
            Topic reopened = getPulsarServiceList().get(0).getBrokerService()
                    .getTopic("persistent://" + topic, true).get(10, TimeUnit.SECONDS).orElseThrow();
            var sub = (PersistentSubscription) reopened.getSubscription("test");
            var handle = (PendingAckHandleImpl) sub.getPendingAckHandle();
            replayStarted.get(10, TimeUnit.SECONDS);
            assertThat(sub.getCursor().getBatchPositionAckSet(batch)).isNull();

            // Admit the seek before replay. If the timestamp lookup starts now, keep it pending
            // until the log and the transaction executor have processed the old COMMIT.
            bkc.setReadHandleInterceptor((ledgerId, from, to, entries) -> ledgerId == batch.getLedgerId()
                    ? releaseLookup.thenApply(__ -> entries) : CompletableFuture.completedFuture(entries));
            var seek = sub.resetCursor(1L);
            releaseReplay.complete(null);
            handle.pendingAckHandleFuture().get(10, TimeUnit.SECONDS);
            handle.getInternalPinnedExecutor().submit(() -> { }).get(10, TimeUnit.SECONDS);
            releaseLookup.complete(null);
            seek.get(10, TimeUnit.SECONDS);
            assertThat(handle.getPositionInPendingAck(batch)).isNull();
            assertThat(sub.getCursor().getBatchPositionAckSet(batch)).isNull();
        } finally {
            bkc.setReadHandleInterceptor(null);
            releaseReplay.complete(null);
            releaseLookup.complete(null);
        }
        @Cleanup
        Consumer<byte[]> reconnected = builder.subscribe();
        assertThat(List.of(reconnected.receive(10, TimeUnit.SECONDS).getMessageId(),
                reconnected.receive(10, TimeUnit.SECONDS).getMessageId())).containsExactlyInAnyOrder(first, second);
    }

    @Test(timeOut = 60000)
    public void testCommitDuringPendingCursorReset() throws Exception {
        String topic = NAMESPACE1 + "/testCommitDuringPendingCursorReset";
        var builder = pulsarClient.newConsumer().topic(topic).subscriptionName("test")
                .subscriptionType(SubscriptionType.Shared)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).isAckReceiptEnabled(true);
        @Cleanup
        Consumer<byte[]> consumer = builder.subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(true)
                .batchingMaxMessages(2).batchingMaxPublishDelay(1, TimeUnit.MINUTES).create();
        // A regular ACK opens the cursor ledger. The transaction only owns index 0 of the next batch.
        producer.send(new byte[]{0});
        producer.sendAsync(new byte[]{1});
        producer.sendAsync(new byte[]{2});
        producer.flush();
        MessageIdAdv first = (MessageIdAdv) consumer.receive(10, TimeUnit.SECONDS).getMessageId();
        consumer.acknowledge(first);
        MessageIdAdv batch = (MessageIdAdv) consumer.receive(10, TimeUnit.SECONDS).getMessageId();
        assertEquals(batch.getBatchSize(), 2);
        assertEquals(batch.getBatchIndex(), 0);
        MessageId last = consumer.receive(10, TimeUnit.SECONDS).getMessageId();
        Transaction txn = getTxn();
        consumer.acknowledgeAsync(batch, txn).get(10, TimeUnit.SECONDS);
        consumer.close();

        PersistentSubscription subscription = getSubscription(topic, "test");
        ManagedCursorImpl cursor = (ManagedCursorImpl) subscription.getCursor();
        PendingAckHandleImpl handle = (PendingAckHandleImpl) subscription.getPendingAckHandle();
        ManagedLedgerImpl pendingAckLog = (ManagedLedgerImpl) handle.getStoreManageLedger().get(10, TimeUnit.SECONDS);
        Position beforeCommit = pendingAckLog.getLastConfirmedEntry();
        long beforeReset = cursor.getCursorLedgerLastEntry();
        assertThat(beforeReset).isNotNegative();
        var gate = pulsarTestContexts.get(0).getMockBookKeeper().addEntryResponseGate();
        try {
            var reset = subscription.resetCursor(PositionFactory.create(first.getLedgerId(), first.getEntryId()));
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> cursor.getCursorLedgerLastEntry() > beforeReset);
            var commit = txn.commit();
            // Drain the COMMIT append callback and the pending-ack task it enqueues while reset is still writing.
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                    pendingAckLog.getLastConfirmedEntry().compareTo(beforeCommit) > 0);
            CompletableFuture.runAsync(() -> { }, pendingAckLog.getExecutor()).get(5, TimeUnit.SECONDS);
            handle.getInternalPinnedExecutor().submit(() -> { }).get(5, TimeUnit.SECONDS);
            assertThat(reset).isNotDone();
            assertThat(commit).isNotDone();
            gate.complete(null);
            reset.get(10, TimeUnit.SECONDS);
            commit.get(10, TimeUnit.SECONDS);
        } finally {
            gate.complete(null);
        }

        // Check the cursor itself too. A stale pending-ack mask could otherwise hide the same index.
        Position position = PositionFactory.create(batch.getLedgerId(), batch.getEntryId());
        assertThat(cursor.getBatchPositionAckSet(position)).containsExactly(2L);
        for (int i = 0; i < 2; i++) {
            @Cleanup
            Consumer<byte[]> reconnected = builder.subscribe();
            assertThat(List.of(reconnected.receive(10, TimeUnit.SECONDS).getMessageId(),
                    reconnected.receive(10, TimeUnit.SECONDS).getMessageId())).containsExactlyInAnyOrder(first, last);
            assertNoMoreMessages(reconnected);
            reconnected.close();
            // The mark of the commit counts as before the reset, but the cursor has stored the ack
            admin.topics().unload(topic);
        }
    }

    /** The commit is written after the first save of the reset, and the cursor undoes its ack. */
    @Test
    public void testReloadAfterCumulativeCommitBeforeCursorIsReset() throws Exception {
        String topic = BrokerTestUtil.newUniqueName(NAMESPACE1 + "/cumulative-commit-before-reset");
        List<MessageId> ids = send(topic, "m-0", "m-1", "m-2");
        Transaction txn = getTxn();
        acknowledge(topic, AckType.Cumulative, ids.get(1), txn);
        PersistentSubscription subscription = getSubscription(topic, "sub");
        PendingAckHandle handle = subscription.getPendingAckHandle();

        // The steps of a reset. The commit comes between the first two.
        handle.saveCursorReset(Duration.ofSeconds(10)).get(10, TimeUnit.SECONDS);
        txn.commit().get(10, TimeUnit.SECONDS);
        subscription.getCursor().resetCursor(getPosition(ids.get(0)));
        handle.rebuildIndividualAckPositionsAfterReset();
        handle.saveCursorReset(Duration.ofSeconds(10)).get(10, TimeUnit.SECONDS);

        assertEquals(receive(topic), List.of("m-0", "m-1", "m-2"));
        admin.topics().unload(topic);
        assertEquals(receive(topic), List.of("m-0", "m-1", "m-2"));
    }

    /** A cumulative commit doesn't wait for the reset, or it would undo it afterwards. */
    @Test
    public void testCumulativeCommitWhileCursorIsReset() throws Exception {
        String topic = BrokerTestUtil.newUniqueName(NAMESPACE1 + "/cumulative-commit-during-reset");
        List<MessageId> ids = send(topic, "m-0", "m-1", "m-2", "m-3");
        // Opens the ledger of the cursor, so that the reset is written there
        commit(topic, AckType.Cumulative, ids.get(0));
        Transaction txn = getTxn();
        acknowledge(topic, AckType.Cumulative, ids.get(2), txn);
        PersistentSubscription subscription = getSubscription(topic, "sub");
        ManagedCursorImpl cursor = (ManagedCursorImpl) subscription.getCursor();
        long beforeReset = cursor.getCursorLedgerLastEntry();
        assertThat(beforeReset).isNotNegative();

        var gate = pulsarTestContexts.get(0).getMockBookKeeper().addEntryResponseGate();
        try {
            CompletableFuture<Void> reset = subscription.resetCursor(getPosition(ids.get(0)));
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> cursor.getCursorLedgerLastEntry() > beforeReset);
            assertThat(txn.commit()).failsWithin(10, TimeUnit.SECONDS)
                    .withThrowableOfType(ExecutionException.class);
            assertThat(reset).isNotDone();
            gate.complete(null);
            reset.get(10, TimeUnit.SECONDS);
        } finally {
            gate.complete(null);
        }
        assertEquals(receive(topic), List.of("m-0", "m-1", "m-2", "m-3"));
        admin.topics().unload(topic);
        assertEquals(receive(topic), List.of("m-0", "m-1", "m-2", "m-3"));
    }

    /**
     * The cursor has got the ack of the commit before the reset, but the executor, which other subscriptions use too,
     * ends the commit only afterwards. The reset must deliver the messages again.
     */
    @Test(timeOut = 60000)
    public void testResetBeforeExecutorEndsCommit() throws Exception {
        String topic = BrokerTestUtil.newUniqueName(NAMESPACE1 + "/reset-before-end-of-commit");
        var builder = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).isAckReceiptEnabled(true);
        @Cleanup
        Consumer<String> consumer = builder.subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(true)
                .batchingMaxMessages(2).batchingMaxPublishDelay(1, TimeUnit.MINUTES).create();
        PersistentSubscription subscription = getSubscription(topic, "sub");
        ManagedCursorImpl cursor = (ManagedCursorImpl) subscription.getCursor();
        PendingAckHandleImpl handle = (PendingAckHandleImpl) subscription.getPendingAckHandle();
        // Each ack is written at once
        cursor.setThrottleMarkDelete(0);
        producer.send("m-0");
        MessageId first = consumer.receive(10, TimeUnit.SECONDS).getMessageId();
        // Opens the ledger of the cursor
        consumer.acknowledge(first);
        producer.send("m-1");
        producer.sendAsync("m-2");
        producer.sendAsync("m-3");
        producer.flush();
        Transaction txn = getTxn();
        // The cursor writes the ack of m-1. For the part of the batch alone, it would write nothing.
        consumer.acknowledgeAsync(consumer.receive(10, TimeUnit.SECONDS).getMessageId(), txn)
                .get(10, TimeUnit.SECONDS);
        MessageIdAdv batch = (MessageIdAdv) consumer.receive(10, TimeUnit.SECONDS).getMessageId();
        assertEquals(batch.getBatchSize(), 2);
        consumer.acknowledgeAsync(batch, txn).get(10, TimeUnit.SECONDS);
        consumer.close();

        long beforeCommit = cursor.getCursorLedgerLastEntry();
        assertThat(beforeCommit).isNotNegative();
        var bookKeeper = pulsarTestContexts.get(0).getMockBookKeeper();
        // The mark of the commit is answered at once, the cursor's writes of the ack and of the reset only later
        bookKeeper.addEntryResponseGate().complete(null);
        var ackStored = bookKeeper.addEntryResponseGate();
        var resetStored = bookKeeper.addEntryResponseGate();
        var releaseExecutor = new CompletableFuture<Void>();
        try {
            // Not through the coordinator, whose log would use the gates
            var commit = handle.commitTxn(txn.getTxnID(), Map.of(), 0);
            Awaitility.await().atMost(10, TimeUnit.SECONDS)
                    .until(() -> cursor.getCursorLedgerLastEntry() == beforeCommit + 1);
            var reset = subscription.resetCursor(getPosition(first));
            Awaitility.await().atMost(10, TimeUnit.SECONDS)
                    .until(() -> cursor.getCursorLedgerLastEntry() == beforeCommit + 2);
            var beforeReset = handle.getIndividualAckPositions();
            handle.getInternalPinnedExecutor().execute(releaseExecutor::join);
            ackStored.complete(null);
            resetStored.complete(null);
            Awaitility.await().atMost(10, TimeUnit.SECONDS)
                    .until(() -> handle.getIndividualAckPositions() != beforeReset);
            assertThat(commit).isNotDone();
            releaseExecutor.complete(null);
            commit.get(10, TimeUnit.SECONDS);
            reset.get(10, TimeUnit.SECONDS);
        } finally {
            ackStored.complete(null);
            resetStored.complete(null);
            releaseExecutor.complete(null);
        }

        assertThat(receive(topic)).containsExactly("m-0", "m-1", "m-2", "m-3");
        // Ends the transaction in the coordinator, and the repeated commit doesn't undo the reset
        txn.commit().get(10, TimeUnit.SECONDS);
        assertThat(receive(topic)).containsExactly("m-0", "m-1", "m-2", "m-3");
    }

    private static Position getPosition(MessageId messageId) {
        MessageIdAdv id = (MessageIdAdv) messageId;
        return PositionFactory.create(id.getLedgerId(), id.getEntryId());
    }

    @DataProvider
    public Object[][] ackTypes() {
        return new Object[][] {{AckType.Individual}, {AckType.Cumulative}};
    }

    /** The pending ack log still has the ack and the commit when the topic is loaded again. */
    @Test(dataProvider = "ackTypes")
    public void testReloadAfterReset(AckType ackType) throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + NAMESPACE1 + "/reload-after-reset");
        List<MessageId> ids = send(topic, "m-0", "m-1", "m-2", "m-3");
        commit(topic, ackType, ids.get(1));
        List<String> rest = ackType == AckType.Cumulative ? List.of("m-2", "m-3") : List.of("m-0", "m-2", "m-3");
        assertEquals(receive(topic), rest);

        admin.topics().resetCursor(topic, "sub", MessageId.earliest);
        admin.topics().unload(topic);
        assertEquals(receive(topic), List.of("m-0", "m-1", "m-2", "m-3"));

        // Commits after the reset count
        commit(topic, ackType, ids.get(1));
        admin.topics().unload(topic);
        assertEquals(receive(topic), rest);
    }

    /** The transaction acknowledges a message before the reset, and commits after it. */
    @Test
    public void testReloadAfterResetWithOpenTransaction() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + NAMESPACE1 + "/reload-after-reset-open");
        List<MessageId> ids = send(topic, "m-0", "m-1", "m-2");
        Transaction txn = getTxn();
        acknowledge(topic, AckType.Individual, ids.get(1), txn);

        admin.topics().resetCursor(topic, "sub", MessageId.earliest);
        admin.topics().unload(topic);
        assertEquals(receive(topic), List.of("m-0", "m-2"));
        txn.commit().get();
        admin.topics().unload(topic);
        assertEquals(receive(topic), List.of("m-0", "m-2"));
    }

    @DataProvider
    public Object[][] failedDeletions() {
        return new Object[][] {{true, true}, {true, false}, {false, true}, {false, false}};
    }

    /** The deletion of a subscription deletes the pending ack log first, and then the cursor. */
    @Test(dataProvider = "failedDeletions")
    public void testResetAfterFailedDeletionOfSubscription(boolean logDeleted, boolean force) throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + NAMESPACE1 + "/reset-after-failed-deletion");
        List<MessageId> ids = send(topic, "m-0", "m-1", "m-2");
        commit(topic, AckType.Individual, ids.get(1));
        String cursorPath = TopicName.get(topic).getPersistenceNamingEncoding() + "/sub";
        String logPath = TopicName.get(MLPendingAckStore.getTransactionPendingAckStoreSuffix(topic, "sub"))
                .getPersistenceNamingEncoding();
        pulsarTestContexts.get(0).getMockZooKeeper().failConditional(KeeperException.Code.BADVERSION,
                (operation, path) -> operation == MockZooKeeper.Op.DELETE
                        && path.equals("/managed-ledgers/" + (logDeleted ? cursorPath : logPath)));
        assertThatThrownBy(() -> admin.topics().deleteSubscription(topic, "sub", force))
                .isInstanceOf(PulsarAdminException.class);
        assertEquals(admin.topics().getSubscriptions(topic), List.of("sub"));

        if (!logDeleted) {
            assertThatThrownBy(() -> admin.topics().resetCursor(topic, "sub", MessageId.earliest))
                    .hasMessageContaining("The reset has changed nothing on subscription sub")
                    .hasMessageContaining("The reset can be tried again after the topic has been unloaded");
            admin.topics().unload(topic);
        }
        admin.topics().resetCursor(topic, "sub", MessageId.earliest);
        assertEquals(receive(topic), List.of("m-0", "m-1", "m-2"));
        admin.topics().unload(topic);
        assertEquals(receive(topic), List.of("m-0", "m-1", "m-2"));
    }

    /** No log is created or opened for a subscription that never had transactional acks. */
    @Test
    public void testResetWithoutTransactionalAcks() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + NAMESPACE1 + "/reset-without-transactions");
        send(topic, "m-0", "m-1");
        assertEquals(receive(topic), List.of("m-0", "m-1"));

        admin.topics().resetCursor(topic, "sub", MessageId.earliest);
        assertEquals(receive(topic), List.of("m-0", "m-1"));

        PersistentSubscription subscription = (PersistentSubscription) getPulsarServiceList().get(0).getBrokerService()
                .getTopicIfExists(topic).get().orElseThrow().getSubscription("sub");
        assertFalse(subscription.getPendingAckHandle().checkIfPendingAckStoreInit());
        assertFalse(new MLPendingAckStoreProvider().checkInitializedBefore(subscription).get());
    }

    private List<MessageId> send(String topic, String... messages) throws Exception {
        admin.topics().createNonPartitionedTopic(topic);
        admin.topics().createSubscription(topic, "sub", MessageId.earliest);
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false)
                .create();
        List<MessageId> ids = new ArrayList<>();
        for (String message : messages) {
            ids.add(producer.send(message));
        }
        return ids;
    }

    private void commit(String topic, AckType ackType, MessageId messageId) throws Exception {
        Transaction txn = getTxn();
        acknowledge(topic, ackType, messageId, txn);
        txn.commit().get();
    }

    private void acknowledge(String topic, AckType ackType, MessageId messageId, Transaction txn) throws Exception {
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscribe();
        if (ackType == AckType.Cumulative) {
            consumer.acknowledgeCumulativeAsync(messageId, txn).get();
        } else {
            consumer.acknowledgeAsync(messageId, txn).get();
        }
    }

    private List<String> receive(String topic) throws Exception {
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscribe();
        List<String> received = new ArrayList<>();
        Message<String> message;
        while ((message = consumer.receive(2, TimeUnit.SECONDS)) != null) {
            received.add(message.getValue());
        }
        return received;
    }

    /**
     * The ack of a commit removes its position from the pending acks if the cursor has deleted it. A reset can complete
     * between the ack and this, and then the position belongs to the other transaction again.
     */
    @Test
    public void testCommitDuringSeekKeepsBatchAckOfOpenTxn() throws Exception {
        String topic = NAMESPACE1 + "/testCommitDuringSeekKeepsBatchAckOfOpenTxn";
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("test")
                .subscriptionType(SubscriptionType.Exclusive)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .isAckReceiptEnabled(true)
                .subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .enableBatching(true)
                .batchingMaxMessages(4)
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES)
                .create();
        for (int i = 0; i < 8; i++) {
            producer.sendAsync(new byte[]{(byte) i});
        }
        producer.flush();
        List<MessageId> ids = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            ids.add(message.getMessageId());
        }
        MessageIdAdv first = (MessageIdAdv) ids.get(0);
        Position position = PositionFactory.create(first.getLedgerId(), first.getEntryId());
        PersistentSubscription subscription = getSubscription(topic, "test");
        PendingAckHandleImpl handle = (PendingAckHandleImpl) subscription.getPendingAckHandle();

        Transaction openTxn = getTxn();
        try {
            consumer.acknowledgeAsync(ids.get(1), openTxn).get(10, TimeUnit.SECONDS);
            Transaction committedTxn = getTxn();
            consumer.acknowledgeAsync(ids.get(0), committedTxn).get(10, TimeUnit.SECONDS);
            consumer.acknowledgeCumulativeAsync(ids.get(7)).get(10, TimeUnit.SECONDS);
            assertTrue(subscription.getCursor().isMessageDeleted(position));
            consumer.close();

            AtomicBoolean resetDone = new AtomicBoolean();
            PendingAckHandle resettingHandle = mock(PendingAckHandle.class, delegatesTo(handle));
            doAnswer(invocation -> {
                // Once, since the commit acknowledges again after the reset
                if (resetDone.compareAndSet(false, true)) {
                    // Only these steps of the reset can run here: it also needs the thread that waits for the commit
                    subscription.getCursor().resetCursor(position);
                    handle.rebuildIndividualAckPositionsAfterReset();
                }
                handle.clearIndividualPosition(invocation.getArgument(0));
                return null;
            }).when(resettingHandle).clearIndividualPosition(any());
            FieldUtils.writeField(subscription, "pendingAckHandle", resettingHandle, true);
            try {
                committedTxn.commit().get(30, TimeUnit.SECONDS);
            } finally {
                FieldUtils.writeField(subscription, "pendingAckHandle", handle, true);
            }

            assertFalse(subscription.getCursor().isMessageDeleted(position));
            long[] ackSet = subscription.getCursor().getBatchPositionAckSet(position);
            assertNotNull(ackSet, "The cursor must have the ack of the committed transaction after the reset");
            assertEquals(ackSet[0] & 0b11, 0b10);
            Position pending = handle.getPositionInPendingAck(position);
            assertNotNull(pending, "The ack of the open transaction must still be pending");
            assertEquals(AckSetStateUtil.getAckSetArrayOrNull(pending)[0] & 0b10, 0);
        } finally {
            openTxn.abort().get(10, TimeUnit.SECONDS);
        }
    }

    private PersistentSubscription getSubscription(String topic, String subscriptionName) throws Exception {
        Topic t = getPulsarServiceList().get(0).getBrokerService()
                .getTopic("persistent://" + topic, false).get().orElseThrow();
        return (PersistentSubscription) t.getSubscription(subscriptionName);
    }

    private PendingAckHandleImpl getPendingAckHandle(String topic, String subscriptionName) throws Exception {
        return (PendingAckHandleImpl) getSubscription(topic, subscriptionName).getPendingAckHandle();
    }

    private Transaction getTxn() throws Exception {
        return pulsarClient
                .newTransaction()
                .withTransactionTimeout(2, TimeUnit.MINUTES)
                .build()
                .get();
    }
}
