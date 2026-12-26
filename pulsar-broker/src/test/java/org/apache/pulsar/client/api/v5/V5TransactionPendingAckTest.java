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
package org.apache.pulsar.client.api.v5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.google.common.collect.Sets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleImpl;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.api.v5.config.BatchingPolicy;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.assertj.core.api.SoftAssertions;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The acknowledgments that a transaction has pending on a segment must take effect when the transaction commits, and
 * be released when it aborts: also when the segment was loaded again in between, and when the segment has changed
 * from being shared by consumers to belonging to one, which acknowledges cumulatively.
 */
@Test(groups = "broker")
public class V5TransactionPendingAckTest extends MockedPulsarServiceBaseTest {

    private static final String NAMESPACE = "pulsar/txn-pending-ack";
    private static final String SUBSCRIPTION = "sub";
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private PulsarClient v5Client;

    private enum Acks { INDIVIDUAL, PART_OF_BATCH, CUMULATIVE }

    private enum Reload { NONE, UNLOAD, COMMIT_WHILE_UNLOADED, BROKER_RESTART }

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        ServiceConfiguration config = getDefaultConf();
        config.setTransactionCoordinatorEnabled(true);
        config.setTopicLevelPoliciesEnabled(false);
        config.setAcknowledgmentAtBatchIndexLevelEnabled(true);
        // The records of a committed transaction's acks are deleted once the cursor has written the acks
        config.setManagedLedgerCursorPositionFlushSeconds(1);
        super.internalSetup(config);

        admin.clusters().createCluster("test",
                ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        admin.tenants().createTenant(NamespaceName.SYSTEM_NAMESPACE.getTenant(),
                new TenantInfoImpl(Sets.newHashSet("appid1"), Sets.newHashSet("test")));
        admin.namespaces().createNamespace(NAMESPACE, Sets.newHashSet("test"));
        admin.namespaces().createNamespace(NamespaceName.SYSTEM_NAMESPACE.toString());
        pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .createPartitionedTopic(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN,
                        new PartitionedTopicMetadata(1));
        v5Client = newV5Client();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        if (v5Client != null) {
            v5Client.close();
            v5Client = null;
        }
        super.internalCleanup();
    }

    @DataProvider
    public static Object[][] reloads() {
        List<Object[]> cases = new ArrayList<>();
        for (Acks acks : Acks.values()) {
            for (Reload reload : Reload.values()) {
                cases.add(new Object[] {acks, reload});
            }
        }
        return cases.toArray(new Object[0][]);
    }

    /**
     * Consumes and produces in one transaction, and loads the input's segment again before the commit is applied. The
     * new load doesn't apply cumulative acks: such an ack can cover a message that its consumer never got, because
     * the ack of another transaction hid it.
     */
    @Test(dataProvider = "reloads")
    public void testCommitWithPendingAcks(Acks acks, Reload reload) throws Exception {
        String input = newScalableTopic();
        String output = newScalableTopic();
        String segment = segmentOf(input);
        sendInput(input, acks == Acks.PART_OF_BATCH);
        assertThat(topic(segment).getManagedLedger().getNumberOfEntries())
                .isEqualTo(acks == Acks.PART_OF_BATCH ? 1 : 4);

        Transaction txn = v5Client.newTransaction();
        try (var producer = v5Client.newProducer(Schema.string()).topic(output).create()) {
            producer.newMessage().transaction(txn).value("output").send();
        }
        List<String> notAcknowledged;
        if (acks == Acks.CUMULATIVE) {
            try (var consumer = streamConsumer(input)) {
                List<Message<String>> messages = receive(consumer, 4);
                consumer.acknowledgeCumulative(messages.get(1).id(), txn);
                awaitPendingAcks(segment, 1);
            }
            notAcknowledged = reload == Reload.NONE ? List.of("m-2", "m-3") : List.of("m-0", "m-1", "m-2", "m-3");
        } else {
            try (var consumer = queueConsumer(input)) {
                for (int i = 0; i < 4; i++) {
                    Message<String> message = consumer.receive(TIMEOUT);
                    assertThat(message).isNotNull();
                    if (List.of("m-0", "m-2").contains(message.value())) {
                        consumer.acknowledge(message.id(), txn);
                    }
                }
                awaitPendingAcks(segment, 2);
            }
            notAcknowledged = List.of("m-1", "m-3");
        }
        TxnID txnId = TxnIds.fromKey(pendingAcks(segment).get(0).txnId());

        switch (reload) {
            case NONE -> txn.commit();
            case UNLOAD -> {
                reload(input, segment);
                txn.commit();
            }
            case COMMIT_WHILE_UNLOADED -> {
                topic(segment).close().get(20, TimeUnit.SECONDS);
                txn.commit();
                load(input, segment);
            }
            case BROKER_RESTART -> {
                v5Client.close();
                restartBroker();
                v5Client = newV5Client();
                load(input, segment);
                // The client that has the transaction doesn't know the new broker's address
                pulsar.getTransactionCoordinatorV5().endTransaction(txnId, TxnAction.COMMIT_VALUE)
                        .get(20, TimeUnit.SECONDS);
            }
            default -> throw new IllegalArgumentException(reload.toString());
        }
        if (acks == Acks.CUMULATIVE) {
            awaitPendingAcks(segment, 0);
        } else {
            // The records stay until the cursor has written the acks
            awaitAcknowledged(segment, acks == Acks.PART_OF_BATCH);
        }

        List<String> deliveredAgain = acks == Acks.CUMULATIVE
                ? receiveAll(streamConsumer(input)) : receiveAll(queueConsumer(input));
        List<String> delivered = receiveAll(queueConsumer(output));
        SoftAssertions.assertSoftly(softly -> {
            softly.assertThat(delivered).as("output").containsExactly("output");
            softly.assertThat(deliveredAgain).as("input that is delivered again")
                    .containsExactlyInAnyOrderElementsOf(notAcknowledged);
        });
    }

    /** The messages from before the load are delivered again as long as their transaction is open. */
    @Test
    public void testOtherTransactionCannotAcknowledgeMessageOfTransactionCommittedAfterReload() throws Exception {
        String topicName = newScalableTopic();
        String segment = segmentOf(topicName);
        sendInput(topicName, false);
        Transaction txn = v5Client.newTransaction();
        acknowledgeInTransaction(topicName, segment, txn, "m-0", "m-2");
        reload(topicName, segment);

        try (var consumer = queueConsumer(topicName)) {
            Message<String> again = null;
            for (int i = 0; i < 4; i++) {
                Message<String> message = consumer.receive(TIMEOUT);
                assertThat(message).isNotNull();
                again = message.value().equals("m-0") ? message : again;
            }
            assertThat(again).as("m-0 while its transaction is open").isNotNull();
            txn.commit();
            awaitAcknowledged(segment, false);

            Transaction other = v5Client.newTransaction();
            MessageId id = again.id();
            assertThatThrownBy(() -> {
                consumer.acknowledge(id, other);
                other.commit();
            }).isInstanceOf(PulsarClientException.TransactionConflictException.class);
        }
    }

    /**
     * The cursor confirms acks before it has written them. A crash in between is simulated by putting back what the
     * cursor had stored before the acks: closing the segment can't lose them.
     */
    @Test
    public void testCrashBetweenCommitAndWriteOfTheCursor() throws Exception {
        String topicName = newScalableTopic();
        String segment = segmentOf(topicName);
        sendInput(topicName, false);
        // The cursor stores the generation of the acks before the first one
        Transaction aborted = v5Client.newTransaction();
        acknowledgeInTransaction(topicName, segment, aborted, "m-0", "m-1");
        aborted.abort();
        awaitPendingAcks(segment, 0);
        MetadataStore store = pulsar.getLocalMetadataStore();
        String cursorPath = "/managed-ledgers/" + topic(segment).getManagedLedger().getName() + "/" + SUBSCRIPTION;
        topic(segment).close().get(20, TimeUnit.SECONDS);
        byte[] storedBeforeAcks = store.get(cursorPath).get(20, TimeUnit.SECONDS).orElseThrow().getValue();
        load(topicName, segment);

        Transaction txn = v5Client.newTransaction();
        // Not the first message, so that the cursor's position can't pass the acks, and their records stay
        acknowledgeInTransaction(topicName, segment, txn, "m-1", "m-3");
        txn.commit();
        awaitAcknowledged(segment, false);
        topic(segment).close().get(20, TimeUnit.SECONDS);
        store.put(cursorPath, storedBeforeAcks, Optional.empty()).get(20, TimeUnit.SECONDS);
        load(topicName, segment);

        assertThat(receiveAll(queueConsumer(topicName))).containsExactlyInAnyOrder("m-0", "m-2");
    }

    @DataProvider
    public static Object[][] resets() {
        return new Object[][] {{true}, {false}};
    }

    /** A reset asks for the messages again, so it also undoes the acks that a transaction had before it. */
    @Test(dataProvider = "resets")
    public void testResetUndoesAcksFromBeforeTheLoad(boolean commitBeforeReset) throws Exception {
        String topicName = newScalableTopic();
        String segment = segmentOf(topicName);
        sendInput(topicName, false);
        Transaction txn = v5Client.newTransaction();
        acknowledgeInTransaction(topicName, segment, txn, "m-0", "m-2");
        reload(topicName, segment);
        if (commitBeforeReset) {
            txn.commit();
            awaitAcknowledged(segment, false);
        }

        PersistentTopic loaded = topic(segment);
        loaded.getSubscription(SUBSCRIPTION).resetCursor(loaded.getManagedLedger().getFirstPosition())
                .get(20, TimeUnit.SECONDS);
        if (!commitBeforeReset) {
            txn.commit();
        }
        reload(topicName, segment);

        assertThat(receiveAll(queueConsumer(topicName))).containsExactlyInAnyOrder("m-0", "m-1", "m-2", "m-3");
    }

    /**
     * The cursor has got the acks of the commit before the reset, but the executor, which other subscriptions use too,
     * ends the commit only afterwards. The reset must deliver the messages again.
     */
    @Test(timeOut = 60000)
    public void testResetBeforeExecutorEndsCommit() throws Exception {
        String topicName = newScalableTopic();
        String segment = segmentOf(topicName);
        sendInput(topicName, false);
        Transaction txn = v5Client.newTransaction();
        acknowledgeInTransaction(topicName, segment, txn, "m-1", "m-2");
        ManagedCursorImpl cursor = acknowledgeFirstMessage(topicName, segment);

        PendingAckHandleImpl handle = pendingAckHandle(segment);
        long beforeCommit = cursor.getCursorLedgerLastEntry();
        var ackStored = pulsarTestContext.getMockBookKeeper().addEntryResponseGate();
        var resetStored = pulsarTestContext.getMockBookKeeper().addEntryResponseGate();
        var releaseExecutor = new CompletableFuture<Void>();
        try {
            txn.commit();
            Awaitility.await().atMost(TIMEOUT).until(() -> cursor.getCursorLedgerLastEntry() == beforeCommit + 1);
            PersistentTopic loaded = topic(segment);
            CompletableFuture<Void> reset = loaded.getSubscription(SUBSCRIPTION)
                    .resetCursor(loaded.getManagedLedger().getFirstPosition());
            // The reset has used the executor by now
            Awaitility.await().atMost(TIMEOUT).until(() -> cursor.getCursorLedgerLastEntry() == beforeCommit + 2);
            var beforeReset = handle.getIndividualAckPositions();
            handle.getInternalPinnedExecutor().execute(releaseExecutor::join);
            ackStored.complete(null);
            resetStored.complete(null);
            Awaitility.await().atMost(TIMEOUT).until(() -> handle.getIndividualAckPositions() != beforeReset);
            releaseExecutor.complete(null);
            reset.get(20, TimeUnit.SECONDS);
            Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                    assertThat(handle.getStats(false).ongoingTxnSize).isZero());
        } finally {
            ackStored.complete(null);
            resetStored.complete(null);
            releaseExecutor.complete(null);
        }

        assertThat(receiveAll(queueConsumer(topicName))).containsExactlyInAnyOrder("m-0", "m-1", "m-2", "m-3");
    }

    /** Opens the ledger of the cursor. Later acks are written at once. */
    private ManagedCursorImpl acknowledgeFirstMessage(String topicName, String segment) throws Exception {
        try (var consumer = queueConsumer(topicName)) {
            ManagedCursorImpl cursor = (ManagedCursorImpl) cursor(segment);
            cursor.setThrottleMarkDelete(0);
            Message<String> first = consumer.receive(TIMEOUT);
            assertThat(first.value()).isEqualTo("m-0");
            consumer.acknowledge(first.id());
            // Its write is the second one in the ledger
            Awaitility.await().atMost(TIMEOUT).until(() -> cursor.getNumberOfEntriesInBacklog(true) == 3
                    && cursor.getMarkDeletedPosition().equals(cursor.getPersistentMarkDeletedPosition()));
            return cursor;
        }
    }

    /**
     * The consumer that gets the whole segment doesn't receive the message that the open transaction has acknowledged,
     * and its own cumulative ack covers it. After a reload and the abort, both messages must come again.
     */
    @Test
    public void testReloadLosesNoMessageOfAbortedTransactionThatCumulativeAckCovers() throws Exception {
        String topicName = newUnscaledTopic();
        String segment = segmentOf(topicName);
        StreamConsumer<String> staying = streamConsumer(topicName);
        StreamConsumer<String> leaving = streamConsumer(topicName);
        awaitSubscription(segment, SubType.Key_Shared, 2);
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topicName)
                .batchingPolicy(BatchingPolicy.ofDisabled()).create();
        String key = findKey(producer, leaving, staying);
        producer.newMessage().key(key).value("in-transaction").send();
        Transaction txn = v5Client.newTransaction();
        leaving.acknowledgeCumulative(leaving.receive(TIMEOUT).id(), txn);
        awaitPendingAcks(segment, 1);
        leaving.close();
        awaitSubscription(segment, SubType.Exclusive, 1);
        producer.newMessage().key(key).value("later").send();
        Message<String> later = staying.receive(TIMEOUT);
        assertThat(later.value()).isEqualTo("later");
        Transaction other = v5Client.newTransaction();
        staying.acknowledgeCumulative(later.id(), other);
        awaitPendingAcks(segment, 2);
        staying.close();

        reload(topicName, segment);
        other.commit();
        txn.abort();
        awaitPendingAcks(segment, 0);

        assertThat(receiveAll(streamConsumer(topicName))).containsExactly("in-transaction", "later");
    }

    @DataProvider
    public static Object[][] outcomes() {
        return new Object[][] {{true, true}, {true, false}, {false, true}, {false, false}};
    }

    /**
     * A transaction acknowledges messages of a segment that two consumers share, so individually. One consumer leaves,
     * the other one gets the whole segment, and acknowledges the next messages cumulatively, in another transaction.
     * They are sent only then: messages that the other consumer receives before the change are acknowledged
     * individually, and hold up the change until they are.
     */
    @Test(dataProvider = "outcomes")
    public void testEndOfTransactionWhileOtherOneAcknowledgesCumulatively(boolean commit, boolean otherAcknowledges)
            throws Exception {
        String topicName = newUnscaledTopic();
        String segment = segmentOf(topicName);
        @Cleanup
        StreamConsumer<String> staying = streamConsumer(topicName);
        @Cleanup
        StreamConsumer<String> leaving = streamConsumer(topicName);
        int count = 32;
        try (var producer = v5Client.newProducer(Schema.string()).topic(topicName)
                .batchingPolicy(BatchingPolicy.ofDisabled()).create()) {
            for (int i = 0; i < count; i++) {
                producer.newMessage().key("key-" + i).value("m-" + i).send();
            }
        }
        List<Message<String>> ofStaying = new ArrayList<>();
        List<Message<String>> ofLeaving = new ArrayList<>();
        Awaitility.await().atMost(TIMEOUT).until(() -> {
            poll(staying, ofStaying);
            poll(leaving, ofLeaving);
            return ofStaying.size() + ofLeaving.size() == count;
        });
        assertThat(ofStaying).isNotEmpty();
        assertThat(ofLeaving).isNotEmpty();

        Transaction txn = v5Client.newTransaction();
        staying.acknowledgeCumulative(ofStaying.get(ofStaying.size() - 1).id(), txn);
        awaitPendingAcks(segment, ofStaying.size());
        TxnID txnId = TxnIds.fromKey(pendingAcks(segment).get(0).txnId());

        leaving.acknowledgeCumulative(ofLeaving.get(ofLeaving.size() - 1).id());
        Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(cursor(segment).getNumberOfEntriesInBacklog(false)).isEqualTo(ofStaying.size()));
        leaving.close();
        awaitSubscription(segment, SubType.Exclusive, 1);
        int laterCount = 8;
        try (var producer = v5Client.newProducer(Schema.string()).topic(topicName)
                .batchingPolicy(BatchingPolicy.ofDisabled()).create()) {
            for (int i = 0; i < laterCount; i++) {
                producer.newMessage().key("key-" + i).value("later-" + i).send();
            }
        }
        List<Message<String>> later = receive(staying, laterCount);
        assertThat(values(later)).allMatch(value -> value.startsWith("later-"));
        Transaction other = v5Client.newTransaction();
        if (otherAcknowledges) {
            staying.acknowledgeCumulative(later.get(later.size() - 1).id(), other);
            awaitPendingAcks(segment, ofStaying.size() + 1);
            TxnID otherId = pendingAcks(segment).stream().map(op -> TxnIds.fromKey(op.txnId()))
                    .filter(id -> !id.equals(txnId)).findFirst().orElseThrow();
            Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                    assertThat(pendingAckHandle(segment).getTransactionInPendingAckStats(otherId)
                            .cumulativeAckPosition).isNotNull());
        }

        if (commit) {
            txn.commit();
        } else {
            txn.abort();
        }
        awaitPendingAcks(segment, otherAcknowledges ? 1 : 0);
        other.abort();
        awaitPendingAcks(segment, 0);
        staying.close();

        List<String> expected = new ArrayList<>(values(later));
        if (!commit) {
            expected.addAll(values(ofStaying));
        }
        List<String> deliveredAgain = receiveAll(streamConsumer(topicName));
        // The broker doesn't deliver messages with a pending ack. Loaded again, it has only what is persisted.
        topic(segment).close().get(20, TimeUnit.SECONDS);
        List<String> deliveredAfterReload = receiveAll(streamConsumer(topicName));
        SoftAssertions.assertSoftly(softly -> {
            softly.assertThat(deliveredAgain).as("messages that are delivered again")
                    .containsExactlyInAnyOrderElementsOf(expected);
            softly.assertThat(deliveredAfterReload).as("messages that are delivered again after a reload")
                    .containsExactlyInAnyOrderElementsOf(expected);
        });
    }

    /**
     * A consumer acknowledges a message of a shared segment in a transaction, and leaves. The other consumer gets the
     * whole segment. If the transaction aborts, the other consumer must receive the message. If it commits, the
     * message must not be delivered again.
     */
    @Test(dataProvider = "endOfTransaction")
    public void testEndOfTransactionAfterConsumerLeftSharedSegment(boolean commit) throws Exception {
        String topicName = newUnscaledTopic();
        String segment = segmentOf(topicName);
        @Cleanup
        StreamConsumer<String> staying = streamConsumer(topicName);
        @Cleanup
        StreamConsumer<String> leaving = streamConsumer(topicName);
        awaitSubscription(segment, SubType.Key_Shared, 2);
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topicName)
                .batchingPolicy(BatchingPolicy.ofDisabled()).create();
        String key = findKey(producer, leaving, staying);

        producer.newMessage().key(key).value("in-transaction").send();
        Position position = topic(segment).getManagedLedger().getLastConfirmedEntry();
        Message<String> message = leaving.receive(TIMEOUT);
        assertThat(message.value()).isEqualTo("in-transaction");
        Transaction txn = v5Client.newTransaction();
        leaving.acknowledgeCumulative(message.id(), txn);
        awaitPendingAcks(segment, 1);
        Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(pendingAckHandle(segment).getStats(false).ongoingTxnSize).isEqualTo(1));
        leaving.close();
        awaitSubscription(segment, SubType.Exclusive, 1);

        if (commit) {
            txn.commit();
        } else {
            txn.abort();
        }
        awaitPendingAcks(segment, 0);

        producer.newMessage().key(key).value("later").send();
        List<String> received = new ArrayList<>();
        Message<String> next;
        while ((next = staying.receive(Duration.ofSeconds(3))) != null) {
            received.add(next.value());
            staying.acknowledgeCumulative(next.id());
        }
        if (commit) {
            assertThat(received).containsExactly("later");
            assertThat(cursor(segment).isMessageDeleted(position)).as("acknowledged").isTrue();
        } else {
            assertThat(received).containsExactly("in-transaction", "later");
        }
    }

    /**
     * The opposite change: a consumer that has the whole segment acknowledges cumulatively in a transaction, and then
     * shares the segment with another consumer. Two transactions that commit must not have processed one message, and
     * after an abort all messages must be delivered again.
     */
    @Test(dataProvider = "endOfTransaction")
    public void testSegmentIsSharedWhileCumulativeAckIsPending(boolean commit) throws Exception {
        String topicName = newUnscaledTopic();
        String segment = segmentOf(topicName);
        @Cleanup
        StreamConsumer<String> first = streamConsumer(topicName);
        int count = 32;
        try (var producer = v5Client.newProducer(Schema.string()).topic(topicName)
                .batchingPolicy(BatchingPolicy.ofDisabled()).create()) {
            for (int i = 0; i < count; i++) {
                producer.newMessage().key("key-" + i).value("m-" + i).send();
            }
        }
        List<Message<String>> messages = receive(first, count);
        Transaction txn = v5Client.newTransaction();
        first.acknowledgeCumulative(messages.get(count - 1).id(), txn);
        awaitPendingAcks(segment, 1);

        @Cleanup
        StreamConsumer<String> second = streamConsumer(topicName);
        awaitSubscription(segment, SubType.Key_Shared, 2);
        List<Message<String>> again = new ArrayList<>();
        Awaitility.await().pollDelay(Duration.ofSeconds(3)).atMost(TIMEOUT).until(() -> {
            poll(second, again);
            return true;
        });
        if (!commit) {
            txn.abort();
            List<Message<String>> ofFirst = new ArrayList<>();
            poll(first, ofFirst);
            poll(second, again);
            Set<String> delivered = new HashSet<>(values(ofFirst));
            delivered.addAll(values(again));
            assertThat(delivered).as("delivered again after the abort").containsAll(values(messages));
            return;
        }
        boolean otherCommitted = false;
        if (!again.isEmpty()) {
            Transaction other = v5Client.newTransaction();
            second.acknowledgeCumulative(again.get(again.size() - 1).id(), other);
            try {
                other.commit();
                otherCommitted = true;
            } catch (PulsarClientException e) {
                assertThat(e).isInstanceOf(PulsarClientException.TransactionConflictException.class);
            }
        }
        txn.commit();

        assertThat(otherCommitted ? values(again) : List.of()).as("messages of two committed transactions").isEmpty();
    }

    @DataProvider
    public static Object[][] endOfTransaction() {
        return new Object[][] {{true}, {false}};
    }

    // ---- helpers ----------------------------------------------------------

    private String newUnscaledTopic() throws Exception {
        String topicName = newScalableTopic();
        // Else the segment would be split for the second consumer
        admin.scalableTopics().setAutoScalePolicy(topicName, AutoScalePolicyOverride.builder().enabled(false).build());
        return topicName;
    }

    /** Finds a key that the owner receives, and acknowledges all messages sent for it. */
    private static String findKey(Producer<String> producer, StreamConsumer<String> owner,
                                  StreamConsumer<String> other) throws Exception {
        for (int i = 0; i < 64; i++) {
            producer.newMessage().key("key-" + i).value("probe").send();
            Message<String> ofOwner = null;
            Message<String> ofOther = null;
            while (ofOwner == null && ofOther == null) {
                ofOwner = owner.receive(Duration.ofMillis(100));
                ofOther = other.receive(Duration.ofMillis(100));
            }
            if (ofOwner != null) {
                owner.acknowledgeCumulative(ofOwner.id());
                return "key-" + i;
            }
            other.acknowledgeCumulative(ofOther.id());
        }
        throw new AssertionError("The consumer owns none of the keys");
    }

    private ManagedCursor cursor(String segment) throws Exception {
        return topic(segment).getSubscription(SUBSCRIPTION).getCursor();
    }

    private void awaitSubscription(String segment, SubType type, int consumers) {
        Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> {
            PersistentSubscription subscription = topic(segment).getSubscription(SUBSCRIPTION);
            assertThat(subscription.getType()).isEqualTo(type);
            assertThat(subscription.getConsumers()).hasSize(consumers);
        });
    }

    private PulsarClient newV5Client() throws Exception {
        return PulsarClient.builder()
                .serviceUrl(pulsar.getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(5)).build())
                .build();
    }

    private String newScalableTopic() throws Exception {
        String name = "topic://" + NAMESPACE + "/scalable-" + UUID.randomUUID().toString().substring(0, 8);
        admin.scalableTopics().createScalableTopic(name, 1);
        return name;
    }

    private String segmentOf(String topicName) throws Exception {
        var segment = admin.scalableTopics().getMetadata(topicName).getSegments().values().iterator().next();
        return SegmentTopicName.fromParent(TopicName.get(topicName),
                new HashRange(segment.getHashRange().getStart(), segment.getHashRange().getEnd()),
                segment.getSegmentId()).toString();
    }

    private void sendInput(String topicName, boolean oneBatch) throws Exception {
        BatchingPolicy batching = oneBatch
                ? BatchingPolicy.builder().maxMessages(4).maxPublishDelay(Duration.ofSeconds(10)).build()
                : BatchingPolicy.ofDisabled();
        try (var producer = v5Client.newProducer(Schema.string()).topic(topicName).batchingPolicy(batching)
                .create()) {
            List<CompletableFuture<?>> sends = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                sends.add(producer.async().newMessage().key("key").value("m-" + i).send());
            }
            for (CompletableFuture<?> send : sends) {
                send.get(20, TimeUnit.SECONDS);
            }
        }
    }

    private QueueConsumer<String> queueConsumer(String topicName) throws Exception {
        return v5Client.newQueueConsumer(Schema.string()).topic(topicName).subscriptionName(SUBSCRIPTION)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST).subscribe();
    }

    /** Acknowledges two messages individually. */
    private void acknowledgeInTransaction(String topicName, String segment, Transaction txn, String first,
                                          String second) throws Exception {
        try (var consumer = queueConsumer(topicName)) {
            for (int i = 0; i < 4; i++) {
                Message<String> message = consumer.receive(TIMEOUT);
                assertThat(message).isNotNull();
                if (List.of(first, second).contains(message.value())) {
                    consumer.acknowledge(message.id(), txn);
                }
            }
            awaitPendingAcks(segment, 2);
        }
    }

    private StreamConsumer<String> streamConsumer(String topicName) throws Exception {
        return v5Client.newStreamConsumer(Schema.string()).topic(topicName).subscriptionName(SUBSCRIPTION)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST).subscribe();
    }

    private static List<Message<String>> receive(StreamConsumer<String> consumer, int count) throws Exception {
        List<Message<String>> messages = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            Message<String> message = consumer.receive(TIMEOUT);
            assertThat(message).as("message %s of %s", i + 1, count).isNotNull();
            messages.add(message);
        }
        return messages;
    }

    private static void poll(StreamConsumer<String> consumer, List<Message<String>> messages) throws Exception {
        Message<String> message;
        while ((message = consumer.receive(Duration.ofMillis(100))) != null) {
            messages.add(message);
        }
    }

    private static List<String> values(List<Message<String>> messages) {
        return messages.stream().map(Message::value).toList();
    }

    private static List<String> receiveAll(StreamConsumer<String> consumer) throws Exception {
        List<String> values = new ArrayList<>();
        try (consumer) {
            Message<String> message;
            while ((message = consumer.receive(Duration.ofSeconds(3))) != null) {
                values.add(message.value());
            }
        }
        return values;
    }

    private static List<String> receiveAll(QueueConsumer<String> consumer) throws Exception {
        List<String> values = new ArrayList<>();
        try (consumer) {
            Message<String> message;
            while ((message = consumer.receive(Duration.ofSeconds(3))) != null) {
                values.add(message.value());
            }
        }
        return values;
    }

    private PersistentTopic topic(String segment) throws Exception {
        return (PersistentTopic) pulsar.getBrokerService().getTopic(segment, false).get(20, TimeUnit.SECONDS)
                .orElseThrow();
    }

    private PendingAckHandleImpl pendingAckHandle(String segment) throws Exception {
        PersistentSubscription subscription = topic(segment).getSubscription(SUBSCRIPTION);
        return (PendingAckHandleImpl) subscription.getPendingAckHandle();
    }

    /** Loads the segment, and waits until the pending acks are recovered. */
    private void load(String topicName, String segment) throws Exception {
        v5Client.newProducer(Schema.string()).topic(topicName).create().close();
        pendingAckHandle(segment).pendingAckHandleFuture().get(20, TimeUnit.SECONDS);
    }

    private void reload(String topicName, String segment) throws Exception {
        topic(segment).close().get(20, TimeUnit.SECONDS);
        load(topicName, segment);
    }

    /** Waits until the cursor has the acks of two messages, or of m-0 and m-2 if they are in one batch. */
    private void awaitAcknowledged(String segment, boolean oneBatch) {
        Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> {
            if (oneBatch) {
                assertThat(cursor(segment).getDeletedBatchIndexesAsLongArray(
                        topic(segment).getManagedLedger().getLastConfirmedEntry())).isEqualTo(new long[] {0b1010L});
            } else {
                assertThat(cursor(segment).getNumberOfEntriesInBacklog(true)).isEqualTo(2);
            }
        });
    }

    private List<TxnMetadataStore.OpRecord> pendingAcks(String segment) throws Exception {
        return new TxnMetadataStore(pulsar.getLocalMetadataStore())
                .collectAckOpsForSegmentSubscription(segment, SUBSCRIPTION).get(20, TimeUnit.SECONDS);
    }

    private void awaitPendingAcks(String segment, int count) {
        Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(pendingAcks(segment)).hasSize(count));
    }
}
