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
import com.google.common.collect.Sets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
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
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.assertj.core.api.SoftAssertions;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The acknowledgments that a transaction has pending on a segment must take effect when the transaction commits, and
 * be released when it aborts: also when the segment has changed from being shared by consumers to belonging to one,
 * which acknowledges cumulatively.
 */
@Test(groups = "broker")
public class V5TransactionPendingAckTest extends MockedPulsarServiceBaseTest {

    private static final String NAMESPACE = "pulsar/txn-pending-ack";
    private static final String SUBSCRIPTION = "sub";
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private PulsarClient v5Client;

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

    private PersistentTopic topic(String segment) throws Exception {
        return (PersistentTopic) pulsar.getBrokerService().getTopic(segment, false).get(20, TimeUnit.SECONDS)
                .orElseThrow();
    }

    private PendingAckHandleImpl pendingAckHandle(String segment) throws Exception {
        PersistentSubscription subscription = topic(segment).getSubscription(SUBSCRIPTION);
        return (PendingAckHandleImpl) subscription.getPendingAckHandle();
    }

    private List<TxnMetadataStore.OpRecord> pendingAcks(String segment) throws Exception {
        return new TxnMetadataStore(pulsar.getLocalMetadataStore())
                .collectAckOpsForSegmentSubscription(segment, SUBSCRIPTION).get(20, TimeUnit.SECONDS);
    }

    private void awaitPendingAcks(String segment, int count) {
        Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(pendingAcks(segment)).hasSize(count));
    }
}
