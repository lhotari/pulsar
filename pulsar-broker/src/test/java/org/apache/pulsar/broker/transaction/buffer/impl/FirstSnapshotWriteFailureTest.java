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
import io.netty.buffer.ByteBuf;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.systopic.NamespaceEventsSystemTopicFactory;
import org.apache.pulsar.broker.transaction.buffer.AbortedTxnProcessor;
import org.apache.pulsar.broker.transaction.buffer.TransactionBufferProvider;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.common.events.EventType;
import org.apache.pulsar.common.naming.TopicName;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** No message of a transaction may be stored before the first snapshot: the next load wouldn't find the transaction. */
@Test(groups = "broker")
public class FirstSnapshotWriteFailureTest extends SharedPulsarBaseTest {

    private PulsarClient client;
    private TransactionBufferProvider originalProvider;

    @BeforeMethod(alwaysRun = true)
    public void createClient() throws Exception {
        client = PulsarClient.builder().serviceUrl(getBrokerServiceUrl()).enableTransaction(true).build();
        originalProvider = getPulsar().getTransactionBufferProvider();
    }

    @AfterMethod(alwaysRun = true)
    public void closeClient() throws Exception {
        getPulsar().setTransactionBufferProvider(originalProvider);
        client.close();
    }

    @DataProvider
    public Object[][] booleans() {
        return new Object[][] {{false}, {true}};
    }

    /** The broker refuses the snapshots at once, for a while. */
    @Test(dataProvider = "booleans")
    public void testMessagesWaitUntilSnapshotIsStored(boolean deduplication) throws Exception {
        admin.namespaces().setDeduplicationStatus(getNamespace(), deduplication);
        String topic = newTopicName();
        List<TopicTransactionBuffer> buffers = new CopyOnWriteArrayList<>();
        getPulsar().setTransactionBufferProvider(origin -> {
            if (!origin.getName().equals(topic)) {
                return originalProvider.newTransactionBuffer(origin);
            }
            TopicTransactionBuffer buffer = new TopicTransactionBuffer((PersistentTopic) origin);
            buffers.add(buffer);
            return buffer;
        });
        admin.topics().createNonPartitionedTopic(topic);
        buffer(topic);
        TopicName snapshots = NamespaceEventsSystemTopicFactory.getSystemTopicName(
                TopicName.get(topic).getNamespaceObject(), EventType.TRANSACTION_BUFFER_SNAPSHOT);
        getPulsar().getTransactionBufferSnapshotServiceFactory().getTxnBufferSnapshotService()
                .getReferenceWriter(snapshots.getNamespaceObject()).getFuture().get(10, TimeUnit.SECONDS);
        PersistentTopic snapshotTopic = (PersistentTopic) getPulsar().getBrokerService()
                .getTopicIfExists(snapshots.toString()).get(10, TimeUnit.SECONDS).orElseThrow();
        snapshotTopic.getHierarchyTopicPolicies().getTopicMaxMessageSize().updateTopicValue(1, false);
        Transaction txn = newTransaction(topic);
        try (Producer<String> producer = newProducer(topic)) {
            CompletableFuture<MessageId> first = producer.newMessage(txn).value("txn").sendAsync();
            CompletableFuture<MessageId> second = producer.sendAsync("plain");
            // Each round takes five seconds. Without this limit, there are several per second.
            Thread.sleep(12_000);
            assertThat(buffers).hasSizeBetween(2, 4);
            assertThat(first).isNotDone();
            assertThat(second).isNotDone();

            snapshotTopic.getHierarchyTopicPolicies().getTopicMaxMessageSize().updateTopicValue(null, false);
            assertThat(first.get(20, TimeUnit.SECONDS)).isLessThan(second.get(20, TimeUnit.SECONDS));
        } finally {
            snapshotTopic.getHierarchyTopicPolicies().getTopicMaxMessageSize().updateTopicValue(null, false);
        }
        admin.topics().unload(topic);
        TopicTransactionBuffer loaded = buffer(topic);
        assertThat(loaded.getState()).isEqualTo(TopicTransactionBufferState.State.Ready);
        assertThat(loaded.getOngoingTxnCount()).isEqualTo(1);
        assertThat(receive(topic, "open")).isEmpty();
        txn.commit().get(30, TimeUnit.SECONDS);
        assertThat(receive(topic, "committed")).containsExactly("txn", "plain");
    }

    /** The plain message is past the topic's own check when the message before it fails. */
    @Test(dataProvider = "booleans")
    public void testPlainMessageDuringFailureStaysBehindTransactionalOne(boolean deduplication) throws Exception {
        admin.namespaces().setDeduplicationStatus(getNamespace(), deduplication);
        String topic = newTopicName();
        CompletableFuture<Void> snapshot = new CompletableFuture<>();
        CompletableFuture<Void> plainArrived = new CompletableFuture<>();
        List<TopicTransactionBuffer> buffers = new CopyOnWriteArrayList<>();
        getPulsar().setTransactionBufferProvider(origin -> {
            if (!origin.getName().equals(topic) || !buffers.isEmpty()) {
                return originalProvider.newTransactionBuffer(origin);
            }
            TopicTransactionBuffer buffer = new TopicTransactionBuffer((PersistentTopic) origin,
                    failingProcessor((PersistentTopic) origin, snapshot), AbortedTxnProcessor.SnapshotType.Single) {
                @Override
                public void addEntryInPublishOrder(ManagedLedger ledger, ByteBuf headersAndPayload,
                                                   int numberOfMessages, AsyncCallbacks.AddEntryCallback callback,
                                                   Object ctx) {
                    plainArrived.complete(null);
                    // Without a pause: the managed ledger is closed soon after the buffer
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                    while (!checkIfClosed() && System.nanoTime() < deadline) {
                        Thread.onSpinWait();
                    }
                    super.addEntryInPublishOrder(ledger, headersAndPayload, numberOfMessages, callback, ctx);
                }
            };
            buffers.add(buffer);
            return buffer;
        });
        admin.topics().createNonPartitionedTopic(topic);
        buffer(topic);
        Transaction txn = newTransaction(topic);
        try (Producer<String> producer = newProducer(topic)) {
            CompletableFuture<MessageId> first = producer.newMessage(txn).value("txn").sendAsync();
            CompletableFuture<MessageId> second = producer.sendAsync("plain");
            plainArrived.get(10, TimeUnit.SECONDS);
            snapshot.completeExceptionally(new IllegalStateException("injected"));
            assertThat(first.get(20, TimeUnit.SECONDS)).isLessThan(second.get(20, TimeUnit.SECONDS));
        }
        txn.commit().get(30, TimeUnit.SECONDS);
        assertThat(receive(topic, "sub")).containsExactly("txn", "plain");
    }

    @Test(dataProvider = "booleans")
    public void testCloseWhileFailureIsHeldBack(boolean delete) throws Exception {
        String topic = newTopicName();
        List<TopicTransactionBuffer> buffers = new CopyOnWriteArrayList<>();
        getPulsar().setTransactionBufferProvider(origin -> {
            if (!origin.getName().equals(topic) || !buffers.isEmpty()) {
                return originalProvider.newTransactionBuffer(origin);
            }
            TopicTransactionBuffer buffer = new TopicTransactionBuffer((PersistentTopic) origin,
                    failingProcessor((PersistentTopic) origin,
                            CompletableFuture.failedFuture(new IllegalStateException("injected"))),
                    AbortedTxnProcessor.SnapshotType.Single);
            buffers.add(buffer);
            return buffer;
        });
        admin.topics().createNonPartitionedTopic(topic);
        TopicTransactionBuffer failed = buffer(topic);
        Transaction txn = newTransaction(topic);
        try (Producer<String> producer = newProducer(topic)) {
            CompletableFuture<MessageId> sent = producer.newMessage(txn).value("txn").sendAsync();
            Awaitility.await().until(failed::checkIfFirstSnapshotting);
            if (delete) {
                admin.topics().delete(topic, true);
                assertThat(failed.checkIfClosedAndCleared()).isTrue();
            } else {
                admin.topics().unload(topic);
                sent.get(20, TimeUnit.SECONDS);
            }
            TopicTransactionBuffer loaded = delete ? null : buffer(topic);
            // The time after which the first buffer would have closed the topic
            Thread.sleep(6_000);
            if (delete) {
                assertThat(failed.checkIfClosedAndCleared()).isTrue();
            } else {
                assertThat(buffer(topic)).isSameAs(loaded);
                assertThat(loaded.checkIfReady()).isTrue();
            }
        }
    }

    private static AbortedTxnProcessor failingProcessor(PersistentTopic topic, CompletableFuture<Void> snapshot) {
        return new SingleSnapshotAbortedTxnProcessorImpl(topic) {
            @Override
            public CompletableFuture<Void> takeAbortedTxnsSnapshot(Position maxReadPosition) {
                return snapshot;
            }
        };
    }

    private List<String> receive(String topic, String subscription) throws Exception {
        List<String> values = new ArrayList<>();
        try (Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName(subscription)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe()) {
            Message<String> message;
            while ((message = consumer.receive(2, TimeUnit.SECONDS)) != null) {
                values.add(message.getValue());
            }
        }
        return values;
    }

    private Producer<String> newProducer(String topic) throws Exception {
        return client.newProducer(Schema.STRING).topic(topic).enableBatching(false).create();
    }

    private TopicTransactionBuffer buffer(String topic) throws Exception {
        TopicTransactionBuffer buffer = (TopicTransactionBuffer) ((PersistentTopic) getTopic(topic, false)
                .get(10, TimeUnit.SECONDS).orElseThrow()).getTransactionBuffer();
        buffer.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);
        return buffer;
    }

    /** The topic is registered beforehand, so that the first message isn't overtaken by the one sent after it. */
    private Transaction newTransaction(String topic) throws Exception {
        Transaction txn = client.newTransaction().withTransactionTimeout(5, TimeUnit.MINUTES).build()
                .get(30, TimeUnit.SECONDS);
        ((TransactionImpl) txn).registerProducedTopic(topic).get(10, TimeUnit.SECONDS);
        return txn;
    }
}
