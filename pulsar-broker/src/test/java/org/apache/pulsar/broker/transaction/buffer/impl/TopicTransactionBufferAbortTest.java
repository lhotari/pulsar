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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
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
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** An abort may only succeed without a marker if the transaction has no message on the topic. */
@Test(groups = "broker")
public class TopicTransactionBufferAbortTest extends SharedPulsarBaseTest {

    private PulsarClient client;
    private TransactionBufferProvider originalProvider;
    /** Completed with the first answer of a transaction buffer to an abort. */
    private CompletableFuture<Void> firstAbort;

    @BeforeMethod(alwaysRun = true)
    public void createClient() throws Exception {
        client = PulsarClient.builder().serviceUrl(getBrokerServiceUrl()).enableTransaction(true).build();
        originalProvider = getPulsar().getTransactionBufferProvider();
        firstAbort = new CompletableFuture<>();
    }

    @AfterMethod(alwaysRun = true)
    public void closeClient() throws Exception {
        getPulsar().setTransactionBufferProvider(originalProvider);
        client.close();
    }

    @Test
    public void testAbortWhileTopicIsUnloaded() throws Exception {
        String topic = newTopicName();
        CompletableFuture<Void> releaseClose = new CompletableFuture<>();
        CompletableFuture<Void> closing = new CompletableFuture<>();
        getPulsar().setTransactionBufferProvider(origin -> !origin.getName().equals(topic)
                ? originalProvider.newTransactionBuffer(origin)
                : new TopicTransactionBuffer((PersistentTopic) origin) {
                    @Override
                    public CompletableFuture<Void> closeAsync() {
                        CompletableFuture<Void> closed = super.closeAsync();
                        closing.complete(null);
                        return closed.thenCompose(__ -> releaseClose);
                    }

                    @Override
                    public CompletableFuture<Void> abortTxn(TxnID txnID, long lowWaterMark) {
                        CompletableFuture<Void> aborted = super.abortTxn(txnID, lowWaterMark);
                        aborted.whenComplete((__, ex) -> firstAbort.complete(null));
                        return aborted;
                    }
                });
        admin.topics().createNonPartitionedTopic(topic);
        Transaction txn = newTransaction();
        try (Producer<String> producer = newProducer(topic)) {
            producer.newMessage(txn).value("aborted").send();
            CompletableFuture<Void> unloaded = admin.topics().unloadAsync(topic);
            try {
                closing.get(10, TimeUnit.SECONDS);
                CompletableFuture<Void> aborted = txn.abort();
                firstAbort.get(10, TimeUnit.SECONDS);
                releaseClose.complete(null);
                unloaded.get(30, TimeUnit.SECONDS);
                aborted.get(30, TimeUnit.SECONDS);
            } finally {
                releaseClose.complete(null);
            }
        }
        assertAborted(topic);
    }

    @Test
    public void testAbortWhileMessageWaitsForFirstSnapshot() throws Exception {
        String topic = newTopicName();
        CompletableFuture<Void> releaseSnapshot = new CompletableFuture<>();
        CompletableFuture<Void> snapshotStarted = new CompletableFuture<>();
        CompletableFuture<Void> abortReceived = new CompletableFuture<>();
        getPulsar().setTransactionBufferProvider(origin -> !origin.getName().equals(topic)
                ? originalProvider.newTransactionBuffer(origin)
                : new TopicTransactionBuffer((PersistentTopic) origin,
                        new SingleSnapshotAbortedTxnProcessorImpl((PersistentTopic) origin) {
                            @Override
                            public CompletableFuture<Void> takeAbortedTxnsSnapshot(Position maxReadPosition) {
                                snapshotStarted.complete(null);
                                return releaseSnapshot.thenCompose(__ -> super.takeAbortedTxnsSnapshot(
                                        maxReadPosition));
                            }
                        }, AbortedTxnProcessor.SnapshotType.Single) {
                    @Override
                    public CompletableFuture<Void> abortTxn(TxnID txnID, long lowWaterMark) {
                        CompletableFuture<Void> aborted = super.abortTxn(txnID, lowWaterMark);
                        abortReceived.complete(null);
                        return aborted;
                    }
                });
        admin.topics().createNonPartitionedTopic(topic);
        Transaction txn = newTransaction();
        try (Producer<String> producer = newProducer(topic)) {
            CompletableFuture<MessageId> sent = producer.newMessage(txn).value("aborted").sendAsync();
            try {
                snapshotStarted.get(10, TimeUnit.SECONDS);
                // The client would wait for its message. This abort doesn't, like the one after a timeout.
                CompletableFuture<Void> aborted = admin.transactions().abortTransactionAsync(txn.getTxnID());
                abortReceived.get(10, TimeUnit.SECONDS);
                releaseSnapshot.complete(null);
                sent.get(10, TimeUnit.SECONDS);
                aborted.get(30, TimeUnit.SECONDS);
            } finally {
                releaseSnapshot.complete(null);
            }
        }
        assertAborted(topic);
    }

    @Test
    public void testAbortWhileTopicIsDeleted() throws Exception {
        String topic = newTopicName();
        CompletableFuture<Void> releaseDeletion = new CompletableFuture<>();
        CompletableFuture<Void> deleting = new CompletableFuture<>();
        getPulsar().setTransactionBufferProvider(origin -> !origin.getName().equals(topic)
                ? originalProvider.newTransactionBuffer(origin)
                : new TopicTransactionBuffer((PersistentTopic) origin) {
                    @Override
                    public CompletableFuture<Void> clearSnapshotAndClose() {
                        CompletableFuture<Void> cleared = super.clearSnapshotAndClose();
                        return cleared.thenCompose(__ -> {
                            deleting.complete(null);
                            return releaseDeletion;
                        });
                    }

                    @Override
                    public CompletableFuture<Void> abortTxn(TxnID txnID, long lowWaterMark) {
                        CompletableFuture<Void> aborted = super.abortTxn(txnID, lowWaterMark);
                        FutureUtil.completeAfter(firstAbort, aborted);
                        return aborted;
                    }
                });
        admin.topics().createNonPartitionedTopic(topic);
        Transaction txn = newTransaction();
        try (Producer<String> producer = newProducer(topic)) {
            producer.newMessage(txn).value("aborted").send();
        }
        CompletableFuture<Void> deleted = admin.topics().deleteAsync(topic, true);
        try {
            deleting.get(10, TimeUnit.SECONDS);
            CompletableFuture<Void> aborted = txn.abort();
            assertNotReady(firstAbort, "Topic is closed");
            assertThat(aborted).isNotDone();
            releaseDeletion.complete(null);
            deleted.get(30, TimeUnit.SECONDS);
            aborted.get(30, TimeUnit.SECONDS);
        } finally {
            releaseDeletion.complete(null);
        }
    }

    @Test
    public void testEndWhileMessageIsQueued() throws Exception {
        CompletableFuture<Void> firstSnapshot = new CompletableFuture<>();
        TopicTransactionBuffer buffer = newBuffer(firstSnapshot);
        TxnID aborted = new TxnID(0, 1);
        TxnID committed = new TxnID(0, 2);
        CompletableFuture<Position> first = buffer.appendBufferToTxn(aborted, 0, message());
        CompletableFuture<Position> second = buffer.appendBufferToTxn(committed, 1, message());

        assertNotReady(buffer.abortTxn(aborted, 0), "waits for the first snapshot");
        assertNotReady(buffer.commitTxn(committed, 0), "waits for the first snapshot");
        // A transaction without a message on the topic doesn't have to wait for the messages of the others
        assertThat(buffer.abortTxn(new TxnID(0, 3), 0)).succeedsWithin(10, TimeUnit.SECONDS);

        firstSnapshot.complete(null);
        first.get(10, TimeUnit.SECONDS);
        second.get(10, TimeUnit.SECONDS);
        assertThat(buffer.getOngoingTxnCount()).isEqualTo(2);
        buffer.abortTxn(aborted, 0).get(10, TimeUnit.SECONDS);
        buffer.commitTxn(committed, 0).get(10, TimeUnit.SECONDS);
        assertThat(buffer.getOngoingTxnCount()).isZero();
        buffer.closeAsync().get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testEndAfterFailedFirstSnapshot() throws Exception {
        TopicTransactionBuffer buffer = newBuffer(
                CompletableFuture.failedFuture(new IllegalStateException("no snapshot")));
        TxnID txn = new TxnID(0, 1);
        CompletableFuture<Position> published = buffer.appendBufferToTxn(txn, 0, message());
        // The message waits until the topic is closed
        assertNotReady(buffer.abortTxn(txn, 0), "waits for the first snapshot");
        assertNotReady(buffer.commitTxn(txn, 0), "waits for the first snapshot");
        assertThat(published).isNotDone();

        // The topic does this when the buffer closes it after the failure, but it has another buffer in this test
        buffer.closeAsync().get(10, TimeUnit.SECONDS);
        assertThat(published).failsWithin(10, TimeUnit.SECONDS)
                .withThrowableThat().withMessageContaining("Topic is closed");
        // The message is sent again to the next buffer of the topic, so the transaction can't end before
        assertNotReady(buffer.abortTxn(txn, 0), "Topic is closed");
        assertNotReady(buffer.commitTxn(txn, 0), "Topic is closed");
    }

    @DataProvider
    public Object[][] booleans() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "booleans")
    public void testAbortInClosedBuffer(boolean cleared) throws Exception {
        TopicTransactionBuffer buffer = newBuffer(CompletableFuture.completedFuture(null));
        (cleared ? buffer.clearSnapshotAndClose() : buffer.closeAsync()).get(10, TimeUnit.SECONDS);
        assertThat(buffer.checkIfClosedAndCleared()).isEqualTo(cleared);
        assertNotReady(buffer.abortTxn(new TxnID(0, 1), 0), "Topic is closed");
    }

    private static void assertNotReady(CompletableFuture<Void> future, String message) {
        assertThat(future).failsWithin(10, TimeUnit.SECONDS).withThrowableThat()
                .withCauseInstanceOf(ServiceUnitNotReadyException.class).withMessageContaining(message);
    }

    private static ByteBuf message() {
        return Unpooled.wrappedBuffer(new byte[] {1});
    }

    /** A recovered buffer of its own on a topic without transactions. */
    private TopicTransactionBuffer newBuffer(CompletableFuture<Void> firstSnapshot) throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        AbortedTxnProcessor processor = mock(AbortedTxnProcessor.class);
        when(processor.recoverFromSnapshot()).thenReturn(CompletableFuture.completedFuture(null));
        when(processor.takeAbortedTxnsSnapshot(any())).thenReturn(firstSnapshot);
        when(processor.clearAbortedTxnSnapshot()).thenReturn(CompletableFuture.completedFuture(null));
        when(processor.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        TopicTransactionBuffer buffer = new TopicTransactionBuffer(
                (PersistentTopic) getTopic(topic, false).get().orElseThrow(), processor,
                AbortedTxnProcessor.SnapshotType.Single);
        buffer.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);
        return buffer;
    }

    /** The transaction isn't open anymore, so that it doesn't hide the message after it. */
    private void assertAborted(String topic) throws Exception {
        try (Producer<String> producer = newProducer(topic);
             Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                     .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe()) {
            producer.send("plain");
            TopicTransactionBuffer buffer = (TopicTransactionBuffer) ((PersistentTopic) getTopic(topic, false).get()
                    .orElseThrow()).getTransactionBuffer();
            Awaitility.await().untilAsserted(() -> assertThat(buffer.getOngoingTxnCount()).isZero());
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            assertThat(message.getValue()).isEqualTo("plain");
        }
    }

    private Producer<String> newProducer(String topic) throws Exception {
        return client.newProducer(Schema.STRING).topic(topic).enableBatching(false).create();
    }

    private Transaction newTransaction() throws Exception {
        return client.newTransaction().withTransactionTimeout(5, TimeUnit.MINUTES).build().get(30, TimeUnit.SECONDS);
    }
}
