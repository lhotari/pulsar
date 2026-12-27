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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.google.common.util.concurrent.Uninterruptibles;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import lombok.SneakyThrows;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.BrokerServiceException.NotAllowedException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.buffer.AbortedTxnProcessor;
import org.apache.pulsar.broker.transaction.buffer.TransactionBufferProvider;
import org.apache.pulsar.broker.transaction.buffer.impl.TopicTransactionBufferState.State;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TransactionBufferStats;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** A topic can't be terminated or migrated while a transaction is open on it, since that couldn't be ended anymore. */
@Test(groups = "broker")
public class TerminateWithOpenTransactionTest extends SharedPulsarBaseTest {

    private PulsarClient client;

    @BeforeMethod(alwaysRun = true)
    public void createClient() throws Exception {
        client = PulsarClient.builder().serviceUrl(getBrokerServiceUrl()).enableTransaction(true).build();
    }

    @AfterMethod(alwaysRun = true)
    public void closeClient() throws Exception {
        client.close();
    }

    @DataProvider
    public Object[][] booleans() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "booleans")
    public void testRefusedUntilTransactionEnds(boolean commit) throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        Transaction txn = newTransaction();
        try (Producer<String> producer = newProducer(topic)) {
            producer.newMessage(txn).value("first").send();

            assertRefused(() -> admin.topics().terminateTopic(topic), "1 open transactions");

            // The refusal has changed nothing
            producer.newMessage(txn).value("second").send();
            producer.send("plain");
            end(txn, commit);
        }
        MessageId last = admin.topics().terminateTopic(topic);
        assertThat(admin.topics().terminateTopic(topic)).isEqualTo(last);
    }

    @Test
    public void testRefusedAfterReload() throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        Transaction txn = newTransaction();
        try (Producer<String> producer = newProducer(topic)) {
            producer.newMessage(txn).value("open").send();
        }
        admin.topics().unload(topic);

        assertRefused(() -> admin.topics().terminateTopic(topic), "1 open transactions");

        end(txn, true);
        admin.topics().terminateTopic(topic);
    }

    @DataProvider
    public Object[][] partitionsWithTransaction() {
        return new Object[][] {{List.of(1)}, {List.of(0, 1, 2)}};
    }

    @Test(dataProvider = "partitionsWithTransaction")
    public void testRepeatForPartitionedTopic(List<Integer> partitions) throws Exception {
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, 3);
        Transaction txn = newTransaction();
        for (int partition : partitions) {
            try (Producer<String> producer = newProducer(TopicName.get(topic).getPartition(partition).toString())) {
                producer.newMessage(txn).value("open").send();
            }
        }

        assertRefused(() -> admin.topics().terminatePartitionedTopic(topic), "1 open transactions");
        end(txn, true);

        assertThat(admin.topics().terminatePartitionedTopic(topic)).hasSize(3);
    }

    /** The first message of a transaction on a topic is queued until the first snapshot is stored. */
    @Test
    public void testRefusedWhileMessageIsQueued() throws Exception {
        String topic = newTopicName();
        CompletableFuture<Void> firstSnapshot = new CompletableFuture<>();
        AbortedTxnProcessor processor = processor(firstSnapshot);
        TransactionBufferProvider original = getPulsar().getTransactionBufferProvider();
        getPulsar().setTransactionBufferProvider(origin -> origin.getName().equals(topic)
                ? new TopicTransactionBuffer((PersistentTopic) origin, processor,
                        AbortedTxnProcessor.SnapshotType.Single)
                : original.newTransactionBuffer(origin));
        try (Producer<String> producer = newProducer(topic)) {
            Transaction txn = newTransaction();
            CompletableFuture<MessageId> sent = producer.newMessage(txn).value("queued").sendAsync();
            verify(processor, timeout(10_000)).takeAbortedTxnsSnapshot(any());

            assertRefused(() -> admin.topics().terminateTopic(topic), "0 open transactions and 1 messages");

            firstSnapshot.complete(null);
            sent.get(10, TimeUnit.SECONDS);
            assertRefused(() -> admin.topics().terminateTopic(topic), "1 open transactions and 0 messages");
            end(txn, true);
            admin.topics().terminateTopic(topic);
        } finally {
            firstSnapshot.complete(null);
            getPulsar().setTransactionBufferProvider(original);
        }
    }

    @Test
    public void testMessageOnItsWayToTheLedger() throws Exception {
        CompletableFuture<Position> append = new CompletableFuture<>();
        TopicTransactionBuffer buffer = newBuffer(processor(CompletableFuture.completedFuture(null)), append);
        // As for the messages of a producer
        buffer.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);
        ByteBuf data = Unpooled.wrappedBuffer(new byte[] {1});
        CompletableFuture<Position> published = buffer.appendBufferToTxn(new TxnID(0, 1), 0, data);
        assertThat(published).isNotDone();

        assertThat(buffer.terminate(() -> CompletableFuture.completedFuture(PositionFactory.EARLIEST)))
                .failsWithin(10, TimeUnit.SECONDS).withThrowableThat().withCauseInstanceOf(NotAllowedException.class);

        // A failed message leaves no transaction behind
        append.completeExceptionally(new IllegalStateException("not written"));
        assertThat(published).failsWithin(10, TimeUnit.SECONDS).withThrowableThat()
                .withMessageContaining("not written");
        assertThat(buffer.terminate(() -> CompletableFuture.completedFuture(PositionFactory.EARLIEST)))
                .succeedsWithin(10, TimeUnit.SECONDS);
        buffer.closeAsync().get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testFirstSnapshotThrows() throws Exception {
        AbortedTxnProcessor processor = processor(CompletableFuture.completedFuture(null));
        when(processor.takeAbortedTxnsSnapshot(any())).thenThrow(new IllegalStateException("no snapshot"));
        TopicTransactionBuffer buffer = newBuffer(processor, CompletableFuture.completedFuture(null));
        buffer.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);
        assertThat(buffer.appendBufferToTxn(new TxnID(0, 1), 0, Unpooled.wrappedBuffer(new byte[] {1})))
                .failsWithin(10, TimeUnit.SECONDS).withThrowableThat().withMessageContaining("no snapshot");
        assertThat(buffer.terminate(() -> CompletableFuture.completedFuture(PositionFactory.EARLIEST)))
                .succeedsWithin(10, TimeUnit.SECONDS);
        buffer.closeAsync().get(10, TimeUnit.SECONDS);
    }

    private TopicTransactionBuffer newBuffer(AbortedTxnProcessor processor, CompletableFuture<Position> append)
            throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        return new TopicTransactionBuffer((PersistentTopic) getTopic(topic, false).get().orElseThrow(), processor,
                AbortedTxnProcessor.SnapshotType.Single) {
            @Override
            protected CompletableFuture<Position> internalAppendBufferToTxn(TxnID txnId, ByteBuf data, long seq) {
                return append;
            }
        };
    }

    /**
     * Each transaction has a message on the topic before the previous one ends, so that every termination has to be
     * refused. A transaction that starts right after the check could be missed, which isn't tested here.
     */
    @Test
    public void testTerminateDuringTransactions() throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        try (Producer<String> producer = newProducer(topic)) {
            Transaction first = newTransaction();
            producer.newMessage(first).value("message").send();
            AtomicBoolean stop = new AtomicBoolean();
            AtomicInteger ended = new AtomicInteger();
            CompletableFuture<Void> transactions = CompletableFuture.runAsync(() -> {
                Transaction open = first;
                try {
                    do {
                        Transaction next = newTransaction();
                        producer.newMessage(next).value("message").send();
                        producer.send("plain");
                        end(open, ended.get() % 2 == 0);
                        ended.incrementAndGet();
                        open = next;
                    } while (!stop.get());
                    end(open, true);
                } catch (Exception e) {
                    throw new IllegalStateException("After " + ended + " ended transactions", e);
                }
            });
            try {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                for (int i = 0; i < 50 || ended.get() == 0 && System.nanoTime() < deadline; i++) {
                    assertRefused(() -> admin.topics().terminateTopic(topic), "open transactions");
                }
                assertThat(ended.get()).as("transactions that ended meanwhile").isPositive();
            } finally {
                stop.set(true);
            }
            assertThat(transactions).succeedsWithin(60, TimeUnit.SECONDS);
        }
        admin.topics().terminateTopic(topic);
    }

    @DataProvider
    public Object[][] migrations() {
        return new Object[][] {{0, false}, {0, true}, {3, false}, {3, true}};
    }

    @Test(dataProvider = "migrations")
    public void testMigrationRefusedBeforeAnythingChanges(int partitions, boolean force) throws Exception {
        String topic = newTopicName();
        String withTransaction = topic;
        if (partitions == 0) {
            admin.topics().createNonPartitionedTopic(topic);
        } else {
            admin.topics().createPartitionedTopic(topic, partitions);
            withTransaction = TopicName.get(topic).getPartition(partitions - 1).toString();
        }
        String scalableTopic = topic.replace("persistent://", "topic://");
        Transaction txn = newTransaction();
        try (Producer<String> producer = newProducer(withTransaction)) {
            producer.newMessage(txn).value("open").send();
        }
        // The topic isn't loaded, and the migration has to find the transaction nevertheless
        admin.topics().unload(topic);

        assertRefused(() -> admin.scalableTopics().migrateToScalable(topic, force), "1 transaction(s) open");
        assertThatThrownBy(() -> admin.scalableTopics().getMetadata(scalableTopic))
                .isInstanceOf(PulsarAdminException.NotFoundException.class);

        end(txn, true);
        admin.scalableTopics().migrateToScalable(topic, force);
        assertThat(admin.scalableTopics().getMetadata(scalableTopic)).isNotNull();
    }

    /** The migration loads the topic, and has to wait until the transaction buffer has recovered. */
    @Test
    public void testMigrationWaitsForRecovery() throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        admin.topics().unload(topic);
        CompletableFuture<Position> recovery = new CompletableFuture<>();
        AbortedTxnProcessor processor = processor(CompletableFuture.completedFuture(null));
        when(processor.recoverFromSnapshot()).thenReturn(recovery);
        when(processor.generateSnapshotStats(false)).thenAnswer(invocation -> new TransactionBufferStats());
        AtomicInteger requests = new AtomicInteger();
        TransactionBufferProvider original = getPulsar().getTransactionBufferProvider();
        getPulsar().setTransactionBufferProvider(origin -> !origin.getName().equals(topic)
                ? original.newTransactionBuffer(origin)
                : new TopicTransactionBuffer((PersistentTopic) origin, processor,
                        AbortedTxnProcessor.SnapshotType.Single) {
                    @Override
                    public TransactionBufferStats getStats(boolean lowWaterMarks, boolean segmentStats) {
                        TransactionBufferStats stats = super.getStats(lowWaterMarks, segmentStats);
                        if (requests.incrementAndGet() == 2) {
                            recovery.complete(null);
                        }
                        return stats;
                    }
                });
        try {
            admin.scalableTopics().migrateToScalable(topic, false);
            assertThat(requests.get()).isGreaterThan(2);
        } finally {
            recovery.complete(null);
            getPulsar().setTransactionBufferProvider(original);
        }
    }

    @DataProvider
    public Object[][] unknownOpenTransactions() {
        return new Object[][] {
                {State.Initializing, 0}, {State.FirstSnapshotting, 0}, {State.Close, 0}, {State.ClosedAndCleared, 0},
                {State.Ready, 4}
        };
    }

    /** The limit is for the whole check, also for an answer that comes late. */
    @Test(dataProvider = "unknownOpenTransactions")
    public void testMigrationRefusedWithoutAnswerInTime(State state, int seconds) throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        admin.topics().unload(topic);
        AtomicInteger requests = new AtomicInteger();
        TransactionBufferProvider original = getPulsar().getTransactionBufferProvider();
        int originalTimeout = getPulsar().getConfiguration().getMetadataStoreOperationTimeoutSeconds();
        getPulsar().setTransactionBufferProvider(origin -> !origin.getName().equals(topic)
                ? original.newTransactionBuffer(origin)
                : new TopicTransactionBuffer((PersistentTopic) origin) {
                    @Override
                    public TransactionBufferStats getStats(boolean lowWaterMarks, boolean segmentStats) {
                        requests.incrementAndGet();
                        Uninterruptibles.sleepUninterruptibly(seconds, TimeUnit.SECONDS);
                        TransactionBufferStats stats = super.getStats(lowWaterMarks, segmentStats);
                        stats.state = state.name();
                        return stats;
                    }
                });
        try {
            // Load the topic before, so that the time is spent on the statistics of the transaction buffer
            ((PersistentTopic) getTopic(topic, true).get().orElseThrow()).getTransactionBuffer()
                    .checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);
            getPulsar().getConfiguration().setMetadataStoreOperationTimeoutSeconds(2);
            assertThatThrownBy(() -> admin.scalableTopics().migrateToScalable(topic, true))
                    .isInstanceOfSatisfying(PulsarAdminException.class,
                            e -> assertThat(e.getStatusCode()).isEqualTo(503))
                    .hasMessageContaining("aren't known yet");
            assertThat(requests.get()).isPositive();
        } finally {
            getPulsar().getConfiguration().setMetadataStoreOperationTimeoutSeconds(originalTimeout);
            getPulsar().setTransactionBufferProvider(original);
        }
        assertThatThrownBy(() -> admin.scalableTopics().getMetadata(topic.replace("persistent://", "topic://")))
                .isInstanceOf(PulsarAdminException.NotFoundException.class);
    }

    @Test
    public void testRefusedIfRecoveryFailed() throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        AbortedTxnProcessor processor = processor(CompletableFuture.completedFuture(null));
        when(processor.recoverFromSnapshot())
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("injected")));
        TopicTransactionBuffer buffer = new TopicTransactionBuffer(
                (PersistentTopic) getTopic(topic, false).get().orElseThrow(), processor,
                AbortedTxnProcessor.SnapshotType.Single);

        assertThat(buffer.terminate(() -> CompletableFuture.completedFuture(PositionFactory.EARLIEST)))
                .failsWithin(10, TimeUnit.SECONDS).withThrowableThat()
                .withCauseInstanceOf(ServiceUnitNotReadyException.class)
                .withMessageContaining("its transaction buffer failed to recover").withMessageContaining("injected");
    }

    /** The migration has found no transaction, but one opens before it terminates the old topic. */
    @Test
    public void testTransactionOpenedDuringMigration() throws Exception {
        String topic = newTopicName();
        AtomicReference<Callable<?>> afterCheck = new AtomicReference<>();
        TransactionBufferProvider original = getPulsar().getTransactionBufferProvider();
        getPulsar().setTransactionBufferProvider(origin -> !origin.getName().equals(topic)
                ? original.newTransactionBuffer(origin)
                : new TopicTransactionBuffer((PersistentTopic) origin) {
                    @Override
                    @SneakyThrows
                    public TransactionBufferStats getStats(boolean lowWaterMarks, boolean segmentStats) {
                        TransactionBufferStats stats = super.getStats(lowWaterMarks, segmentStats);
                        Callable<?> action = afterCheck.getAndSet(null);
                        if (action != null) {
                            action.call();
                        }
                        return stats;
                    }
                });
        try (Producer<String> producer = newProducer(topic)) {
            Transaction txn = newTransaction();
            // Otherwise the first answer isn't the one that lets the migration go on
            ((PersistentTopic) getTopic(topic, false).get().orElseThrow()).getTransactionBuffer()
                    .checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);
            afterCheck.set(() -> producer.newMessage(txn).value("late").send());

            assertRefused(() -> admin.scalableTopics().migrateToScalable(topic, true),
                    "The topic has been migrated, but its old topic isn't terminated yet");
            assertThat(afterCheck.get()).isNull();
            assertThat(admin.scalableTopics().getMetadata(topic.replace("persistent://", "topic://"))).isNotNull();
            PersistentTopic oldTopic = (PersistentTopic) getTopic(topic, false).get().orElseThrow();
            assertThat(oldTopic.getManagedLedger().isTerminated()).isFalse();

            // The transaction can still end, and the controller then terminates the old topic
            end(txn, true);
            Awaitility.await().atMost(90, TimeUnit.SECONDS)
                    .until(() -> oldTopic.getManagedLedger().isTerminated());
        } finally {
            getPulsar().setTransactionBufferProvider(original);
        }
    }

    private interface AdminCall {
        void run() throws Exception;
    }

    private static void assertRefused(AdminCall call, String message) {
        assertThatThrownBy(call::run).isInstanceOf(PulsarAdminException.ConflictException.class)
                .hasMessageContaining(message);
    }

    private static AbortedTxnProcessor processor(CompletableFuture<Void> firstSnapshot) {
        AbortedTxnProcessor processor = mock(AbortedTxnProcessor.class);
        when(processor.recoverFromSnapshot()).thenReturn(CompletableFuture.completedFuture(null));
        when(processor.takeAbortedTxnsSnapshot(any())).thenReturn(firstSnapshot);
        when(processor.clearAbortedTxnSnapshot()).thenReturn(CompletableFuture.completedFuture(null));
        when(processor.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        return processor;
    }

    private Producer<String> newProducer(String topic) throws Exception {
        return client.newProducer(Schema.STRING).topic(topic).enableBatching(false).create();
    }

    private Transaction newTransaction() throws Exception {
        return client.newTransaction().withTransactionTimeout(5, TimeUnit.MINUTES).build().get(30, TimeUnit.SECONDS);
    }

    private static void end(Transaction txn, boolean commit) throws Exception {
        (commit ? txn.commit() : txn.abort()).get(15, TimeUnit.SECONDS);
    }
}
