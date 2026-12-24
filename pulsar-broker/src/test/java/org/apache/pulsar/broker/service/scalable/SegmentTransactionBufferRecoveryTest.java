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
package org.apache.pulsar.broker.service.scalable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.atMost;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.buffer.TransactionBufferProvider;
import org.apache.pulsar.broker.transaction.buffer.impl.MetadataTransactionBuffer;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnPaths;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A segment that is loaded again while a transaction is open on it: whatever its transaction buffer has read so far,
 * and however its recovery ends, no consumer gets the messages of the open or of an aborted transaction.
 */
@Test(groups = "broker")
public class SegmentTransactionBufferRecoveryTest extends V5ClientBaseTest {

    /** The reads of the recovery, in their order. */
    private enum Stage { WATERMARK, ABORTED_TXNS, OPERATIONS }

    private final List<String> received = new CopyOnWriteArrayList<>();
    private final AtomicBoolean stopped = new AtomicBoolean();
    /** Completed when a recovery controlled by {@link #recoverWith} gets to the stage's read. */
    private CompletableFuture<Void> reached;
    private TransactionBufferProvider originalProvider;
    private PulsarClient client;
    private String topic;
    private String segment;

    @DataProvider
    public Object[][] stages() {
        return new Object[][] {{Stage.WATERMARK}, {Stage.ABORTED_TXNS}, {Stage.OPERATIONS}};
    }

    @BeforeMethod(alwaysRun = true)
    public void createSegment() throws Exception {
        received.clear();
        stopped.set(false);
        reached = new CompletableFuture<>();
        originalProvider = getPulsar().getTransactionBufferProvider();
        client = track(PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(2)).build())
                .build());
        topic = newScalableTopic(1);
        var info = admin.scalableTopics().getMetadata(topic).getSegments().values().iterator().next();
        var range = info.getHashRange();
        segment = SegmentTopicName.fromParent(TopicName.get(topic), HashRange.of(range.getStart(), range.getEnd()),
                info.getSegmentId()).toString();
    }

    @AfterMethod(alwaysRun = true)
    public void restoreProvider() {
        stopped.set(true);
        if (originalProvider != null) {
            getPulsar().setTransactionBufferProvider(originalProvider);
        }
    }

    @Test(dataProvider = "stages", timeOut = 90_000)
    public void nothingIsReadOrPublishedBeforeTheRecoveryEnds(Stage held) throws Exception {
        Transaction open = publishPlainAbortedAndOpen();
        CompletableFuture<Void> release = new CompletableFuture<>();
        recoverWith(held, generation -> release);
        try {
            admin.namespaces().unload(getNamespace());

            CompletableFuture<Void> consuming = consume();
            assertThat(reached).as("the recovery's read of %s", held).succeedsWithin(Duration.ofSeconds(30));
            CompletableFuture<Void> published = CompletableFuture.runAsync(() -> publish("during", null));
            Awaitility.await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(received).as("received while the recovery waits for %s", held).isEmpty();
                assertThat(published).as("a publish while the recovery waits for %s", held).isNotDone();
            });
            release.complete(null);

            published.get(30, TimeUnit.SECONDS);
            assertOnlyThePlainMessageUntilTheCommit(open, "plain", "open", "during");
            assertThat(consuming).isNotCompletedExceptionally();
        } finally {
            release.complete(null);
        }
    }

    @Test(dataProvider = "stages", timeOut = 90_000)
    public void theSegmentIsLoadedAgainAfterAFailedRecovery(Stage failing) throws Exception {
        Transaction open = publishPlainAbortedAndOpen();
        AtomicInteger generations = recoverWith(failing, generation -> generation == 1
                ? CompletableFuture.failedFuture(new MetadataStoreException("injected")) : done());
        admin.namespaces().unload(getNamespace());

        consume();

        assertOnlyThePlainMessageUntilTheCommit(open, "plain", "open");
        assertThat(generations).as("loads of the segment").hasValueGreaterThan(1);
    }

    @Test(timeOut = 90_000)
    public void theSegmentIsLoadedAgainAfterARecoveryLongerThanTheLoadTimeout() throws Exception {
        Transaction open = publishPlainAbortedAndOpen();
        CompletableFuture<Void> release = new CompletableFuture<>();
        recoverWith(Stage.OPERATIONS, generation -> generation == 1 ? release : done());
        long timeoutSeconds = getPulsar().getConfiguration().getTopicLoadTimeoutSeconds();
        getPulsar().getConfiguration().setTopicLoadTimeoutSeconds(2);
        try {
            admin.namespaces().unload(getNamespace());

            assertThat(getTopicIfExists(segment)).failsWithin(Duration.ofSeconds(20))
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(TimeoutException.class);
        } finally {
            getPulsar().getConfiguration().setTopicLoadTimeoutSeconds(timeoutSeconds);
            release.complete(null);
        }

        // The failed load can still be there at first
        Awaitility.await().untilAsserted(() -> assertThat(getTopicIfExists(segment)).as("the segment loaded again")
                .succeedsWithin(Duration.ofSeconds(10)).satisfies(loaded -> assertThat(loaded).isPresent()));
        consume();
        assertOnlyThePlainMessageUntilTheCommit(open, "plain", "open");
    }

    @Test(timeOut = 90_000)
    public void withoutAWatermarkNothingIsReadableUntilTheOpenTransactionEnds() throws Exception {
        Transaction open = client.newTransaction();
        publish("open", open);
        assertThat(txnStore().getSegmentWatermark(segment).get()).as("watermark of a segment with one open"
                + " transaction").isEmpty();
        admin.namespaces().unload(getNamespace());

        PersistentTopic loaded = (PersistentTopic) getTopicIfExists(segment).get(30, TimeUnit.SECONDS).orElseThrow();
        assertThat(loaded.getMaxReadPosition()).isEqualTo(PositionFactory.EARLIEST);
        assertThat(loaded.getLastDispatchablePosition().get().getEntryId()).isEqualTo(-1);
        consume();
        assertOnlyUntilTheCommit(open, List.of(), "open");

        // No message was published since: what was cached while the transaction was open doesn't stay
        assertThat(loaded.getLastDispatchablePosition().get()).as("last position after the commit")
                .isEqualTo(loaded.getManagedLedger().getLastConfirmedEntry());
        publish("after", null);
        assertThat(loaded.getLastDispatchablePosition().get()).as("last position after a publish")
                .isEqualTo(loaded.getManagedLedger().getLastConfirmedEntry());
    }

    @Test(timeOut = 90_000)
    public void theTransactionsOutcomeIsAppliedWhileTheTopicsMonitorIsHeld() throws Exception {
        // As by a search for the last position that ends meanwhile, and reads the buffer's max read position
        Transaction open = client.newTransaction();
        publish("open", open);
        admin.namespaces().unload(getNamespace());
        PersistentTopic loaded = (PersistentTopic) getTopicIfExists(segment).get(30, TimeUnit.SECONDS).orElseThrow();
        assertThat(loaded.getMaxReadPosition()).isEqualTo(PositionFactory.EARLIEST);

        synchronized (loaded) {
            open.commit();
            Awaitility.await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                    assertThat(CompletableFuture.supplyAsync(loaded::getMaxReadPosition))
                            .as("max read position, from another thread").succeedsWithin(Duration.ofSeconds(5))
                            .isEqualTo(loaded.getManagedLedger().getLastConfirmedEntry()));
        }
        consume();
        Awaitility.await().untilAsserted(() -> assertThat(received).containsExactly("open"));
    }

    @Test(timeOut = 90_000)
    public void plainMessagesBeforeAnOpenTransactionStayReadableAfterALoad() throws Exception {
        int messages = 200;
        String[] all = new String[messages + 1];
        TxnMetadataStore counted = spy(txnStore());
        getPulsar().setTransactionBufferProvider(origin -> origin.getName().equals(segment)
                ? new MetadataTransactionBuffer((PersistentTopic) origin, counted)
                : originalProvider.newTransactionBuffer(origin));
        // The segment is loaded already, with the original provider
        admin.namespaces().unload(getNamespace());
        long started = System.nanoTime();
        try (Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create()) {
            for (int i = 0; i < messages; i++) {
                all[i] = "plain-" + i;
                producer.newMessage().key("k").value(all[i]).send();
            }
        }
        PersistentTopic loaded = (PersistentTopic) getTopicIfExists(segment).get().orElseThrow();
        var last = loaded.getManagedLedger().getLastConfirmedEntry();
        // Without another publish
        Awaitility.await().untilAsserted(() -> assertThat(txnStore().getSegmentWatermark(segment).get())
                .hasValueSatisfying(stored -> assertThat(PositionFactory.create(stored.value().ledgerId(),
                        stored.value().entryId())).isEqualTo(last)));
        long seconds = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started);
        verify(counted, atLeastOnce()).casSegmentWatermark(any(), any(), any());
        verify(counted, atMost((int) seconds + 2)).casSegmentWatermark(any(), any(), any());

        Transaction open = client.newTransaction();
        all[messages] = "open";
        publish("open", open);
        admin.namespaces().unload(getNamespace());

        consume();
        assertOnlyUntilTheCommit(open, List.of(all).subList(0, messages), all);
    }

    @DataProvider
    public Object[][] outcomes() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "outcomes", timeOut = 90_000)
    public void aMessageAboveTheStoredWatermarkIsReadableOnceTheOpenTransactionEnds(boolean commit) throws Exception {
        publishTwoAndStoreTheWatermarkOfTheFirst();
        Transaction open = client.newTransaction();
        publish("open", open);
        admin.namespaces().unload(getNamespace());

        consume();
        assertReceived("while the transaction is open", "stored");
        if (commit) {
            open.commit();
            assertReceived("after the commit", "stored", "above", "open");
        } else {
            open.abort();
            assertReceived("after the abort", "stored", "above");
        }
    }

    @Test(timeOut = 90_000)
    public void aLoadStoresTheWatermarkForALaterOpenTransaction() throws Exception {
        publishTwoAndStoreTheWatermarkOfTheFirst();
        admin.namespaces().unload(getNamespace());
        PersistentTopic loaded = (PersistentTopic) getTopicIfExists(segment).get(30, TimeUnit.SECONDS).orElseThrow();
        // Without another publish
        awaitWatermark(loaded.getManagedLedger().getLastConfirmedEntry());

        Transaction open = client.newTransaction();
        publish("open", open);
        admin.namespaces().unload(getNamespace());
        consume();
        assertReceived("while the transaction is open", "stored", "above");
        open.commit();
        assertReceived("after the commit", "stored", "above", "open");
    }

    /** The segment's next transaction buffer stores one watermark only: its later writes don't get to the store. */
    private void publishTwoAndStoreTheWatermarkOfTheFirst() throws Exception {
        AtomicInteger generations = new AtomicInteger();
        getPulsar().setTransactionBufferProvider(origin -> {
            if (!origin.getName().equals(segment) || generations.incrementAndGet() > 1) {
                return originalProvider.newTransactionBuffer(origin);
            }
            TxnMetadataStore store = spy(txnStore());
            AtomicInteger writes = new AtomicInteger();
            doAnswer(call -> writes.incrementAndGet() == 1 ? call.callRealMethod() : new CompletableFuture<>())
                    .when(store).casSegmentWatermark(any(), any(), any());
            return new MetadataTransactionBuffer((PersistentTopic) origin, store);
        });
        // The segment is loaded already, with the original provider
        admin.namespaces().unload(getNamespace());
        publish("stored", null);
        PersistentTopic loaded = (PersistentTopic) getTopicIfExists(segment).get().orElseThrow();
        awaitWatermark(loaded.getManagedLedger().getLastConfirmedEntry());
        publish("above", null);
    }

    private void awaitWatermark(Position expected) {
        Awaitility.await().untilAsserted(() -> assertThat(txnStore().getSegmentWatermark(segment).get())
                .hasValueSatisfying(stored -> assertThat(PositionFactory.create(stored.value().ledgerId(),
                        stored.value().entryId())).isEqualTo(expected)));
    }

    private void assertReceived(String when, String... expected) {
        Awaitility.await().atMost(Duration.ofSeconds(30)).during(Duration.ofSeconds(2)).untilAsserted(() ->
                assertThat(received).as("received %s", when).containsExactly(expected));
    }

    private static CompletableFuture<Void> done() {
        return CompletableFuture.completedFuture(null);
    }

    private TxnMetadataStore txnStore() {
        return new TxnMetadataStore(getPulsar().getLocalMetadataStore());
    }

    private void publish(String value, Transaction txn) {
        try (Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create()) {
            var message = producer.newMessage().key("k").value(value);
            if (txn != null) {
                message.transaction(txn);
            }
            message.send();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to publish " + value, e);
        }
    }

    /** Publishes one message of each kind, and returns the open transaction. */
    private Transaction publishPlainAbortedAndOpen() throws Exception {
        publish("plain", null);
        Transaction aborted = client.newTransaction();
        publish("aborted", aborted);
        aborted.abort();
        Awaitility.await().untilAsserted(() -> assertThat(abortedRecords()).hasValue(1));
        Transaction open = client.newTransaction();
        publish("open", open);
        return open;
    }

    private AtomicInteger abortedRecords() throws Exception {
        AtomicInteger records = new AtomicInteger();
        txnStore().scanAbortedTxns(segment, TxnPaths.abortedByPositionSegmentLowerBound(segment),
                TxnPaths.abortedByPositionSegmentUpperBound(segment), new ScanConsumer() {
                    @Override
                    public void onNext(GetResult result) {
                        records.incrementAndGet();
                    }

                    @Override
                    public void onError(Throwable throwable) {
                    }

                    @Override
                    public void onCompleted() {
                    }
                }).get();
        return records;
    }

    /**
     * The segment's next transaction buffers do the stage's read only once {@code before} completes, which gets the
     * number of the buffer, from 1. Returns how many buffers were created.
     */
    private AtomicInteger recoverWith(Stage stage, Function<Integer, CompletableFuture<Void>> before) {
        AtomicInteger generations = new AtomicInteger();
        getPulsar().setTransactionBufferProvider(origin -> {
            if (!origin.getName().equals(segment)) {
                return originalProvider.newTransactionBuffer(origin);
            }
            CompletableFuture<Void> gate = before.apply(generations.incrementAndGet());
            TxnMetadataStore store = txnStore();
            TxnMetadataStore controlled = spy(store);
            Supplier<CompletableFuture<Void>> atGate = () -> {
                reached.complete(null);
                return gate;
            };
            switch (stage) {
                case WATERMARK -> doAnswer(call -> atGate.get().thenCompose(__ ->
                        store.getSegmentWatermark(call.getArgument(0)))).when(controlled).getSegmentWatermark(any());
                case ABORTED_TXNS -> doAnswer(call -> atGate.get().thenCompose(__ -> store.scanAbortedTxns(
                        call.getArgument(0), call.getArgument(1), call.getArgument(2), call.getArgument(3))))
                        .when(controlled).scanAbortedTxns(any(), any(), any(), any());
                case OPERATIONS -> doAnswer(call -> atGate.get().thenCompose(__ -> store.listWritesBySegment(
                        call.getArgument(0), call.getArgument(1)))).when(controlled).listWritesBySegment(any(), any());
                default -> throw new IllegalArgumentException(stage.toString());
            }
            return new MetadataTransactionBuffer((PersistentTopic) origin, controlled);
        });
        return generations;
    }

    /** Receives into {@link #received} on a thread of its own, from the segment's first message. */
    private CompletableFuture<Void> consume() {
        CompletableFuture<Void> ended = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try (QueueConsumer<String> consumer = client.newQueueConsumer(Schema.string())
                    .topic(topic)
                    .subscriptionName("sub")
                    .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                    .subscribe()) {
                while (!stopped.get()) {
                    Message<String> message = consumer.receive(Duration.ofMillis(200));
                    if (message != null) {
                        received.add(message.value());
                        consumer.acknowledge(message.id());
                    }
                }
                ended.complete(null);
            } catch (Throwable e) {
                ended.completeExceptionally(e);
            }
        }, "segment-recovery-consumer");
        thread.setDaemon(true);
        thread.start();
        return ended;
    }

    private void assertOnlyThePlainMessageUntilTheCommit(Transaction open, String... all) throws Exception {
        assertOnlyUntilTheCommit(open, List.of("plain"), all);
    }

    private void assertOnlyUntilTheCommit(Transaction open, List<String> before, String... all) throws Exception {
        Awaitility.await().atMost(Duration.ofSeconds(30)).during(Duration.ofSeconds(2)).untilAsserted(() ->
                assertThat(received).as("received while the transaction is open").containsExactlyElementsOf(before));
        open.commit();
        Awaitility.await().atMost(Duration.ofSeconds(30)).during(Duration.ofSeconds(1)).untilAsserted(() ->
                assertThat(received).as("received after the commit").containsExactlyInAnyOrder(all));
    }
}
