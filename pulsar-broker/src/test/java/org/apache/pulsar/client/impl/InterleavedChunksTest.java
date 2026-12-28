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
package org.apache.pulsar.client.impl;

import static org.assertj.core.api.Assertions.assertThat;
import io.netty.channel.Channel;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.InjectedClientCnxClientBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.policies.data.DelayedDeliveryPolicies;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.netty.ChannelFutures;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Threads that share a producer must not get a message between the chunks of another one: with deduplication, the
 * broker would drop the last chunk as a duplicate, since a message with a higher sequence ID was stored before it.
 */
@CustomLog
@Test(groups = "broker-impl")
public class InterleavedChunksTest extends ProducerConsumerBase {

    private static final int MAX_PENDING_MESSAGES = 3;
    private static final int CHUNK_MAX_MESSAGE_SIZE = 1000;
    private static final int PAYLOAD_PER_CHUNK = 750;

    private String topic;

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        conf.setBrokerDeduplicationEnabled(true);
        super.internalSetup();
        super.producerBaseSetup();
        topic = newTopicName();
    }

    // With a deadlock in the producer, the close would never end
    @AfterMethod(alwaysRun = true, timeOut = 120_000)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @DataProvider
    public Object[][] interleavings() {
        // deduplication, chunks of the first message, chunks of the second one, delayed write of the second one,
        // second one in a batch
        return new Object[][] {
                {true, 2, 1, false, false},
                {true, 3, 2, false, false},
                {true, 2, 1, true, false},
                {true, 2, 1, false, true},
                {false, 2, 1, false, false},
                {false, 3, 2, false, false},
        };
    }

    /**
     * Uses the order in which the fair semaphore gives out the permits: if the first message's thread waited for a
     * permit between its chunks, the second message's thread would go on before it.
     */
    @Test(dataProvider = "interleavings", timeOut = 60_000)
    public void testMessageOfAnotherThreadWhileWaitingForPermit(boolean deduplication, int firstChunks,
                                                                int secondChunks, boolean delaySecondWrite,
                                                                boolean batching) throws Exception {
        admin.namespaces().setDeduplicationStatus("my-property/my-ns", deduplication);
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscribe();
        @Cleanup
        ProducerImpl<String> producer = batching ? createBatchingAndChunkingProducer()
                : createBlockingProducer(MAX_PENDING_MESSAGES, CompressionType.NONE);
        String first = "a".repeat(firstChunks * PAYLOAD_PER_CHUNK);
        String second = "b".repeat(secondChunks * PAYLOAD_PER_CHUNK);

        @Cleanup("shutdownNow")
        ExecutorService threads = Executors.newCachedThreadPool();
        Semaphore permits = producer.getSemaphore().orElseThrow();
        permits.acquire(MAX_PENDING_MESSAGES);
        // Wait for the permits in this order: the first message, this test, the second message
        // A message with a delivery time doesn't go into a batch, so it is sent in chunks also with batching
        CompletableFuture<MessageId> firstSend = CompletableFuture.supplyAsync(() -> batching
                ? producer.newMessage().value(first).deliverAt(1).sendAsync() : producer.sendAsync(first), threads)
                .thenCompose(send -> send);
        awaitWaiting(permits, 1);
        Future<?> testPermit = threads.submit(() -> {
            permits.acquire();
            return null;
        });
        awaitWaiting(permits, 2);
        CompletableFuture<MessageId> secondSend = sendInThread(threads, producer, second);
        awaitWaiting(permits, 3);

        permits.release();
        testPermit.get(10, TimeUnit.SECONDS);
        // If the first message needs another permit, its thread waits again now, behind the second message's
        Awaitility.await().until(() -> firstSend.isDone() || permits.getQueueLength() == 2);
        if (delaySecondWrite) {
            pulsarTestContext.getMockBookKeeper().addEntryDelay(2, TimeUnit.SECONDS);
        }
        permits.release();
        if (delaySecondWrite) {
            Awaitility.await().until(() -> producer.getPendingQueueSize() > 0);
        } else {
            // Until the second message is sent, or both messages wait for more permits
            Awaitility.await().during(300, TimeUnit.MILLISECONDS)
                    .until(() -> secondSend.isDone() || permits.getQueueLength() == 2);
        }
        permits.release(MAX_PENDING_MESSAGES - 1);

        firstSend.get(20, TimeUnit.SECONDS);
        secondSend.get(20, TimeUnit.SECONDS);
        assertThat(receive(consumer, 2).stream().map(InterleavedChunksTest::describe).toList())
                .as("messages received after both sends succeeded")
                .containsExactlyInAnyOrder(describe(first), describe(second));
        Awaitility.await().untilAsserted(() ->
                assertThat(permits.availablePermits()).isEqualTo(MAX_PENDING_MESSAGES));
    }

    /** Without a limit of the pending messages, the threads only compete for the producer's lock. */
    @Test(timeOut = 120_000)
    public void testManyThreadsWithoutPermits() throws Exception {
        final int numThreads = 4;
        final int messagesPerThread = 200;
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .maxPendingChunkedMessage(numThreads * messagesPerThread).subscribe();
        @Cleanup
        ProducerImpl<String> producer = (ProducerImpl<String>) pulsarClient.newProducer(Schema.STRING).topic(topic)
                .enableBatching(false).enableChunking(true).chunkMaxMessageSize(CHUNK_MAX_MESSAGE_SIZE).create();
        assertThat(producer.getSemaphore()).isEmpty();

        @Cleanup("shutdownNow")
        ExecutorService threads = Executors.newFixedThreadPool(numThreads);
        List<Future<List<CompletableFuture<MessageId>>>> senders = new ArrayList<>();
        List<String> expected = new ArrayList<>();
        for (int t = 0; t < numThreads; t++) {
            List<String> payloads = new ArrayList<>();
            for (int i = 0; i < messagesPerThread; i++) {
                payloads.add(t + "-" + i + "-" + "x".repeat((1 + i % 3) * PAYLOAD_PER_CHUNK - 10));
            }
            expected.addAll(payloads);
            senders.add(threads.submit(() -> payloads.stream().map(producer::sendAsync).toList()));
        }
        // The sends end by the default send timeout at the latest
        List<String> succeeded = new ArrayList<>();
        Map<String, Integer> failures = new TreeMap<>();
        for (int t = 0; t < numThreads; t++) {
            List<CompletableFuture<MessageId>> sends = senders.get(t).get(60, TimeUnit.SECONDS);
            for (int i = 0; i < messagesPerThread; i++) {
                try {
                    sends.get(i).get(60, TimeUnit.SECONDS);
                    succeeded.add(name(expected.get(t * messagesPerThread + i)));
                } catch (ExecutionException e) {
                    failures.merge(e.getCause().getClass().getSimpleName(), 1, Integer::sum);
                }
            }
        }
        List<String> received = receive(consumer, expected.size()).stream().map(InterleavedChunksTest::name).toList();
        Set<String> lost = new TreeSet<>(succeeded);
        lost.removeAll(received);
        log.info().attr("sent", expected.size()).attr("succeeded", succeeded.size()).attr("failures", failures)
                .attr("received", received.size()).attr("lost", lost.size()).log("Result of the threads");
        assertThat(lost).as("messages that were sent successfully but not received").isEmpty();
        assertThat(failures).as("failed sends").isEmpty();
        assertThat(received).doesNotHaveDuplicates().hasSize(expected.size());
    }

    /**
     * The first chunk times out while the producer has no connection. The other chunks must not be sent then: the
     * send would succeed for a message that can't be received. This doesn't depend on the deduplication.
     */
    @Test(timeOut = 60_000)
    public void testFirstChunkTimesOutWhileDisconnected() throws Exception {
        admin.namespaces().setDeduplicationStatus("my-property/my-ns", false);
        final int sendTimeoutSeconds = 3;
        AtomicReference<CompletableFuture<Void>> connecting =
                new AtomicReference<>(CompletableFuture.completedFuture(null));
        @Cleanup
        PulsarClient client = InjectedClientCnxClientBuilder.builder()
                .clientBuilder(PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()))
                .connectToAddressFutureCustomizer((channel, address) -> connecting.get().thenCompose(
                        __ -> ChannelFutures.toCompletableFuture(channel.connect(address))))
                .build();
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscribe();
        @Cleanup
        ProducerImpl<String> producer = (ProducerImpl<String>) client.newProducer(Schema.STRING).topic(topic)
                .enableBatching(false).enableChunking(true).chunkMaxMessageSize(CHUNK_MAX_MESSAGE_SIZE)
                .maxPendingMessages(1).blockIfQueueFull(true).sendTimeout(sendTimeoutSeconds, TimeUnit.SECONDS)
                .create();
        Semaphore permits = producer.getSemaphore().orElseThrow();

        connecting.set(new CompletableFuture<>());
        producer.getClientCnx().channel().close();
        Awaitility.await().until(() -> !producer.isConnected());
        @Cleanup("shutdownNow")
        ExecutorService threads = Executors.newCachedThreadPool();
        CompletableFuture<MessageId> send = sendInThread(threads, producer, "a".repeat(2 * PAYLOAD_PER_CHUNK));
        // Until the send has failed, or the second chunk is alone in the queue, with the permit of the first one
        Awaitility.await().atMost(20, TimeUnit.SECONDS).pollDelay(sendTimeoutSeconds, TimeUnit.SECONDS)
                .until(() -> send.isDone() || producer.getPendingQueueSize() == 1 && permits.getQueueLength() == 0);
        connecting.get().complete(null);

        // Not an assertion on the future: the ID of the incomplete message can't be printed
        Throwable failure = send.handle((__, ex) -> ex).get(20, TimeUnit.SECONDS);
        assertThat(FutureUtil.unwrapCompletionException(failure))
                .as("failure of the send of a message whose first chunk timed out")
                .isInstanceOf(PulsarClientException.TimeoutException.class);
        assertThat(consumer.receive(1, TimeUnit.SECONDS)).isNull();
        Awaitility.await().untilAsserted(() -> assertThat(permits.availablePermits()).isEqualTo(1));
    }

    /** One permit is enough for a large message, so it doesn't keep a callback from sending. */
    @Test(timeOut = 60_000)
    public void testCallbackSendsWhileLargeMessageWaits() throws Exception {
        @Cleanup
        ProducerImpl<String> producer = createBlockingProducer(3, CompressionType.NONE);
        holdReceipts(producer);
        producer.sendAsync("x");
        CompletableFuture<MessageId> sendFromCallback =
                producer.sendAsync("y").thenCompose(__ -> producer.sendAsync("from callback"));
        producer.sendAsync("z");
        @Cleanup("shutdownNow")
        ExecutorService threads = Executors.newCachedThreadPool();
        CompletableFuture<MessageId> large = sendInThread(threads, producer, "a".repeat(3 * PAYLOAD_PER_CHUNK));
        awaitWaiting(producer.getSemaphore().orElseThrow(), 1);

        producer.getClientCnx().channel().config().setAutoRead(true);

        sendFromCallback.get(20, TimeUnit.SECONDS);
        large.get(20, TimeUnit.SECONDS);
        awaitNothingHeld(producer, 3);
    }

    /** The callback runs on the thread that handles the receipts, so it can't wait for more than its own permit. */
    @Test(timeOut = 60_000)
    public void testCallbackSendsLargeMessageThatCompressesWell() throws Exception {
        @Cleanup
        ProducerImpl<String> producer = createBlockingProducer(3, CompressionType.LZ4);
        holdReceipts(producer);
        CompletableFuture<MessageId> sendFromCallback = producer.sendAsync("x")
                .thenCompose(__ -> producer.sendAsync("a".repeat(10 * CHUNK_MAX_MESSAGE_SIZE)));
        producer.sendAsync("y");
        producer.sendAsync("z");

        producer.getClientCnx().channel().config().setAutoRead(true);

        assertThat(sendFromCallback.get(20, TimeUnit.SECONDS)).isNotInstanceOf(ChunkMessageIdImpl.class);
        awaitNothingHeld(producer, 3);
    }

    /** Also covers messages with more chunks than there are permits. */
    @Test(timeOut = 60_000)
    public void testOrderOfOneThread() throws Exception {
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscribe();
        @Cleanup
        ProducerImpl<String> producer = createBlockingProducer(2, CompressionType.LZ4);
        Random random = new Random(1);
        List<String> payloads = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            payloads.add(i + "-" + switch (i % 3) {
                case 0 -> "small";
                case 1 -> "compresses well ".repeat(500);
                default -> random.ints(4 * PAYLOAD_PER_CHUNK, '0', 'z').mapToObj(Character::toString)
                        .collect(Collectors.joining());
            });
        }

        List<CompletableFuture<MessageId>> sends = payloads.stream().map(producer::sendAsync).toList();

        for (CompletableFuture<MessageId> send : sends) {
            send.get(20, TimeUnit.SECONDS);
        }
        assertThat(sends.get(2).join()).isInstanceOf(ChunkMessageIdImpl.class);
        assertThat(receive(consumer, payloads.size())).isEqualTo(payloads);
        awaitNothingHeld(producer, 2);
    }

    @Test(timeOut = 60_000)
    public void testCloseWhileLargeMessageWaits() throws Exception {
        ProducerImpl<String> producer = createBlockingProducer(1, CompressionType.NONE);
        ClientCnx cnx = producer.getClientCnx();
        holdReceipts(producer);
        CompletableFuture<MessageId> pending = producer.sendAsync("x");
        @Cleanup("shutdownNow")
        ExecutorService threads = Executors.newCachedThreadPool();
        CompletableFuture<MessageId> large = sendInThread(threads, producer, "a".repeat(3 * PAYLOAD_PER_CHUNK));
        awaitWaiting(producer.getSemaphore().orElseThrow(), 1);

        CompletableFuture<Void> close = producer.closeAsync();
        cnx.channel().config().setAutoRead(true);

        close.get(20, TimeUnit.SECONDS);
        // Whether they succeed depends on when the close overtakes them
        assertThat(pending.handle((__, ex) -> true).get(20, TimeUnit.SECONDS)).isTrue();
        assertThat(large.handle((__, ex) -> true).get(20, TimeUnit.SECONDS)).isTrue();
        awaitNothingHeld(producer, 1);
    }

    /** The broker refuses every chunk, and the callback of the first refusal needs the permit of the last chunk. */
    @Test(timeOut = 60_000)
    public void testCallbackSendsAfterRefusedDeliveryDelay() throws Exception {
        @Cleanup
        ConsumerImpl<String> consumer = (ConsumerImpl<String>) pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName("sub").subscribe();
        @Cleanup
        ProducerImpl<String> producer = createBlockingProducer(1, CompressionType.NONE);
        admin.topicPolicies().setDelayedDeliveryPolicy(topic, DelayedDeliveryPolicies.builder().active(true)
                .tickTime(100L).maxDeliveryDelayInMillis(5000L).build());
        Awaitility.await().untilAsserted(() ->
                assertThat(persistentTopic().getDelayedDeliveryMaxDelayInMillis()).isEqualTo(5000L));
        holdReceipts(producer);
        CompletableFuture<MessageId> refused = producer.newMessage().value("a".repeat(3 * PAYLOAD_PER_CHUNK))
                .deliverAfter(1, TimeUnit.HOURS).sendAsync();
        CompletableFuture<MessageId> sendFromCallback = refused.handle((__, ex) -> producer.sendAsync("from callback"))
                .thenCompose(send -> send);

        producer.getClientCnx().channel().config().setAutoRead(true);

        sendFromCallback.get(20, TimeUnit.SECONDS);
        assertThat(FutureUtil.unwrapCompletionException(refused.handle((__, ex) -> ex).join()))
                .isInstanceOf(PulsarClientException.NotAllowedException.class);
        assertThat(receive(consumer, 1)).containsExactly("from callback");
        assertThat(consumer.chunkedMessagesMap).isEmpty();
        awaitNothingHeld(producer, 1);
    }

    private PersistentTopic persistentTopic() {
        return (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
    }

    private ProducerImpl<String> createBlockingProducer(int maxPendingMessages, CompressionType compressionType)
            throws PulsarClientException {
        return (ProducerImpl<String>) pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false)
                .enableChunking(true).chunkMaxMessageSize(CHUNK_MAX_MESSAGE_SIZE).compressionType(compressionType)
                .maxPendingMessages(maxPendingMessages).blockIfQueueFull(true).create();
    }

    /** Like a producer of the V5 client: the builder of the v4 client refuses batching together with chunking. */
    private ProducerImpl<String> createBatchingAndChunkingProducer() throws Exception {
        ProducerBuilderImpl<String> builder = (ProducerBuilderImpl<String>) pulsarClient.newProducer(Schema.STRING)
                .topic(topic).enableBatching(true).chunkMaxMessageSize(CHUNK_MAX_MESSAGE_SIZE)
                .maxPendingMessages(MAX_PENDING_MESSAGES).blockIfQueueFull(true);
        builder.getConf().setChunkingEnabled(true);
        CompletableFuture<Producer<String>> created = new CompletableFuture<>();
        ProducerImpl<String> producer = new ProducerImpl<>((PulsarClientImpl) pulsarClient, topic, builder.getConf(),
                created, -1, Schema.STRING, null, Optional.empty());
        created.get(10, TimeUnit.SECONDS);
        return producer;
    }

    private static void holdReceipts(ProducerImpl<String> producer) throws Exception {
        Channel channel = producer.getClientCnx().channel();
        // On the connection's thread, so that no read is under way that could still get a receipt
        channel.eventLoop().submit(() -> channel.config().setAutoRead(false)).get(10, TimeUnit.SECONDS);
    }

    private void awaitNothingHeld(ProducerImpl<String> producer, int maxPendingMessages) {
        Awaitility.await().untilAsserted(() -> {
            assertThat(producer.availableSendPermitsForTesting()).isEqualTo(maxPendingMessages);
            assertThat(((PulsarClientImpl) pulsarClient).getMemoryLimitController().currentUsage()).isZero();
        });
    }

    private static String describe(String payload) {
        return payload.charAt(0) + " * " + payload.length();
    }

    private static String name(String payload) {
        return payload.substring(0, payload.lastIndexOf('-'));
    }

    private static CompletableFuture<MessageId> sendInThread(ExecutorService threads, ProducerImpl<String> producer,
                                                             String payload) {
        return CompletableFuture.supplyAsync(() -> producer.sendAsync(payload), threads).thenCompose(send -> send);
    }

    private static void awaitWaiting(Semaphore permits, int threads) {
        Awaitility.await().until(() -> permits.getQueueLength() == threads);
    }

    private static List<String> receive(Consumer<String> consumer, int expected) throws Exception {
        List<String> received = new ArrayList<>();
        while (received.size() < expected) {
            Message<String> message = consumer.receive(5, TimeUnit.SECONDS);
            if (message == null) {
                break;
            }
            received.add(message.getValue());
            consumer.acknowledge(message);
        }
        return received;
    }
}
