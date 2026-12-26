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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import io.netty.buffer.ByteBuf;
import io.netty.channel.EventLoopGroup;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.concurrent.ScheduledFuture;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.apache.pulsar.client.api.BatcherBuilder;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.MessageCrypto;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.client.impl.ProducerImpl.OpSendMsg;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.impl.metrics.LatencyHistogram;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.SingleMessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.scalable.ScalableTopicHashing;
import org.assertj.core.api.SoftAssertions;
import org.mockito.InOrder;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** What a batching producer does with its batch, and with sends from callbacks, when the batch fails. */
public class ProducerBatchFailureTest {
    private static final int PERMITS = 10;
    // Larger than the largest message. The properties don't count for the size of a batch, so such a message can
    // share a batch with others.
    private static final String TOO_LARGE = "x".repeat(Commands.DEFAULT_MAX_MESSAGE_SIZE + 1);

    private final MemoryLimitController memory = new MemoryLimitController(0);
    private ProducerImpl<byte[]> producer;

    private static BatcherBuilder entryBuckets() {
        return new EntryBucketBatcherBuilder(List.of(0x4000, 0x8000, 0xC000));
    }

    @DataProvider
    public Object[][] builders() {
        return new Object[][] {{"default", BatcherBuilder.DEFAULT}, {"key", BatcherBuilder.KEY_BASED},
                {"bucket", entryBuckets()}};
    }

    @DataProvider
    public Object[][] multiBuilders() {
        return new Object[][] {{"key", BatcherBuilder.KEY_BASED}, {"bucket", entryBuckets()}};
    }

    /** The send timeout fails a batch while the producer is disconnected, and a callback sends once more. */
    @Test(dataProvider = "builders")
    public void resendFromTheCallbackOfATimedOutBatch(String name, BatcherBuilder builder) {
        create(builder, null);
        CompletableFuture<MessageId> resend = new CompletableFuture<>();
        CompletableFuture<MessageId> first = send("a", 10);
        first.whenComplete((id, e) -> forward(send("a", 10), resend));

        producer.failPendingMessages(null, new PulsarClientException.TimeoutException("timed out"));

        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(first).as("first").isCompletedExceptionally();
        softly.assertThat(resend).as("resend isn't failed with the old batch").isNotDone();
        flushAndAcknowledge(softly);
        softly.assertThat(resend).as("resend").isCompletedWithValueMatching(id -> true);
        assertReleased(softly);
        softly.assertAll();
    }

    /** As before, but the batch that times out was already built and waits for the connection. */
    @Test(dataProvider = "builders")
    public void resendFromTheCallbackOfATimedOutQueuedBatch(String name, BatcherBuilder builder) {
        create(builder, null);
        CompletableFuture<MessageId> resend = new CompletableFuture<>();
        CompletableFuture<MessageId> first = send("a", 10);
        first.whenComplete((id, e) -> forward(send("a", 10), resend));
        producer.flushAsync();

        producer.failPendingMessages(null, new PulsarClientException.TimeoutException("timed out"));

        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(first).as("first").isCompletedExceptionally();
        softly.assertThat(resend).as("resend isn't failed with the old batch").isNotDone();
        flushAndAcknowledge(softly);
        softly.assertThat(resend).as("resend").isCompletedWithValueMatching(id -> true);
        assertReleased(softly);
        softly.assertAll();
    }

    /** As before, with two sub-batches: each callback sends with the key of the other one. */
    @Test(dataProvider = "multiBuilders")
    public void resendWithAnotherKeyFromTheCallbackOfATimedOutBatch(String name, BatcherBuilder builder) {
        create(builder, null);
        String[] keys = keysOfDifferentBuckets(2);
        CompletableFuture<MessageId> resend0 = new CompletableFuture<>();
        CompletableFuture<MessageId> resend1 = new CompletableFuture<>();
        send(keys[0], 10).whenComplete((id, e) -> forward(send(keys[1], 10), resend0));
        send(keys[1], 10).whenComplete((id, e) -> forward(send(keys[0], 10), resend1));

        SoftAssertions softly = new SoftAssertions();
        softly.assertThatCode(() -> producer.failPendingMessages(null,
                new PulsarClientException.TimeoutException("timed out"))).doesNotThrowAnyException();
        softly.assertThat(resend0).as("resend 0 isn't failed with the old batch").isNotDone();
        softly.assertThat(resend1).as("resend 1 isn't failed with the old batch").isNotDone();
        flushAndAcknowledge(softly);
        softly.assertThat(resend0).as("resend 0").isCompletedWithValueMatching(id -> true);
        softly.assertThat(resend1).as("resend 1").isCompletedWithValueMatching(id -> true);
        assertReleased(softly);
        softly.assertAll();
    }

    /** The application sends again after every failure, without a limit. The test stops after 100 sends. */
    @Test(dataProvider = "builders")
    public void resendAfterEveryFailure(String name, BatcherBuilder builder) {
        create(builder, null);
        AtomicInteger sends = new AtomicInteger();
        sendAgainAfterFailure(sends);

        producer.failPendingMessages(null, new PulsarClientException.TimeoutException("timed out"));

        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(sends).as("sends after one timeout").hasValue(2);
        softly.assertThat(producer.availableSendPermitsForTesting()).as("permits").isEqualTo(PERMITS - 1);
        softly.assertAll();
    }

    private void sendAgainAfterFailure(AtomicInteger sends) {
        if (sends.incrementAndGet() < 100) {
            send("a", 10).whenComplete((id, e) -> {
                if (e != null) {
                    sendAgainAfterFailure(sends);
                }
            });
        }
    }

    /** A message turns out to be too large as its batch is built, and its callback sends a smaller one instead. */
    @Test(dataProvider = "builders")
    public void smallerMessageFromTheCallbackOfATooLargeMessage(String name, BatcherBuilder builder) {
        create(builder, null);
        CompletableFuture<MessageId> smaller = new CompletableFuture<>();
        CompletableFuture<MessageId> tooLarge = sendTooLarge("a");
        tooLarge.whenComplete((id, e) -> forward(send("a", 10), smaller));

        producer.flushAsync();

        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(tooLarge).as("too large").isCompletedExceptionally();
        softly.assertThat(smaller).as("smaller isn't failed with the old batch").isNotDone();
        flushAndAcknowledge(softly);
        softly.assertThat(smaller).as("smaller").isCompletedWithValueMatching(id -> true);
        assertReleased(softly);
        softly.assertAll();
    }

    @DataProvider
    public Object[][] multiBuildersAndKeys() {
        return new Object[][] {{"key", BatcherBuilder.KEY_BASED, true}, {"key", BatcherBuilder.KEY_BASED, false},
                {"bucket", entryBuckets(), true}, {"bucket", entryBuckets(), false}};
    }

    /**
     * As before, but the batch has another sub-batch, which is built first. The smaller message has either the key of
     * that sub-batch or a key without one.
     */
    @Test(dataProvider = "multiBuildersAndKeys")
    public void smallerMessageWithAnotherKeyFromTheCallbackOfATooLargeMessage(String name, BatcherBuilder builder,
                                                                              boolean keyOfBuiltBatch) {
        create(builder, null);
        String[] keys = keysOfDifferentBuckets(3);
        CompletableFuture<MessageId> smaller = new CompletableFuture<>();
        CompletableFuture<MessageId> other = send(keys[0], 10);
        CompletableFuture<MessageId> tooLarge = sendTooLarge(keys[1]);
        tooLarge.whenComplete((id, e) -> forward(send(keyOfBuiltBatch ? keys[0] : keys[2], 10), smaller));

        producer.flushAsync();

        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(tooLarge).as("too large").isCompletedExceptionally();
        flushAndAcknowledge(softly);
        softly.assertThat(other).as("other").isCompletedWithValueMatching(id -> true);
        softly.assertThat(smaller).as("smaller").isCompletedWithValueMatching(id -> true);
        assertReleased(softly);
        softly.assertAll();
    }

    /**
     * An error escapes while the first of two failed sends is completed, as a stack overflow can. The second one must
     * be completed by whatever comes next.
     */
    @Test(dataProvider = "afterAnError")
    public void sendsThatWaitWhenAnErrorEscapes(String next) throws Exception {
        create(BatcherBuilder.KEY_BASED, null);
        String[] keys = keysOfDifferentBuckets(2);
        sendTooLarge(keys[0]);
        CompletableFuture<MessageId> waiting = sendTooLarge(keys[1]);
        doThrow(new StackOverflowError("injected")).doCallRealMethod().when(producer).semaphoreRelease(anyInt());
        assertThatThrownBy(producer::flushAsync).isInstanceOf(StackOverflowError.class);
        assertThat(waiting).isNotDone();

        switch (next) {
            case "flush" -> producer.flushAsync();
            case "timeout" -> producer.run(mock(Timeout.class));
            case "close" -> producer.closeAsync();
            default -> throw new IllegalArgumentException(next);
        }

        assertThat(waiting).isCompletedExceptionally();
    }

    /** The latency of RPCs counts a timed-out batch, also if it was never written, but not one that is too large. */
    @Test(dataProvider = "builders")
    public void rpcLatencyOfFailedBatches(String name, BatcherBuilder builder) throws Exception {
        create(builder, null);
        LatencyHistogram histogram = mock(LatencyHistogram.class);
        FieldUtils.writeField(producer, "rpcLatencyHistogram", histogram, true);

        // A batch of one message and one of several messages
        sendTooLarge("a");
        producer.flushAsync();
        sendTooLarge("a");
        send("a", 10);
        producer.flushAsync();
        verifyNoInteractions(histogram);

        send("a", 10);
        producer.flushAsync();
        producer.failPendingMessages(null, new PulsarClientException.TimeoutException("timed out"));
        verify(histogram).recordFailure(anyLong());
    }

    /** The error escapes while a message that doesn't fit into the failed batch is sent. That one must not fail. */
    @Test(dataProvider = "builders")
    public void errorInTheCompletionDoesNotFailTheNextMessage(String name, BatcherBuilder builder) {
        create(builder, null);
        sendTooLarge("a");
        long memoryOfFailedSend = memory.currentUsage();
        // The error comes before the failed send's memory is given back, so that memory stays reserved.
        doAnswer(invocation -> {
            invocation.callRealMethod();
            throw new StackOverflowError("injected");
        }).doCallRealMethod().when(producer).semaphoreRelease(anyInt());

        CompletableFuture<MessageId> next = send("a", 200_000);

        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(next).as("next message, before the flush").isNotDone();
        softly.assertThat(producer.availableSendPermitsForTesting()).as("permits").isEqualTo(PERMITS - 1);
        flushAndAcknowledge(softly);
        softly.assertThat(next).as("next message").isCompleted();
        softly.assertThat(producer.availableSendPermitsForTesting()).as("permits at the end").isEqualTo(PERMITS);
        softly.assertThat(memory.currentUsage()).as("memory").isEqualTo(memoryOfFailedSend);
        softly.assertAll();
    }

    @DataProvider
    public Object[][] afterAnError() {
        return new Object[][] {{"flush"}, {"timeout"}, {"close"}};
    }

    /** A container of an application that doesn't implement {@link BatchMessageContainerBase#detach()}. */
    @Test
    public void containerWithoutDetach() {
        create(() -> new BatchMessageContainerImpl() {
            @Override
            public Consumer<Exception> detach() {
                return null;
            }

            @Override
            public void discard(Exception ex) {
                super.detach().accept(ex);
            }
        }, null);
        CompletableFuture<MessageId> first = send("a", 10);
        CompletableFuture<MessageId> second = send("a", 10);

        producer.failPendingMessages(null, new PulsarClientException.TimeoutException("timed out"));

        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(first).isCompletedExceptionally();
        softly.assertThat(second).isCompletedExceptionally();
        assertReleased(softly);
        softly.assertAll();
    }

    /** The allocation of a batch's buffer fails, which is after the batch has its first callback. */
    @Test(dataProvider = "builders")
    public void firstMessageWithoutMemoryForItsBatch(String name, BatcherBuilder builder) {
        AtomicInteger failures = new AtomicInteger();
        MemoryLimitController failing = new MemoryLimitController(0, 500, () -> {
            if (failures.getAndIncrement() == 0) {
                throw new OutOfMemoryError("injected");
            }
        });
        create(builder, null, failing, null);

        CompletableFuture<MessageId> send = send("a", 10);

        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(failures).hasValue(1);
        softly.assertThat(send).as("send").isCompletedExceptionally();
        softly.assertThat(failing.currentUsage()).as("memory").isZero();
        softly.assertThat(producer.availableSendPermitsForTesting()).as("permits").isEqualTo(PERMITS);
        softly.assertAll();
    }

    /** A batch of one message fails to be encrypted. Another message joins it before the next attempt. */
    @Test(dataProvider = "builders")
    public void messageThatJoinsAFailedBatchOfOne(String name, BatcherBuilder builder) throws Exception {
        create(builder, cryptoFailingAt(1));
        CompletableFuture<MessageId> tombstone = producer.newMessage().key("a").value(null).eventTime(42)
                .property("p", "v").sendAsync();
        producer.flushAsync();
        CompletableFuture<MessageId> second = send("a", 10);
        producer.flushAsync();

        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(producer.pendingMessages.size()).isEqualTo(1);
        OpSendMsg op = producer.pendingMessages.peek();
        MessageMetadata metadata = metadataOf(op);
        softly.assertThat(metadata.getNumMessagesInBatch()).isEqualTo(2);
        softly.assertThat(metadata.hasNullValue()).as("the batch has a null value").isFalse();
        softly.assertThat(metadata.hasEventTime()).as("the batch has an event time").isFalse();
        softly.assertThat(metadata.getPropertiesCount()).as("properties of the batch").isZero();
        // As the consumer reads the batch
        ByteBuf payload = op.cmd.getSecond().duplicate();
        List<MessageImpl<byte[]>> received = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            SingleMessageMetadata single = new SingleMessageMetadata();
            ByteBuf data = Commands.deSerializeSingleMessageInBatch(payload, single, i, 2);
            received.add(new MessageImpl<>("topic", new BatchMessageIdImpl(1, 1, -1, i), metadata, single, data,
                    Optional.empty(), null, Schema.BYTES, 0));
            data.release();
        }
        softly.assertThat(received.get(0).getValue()).as("value of the tombstone").isNull();
        softly.assertThat(received.get(1).getValue()).as("value of the second").isEqualTo(new byte[10]);
        softly.assertThat(received.get(1).getEventTime()).as("event time of the second").isZero();
        flushAndAcknowledge(softly);
        softly.assertThat(tombstone).isCompleted();
        softly.assertThat(second).isCompleted();
        assertReleased(softly);
        softly.assertAll();
    }

    /**
     * A batch fails to be encrypted. A message that isn't batched must not go ahead of it, and fails. The batch is sent
     * by the next flush, which waits for it.
     */
    @Test(dataProvider = "buildersAndUnbatchedMessages")
    public void unbatchedMessageAfterAFailedBatch(String name, BatcherBuilder builder, String kind) throws Exception {
        create(builder, cryptoFailingAt(1), memory, null, conf -> {
            if (kind.equals("compressed")) {
                conf.setCompressionType(CompressionType.LZ4);
                conf.setCompressMinMsgBodySize(0);
            }
            conf.setChunkingEnabled(kind.startsWith("chunked"));
            conf.setBlockIfQueueFull(kind.equals("chunked, one permit"));
        });
        if (kind.startsWith("chunked")) {
            ConnectionHandler connection = mock(ConnectionHandler.class);
            when(connection.getMaxMessageSize()).thenReturn(1_000);
            doReturn(connection).when(producer).getConnectionHandler();
        }
        List<ByteBuf> compressed = new ArrayList<>();
        doAnswer(invocation -> {
            ByteBuf result = (ByteBuf) invocation.callRealMethod();
            compressed.add(result);
            return result;
        }).when(producer).applyCompression(any());
        CompletableFuture<MessageId> batched = send("a", 10);

        MessageImpl<?> message = unbatchedMessage(kind);
        CompletableFuture<MessageId> unbatched = sendMessage(message);

        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(unbatched).as("unbatched").isCompletedExceptionally();
        softly.assertThatThrownBy(unbatched::get).hasMessageContaining("Failed to flush the previous batch");
        softly.assertThat(message.getDataBuffer().refCnt()).as("references to its payload").isZero();
        if (kind.equals("compressed")) {
            softly.assertThat(compressed).as("compressed message and batch").hasSize(2);
        }
        softly.assertThat(compressed).as("compressed payloads").allSatisfy(b -> assertThat(b.refCnt()).isZero());
        softly.assertThat(batched).as("batched").isNotDone();
        softly.assertThat(producer.pendingMessages.size()).as("queued").isZero();
        softly.assertThat(producer.availableSendPermitsForTesting()).as("permits").isEqualTo(PERMITS - 1);
        CompletableFuture<Void> flushed = producer.flushAsync();
        softly.assertThat(flushed).as("flush before the receipt of the batch").isNotDone();
        flushAndAcknowledge(softly);
        softly.assertThat(flushed).as("flush").isCompleted();
        softly.assertThat(batched).as("batched").isCompleted();
        assertReleased(softly);

        CompletableFuture<MessageId> again = sendMessage(unbatchedMessage(kind));
        softly.assertThat(producer.pendingMessages.size()).as("queued again").isPositive();
        softly.assertThat(again).as("sent again").isNotDone();
        producer.failPendingMessages(null, new PulsarClientException.TimeoutException("timed out"));
        assertReleased(softly);
        softly.assertAll();
    }

    @DataProvider
    public Object[][] buildersAndUnbatchedMessages() {
        return Stream.of("delayed", "compressed", "chunked", "chunked, one permit", "unregistered schema")
                .flatMap(kind -> Stream.of(builders()).map(b -> new Object[] {b[0], b[1], kind}))
                .toArray(Object[][]::new);
    }

    private MessageImpl<?> unbatchedMessage(String kind) {
        TypedMessageBuilder<?> builder = kind.equals("unregistered schema")
                ? producer.newMessage(Schema.STRING).value("value")
                : producer.newMessage().value(new byte[kind.startsWith("chunked") ? 5_000 : 100]).deliverAt(1);
        return (MessageImpl<?>) ((TypedMessageBuilderImpl<?>) builder.key("a")).getMessage();
    }

    @SuppressWarnings("unchecked")
    private CompletableFuture<MessageId> sendMessage(MessageImpl<?> message) {
        return producer.sendAsync((MessageImpl<byte[]>) message);
    }

    @DataProvider
    public Object[][] multiBuildersAndRecovery() {
        return new Object[][] {{"key", BatcherBuilder.KEY_BASED, true}, {"key", BatcherBuilder.KEY_BASED, false},
                {"bucket", entryBuckets(), true}, {"bucket", entryBuckets(), false}};
    }

    /**
     * One sub-batch is too large, and the next one fails to be encrypted once. The batch is kept as a whole, and the
     * next flush or the send timeout ends both sends.
     */
    @Test(dataProvider = "multiBuildersAndRecovery")
    public void tooLargeSubBatchBeforeAFailingOne(String name, BatcherBuilder builder, boolean flush)
            throws Exception {
        create(builder, cryptoFailingAt(2));
        String[] keys = keysOfDifferentBuckets(2);
        CompletableFuture<MessageId> tooLarge = sendTooLarge(keys[0]);
        CompletableFuture<MessageId> other = send(keys[1], 10);
        producer.flushAsync();

        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(tooLarge).as("too large, after the failed build").isNotDone();
        softly.assertThat(other).as("other, after the failed build").isNotDone();
        if (flush) {
            flushAndAcknowledge(softly);
            softly.assertThat(other).as("other").isCompletedWithValueMatching(id -> true);
        } else {
            producer.failPendingMessages(null, new PulsarClientException.TimeoutException("timed out"));
            softly.assertThat(other).as("other").isCompletedExceptionally();
        }
        softly.assertThat(tooLarge).as("too large").isCompletedExceptionally();
        assertReleased(softly);
        softly.assertAll();
    }

    /**
     * A message doesn't fit into the batch, whose flush fails as too large. The message already has its sequence ID,
     * so it has to go ahead of the one that the callback sends: a broker with deduplication drops a lower ID that
     * comes after a higher one.
     */
    @Test(dataProvider = "builders")
    public void messageThatCausedTheFlushGoesFirst(String name, BatcherBuilder builder) {
        create(builder, null);
        sendTooLarge("a").whenComplete((id, e) -> send("a", 10));

        send("a", 200_000);
        producer.flushAsync();

        List<Long> sequenceIds = new ArrayList<>();
        producer.pendingMessages.forEach(op -> sequenceIds.add(op.sequenceId));
        assertThat(sequenceIds).containsExactly(1L, 2L);
        SoftAssertions softly = new SoftAssertions();
        flushAndAcknowledge(softly);
        assertReleased(softly);
        softly.assertAll();
    }

    /** The sub-batch after a too-large one goes ahead of the message that the callback sends, whoever flushes. */
    @Test(dataProvider = "multiBuildersAndFlushes")
    public void nextSubBatchGoesFirst(String name, BatcherBuilder builder, String flush) throws Exception {
        create(builder, null);
        String[] keys = keysOfDifferentBuckets(2);
        sendTooLarge(keys[0]).whenComplete((id, e) -> {
            send(keys[0], 10);
            producer.flushAsync();
        });
        send(keys[1], 10);

        switch (flush) {
            case "flushAsync" -> producer.flushAsync();
            case "triggerFlush" -> producer.triggerFlush();
            case "timer" -> {
                producer.setState(HandlerState.State.Ready);
                FieldUtils.writeField(producer, "lastBatchSendNanoTime", 1L, true);
                MethodUtils.invokeMethod(producer, true, "batchFlushTask");
            }
            default -> throw new IllegalArgumentException(flush);
        }

        List<Long> sequenceIds = new ArrayList<>();
        producer.pendingMessages.forEach(op -> sequenceIds.add(op.sequenceId));
        assertThat(sequenceIds).containsExactly(1L, 2L);
    }

    @DataProvider
    public Object[][] multiBuildersAndFlushes() {
        return Stream.of("flushAsync", "triggerFlush", "timer")
                .flatMap(flush -> Stream.of(multiBuilders()).map(b -> new Object[] {b[0], b[1], flush}))
                .toArray(Object[][]::new);
    }

    /** A flush waits for the messages before it, not for one that a callback sends and flushes. */
    @Test(dataProvider = "builders")
    public void flushDoesNotWaitForTheMessageOfACallback(String name, BatcherBuilder builder) {
        create(builder, null);
        sendTooLarge("a").whenComplete((id, e) -> {
            send("a", 10);
            producer.flushAsync();
        });

        CompletableFuture<Void> flushed = producer.flushAsync();

        assertThat(producer.pendingMessages.size()).isEqualTo(1);
        assertThat(flushed).isDone();
    }

    /** The first callback closes the producer. The close ends the other batches before it closes the interceptors. */
    @Test(dataProvider = "builders")
    public void closeFromTheCallbackOfATimeout(String name, BatcherBuilder builder) {
        ProducerInterceptors interceptors = interceptors();
        create(builder, null, memory, interceptors);
        CompletableFuture<MessageId> first = send("a", 10);
        first.whenComplete((id, e) -> producer.closeAsync());
        producer.flushAsync();
        CompletableFuture<MessageId> queued = send("a", 10);
        producer.flushAsync();
        CompletableFuture<MessageId> inBatch = send("a", 10);
        assertThat(producer.pendingMessages.size()).isEqualTo(2);

        producer.failPendingMessages(null, new PulsarClientException.TimeoutException("timed out"));

        assertEndedBeforeClose(interceptors, first, queued, inBatch);
    }

    /** The other messages of the same batch can only end after the callback, which is after the close. */
    @Test(dataProvider = "builders")
    public void closeFromTheFirstCallbackOfABatch(String name, BatcherBuilder builder) {
        ProducerInterceptors interceptors = interceptors();
        create(builder, null, memory, interceptors);
        CompletableFuture<MessageId> first = send("a", 10);
        CompletableFuture<MessageId> second = send("a", 10);
        CompletableFuture<Void> closed = first.handle((id, e) -> producer.closeAsync().isDone())
                .thenAccept(done -> assertThat(done).isTrue());

        producer.failPendingMessages(null, new PulsarClientException.TimeoutException("timed out"));

        assertThat(closed).isCompleted();
        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(first).isCompletedExceptionally();
        softly.assertThat(second).isCompletedExceptionally();
        assertReleased(softly);
        softly.assertAll();
        verify(interceptors, times(2)).onSendAcknowledgement(any(), any(), any(), any());
    }

    @Test(dataProvider = "multiBuilders")
    public void closeFromTheCallbackOfATooLargeMessage(String name, BatcherBuilder builder) {
        ProducerInterceptors interceptors = interceptors();
        create(builder, null, memory, interceptors);
        String[] keys = keysOfDifferentBuckets(3);
        CompletableFuture<MessageId> first = sendTooLarge(keys[0]);
        first.whenComplete((id, e) -> producer.closeAsync());
        CompletableFuture<MessageId> second = sendTooLarge(keys[1]);
        CompletableFuture<MessageId> valid = send(keys[2], 10);

        producer.flushAsync();

        assertEndedBeforeClose(interceptors, first, second, valid);
    }

    private static ProducerInterceptors interceptors() {
        ProducerInterceptors interceptors = mock(ProducerInterceptors.class);
        when(interceptors.beforeSend(any(), any())).thenAnswer(invocation -> invocation.getArgument(1));
        return interceptors;
    }

    @SafeVarargs
    private void assertEndedBeforeClose(ProducerInterceptors interceptors, CompletableFuture<MessageId>... sends) {
        SoftAssertions softly = new SoftAssertions();
        for (int i = 0; i < sends.length; i++) {
            softly.assertThat(sends[i]).as("send " + i).isCompletedExceptionally();
        }
        assertReleased(softly);
        softly.assertAll();
        InOrder inOrder = inOrder(interceptors);
        inOrder.verify(interceptors, times(sends.length)).onSendAcknowledgement(any(), any(), any(), any());
        inOrder.verify(interceptors).close();
        verify(interceptors, times(sends.length)).onSendAcknowledgement(any(), any(), any(), any());
    }

    private CompletableFuture<MessageId> send(String key, int size) {
        return producer.newMessage().key(key).value(new byte[size]).sendAsync();
    }

    private CompletableFuture<MessageId> sendTooLarge(String key) {
        return producer.newMessage().key(key).value(new byte[10]).property("p", TOO_LARGE).sendAsync();
    }

    private static void forward(CompletableFuture<MessageId> from, CompletableFuture<MessageId> to) {
        from.whenComplete((id, e) -> {
            if (e != null) {
                to.completeExceptionally(e);
            } else {
                to.complete(id);
            }
        });
    }

    /** Builds what the producer still holds and acknowledges each operation, as the broker does. */
    private void flushAndAcknowledge(SoftAssertions softly) {
        producer.flushAsync();
        for (OpSendMsg op = producer.pendingMessages.peek(); op != null; op = producer.pendingMessages.peek()) {
            MessageMetadata metadata = metadataOf(op);
            softly.assertThat(op.msgs).as("messages that this entry completes, against those written to it")
                    .hasSize(metadata.hasNumMessagesInBatch() ? metadata.getNumMessagesInBatch() : 1);
            producer.ackReceived(null, op.sequenceId, op.highestSequenceId, 1L, 1L);
        }
    }

    private void assertReleased(SoftAssertions softly) {
        softly.assertThat(memory.currentUsage()).as("memory").isZero();
        softly.assertThat(producer.availableSendPermitsForTesting()).as("permits").isEqualTo(PERMITS);
    }

    private static String[] keysOfDifferentBuckets(int count) {
        int[] splits = {0x4000, 0x8000, 0xC000};
        List<String> keys = new ArrayList<>();
        Set<Integer> buckets = new HashSet<>();
        for (int i = 0; keys.size() < count; i++) {
            String key = "key-" + i;
            int hash = ScalableTopicHashing.entryBucketHash(
                    ScalableTopicHashing.murmur(
                            key.getBytes(StandardCharsets.UTF_8)));
            if (buckets.add(EntryBucketBatchContainer.bucketOf(splits, hash))) {
                keys.add(key);
            }
        }
        return keys.toArray(String[]::new);
    }

    private static MessageMetadata metadataOf(OpSendMsg op) {
        ByteBuf header = op.cmd.getFirst().duplicate();
        int commandSize = header.getInt(header.readerIndex() + 4);
        header.skipBytes(8 + commandSize);
        return Commands.parseMessageMetadata(header);
    }

    /** Copies the payload, and fails the given call. */
    @SuppressWarnings("unchecked")
    private static MessageCrypto<MessageMetadata, MessageMetadata> cryptoFailingAt(int failing) throws Exception {
        MessageCrypto<MessageMetadata, MessageMetadata> crypto = mock(MessageCrypto.class);
        AtomicInteger calls = new AtomicInteger();
        when(crypto.getMaxOutputSize(anyInt())).thenAnswer(invocation -> invocation.getArgument(0));
        doAnswer(invocation -> {
            if (calls.incrementAndGet() == failing) {
                throw new PulsarClientException.CryptoException("injected");
            }
            ByteBuffer out = invocation.getArgument(4);
            out.put(invocation.<ByteBuffer>getArgument(3));
            out.flip();
            return null;
        }).when(crypto).encrypt(any(Set.class), any(CryptoKeyReader.class), any(Supplier.class),
                any(ByteBuffer.class), any(ByteBuffer.class));
        return crypto;
    }

    private void create(BatcherBuilder builder, MessageCrypto<?, ?> crypto) {
        create(builder, crypto, memory, null);
    }

    private void create(BatcherBuilder builder, MessageCrypto<?, ?> crypto, MemoryLimitController controller,
                        ProducerInterceptors interceptors) {
        create(builder, crypto, controller, interceptors, conf -> { });
    }

    /** A producer that has lost its connection, so that its sends stay in the client. */
    @SuppressWarnings("unchecked")
    private void create(BatcherBuilder builder, MessageCrypto<?, ?> crypto, MemoryLimitController controller,
                        ProducerInterceptors interceptors, Consumer<ProducerConfigurationData> configuration) {
        memory.releaseMemory(Math.max(0, memory.currentUsage()));
        memory.forceReserveMemory(Math.max(0, -memory.currentUsage()));
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        when(client.newProducerId()).thenReturn(1L);
        when(client.getCnxPool()).thenReturn(mock(ConnectionPool.class));
        when(client.getMemoryLimitController()).thenReturn(controller);
        when(client.getClientClock()).thenReturn(Clock.systemUTC());
        Timer timer = mock(Timer.class);
        when(timer.newTimeout(any(), anyLong(), any())).thenReturn(mock(Timeout.class));
        when(client.timer()).thenReturn(timer);
        ClientConfigurationData clientConf = new ClientConfigurationData();
        clientConf.setStatsIntervalSeconds(0);
        when(client.getConfiguration()).thenReturn(clientConf);
        when(client.instrumentProvider()).thenReturn(InstrumentProvider.NOOP);
        EventLoopGroup eventLoopGroup = mock(EventLoopGroup.class);
        doReturn(mock(ScheduledFuture.class)).when(eventLoopGroup)
                .scheduleWithFixedDelay(any(Runnable.class), anyLong(), anyLong(), any());
        when(client.eventLoopGroup()).thenReturn(eventLoopGroup);

        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setProducerName("batch-failure-test");
        conf.setBatcherBuilder(builder);
        conf.setMaxPendingMessages(PERMITS);
        if (crypto != null) {
            conf.setMessageCrypto(crypto);
            conf.setEncryptionKeys(new TreeSet<>(Set.of("key")));
            conf.setCryptoKeyReader(mock(CryptoKeyReader.class));
        }
        configuration.accept(conf);
        producer = mock(ProducerImpl.class, withSettings()
                .useConstructor(client, "persistent://public/default/batch-failure-test", conf,
                        new CompletableFuture<>(), 0, Schema.BYTES, interceptors, Optional.empty())
                .defaultAnswer(CALLS_REAL_METHODS));
        producer.setState(HandlerState.State.Connecting);
    }
}
