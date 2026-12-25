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
package org.apache.pulsar.client.impl.v5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.util.Timer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.LongFunction;
import java.util.function.Supplier;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.v5.PulsarClientException.TransactionConflictException;
import org.apache.pulsar.client.api.v5.Transaction.State;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.ScheduledExecutorProvider;
import org.apache.pulsar.common.api.proto.ScalableTopicDAG;
import org.apache.pulsar.common.api.proto.SegmentState;
import org.apache.pulsar.common.naming.TopicName;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** An ack in a transaction is either issued before the call returns, or makes the commit fail. */
public class ScalableQueueConsumerTransactionalAckTest {

    private static final TopicName TOPIC = TopicName.get("topic://public/default/transactional-ack-test");
    private static final String LEGACY_TOPIC = "persistent://public/default/transactional-ack-test";
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final Supplier<CompletableFuture<Void>> DONE = () -> CompletableFuture.completedFuture(null);

    private final DagWatchClient.LayoutChangeListener[] listener = new DagWatchClient.LayoutChangeListener[1];

    /** The application acks the first message of a new segment and commits as soon as it gets the message. */
    @Test
    public void theFirstMessageOfASegmentCanBeAcknowledgedRightAway() throws Exception {
        var test = new TestTransaction();
        List<String> calls = new ArrayList<>();
        when(test.coordinator.commitAsync(any())).thenAnswer(__ -> {
            calls.add("commit");
            return CompletableFuture.completedFuture(null);
        });
        Consumer<byte[]> segment1 = consumer(() -> {
            calls.add("ack");
            return CompletableFuture.completedFuture(null);
        });
        CompletableFuture<Message<byte[]>> firstMessage = CompletableFuture.completedFuture(message());
        when(segment1.receiveAsync()).thenReturn(firstMessage, new CompletableFuture<>());
        CompletableFuture<Consumer<byte[]>> segment1Subscribe = new CompletableFuture<>();
        try (var consumer = create(false, segment -> segment == 1
                ? segment1Subscribe : CompletableFuture.completedFuture(consumer(DONE)))) {
            listener[0].onLayoutChange(layout(true), layout(false));
            CompletableFuture<Void> processed = consumer.receiveAsync().thenCompose(msg -> {
                consumer.acknowledge(msg.id(), test.txn);
                return test.txn.async().commit();
            });
            segment1Subscribe.complete(segment1);
            assertThat(processed).isCompleted();
            assertThat(calls).containsExactly("ack", "commit");
        }
    }

    @DataProvider
    private Object[][] missingConsumers() {
        return new Object[][] {{"no such segment"}, {"connecting"}, {"failed to connect"}, {"closed"}, {"legacy"},
                {"throws"}, {"refuses"}, {"fails later"}};
    }

    @Test(dataProvider = "missingConsumers")
    public void theCommitFailsIfAnAckCannotBeIssued(String reason) throws Exception {
        var test = new TestTransaction();
        CompletableFuture<Void> laterFailure = new CompletableFuture<>();
        Supplier<CompletableFuture<Void>> ack = switch (reason) {
            case "throws" -> () -> {
                throw new IllegalStateException("Injected failure");
            };
            case "refuses" -> () -> CompletableFuture.failedFuture(new IllegalStateException("Injected failure"));
            case "fails later" -> () -> laterFailure;
            default -> DONE;
        };
        CompletableFuture<Consumer<byte[]>> segment1 = switch (reason) {
            case "connecting" -> new CompletableFuture<>();
            case "failed to connect" -> CompletableFuture.failedFuture(new IllegalStateException("Injected failure"));
            default -> CompletableFuture.completedFuture(consumer(ack));
        };
        try (var consumer = create(reason.equals("legacy"), segment -> segment == 1
                ? segment1 : CompletableFuture.completedFuture(consumer(DONE)))) {
            listener[0].onLayoutChange(layout(true), layout(false));
            if (reason.equals("closed")) {
                consumer.close();
            }
            long segment = switch (reason) {
                case "no such segment" -> 7;
                case "legacy" -> 0;
                default -> 1;
            };
            consumer.acknowledge(new MessageIdV5(new MessageIdImpl(1, 0, -1), segment), test.txn);
            var commit = test.txn.async().commit();
            laterFailure.completeExceptionally(new IllegalStateException("Injected failure"));
            assertConflict(commit);
            assertThat(test.txn.state()).isEqualTo(State.ABORTED);
            verify(test.coordinator, never()).commitAsync(any());
            segment1.complete(consumer(DONE));
        }
    }

    /**
     * The application has kept the ID of a message that was stored before the topic was migrated, and the consumer
     * attaches to the segment again.
     */
    @Test
    public void aStoredIdOfARegularTopicIsNotAcknowledgedWhileItsSegmentIsAttached() throws Exception {
        MessageIdV5 id = new MessageIdV5(new MessageIdImpl(1, 0, -1), 1);
        Consumer<byte[]> regular = consumer(DONE);
        CompletableFuture<Consumer<byte[]>> subscribe = new CompletableFuture<>();
        try (var consumer = create(false, segment -> segment == 1
                ? subscribe : CompletableFuture.completedFuture(consumer(DONE)))) {
            listener[0].onLayoutChange(layout(true), layout(false));
            var connecting = new TestTransaction();
            consumer.acknowledge(id, connecting.txn);
            when(regular.getTopic()).thenReturn(LEGACY_TOPIC);
            subscribe.complete(regular);
            var connected = new TestTransaction();
            consumer.acknowledge(id, connected.txn);
            assertConflict(connecting.txn.async().commit());
            assertConflict(connected.txn.async().commit());
            verify(regular, never()).acknowledgeAsync(any(MessageId.class), any(Transaction.class));
        }
    }

    /** A segment that has a consumer, but no receive loop, would deliver nothing. */
    @Test
    public void aSegmentIsSubscribedAgainIfItsReceiveLoopCannotStart() throws Exception {
        Consumer<byte[]> broken = consumer(DONE);
        when(broken.receiveAsync()).thenThrow(new IllegalStateException("Injected failure"));
        Consumer<byte[]> working = consumer(DONE);
        List<Consumer<byte[]>> segment1Consumers = new ArrayList<>(List.of(broken, working));
        try (var consumer = create(false, segment -> CompletableFuture.completedFuture(
                segment == 1 ? segment1Consumers.remove(0) : consumer(DONE)))) {
            listener[0].onLayoutChange(layout(true), layout(false));
            verify(broken).closeAsync();
            listener[0].onLayoutChange(layout(true), layout(true));
            verify(working).receiveAsync();
        }
    }

    /** The abort waits for the ack that is under way, as it does in the v4 client. */
    @Test
    public void theCommitFailsIfOnlyOneOfSeveralAcksWasIssued() throws Exception {
        var test = new TestTransaction();
        CompletableFuture<Void> issued = new CompletableFuture<>();
        try (var consumer = create(false, segment -> CompletableFuture.completedFuture(consumer(() -> issued)))) {
            consumer.acknowledge(new MessageIdV5(new MessageIdImpl(1, 0, -1), 0), test.txn);
            consumer.acknowledge(new MessageIdV5(new MessageIdImpl(1, 0, -1), 7), test.txn);
            var commit = test.txn.async().commit();
            verify(test.coordinator, never()).abortAsync(any());
            issued.complete(null);
            assertConflict(commit);
            verify(test.coordinator).abortAsync(any());
            verify(test.coordinator, never()).commitAsync(any());
        }
    }

    @Test
    public void theCommitWaitsForTheResultOfAnAck() throws Exception {
        var test = new TestTransaction();
        CompletableFuture<Void> issued = new CompletableFuture<>();
        try (var consumer = create(false, segment -> CompletableFuture.completedFuture(consumer(() -> issued)))) {
            consumer.acknowledge(new MessageIdV5(new MessageIdImpl(1, 0, -1), 0), test.txn);
            var commit = test.txn.async().commit();
            assertThat(commit).isNotDone();
            issued.complete(null);
            assertThat(commit).succeedsWithin(TIMEOUT);
        }
    }

    @Test
    public void anAckWithoutATransactionIsAPlainOne() throws Exception {
        Consumer<byte[]> segment0 = consumer(DONE);
        try (var consumer = create(false, segment -> CompletableFuture.completedFuture(segment0))) {
            consumer.acknowledge(new MessageIdV5(new MessageIdImpl(1, 0, -1), 0), null);
            verify(segment0).acknowledgeAsync(new MessageIdImpl(1, 0, -1));
            // Plain acks are still dropped if there is no consumer for them.
            consumer.acknowledge(new MessageIdV5(new MessageIdImpl(1, 0, -1), 7), null);
        }
    }

    private static void assertConflict(CompletableFuture<Void> commit) {
        assertThat(commit).failsWithin(TIMEOUT).withThrowableThat().havingCause()
                .isInstanceOf(TransactionConflictException.class);
    }

    private static PulsarClientV5 client() {
        PulsarClientImpl v4 = mock(PulsarClientImpl.class);
        PulsarClientV5 client = mock(PulsarClientV5.class);
        ExecutorProvider external = mock(ExecutorProvider.class);
        when(client.v4Client()).thenReturn(v4);
        when(v4.externalExecutorProvider()).thenReturn(external);
        when(external.getExecutor()).thenReturn(MoreExecutors.newDirectExecutorService());
        ScheduledExecutorProvider scheduled = mock(ScheduledExecutorProvider.class);
        when(v4.getScheduledExecutorProvider()).thenReturn(scheduled);
        when(scheduled.getExecutor()).thenReturn(mock(ScheduledExecutorService.class));
        when(v4.timer()).thenReturn(mock(Timer.class));
        return client;
    }

    /** A consumer of segment 0, which can be a legacy one. */
    private ScalableQueueConsumer<byte[]> create(boolean legacy,
                                                 LongFunction<CompletableFuture<Consumer<byte[]>>> subscribe) {
        PulsarClientV5 client = client();
        when(client.v4Client().<byte[]>subscribeSegmentAsync(any(), any())).thenAnswer(invocation -> {
            ConsumerConfigurationData<byte[]> conf = invocation.getArgument(0);
            String topic = conf.getTopicNames().iterator().next();
            var segment = subscribe.apply(topic.equals(LEGACY_TOPIC)
                    ? 0 : Long.parseLong(topic.substring(topic.lastIndexOf('-') + 1)));
            return segment.thenApply(consumer -> {
                if (consumer.getTopic() == null) {
                    when(consumer.getTopic()).thenReturn(topic);
                }
                return consumer;
            });
        });
        DagWatchClient watch = mock(DagWatchClient.class);
        when(watch.topicName()).thenReturn(TOPIC);
        doAnswer(invocation -> {
            listener[0] = invocation.getArgument(0);
            return null;
        }).when(watch).setListener(any());
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("test");
        ScalableTopicDAG dag = new ScalableTopicDAG().setEpoch(0);
        var segment = dag.addSegment().setSegmentId(0).setHashStart(0).setHashEnd(0xffff)
                .setState(SegmentState.ACTIVE).setCreatedAtEpoch(0);
        if (legacy) {
            segment.setLegacyTopicName(LEGACY_TOPIC);
        }
        return ScalableQueueConsumer.createAsyncImpl(client, Schema.bytes(), conf, watch,
                ClientSegmentLayout.fromProto(dag, TOPIC), null, null).join();
    }

    /** A segment consumer with nothing to receive, which registers its acks as the real one does. */
    @SuppressWarnings("unchecked")
    private static Consumer<byte[]> consumer(Supplier<CompletableFuture<Void>> ack) {
        Consumer<byte[]> consumer = mock(Consumer.class);
        when(consumer.receiveAsync()).thenReturn(new CompletableFuture<>());
        when(consumer.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        when(consumer.acknowledgeAsync(any(MessageId.class), any(Transaction.class))).thenAnswer(invocation -> {
            CompletableFuture<Void> result = ack.get();
            // The real one refuses an ack before it registers it.
            if (!result.isCompletedExceptionally()) {
                invocation.<TransactionImpl>getArgument(1).registerAckOp(result);
            }
            return result;
        });
        return consumer;
    }

    @SuppressWarnings("unchecked")
    private static Message<byte[]> message() {
        Message<byte[]> message = mock(Message.class);
        when(message.getMessageId()).thenReturn(new MessageIdImpl(1, 0, -1));
        return message;
    }

    /** Segment 0, or segment 0 split into 1 and 2. */
    private static ClientSegmentLayout layout(boolean split) {
        ScalableTopicDAG dag = new ScalableTopicDAG().setEpoch(split ? 1 : 0);
        dag.addSegment().setSegmentId(0).setHashStart(0).setHashEnd(0xffff)
                .setState(split ? SegmentState.SEALED : SegmentState.ACTIVE).setCreatedAtEpoch(0);
        if (split) {
            dag.addSegment().setSegmentId(1).setHashStart(0).setHashEnd(0x7fff)
                    .setState(SegmentState.ACTIVE).setCreatedAtEpoch(1).addParentId(0);
            dag.addSegment().setSegmentId(2).setHashStart(0x8000).setHashEnd(0xffff)
                    .setState(SegmentState.ACTIVE).setCreatedAtEpoch(1).addParentId(0);
        }
        return ClientSegmentLayout.fromProto(dag, TOPIC);
    }
}
