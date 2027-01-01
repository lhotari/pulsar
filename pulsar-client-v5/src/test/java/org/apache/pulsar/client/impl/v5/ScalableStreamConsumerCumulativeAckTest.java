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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.util.Timer;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.LongStream;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientException.AlreadyClosedException;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.v5.SegmentRouter.ActiveSegment;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.ScheduledExecutorProvider;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.mockito.ArgumentMatchers;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Which segments a cumulative ack is sent to: to each one that the message's position vector names, unless an earlier
 * ack is known to have covered the position.
 */
public class ScalableStreamConsumerCumulativeAckTest {

    private static final TopicName TOPIC = TopicName.get("topic://public/default/cumulative-ack-test");

    /** The receive that each segment's current consumer waits for. */
    private final Map<Long, CompletableFuture<Message<byte[]>>> receives = new HashMap<>();
    /** The outcome of the acks of a segment, if they don't succeed at once. */
    private final Map<Long, CompletableFuture<Void>> ackResults = new HashMap<>();
    /** The segments and positions of the acks sent since the last call of {@link #sentAcks()}. */
    private final List<Map.Entry<Long, MessageId>> sentAcks = new ArrayList<>();
    /** The messages acked one by one, on a segment that the consumer shares. */
    private final List<MessageId> sentIndividualAcks = new ArrayList<>();
    private final List<MessageIdV5> delivered = new ArrayList<>();
    private final ArrayDeque<Callable<?>> drainPolls = new ArrayDeque<>();
    private ExecutorService externalExecutor;
    private ScalableConsumerClient.AssignmentChangeListener listener;
    private PulsarClientV5 client;
    private ScalableConsumerClient session;
    private ScalableStreamConsumer<byte[]> consumer;

    @BeforeMethod
    public void setup() {
        receives.clear();
        ackResults.clear();
        sentAcks.clear();
        sentIndividualAcks.clear();
        delivered.clear();
        drainPolls.clear();
        consumer = null;
        externalExecutor = MoreExecutors.newDirectExecutorService();
        PulsarClientImpl v4 = mock(PulsarClientImpl.class);
        client = mock(PulsarClientV5.class);
        ExecutorProvider external = mock(ExecutorProvider.class);
        ScheduledExecutorProvider scheduledProvider = mock(ScheduledExecutorProvider.class);
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        when(client.v4Client()).thenReturn(v4);
        when(v4.externalExecutorProvider()).thenReturn(external);
        when(external.getExecutor()).thenReturn(externalExecutor);
        when(v4.timer()).thenReturn(mock(Timer.class));
        when(v4.getConfiguration()).thenReturn(new ClientConfigurationData());
        when(v4.getScheduledExecutorProvider()).thenReturn(scheduledProvider);
        when(scheduledProvider.getExecutor()).thenReturn(scheduler);
        when(scheduler.schedule(ArgumentMatchers.<Callable<Object>>any(), anyLong(), any())).thenAnswer(invocation -> {
            drainPolls.add(invocation.getArgument(0));
            return null;
        });
        when(v4.<byte[]>subscribeSegmentAsync(any(), any())).thenAnswer(invocation -> {
            ConsumerConfigurationData<byte[]> conf = invocation.getArgument(0);
            String topic = conf.getTopicNames().iterator().next();
            return CompletableFuture.completedFuture(
                    segmentConsumer(Long.parseLong(topic.substring(topic.lastIndexOf('-') + 1))));
        });
        session = mock(ScalableConsumerClient.class);
        doAnswer(invocation -> {
            listener = invocation.getArgument(0);
            return null;
        }).when(session).setListener(any());
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        if (consumer != null) {
            consumer.close();
        }
        externalExecutor.shutdown();
    }

    @Test
    public void laterDeliveriesDoNotChangeWhatAnAckCovers() throws Exception {
        create(3);
        deliver(0, 4);
        MessageIdV5 held = deliver(1, 7);
        deliver(0, 5);
        deliver(2, 1);
        deliver(1, 8);

        assertEquals(held.positionVector(), positions(0, 4, 1, 7));
        consumer.acknowledgeCumulative(held);
        assertEquals(sentAcks(), positions(0, 4, 1, 7));
        consumer.acknowledgeCumulative(delivered.get(4));
        assertEquals(sentAcks(), positions(0, 5, 1, 8, 2, 1));
    }

    /** The same if the segments stay the same, so that each vector follows from the last one. */
    @Test
    public void aHeldIdKeepsItsPositionsWhileAllSegmentsMoveOn() throws Exception {
        create(3);
        for (int entry = 0; entry < 2; entry++) {
            for (int segment = 0; segment < 3; segment++) {
                deliver(segment, entry);
            }
        }
        MessageIdV5 held = deliver(1, 2);
        for (int entry = 3; entry < 5; entry++) {
            for (int segment = 0; segment < 3; segment++) {
                deliver(segment, entry);
            }
        }

        assertEquals(held.positionVector(), positions(0, 1, 1, 2, 2, 1));
        consumer.acknowledgeCumulative(held);
        assertEquals(sentAcks(), positions(0, 1, 1, 2, 2, 1));
    }

    @Test
    public void anAckIsSentOnlyToSegmentsThatAdvanced() throws Exception {
        create(3);
        deliver(0, 4);
        deliver(1, 7);
        consumer.acknowledgeCumulative(deliver(2, 1));
        assertEquals(sentAcks(), positions(0, 4, 1, 7, 2, 1));

        consumer.acknowledgeCumulative(deliver(1, 8));
        assertEquals(sentAcks(), positions(1, 8));
        consumer.acknowledgeCumulative(deliver(1, 9));
        assertEquals(sentAcks(), positions(1, 9));
        consumer.acknowledgeCumulative(delivered.get(0));
        assertEquals(sentAcks(), Map.of(), "an older position is covered already");
    }

    /** The broker delivers a segment's messages again, so an earlier ack may be lost: it's sent again. */
    @Test
    public void anAckIsRepeatedAfterARedeliveryOnAnotherSegment() throws Exception {
        create(2);
        deliver(0, 3);
        MessageIdV5 id = deliver(1, 0);
        consumer.acknowledgeCumulative(id);
        assertEquals(sentAcks(), positions(0, 3, 1, 0));
        consumer.acknowledgeCumulative(id);
        assertEquals(sentAcks(), Map.of(), "both positions are covered");

        deliver(0, 2);
        consumer.acknowledgeCumulative(id);
        assertEquals(sentAcks(), positions(0, 3));

        // The same message again, with a position that equals the one acked before
        MessageIdV5 redelivered = deliver(0, 3);
        consumer.acknowledgeCumulative(redelivered);
        assertEquals(sentAcks(), Map.of(), "the ack after the redelivery covers it");
        deliver(0, 3);
        consumer.acknowledgeCumulative(id);
        assertEquals(sentAcks(), positions(0, 3), "a second redelivery needs a new ack, too");
    }

    /** Only an ack that has succeeded covers a position. */
    @Test
    public void anAckIsRepeatedUntilItSucceedsOnAnotherSegment() throws Exception {
        create(2);
        CompletableFuture<Void> firstAck = new CompletableFuture<>();
        ackResults.put(0L, firstAck);
        deliver(0, 3);
        MessageIdV5 id = deliver(1, 0);
        consumer.acknowledgeCumulative(id);
        assertEquals(sentAcks(), positions(0, 3, 1, 0));

        consumer.acknowledgeCumulative(id);
        assertEquals(sentAcks(), positions(0, 3), "the first ack is still in flight");

        CompletableFuture<Void> thirdAck = new CompletableFuture<>();
        ackResults.put(0L, thirdAck);
        firstAck.completeExceptionally(new PulsarClientException("ack failed"));
        MessageIdV5 next = deliver(1, 1);
        consumer.acknowledgeCumulative(next);
        assertEquals(sentAcks(), positions(0, 3, 1, 1), "the first ack failed");

        thirdAck.complete(null);
        consumer.acknowledgeCumulative(deliver(1, 2));
        assertEquals(sentAcks(), positions(1, 2), "the ack has succeeded");
    }

    /** What an earlier consumer of a segment has acked doesn't count for the next one. */
    @Test
    public void anAckOfAnOlderIdFollowsASegmentThatWasGivenAwayAndCameBack() throws Exception {
        create(2);
        deliver(0, 3);
        MessageIdV5 id = deliver(1, 0);
        consumer.acknowledgeCumulative(id);
        consumer.acknowledgeCumulative(id);
        assertEquals(sentAcks(), positions(0, 3, 1, 0));

        listener.onAssignmentChange(List.of(segment(1)), List.of(segment(0), segment(1)));
        runDrainPolls();
        consumer.acknowledgeCumulative(id);
        assertEquals(sentAcks(), Map.of(), "the segment has no consumer");
        MessageIdV5 without = deliver(1, 1);
        assertEquals(without.positionVector(), positions(1, 1));
        consumer.acknowledgeCumulative(without);
        assertEquals(sentAcks(), positions(1, 1));

        listener.onAssignmentChange(List.of(segment(0), segment(1)), List.of(segment(1)));
        consumer.acknowledgeCumulative(id);
        assertEquals(sentAcks(), positions(0, 3));
    }

    @Test
    public void anAckWithARestoredIdIsSentToTheSameSegments() throws Exception {
        create(3);
        deliver(0, 4);
        deliver(1, 7);
        MessageIdV5 id = deliver(2, 1);
        MessageIdV5 restored = MessageIdV5.fromByteArray(id.toByteArray());
        assertEquals(restored.positionVector(), id.positionVector());

        consumer.acknowledgeCumulative(restored);
        assertEquals(sentAcks(), positions(0, 4, 1, 7, 2, 1));
        consumer.acknowledgeCumulative(restored);
        assertEquals(sentAcks(), Map.of());
        deliver(1, 7);
        consumer.acknowledgeCumulative(restored);
        assertEquals(sentAcks(), positions(1, 7));
    }

    @Test
    public void aVectorNamesTheSegmentsThatTheConsumerHadAtItsDelivery() throws Exception {
        create(3);
        MessageIdV5 one = deliver(2, 1);
        MessageIdV5 two = deliver(0, 4);
        MessageIdV5 three = deliver(1, 7);
        consumer.acknowledgeCumulative(three);
        listener.onAssignmentChange(List.of(segment(1), segment(2)), List.of());
        runDrainPolls();
        MessageIdV5 withoutFirst = deliver(2, 2);
        consumer.acknowledgeCumulative(withoutFirst);
        listener.onAssignmentChange(List.of(segment(2)), List.of());
        runDrainPolls();
        MessageIdV5 single = deliver(2, 3);
        listener.onAssignmentChange(List.of(segment(0), segment(2)), List.of());
        MessageIdV5 beforeItsDelivery = deliver(2, 4);
        MessageIdV5 back = deliver(0, 9);

        assertEquals(one.positionVector(), positions(2, 1));
        assertEquals(two.positionVector(), positions(0, 4, 2, 1));
        assertEquals(three.positionVector(), positions(0, 4, 1, 7, 2, 1));
        assertEquals(withoutFirst.positionVector(), positions(1, 7, 2, 2));
        assertEquals(single.positionVector(), positions(2, 3));
        assertEquals(beforeItsDelivery.positionVector(), positions(2, 4));
        assertEquals(back.positionVector(), positions(0, 9, 2, 4));
    }

    @Test
    public void aVectorDoesNotNameASegmentWhoseOwnershipChangedUntilItsNextDelivery() throws Exception {
        create(List.of(sharedSegment(0), segment(1)));
        deliver(0, 10);
        consumer.acknowledgeCumulative(deliver(1, 0));
        listener.onAssignmentChange(List.of(segment(0), segment(1)), List.of());
        runDrainPolls();
        assertEquals(deliver(1, 1).positionVector(), positions(1, 1));
        MessageIdV5 whole = deliver(0, 11);
        assertEquals(whole.positionVector(), positions(0, 11, 1, 1));

        consumer.acknowledgeCumulative(whole);
        listener.onAssignmentChange(List.of(sharedSegment(0), segment(1)), List.of());
        runDrainPolls();
        assertEquals(deliver(1, 2).positionVector(), positions(1, 2));
    }

    @Test
    public void aVectorDoesNotNameASealedSegmentThatIsDrained() throws Exception {
        create(3);
        deliver(0, 4);
        deliver(1, 7);
        deliver(2, 1);
        receives.get(0L).completeExceptionally(new PulsarClientException.TopicTerminatedException("sealed"));
        assertEquals(deliver(1, 8).positionVector(), positions(1, 8, 2, 1));
    }

    /**
     * An id that the application received while the consumer shared the segment is acked message by message, and
     * doesn't cover the messages of the others later. A restored id doesn't tell that the segment was shared.
     */
    @Test
    public void onlyARestoredIdIsAckedCumulativelyAfterASegmentWasShared() throws Exception {
        create(List.of(sharedSegment(0), segment(1)));
        deliver(0, 10);
        MessageIdV5 id = deliver(1, 0);
        MessageIdV5 later = deliver(1, 1);
        consumer.acknowledgeCumulative(id);
        assertEquals(sentAcks(), positions(1, 0));
        assertEquals(sentIndividualAcks, List.of(position(0, 10)));

        listener.onAssignmentChange(List.of(segment(0), segment(1)), List.of());
        runDrainPolls();
        consumer.acknowledgeCumulative(later);
        assertEquals(sentAcks(), positions(1, 1), "the consumer's own messages are acked already");
        consumer.acknowledgeCumulative(MessageIdV5.fromByteArray(id.toByteArray()));
        assertEquals(sentAcks(), positions(0, 10));
        assertEquals(sentIndividualAcks, List.of(position(0, 10)));
    }

    /**
     * The order in which a vector names its segments is part of the serialized form if their ids fall into the same
     * bucket of the {@code HashMap} there. It's one of {@code Map.copyOf}, which differs between JVMs. An ack visits
     * the segments in the same order.
     */
    @Test
    public void theOrderOfTheSegmentsIsThatOfACopiedMap() throws Exception {
        long[] segments = {0, 8, 24, 32, 56, 1000};
        create(LongStream.of(segments).mapToObj(ScalableStreamConsumerCumulativeAckTest::segment).toList());
        Map<Long, MessageId> latest = new ConcurrentHashMap<>();
        for (int entry = 0; entry < 3; entry++) {
            for (long segment : segments) {
                latest.put(segment, position(segment, entry));
                MessageIdV5 id = deliver(segment, entry);
                Map<Long, MessageId> copy = Map.copyOf(latest);
                assertEquals(List.copyOf(id.positionVector().keySet()), List.copyOf(copy.keySet()));
                assertEquals(id.positionVector(), copy);
                List<Long> visited = new ArrayList<>();
                id.positionVector().forEach((visitedSegment, position) -> visited.add(visitedSegment));
                assertEquals(visited, List.copyOf(copy.keySet()));
                assertEquals(id.toByteArray(),
                        new MessageIdV5(position(segment, entry), segment, copy).toByteArray());
            }
        }
    }

    @DataProvider
    public Object[][] segmentCounts() {
        return new Object[][]{{1}, {4}, {16}};
    }

    /**
     * The serialized form of a delivered id. The order of the segments follows from a {@code HashMap}: it's ascending
     * for the ids used here, and the same in each JVM.
     */
    @Test(dataProvider = "segmentCounts")
    public void theSerializedFormOfADeliveredIdIsFixed(int segments) throws Exception {
        create(segments);
        for (int segment = segments - 1; segment >= 0; segment--) {
            deliver(segment, 20 + segment);
        }
        MessageIdV5 id = deliver(0, 21);

        ByteBuffer expected = ByteBuffer.allocate(1024);
        expected.putLong(0).putInt(6).put(v4Bytes(0, 21));
        expected.putInt(segments);
        for (int segment = 0; segment < segments; segment++) {
            expected.putLong(segment).putInt(6).put(v4Bytes(segment, segment == 0 ? 21 : 20 + segment));
        }
        // No parent topic, no positions of other topics
        expected.putInt(-1).putInt(-1);
        assertEquals(ByteBuffer.wrap(id.toByteArray()), expected.flip());
    }

    /** Ledger id, entry id and a batch size of 0, each a protobuf varint of one byte. */
    private static byte[] v4Bytes(int ledgerId, int entryId) {
        return new byte[]{0x08, (byte) ledgerId, 0x10, (byte) entryId, 0x30, 0};
    }

    private void create(int segments) {
        create(LongStream.range(0, segments).mapToObj(ScalableStreamConsumerCumulativeAckTest::segment).toList());
    }

    private void create(List<ActiveSegment> segments) {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("test");
        consumer = ScalableStreamConsumer.createAsyncImpl(client, Schema.bytes(), conf, session, TOPIC.toString(),
                segments, new StreamMessageSink<byte[]>() {
                    @Override
                    public boolean enqueueToBuffer(org.apache.pulsar.client.api.v5.Message<byte[]> msg) {
                        return delivered.add((MessageIdV5) msg.id());
                    }

                    @Override
                    public CompletableFuture<Void> afterEnqueue() {
                        return CompletableFuture.completedFuture(null);
                    }
                }).join();
    }

    /** Delivers a message of the segment, and returns the id that the application gets. */
    @SuppressWarnings("unchecked")
    private MessageIdV5 deliver(long segmentId, long entryId) {
        Message<byte[]> message = mock(Message.class);
        when(message.getMessageId()).thenReturn(position(segmentId, entryId));
        int before = delivered.size();
        receives.get(segmentId).complete(message);
        assertEquals(delivered.size(), before + 1);
        return delivered.get(before);
    }

    /** The position sent to each segment, at most one, since the last call. */
    private Map<Long, MessageId> sentAcks() {
        Map<Long, MessageId> sent = new HashMap<>();
        sentAcks.forEach(ack -> assertNull(sent.put(ack.getKey(), ack.getValue()), "a second ack: " + sentAcks));
        sentAcks.clear();
        return sent;
    }

    /** Pairs of a segment and an entry id. */
    private static Map<Long, MessageId> positions(long... segmentsAndEntries) {
        Map<Long, MessageId> positions = new HashMap<>();
        for (int i = 0; i < segmentsAndEntries.length; i += 2) {
            positions.put(segmentsAndEntries[i], position(segmentsAndEntries[i], segmentsAndEntries[i + 1]));
        }
        return positions;
    }

    private static MessageId position(long segmentId, long entryId) {
        return new MessageIdImpl(segmentId, entryId, -1);
    }

    private void runDrainPolls() throws Exception {
        for (int i = 0; i < 100 && !drainPolls.isEmpty(); i++) {
            drainPolls.poll().call();
        }
        assertEquals(drainPolls.size(), 0);
    }

    /** A segment this consumer owns whole. */
    private static ActiveSegment segment(long segmentId) {
        return segment(segmentId, List.of());
    }

    /** A segment of which this consumer owns the first half of the entry buckets. */
    private static ActiveSegment sharedSegment(long segmentId) {
        return segment(segmentId, List.of(HashRange.of(0, 0x7fff)));
    }

    private static ActiveSegment segment(long segmentId, List<HashRange> ownedBucketRanges) {
        HashRange range = HashRange.of(0, 0xffff);
        return new ActiveSegment(segmentId, range,
                SegmentTopicName.fromParent(TOPIC, range, segmentId).toString(), null, List.of(), ownedBucketRanges);
    }

    @SuppressWarnings("unchecked")
    private Consumer<byte[]> segmentConsumer(long segmentId) {
        return (Consumer<byte[]>) Proxy.newProxyInstance(Consumer.class.getClassLoader(),
                new Class<?>[]{Consumer.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "receiveAsync" -> {
                        CompletableFuture<Message<byte[]>> receive = new CompletableFuture<>();
                        receives.put(segmentId, receive);
                        yield receive;
                    }
                    case "acknowledgeCumulativeAsync" -> {
                        assertEquals(args.length, 1, "no transaction is used");
                        sentAcks.add(Map.entry(segmentId, (MessageId) args[0]));
                        yield ackResults.getOrDefault(segmentId, CompletableFuture.completedFuture(null));
                    }
                    case "acknowledgeAsync" -> {
                        assertEquals(args.length, 1, "no transaction is used");
                        sentIndividualAcks.addAll((List<MessageId>) args[0]);
                        yield CompletableFuture.completedFuture(null);
                    }
                    case "closeAsync" -> {
                        receives.get(segmentId).completeExceptionally(new AlreadyClosedException("closed"));
                        yield CompletableFuture.completedFuture(null);
                    }
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "segment-consumer-" + segmentId;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }
}
