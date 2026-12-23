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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import io.netty.util.Timer;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException.AlreadyClosedException;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.v5.SegmentRouter.ActiveSegment;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * The position vector of a message may only cover messages that the application receives before it: a cumulative
 * ack of the message acknowledges everything the vector covers.
 */
public class ScalableStreamConsumerPositionVectorTest {

    private static final TopicName TOPIC = TopicName.get("topic://public/default/position-vector-test");

    /** The first receive of each segment's consumer, completed by the test on a thread of its own. */
    private final Map<Long, CompletableFuture<Message<byte[]>>> firstReceives =
            new ConcurrentHashMap<>();
    /** The position each segment has been cumulatively acked up to. */
    private final Map<Long, MessageId> acked = new ConcurrentHashMap<>();
    private ExecutorService externalExecutor;
    private ScalableStreamConsumer<byte[]> consumer;

    @BeforeMethod
    public void setup() {
        firstReceives.clear();
        acked.clear();
        externalExecutor = Executors.newSingleThreadExecutor();
        PulsarClientImpl v4 = mock(PulsarClientImpl.class);
        PulsarClientV5 client = mock(PulsarClientV5.class);
        ExecutorProvider external = mock(ExecutorProvider.class);
        when(client.v4Client()).thenReturn(v4);
        when(v4.externalExecutorProvider()).thenReturn(external);
        when(external.getExecutor()).thenReturn(externalExecutor);
        when(v4.timer()).thenReturn(mock(Timer.class));
        when(v4.<byte[]>subscribeSegmentAsync(any(), any())).thenAnswer(invocation -> {
            ConsumerConfigurationData<byte[]> conf = invocation.getArgument(0);
            String topic = conf.getTopicNames().iterator().next();
            long segmentId = Long.parseLong(topic.substring(topic.lastIndexOf('-') + 1));
            return CompletableFuture.completedFuture(segmentConsumer(segmentId));
        });
        when(v4.getConfiguration()).thenReturn(new ClientConfigurationData());
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("test");
        consumer = ScalableStreamConsumer.createAsyncImpl(client, Schema.bytes(), conf,
                mock(ScalableConsumerClient.class), TOPIC.toString(), List.of(segment(0), segment(1)), null).join();
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        if (consumer != null) {
            consumer.close();
        }
        externalExecutor.shutdownNow();
    }

    /**
     * Segment 0's receive loop stalls between publishing its message's position and enqueueing the message, while
     * segment 1's loop, on another thread, delivers its own.
     */
    @Test(timeOut = 60_000)
    public void vectorCoversOnlyMessagesReceivedBefore() throws Exception {
        CountDownLatch stalled = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        consumer.beforeEnqueueHook = msg -> {
            if (((MessageIdV5) msg.id()).segmentId() == 0) {
                stalled.countDown();
                awaitUninterruptibly(resume);
            }
        };
        Thread segment0 = deliver(0);
        Thread segment1 = null;
        try {
            assertTrue(stalled.await(30, TimeUnit.SECONDS), "segment 0's message must reach the seam");
            segment1 = deliver(1);
            // Segment 1's message is either enqueued now, ahead of segment 0's, or it waits for segment 0's.
            while (segment1.getState() == Thread.State.NEW || segment1.getState() == Thread.State.RUNNABLE) {
                Thread.sleep(1);
            }
        } finally {
            resume.countDown();
            segment0.join();
            if (segment1 != null) {
                segment1.join();
            }
        }

        Map<Long, MessageId> received = new HashMap<>();
        for (int i = 0; i < 2; i++) {
            var msg = consumer.receive(Duration.ofSeconds(10));
            assertNotNull(msg, "both messages must be delivered");
            MessageIdV5 id = (MessageIdV5) msg.id();
            received.put(id.segmentId(), id.v4MessageId());
            assertEquals(id.positionVector(), received,
                    "the vector of message #" + i + " must cover exactly what has been received");
            consumer.acknowledgeCumulative(id);
            assertEquals(acked, received, "acking message #" + i + " must ack exactly what has been received");
        }
    }

    /** Completes the segment's pending receive, on a thread of its own like the v4 consumers' executors. */
    private Thread deliver(long segmentId) {
        Message<byte[]> message = message(segmentId);
        Thread thread = new Thread(() -> firstReceives.get(segmentId).complete(message), "segment-" + segmentId);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        try {
            assertTrue(latch.await(30, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static ActiveSegment segment(long segmentId) {
        HashRange range = HashRange.of(0, 0xffff);
        return new ActiveSegment(segmentId, range,
                SegmentTopicName.fromParent(TOPIC, range, segmentId).toString(), null, List.of(), List.of());
    }

    @SuppressWarnings("unchecked")
    private static Message<byte[]> message(long segmentId) {
        Message<byte[]> message = mock(Message.class);
        when(message.getMessageId()).thenReturn(new MessageIdImpl(segmentId, 0, -1));
        return message;
    }

    /** A segment consumer whose first receive is completed by the test; later receives never complete. */
    @SuppressWarnings("unchecked")
    private Consumer<byte[]> segmentConsumer(long segmentId) {
        List<CompletableFuture<Message<byte[]>>> receives = new ArrayList<>();
        return (Consumer<byte[]>) Proxy.newProxyInstance(Consumer.class.getClassLoader(),
                new Class<?>[]{Consumer.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "receiveAsync" -> {
                        CompletableFuture<Message<byte[]>> receive = new CompletableFuture<>();
                        synchronized (receives) {
                            receives.add(receive);
                        }
                        firstReceives.putIfAbsent(segmentId, receive);
                        yield receive;
                    }
                    case "acknowledgeCumulativeAsync" -> {
                        acked.put(segmentId, (MessageId) args[0]);
                        yield CompletableFuture.completedFuture(null);
                    }
                    case "closeAsync" -> {
                        List<CompletableFuture<Message<byte[]>>> pending;
                        synchronized (receives) {
                            pending = new ArrayList<>(receives);
                        }
                        pending.forEach(receive -> receive.completeExceptionally(
                                new AlreadyClosedException("closed")));
                        yield CompletableFuture.completedFuture(null);
                    }
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "segment-consumer-" + segmentId;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }
}
