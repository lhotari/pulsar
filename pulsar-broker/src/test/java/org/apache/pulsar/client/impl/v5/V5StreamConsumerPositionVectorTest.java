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

import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import lombok.Cleanup;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.StreamConsumerBuilder;
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.testng.annotations.Test;

/**
 * A cumulative ack must not acknowledge a message of another segment, or of another topic, that the application
 * hasn't received: if the application stops there, that message is lost.
 *
 * <p>Each test stalls the receive loop of the first message between publishing the message's position and enqueueing
 * the message, while other segments (or topics) deliver. There are enough of them that some deliver on another thread
 * of the client than the stalled one.
 */
public class V5StreamConsumerPositionVectorTest extends V5ClientBaseTest {

    private static final int SOURCES = 8;

    @Test(timeOut = 120_000)
    public void cumulativeAckDoesNotLoseAMessageOfAnotherSegment() throws Exception {
        String topic = newScalableTopic(SOURCES);
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create();
        PulsarClient client = newV5Client();
        StreamConsumerBuilder<String> builder = client.newStreamConsumer(Schema.string()).topic(topic);

        verifyNoMessageIsLost(builder,
                (consumer, hook) -> ((ScalableStreamConsumer<String>) consumer).beforeEnqueueHook = hook,
                i -> producer.newMessage().key("key-" + i).value("v-" + i).send());
    }

    @Test(timeOut = 120_000)
    public void cumulativeAckDoesNotLoseAMessageOfAnotherTopic() throws Exception {
        List<Producer<String>> producers = new ArrayList<>();
        for (int i = 0; i < SOURCES; i++) {
            producers.add(track(v5Client.newProducer(Schema.string()).topic(newScalableTopic(1)).create()));
        }
        PulsarClient client = newV5Client();
        StreamConsumerBuilder<String> builder = client.newStreamConsumer(Schema.string()).namespace(getNamespace());

        verifyNoMessageIsLost(builder,
                (consumer, hook) -> ((MultiTopicStreamConsumer<String>) consumer).beforeEnqueueHook = hook,
                i -> producers.get(i % SOURCES).newMessage().value("v-" + i).send());
    }

    private interface HookInstaller {
        void install(StreamConsumer<String> consumer, Consumer<MessageV5<String>> hook);
    }

    private interface Sender {
        void send(int i) throws Exception;
    }

    private void verifyNoMessageIsLost(StreamConsumerBuilder<String> builder, HookInstaller installer, Sender sender)
            throws Exception {
        builder.subscriptionName("position-vector-sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .acknowledgmentGroupTime(Duration.ZERO);
        CountDownLatch stalled = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        AtomicBoolean first = new AtomicBoolean(true);
        Set<String> sent = new TreeSet<>();
        Set<String> received = new TreeSet<>();

        StreamConsumer<String> consumer = track(builder.subscribe());
        try {
            installer.install(consumer, msg -> {
                if (first.compareAndSet(true, false)) {
                    stalled.countDown();
                    try {
                        resume.await(60, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            });
            sender.send(0);
            sent.add("v-0");
            assertTrue(stalled.await(30, TimeUnit.SECONDS), "the first message must reach the seam");
            for (int i = 1; i < 5 * SOURCES; i++) {
                sender.send(i);
                sent.add("v-" + i);
            }

            // Nothing may overtake the stalled message, whose position the others' vectors would cover. The
            // application acks the first message it receives, and stops.
            Message<String> msg = consumer.receive(Duration.ofSeconds(2));
            if (msg == null) {
                resume.countDown();
                msg = consumer.receive(Duration.ofSeconds(30));
            }
            assertNotNull(msg, "a message must be delivered");
            received.add(msg.value());
            consumer.acknowledgeCumulative(msg.id());
        } finally {
            resume.countDown();
            consumer.close();
        }

        // Whatever the application didn't receive must be delivered to the subscription's next consumer.
        StreamConsumer<String> next = track(builder.subscribe());
        Message<String> msg;
        while (received.size() < sent.size() && (msg = next.receive(Duration.ofSeconds(5))) != null) {
            received.add(msg.value());
        }
        Set<String> lost = new TreeSet<>(sent);
        lost.removeAll(received);
        assertTrue(lost.isEmpty(), "messages acknowledged without having been received: " + lost);
    }
}
