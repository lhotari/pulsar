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
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.testng.annotations.Test;

/** A stream consumer is assigned a segment that another consumer still holds, one that has another assignment. */
public class V5StreamConsumerHeldSegmentTest extends V5ClientBaseTest {
    private static final String SUBSCRIPTION = "held-segment-sub";
    private static final int KEYS = 16;

    /** After a split, one of the two children is held. The free one is read meanwhile, the held one afterwards. */
    @Test(timeOut = 120_000)
    public void readsTheFreeSegmentWhileAnotherIsHeld() throws Exception {
        String topic = newScalableTopic(1);
        admin.scalableTopics().setAutoScalePolicy(topic, AutoScalePolicyOverride.builder().enabled(false).build());
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create();
        @Cleanup
        StreamConsumer<String> consumer = v5Client.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(SUBSCRIPTION)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();
        producer.newMessage().key("key-0").value("before").send();
        Message<String> before = consumer.receive(Duration.ofSeconds(20));
        assertThat(before).isNotNull();

        // The children are assigned once the message of the parent is acknowledged
        admin.scalableTopics().splitSegment(topic, 0);
        ConsumerConfigurationData<byte[]> holderConf = new ConsumerConfigurationData<>();
        holderConf.getTopicNames().add(
                SegmentTopicName.fromParent(TopicName.get(topic), HashRange.of(0x0000, 0x7FFF), 1).toString());
        holderConf.setSubscriptionName(SUBSCRIPTION);
        // As stream consumers attach to a segment
        @Cleanup
        Consumer<byte[]> holder = ((PulsarClientImpl) pulsarClient)
                .subscribeSegmentAsync(holderConf, org.apache.pulsar.client.api.Schema.BYTES).get(30, TimeUnit.SECONDS);
        int[] sent = new int[3];
        for (int round = 0; round < 5; round++) {
            for (int key = 0; key < KEYS; key++) {
                MessageId id = producer.newMessage().key("key-" + key).value(String.valueOf(round)).send();
                sent[(int) ((MessageIdV5) id).segmentId()]++;
            }
        }
        assertThat(sent[1]).as("messages in the held segment").isPositive();
        assertThat(sent[2]).as("messages in the free segment").isPositive();
        consumer.acknowledgeCumulative(before.id());

        List<Message<String>> received = new ArrayList<>();
        receive(consumer, sent[2], received);
        assertThat(received).as("messages while segment 1 is held")
                .allMatch(message -> ((MessageIdV5) message.id()).segmentId() == 2);
        assertThat(consumer.receive(Duration.ofSeconds(1))).as("nothing else while segment 1 is held").isNull();

        holder.close();
        receive(consumer, sent[1], received);
        assertThat(received.subList(sent[2], received.size())).as("messages after the release of segment 1")
                .allMatch(message -> ((MessageIdV5) message.id()).segmentId() == 1);
        Map<String, List<String>> byKey = new HashMap<>();
        for (Message<String> message : received) {
            byKey.computeIfAbsent(message.key().orElseThrow(), key -> new ArrayList<>()).add(message.value());
        }
        assertThat(byKey).hasSize(KEYS);
        assertThat(byKey.values()).as("each message once and in the order of its key")
                .allMatch(List.of("0", "1", "2", "3", "4")::equals);
    }

    /** Receives and acknowledges {@code count} messages. A refused attach is repeated after up to 30 seconds. */
    private static void receive(StreamConsumer<String> consumer, int count, List<Message<String>> received)
            throws Exception {
        for (int i = 0; i < count; i++) {
            Message<String> message = consumer.receive(Duration.ofSeconds(45));
            assertThat(message).as("message %d of %d", i + 1, count).isNotNull();
            received.add(message);
            consumer.acknowledgeCumulative(message.id());
        }
    }
}
