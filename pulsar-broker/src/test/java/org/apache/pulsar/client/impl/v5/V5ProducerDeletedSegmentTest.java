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
import io.netty.channel.Channel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import lombok.Cleanup;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.conf.ReaderConfigurationData;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

public class V5ProducerDeletedSegmentTest extends V5ProducerDeduplicationTestBase {

    /**
     * A split segment is deleted before its disconnected producer has got the receipts, without deduplication. Nobody
     * can tell what the segment stored: the messages must not be lost with it.
     */
    @Test
    public void theMessagesWithoutAReceiptAreSentToTheNewSegments() throws Exception {
        admin.namespaces().setDeduplicationStatus(getNamespace(), false);
        String topic = newScalableTopic(1);
        PulsarClient producerClient = newV5Client();
        @Cleanup
        Producer<String> producer = producerClient.newProducer(Schema.string())
                .topic(topic)
                .sendTimeout(Duration.ZERO)
                .create();
        producer.newMessage().key("key-0").value("first").send();
        long parent = activeSegmentIds(topic).get(0);
        List<FrameControl> controls = new ArrayList<>();
        for (Channel channel : connections(producerClient)) {
            FrameControl control = new FrameControl();
            control.holdInbound = cmd -> cmd.getType() == BaseCommand.Type.SEND_RECEIPT;
            channel.eventLoop().submit(() -> channel.pipeline().addBefore("handler", "control", control))
                    .get(10, TimeUnit.SECONDS);
            controls.add(control);
        }
        Map<Integer, CompletableFuture<MessageId>> sends = new LinkedHashMap<>();
        for (int i = 0; i < 100; i++) {
            sends.put(i, producer.async().newMessage().key("key-" + i % 10).value(Integer.toString(i)).send());
        }
        Awaitility.await().until(() -> controls.stream().anyMatch(control -> !control.held.isEmpty()));
        // The split disconnects the producer of the segment. It must not attach again before the segment is deleted.
        controls.forEach(control -> control.holdOutbound = cmd -> cmd.getType() == BaseCommand.Type.PRODUCER);
        admin.scalableTopics().splitSegment(topic, parent);
        Awaitility.await().until(() -> !((ScalableTopicProducer<String>) producer).isActive(parent));
        assertThat(sends.values()).noneMatch(CompletableFuture::isDone);

        segmentTopic(topic, parent).deleteForcefully().get(10, TimeUnit.SECONDS);
        for (FrameControl control : controls) {
            control.releaseOnly("out PRODUCER");
        }
        CompletableFuture.allOf(sends.values().toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
        assertThat(sends.values()).allSatisfy(id ->
                assertThat(((MessageIdV5) id.join()).segmentId()).isNotEqualTo(parent));

        Map<Integer, Integer> copies = new TreeMap<>();
        for (long segment : activeSegmentIds(topic)) {
            var conf = new ReaderConfigurationData<String>();
            conf.setTopicName(segmentTopic(topic, segment).getName());
            conf.setStartMessageId(org.apache.pulsar.client.api.MessageId.earliest);
            @Cleanup
            var reader = ((PulsarClientV5) v5Client).v4Client()
                    .createSegmentReaderAsync(conf, org.apache.pulsar.client.api.Schema.STRING)
                    .get(10, TimeUnit.SECONDS);
            while (reader.hasMessageAvailable()) {
                copies.merge(Integer.parseInt(reader.readNext().getValue()), 1, Integer::sum);
            }
        }
        Map<Integer, Integer> once = new TreeMap<>();
        IntStream.range(0, 100).forEach(i -> once.put(i, 1));
        assertThat(copies).isEqualTo(once);
    }
}
