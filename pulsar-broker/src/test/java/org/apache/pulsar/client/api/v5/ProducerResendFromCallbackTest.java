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
package org.apache.pulsar.client.api.v5;

import static org.assertj.core.api.Assertions.assertThat;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.client.api.BatcherBuilder;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.BatchingPolicy;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.scalable.ScalableTopicHashing;
import org.assertj.core.api.SoftAssertions;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * An application replaces a message that was too large, from the callback of its send. A send that is reported as
 * successful has to be in the topic.
 */
public class ProducerResendFromCallbackTest extends V5ClientBaseTest {
    private static final String TOO_LARGE = "x".repeat(Commands.DEFAULT_MAX_MESSAGE_SIZE + 1);

    @DataProvider
    public Object[][] keyOfOtherMessage() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "keyOfOtherMessage")
    public void keyBasedBatching(boolean keyOfOtherMessage) throws Exception {
        String topic = newTopicName();
        String[] keys = keysOfDifferentBuckets();
        @Cleanup
        org.apache.pulsar.client.api.Producer<String> producer =
                pulsarClient.newProducer(org.apache.pulsar.client.api.Schema.STRING).topic(topic)
                        .batcherBuilder(BatcherBuilder.KEY_BASED)
                        .batchingMaxPublishDelay(200, TimeUnit.MILLISECONDS).create();
        @Cleanup
        org.apache.pulsar.client.api.Consumer<String> consumer =
                pulsarClient.newConsumer(org.apache.pulsar.client.api.Schema.STRING).topic(topic)
                        .subscriptionName("sub").subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe();

        CompletableFuture<Object> replacement = new CompletableFuture<>();
        CompletableFuture<?> other = producer.newMessage().key(keys[0]).value("other").sendAsync();
        CompletableFuture<?> tooLarge = producer.newMessage().key(keys[1]).value("too large")
                .property("p", TOO_LARGE).sendAsync();
        tooLarge.whenComplete((id, e) -> forward(producer.newMessage().key(keyOfOtherMessage ? keys[0] : keys[2])
                .value("replacement").sendAsync(), replacement));

        List<String> received = new ArrayList<>();
        for (var m = consumer.receive(5, TimeUnit.SECONDS); m != null; m = consumer.receive(3, TimeUnit.SECONDS)) {
            received.add(m.getValue());
        }
        check(other, tooLarge, replacement, received);
    }

    @Test(dataProvider = "keyOfOtherMessage")
    public void scalableTopic(boolean keyOfOtherMessage) throws Exception {
        String topic = newScalableTopic(1);
        String[] keys = keysOfDifferentBuckets();
        @Cleanup
        Producer<String> producer = v5Client.newProducer(org.apache.pulsar.client.api.v5.schema.Schema.string())
                .topic(topic).batchingPolicy(BatchingPolicy.builder().maxPublishDelay(Duration.ofMillis(200)).build())
                .create();
        @Cleanup
        StreamConsumer<String> consumer =
                v5Client.newStreamConsumer(org.apache.pulsar.client.api.v5.schema.Schema.string()).topic(topic)
                        .subscriptionName("sub").subscriptionInitialPosition(
                                org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition.EARLIEST)
                        .subscribe();

        CompletableFuture<Object> replacement = new CompletableFuture<>();
        CompletableFuture<?> other = producer.async().newMessage().key(keys[0]).value("other").send();
        CompletableFuture<?> tooLarge = producer.async().newMessage().key(keys[1]).value("too large")
                .property("p", TOO_LARGE).send();
        tooLarge.whenComplete((id, e) -> forward(producer.async().newMessage()
                .key(keyOfOtherMessage ? keys[0] : keys[2]).value("replacement").send(), replacement));

        List<String> received = new ArrayList<>();
        for (var m = consumer.receive(Duration.ofSeconds(5)); m != null;
                m = consumer.receive(Duration.ofSeconds(3))) {
            received.add(m.value());
        }
        check(other, tooLarge, replacement, received);
    }

    private static void check(CompletableFuture<?> other, CompletableFuture<?> tooLarge,
                              CompletableFuture<?> replacement, List<String> received) {
        assertThat(tooLarge).isCompletedExceptionally();
        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(other).as("other").isCompletedWithValueMatching(id -> true);
        softly.assertThat(replacement).as("replacement").isCompletedWithValueMatching(id -> true);
        softly.assertThat(received).as("received").containsExactlyInAnyOrder("other", "replacement");
        softly.assertAll();
    }

    private static void forward(CompletableFuture<?> from, CompletableFuture<Object> to) {
        from.whenComplete((id, e) -> {
            if (e != null) {
                to.completeExceptionally(e);
            } else {
                to.complete(id);
            }
        });
    }

    /** Three keys that a segment with four equal entry buckets keeps apart. */
    private static String[] keysOfDifferentBuckets() {
        String[] keys = new String[4];
        int found = 0;
        for (int i = 0; found < 3; i++) {
            String key = "key-" + i;
            int bucket = ScalableTopicHashing.entryBucketHash(
                    ScalableTopicHashing.murmur(key.getBytes(StandardCharsets.UTF_8))) >>> 14;
            if (bucket < 3 && keys[bucket] == null) {
                keys[bucket] = key;
                found++;
            }
        }
        return keys;
    }
}
