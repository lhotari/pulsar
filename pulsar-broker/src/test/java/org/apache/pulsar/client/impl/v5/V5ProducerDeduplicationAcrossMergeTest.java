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
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.config.BatchingPolicy;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/**
 * Sends that are pending on a segment while it is merged, with message deduplication enabled.
 *
 * <p>One producer of the test's client is made slow or lossy by holding its protocol frames in the client's
 * channel, as a stalled or broken connection to the broker of that one segment would.
 */
public class V5ProducerDeduplicationAcrossMergeTest extends V5ProducerDeduplicationTestBase {

    @Test
    public void testExplicitSequenceIdsWithKeysAcrossMerge() throws Exception {
        verifyExplicitSequenceIds(true);
    }

    @Test
    public void testExplicitSequenceIdsWithoutKeysAcrossMerge() throws Exception {
        verifyExplicitSequenceIds(false);
    }

    /**
     * The first send, to segment B, is in flight when the segments are merged and times out while a later
     * one, whose key segment A owned, waits for it. The application then sends both again.
     */
    @Test
    public void testExplicitSequenceIdsSentAgainAfterTimeoutAcrossMerge() throws Exception {
        try (Fixture f = new Fixture(Duration.ofSeconds(10))) {
            Pending pending = f.sendAcrossMerge(true);
            f.awaitDone(pending.sends());
            assertThat(pending.sends().get(pending.idB())).isCompletedExceptionally();
            var firstSendOfA = pending.sends().get(pending.idA());

            for (long id : List.of(pending.idB(), pending.idA())) {
                pending.sends().put(id, f.send(pending.keys().get(id), id));
            }
            f.awaitDone(pending.sends());
            f.release();
            f.assertStoredOnce(pending.sends());
            assertThat(firstSendOfA).isCompletedExceptionally();
        }
    }

    /**
     * A blocking send of 8 waits behind 7, which is being built, and is interrupted. The application waits for the
     * result of 7 before it sends 8 again: the blocking send can throw before the future of 7 shows a failure. 7 has
     * to fail with 8, and not only when it has been built, or the application would wait for as long as that takes.
     */
    @Test
    public void testExplicitSequenceIdFailsTogetherWithAHigherOne() throws Exception {
        try (Fixture f = new Fixture(Duration.ofSeconds(30))) {
            String key = keysPerActiveSegment(f.topic).get(0);
            var producer = (ScalableTopicProducer<Long>) f.producer;
            var call7 = new CompletableFuture<CompletableFuture<MessageId>>();
            // The new send of 8, or null if 7 has failed
            var sentAgain = new CompletableFuture<CompletableFuture<MessageId>>();
            // Read when the message is built.
            Map<String, String> properties = new AbstractMap<>() {
                @Override
                public Set<Entry<String, String>> entrySet() {
                    if (!sentAgain.isDone()) {
                        try {
                            interruptBlockingSend(f.producer, key, 8);
                            boolean failed = awaitFailure(call7.get(30, TimeUnit.SECONDS));
                            sentAgain.complete(failed ? null : f.send(key, 8));
                        } catch (Throwable e) {
                            // The producer would take it for a message that can't be built.
                            sentAgain.completeExceptionally(e);
                        }
                    }
                    return Map.of("name", "value").entrySet();
                }
            };
            var first7 = producer.sendInternalAsync(key, 7L, properties, null, 7L, null, null, null, null);
            call7.complete(first7);
            var again8 = sentAgain.get(60, TimeUnit.SECONDS);
            f.awaitDone(again8 == null ? Map.of(7L, first7) : Map.of(7L, first7, 8L, again8));
            assertThat(first7).isCompletedExceptionally();

            Map<Long, CompletableFuture<MessageId>> sends = new TreeMap<>();
            sends.put(7L, f.send(key, 7));
            sends.put(8L, again8 == null ? f.send(key, 8) : again8);
            f.awaitDone(sends);
            f.assertStoredOnce(sends);
            assertThat(again8).as("7 failed only after 8 was sent again").isNull();
        }
    }

    /** Wait for the failure of a send; false if it has no result after a while, or succeeds. */
    private static boolean awaitFailure(CompletableFuture<MessageId> send) throws Exception {
        try {
            send.get(5, TimeUnit.SECONDS);
            return false;
        } catch (TimeoutException e) {
            return false;
        } catch (ExecutionException e) {
            return true;
        }
    }

    private static void interruptBlockingSend(Producer<Long> producer, String key, long sequenceId) {
        var failure = new CompletableFuture<Throwable>();
        Thread sender = new Thread(() -> {
            try {
                producer.newMessage().key(key).value(sequenceId).sequenceId(sequenceId).send();
                failure.complete(null);
            } catch (Throwable e) {
                failure.complete(e);
            }
        });
        sender.start();
        Awaitility.await().until(() -> ((ScalableTopicProducer<Long>) producer).queuedDispatchCount() == 1);
        sender.interrupt();
        assertThat(failure).succeedsWithin(10, TimeUnit.SECONDS).isInstanceOf(PulsarClientException.class);
    }

    /** Segment B's connection recovers after the merge: it answers the pending send, which it didn't store. */
    private void verifyExplicitSequenceIds(boolean keyed) throws Exception {
        try (Fixture f = new Fixture(Duration.ofSeconds(30))) {
            Pending pending = f.sendAcrossMerge(keyed);
            // Time for the later send to be stored, if it isn't held.
            f.consumeRest(Duration.ofSeconds(2));
            f.release();
            f.awaitDone(pending.sends());
            f.assertStoredOnce(pending.sends());
        }
    }

    /**
     * The sends of {@link Fixture#sendAcrossMerge} by sequence ID, which is the message's value, and their
     * keys, null without keys. {@code idB} is pending on segment B since before the merge, and the higher
     * {@code idA}, which segment A would have owned, was sent after it.
     */
    private record Pending(Map<Long, CompletableFuture<MessageId>> sends, Map<Long, String> keys,
                           long idB, long idA) {
    }

    private static boolean isSendOf(BaseCommand cmd, long producerId) {
        return cmd.getType() == BaseCommand.Type.SEND && cmd.getSend().getProducerId() == producerId;
    }

    private static boolean isCloseOf(BaseCommand cmd, long producerId) {
        return cmd.getType() == BaseCommand.Type.CLOSE_PRODUCER
                && cmd.getCloseProducer().getProducerId() == producerId;
    }

    /** A 2-segment topic with deduplication, a consumer, and a named producer on a client of its own. */
    private final class Fixture implements AutoCloseable {
        final String topic;
        final Map<Long, Integer> timesStored = new TreeMap<>();
        private final StreamConsumer<Long> consumer;
        private final PulsarClient producerClient;
        private final Producer<Long> producer;
        private final List<FrameControl> controls = new ArrayList<>();

        Fixture(Duration sendTimeout) throws Exception {
            admin.namespaces().setDeduplicationStatus(getNamespace(), true);
            topic = newScalableTopic(2);
            consumer = v5Client.newStreamConsumer(Schema.int64())
                    .topic(topic)
                    .subscriptionName("dedup-merge-sub")
                    .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                    .subscribe();
            producerClient = newV5Client();
            producer = producerClient.newProducer(Schema.int64())
                    .topic(topic)
                    .producerName("dedup-merge-producer")
                    .batchingPolicy(BatchingPolicy.ofDisabled())
                    .sendTimeout(sendTimeout)
                    .create();
        }

        CompletableFuture<MessageId> send(String key, long sequenceId) {
            var message = producer.async().newMessage().value(sequenceId).sequenceId(sequenceId);
            if (key != null) {
                message.key(key);
            }
            return message.send();
        }

        /**
         * Stores one message in each segment, sends another to segment B whose frame is kept from the
         * broker, merges the segments, and sends one that segment A would have got.
         */
        Pending sendAcrossMerge(boolean keyed) throws Exception {
            List<String> segmentKeys = keysPerActiveSegment(topic);
            List<Long> parents = activeSegmentIds(topic);
            // The hash of the ID, too, is in the range of the segment that is to get the message.
            Map<Long, String> keys = new LinkedHashMap<>();
            long[] ids = new long[4];
            long id = 0;
            for (int i = 0; i < ids.length; i++) {
                do {
                    id++;
                } while (!ownsHash(topic, parents.get(i % 2), SegmentRouter.hash(String.valueOf(id))));
                ids[i] = id;
                keys.put(id, keyed ? segmentKeys.get(i % 2) : null);
            }
            Map<Long, CompletableFuture<MessageId>> sends = new LinkedHashMap<>();
            for (int i = 0; i < 2; i++) {
                sends.put(ids[i], send(keys.get(ids[i]), ids[i]));
                sends.get(ids[i]).get(10, TimeUnit.SECONDS);
                assertThat(segmentTopic(topic, parents.get(i)).getMsgInCounter()).isEqualTo(1);
            }
            // The consumer only gets to the merged segment once it has drained both of these.
            consume(2);
            PersistentTopic topicB = segmentTopic(topic, parents.get(0));
            long producerB = topicB.getProducers().values().iterator().next().getProducerId();

            // Everything of B's producer stalls, in both directions.
            holdOutbound(cmd -> isSendOf(cmd, producerB) || isCloseOf(cmd, producerB));
            holdInbound(cmd -> isCloseOf(cmd, producerB));
            sends.put(ids[2], send(keys.get(ids[2]), ids[2]));
            Awaitility.await().until(() -> heldFrames("out SEND") == 1);

            admin.scalableTopics().mergeSegments(topic, parents.get(0), parents.get(1));
            Awaitility.await().until(() -> !((ScalableTopicProducer<Long>) producer).isActive(parents.get(0)));
            assertThat(sends.get(ids[2])).isNotDone();
            assertThat(topicB.getMsgInCounter()).isEqualTo(1);

            sends.put(ids[3], send(keys.get(ids[3]), ids[3]));
            return new Pending(sends, keys, ids[2], ids[3]);
        }

        private void install() throws Exception {
            if (controls.isEmpty()) {
                for (Channel channel : connections(producerClient)) {
                    FrameControl control = new FrameControl();
                    channel.eventLoop().submit(() -> channel.pipeline().addBefore("handler", "control", control))
                            .get(10, TimeUnit.SECONDS);
                    controls.add(control);
                }
            }
        }

        void holdOutbound(Predicate<BaseCommand> hold) throws Exception {
            install();
            controls.forEach(c -> c.holdOutbound = hold);
        }

        void holdInbound(Predicate<BaseCommand> hold) throws Exception {
            install();
            controls.forEach(c -> c.holdInbound = hold);
        }

        long heldFrames(String kind) {
            return controls.stream().flatMap(c -> c.held.stream()).filter(h -> h.kind().equals(kind)).count();
        }

        /** Delivers the held frames, in their order, and holds nothing more. */
        void release() throws Exception {
            for (FrameControl control : controls) {
                control.release();
            }
        }

        /** Consumes until {@code count} different messages have arrived, or none does for a while. */
        void consume(int count) throws Exception {
            Message<Long> msg;
            while (timesStored.size() < count && (msg = consumer.receive(Duration.ofSeconds(10))) != null) {
                record(msg);
            }
        }

        void consumeRest(Duration idle) throws Exception {
            Message<Long> msg;
            while ((msg = consumer.receive(idle)) != null) {
                record(msg);
            }
        }

        private void record(Message<Long> msg) throws Exception {
            timesStored.merge(msg.value(), 1, Integer::sum);
            consumer.acknowledgeCumulative(msg.id());
        }

        void awaitDone(Map<Long, CompletableFuture<MessageId>> sends) throws Exception {
            CompletableFuture.allOf(sends.values().toArray(CompletableFuture[]::new))
                    .handle((v, e) -> null).get(60, TimeUnit.SECONDS);
        }

        void assertStoredOnce(Map<Long, CompletableFuture<MessageId>> sends) throws Exception {
            consume(sends.size());
            consumeRest(Duration.ofSeconds(2));
            assertThat(sends.values()).as("sends").allMatch(send -> !send.isCompletedExceptionally());
            Map<Long, Integer> once = new TreeMap<>();
            sends.keySet().forEach(id -> once.put(id, 1));
            assertThat(timesStored).as("times stored, by sequence ID").isEqualTo(once);
        }

        @Override
        public void close() throws Exception {
            for (FrameControl control : controls) {
                control.discard();
            }
            producer.close();
            consumer.close();
        }
    }
}
