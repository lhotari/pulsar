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
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.PulsarClientException.TopicTerminatedException;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.api.v5.config.BatchingPolicy;
import org.apache.pulsar.client.api.v5.config.MemorySize;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A send that finds its target segment gone waits for the next layout and retries. While it waits,
 * the per-segment producer that is gone must stay where it is: dropping it would have every send
 * routed to the segment in the meantime create a new v4 producer on a terminated topic, thousands
 * of them a second under load. Once the producer or its client is closing, no layout is coming and
 * the sends fail instead of waiting for one.
 */
public class V5ProducerSegmentGoneTest extends V5ClientBaseTest {

    /** Sends per burst; a burst is followed by a millisecond pause, a pace the broker keeps up with. */
    private static final int BURST = 20;

    /** The sends must keep flowing while a segment is sealed, so the limit must not block the sender. */
    private PulsarClient newClient() throws Exception {
        return track(PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .memoryLimit(MemorySize.ofBytes(256 * 1024 * 1024))
                .build());
    }

    private ScalableTopicProducer<byte[]> newProducer(PulsarClient client, String topic) throws Exception {
        return (ScalableTopicProducer<byte[]>) track(client.newProducer(Schema.bytes())
                .topic(topic)
                .batchingPolicy(BatchingPolicy.ofDisabled())
                .create());
    }

    /** The sends a {@link #startSender sender} thread has issued and what became of them. */
    private static final class Sends {
        final List<CompletableFuture<MessageId>> futures = new ArrayList<>();
        final AtomicInteger issued = new AtomicInteger();
        final AtomicInteger completed = new AtomicInteger();
        final AtomicInteger failed = new AtomicInteger();
        final Set<Long> segmentsAcked = ConcurrentHashMap.newKeySet();
        final AtomicBoolean pause = new AtomicBoolean();
        final AtomicBoolean stop = new AtomicBoolean();

        boolean drained() {
            return completed.get() == issued.get();
        }
    }

    /** Send paced bursts, pausing on request, until told to stop. */
    private static Thread startSender(Producer<byte[]> producer, Sends sends) {
        byte[] payload = new byte[1024];
        Thread sender = new Thread(() -> {
            while (!sends.stop.get()) {
                if (!sends.pause.get()) {
                    for (int i = 0; i < BURST; i++) {
                        CompletableFuture<MessageId> future = producer.async().newMessage().value(payload).send();
                        future.whenComplete((id, ex) -> {
                            if (ex == null) {
                                sends.segmentsAcked.add(((MessageIdV5) id).segmentId());
                            } else {
                                sends.failed.incrementAndGet();
                            }
                            sends.completed.incrementAndGet();
                        });
                        sends.futures.add(future);
                        sends.issued.incrementAndGet();
                    }
                }
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
            }
        }, "sender");
        sender.start();
        return sender;
    }

    /** Stop the sender whatever state a test left it in, so that a failing test does not leak it. */
    private static void stopSender(Thread sender, Sends sends) throws InterruptedException {
        sends.stop.set(true);
        sender.join(TimeUnit.SECONDS.toMillis(10));
        if (sender.isAlive()) {
            // Blocked in a send: on the memory limit, or on whatever the failed test left hanging.
            sender.interrupt();
            sender.join(TimeUnit.SECONDS.toMillis(10));
        }
    }

    private static CompletableFuture<Void> allSettled(Sends sends) {
        return CompletableFuture.allOf(sends.futures.toArray(new CompletableFuture[0]))
                .exceptionally(__ -> null);
    }

    private long singleActiveSegmentId(String topic) throws Exception {
        for (var segment : admin.scalableTopics().getMetadata(topic).getSegments().values()) {
            if (segment.isActive()) {
                return segment.getSegmentId();
            }
        }
        throw new AssertionError("no active segment for " + topic);
    }

    private String segmentTopic(String topic, long segmentId) throws Exception {
        var segment = admin.scalableTopics().getMetadata(topic).getSegments().get(segmentId);
        HashRange range = HashRange.of(segment.getHashRange().getStart(), segment.getHashRange().getEnd());
        return SegmentTopicName.fromParent(TopicName.get(topic), range, segmentId).toString();
    }

    @Test
    public void aSealedSegmentGetsNoNewProducerForTheSendsThatFindItGone() throws Exception {
        PulsarClient client = newClient();
        String topic = newScalableTopic(1);
        long segmentId = singleActiveSegmentId(topic);
        ScalableTopicProducer<byte[]> producer = (ScalableTopicProducer<byte[]>) track(
                client.newProducer(Schema.bytes())
                        .topic(topic)
                        .batchingPolicy(BatchingPolicy.ofDisabled())
                        .sendTimeout(Duration.ofSeconds(5))
                        .create());

        Sends sends = new Sends();
        Thread sender = startSender(producer, sends);
        try {
            Awaitility.await().until(() -> sends.segmentsAcked.contains(segmentId));
            // Terminate the segment topic underneath the layout: the state a split leaves the
            // producer in until the DAG watch delivers the new layout, held here until the sends'
            // retry budget or deadline expires. Terminated while quiet, so no write fails on the closing
            // ledger and fences the topic instead; then the sends flow again, and on past the first
            // failure.
            sends.pause.set(true);
            Awaitility.await().until(sends::drained);
            admin.scalableTopics().terminateSegment(segmentTopic(topic, segmentId));
            sends.pause.set(false);
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> sends.failed.get() > 0);
            int issuedAtFirstFailure = sends.issued.get();
            Awaitility.await().until(() -> sends.issued.get() > issuedAtFirstFailure + 10 * BURST);
        } finally {
            stopSender(sender, sends);
        }
        allSettled(sends).get(60, TimeUnit.SECONDS);

        // Sends that found the segment gone failed on their one producer: none created another.
        assertEquals(producer.segmentProducersCreated.get(), 1);
    }

    @DataProvider
    public static Object[] accessModes() {
        return ProducerAccessMode.values();
    }

    /** The V5 producer recognizes a gone segment by the type of the failure, so it must not get lost on the way. */
    @Test(dataProvider = "accessModes")
    public void aProducerThatAttachesToASealedSegmentFailsWithTopicTerminated(ProducerAccessMode accessMode)
            throws Exception {
        PulsarClient client = newClient();
        String topic = newScalableTopic(1);
        String segmentTopic = segmentTopic(topic, singleActiveSegmentId(topic));
        admin.scalableTopics().terminateSegment(segmentTopic);

        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setTopicName(segmentTopic);
        conf.setAccessMode(accessMode);
        var creation = ((PulsarClientV5) client).v4Client().createSegmentProducerAsync(conf,
                org.apache.pulsar.client.api.Schema.BYTES);
        assertThat(creation).failsWithin(20, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .isExactlyInstanceOf(TopicTerminatedException.class);
    }

    @DataProvider
    public static Object[][] producerConfigurations() {
        return new Object[][]{{"producer", 100L}, {"producer", null}, {null, 100L}, {null, null}};
    }

    /**
     * An earlier layout that arrives out of order closes the producer of a live segment. The one created again must
     * not use the same sequence IDs: the segment would drop its messages as duplicates, while the sends succeed.
     */
    @Test(dataProvider = "producerConfigurations")
    public void anEarlierLayoutDoesNotLoseMessages(String name, Long initialSequenceId) throws Exception {
        admin.namespaces().setDeduplicationStatus(getNamespace(), true);
        String topic = newScalableTopic(1);
        PulsarClient client = newClient();
        var consumer = track(v5Client.newQueueConsumer(Schema.string())
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe());
        var builder = client.newProducer(Schema.string()).topic(topic);
        if (name != null) {
            builder.producerName(name);
        }
        if (initialSequenceId != null) {
            builder.initialSequenceId(initialSequenceId);
        }
        var producer = (ScalableTopicProducer<String>) track(builder.create());
        long parent = singleActiveSegmentId(topic);
        ClientSegmentLayout before = currentLayout(client, topic);
        admin.scalableTopics().splitSegment(topic, parent);
        ClientSegmentLayout after = currentLayout(client, topic);
        assertThat(after.epoch()).isGreaterThan(before.epoch());

        Set<String> values = new TreeSet<>();
        Awaitility.await().until(() -> {
            String value = "before " + values.size();
            values.add(value);
            return ((MessageIdV5) producer.newMessage().key("key").value(value).send()).segmentId() != parent;
        });
        producer.onLayoutChange(before, after);
        producer.onLayoutChange(after, before);
        int created = producer.segmentProducersCreated.get();
        for (int i = 0; i < 3; i++) {
            values.add("after " + i);
            producer.newMessage().key("key").value("after " + i).send();
        }
        assertThat(producer.segmentProducersCreated.get()).as("created again").isGreaterThan(created);

        Set<String> received = new TreeSet<>();
        Message<String> msg;
        while ((msg = consumer.receive(Duration.ofSeconds(received.size() < values.size() ? 10 : 1))) != null) {
            received.add(msg.value());
            consumer.acknowledge(msg.id());
        }
        assertThat(received).isEqualTo(values);
    }

    @DataProvider
    public static Object[][] usedSequenceIds() {
        // The broker's last sequence ID is 102.
        return new Object[][]{{null, 101}, {100L, 103}, {102L, 103}, {200L, 201}};
    }

    /** A producer that is created again goes on above what was used and what the broker knows, a new one doesn't. */
    @Test(dataProvider = "usedSequenceIds")
    public void aProducerCreatedAgainGoesOnAboveAllUsedSequenceIds(Long used, long expected) throws Exception {
        admin.namespaces().setDeduplicationStatus(getNamespace(), true);
        String topic = newScalableTopic(1);
        var v4Client = ((PulsarClientV5) newClient()).v4Client();
        var conf = new ProducerConfigurationData();
        conf.setTopicName(segmentTopic(topic, singleActiveSegmentId(topic)));
        conf.setProducerName("producer");
        conf.setInitialSequenceId(100L);
        try (var first = v4Client.createSegmentProducerAsync(conf, org.apache.pulsar.client.api.Schema.BYTES).get()) {
            first.send(new byte[1]);
            first.send(new byte[1]);
            assertThat(first.getLastSequenceId()).isEqualTo(102);
        }
        conf.setResumeAfterSequenceId(used);
        try (var again = v4Client.createSegmentProducerAsync(conf, org.apache.pulsar.client.api.Schema.BYTES).get()) {
            again.send(new byte[1]);
            assertThat(((ProducerImpl<?>) again).getLastUsedSequenceId()).isEqualTo(expected);
        }
    }

    /** Its first layout has a lower epoch than the last one of the deleted topic, and the same segment ID. */
    @Test
    public void aProducerGoesOnWhenItsTopicIsDeletedAndCreatedAgain() throws Exception {
        String topic = newScalableTopic(1);
        PulsarClient client = newClient();
        ScalableTopicProducer<byte[]> producer = newProducer(client, topic);
        long parent = singleActiveSegmentId(topic);
        producer.newMessage().value(new byte[1]).send();
        admin.scalableTopics().splitSegment(topic, parent);
        Awaitility.await().until(() -> ((MessageIdV5) producer.newMessage().value(new byte[1]).send())
                .segmentId() != parent);

        admin.scalableTopics().deleteScalableTopic(topic, true);
        admin.scalableTopics().createScalableTopic(topic, 1);
        Awaitility.await().ignoreExceptions().untilAsserted(() ->
                assertThat(producer.async().newMessage().value(new byte[1]).send())
                        .succeedsWithin(5, TimeUnit.SECONDS)
                        .satisfies(id -> assertThat(((MessageIdV5) id).segmentId()).isEqualTo(parent)));
    }

    private static ClientSegmentLayout currentLayout(PulsarClient client, String topic) throws Exception {
        try (DagWatchClient watch = new DagWatchClient(((PulsarClientV5) client).v4Client(), TopicName.get(topic))) {
            return watch.start().get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    public void closingTheClientFailsTheSendsWaitingForTheLayout() throws Exception {
        PulsarClient client = newClient();
        String topic = newScalableTopic(1);
        long segmentId = singleActiveSegmentId(topic);
        ScalableTopicProducer<byte[]> producer = newProducer(client, topic);

        Sends sends = new Sends();
        Thread sender = startSender(producer, sends);
        try {
            Awaitility.await().until(() -> sends.segmentsAcked.contains(segmentId));
            // Terminate the segment topic underneath the layout, while quiet (see above). The sends
            // that fail on it wait for a layout that never comes, and the ones after them are held
            // behind them: none of them is in flight on a v4 producer that closing the client would
            // fail.
            sends.pause.set(true);
            Awaitility.await().until(sends::drained);
            admin.scalableTopics().terminateSegment(segmentTopic(topic, segmentId));
            sends.pause.set(false);
            Awaitility.await().until(() -> producer.waitingSendCount() > 0);
            sends.pause.set(true);
            Awaitility.await().until(() -> producer.inFlightSendCount() == 0);
            assertEquals(sends.failed.get(), 0, "the sends must still be waiting for the layout");
            client.close();
        } finally {
            stopSender(sender, sends);
        }

        // Closing the client fails them right away, well before their retry budget would run out.
        allSettled(sends).get(2, TimeUnit.SECONDS);
        assertTrue(sends.failed.get() > 0, "expected the waiting sends to fail");
        assertEquals(((PulsarClientV5) client).v4Client().getMemoryLimitController().currentUsage(), 0,
                "the failed sends must give their memory back");
    }

    @Test
    public void closingTheClientWhileSendsAreInFlightFailsThemWithoutRecreatingProducers() throws Exception {
        PulsarClient client = newClient();
        String topic = newScalableTopic(2);
        ScalableTopicProducer<byte[]> producer = newProducer(client, topic);

        Sends sends = new Sends();
        Thread sender = startSender(producer, sends);
        int created;
        try {
            Awaitility.await().until(() -> sends.segmentsAcked.size() == 2);
            created = producer.segmentProducersCreated.get();
            // Closing the client fails the sends its v4 producers hold; the sender keeps sending
            // meanwhile.
            client.close();
            int issuedAtClose = sends.issued.get();
            Awaitility.await().until(() -> sends.issued.get() > issuedAtClose + 10 * BURST);
        } finally {
            stopSender(sender, sends);
        }

        // Every send is over right away: nothing waits for a layout that is never coming.
        allSettled(sends).get(10, TimeUnit.SECONDS);
        assertTrue(sends.futures.stream().anyMatch(CompletableFuture::isCompletedExceptionally),
                "expected the sends in flight at close to fail");
        assertEquals(producer.segmentProducersCreated.get(), created,
                "no segment producer may be created once the client is closing");
    }
}
