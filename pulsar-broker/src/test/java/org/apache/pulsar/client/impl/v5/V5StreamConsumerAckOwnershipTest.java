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

import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.StreamConsumerBuilder;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.stats.PositionInPendingAckStats;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A cumulative ack must not acknowledge messages that the application hasn't received on a segment that it shares, or
 * has shared, with another consumer of the group by entry-bucket.
 */
public class V5StreamConsumerAckOwnershipTest extends V5ClientBaseTest {

    private static final String SUBSCRIPTION = "ack-ownership-sub";

    /** A message with a delivery delay is delivered after messages with a higher position. */
    @Test(timeOut = 120_000)
    public void ackOnASharedSegmentExcludesADelayedMessageDeliveredLater() throws Exception {
        String topic = newUnscaledTopic();
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create();
        @Cleanup
        StreamConsumer<String> a = consumer().topic(topic).subscribe();
        @Cleanup
        StreamConsumer<String> b = consumer().topic(topic).subscribe();
        awaitSubscription(topic, SubType.Key_Shared, 2);
        String key = findKey(producer, a, b);

        CountDownLatch delayedDelivered = new CountDownLatch(1);
        ((ScalableStreamConsumer<String>) a).beforeEnqueueHook = msg -> {
            if ("delayed".equals(msg.value())) {
                delayedDelivered.countDown();
            }
        };
        MessageId delayed = producer.newMessage().key(key).value("delayed").deliverAfter(Duration.ofSeconds(3)).send();
        MessageId immediate = producer.newMessage().key(key).value("immediate").send();
        assertTrue(position(delayed).compareTo(position(immediate)) < 0);

        Message<String> received = a.receive(Duration.ofSeconds(10));
        assertNotNull(received);
        assertEquals(received.value(), "immediate");
        // The delayed message reaches the consumer while the application processes the other one.
        assertTrue(delayedDelivered.await(30, TimeUnit.SECONDS), "the delayed message must be delivered");
        assertFalse(isAcked(topic, delayed), "nothing has been acknowledged yet");
        a.acknowledgeCumulative(received.id());

        awaitAcked(topic, immediate);
        assertFalse(isAcked(topic, delayed), "a message that the application hasn't received was acknowledged");
    }

    /**
     * Consumer A shares a topic's segment with B, and holds a message of another topic whose vector names A's last
     * position on the segment. When B leaves with an earlier message unacked, A gets the whole segment, Exclusive.
     */
    @Test(timeOut = 120_000)
    public void positionOfASharedSegmentIsNotAckedCumulativelyOnceItIsExclusive() throws Exception {
        String sharedTopic = newUnscaledTopic();
        String otherTopic = newUnscaledTopic();
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(sharedTopic).create();
        @Cleanup
        Producer<String> otherProducer = v5Client.newProducer(Schema.string()).topic(otherTopic).create();
        @Cleanup
        StreamConsumer<String> a = consumer().namespace(getNamespace()).subscribe();
        StreamConsumer<String> b = track(consumer().topic(sharedTopic).subscribe());
        awaitSubscription(sharedTopic, SubType.Key_Shared, 2);
        String keyOfA = findKey(producer, a, b);
        String keyOfB = findKey(producer, b, a);

        MessageId messageOfB = producer.newMessage().key(keyOfB).value("of-b").send();
        assertEquals(receive(b).value(), "of-b");
        MessageId messageOfA = producer.newMessage().key(keyOfA).value("of-a").send();
        Message<String> receivedByA = receive(a);
        assertEquals(receivedByA.value(), "of-a");
        MessageId other = otherProducer.newMessage().value("other").send();
        Message<String> held = receive(a);
        assertEquals(held.value(), "other");
        assertTrue(((MessageIdV5) held.id()).multiTopicVector().values().stream()
                        .anyMatch(segments -> segments.containsValue(((MessageIdV5) receivedByA.id()).v4MessageId())),
                "the held message's vector must name the position on the shared segment");
        a.acknowledgeCumulative(receivedByA.id());
        awaitAcked(sharedTopic, messageOfA);

        b.close();
        awaitSubscription(sharedTopic, SubType.Exclusive, 1);
        assertFalse(isAcked(sharedTopic, messageOfB), "B left without having acked its message");
        a.acknowledgeCumulative(held.id());
        awaitAcked(otherTopic, other);

        // The acks of one fan-out are issued together, so the shared segment's would follow within moments.
        Awaitility.await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertFalse(isAcked(sharedTopic, messageOfB),
                        "a message that B didn't ack and A didn't receive was acknowledged"));
    }

    /**
     * A message that was delivered twice is acked in two transactions. The second one must not commit. If the first one
     * is aborted, the message is redelivered and a third one can ack it. If it commits, the message doesn't keep the
     * third one from committing its acks of later messages.
     */
    @Test(timeOut = 120_000, dataProvider = "firstTransactionCommits")
    public void transactionCanCommitAfterAConflictOfAnotherOne(boolean firstTransactionCommits) throws Exception {
        PulsarClient client = track(PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(2)).build())
                .build());
        String topic = newUnscaledTopic();
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create();
        @Cleanup
        StreamConsumer<String> a = consumer(client).topic(topic).subscribe();
        @Cleanup
        StreamConsumer<String> b = consumer(client).topic(topic).subscribe();
        awaitSubscription(topic, SubType.Key_Shared, 2);
        String key = findKey(producer, a, b);

        MessageId id = producer.newMessage().key(key).value("message").send();
        Message<String> first = receive(a);
        assertEquals(first.value(), "message");
        // The other consumer has nothing unacked, and the owners of the buckets don't change.
        subscription(topic).getConsumers()
                .forEach(consumer -> consumer.redeliverUnacknowledgedMessages(DEFAULT_CONSUMER_EPOCH));
        Message<String> second = receive(a);
        assertEquals(second.value(), "message", "the message must be redelivered");

        Transaction owner = client.newTransaction();
        a.acknowledgeCumulative(first.id(), owner);
        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertEquals(
                subscription(topic).checkPositionInPendingAckState(position(id), null).state,
                PositionInPendingAckStats.State.PendingAck));
        Transaction conflicting = client.newTransaction();
        a.acknowledgeCumulative(second.id(), conflicting);
        expectThrows(PulsarClientException.TransactionConflictException.class, conflicting::commit);

        assertNull(a.receive(Duration.ofSeconds(1)), "the message is still acked in the first transaction");
        MessageId next = id;
        if (firstTransactionCommits) {
            owner.commit();
            awaitAcked(topic, id);
            next = producer.newMessage().key(key).value("later").send();
        } else {
            owner.abort();
        }
        Message<String> received = receive(a);
        assertEquals(received.value(), firstTransactionCommits ? "later" : "message");
        assertFalse(isAcked(topic, next));
        Transaction last = client.newTransaction();
        a.acknowledgeCumulative(received.id(), last);
        last.commit();
        awaitAcked(topic, next);
    }

    @DataProvider
    public Object[][] firstTransactionCommits() {
        return new Object[][]{{false}, {true}};
    }

    private StreamConsumerBuilder<String> consumer() throws Exception {
        return consumer(v5Client);
    }

    private static StreamConsumerBuilder<String> consumer(PulsarClient client) throws Exception {
        return client.newStreamConsumer(Schema.string())
                .subscriptionName(SUBSCRIPTION)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .acknowledgmentGroupTime(Duration.ZERO);
    }

    /** A one-segment topic, served to several consumers by entry-bucket instead of being split. */
    private String newUnscaledTopic() throws Exception {
        String topic = newScalableTopic(1);
        admin.scalableTopics().setAutoScalePolicy(topic, AutoScalePolicyOverride.builder().enabled(false).build());
        return topic;
    }

    /** Find a key that {@code owner} receives, acking everything sent for it. */
    private static String findKey(Producer<String> producer, StreamConsumer<String> owner,
                                  StreamConsumer<String> other) throws Exception {
        Set<String> tried = new HashSet<>();
        for (int i = 0; i < 64; i++) {
            String key = "key-" + i;
            tried.add(key);
            producer.newMessage().key(key).value("probe").send();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (System.nanoTime() < deadline) {
                Message<String> msg = owner.receive(Duration.ofMillis(100));
                if (msg != null) {
                    owner.acknowledgeCumulative(msg.id());
                    return key;
                }
                msg = other.receive(Duration.ofMillis(100));
                if (msg != null) {
                    other.acknowledgeCumulative(msg.id());
                    break;
                }
            }
        }
        throw new AssertionError("the consumer owns none of the keys " + tried);
    }

    private static Message<String> receive(StreamConsumer<String> consumer) throws Exception {
        Message<String> msg = consumer.receive(Duration.ofSeconds(20));
        assertNotNull(msg, "a message must be delivered");
        return msg;
    }

    private void awaitSubscription(String topic, SubType type, int consumers) {
        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            PersistentSubscription subscription = subscription(topic);
            assertNotNull(subscription);
            assertEquals(subscription.getType(), type);
            assertEquals(subscription.getConsumers().size(), consumers);
        });
    }

    private void awaitAcked(String topic, MessageId id) {
        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertTrue(isAcked(topic, id)));
    }

    private boolean isAcked(String topic, MessageId id) throws Exception {
        return subscription(topic).getCursor().isMessageDeleted(position(id));
    }

    private PersistentSubscription subscription(String topic) throws Exception {
        String segment = admin.scalableTopics().getStats(topic).getLayout().getSegments().values().iterator().next()
                .getName();
        return (PersistentSubscription) getTopicReference(segment).orElseThrow().getSubscription(SUBSCRIPTION);
    }

    private static Position position(MessageId id) {
        MessageIdAdv v4Id = (MessageIdAdv) ((MessageIdV5) id).v4MessageId();
        return PositionFactory.create(v4Id.getLedgerId(), v4Id.getEntryId());
    }
}
