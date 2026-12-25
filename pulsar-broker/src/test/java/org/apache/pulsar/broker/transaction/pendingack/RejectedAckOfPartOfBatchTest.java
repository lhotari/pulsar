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
package org.apache.pulsar.broker.transaction.pendingack;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.transaction.TransactionTestBase;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException.TransactionConflictException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * After a rejected ack in a transaction, the consumer still has the messages. They must be delivered to another
 * consumer when it leaves.
 */
@Test(groups = "broker")
public class RejectedAckOfPartOfBatchTest extends TransactionTestBase {

    @BeforeClass(alwaysRun = true)
    protected void setup() throws Exception {
        setUpBase(1, 1, null, 0);
    }

    @AfterClass(alwaysRun = true)
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @DataProvider
    public static Object[][] types() {
        return new Object[][] {{SubscriptionType.Shared}, {SubscriptionType.Key_Shared}};
    }

    /** The ack of a list is rejected because of its first message, which another transaction has acknowledged. */
    @Test(dataProvider = "types")
    public void testRejectedBecauseOfOtherMessage(SubscriptionType type) throws Exception {
        String topic = newTopic();
        Transaction first = newTransaction();
        Transaction second = newTransaction();
        try (Consumer<String> other = redeliver(topic, type, consumer -> {
            send(topic, "a0", "a1");
            send(topic, "b0", "b1", "b2");
            List<MessageId> ids = receive(consumer, "a0", "a1", "b0", "b1", "b2");
            consumer.acknowledgeAsync(ids.get(0), first).get(10, TimeUnit.SECONDS);
            assertRejected(consumer, List.of(ids.get(0), ids.get(3)), second);
        })) {
            assertThat(receiveAll(other)).containsExactly("a1", "b0", "b1", "b2");
        }
    }

    /** The message was acknowledged without a transaction before the topic was loaded again. */
    @Test(dataProvider = "types")
    public void testRejectedAfterReload(SubscriptionType type) throws Exception {
        String topic = newTopic();
        Transaction transaction = newTransaction();
        try (Consumer<String> other = redeliver(topic, type, consumer -> {
            send(topic, "a0", "a1", "a2");
            send(topic, "b0", "b1");
            List<MessageId> ids = receive(consumer, "a0", "a1", "a2", "b0", "b1");
            consumer.acknowledgeAsync(ids.get(0)).get(10, TimeUnit.SECONDS);
            admin.topics().unload(topic);
            List<MessageId> idsAfterReload = receive(consumer, "a1", "a2", "b0", "b1");
            consumer.acknowledgeAsync(idsAfterReload.get(2)).get(10, TimeUnit.SECONDS);
            assertRejected(consumer, List.of(ids.get(0)), transaction);
        })) {
            assertThat(receiveAll(other)).containsExactly("a1", "a2", "b1");
        }
    }

    /** The messages were skipped. They don't come again, so the consumer must not keep them after the rejected ack. */
    @Test(dataProvider = "types")
    public void testRejectedAfterSkip(SubscriptionType type) throws Exception {
        String topic = newTopic();
        Transaction transaction = newTransaction();
        try (Consumer<String> consumer = subscribe(topic, type)) {
            send(topic, "a0", "a1", "a2");
            List<MessageId> ids = receive(consumer, "a0", "a1", "a2");
            admin.topics().skipAllMessages(topic, "sub");
            assertRejected(consumer, List.of(ids.get(0)), transaction);
            assertUnackedMessages(topic, 0);
        }
    }

    /** The rejected ack already lowered the count, which must not stay too high after the second one. */
    @Test(dataProvider = "types")
    public void testSecondAttemptAfterRejection(SubscriptionType type) throws Exception {
        String topic = newTopic();
        Transaction first = newTransaction();
        Transaction second = newTransaction();
        Transaction third = newTransaction();
        try (Consumer<String> other = redeliver(topic, type, consumer -> {
            send(topic, "a");
            send(topic, "b0", "b1", "b2");
            List<MessageId> ids = receive(consumer, "a", "b0", "b1", "b2");
            consumer.acknowledgeAsync(ids.get(0), first).get(10, TimeUnit.SECONDS);
            assertUnackedMessages(topic, 3);
            assertRejected(consumer, List.of(ids.get(0), ids.get(2)), second);
            consumer.acknowledgeAsync(ids.subList(1, 4), third).get(10, TimeUnit.SECONDS);
            assertUnackedMessages(topic, 0);
            third.commit().get(10, TimeUnit.SECONDS);
            first.commit().get(10, TimeUnit.SECONDS);
        })) {
            assertThat(receiveAll(other)).isEmpty();
        }
    }

    /** The consumer doesn't have to leave to get the messages again. */
    @Test(dataProvider = "types")
    public void testNegativeAckAfterRejection(SubscriptionType type) throws Exception {
        String topic = newTopic();
        Transaction first = newTransaction();
        Transaction second = newTransaction();
        try (Consumer<String> consumer = subscribe(topic, type)) {
            send(topic, "a");
            send(topic, "b0", "b1", "b2");
            List<MessageId> ids = receive(consumer, "a", "b0", "b1", "b2");
            consumer.acknowledgeAsync(ids.get(0), first).get(10, TimeUnit.SECONDS);
            assertRejected(consumer, List.of(ids.get(0), ids.get(2)), second);
            ids.subList(1, 4).forEach(consumer::negativeAcknowledge);
            assertThat(receiveAll(consumer)).containsExactly("b0", "b1", "b2");
            assertUnackedMessages(topic, 3);
        }
    }

    private void assertUnackedMessages(String topic, int expected) {
        Awaitility.await().untilAsserted(() -> assertThat(admin.topics().getStats(topic).getSubscriptions()
                .get("sub").getConsumers().get(0).getUnackedMessages()).isEqualTo(expected));
    }

    private interface Steps {
        void run(Consumer<String> consumer) throws Exception;
    }

    /** Runs the steps with a consumer, and closes it while another one stays. */
    private Consumer<String> redeliver(String topic, SubscriptionType type, Steps steps) throws Exception {
        try (Consumer<String> consumer = subscribe(topic, type)) {
            steps.run(consumer);
            return subscribe(topic, type);
        }
    }

    private static void assertRejected(Consumer<String> consumer, List<MessageId> ids, Transaction transaction) {
        assertThatThrownBy(() -> consumer.acknowledgeAsync(ids, transaction).get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TransactionConflictException.class);
    }

    private void send(String topic, String... values) throws Exception {
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .batchingMaxMessages(100).batchingMaxPublishDelay(1, TimeUnit.MINUTES).create()) {
            for (String value : values) {
                producer.sendAsync(value);
            }
            producer.flush();
        }
    }

    private static List<MessageId> receive(Consumer<String> consumer, String... values) throws Exception {
        List<MessageId> ids = new ArrayList<>();
        for (String value : values) {
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("message " + value).isNotNull();
            assertThat(message.getValue()).isEqualTo(value);
            ids.add(message.getMessageId());
        }
        return ids;
    }

    private static List<String> receiveAll(Consumer<String> consumer) throws Exception {
        List<String> values = new ArrayList<>();
        Message<String> message;
        while ((message = consumer.receive(3, TimeUnit.SECONDS)) != null) {
            values.add(message.getValue());
        }
        return values.stream().sorted().toList();
    }

    private Transaction newTransaction() throws Exception {
        return pulsarClient.newTransaction().withTransactionTimeout(2, TimeUnit.MINUTES).build()
                .get(10, TimeUnit.SECONDS);
    }

    private Consumer<String> subscribe(String topic, SubscriptionType type) throws Exception {
        return pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(type)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .enableBatchIndexAcknowledgment(true)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .isAckReceiptEnabled(true)
                .subscribe();
    }

    private static String newTopic() {
        return "persistent://" + NAMESPACE1 + "/rejected-ack-" + System.nanoTime();
    }
}
