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
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.transaction.TransactionTestBase;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Producer;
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
 * A transaction acknowledges the first messages of a batch cumulatively and ends. An ack without a transaction must
 * then acknowledge only its own messages, and not the ones of an aborted transaction.
 */
@Test(groups = "broker")
public class CumulativeAckOfAbortedTransactionTest extends TransactionTestBase {

    @BeforeClass(alwaysRun = true)
    protected void setup() throws Exception {
        setUpBase(1, 1, null, 0);
    }

    @AfterClass(alwaysRun = true)
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @DataProvider
    public static Object[][] acks() {
        List<Object[]> cases = new ArrayList<>();
        for (boolean batchIndexAcks : new boolean[] {true, false}) {
            for (boolean commit : new boolean[] {true, false}) {
                for (boolean endBeforeAck : new boolean[] {true, false}) {
                    cases.add(new Object[] {batchIndexAcks, commit, endBeforeAck});
                }
            }
        }
        return cases.toArray(Object[][]::new);
    }

    @Test(dataProvider = "acks")
    public void testIndividualAckOfLastMessage(boolean batchIndexAcks, boolean commit, boolean endBeforeAck)
            throws Exception {
        String topic = newTopic();
        Transaction transaction = newTransaction();
        try (Consumer<String> consumer = subscribe(topic, batchIndexAcks)) {
            sendBatch(topic);
            List<Message<String>> messages = receive(consumer, 3);
            consumer.acknowledgeCumulativeAsync(messages.get(1).getMessageId(), transaction).get(10, TimeUnit.SECONDS);
            if (endBeforeAck) {
                end(transaction, commit);
            }
            consumer.acknowledgeAsync(messages.get(2).getMessageId()).get(10, TimeUnit.SECONDS);
            if (!endBeforeAck) {
                end(transaction, commit);
            }
        }
        List<String> expected = new ArrayList<>();
        if (!commit) {
            expected.addAll(List.of("0", "1"));
        }
        if (!batchIndexAcks) {
            // The client sends an ack without batch indexes only when it has the acks of the whole batch
            expected.add("2");
        }
        assertThat(receiveAll(topic)).isEqualTo(expected);
    }

    /** Without batch index acks, the client sends nothing for the list, and the ack must not wait for a receipt. */
    @Test(dataProvider = "batchIndexAcks")
    public void testListAckOfLastMessageAfterCommit(boolean batchIndexAcks) throws Exception {
        String topic = newTopic();
        Transaction transaction = newTransaction();
        try (Consumer<String> consumer = subscribe(topic, batchIndexAcks)) {
            sendBatch(topic);
            List<Message<String>> messages = receive(consumer, 3);
            consumer.acknowledgeCumulativeAsync(messages.get(1).getMessageId(), transaction).get(10, TimeUnit.SECONDS);
            end(transaction, true);
            consumer.acknowledgeAsync(List.of(messages.get(2).getMessageId())).get(10, TimeUnit.SECONDS);
        }
        assertThat(receiveAll(topic)).isEqualTo(batchIndexAcks ? List.of() : List.of("2"));
    }

    /** The ack of a message in the middle of the batch must not include the message of the aborted transaction. */
    @Test(dataProvider = "batchIndexAcks")
    public void testIndividualAckOfSecondMessageAfterAbort(boolean batchIndexAcks) throws Exception {
        String topic = newTopic();
        Transaction transaction = newTransaction();
        try (Consumer<String> consumer = subscribe(topic, batchIndexAcks)) {
            sendBatch(topic);
            List<Message<String>> messages = receive(consumer, 3);
            consumer.acknowledgeCumulativeAsync(messages.get(0).getMessageId(), transaction).get(10, TimeUnit.SECONDS);
            end(transaction, false);
            consumer.acknowledgeAsync(messages.get(1).getMessageId()).get(10, TimeUnit.SECONDS);
        }
        assertThat(receiveAll(topic)).isEqualTo(batchIndexAcks ? List.of("0", "2") : List.of("0", "1", "2"));
    }

    /** A late cumulative ack of a message below the last ones, which the client doesn't send. */
    @Test
    public void testLowerCumulativeAckAfterCommit() throws Exception {
        String topic = newTopic();
        Transaction transaction = newTransaction();
        try (Consumer<String> consumer = subscribe(topic, true)) {
            sendBatch(topic);
            List<MessageId> ids = receive(consumer, 3).stream().map(Message::getMessageId).toList();
            consumer.acknowledgeCumulativeAsync(ids.get(1)).get(10, TimeUnit.SECONDS);
            // The next flush sends the ack above: the lower one must not find it waiting
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> isAcknowledgedInCursor(topic, ids.get(1)));
            consumer.acknowledgeCumulativeAsync(ids.get(2), transaction).get(10, TimeUnit.SECONDS);
            end(transaction, true);
            consumer.acknowledgeCumulativeAsync(ids.get(0)).get(10, TimeUnit.SECONDS);
        }
        assertThat(receiveAll(topic)).isEmpty();
    }

    private boolean isAcknowledgedInCursor(String topic, MessageId messageId) throws Exception {
        MessageIdAdv id = (MessageIdAdv) messageId;
        PersistentSubscription subscription = (PersistentSubscription) getPulsarServiceList().get(0).getBrokerService()
                .getTopic(topic, false).get().orElseThrow().getSubscription("sub");
        long[] ackSet = subscription.getCursor()
                .getDeletedBatchIndexesAsLongArray(PositionFactory.create(id.getLedgerId(), id.getEntryId()));
        return ackSet != null && !BitSet.valueOf(ackSet).get(id.getBatchIndex());
    }

    @DataProvider
    public static Object[][] batchIndexAcks() {
        return new Object[][] {{true}, {false}};
    }

    /** The broker has left out the last message, and the application acknowledges less than the transaction did. */
    @Test(dataProvider = "batchIndexAcks")
    public void testCumulativeAckOfPartialDeliveryAfterAbort(boolean batchIndexAcks) throws Exception {
        String topic = newTopic();
        try (Consumer<String> consumer = subscribe(topic, true)) {
            sendBatch(topic);
            consumer.acknowledgeAsync(receive(consumer, 3).get(2).getMessageId()).get(10, TimeUnit.SECONDS);
        }
        try (Consumer<String> consumer = subscribe(topic, batchIndexAcks)) {
            List<Message<String>> messages = receive(consumer, 2);
            assertThat(messages).extracting(Message::getValue).containsExactly("0", "1");
            Transaction transaction = newTransaction();
            consumer.acknowledgeCumulativeAsync(messages.get(1).getMessageId(), transaction).get(10, TimeUnit.SECONDS);
            end(transaction, false);
            consumer.acknowledgeCumulativeAsync(messages.get(0).getMessageId()).get(10, TimeUnit.SECONDS);
        }
        assertThat(receiveAll(topic)).isEqualTo(batchIndexAcks ? List.of("1") : List.of("0", "1"));
    }

    /** Usually the application acknowledges cumulatively again, which finishes the batch. */
    @Test(dataProvider = "batchIndexAcks")
    public void testCumulativeAckFinishesBatch(boolean batchIndexAcks) throws Exception {
        String topic = newTopic();
        Transaction transaction = newTransaction();
        try (Consumer<String> consumer = subscribe(topic, batchIndexAcks)) {
            sendBatch(topic);
            List<Message<String>> messages = receive(consumer, 3);
            consumer.acknowledgeCumulativeAsync(messages.get(1).getMessageId(), transaction).get(10, TimeUnit.SECONDS);
            end(transaction, true);
            consumer.acknowledgeCumulativeAsync(messages.get(2).getMessageId()).get(10, TimeUnit.SECONDS);
        }
        assertThat(receiveAll(topic)).isEmpty();
    }

    private static void end(Transaction transaction, boolean commit) throws Exception {
        (commit ? transaction.commit() : transaction.abort()).get(10, TimeUnit.SECONDS);
    }

    private Transaction newTransaction() throws Exception {
        return pulsarClient.newTransaction().withTransactionTimeout(2, TimeUnit.MINUTES).build()
                .get(10, TimeUnit.SECONDS);
    }

    private void sendBatch(String topic) throws Exception {
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).batchingMaxMessages(3)
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES).create()) {
            List<CompletableFuture<MessageId>> ids = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                ids.add(producer.sendAsync(String.valueOf(i)));
            }
            producer.flush();
            assertThat(ids).extracting(id -> ((MessageIdAdv) id.join()).getEntryId()).as("entries of the batch")
                    .containsOnly(((MessageIdAdv) ids.get(0).join()).getEntryId());
            assertThat(ids).extracting(id -> ((MessageIdAdv) id.join()).getBatchIndex()).containsExactly(0, 1, 2);
        }
    }

    private static List<Message<String>> receive(Consumer<String> consumer, int count) throws Exception {
        List<Message<String>> messages = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("message %s", i).isNotNull();
            messages.add(message);
        }
        return messages;
    }

    private List<String> receiveAll(String topic) throws Exception {
        List<String> values = new ArrayList<>();
        try (Consumer<String> consumer = subscribe(topic, true)) {
            Message<String> message;
            while ((message = consumer.receive(2, TimeUnit.SECONDS)) != null) {
                values.add(message.getValue());
            }
        }
        return values;
    }

    private Consumer<String> subscribe(String topic, boolean batchIndexAcks) throws Exception {
        return pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Failover)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .enableBatchIndexAcknowledgment(batchIndexAcks)
                .isAckReceiptEnabled(true)
                .subscribe();
    }

    private static String newTopic() {
        return "persistent://" + NAMESPACE1 + "/cumulative-ack-" + System.nanoTime();
    }
}
