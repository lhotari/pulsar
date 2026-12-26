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
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.TransactionTestBase;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Acknowledges a list of messages in a transaction with one request, and loads the topic again before the transaction
 * ends. The request of the Java client has one position for each message, so several ones for a batch.
 */
@Test(groups = "broker")
public class PendingAckOfMessageListTest extends TransactionTestBase {

    private static final String SUB = "sub";

    @BeforeClass(alwaysRun = true)
    public void setup() throws Exception {
        conf.setAcknowledgmentAtBatchIndexLevelEnabled(true);
        setUpBase(1, 1, NAMESPACE1 + "/unused", 0);
    }

    @AfterClass(alwaysRun = true)
    protected void cleanup() {
        super.internalCleanup();
    }

    @DataProvider
    public Object[][] batches() {
        return new Object[][] {
                {1, true}, {1, false}, {2, true}, {2, false}, {3, true}, {3, false},
                // More than one and two words of the ack set
                {65, true}, {65, false}, {130, true}, {130, false}};
    }

    @Test(dataProvider = "batches", timeOut = 60_000)
    public void testWholeBatches(int batchSize, boolean commit) throws Exception {
        testAckOfList(batchSize, commit, value -> true);
    }

    @Test(dataProvider = "batches", timeOut = 60_000)
    public void testAllButTheLastMessageOfOneBatch(int batchSize, boolean commit) throws Exception {
        testAckOfList(batchSize, commit, value -> !value.equals("1-" + (batchSize - 1)));
    }

    private void testAckOfList(int batchSize, boolean commit, Predicate<String> acknowledged) throws Exception {
        String topic = newTopic(batchSize, 3);
        Transaction txn = pulsarClient.newTransaction().withTransactionTimeout(1, TimeUnit.MINUTES).build().get();
        List<String> all = new ArrayList<>();
        try (Consumer<String> consumer = subscribe(topic)) {
            List<Message<String>> messages = receiveAll(consumer);
            all.addAll(messages.stream().map(Message::getValue).toList());
            assertThat(all).hasSize(3 * batchSize);
            List<MessageId> ids = messages.stream().filter(message -> acknowledged.test(message.getValue()))
                    .map(Message::getMessageId).toList();
            consumer.acknowledgeAsync(ids, txn).get(10, TimeUnit.SECONDS);
        }
        List<String> rest = all.stream().filter(acknowledged.negate()).toList();

        admin.topics().unload(topic);

        assertThat(receive(topic)).as("delivered while the transaction is open").isEqualTo(rest);
        if (commit) {
            txn.commit().get(10, TimeUnit.SECONDS);
        } else {
            txn.abort().get(10, TimeUnit.SECONDS);
        }
        assertThat(receive(topic)).as("delivered after the end").isEqualTo(commit ? rest : all);
        admin.topics().unload(topic);
        assertThat(receive(topic)).as("delivered after the end and a reload").isEqualTo(commit ? rest : all);
    }

    /** Two transactions acknowledge messages of the same batches. One commits and the other one aborts. */
    @Test(timeOut = 60_000)
    public void testTwoTransactionsShareBatches() throws Exception {
        String topic = newTopic(3, 2);
        Transaction committed = pulsarClient.newTransaction().withTransactionTimeout(1, TimeUnit.MINUTES).build().get();
        Transaction aborted = pulsarClient.newTransaction().withTransactionTimeout(1, TimeUnit.MINUTES).build().get();
        try (Consumer<String> consumer = subscribe(topic)) {
            List<MessageId> ids = receiveAll(consumer).stream().map(Message::getMessageId).toList();
            consumer.acknowledgeAsync(List.of(ids.get(0), ids.get(3)), committed).get(10, TimeUnit.SECONDS);
            consumer.acknowledgeAsync(List.of(ids.get(1), ids.get(4), ids.get(5)), aborted).get(10, TimeUnit.SECONDS);
        }

        admin.topics().unload(topic);

        assertThat(receive(topic)).as("delivered while the transactions are open").containsExactly("0-2");
        committed.commit().get(10, TimeUnit.SECONDS);
        aborted.abort().get(10, TimeUnit.SECONDS);
        List<String> rest = List.of("0-1", "0-2", "1-1", "1-2");
        assertThat(receive(topic)).as("delivered after the end").isEqualTo(rest);
        admin.topics().unload(topic);
        assertThat(receive(topic)).as("delivered after the end and a reload").isEqualTo(rest);
    }

    @DataProvider
    public Object[][] wholeFirst() {
        return new Object[][] {{true, true}, {true, false}, {false, true}, {false, false}};
    }

    /** The Java client doesn't send this. The request acknowledges the whole batch. */
    @Test(dataProvider = "wholeFirst", timeOut = 60_000)
    public void testBatchAndPartOfIt(boolean wholeFirst, boolean commit) throws Exception {
        String topic = newTopic(2, 1);
        MessageIdAdv id;
        try (Consumer<String> consumer = subscribe(topic)) {
            id = (MessageIdAdv) receiveAll(consumer).get(0).getMessageId();
        }
        MutablePair<Position, Integer> whole =
                MutablePair.of(PositionFactory.create(id.getLedgerId(), id.getEntryId()), 2);
        MutablePair<Position, Integer> part = MutablePair.of(
                AckSetStateUtil.createPositionWithAckSet(id.getLedgerId(), id.getEntryId(), new long[] {0b10}), 2);
        TxnID txn = new TxnID(0, 1_000_000);
        pendingAckHandle(topic).individualAcknowledgeMessage(txn,
                wholeFirst ? List.of(whole, part) : List.of(part, whole)).get(10, TimeUnit.SECONDS);
        assertThat(receive(topic)).as("delivered while the transaction is open").isEmpty();

        admin.topics().unload(topic);

        assertThat(receive(topic)).as("delivered after the reload").isEmpty();
        if (commit) {
            pendingAckHandle(topic).commitTxn(txn, Map.of(), 0).get(10, TimeUnit.SECONDS);
        } else {
            pendingAckHandle(topic).abortTxn(txn, null, 0).get(10, TimeUnit.SECONDS);
        }
        assertThat(receive(topic)).as("delivered after the end")
                .isEqualTo(commit ? List.of() : List.of("0-0", "0-1"));
    }

    @DataProvider
    public Object[][] reloads() {
        return new Object[][] {{false}, {true}};
    }

    /** The Go client sends no batch size, and repeats its earlier acks of the batch. */
    @Test(dataProvider = "reloads", timeOut = 60_000)
    public void testAbortWithoutBatchSize(boolean reload) throws Exception {
        String topic = newTopic(3, 1);
        TxnID txn = new TxnID(0, 1_000_000);
        acknowledge(topic, txn, 0, 0b110);
        acknowledge(topic, txn, 0, 0b100);
        reloadIf(reload, topic);
        assertThat(receive(topic)).containsExactly("0-2");
        end(topic, txn, false);
        reloadIf(reload, topic);
        assertThat(receive(topic)).containsExactly("0-0", "0-1", "0-2");
    }

    @DataProvider
    public Object[][] endsNextToOtherClient() {
        return new Object[][] {{true, true, false}, {true, true, true}, {true, false, false}, {true, false, true},
                {false, true, false}, {false, true, true}, {false, false, false}, {false, false, true}};
    }

    /** One transaction has the batch size, and the other one doesn't. The first one to end aborts. */
    @Test(dataProvider = "endsNextToOtherClient", timeOut = 60_000)
    public void testAbortNextToTransactionWithBatchSize(boolean abortWithSize, boolean commitOther, boolean reload)
            throws Exception {
        String topic = newTopic(3, 1);
        TxnID withSize = new TxnID(0, 1_000_000);
        TxnID withoutSize = new TxnID(0, 1_000_001);
        acknowledge(topic, withSize, 3, 0b110);
        acknowledge(topic, withoutSize, 0, 0b101);
        acknowledge(topic, withoutSize, 0, 0b001);
        reloadIf(reload, topic);
        assertThat(receive(topic)).isEmpty();

        end(topic, abortWithSize ? withSize : withoutSize, false);
        reloadIf(reload, topic);
        List<String> released = abortWithSize ? List.of("0-0") : List.of("0-1", "0-2");
        assertThat(receive(topic)).isEqualTo(released);

        end(topic, abortWithSize ? withoutSize : withSize, commitOther);
        reloadIf(reload, topic);
        assertThat(receive(topic)).isEqualTo(commitOther ? released : List.of("0-0", "0-1", "0-2"));
    }

    /** The second transaction repeats the ack of the first one. */
    @Test(dataProvider = "reloads", timeOut = 60_000)
    public void testAbortOfTwoTransactionsWithoutBatchSize(boolean reload) throws Exception {
        String topic = newTopic(3, 1);
        TxnID first = new TxnID(0, 1_000_000);
        TxnID second = new TxnID(0, 1_000_001);
        acknowledge(topic, first, 0, 0b110);
        acknowledge(topic, second, 0, 0b100);
        end(topic, first, false);
        reloadIf(reload, topic);
        assertThat(receive(topic)).containsExactly("0-2");
        end(topic, second, false);
        reloadIf(reload, topic);
        assertThat(receive(topic)).containsExactly("0-0", "0-1", "0-2");
    }

    @DataProvider
    public Object[][] endsOfSameMessage() {
        return new Object[][] {{true, true, false}, {true, true, true}, {true, false, false}, {true, false, true},
                {false, true, false}, {false, true, true}, {false, false, false}, {false, false, true}};
    }

    /** The conflict isn't noticed without the batch size, so two transactions have the first message. */
    @Test(dataProvider = "endsOfSameMessage", timeOut = 60_000)
    public void testEndsOfTransactionsWithSameMessage(boolean commitWithSize, boolean commitOther, boolean reload)
            throws Exception {
        String topic = newTopic(3, 1);
        TxnID withSize = new TxnID(0, 1_000_000);
        TxnID withoutSize = new TxnID(0, 1_000_001);
        acknowledge(topic, withSize, 3, 0b110);
        acknowledge(topic, withoutSize, 0, 0b110);

        end(topic, withSize, commitWithSize);
        reloadIf(reload, topic);
        assertThat(receive(topic)).as("the other transaction still has it").containsExactly("0-1", "0-2");

        end(topic, withoutSize, commitOther);
        reloadIf(reload, topic);
        assertThat(receive(topic)).isEqualTo(commitWithSize || commitOther ? List.of("0-1", "0-2")
                : List.of("0-0", "0-1", "0-2"));
    }

    @DataProvider
    public Object[][] plainAcksOfOtherMessage() {
        return new Object[][] {{0, true, false}, {0, true, true}, {0, false, false}, {0, false, true},
                {3, true, false}, {3, true, true}, {3, false, false}, {3, false, true}};
    }

    /** The first message is acknowledged without a transaction, before or after the second one with it. */
    @Test(dataProvider = "plainAcksOfOtherMessage", timeOut = 60_000)
    public void testAbortNextToPlainAck(int batchSize, boolean plainFirst, boolean reload) throws Exception {
        String topic = newTopic(3, 1);
        TxnID txn = new TxnID(0, 1_000_000);
        try (Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName(SUB)
                .subscriptionType(SubscriptionType.Shared).isAckReceiptEnabled(true)
                .enableBatchIndexAcknowledgment(true).acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .subscribe()) {
            MessageId first = receiveAll(consumer).get(0).getMessageId();
            if (plainFirst) {
                consumer.acknowledgeAsync(first).get(10, TimeUnit.SECONDS);
            }
            // A client without the batch size also repeats its earlier acks
            acknowledge(topic, txn, batchSize, plainFirst && batchSize == 0 ? 0b100 : 0b101);
            if (!plainFirst) {
                consumer.acknowledgeAsync(first).get(10, TimeUnit.SECONDS);
            }
        }
        reloadIf(reload, topic);
        assertThat(receive(topic)).containsExactly("0-2");
        end(topic, txn, false);
        reloadIf(reload, topic);
        assertThat(receive(topic)).containsExactly("0-1", "0-2");
    }

    @DataProvider
    public Object[][] plainAcks() {
        return new Object[][] {{true, true, false}, {true, true, true}, {true, false, false}, {true, false, true},
                {false, true, false}, {false, true, true}, {false, false, false}, {false, false, true}};
    }

    /** A transaction has the whole batch, and a client acknowledges the first message without a transaction. */
    @Test(dataProvider = "plainAcks", timeOut = 60_000)
    public void testPlainAckOfPartOfPendingBatch(boolean receipt, boolean commit, boolean reload) throws Exception {
        String topic = newTopic(2, 2);
        TxnID txn = new TxnID(0, 1_000_000);
        try (Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName(SUB)
                .subscriptionType(SubscriptionType.Shared).isAckReceiptEnabled(receipt)
                .enableBatchIndexAcknowledgment(true).acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .subscribe()) {
            List<Message<String>> messages = receiveAll(consumer);
            MessageIdAdv id = (MessageIdAdv) messages.get(0).getMessageId();
            pendingAckHandle(topic).individualAcknowledgeMessage(txn, List.of(MutablePair.of(
                    PositionFactory.create(id.getLedgerId(), id.getEntryId()), 2))).get(10, TimeUnit.SECONDS);

            consumer.acknowledgeAsync(id).get(10, TimeUnit.SECONDS);
            // The connection stays open, so nothing is delivered again
            assertThat(receiveAll(consumer)).isEmpty();
        }
        reloadIf(reload, topic);
        assertThat(receive(topic)).containsExactly("1-0", "1-1");
        end(topic, txn, commit);
        reloadIf(reload, topic);
        assertThat(receive(topic)).isEqualTo(commit ? List.of("1-0", "1-1") : List.of("0-1", "1-0", "1-1"));
    }

    /** Acknowledges messages of the first entry. The bits of the acknowledged messages are 0. */
    private void acknowledge(String topic, TxnID txn, int batchSize, long ackSet) throws Exception {
        Position first = getPersistentTopic(topic).getManagedLedger().getFirstPosition();
        pendingAckHandle(topic).individualAcknowledgeMessage(txn, List.of(MutablePair.of(
                AckSetStateUtil.createPositionWithAckSet(first.getLedgerId(), 0, new long[] {ackSet}), batchSize)))
                .get(10, TimeUnit.SECONDS);
    }

    private void end(String topic, TxnID txn, boolean commit) throws Exception {
        if (commit) {
            pendingAckHandle(topic).commitTxn(txn, Map.of(), 0).get(10, TimeUnit.SECONDS);
        } else {
            pendingAckHandle(topic).abortTxn(txn, null, 0).get(10, TimeUnit.SECONDS);
        }
    }

    private void reloadIf(boolean reload, String topic) throws Exception {
        if (reload) {
            admin.topics().unload(topic);
        }
    }

    private PersistentTopic getPersistentTopic(String topic) throws Exception {
        return (PersistentTopic) pulsarServiceList.get(0).getBrokerService().getTopic(topic, false)
                .get(10, TimeUnit.SECONDS).orElseThrow();
    }

    /** Creates a topic with the messages "entry-index". */
    private String newTopic(int batchSize, int entries) throws Exception {
        String topic = BrokerTestUtil.newUniqueName(NAMESPACE1 + "/message-list");
        admin.topics().createNonPartitionedTopic(topic);
        admin.topics().createSubscription(topic, SUB, MessageId.earliest);
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .enableBatching(batchSize > 1).batchingMaxMessages(batchSize)
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES).create()) {
            for (int entry = 0; entry < entries; entry++) {
                for (int i = 0; i < batchSize; i++) {
                    producer.sendAsync(entry + "-" + i);
                }
                producer.flush();
            }
        }
        return topic;
    }

    /** Fails if the subscription can't be loaded. */
    private Consumer<String> subscribe(String topic) throws Exception {
        return pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName(SUB)
                .subscriptionType(SubscriptionType.Shared).subscribeAsync().get(15, TimeUnit.SECONDS);
    }

    private List<String> receive(String topic) throws Exception {
        try (Consumer<String> consumer = subscribe(topic)) {
            return receiveAll(consumer).stream().map(Message::getValue).toList();
        }
    }

    private static List<Message<String>> receiveAll(Consumer<String> consumer) throws Exception {
        List<Message<String>> messages = new ArrayList<>();
        Message<String> message;
        while ((message = consumer.receive(2, TimeUnit.SECONDS)) != null) {
            messages.add(message);
        }
        return messages;
    }

    private PendingAckHandle pendingAckHandle(String topic) throws Exception {
        return getPersistentTopic(topic).getSubscription(SUB).getPendingAckHandle();
    }
}
