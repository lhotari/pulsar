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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.pulsar.broker.service.persistent.PersistentDispatcherMultipleConsumers;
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
import org.apache.pulsar.common.api.proto.CommandAck;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The messages of a batch are acknowledged partly in transactions and partly without one. When the batch is done, no
 * consumer may have a message of it counted as unacknowledged: these would add up until the consumer is blocked.
 */
@CustomLog
@Test(groups = "broker")
public class UnackedMessagesOfMixedAcksTest extends TransactionTestBase {

    private static final String SUBSCRIPTION = "sub";
    private static final int LIMIT = 10;
    private static final long RANDOM_ORDERS_MILLIS = 5_000;
    /**
     * Set this to the seed of a failure to start with its order, or 0 for a new one. The seed gives the same steps. It
     * doesn't give the same timing, and with two consumers the messages can arrive at the other one.
     */
    private static final long FIRST_SEED = 0;

    @BeforeClass(alwaysRun = true)
    protected void setup() throws Exception {
        // The cursor writes each ack, so that a test can delay the completion of one
        conf.setManagedLedgerDefaultMarkDeleteRateLimit(0);
        setUpBase(1, 1, null, 0);
    }

    @AfterClass(alwaysRun = true)
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    /**
     * Each step is a letter and the index of a message: a and b acknowledge it in one of two transactions, p without a
     * transaction, and w does the same but doesn't wait for the completion, which is delayed until the step "release".
     * The cursor refuses the ack of the step "refuse".
     */
    @DataProvider
    public static Object[][] orders() {
        List<Object[]> cases = new ArrayList<>();
        for (SubscriptionType type : List.of(SubscriptionType.Shared, SubscriptionType.Key_Shared)) {
            for (int consumers = 1; consumers <= 2; consumers++) {
                for (String order : List.of(
                        "a1 p0 p2 commitA",
                        "a1 p0 p2 abortA",
                        "p0 a1 p2 commitA",
                        "p0 a1 p2 abortA",
                        "a1 p0 p1 a2 commitA",
                        "a1 p0 p1 p2 commitA",
                        "a1 b2 p0 commitA commitB",
                        "a1 b2 p0 commitA abortB",
                        "a1 p0 b2 abortA commitB",
                        "a1 redeliver p0 p2 commitA",
                        "a1 redeliver p0 p2 abortA",
                        "a1 reopen p0 p2 commitA",
                        "a1 reopen p0 p2 abortA",
                        "a1 w0 a2 release commitA",
                        "a1 w0 a2 release abortA",
                        "a1 w0 w2 release commitA",
                        "a1 w0 abortA release",
                        "a1 w0 redeliver release p2 commitA",
                        "a1 b1 p0 p2 commitB commitA",
                        "a1 refuse0 a2 commitA",
                        "a1 refuse0 a2 abortA",
                        "a1 refuse0 p2 p0 commitA")) {
                    cases.add(new Object[] {type, consumers, order});
                }
            }
        }
        return cases.toArray(Object[][]::new);
    }

    @Test(dataProvider = "orders", timeOut = 60_000)
    public void testOrder(SubscriptionType type, int consumers, String order) throws Exception {
        try (Batches batches = new Batches(type, consumers)) {
            batches.start(3);
            for (String step : order.split(" ")) {
                batches.run(step);
            }
            batches.finish();
        }
    }

    /**
     * The limit of the subscription applies to the messages of all its consumers. What is counted too much must not
     * stay there when the consumer reconnects, because in the end nobody would get messages.
     */
    @Test(dataProvider = "typesAndConsumers", timeOut = 120_000)
    public void testLimitOfSubscription(SubscriptionType type, int consumers) throws Exception {
        String namespace = TENANT + "/limit-" + System.nanoTime();
        admin.namespaces().createNamespace(namespace);
        admin.namespaces().setMaxUnackedMessagesPerSubscription(namespace, LIMIT);
        try (Batches batches = new Batches(namespace, type, consumers)) {
            batches.assertBlockedAtLimit();
            batches.checkAfterEachStep = false;
            for (int i = 0; i < 12; i++) {
                batches.start(3);
                for (String step : List.of("a1", "p0", "p2", "commitA", "reopen")) {
                    batches.run(step);
                }
                log.info().attr("batch", i).attr("totalUnackedMessages", batches.totalUnackedMessages())
                        .log("Unacked messages of the subscription after the reconnect");
            }
            batches.assertCounts();
        }
    }

    @DataProvider
    public static Object[][] typesAndConsumers() {
        return new Object[][] {{SubscriptionType.Shared, 1}, {SubscriptionType.Shared, 2},
                {SubscriptionType.Key_Shared, 1}, {SubscriptionType.Key_Shared, 2}};
    }

    @Test(dataProvider = "typesAndConsumers", timeOut = 180_000)
    public void testRandomOrders(SubscriptionType type, int consumers) throws Exception {
        long end = System.currentTimeMillis() + RANDOM_ORDERS_MILLIS;
        int count = 0;
        try (Batches batches = new Batches(type, consumers)) {
            long firstSeed = FIRST_SEED != 0 ? FIRST_SEED : System.nanoTime();
            for (long seed = firstSeed; System.currentTimeMillis() < end; seed++, count++) {
                testRandomOrder(batches, seed);
            }
        }
        log.info().attr("type", type).attr("consumers", consumers).attr("count", count).log("Tested random orders");
    }

    private void testRandomOrder(Batches batches, long seed) throws Exception {
        Random random = new Random(seed);
        List<String> steps = new ArrayList<>();
        int size = 2 + random.nextInt(4);
        try {
            batches.start(size);
            for (int i = 3 + random.nextInt(2 * size); i > 0; i--) {
                String step = randomStep(random, size);
                if (batches.allTouched() && (step.startsWith("a") || step.startsWith("b")) && step.length() == 2) {
                    // Left out: when all messages of the batch are acknowledged, the broker doesn't notice that
                    // another transaction already holds the message. It is delivered again if one of them aborts.
                    continue;
                }
                steps.add(step);
                batches.run(step);
            }
            batches.finish();
        } catch (Throwable t) {
            throw new AssertionError("Seed " + seed + ", batch of " + size + ", steps " + steps + ", then "
                    + batches.lastSteps, t);
        }
    }

    private static String randomStep(Random random, int size) {
        int kind = random.nextInt(100);
        int index = random.nextInt(size);
        if (kind < 35) {
            return "p" + index;
        } else if (kind < 60) {
            return "a" + index;
        } else if (kind < 72) {
            return "b" + index;
        } else if (kind < 80) {
            return "w" + index;
        } else if (kind < 84) {
            return "release";
        } else if (kind < 87) {
            return "commitA";
        } else if (kind < 90) {
            return "abortA";
        } else if (kind < 92) {
            return "commitB";
        } else if (kind < 94) {
            return "abortB";
        } else if (kind < 96) {
            return "refuse" + index;
        } else if (kind < 98) {
            return "redeliver";
        } else {
            return "reopen";
        }
    }

    /** One batch after another on a topic with one or two consumers. */
    private class Batches implements AutoCloseable {
        private final String topic;
        private final SubscriptionType type;
        private final List<Consumer<String>> consumers = new ArrayList<>();
        private final Producer<String> producer;
        private final Map<Character, OpenTransaction> transactions = new HashMap<>();
        /** The last delivery of each message, and the consumer that received it. */
        private final Map<Integer, Delivery> deliveries = new TreeMap<>();
        private final List<Operation> operations = new ArrayList<>();
        /** The messages with an ack of any kind, also a refused one or one of an aborted transaction. */
        private final Set<Integer> touched = new HashSet<>();
        /** The messages that were acknowledged without a transaction or in a committed one. */
        private final Set<Integer> done = new HashSet<>();
        private final List<String> lastSteps = new ArrayList<>();
        private CompletableFuture<Void> delayedResponse;
        private Position position;
        private int size;
        private boolean checkAfterEachStep = true;

        private record Delivery(int consumer, MessageId id) {
        }

        private record Operation(String name, CompletableFuture<?> result, boolean mayFail, Runnable onSuccess) {
        }

        private static class OpenTransaction {
            private final Transaction transaction;
            private final Set<Integer> acknowledged = new HashSet<>();
            private boolean mayFail;

            OpenTransaction(Transaction transaction) {
                this.transaction = transaction;
            }
        }

        Batches(SubscriptionType type, int consumerCount) throws Exception {
            this(NAMESPACE1, type, consumerCount);
        }

        Batches(String namespace, SubscriptionType type, int consumerCount) throws Exception {
            topic = "persistent://" + namespace + "/mixed-acks-" + System.nanoTime();
            this.type = type;
            for (int i = 0; i < consumerCount; i++) {
                consumers.add(subscribe());
            }
            producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                    .batchingMaxMessages(100).batchingMaxPublishDelay(1, TimeUnit.MINUTES).create();
        }

        private Consumer<String> subscribe() throws Exception {
            return pulsarClient.newConsumer(Schema.STRING)
                    .topic(topic)
                    .subscriptionName(SUBSCRIPTION)
                    .subscriptionType(type)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .enableBatchIndexAcknowledgment(true)
                    .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                    .isAckReceiptEnabled(true)
                    .subscribe();
        }

        /** Sends the batch, and acknowledges a later entry: only then the cursor writes the acks of a part. */
        void start(int size) throws Exception {
            sendBatch(size);
            sendLater();
            boolean[] later = new boolean[1];
            awaitUntil(() -> {
                later[0] |= receive();
                return later[0] && deliveries.size() == size;
            });
            if (checkAfterEachStep) {
                assertCounts();
            }
        }

        private void sendLater() throws Exception {
            producer.sendAsync("later");
            producer.flush();
        }

        private static void awaitUntil(Callable<Boolean> condition) {
            Awaitility.await().atMost(20, TimeUnit.SECONDS).pollDelay(0, TimeUnit.MILLISECONDS)
                    .pollInterval(2, TimeUnit.MILLISECONDS).until(condition);
        }

        private void sendBatch(int size) throws Exception {
            deliveries.clear();
            transactions.clear();
            touched.clear();
            done.clear();
            lastSteps.clear();
            this.size = size;
            List<CompletableFuture<MessageId>> sent = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                sent.add(producer.sendAsync(String.valueOf(i)));
            }
            producer.flush();
            MessageIdAdv id = (MessageIdAdv) sent.get(0).get(10, TimeUnit.SECONDS);
            position = PositionFactory.create(id.getLedgerId(), id.getEntryId());
        }

        /** Receives what is there, and returns whether the later entry was. That one is acknowledged at once. */
        private boolean receive() throws Exception {
            boolean later = false;
            for (int i = 0; i < consumers.size(); i++) {
                Message<String> message;
                while ((message = consumers.get(i).receive(3, TimeUnit.MILLISECONDS)) != null) {
                    if (message.getValue().equals("later")) {
                        consumers.get(i).acknowledgeAsync(message.getMessageId()).get(10, TimeUnit.SECONDS);
                        later = true;
                    } else {
                        deliveries.put(Integer.parseInt(message.getValue()), new Delivery(i, message.getMessageId()));
                    }
                }
            }
            return later;
        }

        /** Each message of the batch has an ack of any kind. */
        boolean allTouched() {
            return touched.size() == size;
        }

        void run(String step) throws Exception {
            switch (step) {
                case "release" -> release();
                case "redeliver" -> consumers.forEach(Consumer::redeliverUnacknowledgedMessages);
                case "reopen" -> {
                    release();
                    int index = deliveries.get(0).consumer;
                    consumers.get(index).close();
                    consumers.set(index, subscribe());
                }
                case "commitA", "commitB", "abortA", "abortB" -> end(step);
                default -> {
                    if (step.startsWith("refuse")) {
                        acknowledgeRefused(Integer.parseInt(step.substring("refuse".length())));
                    } else {
                        acknowledge(step.charAt(0), Integer.parseInt(step.substring(1)));
                    }
                }
            }
            if (step.startsWith("abort") || step.equals("redeliver") || step.equals("reopen")) {
                receiveAgain();
            }
            receive();
            if (delayedResponse == null && checkAfterEachStep) {
                assertCounts();
            }
        }

        /** Waits a moment for the messages that are delivered again, if there are any. */
        private void receiveAgain() throws Exception {
            Map<Integer, Delivery> previous = Map.copyOf(deliveries);
            long end = System.currentTimeMillis() + 100;
            while (System.currentTimeMillis() < end && previous.equals(deliveries)) {
                receive();
            }
        }

        private void acknowledge(char kind, int index) throws Exception {
            Delivery delivery = deliveries.get(index);
            Consumer<String> consumer = consumers.get(delivery.consumer);
            String name = kind + String.valueOf(index);
            if (kind == 'p' || kind == 'w') {
                if (kind == 'w' && delayedResponse == null) {
                    delayedResponse = pulsarTestContexts.get(0).getMockBookKeeper().addEntryResponseGate();
                }
                operations.add(new Operation(name, consumer.acknowledgeAsync(delivery.id), false,
                        () -> done.add(index)));
                if (delayedResponse != null) {
                    awaitAckInCursor(index);
                }
            } else {
                OpenTransaction open = transactions.get(kind);
                if (open == null) {
                    // Its log would take the delayed response
                    release();
                    open = new OpenTransaction(pulsarClient.newTransaction().withTransactionTimeout(5, TimeUnit.MINUTES)
                            .build().get(10, TimeUnit.SECONDS));
                    transactions.put(kind, open);
                }
                // The broker rejects the ack of a message that is acknowledged already
                boolean mayFail = touched.contains(index);
                open.mayFail |= mayFail;
                Set<Integer> acknowledged = open.acknowledged;
                operations.add(new Operation(name, consumer.acknowledgeAsync(delivery.id, open.transaction), mayFail,
                        () -> acknowledged.add(index)));
                awaitLastWhileDelayed();
            }
            touched.add(index);
            if (delayedResponse == null) {
                awaitOperations();
            }
        }

        /** Operations of a transaction only wait for the delayed ack if they write to the cursor too. */
        private void awaitLastWhileDelayed() {
            if (delayedResponse != null) {
                operations.get(operations.size() - 1).result.handle((__, e) -> null)
                        .completeOnTimeout(null, 1, TimeUnit.SECONDS).join();
            }
        }

        /** The cursor refuses the acks of a command because of a position after the end of the topic. */
        private void acknowledgeRefused(int index) throws Exception {
            CommandAck ack = new CommandAck().setConsumerId(0).setAckType(CommandAck.AckType.Individual);
            ack.addMessageId().setLedgerId(position.getLedgerId()).setEntryId(position.getEntryId() + 100_000);
            ack.addMessageId().setLedgerId(position.getLedgerId()).setEntryId(position.getEntryId())
                    .addAckSet((1L << size) - 1 & ~(1L << index));
            String name = consumers.get(deliveries.get(index).consumer).getConsumerName();
            var consumer = subscription().getConsumers().stream().filter(c -> c.consumerName().equals(name))
                    .findFirst().orElseThrow();
            assertThatThrownBy(() -> consumer.messageAcked(ack, true).get(10, TimeUnit.SECONDS))
                    .hasMessageContaining("Invalid mark deleted position");
            touched.add(index);
        }

        /** The cursor has the ack before its write is completed. */
        private void awaitAckInCursor(int index) {
            Awaitility.await().atMost(10, TimeUnit.SECONDS).pollInterval(2, TimeUnit.MILLISECONDS).until(() -> {
                long[] ackSet = subscription().getCursor().getBatchPositionAckSet(position);
                return subscription().getCursor().isMessageDeleted(position)
                        || ackSet != null && (ackSet[0] & 1L << index) == 0;
            });
        }

        private void release() {
            if (delayedResponse != null) {
                delayedResponse.complete(null);
                delayedResponse = null;
            }
            awaitOperations();
        }

        private void awaitOperations() {
            List<Operation> started = List.copyOf(operations);
            operations.clear();
            for (Operation operation : started) {
                Throwable failure = operation.result.handle((__, e) -> e).orTimeout(20, TimeUnit.SECONDS).join();
                if (failure == null) {
                    operation.onSuccess.run();
                } else if (!operation.mayFail) {
                    throw new AssertionError(operation.name + " failed", failure);
                }
            }
        }

        private void end(String step) {
            OpenTransaction open = transactions.remove(Character.toLowerCase(step.charAt(step.length() - 1)));
            if (open != null) {
                if (step.startsWith("commit")) {
                    // The commit fails and aborts if one of the acks was rejected
                    operations.add(new Operation(step, open.transaction.commit(), open.mayFail,
                            () -> done.addAll(open.acknowledged)));
                } else {
                    operations.add(new Operation(step, open.transaction.abort(), false, () -> { }));
                }
                awaitLastWhileDelayed();
                if (delayedResponse == null) {
                    awaitOperations();
                }
            }
        }

        /**
         * Ends the transactions. If all messages are acknowledged then, nothing may be left. Otherwise, acknowledges
         * what is received until the batch is done.
         */
        void finish() throws Exception {
            release();
            for (char name : List.copyOf(transactions.keySet())) {
                String step = "commit" + Character.toUpperCase(name);
                lastSteps.add(step);
                run(step);
            }
            if (done.size() < size) {
                lastSteps.add("acks of all messages");
                awaitUntil(() -> {
                    receive();
                    for (int index : deliveries.keySet()) {
                        acknowledge('p', index);
                    }
                    return subscription().getCursor().isMessageDeleted(position);
                });
            }
            assertThat(subscription().getCursor().isMessageDeleted(position)).as("the batch is done").isTrue();
            assertCounts();
            assertNothingUnacked();
        }

        private void assertNothingUnacked() {
            Awaitility.await().atMost(3, TimeUnit.SECONDS).pollDelay(0, TimeUnit.MILLISECONDS)
                    .pollInterval(5, TimeUnit.MILLISECONDS).untilAsserted(() -> {
                        for (var consumer : subscription().getConsumers()) {
                            assertThat(consumer.getUnackedMessages()).as("unacked messages when the batch is done")
                                    .isZero();
                        }
                    });
        }

        /** The subscription is blocked with as many messages as the limit, and gets the next one after their acks. */
        void assertBlockedAtLimit() throws Exception {
            sendBatch(LIMIT);
            awaitUntil(() -> {
                receive();
                return deliveries.size() == LIMIT;
            });
            PersistentDispatcherMultipleConsumers dispatcher =
                    (PersistentDispatcherMultipleConsumers) subscription().getDispatcher();
            Awaitility.await().untilAsserted(() ->
                    assertThat(dispatcher.isBlockedDispatcherOnUnackedMsgs()).as("blocked at the limit").isTrue());
            sendLater();
            long end = System.currentTimeMillis() + 200;
            while (System.currentTimeMillis() < end) {
                assertThat(receive()).as("received a message although the subscription is blocked").isFalse();
            }
            for (int index : deliveries.keySet()) {
                acknowledge('p', index);
            }
            awaitUntil(this::receive);
            assertThat(dispatcher.isBlockedDispatcherOnUnackedMsgs()).as("blocked after the acks").isFalse();
        }

        /** The count of each consumer is that of its pending acks, and the subscription has the sum. */
        private void assertCounts() {
            Awaitility.await().atMost(3, TimeUnit.SECONDS).pollDelay(0, TimeUnit.MILLISECONDS)
                    .pollInterval(5, TimeUnit.MILLISECONDS).untilAsserted(() -> {
                        int sum = 0;
                        for (var consumer : subscription().getConsumers()) {
                            MutableInt pending = new MutableInt();
                            consumer.getPendingAcks().forEach((ledgerId, entryId, remainingUnacked, stickyKeyHash) ->
                                    pending.add(remainingUnacked));
                            assertThat(consumer.getUnackedMessages()).as("unacked messages")
                                    .isEqualTo(pending.intValue()).isNotNegative();
                            sum += pending.intValue();
                        }
                        assertThat(totalUnackedMessages()).as("unacked messages of the subscription").isEqualTo(sum);
                    });
        }

        private int totalUnackedMessages() throws Exception {
            return ((PersistentDispatcherMultipleConsumers) subscription().getDispatcher()).getTotalUnackedMessages();
        }

        private PersistentSubscription subscription() throws Exception {
            return (PersistentSubscription) getPulsarServiceList().get(0).getBrokerService().getTopic(topic, false)
                    .get(10, TimeUnit.SECONDS).orElseThrow().getSubscription(SUBSCRIPTION);
        }

        @Override
        public void close() throws Exception {
            release();
            producer.close();
            for (Consumer<String> consumer : consumers) {
                consumer.close();
            }
        }
    }
}
