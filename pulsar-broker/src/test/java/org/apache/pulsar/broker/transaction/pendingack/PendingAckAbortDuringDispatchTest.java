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
import com.google.common.util.concurrent.Uninterruptibles;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.broker.service.Dispatcher;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.plugin.FilterContext;
import org.apache.pulsar.broker.transaction.TransactionTestBase;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * An abort releases the acks of its transaction and asks the dispatcher for a redelivery, while the dispatcher
 * acknowledges a message that it skips. Each of them needs what the other one has locked first, if the abort still
 * holds the lock of the pending acks.
 */
@Test(groups = "broker")
public class PendingAckAbortDuringDispatchTest extends TransactionTestBase {

    private static final String SKIPPED = "skipped";

    @BeforeClass(alwaysRun = true)
    protected void setup() throws Exception {
        setUpBase(1, 1, null, 0);
    }

    @AfterClass(alwaysRun = true)
    protected void cleanup() throws Exception {
        // Closing the broker hangs after a deadlock, and must not keep the other tests from running
        Thread cleanup = new Thread(super::internalCleanup, "cleanup");
        cleanup.setDaemon(true);
        cleanup.start();
        cleanup.join(TimeUnit.SECONDS.toMillis(60));
    }

    /**
     * Skips one message, but holds the dispatcher in it until an abort waits for the dispatcher. An entry filter runs
     * where the dispatcher also skips aborted messages and transaction markers, and it acknowledges them the same way.
     */
    private static final class HoldingFilter implements EntryFilter {
        private final CountDownLatch dispatching = new CountDownLatch(1);
        private final CompletableFuture<Boolean> abortWaited = new CompletableFuture<>();
        private final Dispatcher dispatcher;

        private HoldingFilter(Dispatcher dispatcher) {
            this.dispatcher = dispatcher;
        }

        @Override
        public FilterResult filterEntry(Entry entry, FilterContext context) {
            byte[] payload = new byte[SKIPPED.length()];
            int start = entry.getDataBuffer().writerIndex() - payload.length;
            entry.getDataBuffer().getBytes(start, payload);
            if (!SKIPPED.equals(new String(payload))) {
                return FilterResult.ACCEPT;
            }
            dispatching.countDown();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            boolean waiting = isRedeliveryWaitingForDispatcher();
            while (!waiting && System.nanoTime() < deadline) {
                Uninterruptibles.sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
                waiting = isRedeliveryWaitingForDispatcher();
            }
            abortWaited.complete(waiting);
            return FilterResult.REJECT;
        }

        private boolean isRedeliveryWaitingForDispatcher() {
            ThreadMXBean threads = ManagementFactory.getThreadMXBean();
            for (ThreadInfo info : threads.getThreadInfo(threads.getAllThreadIds(), 1)) {
                if (info != null && info.getLockOwnerId() == Thread.currentThread().threadId()
                        && info.getThreadName().startsWith("pulsar-transaction-executor")
                        && info.getLockInfo().getIdentityHashCode() == System.identityHashCode(dispatcher)
                        && info.getStackTrace().length > 0
                        && info.getStackTrace()[0].getMethodName().equals("redeliverUnacknowledgedMessages")) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public void close() {
        }
    }

    private static List<String> deadlockedThreads() {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        long[] ids = threads.findDeadlockedThreads();
        return ids == null ? List.of() : Arrays.stream(threads.getThreadInfo(ids))
                .map(info -> info.getThreadName() + " waits for " + info.getLockName() + " held by "
                        + info.getLockOwnerName())
                .toList();
    }

    @Test(timeOut = 120_000)
    public void testAbortWhileDispatcherAcknowledgesSkippedMessage() throws Exception {
        String topic = "persistent://" + NAMESPACE1 + "/abort-during-dispatch";
        // The clients are closed with the pulsarClient: closing them would wait for the dispatcher after a deadlock
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .isAckReceiptEnabled(true)
                .subscribe();
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .create();
        producer.send("acknowledged");
        Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(message).isNotNull();
        Transaction transaction = pulsarClient.newTransaction().withTransactionTimeout(2, TimeUnit.MINUTES)
                .build().get(10, TimeUnit.SECONDS);
        consumer.acknowledgeAsync(message.getMessageId(), transaction).get(10, TimeUnit.SECONDS);

        PersistentSubscription subscription = (PersistentSubscription) getPulsarServiceList().get(0).getBrokerService()
                .getTopic(topic, false).get().orElseThrow().getSubscription("sub");
        HoldingFilter filter = new HoldingFilter(subscription.getDispatcher());
        FieldUtils.writeField(subscription.getDispatcher(), "entryFilters", List.of(filter), true);
        FieldUtils.writeField(subscription.getDispatcher(), "hasFilter", true, true);

        producer.sendAsync(SKIPPED);
        assertThat(filter.dispatching.await(10, TimeUnit.SECONDS)).isTrue();
        // Without the coordinator: its requests could need the IO thread that the filter holds
        TxnID txnId = transaction.getTxnID();
        CompletableFuture<Void> abort = subscription.endTxn(txnId.getMostSigBits(), txnId.getLeastSigBits(),
                TxnAction.ABORT_VALUE, 0);

        assertThat(filter.abortWaited.get(20, TimeUnit.SECONDS))
                .as("The abort asked for the redelivery while the dispatcher was skipping the message").isTrue();
        assertThat(abort).as(() -> "The abort, deadlocked threads: " + deadlockedThreads())
                .succeedsWithin(10, TimeUnit.SECONDS);
        Message<String> redelivered = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(redelivered).isNotNull();
        assertThat(redelivered.getMessageId()).isEqualTo(message.getMessageId());
        consumer.acknowledgeAsync(redelivered).get(10, TimeUnit.SECONDS);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(subscription.getNumberOfEntriesInBacklog(false)).isZero());
    }
}
