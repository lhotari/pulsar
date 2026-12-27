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
package org.apache.pulsar.broker.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import io.netty.util.HashedWheelTimer;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.TransactionMetadataStoreService;
import org.apache.pulsar.broker.storage.ManagedLedgerStorage;
import org.apache.pulsar.broker.storage.ManagedLedgerStorageClass;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.transaction.TransactionBufferClient;
import org.apache.pulsar.client.api.transaction.TransactionBufferClientException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.apache.pulsar.transaction.coordinator.TransactionMetadataStore;
import org.apache.pulsar.transaction.coordinator.TransactionMetadataStoreProvider;
import org.apache.pulsar.transaction.coordinator.TransactionSubscription;
import org.apache.pulsar.transaction.coordinator.impl.InMemTransactionMetadataStoreProvider;
import org.apache.pulsar.transaction.coordinator.proto.TxnStatus;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** Which topics and subscriptions the coordinator asks again when it retries the end of a transaction. */
@Test(groups = "broker")
public class TransactionMetadataStoreServiceEndRetryTest {

    private static final TransactionCoordinatorID TC_ID = TransactionCoordinatorID.get(0);

    private final Participants participants = new Participants();
    private HashedWheelTimer timer;
    private TransactionMetadataStore store;
    private TransactionMetadataStoreService service;
    private TxnID txnID;

    @BeforeMethod
    public void setup() throws Exception {
        participants.asked.clear();
        participants.answers.clear();
        store = spy(new InMemTransactionMetadataStoreProvider()
                .openStore(TC_ID, null, null, null, null, 0, null, null).get());
        PulsarService pulsar = mock(PulsarService.class);
        BrokerService brokerService = mock(BrokerService.class);
        TransactionMetadataStoreProvider storeProvider = mock(TransactionMetadataStoreProvider.class);
        when(storeProvider.openStore(any(), any(), any(), any(), any(), anyLong(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(store));
        when(pulsar.getBrokerService()).thenReturn(brokerService);
        when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
        when(pulsar.getConfig()).thenReturn(new ServiceConfiguration());
        ManagedLedgerStorage managedLedgerStorage = mock(ManagedLedgerStorage.class);
        ManagedLedgerStorageClass storageClass = mock(ManagedLedgerStorageClass.class);
        when(pulsar.getManagedLedgerStorage()).thenReturn(managedLedgerStorage);
        when(managedLedgerStorage.getManagedLedgerStorageClass(any())).thenReturn(Optional.of(storageClass));
        when(storageClass.getManagedLedgerFactory()).thenReturn(mock(ManagedLedgerFactory.class));
        when(brokerService.checkTopicNsOwnership(anyString())).thenReturn(CompletableFuture.completedFuture(null));
        when(brokerService.getManagedLedgerConfig(any(TopicName.class)))
                .thenReturn(CompletableFuture.completedFuture(new ManagedLedgerConfig()));
        timer = new HashedWheelTimer();
        service = new TransactionMetadataStoreService(storeProvider, pulsar, participants, timer);
        service.handleTcClientConnect(TC_ID).get(10, TimeUnit.SECONDS);

        txnID = service.newTransaction(TC_ID, 60_000, null).get();
        service.addProducedPartitionToTxn(txnID, List.of("a", "b")).get();
        service.addAckedPartitionToTxn(txnID, List.of(subscription("a", "sub1"), subscription("a", "sub2"))).get();
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() {
        if (service != null) {
            service.close();
        }
        if (timer != null) {
            timer.stop();
        }
    }

    @DataProvider
    public Object[][] actions() {
        return new Object[][] {{TxnAction.COMMIT, TxnStatus.COMMITTED}, {TxnAction.ABORT, TxnStatus.ABORTED}};
    }

    @Test(dataProvider = "actions", timeOut = 30000)
    public void testRetryAsksOnlyParticipantsThatHaveNotConfirmed(TxnAction action, TxnStatus ended)
            throws Exception {
        CompletableFuture<TxnID> lateAnswer = new CompletableFuture<>();
        participants.answer("a", lateAnswer);
        // Terminated meanwhile, so each later request would fail
        participants.answer("a", failure());
        participants.answer("b", failure());
        participants.answer("b", CompletableFuture.failedFuture(
                new TransactionBufferClientException.RequestTimeoutException()));
        participants.answer("a/sub2", failure());

        CompletableFuture<Void> end = service.endTransaction(txnID, action.getValue(), false);
        // Topic a confirms after topic b and a subscription have failed
        Awaitility.await().untilAsserted(() -> assertThat(participants.asked).hasSize(4));
        lateAnswer.complete(txnID);
        end.get(20, TimeUnit.SECONDS);

        assertThat(participants.asked).containsExactlyInAnyOrder(action + " a", action + " a/sub1",
                action + " a/sub2", action + " a/sub2", action + " b", action + " b", action + " b");
        assertThat(store.getTxnStatus(txnID).get()).isEqualTo(ended);
    }

    @Test(dataProvider = "actions", timeOut = 30000)
    public void testRetryAfterFailedUpdateOfStatusAsksNobody(TxnAction action, TxnStatus ended) throws Exception {
        doReturn(CompletableFuture.failedFuture(new ManagedLedgerException("injected"))).doCallRealMethod()
                .when(store).updateTxnStatus(any(), eq(ended), any(), anyBoolean());

        service.endTransaction(txnID, action.getValue(), false).get(20, TimeUnit.SECONDS);

        assertThat(participants.asked).containsExactlyInAnyOrder(action + " a", action + " b", action + " a/sub1",
                action + " a/sub2");
        assertThat(store.getTxnStatus(txnID).get()).isEqualTo(ended);
    }

    /** What is confirmed is known only as long as one end is retried, so a new one asks everyone again. */
    @Test(timeOut = 30000)
    public void testNewEndAsksEveryoneAgain() throws Exception {
        participants.answer("b", CompletableFuture.failedFuture(new IllegalStateException("not retried")));
        assertThat(service.endTransaction(txnID, TxnAction.COMMIT_VALUE, false))
                .failsWithin(10, TimeUnit.SECONDS).withThrowableOfType(ExecutionException.class);
        participants.asked.clear();

        service.endTransaction(txnID, TxnAction.COMMIT_VALUE, false).get(20, TimeUnit.SECONDS);

        assertThat(participants.asked).containsExactlyInAnyOrder("COMMIT a", "COMMIT b", "COMMIT a/sub1",
                "COMMIT a/sub2");
    }

    private static TransactionSubscription subscription(String topic, String subscription) {
        return TransactionSubscription.builder().topic(topic).subscription(subscription).build();
    }

    private static CompletableFuture<TxnID> failure() {
        return CompletableFuture.failedFuture(new PulsarClientException.BrokerPersistenceException("injected"));
    }

    /** Records the requests, and confirms each one that has no other answer. */
    private static class Participants implements TransactionBufferClient {
        final List<String> asked = new CopyOnWriteArrayList<>();
        final Map<String, Queue<CompletableFuture<TxnID>>> answers = new ConcurrentHashMap<>();

        void answer(String participant, CompletableFuture<TxnID> answer) {
            answers.computeIfAbsent(participant, __ -> new ConcurrentLinkedQueue<>()).add(answer);
        }

        private CompletableFuture<TxnID> ask(TxnAction action, String participant, long mostBits, long leastBits) {
            asked.add(action + " " + participant);
            Queue<CompletableFuture<TxnID>> prepared = answers.get(participant);
            CompletableFuture<TxnID> answer = prepared == null ? null : prepared.poll();
            return answer != null ? answer : CompletableFuture.completedFuture(new TxnID(mostBits, leastBits));
        }

        @Override
        public CompletableFuture<TxnID> commitTxnOnTopic(String topic, long mostBits, long leastBits,
                                                         long lowWaterMark) {
            return ask(TxnAction.COMMIT, topic, mostBits, leastBits);
        }

        @Override
        public CompletableFuture<TxnID> abortTxnOnTopic(String topic, long mostBits, long leastBits,
                                                        long lowWaterMark) {
            return ask(TxnAction.ABORT, topic, mostBits, leastBits);
        }

        @Override
        public CompletableFuture<TxnID> commitTxnOnSubscription(String topic, String subscription, long mostBits,
                                                                long leastBits, long lowWaterMark) {
            return ask(TxnAction.COMMIT, topic + "/" + subscription, mostBits, leastBits);
        }

        @Override
        public CompletableFuture<TxnID> abortTxnOnSubscription(String topic, String subscription, long mostBits,
                                                               long leastBits, long lowWaterMark) {
            return ask(TxnAction.ABORT, topic + "/" + subscription, mostBits, leastBits);
        }

        @Override
        public void close() {
        }

        @Override
        public int getAvailableRequestCredits() {
            return 0;
        }

        @Override
        public int getPendingRequestsCount() {
            return 0;
        }
    }
}
