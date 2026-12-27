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
package org.apache.pulsar.broker.transaction.buffer;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.commons.collections4.map.LinkedMap;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.TransactionTestBase;
import org.apache.pulsar.broker.transaction.buffer.impl.TopicTransactionBuffer;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckHandle;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleImpl;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.apache.pulsar.transaction.coordinator.TransactionMetadataStore;
import org.apache.pulsar.transaction.coordinator.TransactionMetadataStoreState;
import org.apache.pulsar.transaction.coordinator.impl.MLTransactionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Pulsar client transaction test.
 */
@CustomLog
@Test(groups = "broker")
public class TransactionLowWaterMarkTest extends TransactionTestBase {

    private static final String TOPIC = "persistent://" + NAMESPACE1 + "/test-topic";

    @BeforeMethod(alwaysRun = true)
    protected void setup() throws Exception {
        setUpBase(1, 16, TOPIC, 0);

        Map<TransactionCoordinatorID, TransactionMetadataStore> stores =
                getPulsarServiceList().get(0).getTransactionMetadataStoreService().getStores();
        Awaitility.await().until(() -> {
            if (stores.size() == 16) {
                for (TransactionCoordinatorID transactionCoordinatorID : stores.keySet()) {
                    if (((MLTransactionMetadataStore) stores.get(transactionCoordinatorID)).getState()
                            != TransactionMetadataStoreState.State.Ready) {
                        return false;
                    }
                }
                return true;
            } else {
                return false;
            }
        });
    }

    @AfterMethod(alwaysRun = true)
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testTransactionBufferLowWaterMark() throws Exception {
        Transaction txn = pulsarClient.newTransaction()
                .withTransactionTimeout(5, TimeUnit.SECONDS)
                .build().get();

        @Cleanup
        Producer<byte[]> producer = pulsarClient
                .newProducer()
                .topic(TOPIC)
                .sendTimeout(0, TimeUnit.SECONDS)
                .enableBatching(false)
                .create();

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(TOPIC)
                .subscriptionName("test")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscriptionType(SubscriptionType.Failover)
                .subscribe();
        final String test1 = "test1";
        final String test2 = "test2";
        final String test3 = "test3";

        producer.newMessage(txn).value(test1.getBytes()).send();
        txn.commit().get();

        Message<byte[]> message = consumer.receive(2, TimeUnit.SECONDS);
        assertEquals(new String(message.getData()), test1);

        message = consumer.receive(2, TimeUnit.SECONDS);
        assertNull(message);

        Field field = TransactionImpl.class.getDeclaredField("state");
        field.setAccessible(true);
        field.set(txn, TransactionImpl.State.OPEN);
        producer.newMessage(txn).value(test2.getBytes()).send();
        try {
            txn.commit().get();
            Assert.fail("The commit operation should be failed.");
        } catch (Exception e){
            Assert.assertTrue(e.getCause()
                    instanceof TransactionCoordinatorClientException.TransactionNotFoundException);
        }

        PartitionedTopicMetadata partitionedTopicMetadata =
                ((PulsarClientImpl) pulsarClient).getLookup()
                        .getPartitionedTopicMetadata(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN, false)
                        .get();
        Transaction lowWaterMarkTxn = null;
        for (int i = 0; i < partitionedTopicMetadata.partitions; i++) {
            lowWaterMarkTxn = pulsarClient.newTransaction()
                    .withTransactionTimeout(5, TimeUnit.SECONDS)
                    .build().get();
            if (((TransactionImpl) lowWaterMarkTxn).getTxnIdMostBits() == ((TransactionImpl) txn).getTxnIdMostBits()) {
                break;
            }
        }

        if (lowWaterMarkTxn != null
                && ((TransactionImpl) lowWaterMarkTxn).getTxnIdMostBits()
                == ((TransactionImpl) txn).getTxnIdMostBits()) {
            producer.newMessage(lowWaterMarkTxn).value(test3.getBytes()).send();

            message = consumer.receive(2, TimeUnit.SECONDS);
            assertNull(message);

            lowWaterMarkTxn.commit().get();

            message = consumer.receive();
            assertEquals(new String(message.getData()), test3);

        } else {
            fail();
        }

    }

    @Test
    public void testPendingAckLowWaterMark() throws Exception {
        String subName = "test";
        Transaction txn = pulsarClient.newTransaction()
                .withTransactionTimeout(5, TimeUnit.SECONDS)
                .build().get();

        @Cleanup
        Producer<byte[]> producer = pulsarClient
                .newProducer()
                .topic(TOPIC)
                .sendTimeout(0, TimeUnit.SECONDS)
                .enableBatching(false)
                .create();

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(TOPIC)
                .subscriptionName(subName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscriptionType(SubscriptionType.Failover)
                .subscribe();
        final String test1 = "test1";
        final String test2 = "test2";
        final String test3 = "test3";

        producer.send(test1.getBytes());
        producer.send(test2.getBytes());
        producer.send(test3.getBytes());

        Message<byte[]> message = consumer.receive(2, TimeUnit.SECONDS);
        assertEquals(new String(message.getData()), test1);
        consumer.acknowledgeAsync(message.getMessageId(), txn).get();
        LinkedMap<TxnID, HashMap<Position, Position>> individualAckOfTransaction = null;

        for (int i = 0; i < getPulsarServiceList().size(); i++) {
            final var topics = getPulsarServiceList().get(i).getBrokerService().getTopics();
            CompletableFuture<Optional<Topic>> completableFuture = topics.get(TOPIC);
            if (completableFuture != null) {
                Optional<Topic> topic = completableFuture.get();
                if (topic.isPresent()) {
                    PersistentSubscription persistentSubscription = (PersistentSubscription) topic.get()
                            .getSubscription(subName);
                    var field = PersistentSubscription.class.getDeclaredField("pendingAckHandle");
                    field.setAccessible(true);
                    PendingAckHandleImpl pendingAckHandle = (PendingAckHandleImpl) field.get(persistentSubscription);
                    field = PendingAckHandleImpl.class.getDeclaredField("individualAckOfTransaction");
                    field.setAccessible(true);
                    @SuppressWarnings("unchecked")
                    LinkedMap<TxnID, HashMap<Position, Position>> map =
                            (LinkedMap<TxnID, HashMap<Position, Position>>) field.get(pendingAckHandle);
                    individualAckOfTransaction = map;
                }
            }
        }

        assertTrue(individualAckOfTransaction.containsKey(new TxnID(((TransactionImpl) txn).getTxnIdMostBits(),
                ((TransactionImpl) txn).getTxnIdLeastBits())));
        txn.commit().get();
        Field field = TransactionImpl.class.getDeclaredField("state");
        field.setAccessible(true);
        field.set(txn, TransactionImpl.State.OPEN);
        assertFalse(individualAckOfTransaction.containsKey(new TxnID(((TransactionImpl) txn).getTxnIdMostBits(),
                ((TransactionImpl) txn).getTxnIdLeastBits())));

        message = consumer.receive();
        assertEquals(new String(message.getData()), test2);
        consumer.acknowledgeAsync(message.getMessageId(), txn).get();
        assertTrue(individualAckOfTransaction.containsKey(new TxnID(((TransactionImpl) txn).getTxnIdMostBits(),
                ((TransactionImpl) txn).getTxnIdLeastBits())));

        PartitionedTopicMetadata partitionedTopicMetadata =
                ((PulsarClientImpl) pulsarClient).getLookup()
                        .getPartitionedTopicMetadata(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN, false)
                        .get();
        Transaction lowWaterMarkTxn = null;
        for (int i = 0; i < partitionedTopicMetadata.partitions; i++) {
            lowWaterMarkTxn = pulsarClient.newTransaction()
                    .withTransactionTimeout(5, TimeUnit.SECONDS)
                    .build().get();
            if (((TransactionImpl) lowWaterMarkTxn).getTxnIdMostBits() == ((TransactionImpl) txn).getTxnIdMostBits()) {
                break;
            }
        }

        if (lowWaterMarkTxn != null
                && ((TransactionImpl) lowWaterMarkTxn).getTxnIdMostBits()
                == ((TransactionImpl) txn).getTxnIdMostBits()) {
            producer.newMessage(lowWaterMarkTxn).value(test3.getBytes()).send();

            message = consumer.receive(2, TimeUnit.SECONDS);
            assertEquals(new String(message.getData()), test3);
            consumer.acknowledgeAsync(message.getMessageId(), lowWaterMarkTxn).get();

            assertTrue(individualAckOfTransaction.containsKey(new TxnID(((TransactionImpl) txn).getTxnIdMostBits(),
                    ((TransactionImpl) txn).getTxnIdLeastBits())));

            assertTrue(individualAckOfTransaction
                    .containsKey(new TxnID(((TransactionImpl) lowWaterMarkTxn).getTxnIdMostBits(),
                            ((TransactionImpl) lowWaterMarkTxn).getTxnIdLeastBits())));
            lowWaterMarkTxn.commit().get();

            assertFalse(individualAckOfTransaction.containsKey(new TxnID(((TransactionImpl) txn).getTxnIdMostBits(),
                    ((TransactionImpl) txn).getTxnIdLeastBits())));

            assertFalse(individualAckOfTransaction
                    .containsKey(new TxnID(((TransactionImpl) lowWaterMarkTxn).getTxnIdMostBits(),
                            ((TransactionImpl) lowWaterMarkTxn).getTxnIdLeastBits())));

        } else {
            fail();
        }
    }

    @DataProvider
    public Object[][] ackTypes() {
        return new Object[][] {{AckType.Individual}, {AckType.Cumulative}};
    }

    /** With the low water marks of the real coordinator, while another transaction is open and after its end. */
    @Test(dataProvider = "ackTypes")
    public void testLowWaterMarkReleasesAckAfterEndOfTransaction(AckType ackType) throws Exception {
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(TOPIC).subscriptionName("late-ack")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscriptionType(SubscriptionType.Failover).subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(TOPIC).enableBatching(false).create();
        List<MessageIdAdv> ids = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            producer.send(new byte[] {(byte) i});
            ids.add((MessageIdAdv) consumer.receive(10, TimeUnit.SECONDS).getMessageId());
        }
        PendingAckHandle handle = getPulsarServiceList().get(0).getBrokerService().getTopicIfExists(TOPIC).get()
                .map(topic -> ((PersistentTopic) topic).getSubscription("late-ack")).orElseThrow()
                .getPendingAckHandle();

        Transaction open = newTransaction(null);
        consumer.acknowledgeAsync(ids.get(0), open).get(10, TimeUnit.SECONDS);
        Transaction aborted = newTransaction(open);
        aborted.abort().get(10, TimeUnit.SECONDS);
        Position late = PositionFactory.create(ids.get(1).getLedgerId(), ids.get(1).getEntryId());
        if (ackType == AckType.Cumulative) {
            handle.cumulativeAcknowledgeMessage(aborted.getTxnID(), List.of(late)).get(10, TimeUnit.SECONDS);
        } else {
            handle.individualAcknowledgeMessage(aborted.getTxnID(), List.of(MutablePair.of(late, 1)))
                    .get(10, TimeUnit.SECONDS);
        }

        Transaction next = newTransaction(open);
        consumer.acknowledgeAsync(ids.get(2), next).get(10, TimeUnit.SECONDS);
        next.commit().get(10, TimeUnit.SECONDS);
        Awaitility.await().during(1, TimeUnit.SECONDS).untilAsserted(() -> {
            assertNotNull(handle.getPositionInPendingAck(
                    PositionFactory.create(ids.get(0).getLedgerId(), ids.get(0).getEntryId())));
            assertTrue(holdsAck(handle, ackType, aborted, late));
        });
        open.commit().get(10, TimeUnit.SECONDS);

        next = newTransaction(open);
        consumer.acknowledgeAsync(ids.get(3), next).get(10, TimeUnit.SECONDS);
        next.commit().get(10, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> assertFalse(holdsAck(handle, ackType, aborted, late)));
        // Only the late ack was released
        consumer.close();
        @Cleanup
        Consumer<byte[]> reconnected = pulsarClient.newConsumer().topic(TOPIC).subscriptionName("late-ack")
                .subscriptionType(SubscriptionType.Failover).subscribe();
        assertEquals(reconnected.receive(10, TimeUnit.SECONDS).getMessageId(), ids.get(1));
        assertNull(reconnected.receive(2, TimeUnit.SECONDS));
    }

    /**
     * An application that acknowledges only cumulatively and in transactions gets a conflict with the ack of an ended
     * transaction. The client then aborts the transaction, and this has to release the ack.
     */
    @Test
    public void testFailedCumulativeAckReleasesAckOfEndedTransaction() throws Exception {
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(TOPIC).subscriptionName("only-cumulative")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscriptionType(SubscriptionType.Failover).subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(TOPIC).enableBatching(false).create();
        List<MessageIdAdv> ids = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            producer.send(new byte[] {(byte) i});
            ids.add((MessageIdAdv) consumer.receive(10, TimeUnit.SECONDS).getMessageId());
        }
        PendingAckHandle handle = getPulsarServiceList().get(0).getBrokerService().getTopicIfExists(TOPIC).get()
                .map(topic -> ((PersistentTopic) topic).getSubscription("only-cumulative")).orElseThrow()
                .getPendingAckHandle();
        Transaction ended = newTransaction(null);
        ended.abort().get(10, TimeUnit.SECONDS);
        Position position = PositionFactory.create(ids.get(0).getLedgerId(), ids.get(0).getEntryId());
        handle.cumulativeAcknowledgeMessage(ended.getTxnID(), List.of(position)).get(10, TimeUnit.SECONDS);

        Transaction failed = newTransaction(ended);
        assertThrows(ExecutionException.class,
                () -> consumer.acknowledgeCumulativeAsync(ids.get(1), failed).get(10, TimeUnit.SECONDS));
        assertTrue(holdsAck(handle, AckType.Cumulative, ended, position));
        assertThrows(ExecutionException.class, () -> failed.commit().get(10, TimeUnit.SECONDS));
        Awaitility.await().untilAsserted(() -> assertFalse(holdsAck(handle, AckType.Cumulative, ended, position)));

        Transaction next = newTransaction(ended);
        consumer.acknowledgeCumulativeAsync(ids.get(1), next).get(10, TimeUnit.SECONDS);
        next.commit().get(10, TimeUnit.SECONDS);
        consumer.close();
        @Cleanup
        Consumer<byte[]> reconnected = pulsarClient.newConsumer().topic(TOPIC).subscriptionName("only-cumulative")
                .subscriptionType(SubscriptionType.Failover).subscribe();
        assertEquals(reconnected.receive(10, TimeUnit.SECONDS).getMessageId(), ids.get(2));
    }

    private static boolean holdsAck(PendingAckHandle handle, AckType ackType, Transaction txn, Position position) {
        return ackType == AckType.Cumulative
                ? handle.getTransactionInPendingAckStats(txn.getTxnID()).cumulativeAckPosition != null
                : handle.getPositionInPendingAck(position) != null;
    }

    /** Creates a transaction with the coordinator of another one, if there is one. */
    private Transaction newTransaction(Transaction sameCoordinator) throws Exception {
        for (int i = 0; i < 64; i++) {
            Transaction txn = pulsarClient.newTransaction().withTransactionTimeout(1, TimeUnit.MINUTES).build().get();
            if (sameCoordinator == null
                    || txn.getTxnID().getMostSigBits() == sameCoordinator.getTxnID().getMostSigBits()) {
                return txn;
            }
            txn.abort().get(10, TimeUnit.SECONDS);
        }
        throw new AssertionError("No transaction of the same coordinator");
    }

    @Test
    public void testTBLowWaterMarkEndToEnd() throws Exception {
        Transaction txn1 = pulsarClient.newTransaction()
                .withTransactionTimeout(500, TimeUnit.SECONDS)
                .build().get();
        Transaction txn2 = pulsarClient.newTransaction()
                .withTransactionTimeout(500, TimeUnit.SECONDS)
                .build().get();
        while (txn2.getTxnID().getMostSigBits() != txn1.getTxnID().getMostSigBits()) {
            txn2 = pulsarClient.newTransaction()
                    .withTransactionTimeout(500, TimeUnit.SECONDS)
                    .build().get();
        }

        @Cleanup
        Producer<byte[]> producer = pulsarClient
                .newProducer()
                .topic(TOPIC)
                .sendTimeout(0, TimeUnit.SECONDS)
                .enableBatching(false)
                .create();

        producer.newMessage(txn1).send();
        producer.newMessage(txn2).send();

        txn1.commit().get();
        txn2.commit().get();

        Field field = TransactionImpl.class.getDeclaredField("state");
        field.setAccessible(true);
        field.set(txn1, TransactionImpl.State.OPEN);

        PersistentTopic t = (PersistentTopic) getPulsarServiceList().get(0)
                .getBrokerService()
                .getTopic(TopicName.get(TOPIC).toString(), false)
                .get()
                .orElseThrow();
        try {
            producer.newMessage(txn1).send();
            fail();
        } catch (PulsarClientException.NotAllowedException ignore) {
            // no-op
        }

        assertEquals(t.getPendingWriteOps().get(), 0);
    }

    @Test
    public void testLowWaterMarkForDifferentTC() throws Exception {
        String subName = "sub";
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(TOPIC)
                .sendTimeout(0, TimeUnit.SECONDS)
                .create();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(TOPIC)
                .subscriptionName(subName)
                .subscribe();

        Transaction txn1 = pulsarClient.newTransaction()
                .withTransactionTimeout(500, TimeUnit.SECONDS)
                .build().get();
        Transaction txn2 = pulsarClient.newTransaction()
                .withTransactionTimeout(500, TimeUnit.SECONDS)
                .build().get();
        while (txn2.getTxnID().getMostSigBits() == txn1.getTxnID().getMostSigBits()) {
            txn2 = pulsarClient.newTransaction()
                    .withTransactionTimeout(500, TimeUnit.SECONDS)
                    .build().get();
        }
        Transaction txn3 = pulsarClient.newTransaction()
                .withTransactionTimeout(500, TimeUnit.SECONDS)
                .build().get();
        while (txn3.getTxnID().getMostSigBits() != txn2.getTxnID().getMostSigBits()) {
            txn3 = pulsarClient.newTransaction()
                    .withTransactionTimeout(500, TimeUnit.SECONDS)
                    .build().get();
        }

        Transaction txn4 = pulsarClient.newTransaction()
                .withTransactionTimeout(500, TimeUnit.SECONDS)
                .build().get();
        while (txn4.getTxnID().getMostSigBits() != txn1.getTxnID().getMostSigBits()) {
            txn4 = pulsarClient.newTransaction()
                    .withTransactionTimeout(500, TimeUnit.SECONDS)
                    .build().get();
        }

        for (int i = 0; i < 10; i++) {
            producer.newMessage().send();
        }

        producer.newMessage(txn1).send();
        producer.newMessage(txn2).send();
        producer.newMessage(txn3).send();
        producer.newMessage(txn4).send();

        Message<byte[]> message1 = consumer.receive(5, TimeUnit.SECONDS);
        consumer.acknowledgeAsync(message1.getMessageId(), txn1);
        Message<byte[]> message2 = consumer.receive(5, TimeUnit.SECONDS);
        consumer.acknowledgeAsync(message2.getMessageId(), txn2);
        Message<byte[]> message3 = consumer.receive(5, TimeUnit.SECONDS);
        consumer.acknowledgeAsync(message3.getMessageId(), txn3);
        Message<byte[]> message4 = consumer.receive(5, TimeUnit.SECONDS);
        consumer.acknowledgeAsync(message4.getMessageId(), txn4);

        txn1.commit().get();
        txn2.commit().get();

        Field field = TransactionImpl.class.getDeclaredField("state");
        field.setAccessible(true);
        field.set(txn1, TransactionImpl.State.OPEN);
        field.set(txn2, TransactionImpl.State.OPEN);

        producer.newMessage(txn1).send();
        producer.newMessage(txn2).send();

        Message<byte[]> message5 = consumer.receive(5, TimeUnit.SECONDS);
        consumer.acknowledgeAsync(message5.getMessageId(), txn1);
        Message<byte[]> message6 = consumer.receive(5, TimeUnit.SECONDS);
        consumer.acknowledgeAsync(message6.getMessageId(), txn2);

        txn3.commit().get();
        TxnID txnID1 = txn1.getTxnID();
        TxnID txnID2 = txn2.getTxnID();
        Awaitility.await().untilAsserted(() -> {
            assertTrue(checkTxnIsOngoingInTP(txnID1, subName));
            assertTrue(checkTxnIsOngoingInTP(txnID2, subName));
            assertTrue(checkTxnIsOngoingInTB(txnID1));
            assertTrue(checkTxnIsOngoingInTB(txnID2));
        });

        txn4.commit().get();

        Awaitility.await().untilAsserted(() -> {
            assertFalse(checkTxnIsOngoingInTP(txnID1, subName));
            assertFalse(checkTxnIsOngoingInTP(txnID2, subName));
            assertFalse(checkTxnIsOngoingInTB(txnID1));
            assertFalse(checkTxnIsOngoingInTB(txnID2));
        });
    }

    private boolean checkTxnIsOngoingInTP(TxnID txnID, String subName) throws Exception {
        PersistentTopic persistentTopic = (PersistentTopic) getPulsarServiceList().get(0)
                .getBrokerService()
                .getTopic(TopicName.get(TOPIC).toString(), false)
                .get().get();

        PersistentSubscription persistentSubscription = persistentTopic.getSubscription(subName);

        Field field1 = PersistentSubscription.class.getDeclaredField("pendingAckHandle");
        field1.setAccessible(true);
        PendingAckHandleImpl pendingAckHandle = (PendingAckHandleImpl) field1.get(persistentSubscription);

        Field field2 = PendingAckHandleImpl.class.getDeclaredField("individualAckOfTransaction");
        field2.setAccessible(true);
        @SuppressWarnings("unchecked")
        LinkedMap<TxnID, HashMap<Position, Position>> individualAckOfTransaction =
                (LinkedMap<TxnID, HashMap<Position, Position>>) field2.get(pendingAckHandle);
        return individualAckOfTransaction.containsKey(txnID);
    }

    private boolean checkTxnIsOngoingInTB(TxnID txnID) throws Exception {
        PersistentTopic persistentTopic = (PersistentTopic) getPulsarServiceList().get(0)
                .getBrokerService()
                .getTopic(TopicName.get(TOPIC).toString(), false)
                .get().get();

        TopicTransactionBuffer topicTransactionBuffer =
                (TopicTransactionBuffer) persistentTopic.getTransactionBuffer();
        Field field3 = TopicTransactionBuffer.class.getDeclaredField("ongoingTxns");
        field3.setAccessible(true);
        @SuppressWarnings("unchecked")
        LinkedMap<TxnID, Position> ongoingTxns =
                (LinkedMap<TxnID, Position>) field3.get(topicTransactionBuffer);
        return ongoingTxns.containsKey(txnID);

    }

}
