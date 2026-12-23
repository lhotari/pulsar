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

import static org.apache.pulsar.broker.BrokerTestUtil.newUniqueName;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.PulsarMockLedgerHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks.TerminateCallback;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.service.BrokerServiceException.ProducerFencedException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicFencedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicTerminatedException;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.EntryBucketBatcherBuilder;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.ScalableTopicConstants;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.MockZooKeeper;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A producer of a scalable topic that lost the answers to its messages sends them to the terminated topic again. The
 * topic answers which of them it has, since the producer sends the others to another segment.
 */
@Test(groups = "broker")
public class TerminatedTopicDeduplicationTest extends MockedPulsarServiceBaseTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(20);
    private static final TransportCnx ACTIVE_CONNECTION = mockConnection(true);

    private final List<PulsarClient> clients = new ArrayList<>();

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        conf.setBrokerDeduplicationEnabled(true);
        conf.setBrokerDeleteInactiveTopicsEnabled(false);
        internalSetup();
        setupDefaultTenantAndNamespace();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        internalCleanup();
    }

    @AfterMethod(alwaysRun = true)
    public void closeClients() throws Exception {
        for (PulsarClient client : clients) {
            client.shutdown();
        }
        clients.clear();
    }

    @DataProvider
    public static Object[][] reloads() {
        return new Object[][] {{false}, {true}};
    }

    @DataProvider
    public static Object[][] topicsOfScalableTopics() {
        return new Object[][] {{true, false}, {true, true}, {false, false}};
    }

    /** With a reload, another broker instance of the topic gives the answers. */
    @Test(dataProvider = "topicsOfScalableTopics")
    public void testAnswersMessagesSentAgain(boolean segment, boolean reload) throws Exception {
        String topicName = segment ? newSegment() : newLegacySegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        producer.send(bytes("answered"));
        LostAnswersHandler.loseAnswers(producer, 3);
        List<CompletableFuture<MessageId>> sends = send(producer, 5);
        awaitStored(topicName, 4);

        terminate(topicName);
        if (reload) {
            topic(topicName).close().get();
        }
        reconnect(producer);

        assertStored(sends.subList(0, 3));
        assertTerminated(sends.subList(3, 5));
        assertThat(producer.getConnectionHandler().getEpoch()).as("connections after the first one").isEqualTo(1);
        assertThat(topic(topicName).getManagedLedger().getNumberOfEntries()).isEqualTo(4);
        Awaitility.await().untilAsserted(() -> assertThat(topic(topicName).getProducers()).isEmpty());
    }

    @Test
    public void testAnswersNewMessagesAfterTheOnesSentAgain() throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        LostAnswersHandler.loseAnswers(producer, 2);
        List<CompletableFuture<MessageId>> sends = send(producer, 2);
        awaitStored(topicName, 2);
        terminate(topicName);
        reconnect(producer);
        assertStored(sends);

        assertTerminated(send(producer, 2));
        assertThat(producer.getConnectionHandler().getEpoch()).as("connections after the first one").isEqualTo(1);
    }

    @Test
    public void testAnswersChunkedMessages() throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> {
            conf.setChunkingEnabled(true);
            conf.setChunkMaxMessageSize(100);
        });
        // All of the first message, and the second one without its last chunk
        LostAnswersHandler.loseAnswers(producer, 5);
        CompletableFuture<MessageId> complete = producer.sendAsync(new byte[250]);
        CompletableFuture<MessageId> incomplete = producer.sendAsync(new byte[250]);
        awaitStored(topicName, 5);

        terminate(topicName);
        reconnect(producer);

        assertStored(List.of(complete));
        assertTerminated(List.of(incomplete));
        assertThat(topic(topicName).getManagedLedger().getNumberOfEntries()).isEqualTo(5);
    }

    @Test
    public void testAnswersEntryBucketBatches() throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> {
            conf.setBatchingEnabled(true);
            conf.setBatchingMaxPublishDelayMicros(Duration.ofMinutes(1).toNanos() / 1000);
            conf.setBatcherBuilder(new EntryBucketBatcherBuilder(List.of()));
        });
        LostAnswersHandler.loseAnswers(producer, 1);
        List<CompletableFuture<MessageId>> stored = send(producer, 3);
        producer.flushAsync();
        List<CompletableFuture<MessageId>> notStored = send(producer, 3);
        producer.flushAsync();
        awaitStored(topicName, 1);

        terminate(topicName);
        reconnect(producer);

        assertStored(stored);
        assertTerminated(notStored);
    }

    /** An application that sets the sequence IDs starts again, and sends its messages in another batch than before. */
    @Test(dataProvider = "reloads")
    public void testAnswersBatchByItsLastMessage(boolean lastMessageStored) throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> previous = newProducer(topicName, conf -> conf.setProducerName("application"));
        previous.newMessage().sequenceId(3).value(bytes("3")).send();
        previous.newMessage().sequenceId(4).value(bytes("4")).send();
        previous.close();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> {
            conf.setProducerName("application");
            conf.setBatchingEnabled(true);
            conf.setBatchingMaxPublishDelayMicros(Duration.ofMinutes(1).toNanos() / 1000);
        });
        LostAnswersHandler.loseAnswers(producer, 0);
        List<CompletableFuture<MessageId>> batch =
                lastMessageStored ? sendWithSequenceIds(producer, 3, 4) : sendWithSequenceIds(producer, 3, 4, 5);
        producer.flushAsync();

        terminate(topicName);
        reconnect(producer);

        if (lastMessageStored) {
            assertStored(batch);
        } else {
            assertTerminated(batch);
        }
    }

    /**
     * The first add that fails disconnects the producer, while its other ones still fail. The two happen in different
     * threads. With many adds, some of them almost certainly fail after the producer was removed from the topic, but a
     * broker that handles these wrongly can pass by chance.
     */
    @Test(dataProvider = "reloads")
    public void testAddsThatFailTogether(boolean learnsFromTerminatedTopic) throws Exception {
        String topicName = learnsFromTerminatedTopic
                ? newSegment() : "persistent://public/default/" + newUniqueName("terminated");
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        PersistentTopic topic = topic(topicName);
        CompletableFuture<Void> bookKeeperAnswer = pulsarTestContext.getMockBookKeeper().addEntryResponseGate();
        CompletableFuture<MessageId> stored = producer.sendAsync(bytes("stored"));
        Producer publisher = topic.getProducers().get(producer.getProducerName());
        Awaitility.await().untilAsserted(() -> assertThat(publisher.getPendingPublishAcks()).isEqualTo(1));
        // Only the ledger: the termination of the topic would disconnect the producer
        CompletableFuture<Position> ledgerTerminated = terminateLedger(topic);
        assertThat(topic.getManagedLedger().isTerminated()).isTrue();
        Queue<ServerError> errors = new ConcurrentLinkedQueue<>();
        AtomicBoolean connectedAgain = new AtomicBoolean();
        ChannelHandlerContext cnx = producer.getClientCnx().ctx();
        cnx.pipeline().addBefore(cnx.name(), "errors", new ChannelInboundHandlerAdapter() {
            @Override
            public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
                ByteBuf frame = ((ByteBuf) msg).duplicate();
                BaseCommand command = new BaseCommand();
                command.parseFrom(frame, (int) frame.readUnsignedInt());
                if (command.hasProducerSuccess()) {
                    connectedAgain.set(true);
                } else if (command.hasSendError() && !connectedAgain.get()) {
                    errors.add(command.getSendError().getError());
                }
                super.channelRead(ctx, msg);
            }
        });
        // They wait for the first one, and fail one after the other in the managed ledger's thread
        int count = 500;
        List<CompletableFuture<MessageId>> failing = send(producer, count);
        Awaitility.await().untilAsserted(() -> assertThat(publisher.getPendingPublishAcks()).isEqualTo(count + 1));

        bookKeeperAnswer.complete(null);

        assertThat(ledgerTerminated).succeedsWithin(TIMEOUT);
        assertStored(List.of(stored));
        assertTerminated(failing);
        Awaitility.await().untilAsserted(() -> assertThat(errors).hasSize(count));
        assertThat(errors).containsOnly(
                learnsFromTerminatedTopic ? ServerError.PersistenceError : ServerError.TopicTerminatedError);
    }

    /** The producer may have no message in the topic when the answer to its first one is still open. */
    @Test(dataProvider = "reloads")
    public void testNoAnswerBeforePendingAddIsResolved(boolean firstMessage) throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        if (!firstMessage) {
            producer.send(bytes("answered"));
        }
        PersistentTopic topic = topic(topicName);
        CompletableFuture<Void> bookKeeperAdd = pulsarTestContext.getMockBookKeeper().promiseAfter(0);
        CompletableFuture<MessageId> send = sendWhoseAddIsPending(producer, topic);

        terminate(topicName);

        Awaitility.await().during(Duration.ofSeconds(1)).atMost(TIMEOUT)
                .untilAsserted(() -> assertThat(send).isNotDone());
        bookKeeperAdd.completeExceptionally(BKException.create(BKException.Code.LedgerClosedException));
        assertTerminated(List.of(send));
        assertThat(topic(topicName)).as("topic").isSameAs(topic);
    }

    /** The ledger has the message, although its add isn't confirmed: the topic has to be loaded again to know it. */
    @Test
    public void testAnswersStoredMessageWhoseAddIsPending() throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        PersistentTopic topic = topic(topicName);
        CompletableFuture<Void> bookKeeperAnswer = pulsarTestContext.getMockBookKeeper().addEntryResponseGate();
        CompletableFuture<MessageId> send = sendWhoseAddIsPending(producer, topic);
        PulsarMockLedgerHandle ledger = pulsarTestContext.getMockBookKeeper().getLedgerMap()
                .get(topic.getManagedLedger().getLastConfirmedEntry().getLedgerId());
        Awaitility.await().untilAsserted(() -> assertThat(ledger.getLastAddConfirmed()).isZero());

        terminate(topicName);

        assertStored(List.of(send));
        assertThat(topic(topicName)).as("topic loaded again").isNotSameAs(topic);
        assertThat(topic(topicName).getManagedLedger().getNumberOfEntries()).isEqualTo(1);
        bookKeeperAnswer.complete(null);
    }

    /** A message that is rejected before a later one is stored isn't a duplicate. */
    @Test
    public void testRejectsMessageAgainThatWasRejectedBefore() throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        topic(topicName).getHierarchyTopicPolicies().getTopicMaxMessageSize().updateTopicValue(1000);
        LostAnswersHandler.loseAnswers(producer, 2);
        CompletableFuture<MessageId> tooLarge = producer.sendAsync(new byte[2000]);
        CompletableFuture<MessageId> stored = producer.sendAsync(new byte[1]);
        awaitStored(topicName, 1);

        terminate(topicName);
        reconnect(producer);

        assertThat(tooLarge).failsWithin(TIMEOUT).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(PulsarClientException.NotAllowedException.class);
        assertStored(List.of(stored));
    }

    /** The recovery of the ledger finds the message, and the topic has to be loaded again to know it. */
    @Test
    public void testAnswersMessageFoundByRecoveredTermination() throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        producer.send(bytes("answered"));
        PersistentTopic topic = topic(topicName);
        Position last = topic.getManagedLedger().getLastConfirmedEntry();
        CompletableFuture<MessageId> send = sendWhoseAddFailsWhenTheLedgerIsClosed(producer, topic);

        // The failed attempt disconnects the producer, and its next connection waits for the second attempt
        assertThat(topic.terminate()).failsWithin(TIMEOUT);

        assertStored(List.of(send));
        assertThat(topic(topicName)).as("topic loaded again").isNotSameAs(topic);
        assertThat(topic(topicName).getManagedLedger().getLastConfirmedEntry().getEntryId())
                .isEqualTo(last.getEntryId() + 1);
    }

    /** The topic can be used again when closing it fails, but it still doesn't know the message. */
    @Test
    public void testNoFinalAnswerWhenClosingTheRecoveredTopicFails() throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        producer.send(bytes("answered"));
        String name = producer.getProducerName();
        PersistentTopic topic = topic(topicName);
        Producer stuck = mockProducer(topic, "stuck", 0, Optional.empty(), ProducerAccessMode.Shared);
        when(stuck.disconnect(any())).thenReturn(
                CompletableFuture.failedFuture(new IllegalStateException("Injected failure")));
        assertThat(topic.addProducer(stuck, new CompletableFuture<>())).succeedsWithin(TIMEOUT);
        sendWhoseAddFailsWhenTheLedgerIsClosed(producer, topic);
        assertThat(topic.terminate()).failsWithin(TIMEOUT);
        producer.getClient().shutdown();
        assertThat(topic.terminate()).failsWithin(TIMEOUT);
        Awaitility.await().untilAsserted(() -> {
            assertThat(topic.getProducers()).containsOnlyKeys("stuck");
            assertThat(topic.isFenced()).isFalse();
        });
        assertThat(topic.getManagedLedger().isReopenRequired()).isTrue();

        for (String producerName : List.of(name, "nothing stored")) {
            assertRefused(topic.internalAddProducer(
                    mockProducer(topic, producerName, 1, Optional.empty(), ProducerAccessMode.Shared)),
                    ServiceUnitNotReadyException.class);
            assertRefused(addProducer(topic, producerName, 1, Optional.empty(), ProducerAccessMode.Shared),
                    ServiceUnitNotReadyException.class);
        }

        // The next attempt closes the topic, and the one after it gets the answer of the topic loaded again
        topic.removeProducer(stuck);
        assertRefused(addProducer(topic, name, 2, Optional.empty(), ProducerAccessMode.Shared),
                TopicFencedException.class);
        PersistentTopic reloaded = topic(topicName);
        assertThat(reloaded).isNotSameAs(topic);
        assertThat(addProducer(reloaded, name, 3, Optional.empty(), ProducerAccessMode.Shared))
                .succeedsWithin(TIMEOUT);
        assertThat(reloaded.getLastPublishedSequenceId(name)).as("sequence ID of the recovered message").isEqualTo(1);
        reloaded.removeProducer(reloaded.getProducers().get(name));
    }

    @Test(dataProvider = "reloads")
    public void testManyProducersDoNotDisturbEachOther(boolean reload) throws Exception {
        String topicName = newSegment();
        List<ProducerImpl<byte[]>> producers = new ArrayList<>();
        List<CompletableFuture<MessageId>> sends = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
            producers.add(producer);
            LostAnswersHandler.loseAnswers(producer, 20);
            sends.addAll(send(producer, 20));
        }
        awaitStored(topicName, sends.size());

        terminate(topicName);
        if (reload) {
            topic(topicName).close().get();
        }
        for (ProducerImpl<byte[]> producer : producers) {
            reconnect(producer);
        }

        assertStored(sends);
        // The admin API or the controller can repeat the termination
        terminate(topicName);
        assertThat(producers).allSatisfy(producer -> {
            assertThat(producer.isConnected()).isTrue();
            assertThat(producer.getConnectionHandler().getEpoch())
                    .as("connections after the first one").isEqualTo(1);
        });
    }

    @DataProvider
    public static Object[][] quotaPolicies() {
        return new Object[][] {{BacklogQuota.RetentionPolicy.producer_request_hold},
                {BacklogQuota.RetentionPolicy.producer_exception}};
    }

    @Test(dataProvider = "quotaPolicies")
    public void testAnswersWhenBacklogIsOverQuota(BacklogQuota.RetentionPolicy policy) throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        LostAnswersHandler.loseAnswers(producer, 1);
        List<CompletableFuture<MessageId>> sends = send(producer, 2);
        awaitStored(topicName, 1);
        terminate(topicName);
        topic(topicName).getHierarchyTopicPolicies().getBackLogQuotaMap().get(BacklogQuotaType.destination_storage)
                .updateTopicValue(BacklogQuota.builder().limitSize(0).retentionPolicy(policy).build());
        assertThat(topic(topicName).isSizeBacklogExceeded()).isTrue();

        reconnect(producer);

        assertStored(sends.subList(0, 1));
        assertTerminated(sends.subList(1, 2));
    }

    /**
     * Records a limitation: the managed ledger keeps a cursor whose deletion failed, but can't open it again, so that
     * deduplication stays off until the topic is loaded again. The producer must not get a final answer meanwhile, and
     * the reload ends this state.
     */
    @Test
    public void testNoFinalAnswerWhileDeduplicationHasFailed() throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        LostAnswersHandler.loseAnswers(producer, 1);
        List<CompletableFuture<MessageId>> sends = send(producer, 2);
        awaitStored(topicName, 1);
        terminate(topicName);
        PersistentTopic topic = topic(topicName);
        failOnceForDeduplicationCursor(MockZooKeeper.Op.DELETE);
        topic.getHierarchyTopicPolicies().getDeduplicationEnabled().updateTopicValue(false);
        assertThat(topic.checkDeduplicationStatus()).failsWithin(TIMEOUT);
        topic.getHierarchyTopicPolicies().getDeduplicationEnabled().updateTopicValue(true);

        reconnect(producer);
        Awaitility.await().during(Duration.ofSeconds(1)).atMost(TIMEOUT)
                .untilAsserted(() -> assertThat(sends).noneMatch(CompletableFuture::isDone));
        topic.close().get();

        assertStored(sends.subList(0, 1));
        assertTerminated(sends.subList(1, 2));
    }

    /** The state is gone when deduplication was switched off meanwhile, but the producer must get an answer. */
    @Test
    public void testProducerEnablesDeduplicationAgain() throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        LostAnswersHandler.loseAnswers(producer, 1);
        List<CompletableFuture<MessageId>> sends = send(producer, 1);
        awaitStored(topicName, 1);
        terminate(topicName);
        PersistentTopic topic = topic(topicName);
        topic.getHierarchyTopicPolicies().getDeduplicationEnabled().updateTopicValue(false);
        assertThat(topic.checkDeduplicationStatus()).succeedsWithin(TIMEOUT);
        topic.getHierarchyTopicPolicies().getDeduplicationEnabled().updateTopicValue(true);
        failOnceForDeduplicationCursor(MockZooKeeper.Op.CREATE);

        reconnect(producer);

        assertTerminated(sends);
        assertThat(topic.getMessageDeduplication().isEnabled()).isTrue();
        assertThat(producer.getConnectionHandler().getEpoch())
                .as("connections after the first one, of which one found the deduplication failed").isGreaterThan(2);
    }

    @Test
    public void testRefusesProducerWhenDeduplicationIsOff() throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        topic(topicName).getHierarchyTopicPolicies().getDeduplicationEnabled().updateTopicValue(false);
        topic(topicName).checkDeduplicationStatus().get();
        LostAnswersHandler.loseAnswers(producer, 1);
        List<CompletableFuture<MessageId>> sends = send(producer, 2);
        awaitStored(topicName, 1);
        terminate(topicName);

        reconnect(producer);

        assertTerminated(sends);
    }

    @DataProvider
    public static Object[][] exclusiveModes() {
        return new Object[][] {{ProducerAccessMode.Exclusive}, {ProducerAccessMode.ExclusiveWithFencing},
                {ProducerAccessMode.WaitForExclusive}};
    }

    /** Only the producer that held the topic can have messages in it. */
    @Test(dataProvider = "exclusiveModes")
    public void testExclusiveProducerKeepsTopicUntilItsMessagesAreAnswered(ProducerAccessMode accessMode)
            throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> holder = newProducer(topicName, conf -> conf.setAccessMode(accessMode));
        PersistentTopic topic = topic(topicName);
        CompletableFuture<?> waiting =
                newProducerAsync(topicName, conf -> conf.setAccessMode(ProducerAccessMode.WaitForExclusive));
        CompletableFuture<?> waitingAgain = addProducer(topic, "waiting again", 3, Optional.empty(),
                ProducerAccessMode.WaitForExclusive);
        CompletableFuture<?> stale = addProducer(topic, "stale", 3, Optional.of(-1L),
                ProducerAccessMode.WaitForExclusive);
        LostAnswersHandler.loseAnswers(holder, 1);
        List<CompletableFuture<MessageId>> sends = send(holder, 2);
        awaitStored(topicName, 1);
        assertThat(List.of(waiting, waitingAgain, stale)).noneMatch(CompletableFuture::isDone);
        // Failing them takes the write lock of the topic, which must not happen under the monitor of the ledger
        CompletableFuture<Boolean> ledgerLocked =
                waitingAgain.handle((__, ex) -> Thread.holdsLock(topic.getManagedLedger()));
        Long epoch = topicEpoch(topic);

        terminate(topicName);

        assertThat(waiting).failsWithin(TIMEOUT).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(PulsarClientException.TopicTerminatedException.class);
        assertRefused(waitingAgain, TopicTerminatedException.class);
        assertThat(ledgerLocked).isCompletedWithValue(false);
        assertRefused(stale, ProducerFencedException.class);
        for (ProducerAccessMode mode : List.of(ProducerAccessMode.Exclusive, ProducerAccessMode.ExclusiveWithFencing,
                ProducerAccessMode.WaitForExclusive)) {
            assertRefused(addProducer(topic, "new", 1, Optional.empty(), mode), TopicTerminatedException.class);
        }
        assertRefused(addProducer(topic, "stale", 3, Optional.of(-1L), ProducerAccessMode.ExclusiveWithFencing),
                ProducerFencedException.class);
        assertThat(topicEpoch(topic)).as("topic epoch").isEqualTo(epoch);

        reconnect(holder);

        assertStored(sends.subList(0, 1));
        assertTerminated(sends.subList(1, 2));
        assertThat(topicEpoch(topic)).as("topic epoch").isEqualTo(epoch);
    }

    /** The broker can still have the previous connection of the producer when it connects again. */
    @Test
    public void testWaitForExclusiveHolderBehindItsPreviousConnection() throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> holder =
                newProducer(topicName, conf -> conf.setAccessMode(ProducerAccessMode.WaitForExclusive));
        holder.send(bytes("stored"));
        String name = holder.getProducerName();
        PersistentTopic topic = topic(topicName);
        Optional<Long> epoch = Optional.of(topicEpoch(topic));

        // Before the termination it is queued behind itself
        CompletableFuture<?> queued = addProducer(topic, name, 1, epoch, ProducerAccessMode.WaitForExclusive);
        assertThat(queued).isNotDone();
        // Its previous connection stays, since the client doesn't get to know about the termination
        LostAnswersHandler.loseAnswers(holder, 0);
        terminate(topicName);
        assertRefused(queued, ServiceUnitNotReadyException.class);

        Awaitility.await().untilAsserted(() -> assertThat(topic.getProducers()).isEmpty());
        assertThat(addProducer(topic, name, 2, epoch, ProducerAccessMode.WaitForExclusive))
                .succeedsWithin(TIMEOUT);
        // After the termination it isn't queued
        assertRefused(addProducer(topic, name, 3, epoch, ProducerAccessMode.WaitForExclusive),
                ServiceUnitNotReadyException.class);
        topic.removeProducer(topic.getProducers().get(name));
        assertThat(addProducer(topic, name, 4, epoch, ProducerAccessMode.WaitForExclusive))
                .succeedsWithin(TIMEOUT);
        topic.removeProducer(topic.getProducers().get(name));
        assertThat(topicEpoch(topic)).as("topic epoch").isEqualTo(epoch.get());
    }

    @DataProvider
    public static Object[][] attemptsGivenUp() {
        return new Object[][] {{true, true}, {true, false}, {false, true}, {false, false}};
    }

    /**
     * The broker gets to know the attempts of a producer in any order. The client gave up the other one, which has a
     * lower epoch, or another name when its connection is closed, so that only the connection tells.
     */
    @Test(dataProvider = "attemptsGivenUp")
    public void testAttemptGivenUpDoesNotTakeTopic(boolean connected, boolean newestFirst) throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> holder =
                newProducer(topicName, conf -> conf.setAccessMode(ProducerAccessMode.Exclusive));
        holder.send(bytes("stored"));
        String name = holder.getProducerName();
        holder.close();
        PersistentTopic topic = topic(topicName);
        Optional<Long> epoch = Optional.of(topicEpoch(topic));
        CompletableFuture<Void> ledgerClosed = pulsarTestContext.getMockBookKeeper().promiseAfter(0);
        CompletableFuture<MessageId> terminated = topic.terminate();
        Producer givenUp = mockProducer(topic, connected ? name : "disconnected", 1, epoch,
                ProducerAccessMode.Exclusive, mockConnection(connected));
        Producer newest = mockProducer(topic, name, 2, epoch, ProducerAccessMode.Exclusive);

        List<CompletableFuture<Optional<Long>>> attempts = new ArrayList<>();
        for (Producer producer : newestFirst ? List.of(newest, givenUp) : List.of(givenUp, newest)) {
            attempts.add(waitForTermination(topic, producer));
        }
        assertThat(terminated).isNotDone();
        assertThat(attempts).noneMatch(CompletableFuture::isDone);
        ledgerClosed.complete(null);

        assertThat(attempts.get(newestFirst ? 0 : 1)).succeedsWithin(TIMEOUT);
        assertRefused(attempts.get(newestFirst ? 1 : 0), ServiceUnitNotReadyException.class);
        assertThat(topic.internalAddProducer(newest)).succeedsWithin(TIMEOUT);
        topic.removeProducer(newest);
    }

    @DataProvider
    public static Object[][] waysToCloseTopic() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "waysToCloseTopic")
    public void testTopicClosedWhileProducerWaits(boolean delete) throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        producer.send(bytes("stored"));
        String name = producer.getProducerName();
        producer.close();
        PersistentTopic topic = topic(topicName);
        CompletableFuture<Void> ledgerClosed = pulsarTestContext.getMockBookKeeper().promiseAfter(0);
        topic.terminate();
        Producer waitingProducer = mockProducer(topic, name, 1, Optional.empty(), ProducerAccessMode.Shared);
        // Both parts of adding a producer: a topic that is already deleted refuses it in the second one
        CompletableFuture<Void> waiting = waitForTermination(topic, waitingProducer)
                .thenCompose(__ -> topic.internalAddProducer(waitingProducer));
        assertThat(waiting).isNotDone();

        CompletableFuture<Void> closed = delete ? topic.deleteForcefully() : topic.close();
        ledgerClosed.complete(null);

        assertThat(closed).succeedsWithin(TIMEOUT);
        assertThat(waiting).failsWithin(TIMEOUT).withThrowableOfType(ExecutionException.class)
                .satisfies(e -> assertThat(BrokerServiceException.getClientErrorCode(e.getCause()))
                        .isEqualTo(ServerError.ServiceNotReady));
        assertThat(topic.getProducers()).isEmpty();
    }

    /** The producer has passed the check of the access mode when the ledger is terminated. */
    @Test
    public void testTopicTerminatedWhileProducerIsAdded() throws Exception {
        String topicName = newSegment();
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        producer.send(bytes("stored"));
        String name = producer.getProducerName();
        producer.close();
        PersistentTopic topic = topic(topicName);
        assertThat(terminateLedger(topic)).succeedsWithin(TIMEOUT);

        assertRefused(topic.internalAddProducer(
                mockProducer(topic, name, 1, Optional.empty(), ProducerAccessMode.Shared)),
                ServiceUnitNotReadyException.class);
        assertRefused(topic.internalAddProducer(
                mockProducer(topic, name, 0, Optional.empty(), ProducerAccessMode.Shared)),
                TopicTerminatedException.class);

        assertThat(addProducer(topic, name, 2, Optional.empty(), ProducerAccessMode.Shared))
                .as("the next attempt completes the termination").succeedsWithin(TIMEOUT);
        assertRefused(addProducer(topic, "nothing stored", 2, Optional.empty(), ProducerAccessMode.Shared),
                TopicTerminatedException.class);
        topic.removeProducer(topic.getProducers().get(name));
    }

    /** Clients that don't send the messages to another segment, such as the C++ and Go clients, get no answers. */
    @Test
    public void testRefusesOtherProducers() throws Exception {
        String topicName = "persistent://public/default/" + newUniqueName("terminated");
        ProducerImpl<byte[]> producer = newProducer(topicName, conf -> { });
        LostAnswersHandler.loseAnswers(producer, 1);
        List<CompletableFuture<MessageId>> sends = send(producer, 2);
        awaitStored(topicName, 1);
        terminate(topicName);

        reconnect(producer);

        assertTerminated(sends);
        assertThat(producer.getConnectionHandler().getEpoch()).as("connections after the first one").isEqualTo(1);
    }

    @Test(dataProvider = "reloads")
    public void testRefusesNewProducer(boolean segment) throws Exception {
        String topicName = segment ? newSegment() : newLegacySegment();
        newProducer(topicName, conf -> { }).send(bytes("stored"));
        terminate(topicName);

        assertThat(newProducerAsync(topicName, conf -> { }))
                .failsWithin(TIMEOUT).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(PulsarClientException.TopicTerminatedException.class);
    }

    private String newSegment() throws Exception {
        String topic = "topic://public/default/" + newUniqueName("terminated");
        admin.scalableTopics().createScalableTopic(topic, 1);
        return SegmentTopicName.fromParent(TopicName.get(topic), HashRange.of(0, 0xffff), 0).toString();
    }

    /** A regular topic that a scalable topic took over: its producers have a marker. */
    private static String newLegacySegment() {
        return "persistent://public/default/" + newUniqueName("legacy-terminated");
    }

    /** Each producer has a client, and so a connection, of its own. */
    private CompletableFuture<ProducerImpl<byte[]>> newProducerAsync(String topicName,
            Consumer<ProducerConfigurationData> customizer) throws Exception {
        PulsarClientImpl client =
                (PulsarClientImpl) PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        clients.add(client);
        ProducerConfigurationData producerConf = new ProducerConfigurationData();
        producerConf.setTopicName(topicName);
        producerConf.setBatchingEnabled(false);
        if (topicName.contains("legacy")) {
            producerConf.getProperties().put(ScalableTopicConstants.V5_MANAGED_METADATA_KEY,
                    ScalableTopicConstants.V5_MANAGED_METADATA_VALUE);
        }
        customizer.accept(producerConf);
        return client.createSegmentProducerAsync(producerConf, Schema.BYTES)
                .thenApply(producer -> (ProducerImpl<byte[]>) producer);
    }

    private ProducerImpl<byte[]> newProducer(String topicName, Consumer<ProducerConfigurationData> customizer)
            throws Exception {
        return newProducerAsync(topicName, customizer).get();
    }

    private static List<CompletableFuture<MessageId>> send(ProducerImpl<byte[]> producer, int count) {
        List<CompletableFuture<MessageId>> sends = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            sends.add(producer.sendAsync(bytes("message " + i)));
        }
        return sends;
    }

    private static List<CompletableFuture<MessageId>> sendWithSequenceIds(ProducerImpl<byte[]> producer,
            long... sequenceIds) {
        List<CompletableFuture<MessageId>> sends = new ArrayList<>();
        for (long sequenceId : sequenceIds) {
            sends.add(producer.newMessage().sequenceId(sequenceId).value(bytes("" + sequenceId)).sendAsync());
        }
        return sends;
    }

    private static CompletableFuture<MessageId> sendWhoseAddIsPending(ProducerImpl<byte[]> producer,
            PersistentTopic topic) {
        CompletableFuture<MessageId> send = producer.sendAsync(bytes("pending"));
        Awaitility.await().untilAsserted(() ->
                assertThat(topic.getManagedLedger().getPendingAddEntriesCount()).isEqualTo(1));
        return send;
    }

    /** The bookies store the message, and the recovery of the ledger finds it. */
    private CompletableFuture<MessageId> sendWhoseAddFailsWhenTheLedgerIsClosed(ProducerImpl<byte[]> producer,
            PersistentTopic topic) {
        Position last = topic.getManagedLedger().getLastConfirmedEntry();
        PulsarMockLedgerHandle ledger =
                pulsarTestContext.getMockBookKeeper().getLedgerMap().get(last.getLedgerId());
        ledger.failCloseAndAddsInFlight(BKException.Code.MetaStoreException);
        CompletableFuture<MessageId> send = producer.sendAsync(bytes("recovered"));
        Awaitility.await().untilAsserted(
                () -> assertThat(ledger.getLastAddConfirmed()).isEqualTo(last.getEntryId() + 1));
        return send;
    }

    private static byte[] bytes(String value) {
        return value.getBytes();
    }

    private PersistentTopic topic(String topicName) throws Exception {
        return (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topicName).get().orElseThrow();
    }

    private void terminate(String topicName) throws Exception {
        assertThat(topic(topicName).terminate()).succeedsWithin(TIMEOUT);
    }

    private static CompletableFuture<Position> terminateLedger(PersistentTopic topic) {
        CompletableFuture<Position> ledgerTerminated = new CompletableFuture<>();
        topic.getManagedLedger().asyncTerminate(new TerminateCallback() {
            @Override
            public void terminateComplete(Position lastCommittedPosition, Object ctx) {
                ledgerTerminated.complete(lastCommittedPosition);
            }

            @Override
            public void terminateFailed(ManagedLedgerException exception, Object ctx) {
                ledgerTerminated.completeExceptionally(exception);
            }
        }, null);
        return ledgerTerminated;
    }

    private static CompletableFuture<Optional<Long>> waitForTermination(AbstractTopic topic, Producer producer) {
        return topic.incrementTopicEpochIfNeeded(producer, new CompletableFuture<>());
    }

    private void awaitStored(String topicName, int entries) {
        Awaitility.await().untilAsserted(() -> {
            assertThat(topic(topicName).getManagedLedger().getNumberOfEntries()).isEqualTo(entries);
            assertThat(topic(topicName).getProducers().values())
                    .allSatisfy(producer -> assertThat(producer.getPendingPublishAcks()).isZero());
        });
    }

    private static void reconnect(ProducerImpl<?> producer) {
        producer.getClientCnx().ctx().close();
    }

    private static void assertStored(List<CompletableFuture<MessageId>> sends) {
        assertThat(sends).allSatisfy(send -> assertThat(send).succeedsWithin(TIMEOUT));
    }

    private static void assertTerminated(List<CompletableFuture<MessageId>> sends) {
        assertThat(sends).allSatisfy(send -> assertThat(send)
                .failsWithin(TIMEOUT).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(PulsarClientException.TopicTerminatedException.class));
    }

    private static void assertRefused(CompletableFuture<?> added, Class<? extends Exception> reason) {
        assertThat(added).failsWithin(TIMEOUT).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(reason);
    }

    private void failOnceForDeduplicationCursor(MockZooKeeper.Op failing) {
        mockZooKeeper.failConditional(KeeperException.Code.BADVERSION, (operation, path) ->
                operation == failing && path.endsWith("/" + PersistentTopic.DEDUPLICATION_CURSOR_NAME));
    }

    private static Long topicEpoch(PersistentTopic topic) {
        return topic.getStats(false, false, false).topicEpoch;
    }

    private static CompletableFuture<Optional<Long>> addProducer(PersistentTopic topic, String name, long epoch,
            Optional<Long> topicEpoch, ProducerAccessMode accessMode) {
        return topic.addProducer(mockProducer(topic, name, epoch, topicEpoch, accessMode), new CompletableFuture<>());
    }

    private static Producer mockProducer(PersistentTopic topic, String name, long epoch, Optional<Long> topicEpoch,
            ProducerAccessMode accessMode) {
        return mockProducer(topic, name, epoch, topicEpoch, accessMode, ACTIVE_CONNECTION);
    }

    private static TransportCnx mockConnection(boolean active) {
        TransportCnx cnx = mock(TransportCnx.class);
        when(cnx.isActive()).thenReturn(active);
        return cnx;
    }

    private static Producer mockProducer(PersistentTopic topic, String name, long epoch, Optional<Long> topicEpoch,
            ProducerAccessMode accessMode, TransportCnx cnx) {
        Producer producer = mock(Producer.class);
        when(producer.getTopic()).thenReturn(topic);
        when(producer.getProducerName()).thenReturn(name);
        when(producer.getEpoch()).thenReturn(epoch);
        when(producer.getTopicEpoch()).thenReturn(topicEpoch);
        when(producer.getAccessMode()).thenReturn(
                org.apache.pulsar.common.api.proto.ProducerAccessMode.valueOf(accessMode.name()));
        when(producer.getMetadata()).thenReturn(Map.of());
        when(producer.getCnx()).thenReturn(cnx);
        when(producer.disconnect()).thenReturn(CompletableFuture.completedFuture(null));
        when(producer.disconnect(any())).thenReturn(CompletableFuture.completedFuture(null));
        return producer;
    }
}
