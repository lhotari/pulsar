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
package org.apache.pulsar.client.impl;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.service.ServerCnx;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker-api")
public class ProducerReconnectionTest extends SharedPulsarBaseTest {

    @Test
    public void testConcurrencyReconnectAndClose() throws Exception {
        final String topicName = newTopicName();
        admin.topics().createNonPartitionedTopic(topicName);
        PulsarClientImpl client = (PulsarClientImpl) pulsarClient;

        // Create producer which will run with special steps.
        ProducerBuilderImpl<byte[]> producerBuilder = (ProducerBuilderImpl<byte[]>) client.newProducer()
                .blockIfQueueFull(false).maxPendingMessages(1).producerName("p1")
                .enableBatching(true).topic(topicName);
        CompletableFuture<Producer<byte[]>> producerFuture = new CompletableFuture<>();
        AtomicBoolean reconnectionStartTrigger = new AtomicBoolean();
        CountDownLatch reconnectingSignal = new CountDownLatch(1);
        CountDownLatch closedSignal = new CountDownLatch(1);
        ProducerImpl<byte[]> producer = new ProducerImpl<>(client, topicName, producerBuilder.getConf(), producerFuture,
                -1, Schema.BYTES, null, Optional.empty()) {
            @Override
            ConnectionHandler initConnectionHandler() {
                ConnectionHandler connectionHandler = super.initConnectionHandler();
                return new ConnectionHandler(connectionHandler.state, connectionHandler.backoff,
                        connectionHandler.connection) {
                    @Override
                    public boolean isValidStateForReconnection() {
                        boolean result = super.isValidStateForReconnection();
                        if (reconnectionStartTrigger.get()) {
                            reconnectingSignal.countDown();
                            try {
                                if (!closedSignal.await(10, TimeUnit.SECONDS)) {
                                    throw new IllegalStateException("Producer close did not release reconnection");
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IllegalStateException(e);
                            }
                        }
                        return result;
                    }
                };
            }
        };
        log.info("[testConcurrencyReconnectAndClose] producer created");
        producerFuture.get(5, TimeUnit.SECONDS);

        // Reconnect.
        log.info("[testConcurrencyReconnectAndClose] trigger a reconnection");
        ServerCnx serverCnx = (ServerCnx) getTopic(topicName, false).join()
                .get().getProducers().values().iterator().next().getCnx();
        reconnectionStartTrigger.set(true);
        serverCnx.ctx().close();
        producer.sendAsync("1".getBytes(StandardCharsets.UTF_8));
        Awaitility.await().untilAsserted(() -> {
            assertNotEquals(producer.getPendingQueueSize(), 0);
        });

        // Close producer when reconnecting.
        reconnectingSignal.await();
        log.info("[testConcurrencyReconnectAndClose] producer close");
        producer.closeAsync();
        Awaitility.await().untilAsserted(() -> {
            HandlerState.State state1 = producer.getState();
            assertTrue(state1 == HandlerState.State.Closed || state1 == HandlerState.State.Closing);
        });
        // give another thread time to call "signalToChangeStateToConnecting.await()".
        closedSignal.countDown();

        // Wait for reconnection.
        Thread.sleep(3000);

        HandlerState.State state2 = producer.getState();
        log.info().attr("state", state2).log("producer state");
        assertTrue(state2 == HandlerState.State.Closed || state2 == HandlerState.State.Closing);
        assertEquals(producer.getPendingQueueSize(), 0);

        // Verify: ref is expected.
        producer.close();
    }

    /**
     * A terminated topic refuses the producers that reconnect to it. When one of them has been closed meanwhile, the
     * other producers on the same connection must stay connected.
     */
    @Test(timeOut = 60_000)
    public void testRefusedReconnectionOfClosedProducerKeepsSharedConnection() throws Exception {
        final String terminatedTopic = newTopicName();
        final String otherTopic = newTopicName();
        admin.topics().createNonPartitionedTopic(terminatedTopic);
        PulsarClientImpl client = (PulsarClientImpl) pulsarClient;
        @Cleanup
        ProducerImpl<byte[]> otherProducer = (ProducerImpl<byte[]>) client.newProducer().topic(otherTopic).create();
        ClientCnx sharedCnx = otherProducer.getClientCnx();

        ProducerBuilderImpl<byte[]> producerBuilder =
                (ProducerBuilderImpl<byte[]>) client.newProducer().topic(terminatedTopic);
        CompletableFuture<Producer<byte[]>> producerFuture = new CompletableFuture<>();
        AtomicBoolean closeWhileReconnecting = new AtomicBoolean();
        CompletableFuture<Void> refusedAttempt = new CompletableFuture<>();
        ProducerImpl<byte[]> producer = new ProducerImpl<>(client, terminatedTopic, producerBuilder.getConf(),
                producerFuture, -1, Schema.BYTES, null, Optional.empty()) {
            @Override
            public CompletableFuture<Void> connectionOpened(ClientCnx cnx) {
                if (!closeWhileReconnecting.get()) {
                    return super.connectionOpened(cnx);
                }
                // The lock delays the handling of the response until the producer has been closed
                synchronized (this) {
                    CompletableFuture<Void> attempt = super.connectionOpened(cnx);
                    closeAsync();
                    FutureUtil.completeAfter(refusedAttempt, attempt);
                    return attempt;
                }
            }
        };
        producerFuture.get(10, TimeUnit.SECONDS);
        assertSame(producer.getClientCnx(), sharedCnx);
        ServerCnx serverCnx = (ServerCnx) getTopic(terminatedTopic, false).join()
                .get().getProducers().values().iterator().next().getCnx();

        closeWhileReconnecting.set(true);
        admin.topics().terminateTopic(terminatedTopic);
        refusedAttempt.get(10, TimeUnit.SECONDS);

        otherProducer.send("1".getBytes(StandardCharsets.UTF_8));
        assertSame(otherProducer.getClientCnx(), sharedCnx);
        assertTrue(sharedCnx.channel().isActive());
        assertEquals(producer.getState(), HandlerState.State.Closed);
        // The broker keeps nothing of the refused producer
        Awaitility.await().untilAsserted(() -> assertFalse(serverCnx.getProducers().containsKey(producer.producerId)));
        assertTrue(getTopic(terminatedTopic, false).join().get().getProducers().isEmpty());
    }
}
