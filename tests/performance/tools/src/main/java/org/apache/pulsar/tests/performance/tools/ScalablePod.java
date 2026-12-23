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
package org.apache.pulsar.tests.performance.tools;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.QueueConsumerBuilder;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.StreamConsumerBuilder;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.v5.V5Interop;

/**
 * A pod that consumes scalable topics through the V5 client, with a consumer per topic, since a V5 consumer has one
 * topic: queue consumers, which acknowledge each message, or stream consumers, which acknowledge cumulatively.
 *
 * <p>The V5 consumers have no message listener, so the pod has threads of its own that receive and process the
 * messages: {@code applications.receiveThreads} for each queue consumer, and one for each stream consumer, since only a
 * single thread keeps the messages in order. They call the blocking {@code receive()}, which takes a message straight
 * from the consumer's queue. {@code receiveAsync()} would hand every message over through one executor thread per
 * consumer first, which the workload would then measure.
 */
final class ScalablePod implements Pod {
    private static final long STOP_TIMEOUT_SECONDS = 30;

    private final List<Receiver> receivers = new ArrayList<>();
    private final List<Thread> threads = new ArrayList<>();
    private volatile boolean closing;

    /** One topic's consumer, of either type. */
    private interface Receiver {
        /** Receives a message, processes it and acknowledges it. */
        void receiveNext() throws PulsarClientException;

        CompletableFuture<Void> closeAsync();
    }

    /**
     * Opens the pod's consumers and starts to receive.
     *
     * @param process processes a message, and returns whether it was valid, for which the pod acknowledges it. It gets
     *                the v4 message that the V5 message wraps, with the segment's name and message ID
     * @param inFlight counts the messages that the pod is processing or acknowledging
     * @param failed gets the failure that ends a receiving thread while the pod is open
     */
    static ScalablePod open(PulsarClient client, IotScenario scenario, int applicationIndex, int podIndex,
                            Predicate<org.apache.pulsar.client.api.Message<byte[]>> process,
                            AtomicInteger inFlight, Consumer<Throwable> failed) throws PulsarClientException {
        ScalablePod pod = new ScalablePod();
        String name = "iot-application-" + applicationIndex + "-pod-" + podIndex;
        try {
            for (String topic : scenario.topicNames()) {
                pod.receivers.add(scenario.streamConsumers()
                        ? streamReceiver(client, scenario, topic, scenario.subscriptionName(applicationIndex), name,
                                process, inFlight)
                        : queueReceiver(client, scenario, topic, scenario.subscriptionName(applicationIndex), name,
                                process, inFlight));
            }
        } catch (PulsarClientException | RuntimeException e) {
            // Uninterruptibly, so that no consumer stays open on the client, which other pods use
            pod.closeAsync().exceptionally(failure -> null).join();
            throw e;
        }
        for (int topic = 0; topic < pod.receivers.size(); topic++) {
            Receiver receiver = pod.receivers.get(topic);
            for (int i = 0; i < scenario.applications().receiveThreads(); i++) {
                Thread thread = new Thread(() -> pod.receive(receiver, failed),
                        name + "-topic-" + topic + "-receive-" + i);
                thread.setDaemon(true);
                pod.threads.add(thread);
                thread.start();
            }
        }
        return pod;
    }

    private static Receiver queueReceiver(PulsarClient client, IotScenario scenario, String topic,
                                          String subscription, String consumerName,
                                          Predicate<org.apache.pulsar.client.api.Message<byte[]>> process,
                                          AtomicInteger inFlight)
            throws PulsarClientException {
        IotScenario.Client settings = scenario.applications().client();
        QueueConsumerBuilder<byte[]> builder = client.newQueueConsumer(Schema.bytes())
                .topic(topic)
                .subscriptionName(subscription)
                .consumerName(consumerName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST);
        if (settings.receiverQueueSize() != null) {
            builder.receiverQueueSize(settings.receiverQueueSize());
        }
        if (settings.acknowledgmentGroupMillis() != null) {
            builder.acknowledgmentGroupTime(Duration.ofMillis(settings.acknowledgmentGroupMillis()));
        }
        QueueConsumer<byte[]> consumer = builder.subscribe();
        return new Receiver() {
            @Override
            public void receiveNext() throws PulsarClientException {
                Message<byte[]> message = consumer.receive();
                inFlight.incrementAndGet();
                try {
                    if (process.test(v4Message(message))) {
                        consumer.acknowledge(message.id());
                    } else {
                        consumer.negativeAcknowledge(message.id());
                    }
                } finally {
                    inFlight.decrementAndGet();
                }
            }

            @Override
            public CompletableFuture<Void> closeAsync() {
                return consumer.async().close();
            }
        };
    }

    private static Receiver streamReceiver(PulsarClient client, IotScenario scenario, String topic,
                                           String subscription, String consumerName,
                                           Predicate<org.apache.pulsar.client.api.Message<byte[]>> process,
                                          AtomicInteger inFlight)
            throws PulsarClientException {
        StreamConsumerBuilder<byte[]> builder = client.newStreamConsumer(Schema.bytes())
                .topic(topic)
                .subscriptionName(subscription)
                .consumerName(consumerName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST);
        Integer acknowledgmentGroupMillis = scenario.applications().client().acknowledgmentGroupMillis();
        if (acknowledgmentGroupMillis != null) {
            builder.acknowledgmentGroupTime(Duration.ofMillis(acknowledgmentGroupMillis));
        }
        StreamConsumer<byte[]> consumer = builder.subscribe();
        return new Receiver() {
            @Override
            public void receiveNext() throws PulsarClientException {
                Message<byte[]> message = consumer.receive();
                inFlight.incrementAndGet();
                try {
                    // A stream consumer has no negative acknowledgment: an invalid message, which fails the run, is
                    // acknowledged with the next valid one
                    if (process.test(v4Message(message))) {
                        consumer.acknowledgeCumulative(message.id());
                    }
                } finally {
                    inFlight.decrementAndGet();
                }
            }

            @Override
            public CompletableFuture<Void> closeAsync() {
                return consumer.async().close();
            }
        };
    }

    // The checks need what the V5 message doesn't have: the segment, and the message ID's ledger, entry and batch index
    private static org.apache.pulsar.client.api.Message<byte[]> v4Message(Message<byte[]> message) {
        return V5Interop.v4Message(message).orElseThrow(() ->
                new IllegalStateException("The V5 client received a message without a v4 one: " + message));
    }

    private void receive(Receiver receiver, Consumer<Throwable> failed) {
        try {
            while (!closing) {
                receiver.receiveNext();
            }
        } catch (Throwable error) {
            // Closing the consumer ends the receive that waits for a message with a failure
            if (!closing) {
                failed.accept(error);
            }
        }
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        closing = true;
        return CompletableFuture.allOf(receivers.stream().map(Receiver::closeAsync)
                .toArray(CompletableFuture[]::new));
    }

    /**
     * Closes the consumers and waits for the threads to process their last message, so that a pod that replaces this
     * one doesn't receive a device's messages while this one still processes an earlier one.
     */
    @Override
    public void close() throws Exception {
        closeAsync().get();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(STOP_TIMEOUT_SECONDS);
        for (Thread thread : threads) {
            thread.join(Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())));
            if (thread.isAlive()) {
                throw new IllegalStateException(thread.getName() + " didn't stop within " + STOP_TIMEOUT_SECONDS
                        + " s of closing its consumer");
            }
        }
    }

    @Override
    public LatestValueTracker state() {
        return null;
    }

    @Override
    public void pause() {
        throw new UnsupportedOperationException("The V5 consumers can't be paused");
    }

    @Override
    public void resume() {
        throw new UnsupportedOperationException("The V5 consumers can't be paused");
    }
}
