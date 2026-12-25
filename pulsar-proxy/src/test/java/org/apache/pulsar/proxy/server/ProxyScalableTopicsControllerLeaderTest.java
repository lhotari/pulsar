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
package org.apache.pulsar.proxy.server;

import static org.assertj.core.api.Assertions.assertThat;
import java.time.Duration;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.tls.TlsPolicy;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Factory;
import org.testng.annotations.Test;

/**
 * STREAM and managed CHECKPOINT consumers need their topic's controller leader, which here is another broker than
 * the one the client would reach by chance: behind a proxy and directly, with and without TLS.
 */
public class ProxyScalableTopicsControllerLeaderTest extends ProxyMultiBrokerBaseTest {
    /** Whether the proxy connects to the brokers with TLS. */
    private final boolean backendTls;

    @Factory
    public static Object[] backends() {
        return new Object[] {
                new ProxyScalableTopicsControllerLeaderTest(false),
                new ProxyScalableTopicsControllerLeaderTest(true)
        };
    }

    public ProxyScalableTopicsControllerLeaderTest() {
        this(false);
    }

    private ProxyScalableTopicsControllerLeaderTest(boolean backendTls) {
        this.backendTls = backendTls;
    }

    @Override
    protected void doInitConf() throws Exception {
        super.doInitConf();
        enableTls(conf);
    }

    @Override
    protected ServiceConfiguration createConfForAdditionalBroker(int additionalBrokerIndex) {
        ServiceConfiguration conf = super.createConfForAdditionalBroker(additionalBrokerIndex);
        enableTls(conf);
        return conf;
    }

    private static void enableTls(ServiceConfiguration conf) {
        conf.setBrokerServicePortTls(Optional.of(0));
        conf.setWebServicePortTls(Optional.of(0));
        conf.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        conf.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
    }

    @Override
    protected void customizeProxyConfig(ProxyConfiguration proxyConfig) {
        proxyConfig.setAdvertisedAddress("localhost");
        proxyConfig.setServicePortTls(Optional.of(0));
        proxyConfig.setTlsCertificateFilePath(PROXY_CERT_FILE_PATH);
        proxyConfig.setTlsKeyFilePath(PROXY_KEY_FILE_PATH);
        proxyConfig.setTlsEnabledWithBroker(backendTls);
        // A fixed broker address, which no topic here is led by: what isn't sent to the leader by name fails.
        proxyConfig.setBrokerServiceURL(pulsar.getBrokerServiceUrl());
        proxyConfig.setBrokerServiceURLTLS(pulsar.getBrokerServiceUrlTls());
        // With zero copy, the proxy gets a plain client's data through to a TLS broker only with a fix of its own.
        // Which broker a connection goes to, and how, is the same either way.
        proxyConfig.setProxyZeroCopyModeEnabled(false);
        proxyConfig.setBrokerClientTrustCertsFilePath(CA_CERT_FILE_PATH);
    }

    @DataProvider
    public Object[][] clientTls() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "clientTls", timeOut = 120_000)
    public void testStreamConsumersThroughProxy(boolean clientTls) throws Exception {
        String topic = topicLedByTheSecondBroker();
        @Cleanup
        PulsarClient client = client(clientTls ? getProxyServiceUrlTls() : getProxyServiceUrl(), clientTls);
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();

        var first = client.newStreamConsumer(Schema.string()).topic(topic).subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .consumerName("first").subscribe();
        receiveAll(send(producer), acknowledging(first), () -> null);
        var second = client.newStreamConsumer(Schema.string()).topic(topic).subscriptionName("sub")
                .consumerName("second").subscribe();
        awaitShared(producer, acknowledging(first),
                acknowledging(second));

        second.close();
        first.close();
        awaitNoConsumers(topic, "sub");
    }

    @Test(dataProvider = "clientTls", timeOut = 120_000)
    public void testCheckpointConsumersThroughProxy(boolean clientTls) throws Exception {
        String topic = topicLedByTheSecondBroker();
        @Cleanup
        PulsarClient client = client(clientTls ? getProxyServiceUrlTls() : getProxyServiceUrl(), clientTls);
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();

        var first = client.newCheckpointConsumer(Schema.string()).topic(topic).consumerGroup("group")
                .consumerName("first").create();
        var second = client.newCheckpointConsumer(Schema.string()).topic(topic).consumerGroup("group")
                .consumerName("second").create();
        awaitShared(producer, () -> first.receive(Duration.ofMillis(100)),
                () -> second.receive(Duration.ofMillis(100)));

        second.close();
        first.close();
        awaitNoConsumers(topic, "group");
    }

    @Test(timeOut = 120_000)
    public void testConsumerFollowsTheLeaderThatMoves() throws Exception {
        String topic = topicLedByTheSecondBroker();
        @Cleanup
        PulsarClient client = client(getProxyServiceUrl(), false);
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();
        var first = client.newStreamConsumer(Schema.string()).topic(topic).subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .consumerName("first").subscribe();
        receiveAll(send(producer), acknowledging(first), () -> null);

        // The third broker leads before the consumer's connection to the second one goes.
        additionalBrokers.get(0).getBrokerService().getScalableTopicService()
                .releaseController(TopicName.get(topic)).get(30, TimeUnit.SECONDS);
        lead(1, topic);
        restartAdditionalBroker(0);

        var second = client.newStreamConsumer(Schema.string()).topic(topic).subscriptionName("sub")
                .consumerName("second").subscribe();
        // The first one shares only if it got its new assignment, so only if it reached the new leader.
        awaitShared(producer, acknowledging(first),
                acknowledging(second));

        second.close();
        first.close();
        awaitNoConsumers(topic, "sub");
    }

    @Test(timeOut = 120_000)
    public void testStreamConsumerWithTlsDirectlyAtABroker() throws Exception {
        String topic = topicLedByTheSecondBroker();
        @Cleanup
        PulsarClient client = client(pulsar.getBrokerServiceUrlTls(), true);
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();
        @Cleanup
        var consumer = client.newStreamConsumer(Schema.string()).topic(topic).subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        receiveAll(send(producer), () -> consumer.receive(Duration.ofMillis(100)), () -> null);
    }

    private String topicLedByTheSecondBroker() throws Exception {
        String topic = "topic://public/default/" + BrokerTestUtil.newUniqueName("scalable-leader");
        admin.scalableTopics().createScalableTopic(topic, 2);
        lead(0, topic);
        return topic;
    }

    private void lead(int additionalBroker, String topic) throws Exception {
        var controller = additionalBrokers.get(additionalBroker).getBrokerService().getScalableTopicService()
                .getOrCreateController(TopicName.get(topic)).get(30, TimeUnit.SECONDS);
        Awaitility.await().until(controller::isLeader);
    }

    private static PulsarClient client(String serviceUrl, boolean tls) throws Exception {
        var builder = PulsarClient.builder().serviceUrl(serviceUrl);
        if (tls) {
            builder.tlsPolicy(TlsPolicy.pem(CA_CERT_FILE_PATH, null, null));
        }
        return builder.build();
    }

    private interface Receiver {
        Message<String> receive() throws Exception;
    }

    private static Receiver acknowledging(StreamConsumer<String> consumer) {
        return () -> {
            Message<String> message = consumer.receive(Duration.ofMillis(100));
            if (message != null) {
                consumer.acknowledgeCumulative(message.id());
            }
            return message;
        };
    }

    private static int batch;

    private static Set<String> send(Producer<String> producer) throws Exception {
        Set<String> sent = new HashSet<>();
        int round = batch++;
        for (int i = 0; i < 20; i++) {
            String value = round + "-" + i;
            producer.newMessage().key("key-" + i).value(value).send();
            sent.add(value);
        }
        return sent;
    }

    /** Receive until both together have all of {@code sent}; return how many of those the second one got. */
    private static int receiveAll(Set<String> sent, Receiver first, Receiver second) throws Exception {
        Set<String> missing = new HashSet<>(sent);
        int bySecond = 0;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!missing.isEmpty()) {
            assertThat(System.nanoTime()).as("still missing %s", missing).isLessThan(deadline);
            Message<String> message = first.receive();
            if (message != null) {
                missing.remove(message.value());
            }
            message = second.receive();
            if (message != null && missing.remove(message.value())) {
                bySecond++;
            }
        }
        return bySecond;
    }

    /** Wait until the second consumer has taken over a part of the topic, and only a part. */
    private static void awaitShared(Producer<String> producer, Receiver first, Receiver second) {
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            Set<String> sent = send(producer);
            assertThat(receiveAll(sent, first, second)).isBetween(1, sent.size() - 1);
        });
    }

    private void awaitNoConsumers(String topic, String subscription) {
        Awaitility.await().untilAsserted(() -> assertThat(pulsar.getPulsarResources().getScalableTopicResources()
                .listConsumersAsync(TopicName.get(topic), subscription).get()).isEmpty());
    }
}
