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
package org.apache.pulsar.tests.integration.upgrade;

import static org.assertj.core.api.Assertions.assertThat;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import lombok.Cleanup;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.tests.integration.containers.BrokerContainer;
import org.apache.pulsar.tests.integration.oxia.OxiaContainer;
import org.apache.pulsar.tests.integration.topologies.PulsarClusterSpec;
import org.apache.pulsar.tests.integration.topologies.PulsarClusterTestBase;
import org.awaitility.Awaitility;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Tests transactions on a scalable topic in a cluster with a broker of this version, which coordinates them, and one of
 * the release 5.0.2, which owns the topic's segment.
 */
public class V5TransactionMixedVersionsTest extends PulsarClusterTestBase {

    private static final String OLD_IMAGE = System.getenv().getOrDefault("PULSAR_5_0_IMAGE_NAME",
            "apachepulsar/pulsar:5.0.2");
    private static final String OLD_BROKER = "old-broker";
    private static final String SETTING = "transactionCoordinatorScalableTopicsOutcomePathsEnabled";
    private static final String BUNDLE = "0x00000000_0xffffffff";
    private static final int MESSAGES = 5;

    private GenericContainer<?> oldBroker;
    private PulsarAdmin admin;
    private PulsarClient client;
    private String oldBrokerId;
    private String newBrokerId;

    @Override
    protected PulsarClusterSpec.PulsarClusterSpecBuilder beforeSetupCluster(
            String clusterName, PulsarClusterSpec.PulsarClusterSpecBuilder specBuilder) {
        return specBuilder.enableOxia(true).numBrokers(1);
    }

    @BeforeClass(alwaysRun = true)
    @Override
    public void setupCluster() throws Exception {
        brokerEnvs.put("transactionCoordinatorEnabled", "true");
        // Not in broker.conf, so they need the prefix. The coordinator repeats an outcome that wasn't applied at
        // each of these intervals.
        brokerEnvs.put("PULSAR_PREFIX_transactionCoordinatorScalableTopicsGcIntervalSeconds", "5");
        brokerEnvs.put("PULSAR_PREFIX_transactionCoordinatorScalableTopicsGcRetentionSeconds", "1");
        super.setupCluster();

        // Started after the new broker, which already leads all partitions of the coordinator then
        String metadataStoreUrl = "oxia://" + OxiaContainer.NAME + ":" + OxiaContainer.OXIA_PORT;
        oldBroker = new GenericContainer<>(OLD_IMAGE)
                .withNetwork(pulsarCluster.getNetwork())
                .withNetworkAliases(OLD_BROKER)
                .withCreateContainerCmdModifier(cmd -> cmd.withHostName(OLD_BROKER))
                .withEnv("metadataStoreUrl", metadataStoreUrl)
                .withEnv("configurationMetadataStoreUrl", metadataStoreUrl)
                .withEnv("clusterName", pulsarCluster.getClusterName())
                .withEnv("advertisedAddress", OLD_BROKER)
                .withEnv("transactionCoordinatorEnabled", "true")
                .withEnv("PULSAR_MEM", "-Xmx512m -XX:MaxDirectMemorySize=512m")
                .withCommand("sh", "-c",
                        "bin/apply-config-from-env.py conf/broker.conf && exec bin/pulsar broker")
                .withExposedPorts(BrokerContainer.BROKER_HTTP_PORT)
                .waitingFor(Wait.forLogMessage("(?i).*messaging service is ready.*", 1)
                        .withStartupTimeout(Duration.ofMinutes(3)));
        oldBroker.start();

        admin = PulsarAdmin.builder().serviceHttpUrl(pulsarCluster.getHttpServiceUrl()).build();
        Awaitility.await().ignoreExceptions().untilAsserted(() ->
                assertThat(admin.brokers().getActiveBrokers(pulsarCluster.getClusterName())).hasSize(2));
        for (String brokerId : admin.brokers().getActiveBrokers(pulsarCluster.getClusterName())) {
            if (brokerId.startsWith(OLD_BROKER)) {
                oldBrokerId = brokerId;
            } else {
                newBrokerId = brokerId;
            }
        }
        assertThat(oldBrokerId).isNotNull();
        client = PulsarClient.builder().serviceUrl(pulsarCluster.getPlainTextServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(5)).build()).build();
    }

    @AfterClass(alwaysRun = true)
    @Override
    public void tearDownCluster() throws Exception {
        if (client != null) {
            client.close();
            client = null;
        }
        if (admin != null) {
            admin.close();
            admin = null;
        }
        if (oldBroker != null) {
            oldBroker.stop();
            oldBroker = null;
        }
        super.tearDownCluster();
    }

    /** With the setting off, which is the default, an older broker gets the outcome of every transaction. */
    @Test(timeOut = 300_000)
    public void oldBrokerGetsEveryOutcome() throws Exception {
        String topic = newTopic("off");
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();
        @Cleanup
        QueueConsumer<String> consumer = subscribe(topic);
        moveSegment(topic, oldBrokerId);
        assertNewBrokerCoordinates();

        for (int round = 0; round < 5; round++) {
            Transaction aborted = client.newTransaction();
            send(producer, aborted, "aborted-" + round);
            aborted.abort();
            Transaction committed = client.newTransaction();
            send(producer, committed, "committed-" + round);
            committed.commit();

            Transaction acknowledged = client.newTransaction();
            receive(consumer, "committed-" + round).forEach(m -> consumer.acknowledge(m.id(), acknowledged));
            acknowledged.commit();
            Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(admin.scalableTopics().getSegmentStats(topic, 0).getSubscriptions().get("sub")
                            .getMsgBacklog()).isZero());
        }
    }

    /**
     * Why the setting has to be off before a rollback: with it on, a broker of an older version that takes over a
     * segment during a transaction doesn't get the outcome, however often it is repeated.
     */
    @Test(timeOut = 300_000)
    public void oldBrokerMissesTheOutcomeUntilTheSettingIsOff() throws Exception {
        String topic = newTopic("on");
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();
        @Cleanup
        QueueConsumer<String> consumer = subscribe(topic);
        moveSegment(topic, newBrokerId);
        try {
            changeSetting(true);
            Transaction first = client.newTransaction();
            send(producer, first, "first");
            first.commit();
            receive(consumer, "first").forEach(m -> consumer.acknowledge(m.id()));

            Transaction open = client.newTransaction();
            send(producer, open, "open");
            moveSegment(topic, oldBrokerId);
            assertNewBrokerCoordinates();
            String openId = onlyTransactionWithRecords();
            open.commit();
            awaitRepeatedOutcome("/txn/segment-outcomes/", openId);
            assertThat(consumer.receive(Duration.ofSeconds(5))).isNull();

            changeSetting(false);
            receive(consumer, "open");
        } finally {
            changeSetting(false);
        }
    }

    /**
     * A subscription that moves to a broker of the older version during a transaction. Two things happen: the outcome
     * doesn't arrive until the setting is off, as for a segment, and the older version restores the transaction
     * without its acknowledgments. The second one is a fault of that version, with either value of the setting: the
     * messages are delivered again although the transaction is committed.
     */
    @Test(timeOut = 300_000)
    public void oldBrokerTakesOverPendingAcknowledgments() throws Exception {
        String topic = newTopic("acks");
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();
        @Cleanup
        QueueConsumer<String> consumer = subscribe(topic);
        moveSegment(topic, newBrokerId);
        try {
            changeSetting(true);
            for (int i = 0; i < MESSAGES; i++) {
                producer.newMessage().value("acknowledged").send();
            }
            Transaction open = client.newTransaction();
            receive(consumer, "acknowledged").forEach(m -> consumer.acknowledge(m.id(), open));
            // Acknowledging is asynchronous
            Awaitility.await().untilAsserted(() -> assertThat(oxiaKeys("/txn/op/")).hasSize(MESSAGES));
            moveSegment(topic, oldBrokerId);
            assertNewBrokerCoordinates();
            String openId = onlyTransactionWithRecords();
            open.commit();
            awaitRepeatedOutcome("/txn/subscription-outcomes/", openId);
            assertThat(oxiaKeys("/txn/op/")).as("records of the acknowledgments").hasSize(MESSAGES);

            changeSetting(false);
            Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                    assertThat(oxiaKeys("/txn/op/")).isEmpty());
            receive(consumer, "acknowledged");
        } finally {
            changeSetting(false);
        }
    }

    /** Only a broker of this version writes the paths that the setting enables. */
    private void assertNewBrokerCoordinates() throws Exception {
        List<String> leaders = oxiaKeys("/txn/tc/leader/");
        assertThat(leaders).isNotEmpty();
        for (String leader : leaders) {
            assertThat(oxia("get", leader)).as(leader).contains(newBrokerId).doesNotContain(OLD_BROKER);
        }
    }

    /** The id of the only transaction whose outcome isn't applied yet: its records are deleted after that. */
    private String onlyTransactionWithRecords() {
        AtomicReference<String> txnId = new AtomicReference<>();
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            Set<String> txnIds = oxiaKeys("/txn/op/").stream()
                    .map(key -> key.substring("/txn/op/".length(), key.lastIndexOf('-'))).collect(Collectors.toSet());
            assertThat(txnIds).hasSize(1);
            txnId.set(txnIds.iterator().next());
        });
        return txnId.get();
    }

    /** Waits until the coordinator has published the outcome three times: at the commit and at two repeats. */
    private void awaitRepeatedOutcome(String prefix, String txnId) {
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            int events = 0;
            for (String key : oxiaKeys(prefix)) {
                if (oxia("get", key).contains('"' + txnId + '"')) {
                    events++;
                }
            }
            assertThat(events).isGreaterThanOrEqualTo(3);
        });
    }

    private List<String> oxiaKeys(String prefix) throws Exception {
        return oxia("list").lines().filter(key -> key.startsWith(prefix)).toList();
    }

    private String oxia(String... arguments) throws Exception {
        AtomicReference<OxiaContainer> oxia = new AtomicReference<>();
        pulsarCluster.forEachContainer(container -> {
            if (container instanceof OxiaContainer oxiaContainer) {
                oxia.set(oxiaContainer);
            }
        });
        return oxia.get().execCmd(ArrayUtils.insert(0, arguments, "oxia", "client")).getStdout();
    }

    /** Creates a topic with one segment, in a namespace of its own with one bundle, so that it can be moved alone. */
    private String newTopic(String name) throws Exception {
        String namespace = "public/mixed-" + name + "-" + randomName(5);
        admin.namespaces().createNamespace(namespace, 1);
        admin.namespaces().setNamespaceReplicationClusters(namespace, Set.of(pulsarCluster.getClusterName()),
                false);
        String topic = "topic://" + namespace + "/topic";
        admin.scalableTopics().createScalableTopic(topic, 1);
        return topic;
    }

    /** Moves the segment and waits until the new owner has loaded it and the consumer is connected again. */
    private void moveSegment(String topic, String brokerId) throws Exception {
        String host = brokerId.substring(0, brokerId.indexOf(':'));
        String namespace = topic.substring("topic://".length(), topic.lastIndexOf('/'));
        if (!admin.scalableTopics().getSegmentStats(topic, 0).getOwnerBroker().contains(host)) {
            admin.namespaces().unloadNamespaceBundle(namespace, BUNDLE, brokerId);
        }
        Awaitility.await().atMost(Duration.ofSeconds(60)).ignoreExceptions().untilAsserted(() -> {
            var stats = admin.scalableTopics().getSegmentStats(topic, 0);
            assertThat(stats.getOwnerBroker()).contains(host);
            assertThat(stats.getSubscriptions().get("sub").getConsumers()).isNotEmpty();
        });
    }

    /** Through the new broker, since the old one doesn't know the setting, and until the new one has applied it. */
    private void changeSetting(boolean enabled) throws Exception {
        @Cleanup
        PulsarAdmin newAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(pulsarCluster.getAnyBroker().getHttpServiceUrl()).build();
        newAdmin.brokers().updateDynamicConfiguration(SETTING, String.valueOf(enabled));
        Awaitility.await().untilAsserted(() -> assertThat(newAdmin.brokers().getRuntimeConfigurations())
                .containsEntry(SETTING, String.valueOf(enabled)));
    }

    private QueueConsumer<String> subscribe(String topic) throws Exception {
        return client.newQueueConsumer(Schema.string()).topic(topic).subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST).subscribe();
    }

    private static void send(Producer<String> producer, Transaction transaction, String value) throws Exception {
        for (int i = 0; i < MESSAGES; i++) {
            producer.newMessage().transaction(transaction).value(value).send();
        }
    }

    private static List<Message<String>> receive(QueueConsumer<String> consumer, String value) throws Exception {
        List<Message<String>> messages = new ArrayList<>();
        for (int i = 0; i < MESSAGES; i++) {
            Message<String> message = consumer.receive(Duration.ofSeconds(30));
            assertThat(message).as("message " + i + " of " + value).isNotNull();
            assertThat(message.value()).isEqualTo(value);
            messages.add(message);
        }
        return messages;
    }
}
