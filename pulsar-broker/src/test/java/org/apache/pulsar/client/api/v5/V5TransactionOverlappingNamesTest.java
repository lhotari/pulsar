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
package org.apache.pulsar.client.api.v5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.google.common.collect.Sets;
import io.oxia.testcontainers.OxiaContainer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import lombok.Cleanup;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Tests transactions whose subscriptions or segments have names of which one continues another, on an Oxia with a
 * single shard, so that the events of all of them are on the same one.
 */
@Test(groups = "broker-api")
public class V5TransactionOverlappingNamesTest extends MockedPulsarServiceBaseTest {

    private static final int MESSAGES = 5;
    private static final String SETTING = "transactionCoordinatorScalableTopicsOutcomePathsEnabled";

    private OxiaContainer oxiaServer;
    private MetadataStoreExtended store;
    private PulsarClient client;

    @Override
    protected void customizeMainPulsarTestContextBuilder(PulsarTestContext.Builder builder) {
        builder.localMetadataStore(store).configurationMetadataStore(store);
    }

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        oxiaServer = OxiaTestServer.start(1);
        store = MetadataStoreExtended.create("oxia://" + oxiaServer.getServiceAddress(),
                MetadataStoreConfig.builder().build());
        var config = getDefaultConf();
        config.setTransactionCoordinatorEnabled(true);
        config.setTopicLevelPoliciesEnabled(false);
        config.setTransactionCoordinatorScalableTopicsOutcomePathsEnabled(true);
        super.internalSetup(config);
        admin.clusters().createCluster("test",
                ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        admin.tenants().createTenant("pulsar", new TenantInfoImpl(Sets.newHashSet("appid1"), Sets.newHashSet("test")));
        admin.namespaces().createNamespace("pulsar/names", Sets.newHashSet("test"));
        admin.namespaces().createNamespace(NamespaceName.SYSTEM_NAMESPACE.toString());
        pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .createPartitionedTopic(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN,
                        new PartitionedTopicMetadata(1));
        client = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(5)).build()).build();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        if (client != null) {
            client.close();
            client = null;
        }
        super.internalCleanup();
        if (store != null) {
            store.close();
            store = null;
        }
        if (oxiaServer != null) {
            oxiaServer.close();
            oxiaServer = null;
        }
    }

    @DataProvider
    public Object[][] otherNames() {
        return new Object[][] {{"sub-1"}, {"sub-1-prod"}, {"sub-0"}, {"sub-a"}};
    }

    @Test(dataProvider = "otherNames")
    public void acksOfOverlappingSubscriptions(String other) throws Exception {
        String topic = newTopic("t-" + UUID.randomUUID());
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();
        @Cleanup
        QueueConsumer<String> otherConsumer = subscribe(topic, other);
        @Cleanup
        QueueConsumer<String> consumer = subscribe(topic, "sub");

        // Each in a transaction of its own, then both in one, several times
        for (int round = 0; round < 3; round++) {
            for (List<QueueConsumer<String>> consumers : List.of(List.of(otherConsumer), List.of(consumer))) {
                send(producer, null);
                acknowledge(consumers).commit();
                (consumers.contains(consumer) ? List.of(otherConsumer) : List.of(consumer)).forEach(c ->
                        receive(c).forEach(m -> c.acknowledge(m.id())));
                awaitNoBacklog(topic, "sub", other);
            }

            send(producer, null);
            Transaction aborted = acknowledge(List.of(otherConsumer, consumer));
            aborted.abort();
            // Delivered again, and then acknowledged for good
            acknowledge(List.of(otherConsumer, consumer)).commit();
            awaitNoBacklog(topic, "sub", other);
        }
    }

    @Test
    public void messagesOfOverlappingSegments() throws Exception {
        String topic = newTopic("orders-" + UUID.randomUUID());
        String nested = newTopic(topic.substring(topic.lastIndexOf('/') + 1) + "/0000-ffff-0-1");
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();
        @Cleanup
        Producer<String> nestedProducer = client.newProducer(Schema.string()).topic(nested).create();
        @Cleanup
        QueueConsumer<String> consumer = subscribe(topic, "sub");
        @Cleanup
        QueueConsumer<String> nestedConsumer = subscribe(nested, "sub");

        for (int round = 0; round < 3; round++) {
            for (List<Producer<String>> producers : List.of(List.of(nestedProducer), List.of(producer),
                    List.of(producer, nestedProducer))) {
                Transaction aborted = client.newTransaction();
                for (Producer<String> p : producers) {
                    p.newMessage().transaction(aborted).value("aborted").send();
                }
                aborted.abort();
                Transaction committed = client.newTransaction();
                for (Producer<String> p : producers) {
                    send(p, committed);
                }
                committed.commit();

                for (QueueConsumer<String> c : List.of(consumer, nestedConsumer)) {
                    if (producers.contains(c == consumer ? producer : nestedProducer)) {
                        List<Message<String>> messages = receive(c);
                        assertThat(messages).extracting(Message::value).doesNotContain("aborted");
                        messages.forEach(m -> c.acknowledge(m.id()));
                    }
                }
            }
        }
    }

    /**
     * With the setting off, the default, the collision remains: Oxia rejects the event of "sub" after one of
     * "sub-1-prod". The commit fails for the client although the transaction is committed, and its acknowledgments
     * stay pending. The next event of "sub" that arrives, here on the path of the enabled setting, applies them.
     */
    @Test
    public void commitFailsForACollidingNameWithTheSettingOff() throws Exception {
        try {
            changeSetting(SETTING, false);
            String topic = newTopic("t-" + UUID.randomUUID());
            @Cleanup
            Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();
            @Cleanup
            QueueConsumer<String> otherConsumer = subscribe(topic, "sub-1-prod");
            @Cleanup
            QueueConsumer<String> consumer = subscribe(topic, "sub");
            send(producer, null);
            acknowledge(List.of(otherConsumer)).commit();
            awaitNoBacklog(topic, "sub-1-prod");

            Transaction rejected = acknowledge(List.of(consumer));
            assertThatThrownBy(rejected::commit).hasStackTraceContaining("subscription-events");
            assertThat(backlog(topic, "sub")).isEqualTo(MESSAGES);

            changeSetting(SETTING, true);
            send(producer, null);
            acknowledge(List.of(consumer)).commit();
            awaitNoBacklog(topic, "sub");
        } finally {
            resetSetting();
        }
    }

    @DataProvider
    public Object[][] switchedBack() {
        return new Object[][] {{false}, {true}};
    }

    /**
     * Switching back can cause a rejection that doesn't happen if the setting was always off: the first event of "sub"
     * then isn't on the existing path, where it sorts after those of "sub-0" and protects the sequence of "sub".
     */
    @Test(dataProvider = "switchedBack")
    public void commitFailsAfterSwitchingBack(boolean switchedBack) throws Exception {
        try {
            changeSetting(SETTING, switchedBack);
            String topic = newTopic("t-" + UUID.randomUUID());
            @Cleanup
            Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();
            @Cleanup
            QueueConsumer<String> otherConsumer = subscribe(topic, "sub-0");
            @Cleanup
            QueueConsumer<String> consumer = subscribe(topic, "sub");
            send(producer, null);
            acknowledge(List.of(consumer)).commit();
            awaitNoBacklog(topic, "sub");

            changeSetting(SETTING, false);
            acknowledge(List.of(otherConsumer)).commit();
            awaitNoBacklog(topic, "sub-0");
            send(producer, null);
            Transaction last = acknowledge(List.of(consumer));
            if (switchedBack) {
                assertThatThrownBy(last::commit).hasStackTraceContaining("subscription-events");
                assertThat(backlog(topic, "sub")).isEqualTo(MESSAGES);
            } else {
                last.commit();
                awaitNoBacklog(topic, "sub");
            }
        } finally {
            resetSetting();
        }
    }

    @DataProvider
    public Object[][] outcomePaths() {
        return new Object[][] {{false}, {true}};
    }

    /** Transactions that are open while the setting changes get their outcome, and so do the later ones. */
    @Test(dataProvider = "outcomePaths")
    public void settingChangesDuringTransactions(boolean enabled) throws Exception {
        try {
            changeSetting(SETTING, !enabled);
            String topic = newTopic("t-" + UUID.randomUUID());
            @Cleanup
            Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();
            @Cleanup
            QueueConsumer<String> consumer = subscribe(topic, "consumed");
            send(producer, null);
            acknowledge(List.of(consumer)).commit();
            awaitNoBacklog(topic, "consumed");

            send(producer, null);
            Transaction acknowledged = acknowledge(List.of(consumer));
            Transaction aborted = client.newTransaction();
            producer.newMessage().transaction(aborted).value("aborted").send();
            Transaction committed = client.newTransaction();
            send(producer, committed);
            changeSetting(SETTING, enabled);
            acknowledged.commit();
            aborted.abort();
            committed.commit();

            assertThat(receive(consumer)).extracting(Message::value).doesNotContain("aborted");
            consumer.close();
            // Only the messages of the committed transaction are left, and are acknowledged with the new setting
            @Cleanup
            QueueConsumer<String> reopened = subscribe(topic, "consumed");
            acknowledge(List.of(reopened)).commit();
            awaitNoBacklog(topic, "consumed");
        } finally {
            resetSetting();
        }
    }

    /** Enabled, as in the configuration of this class. */
    private void resetSetting() throws Exception {
        admin.brokers().deleteDynamicConfiguration(SETTING);
        pulsar.getConfiguration().setTransactionCoordinatorScalableTopicsOutcomePathsEnabled(true);
    }

    private void changeSetting(String setting, boolean enabled) throws Exception {
        admin.brokers().updateDynamicConfiguration(setting, String.valueOf(enabled));
        Awaitility.await().untilAsserted(() -> assertThat(
                pulsar.getConfiguration().isTransactionCoordinatorScalableTopicsOutcomePathsEnabled())
                .isEqualTo(enabled));
    }

    private String newTopic(String name) throws Exception {
        String topic = "topic://pulsar/names/" + name;
        admin.scalableTopics().createScalableTopic(topic, 1);
        return topic;
    }

    private QueueConsumer<String> subscribe(String topic, String subscription) throws Exception {
        return client.newQueueConsumer(Schema.string()).topic(topic).subscriptionName(subscription)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST).subscribe();
    }

    private static void send(Producer<String> producer, Transaction transaction) throws Exception {
        for (int i = 0; i < MESSAGES; i++) {
            var message = producer.newMessage().value("m-" + i);
            if (transaction != null) {
                message.transaction(transaction);
            }
            message.send();
        }
    }

    private static List<Message<String>> receive(QueueConsumer<String> consumer) {
        List<Message<String>> messages = new ArrayList<>();
        for (int i = 0; i < MESSAGES; i++) {
            try {
                messages.add(consumer.receive(Duration.ofSeconds(20)));
            } catch (Exception e) {
                throw new AssertionError(e);
            }
            assertThat(messages.get(i)).as("message " + i).isNotNull();
        }
        return messages;
    }

    /** Receives the messages of each consumer and acknowledges them all in one new transaction. */
    private Transaction acknowledge(List<QueueConsumer<String>> consumers) throws Exception {
        Transaction transaction = client.newTransaction();
        for (QueueConsumer<String> consumer : consumers) {
            receive(consumer).forEach(message -> consumer.acknowledge(message.id(), transaction));
        }
        return transaction;
    }

    private long backlog(String topic, String subscription) throws Exception {
        String segment = topic.replace("topic://", "segment://") + "/0000-ffff-0";
        return pulsar.getBrokerService().getTopicIfExists(segment).get().orElseThrow()
                .getSubscription(subscription).getNumberOfEntriesInBacklog(true);
    }

    private void awaitNoBacklog(String topic, String... subscriptions) {
        for (String subscription : subscriptions) {
            Awaitility.await().untilAsserted(() -> assertThat(backlog(topic, subscription))
                    .as("backlog of " + subscription).isZero());
        }
    }
}
