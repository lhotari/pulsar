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
import com.google.common.collect.Sets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.client.api.v5.config.BatchingPolicy;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Transactional sends that wait in the client: until their segment is registered with the transaction, or until
 * they can be handed to a segment's producer.
 */
public class V5TransactionWaitingSendsTest extends MockedPulsarServiceBaseTest {

    private final String myNamespace = "pulsar/txn-waiting-sends";
    private PulsarClient v5Client;

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        ServiceConfiguration config = getDefaultConf();
        config.setTransactionCoordinatorEnabled(true);
        config.setTopicLevelPoliciesEnabled(false);
        super.internalSetup(config);

        admin.clusters().createCluster("test",
                ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        admin.tenants().createTenant(NamespaceName.SYSTEM_NAMESPACE.getTenant(),
                new TenantInfoImpl(Sets.newHashSet("appid1"), Sets.newHashSet("test")));
        admin.namespaces().createNamespace(myNamespace, Sets.newHashSet("test"));
        admin.namespaces().createNamespace(NamespaceName.SYSTEM_NAMESPACE.toString());
        pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .createPartitionedTopic(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN,
                        new PartitionedTopicMetadata(1));

        v5Client = PulsarClient.builder()
                .serviceUrl(pulsar.getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(1)).build())
                .build();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        if (v5Client != null) {
            v5Client.close();
            v5Client = null;
        }
        super.internalCleanup();
    }

    @DataProvider
    private Object[][] keys() {
        // Only the order of the messages of a key is guaranteed.
        return new Object[][] {{"key"}, {null}};
    }

    /** The first transactional send to a segment waits until the segment is registered with the transaction. */
    @Test(dataProvider = "keys")
    public void testPlainMessageDoesNotOvertakeTheFirstTransactionalMessageToASegment(String key) throws Exception {
        String topic = newTopic(1);
        @Cleanup
        Producer<String> producer = newProducer(topic);
        producer.newMessage().value("warm-up").send();
        Transaction txn = v5Client.newTransaction();

        var txnMessage = producer.async().newMessage().transaction(txn).value("txn");
        var plainMessage = producer.async().newMessage().value("plain");
        if (key != null) {
            txnMessage.key(key);
            plainMessage.key(key);
        }
        var txnSend = txnMessage.send();
        var plainSend = plainMessage.send();
        MessageId txnId = txnSend.get(10, TimeUnit.SECONDS);
        MessageId plainId = plainSend.get(10, TimeUnit.SECONDS);
        txn.commit();
        assertThat(txnId).isLessThan(plainId);
    }

    /** The same with sequence IDs of the application and deduplication: here the overtaken message is lost. */
    @Test
    public void testOvertakenTransactionalMessageIsNotDroppedAsADuplicate() throws Exception {
        admin.namespaces().setDeduplicationStatus(myNamespace, true);
        String topic = newTopic(1);
        @Cleanup
        Producer<String> producer = newProducer(topic);
        @Cleanup
        StreamConsumer<String> consumer = v5Client.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();
        producer.newMessage().sequenceId(1).value("1").send();
        Transaction txn = v5Client.newTransaction();

        var txnSend = producer.async().newMessage().sequenceId(7).transaction(txn).value("7").send();
        var plainSend = producer.async().newMessage().sequenceId(8).value("8").send();
        txnSend.get(10, TimeUnit.SECONDS);
        plainSend.get(10, TimeUnit.SECONDS);
        txn.commit();

        assertThat(receive(consumer, 3)).containsExactly("1", "7", "8");
    }

    /**
     * A send that this client has not handed to a segment's producer yet, here because the producer is still being
     * created, belongs to the transaction all the same.
     */
    @Test
    public void testCommitCoversASendThatWaitsInTheClient() throws Exception {
        String topic = newTopic(1);
        @Cleanup
        Producer<String> warm = newProducer(topic);
        @Cleanup
        Producer<String> cold = newProducer(topic);
        @Cleanup
        StreamConsumer<String> consumer = v5Client.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();
        Transaction txn = v5Client.newTransaction();
        warm.newMessage().transaction(txn).value("first").send();

        var waiting = cold.async().newMessage().transaction(txn).value("second").send();
        txn.commit();
        assertThat(waiting).succeedsWithin(Duration.ofSeconds(10));

        assertThat(receive(consumer, 2)).containsExactlyInAnyOrder("first", "second");
    }

    /** The next {@code count} messages, or less if they take too long, and any that follow them. */
    private static List<String> receive(StreamConsumer<String> consumer, int count) throws Exception {
        List<String> received = new ArrayList<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (true) {
            Duration timeout = received.size() < count
                    ? Duration.ofNanos(Math.max(1_000_000, deadline - System.nanoTime())) : Duration.ofSeconds(1);
            Message<String> msg = consumer.receive(timeout);
            if (msg == null) {
                return received;
            }
            received.add(msg.value());
        }
    }

    private String newTopic(int segments) throws Exception {
        String topic = "topic://" + myNamespace + "/scalable-" + UUID.randomUUID().toString().substring(0, 8);
        admin.scalableTopics().createScalableTopic(topic, segments);
        return topic;
    }

    private Producer<String> newProducer(String topic) throws Exception {
        return v5Client.newProducer(Schema.string())
                .topic(topic)
                .batchingPolicy(BatchingPolicy.ofDisabled())
                .create();
    }
}
