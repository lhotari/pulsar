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
import io.oxia.testcontainers.OxiaContainer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.testcontext.NonClosingProxyHandler;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.api.v5.config.BatchingPolicy;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.assertj.core.api.SoftAssertions;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * The first transaction of a coordinator has the number 0. It must keep its pending acks on a segment until it ends,
 * also when a later transaction of the coordinator ends before it. Uses a broker of its own, whose coordinator has no
 * transactions yet, and Oxia as the metadata store.
 */
@Test(groups = "broker")
public class V5FirstTransactionAckTest extends MockedPulsarServiceBaseTest {

    private static final String NAMESPACE = "pulsar/first-txn-ack";
    private static final String TOPIC = "topic://" + NAMESPACE + "/scalable";
    private static final String SUBSCRIPTION = "sub";
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private OxiaContainer oxiaServer;
    private MetadataStoreExtended metadataStore;

    @Override
    protected void configureMetadataStores(PulsarTestContext.Builder builder) {
        oxiaServer = OxiaTestServer.start(1);
        try {
            metadataStore = MetadataStoreExtended.create("oxia://" + oxiaServer.getServiceAddress(),
                    MetadataStoreConfig.builder().fsyncEnable(false)
                            .metadataStoreName(MetadataStoreConfig.METADATA_STORE).build());
        } catch (MetadataStoreException e) {
            throw new IllegalStateException(e);
        }
        MetadataStoreExtended shared =
                NonClosingProxyHandler.createNonClosingProxy(metadataStore, MetadataStoreExtended.class);
        builder.localMetadataStore(shared).configurationMetadataStore(shared);
    }

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        ServiceConfiguration config = getDefaultConf();
        config.setTransactionCoordinatorEnabled(true);
        config.setTopicLevelPoliciesEnabled(false);
        // One coordinator, so that both transactions belong to it
        config.setTransactionCoordinatorScalableTopicsParallelism(1);
        super.internalSetup(config);

        admin.clusters().createCluster("test",
                ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        admin.tenants().createTenant(NamespaceName.SYSTEM_NAMESPACE.getTenant(),
                new TenantInfoImpl(Sets.newHashSet("appid1"), Sets.newHashSet("test")));
        admin.namespaces().createNamespace(NAMESPACE, Sets.newHashSet("test"));
        admin.namespaces().createNamespace(NamespaceName.SYSTEM_NAMESPACE.toString());
        pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .createPartitionedTopic(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN,
                        new PartitionedTopicMetadata(1));
        admin.scalableTopics().createScalableTopic(TOPIC, 1);
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        try {
            super.internalCleanup();
        } finally {
            if (metadataStore != null) {
                metadataStore.close();
                metadataStore = null;
            }
            if (oxiaServer != null) {
                oxiaServer.close();
                oxiaServer = null;
            }
        }
    }

    @Test
    public void testFirstTransactionKeepsItsAcksWhenLaterOneEnds() throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(5)).build()).build();
        try (var producer = client.newProducer(Schema.string()).topic(TOPIC)
                .batchingPolicy(BatchingPolicy.ofDisabled()).create()) {
            producer.newMessage().value("m-0").send();
            producer.newMessage().value("m-1").send();
        }
        var meta = admin.scalableTopics().getMetadata(TOPIC).getSegments().values().iterator().next();
        String segment = SegmentTopicName.fromParent(TopicName.get(TOPIC),
                new HashRange(meta.getHashRange().getStart(), meta.getHashRange().getEnd()),
                meta.getSegmentId()).toString();

        @Cleanup
        QueueConsumer<String> consumer = subscribe(client);
        Message<String> m0 = consumer.receive(TIMEOUT);
        Message<String> m1 = consumer.receive(TIMEOUT);
        assertThat(List.of(m0.value(), m1.value())).containsExactly("m-0", "m-1");
        Transaction first = client.newTransaction();
        consumer.acknowledge(m0.id(), first);
        TxnID firstId = awaitPendingAck(segment);
        assertThat(firstId.getLeastSigBits()).as("number of the first transaction").isZero();
        Transaction later = client.newTransaction();
        consumer.acknowledge(m1.id(), later);
        awaitPendingAcks(segment, firstId, new TxnID(firstId.getMostSigBits(), 1));

        later.commit();
        // The record of its ack stays, since the cursor's position can't pass the message of the first transaction
        awaitBacklog(segment, 1);

        SoftAssertions soft = new SoftAssertions();
        soft.assertThat(receiveAll(consumer)).as("delivered again while the transaction is open").isEmpty();
        // Only now, because a wrong delete would come after the commit of the later transaction
        soft.assertThat(pendingAcks(segment)).as("records").contains(firstId);
        first.commit();
        awaitBacklog(segment, 0);
        consumer.close();
        // Loaded again, the subscription has only what is persisted
        topic(segment).close().get(20, TimeUnit.SECONDS);
        @Cleanup
        QueueConsumer<String> next = subscribe(client);
        soft.assertThat(receiveAll(next)).as("delivered again after the commit").isEmpty();
        soft.assertAll();
    }

    private static QueueConsumer<String> subscribe(PulsarClient client) throws Exception {
        return client.newQueueConsumer(Schema.string()).topic(TOPIC).subscriptionName(SUBSCRIPTION)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST).subscribe();
    }

    private static List<String> receiveAll(QueueConsumer<String> consumer) throws Exception {
        List<String> values = new ArrayList<>();
        Message<String> message;
        while ((message = consumer.receive(Duration.ofSeconds(3))) != null) {
            values.add(message.value());
        }
        return values;
    }

    /** Returns the transaction of the only pending ack, once there is one. */
    private TxnID awaitPendingAck(String segment) {
        return Awaitility.await().atMost(TIMEOUT).until(() -> pendingAcks(segment), acks -> acks.size() == 1).get(0);
    }

    private void awaitPendingAcks(String segment, TxnID... txnIds) {
        Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(pendingAcks(segment)).containsExactlyInAnyOrder(txnIds));
    }

    private void awaitBacklog(String segment, int messages) {
        Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(topic(segment).getSubscription(SUBSCRIPTION)
                .getCursor().getNumberOfEntriesInBacklog(true)).isEqualTo(messages));
    }

    private PersistentTopic topic(String segment) throws Exception {
        return (PersistentTopic) pulsar.getBrokerService().getTopic(segment, false).get(20, TimeUnit.SECONDS)
                .orElseThrow();
    }

    private List<TxnID> pendingAcks(String segment) throws Exception {
        return new TxnMetadataStore(pulsar.getLocalMetadataStore())
                .collectAckOpsForSegmentSubscription(segment, SUBSCRIPTION).get(20, TimeUnit.SECONDS)
                .stream().map(op -> TxnIds.fromKey(op.txnId())).toList();
    }
}
