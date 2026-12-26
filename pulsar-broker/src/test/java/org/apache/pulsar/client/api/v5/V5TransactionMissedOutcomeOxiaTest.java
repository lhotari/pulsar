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
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.testcontext.NonClosingProxyHandler;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.broker.transaction.metadata.TxnEvent;
import org.apache.pulsar.broker.transaction.metadata.TxnHeader;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnPaths;
import org.apache.pulsar.broker.transaction.metadata.TxnState;
import org.apache.pulsar.broker.transaction.metadata.Versioned;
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
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * What the readers of a segment get when the outcome of a transaction is stored, but its event isn't, as after a crash
 * of the coordinator between the two. The coordinator's cleanup would write the event only after 15 minutes.
 */
@Test(groups = "broker")
@CustomLog
public class V5TransactionMissedOutcomeOxiaTest extends MockedPulsarServiceBaseTest {

    private static final String NAMESPACE = "pulsar/txn-missed-outcome";
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private OxiaContainer oxiaServer;
    private MetadataStoreExtended metadataStore;
    private TxnMetadataStore txnStore;
    private PulsarClient v5Client;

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
        txnStore = new TxnMetadataStore(metadataStore);
    }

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
        admin.namespaces().createNamespace(NAMESPACE, Sets.newHashSet("test"));
        admin.namespaces().createNamespace(NamespaceName.SYSTEM_NAMESPACE.toString());
        pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .createPartitionedTopic(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN,
                        new PartitionedTopicMetadata(1));
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> pulsar.getTransactionCoordinatorV5() != null
                && pulsar.getTransactionCoordinatorV5().isLeaderFor(0));
        v5Client = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(5)).build()).build();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        try {
            if (v5Client != null) {
                v5Client.close();
                v5Client = null;
            }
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

    @DataProvider
    public static Object[][] cases() {
        return new Object[][] {{true, TxnState.COMMITTED}, {false, TxnState.COMMITTED}, {false, TxnState.ABORTED}};
    }

    @Test(dataProvider = "cases")
    public void testReadersOfSegment(boolean eventStored, TxnState outcome) throws Exception {
        String topic = newTopic();
        String segment = segmentOf(topic);
        @Cleanup
        Producer<String> producer = producer(v5Client, topic);
        @Cleanup
        QueueConsumer<String> queue = v5Client.newQueueConsumer(Schema.string()).topic(topic)
                .subscriptionName("queue").subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();
        @Cleanup
        StreamConsumer<String> stream = v5Client.newStreamConsumer(Schema.string()).topic(topic)
                .subscriptionName("stream").subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();
        @Cleanup
        CheckpointConsumer<String> checkpoint = v5Client.newCheckpointConsumer(Schema.string()).topic(topic)
                .startPosition(Checkpoint.earliest()).create();
        Map<String, Receiver> readers = new LinkedHashMap<>();
        readers.put("queue", timeout -> {
            Message<String> message = queue.receive(timeout);
            if (message != null) {
                queue.acknowledge(message.id());
            }
            return message;
        });
        readers.put("stream", timeout -> {
            Message<String> message = stream.receive(timeout);
            if (message != null) {
                stream.acknowledgeCumulative(message.id());
            }
            return message;
        });
        readers.put("checkpoint", checkpoint::receive);

        producer.newMessage().value("before").send();
        for (var reader : readers.entrySet()) {
            assertThat(receive(reader.getValue(), 1, TIMEOUT)).as(reader.getKey()).containsExactly("before");
        }

        Transaction txn = v5Client.newTransaction();
        producer.newMessage().transaction(txn).value("in-txn").send();
        String txnId = txnsOf(segment).get(0);
        // The buffer looks the outcome up once after the first operation record: let it find the transaction open
        Thread.sleep(1000);
        Versioned<TxnHeader> open = txnStore.getHeader(txnId).get().orElseThrow();
        // The coordinator's first step. Its event is left out
        txnStore.updateHeader(txnId, new TxnHeader(outcome, open.value().getTimeout(),
                open.value().getCreatedAt(), Instant.now(), open.value().getOwner()), open.version()).get();
        long ended = System.nanoTime();
        if (eventStored) {
            txnStore.publishSegmentEvent(segment, new TxnEvent(txnId, outcome)).get();
        }
        producer.newMessage().value("plain").send();
        @Cleanup
        QueueConsumer<String> late = v5Client.newQueueConsumer(Schema.string()).topic(topic)
                .subscriptionName("late").subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST).subscribe();
        readers.put("late", timeout -> {
            Message<String> message = late.receive(timeout);
            if (message != null) {
                late.acknowledge(message.id());
            }
            return message;
        });
        assertThat(receive(readers.get("late"), 1, TIMEOUT)).containsExactly("before");

        List<String> all = outcome == TxnState.COMMITTED ? List.of("in-txn", "plain") : List.of("plain");
        if (!eventStored) {
            for (var reader : readers.entrySet()) {
                assertThat(receive(reader.getValue(), 1, Duration.ofSeconds(1))).as(reader.getKey()).isEmpty();
            }
        }
        // The check finds the transaction at the second time, after 10 to 20 seconds
        Duration limit = !eventStored ? Duration.ofSeconds(25) : TIMEOUT;
        for (var reader : readers.entrySet()) {
            assertThat(receive(reader.getValue(), all.size(), limit)).as(reader.getKey()).isEqualTo(all);
            log.info().attr("event", eventStored).attr("outcome", outcome).attr("reader", reader.getKey())
                    .attr("millis", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - ended)).log("Readable");
        }
    }

    private interface Receiver {
        Message<String> receive(Duration timeout) throws Exception;
    }

    private static List<String> receive(Receiver receiver, int count, Duration timeout) throws Exception {
        List<String> values = new ArrayList<>();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (values.size() < count && System.nanoTime() < deadline) {
            Message<String> message = receiver.receive(Duration.ofMillis(200));
            if (message != null) {
                values.add(message.value());
            }
        }
        return values;
    }

    private static Producer<String> producer(PulsarClient client, String topic) throws Exception {
        return client.newProducer(Schema.string()).topic(topic).batchingPolicy(BatchingPolicy.ofDisabled()).create();
    }

    private String newTopic() throws Exception {
        String name = "topic://" + NAMESPACE + "/t-" + UUID.randomUUID().toString().substring(0, 8);
        admin.scalableTopics().createScalableTopic(name, 1);
        return name;
    }

    private String segmentOf(String topic) throws Exception {
        var info = admin.scalableTopics().getMetadata(topic).getSegments().values().iterator().next();
        return SegmentTopicName.fromParent(TopicName.get(topic),
                new HashRange(info.getHashRange().getStart(), info.getHashRange().getEnd()),
                info.getSegmentId()).toString();
    }

    private List<String> txnsOf(String segment) throws Exception {
        List<GetResult> records = new ArrayList<>();
        txnStore.listWritesBySegment(segment, ScanConsumer.collectInto(records)).get();
        return records.stream().map(r -> TxnPaths.txnIdFromOpPath(r.getStat().getPath())).distinct().toList();
    }
}
