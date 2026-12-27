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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import com.google.common.collect.Sets;
import io.oxia.testcontainers.OxiaContainer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.pulsar.broker.MultiBrokerBaseTest;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.broker.transaction.buffer.TransactionBufferProvider;
import org.apache.pulsar.broker.transaction.buffer.impl.MetadataTransactionBuffer;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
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
import org.testng.annotations.Test;

/**
 * A segment moves on while a broker is still loading it, because the load takes longer than the unload waits for it.
 * The brokers have a session of their own with Oxia.
 */
@Test(groups = "broker")
public class V5SegmentMovedDuringLoadTest extends MultiBrokerBaseTest {

    private static final String NAMESPACE = "public/default";

    private final List<MetadataStoreExtended> stores = new ArrayList<>();
    private OxiaContainer oxiaServer;

    @Override
    protected int numberOfAdditionalBrokers() {
        return 1;
    }

    @Override
    protected void beforeSetup() {
        oxiaServer = OxiaTestServer.start(1);
    }

    @Override
    protected ServiceConfiguration getDefaultConf() {
        ServiceConfiguration config = super.getDefaultConf();
        config.setTransactionCoordinatorEnabled(true);
        config.setTopicLevelPoliciesEnabled(false);
        config.setLoadBalancerSheddingEnabled(false);
        config.setNamespaceBundleUnloadingTimeoutMs(2000);
        return config;
    }

    @Override
    protected void configureMetadataStores(PulsarTestContext.Builder builder) {
        builder.localMetadataStore(newSession(MetadataStoreConfig.METADATA_STORE))
                .configurationMetadataStore(newSession(MetadataStoreConfig.CONFIGURATION_METADATA_STORE));
    }

    @Override
    protected PulsarTestContext.Builder createAdditionalPulsarTestContextBuilder(ServiceConfiguration conf) {
        return createPulsarTestContextBuilder(conf)
                .reuseSpyConfig(pulsarTestContext)
                .bookKeeperClient(pulsarTestContext.getBookKeeperClient());
    }

    private MetadataStoreExtended newSession(String name) {
        try {
            MetadataStoreExtended store = MetadataStoreExtended.create("oxia://" + oxiaServer.getServiceAddress(),
                    MetadataStoreConfig.builder().fsyncEnable(false).metadataStoreName(name).build());
            stores.add(store);
            return store;
        } catch (MetadataStoreException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    protected void additionalSetup() throws Exception {
        admin.tenants().createTenant(NamespaceName.SYSTEM_NAMESPACE.getTenant(),
                new TenantInfoImpl(Sets.newHashSet("appid1"), Sets.newHashSet(configClusterName)));
        admin.namespaces().createNamespace(NamespaceName.SYSTEM_NAMESPACE.toString());
        pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .createPartitionedTopic(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN,
                        new PartitionedTopicMetadata(1));
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> getAllBrokers().stream()
                .anyMatch(broker -> broker.getTransactionCoordinatorV5() != null
                        && broker.getTransactionCoordinatorV5().isLeaderFor(0)));
    }

    @Override
    protected void onCleanup() {
        super.onCleanup();
        for (MetadataStoreExtended store : stores) {
            try {
                store.close();
            } catch (Exception e) {
                // The server is stopped anyway
            }
        }
        stores.clear();
        if (oxiaServer != null) {
            oxiaServer.close();
            oxiaServer = null;
        }
    }

    @Test(timeOut = 180_000)
    public void producerAndConsumerGoOnAtTheNewOwner() throws Exception {
        String topic = "topic://" + NAMESPACE + "/moved-during-load";
        admin.scalableTopics().createScalableTopic(topic, 1);
        var info = admin.scalableTopics().getMetadata(topic).getSegments().values().iterator().next();
        TopicName segment = SegmentTopicName.fromParent(TopicName.get(topic),
                HashRange.of(info.getHashRange().getStart(), info.getHashRange().getEnd()), info.getSegmentId());

        @Cleanup PulsarClient client = newV5Client();
        @Cleanup Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();
        @Cleanup QueueConsumer<String> consumer = client.newQueueConsumer(Schema.string()).topic(topic)
                .subscriptionName("sub").subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();
        Transaction open = client.newTransaction();
        producer.newMessage().key("k").value("before the move").transaction(open).send();

        PulsarService newOwner = ownerOf(segment);
        PulsarService slow = getAllBrokers().stream().filter(broker -> broker != newOwner).findFirst().orElseThrow();
        CompletableFuture<Void> scanning = new CompletableFuture<>();
        CompletableFuture<Void> scan = new CompletableFuture<>();
        AtomicReference<MetadataTransactionBuffer> slowBuffer = holdFirstScan(slow, segment, scanning, scan);
        try {
            moveTo(slow, segment);
            scanning.get(60, TimeUnit.SECONDS);
            moveTo(newOwner, segment);

            // The new owner's operation record is there before the slow broker scans them
            @Cleanup PulsarClient otherClient = newV5Client();
            @Cleanup Producer<String> otherProducer =
                    otherClient.newProducer(Schema.string()).topic(topic).create();
            Transaction aborted = otherClient.newTransaction();
            otherProducer.newMessage().key("k").value("aborted").transaction(aborted).send();
            assertThat(ownerOf(segment)).isSameAs(newOwner);
            assertThat(opRecordsOf(segment)).hasSize(2);

            scan.complete(null);
            assertThatThrownBy(() -> slowBuffer.get().checkIfTBRecoverCompletely().get(30, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(ManagedLedgerException.BadVersionException.class);
            assertThat(opRecordsOf(segment)).hasSize(2);
            Awaitility.await().untilAsserted(() ->
                    assertThat(slow.getBrokerService().getTopics()).doesNotContainKey(segment.toString()));

            producer.newMessage().key("k").value("after the move").transaction(open).send();
            open.commit();
            aborted.abort();
            producer.newMessage().key("k").value("last").send();
            Set<String> received = Sets.newLinkedHashSet();
            Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
                Message<String> message = consumer.receive(Duration.ofMillis(200));
                if (message != null) {
                    received.add(message.value());
                    consumer.acknowledge(message.id());
                }
                assertThat(received).containsExactly("before the move", "after the move", "last");
            });
            assertThat(ownerOf(segment)).isSameAs(newOwner);
        } finally {
            scan.complete(null);
        }
    }

    private PulsarClient newV5Client() throws Exception {
        return PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(5)).build()).build();
    }

    /** The broker's next recovery of the segment waits before it scans the operation records. */
    private static AtomicReference<MetadataTransactionBuffer> holdFirstScan(PulsarService broker, TopicName segment,
                                                                            CompletableFuture<Void> scanning,
                                                                            CompletableFuture<Void> scan) {
        AtomicReference<MetadataTransactionBuffer> held = new AtomicReference<>();
        TransactionBufferProvider provider = broker.getTransactionBufferProvider();
        broker.setTransactionBufferProvider(origin -> {
            if (!origin.getName().equals(segment.toString()) || held.get() != null) {
                return provider.newTransactionBuffer(origin);
            }
            TxnMetadataStore store = new TxnMetadataStore(broker.getLocalMetadataStore());
            TxnMetadataStore controlled = spy(store);
            doAnswer(call -> {
                scanning.complete(null);
                return scan.thenCompose(__ -> store.listWritesBySegment(call.getArgument(0), call.getArgument(1)));
            }).when(controlled).listWritesBySegment(any(), any());
            held.set(new MetadataTransactionBuffer((PersistentTopic) origin, controlled));
            return held.get();
        });
        return held;
    }

    private void moveTo(PulsarService broker, TopicName segment) throws Exception {
        String bundle = broker.getNamespaceService().getBundle(segment).getBundleRange();
        admin.namespaces().unloadNamespaceBundle(NAMESPACE, bundle, broker.getBrokerId());
    }

    private PulsarService ownerOf(TopicName segment) throws Exception {
        for (PulsarService broker : getAllBrokers()) {
            if (broker.getNamespaceService().isServiceUnitOwnedAsync(segment).get(10, TimeUnit.SECONDS)) {
                return broker;
            }
        }
        throw new AssertionError("No broker owns " + segment);
    }

    private List<GetResult> opRecordsOf(TopicName segment) throws Exception {
        List<GetResult> records = new ArrayList<>();
        new TxnMetadataStore(pulsar.getLocalMetadataStore())
                .listWritesBySegment(segment.toString(), ScanConsumer.collectInto(records)).get();
        return records;
    }
}
