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
package org.apache.pulsar.broker.service.scalable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.ServerCnx;
import org.apache.pulsar.broker.service.TopicPoliciesService;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.buffer.TransactionBuffer;
import org.apache.pulsar.broker.transaction.buffer.TransactionBufferProvider;
import org.apache.pulsar.broker.transaction.buffer.impl.MetadataTransactionBuffer;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** A delete of a scalable topic that is refused, or in which the delete of a segment fails. */
@Test(groups = "broker")
public class ScalableTopicFailedSegmentDeleteTest extends V5ClientBaseTest {

    private TransactionBufferProvider originalProvider;
    private String topic;
    private String segment;

    @BeforeMethod(alwaysRun = true)
    public void createTopic() throws Exception {
        originalProvider = getPulsar().getTransactionBufferProvider();
        topic = newScalableTopic(1);
        var info = admin.scalableTopics().getMetadata(topic).getSegments().values().iterator().next();
        var range = info.getHashRange();
        segment = SegmentTopicName.fromParent(TopicName.get(topic), HashRange.of(range.getStart(), range.getEnd()),
                info.getSegmentId()).toString();
    }

    @AfterMethod(alwaysRun = true)
    public void restoreProvider() {
        if (originalProvider != null) {
            getPulsar().setTransactionBufferProvider(originalProvider);
        }
    }

    @Test(timeOut = 120_000)
    public void aRepeatedDeleteFinishesOneInWhichASegmentFailed() throws Exception {
        PulsarClient client = track(PulsarClient.builder().serviceUrl(getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(2)).build()).build());
        AtomicBoolean fail = new AtomicBoolean();
        useBuffer(origin -> new MetadataTransactionBuffer(origin,
                new TxnMetadataStore(getPulsar().getLocalMetadataStore())) {
            @Override
            public CompletableFuture<Void> clearSnapshotAndClose() {
                // Before anything of the segment is deleted
                return fail.get() ? CompletableFuture.failedFuture(new IllegalStateException("injected"))
                        : super.clearSnapshotAndClose();
            }
        });
        admin.namespaces().unload(getNamespace());
        try (Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create()) {
            producer.newMessage().key("k").value("old").send();
            producer.newMessage().key("k").transaction(client.newTransaction()).value("old, open").send();
        }
        assertThat(writeRecords()).as("operation records of the open transaction").isEqualTo(1);
        fail.set(true);

        assertThatThrownBy(() -> admin.scalableTopics().deleteScalableTopic(topic, true))
                .isInstanceOf(PulsarAdminException.ServerSideErrorException.class)
                .hasMessageContaining(segment);

        assertThat(resources().getScalableTopicMetadataAsync(TopicName.get(topic), true).get())
                .hasValueSatisfying(md -> assertThat(md.isDeleted()).as("marked as deleted").isTrue());
        assertThatThrownBy(() -> admin.scalableTopics().createScalableTopic(topic, 1))
                .isInstanceOf(PulsarAdminException.ConflictException.class);
        assertThatThrownBy(() -> lookup(topic)).as("a lookup of the marked topic").hasMessageContaining("not found");
        String regularName = topic.replace("topic://", "persistent://");
        assertThatThrownBy(() -> lookup(regularName)).as("a lookup of its regular name")
                .hasMessageContaining("not found");

        fail.set(false);
        admin.scalableTopics().deleteScalableTopic(topic, true);

        assertThat(resources().getStore().exists(resources().topicPath(TopicName.get(topic))).get())
                .as("the record").isFalse();
        assertThat(writeRecords()).as("operation records of the deleted segment").isZero();
        admin.scalableTopics().createScalableTopic(topic, 1);
        assertOnlyNewMessages();
    }

    @Test(timeOut = 120_000)
    public void aForcedDeleteRemovesASegmentThatCannotBeLoaded() throws Exception {
        try (Producer<String> producer = newProducer()) {
            producer.newMessage().key("k").value("old").send();
        }
        AtomicInteger loads = new AtomicInteger();
        useBuffer(origin -> {
            loads.incrementAndGet();
            throw new IllegalStateException("injected");
        });
        admin.namespaces().unload(getNamespace());

        assertThatThrownBy(() -> admin.scalableTopics().deleteScalableTopic(topic, false))
                .as("without force").isInstanceOf(PulsarAdminException.ServerSideErrorException.class);
        assertThat(isMarkedAsDeleted()).as("marked as deleted").isFalse();
        admin.scalableTopics().deleteScalableTopic(topic, true);

        assertThat(loads).as("failed loads of the segment").hasPositiveValue();
        getPulsar().setTransactionBufferProvider(originalProvider);
        admin.scalableTopics().createScalableTopic(topic, 1);
        assertOnlyNewMessages();
    }

    @Test(timeOut = 120_000)
    public void aClientThatConnectsDuringTheDeleteDoesNotBringASegmentBack() throws Exception {
        TopicName name = TopicName.get(topic);
        assertThat(getPulsar().getBrokerService().isAllowAutoTopicCreationAsync(TopicName.get(segment)).get())
                .as("an active segment can be created by a client").isTrue();

        resources().markScalableTopicDeletedAsync(name).get();
        admin.scalableTopics().deleteSegment(segment, true);

        assertThat(getPulsar().getBrokerService().isAllowAutoTopicCreationAsync(TopicName.get(segment)).get())
                .as("a segment of a topic that is being deleted").isFalse();
        assertThatThrownBy(() -> pulsarClient.newProducer().topic(segment).create())
                .isInstanceOf(PulsarClientException.class);
        assertThat(getPulsar().getPulsarResources().getTopicResources()
                .persistentTopicExists(TopicName.get(segment)).get()).as("the segment").isFalse();
        // The segment is gone already, and that counts as done
        admin.scalableTopics().deleteScalableTopic(topic, true);
    }

    @Test(timeOut = 90_000)
    public void aDeleteOvertakenByAnotherOneKeepsTheSegmentsOfANewTopic() throws Exception {
        CompletableFuture<Void> reached = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        TopicPoliciesService policies = getPulsar().getTopicPoliciesService();
        TopicPoliciesService held = mock(TopicPoliciesService.class, delegatesTo(policies));
        doAnswer(inv -> {
            if (inv.getArgument(0).equals(TopicName.get(topic)) && reached.complete(null)) {
                return release.thenCompose(__ -> policies.deleteTopicPoliciesAsync(inv.getArgument(0)));
            }
            return policies.deleteTopicPoliciesAsync(inv.getArgument(0));
        }).when(held).deleteTopicPoliciesAsync(any());
        getPulsar().setTopicPoliciesService(held);
        try {
            CompletableFuture<Void> overtaken = admin.scalableTopics().deleteScalableTopicAsync(topic, true);
            reached.get(20, TimeUnit.SECONDS);
            admin.scalableTopics().deleteScalableTopic(topic, true);
            admin.scalableTopics().createScalableTopic(topic, 1);
            try (Producer<String> producer = newProducer()) {
                producer.newMessage().key("k").value("new").send();
            }

            release.complete(null);

            assertThat(overtaken).failsWithin(Duration.ofSeconds(20)).withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(PulsarAdminException.NotFoundException.class);
        } finally {
            release.complete(null);
            getPulsar().setTopicPoliciesService(policies);
        }
        assertThat(isMarkedAsDeleted()).isFalse();
        try (QueueConsumer<String> consumer = subscribe()) {
            assertThat(receive(consumer)).isEqualTo("new");
        }
    }

    @Test(timeOut = 60_000)
    public void aSlowDeleteKeepsTheRecordOfANewTopic() throws Exception {
        TopicName name = TopicName.get(topic);
        String incarnation = resources().getScalableTopicMetadataAsync(name, true).get().orElseThrow()
                .getIncarnationId();
        admin.scalableTopics().deleteScalableTopic(topic, true);
        admin.scalableTopics().createScalableTopic(topic, 1);

        resources().deleteMarkedScalableTopicAsync(name, incarnation).get();
        assertThat(isMarkedAsDeleted()).isFalse();

        // Nor if the new one is being deleted by its own delete
        resources().markScalableTopicDeletedAsync(name).get();
        resources().deleteMarkedScalableTopicAsync(name, incarnation).get();
        assertThat(resources().getScalableTopicMetadataAsync(name, true).get()).isPresent();
    }

    @Test(timeOut = 90_000)
    public void deleteWithoutForceRefusesConnectedClientsAndChangesNothing() throws Exception {
        try (Producer<String> producer = newProducer()) {
            // The producer connects to the segment with its first message
            producer.newMessage().key("k").value("first").send();
            assertRefused("a producer");
        }
        try (QueueConsumer<String> consumer = subscribe()) {
            assertRefused("a consumer");
            assertThat(receive(consumer)).isEqualTo("first");
        }

        // The subscription stays, but nobody is connected
        admin.scalableTopics().deleteScalableTopic(topic, false);

        assertThatThrownBy(() -> admin.scalableTopics().getMetadata(topic))
                .isInstanceOf(PulsarAdminException.NotFoundException.class);
    }

    private void useBuffer(Function<PersistentTopic, TransactionBuffer> provider) {
        getPulsar().setTransactionBufferProvider(origin -> origin.getName().equals(segment)
                ? provider.apply((PersistentTopic) origin) : originalProvider.newTransactionBuffer(origin));
    }

    private ScalableTopicResources resources() {
        return getPulsar().getPulsarResources().getScalableTopicResources();
    }

    private void lookup(String name) throws Exception {
        new DagWatchSession(1, TopicName.get(name), mock(ServerCnx.class), resources(),
                getPulsar().getBrokerService(), true).start().get(20, TimeUnit.SECONDS);
    }

    private int writeRecords() throws Exception {
        List<GetResult> records = Collections.synchronizedList(new ArrayList<>());
        new TxnMetadataStore(getPulsar().getLocalMetadataStore())
                .listWritesBySegment(segment, ScanConsumer.collectInto(records)).get();
        return records.size();
    }

    private void assertOnlyNewMessages() throws Exception {
        // The delete removed the schema: a producer adds it again before the consumer connects
        try (Producer<String> producer = newProducer()) {
            producer.newMessage().key("k").value("new").send();
        }
        try (QueueConsumer<String> consumer = subscribe()) {
            assertThat(receive(consumer)).isEqualTo("new");
        }
    }

    private boolean isMarkedAsDeleted() throws Exception {
        return resources().getScalableTopicMetadataAsync(TopicName.get(topic), true).get().orElseThrow().isDeleted();
    }

    private void assertRefused(String client) throws Exception {
        assertThatThrownBy(() -> admin.scalableTopics().deleteScalableTopic(topic, false))
                .as("a delete without force while %s is connected", client)
                .isInstanceOf(PulsarAdminException.PreconditionFailedException.class);
        assertThat(isMarkedAsDeleted()).as("marked as deleted").isFalse();
    }

    private Producer<String> newProducer() throws Exception {
        return v5Client.newProducer(Schema.string()).topic(topic).create();
    }

    private QueueConsumer<String> subscribe() throws Exception {
        return v5Client.newQueueConsumer(Schema.string()).topic(topic).subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST).subscribe();
    }

    private static String receive(QueueConsumer<String> consumer) throws Exception {
        Message<String> message = consumer.receive(Duration.ofSeconds(20));
        if (message == null) {
            return "nothing";
        }
        consumer.acknowledge(message.id());
        return message.value();
    }
}
