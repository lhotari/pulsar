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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.buffer.TransactionBufferProvider;
import org.apache.pulsar.broker.transaction.buffer.impl.MetadataTransactionBuffer;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.awaitility.Awaitility;
import org.mockito.MockedStatic;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** A delete or close of a segment in which something fails after its transaction buffer was closed. */
@Test(groups = "broker")
public class SegmentClosedTransactionBufferTest extends V5ClientBaseTest {

    /** Fails the next close of a buffer, after it: stands for any later step that fails. */
    private final AtomicBoolean fail = new AtomicBoolean();
    private TransactionBufferProvider originalProvider;
    private TxnMetadataStore txnStore;
    private PulsarClient client;
    private String topic;
    private PersistentTopic segment;

    @BeforeMethod(alwaysRun = true)
    public void loadSegment() throws Exception {
        fail.set(false);
        topic = newScalableTopic(1);
        var info = admin.scalableTopics().getMetadata(topic).getSegments().values().iterator().next();
        var range = info.getHashRange();
        String name = SegmentTopicName.fromParent(TopicName.get(topic), HashRange.of(range.getStart(), range.getEnd()),
                info.getSegmentId()).toString();
        txnStore = new TxnMetadataStore(getPulsar().getLocalMetadataStore());
        originalProvider = getPulsar().getTransactionBufferProvider();
        getPulsar().setTransactionBufferProvider(origin -> origin.getName().equals(name)
                ? new MetadataTransactionBuffer((PersistentTopic) origin, txnStore) {
                    @Override
                    public CompletableFuture<Void> closeAsync() {
                        return super.closeAsync().thenCompose(__ -> fail.compareAndSet(true, false)
                                ? CompletableFuture.failedFuture(new MetadataStoreException("injected"))
                                : CompletableFuture.completedFuture(null));
                    }
                } : originalProvider.newTransactionBuffer(origin));
        admin.namespaces().unload(getNamespace());
        client = track(PulsarClient.builder().serviceUrl(getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(2)).build()).build());
        segment = (PersistentTopic) getTopicIfExists(name).get(30, TimeUnit.SECONDS).orElseThrow();
    }

    @AfterMethod(alwaysRun = true)
    public void restoreProvider() {
        if (originalProvider != null) {
            getPulsar().setTransactionBufferProvider(originalProvider);
        }
    }

    @DataProvider
    public Object[][] deleteOrClose() {
        return new Object[][]{{true, true}, {true, false}, {false, true}, {false, false}};
    }

    @Test(dataProvider = "deleteOrClose", timeOut = 90_000)
    public void segmentIsLoadedAgainAfterItsBufferWasClosed(boolean delete, boolean watermark) throws Exception {
        try (Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create()) {
            if (watermark) {
                Transaction aborted = client.newTransaction();
                producer.newMessage().key("k").transaction(aborted).value("aborted").send();
                aborted.abort();
                Awaitility.await().untilAsserted(() ->
                        assertThat(txnStore.getSegmentWatermark(segment.getName()).get()).isPresent());
            }
            Transaction open = client.newTransaction();
            producer.newMessage().key("k").transaction(open).value("open").send();
            assertThat(txnStore.getSegmentWatermark(segment.getName()).get().isPresent()).isEqualTo(watermark);
            fail.set(true);

            if (delete) {
                assertThat(segment.deleteForcefully()).failsWithin(Duration.ofSeconds(20))
                        .withThrowableOfType(ExecutionException.class).havingRootCause().withMessage("injected");
            } else {
                assertThat(segment.close(false)).succeedsWithin(Duration.ofSeconds(20));
            }

            assertThat(fail).as("the injected failure is still to come").isFalse();
            // Nobody closes the segment again. The producer that is connected may have loaded it already.
            Awaitility.await().untilAsserted(() -> assertThat(getPulsar().getBrokerService()
                    .getTopicReference(segment.getName()).orElse(null)).isNotSameAs(segment));
            try (QueueConsumer<String> consumer = subscribe()) {
                assertThat(consumer.receive(Duration.ofSeconds(3))).as("before the commit").isNull();
                open.commit();
                producer.newMessage().key("k").value("after").send();
                assertThat(List.of(receive(consumer), receive(consumer))).containsExactly("open", "after");
            }
        }
        assertThat(segment.isFenced()).as("the closed segment stays fenced").isTrue();
    }

    @Test(timeOut = 90_000)
    public void clientsAreDisconnectedIfTheLookupOfTheNextBrokerFails() throws Exception {
        try (Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();
             QueueConsumer<String> consumer = subscribe()) {
            producer.newMessage().key("k").value("before").send();
            assertThat(receive(consumer)).isEqualTo("before");
            assertThat(segment.getProducers()).as("producers before the close").hasSize(1);
            Awaitility.await().untilAsserted(() -> assertThat(
                    segment.getSubscription("sub").getNumberOfEntriesInBacklog(false)).isZero());

            // Only on this thread, on which the close makes the lookup
            try (MockedStatic<ExtensibleLoadManagerImpl> loadManager =
                         mockStatic(ExtensibleLoadManagerImpl.class, CALLS_REAL_METHODS)) {
                loadManager.when(() -> ExtensibleLoadManagerImpl.getAssignedBrokerLookupData(any(), any()))
                        .thenReturn(CompletableFuture.failedFuture(new MetadataStoreException("injected")));
                assertThat(segment.close(false)).succeedsWithin(Duration.ofSeconds(20));
                loadManager.verify(() -> ExtensibleLoadManagerImpl.getAssignedBrokerLookupData(any(), any()));
            }

            Awaitility.await().untilAsserted(() -> {
                assertThat(segment.getProducers()).as("producers of the closed segment").isEmpty();
                assertThat(segment.getSubscription("sub").getConsumers()).as("consumers of the closed segment")
                        .isEmpty();
            });
            producer.newMessage().key("k").value("after").send();
            assertThat(receive(consumer)).isEqualTo("after");
        }
    }

    @Test(timeOut = 90_000)
    public void aTransferGoesOnAfterItsBufferWasClosed() throws Exception {
        fail.set(true);

        assertThat(segment.close(false, false)).succeedsWithin(Duration.ofSeconds(20));

        assertThat(fail).as("the injected failure is still to come").isFalse();
        assertThat(segment.isFenced()).isTrue();
        assertThat(getPulsar().getBrokerService().getTopicReference(segment.getName())).containsSame(segment);
        assertThat(segment.close(true, false)).succeedsWithin(Duration.ofSeconds(20));
        assertThat(getPulsar().getBrokerService().getTopicReference(segment.getName())).isEmpty();
    }

    private QueueConsumer<String> subscribe() throws Exception {
        return client.newQueueConsumer(Schema.string()).topic(topic).subscriptionName("sub")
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
