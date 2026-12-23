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

import static org.apache.pulsar.broker.BrokerTestUtil.newUniqueName;
import static org.assertj.core.api.Assertions.assertThat;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.PulsarMockBookKeeper;
import org.apache.bookkeeper.client.PulsarMockLedgerHandle;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Sealing a segment whose ledger failed to close: the retry recovers the ledger, and can find messages in it whose
 * publish had failed.
 */
public class ScalableTopicSealRecoveryTest extends MockedPulsarServiceBaseTest {

    private static final String SUBSCRIPTION = "queue-sub";

    private PulsarClient v5Client;

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        internalSetup();
        setupDefaultTenantAndNamespace();
        v5Client = newClient();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        internalCleanup();
    }

    @Test(timeOut = 60000)
    public void testGcKeepsUnacknowledgedMessageOfRecoveredSegment() throws Exception {
        String topic = "topic://public/default/" + newUniqueName("seal-recovery");
        admin.scalableTopics().createScalableTopic(topic, 1);
        ScalableTopicController controller = pulsar.getBrokerService().getScalableTopicService()
                .getOrCreateController(TopicName.get(topic)).get();
        long parent = segmentIds(topic).get(0);
        String parentTopic = SegmentTopicName.backingTopicName(TopicName.get(topic),
                controller.getLayout().get().getAllSegments().get(parent));

        // Each consumer has a client of its own: a consumer that is closed while it reconnects closes its connection
        PulsarClient firstClient = newClient();
        QueueConsumer<String> consumer = subscribe(firstClient, topic);
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create();
        producer.newMessage().value("unacknowledged").send();
        producer.newMessage().value("acknowledged").send();
        for (int i = 0; i < 2; i++) {
            acknowledgeUnlessItStays(consumer, receive(consumer));
        }

        // The publish is in flight when the segment is sealed: its message is stored, and closing the ledger fails
        Position last = parentTopic(parentTopic).getManagedLedger().getLastConfirmedEntry();
        PulsarMockLedgerHandle ledger = mockBookKeeper().getLedgerMap().get(last.getLedgerId());
        ledger.failCloseAndAddsInFlight(BKException.Code.MetaStoreException);
        CompletableFuture<?> inFlight = producer.async().newMessage().value("in flight").send();
        Awaitility.await().untilAsserted(
                () -> assertThat(ledger.getLastAddConfirmed()).isEqualTo(last.getEntryId() + 1));
        try {
            admin.scalableTopics().splitSegment(topic, parent);
        } catch (PulsarAdminException e) {
            // The controller completes the split by itself, also when it reports the failure of the first attempt
        }
        Awaitility.await().untilAsserted(() -> assertThat(controller.getLayout().get().getActiveSegments())
                .doesNotContainKey(parent).hasSize(2));
        assertThat(parentTopic(parentTopic).getManagedLedger().getLastConfirmedEntry().getEntryId())
                .as("the recovery of the ledger kept the message whose publish was in flight")
                .isEqualTo(last.getEntryId() + 1);
        inFlight.get();

        // A consumer that connects now gets that message, and acknowledges all messages except the first one
        firstClient.close();
        PulsarClient secondClient = newClient();
        QueueConsumer<String> secondConsumer = subscribe(secondClient, topic);
        Awaitility.await().untilAsserted(() -> {
            Message<String> msg = secondConsumer.receive(Duration.ofMillis(100));
            if (msg != null) {
                acknowledgeUnlessItStays(secondConsumer, msg);
            }
            assertThat(cursor(parentTopic).getNumberOfEntriesInBacklog(true)).isEqualTo(1);
        });

        controller.runGcTickAsync().get();

        assertThat(segmentIds(topic))
                .as("segments, where the first one has an unacknowledged message")
                .contains(parent);
        secondClient.close();
        QueueConsumer<String> thirdConsumer = subscribe(v5Client, topic);
        Message<String> msg = receive(thirdConsumer);
        assertThat(msg.value()).isEqualTo("unacknowledged");
        thirdConsumer.acknowledge(msg.id());
        Awaitility.await().untilAsserted(() -> {
            controller.runGcTickAsync().get();
            assertThat(segmentIds(topic)).as("the drained segment is deleted").doesNotContain(parent);
        });
    }

    private PulsarClient newClient() throws Exception {
        return registerCloseable(PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build());
    }

    private static QueueConsumer<String> subscribe(PulsarClient client, String topic) throws Exception {
        return client.newQueueConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(SUBSCRIPTION)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();
    }

    private static Message<String> receive(QueueConsumer<String> consumer) throws Exception {
        Message<String> msg = consumer.receive(Duration.ofSeconds(10));
        assertThat(msg).isNotNull();
        return msg;
    }

    private static void acknowledgeUnlessItStays(QueueConsumer<String> consumer, Message<String> msg)
            throws Exception {
        if (!msg.value().equals("unacknowledged")) {
            consumer.acknowledge(msg.id());
        }
    }

    private ManagedCursor cursor(String topic) throws ExecutionException, InterruptedException {
        return parentTopic(topic).getSubscription(SUBSCRIPTION).getCursor();
    }

    private PersistentTopic parentTopic(String topic) throws ExecutionException, InterruptedException {
        return (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topic).get().orElseThrow();
    }

    private PulsarMockBookKeeper mockBookKeeper() {
        return pulsarTestContext.getMockBookKeeper();
    }

    private List<Long> segmentIds(String topic) throws Exception {
        return List.copyOf(admin.scalableTopics().getMetadata(topic).getSegments().keySet());
    }
}
