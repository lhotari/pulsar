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
package org.apache.pulsar.broker.service.persistent;

import static org.apache.pulsar.broker.BrokerTestUtil.newUniqueName;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.zookeeper.KeeperException.Code;
import org.apache.zookeeper.MockZooKeeper;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * An unsubscribe that can't delete the cursor in the metadata store: the cursor can't be used anymore, but it is still
 * there.
 */
@Test(groups = "broker")
public class SubscribeAfterFailedUnsubscribeTest extends MockedPulsarServiceBaseTest {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        internalSetup();
        setupDefaultTenantAndNamespace();
    }

    @Override
    protected void doInitConf() throws Exception {
        super.doInitConf();
        // Store each acknowledged position right away
        conf.setManagedLedgerDefaultMarkDeleteRateLimit(0);
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        internalCleanup();
    }

    @DataProvider
    public Object[][] waysOut() {
        return new Object[][]{{true}, {false}};
    }

    /**
     * A new consumer waits instead of being connected without getting messages. It connects by itself once the delete
     * is repeated, which starts a new subscription, or the topic is loaded again, which continues at the old position.
     */
    @Test(dataProvider = "waysOut", timeOut = 60_000)
    public void newConsumerWaitsUntilDeleteIsRepeatedOrTopicIsLoadedAgain(boolean repeatDelete) throws Exception {
        String topic = newUniqueName("persistent://public/default/failed-unsubscribe");
        @Cleanup
        Consumer<String> other = pulsarClient.newConsumer(Schema.STRING)
                .topic(newUniqueName("persistent://public/default/other")).subscriptionName("sub").subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        Consumer<String> consumer = newConsumer(topic).subscribe();
        producer.send("first");
        producer.send("second");
        Message<String> first = consumer.receive(10, TimeUnit.SECONDS);
        consumer.acknowledge(first);
        // The client sends acks in groups, and an unsubscribe doesn't wait for them
        MessageIdAdv firstId = (MessageIdAdv) first.getMessageId();
        ManagedCursor cursor = ((PersistentSubscription) pulsar.getBrokerService().getTopicIfExists(topic).get()
                .orElseThrow().getSubscription("sub")).getCursor();
        Awaitility.await().untilAsserted(() -> assertThat(cursor.getPersistentMarkDeletedPosition())
                .isEqualTo(PositionFactory.create(firstId.getLedgerId(), firstId.getEntryId())));
        AtomicBoolean failDelete = new AtomicBoolean(true);
        String cursorPath = "/managed-ledgers/" + TopicName.get(topic).getPersistenceNamingEncoding() + "/sub";
        mockZooKeeper.failConditional(Code.SESSIONEXPIRED, (op, path) ->
                op == MockZooKeeper.Op.DELETE && path.equals(cursorPath) && failDelete.compareAndSet(true, false));

        assertThatThrownBy(consumer::unsubscribe).isInstanceOf(PulsarClientException.class);
        assertThat(failDelete).as("delete still to fail").isFalse();
        CompletableFuture<Consumer<String>> subscribing = newConsumer(topic).subscribeAsync();

        Awaitility.await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(subscribing).isNotDone());
        assertThat(other.getLastDisconnectedTimestamp()).as("disconnect of another consumer of the client").isZero();
        // The new subscription object gets the same cursor
        ((PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topic).get().orElseThrow())
                .unloadSubscription("sub").get();
        Awaitility.await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> assertThat(subscribing).isNotDone());
        if (repeatDelete) {
            admin.topics().deleteSubscription(topic, "sub");
        } else {
            admin.topics().unload(topic);
        }

        @Cleanup
        Consumer<String> connected = subscribing.get(30, TimeUnit.SECONDS);
        Message<String> msg = connected.receive(10, TimeUnit.SECONDS);
        assertThat(msg).isNotNull();
        // The first message was acknowledged before the unsubscribe
        assertThat(msg.getValue()).isEqualTo(repeatDelete ? "first" : "second");
    }

    private ConsumerBuilder<String> newConsumer(String topic) {
        return pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest);
    }
}
