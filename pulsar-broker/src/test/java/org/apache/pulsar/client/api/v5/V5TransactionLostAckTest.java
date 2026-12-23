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
import java.time.Duration;
import java.util.UUID;
import lombok.Cleanup;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.testng.annotations.Test;

/**
 * An acknowledgment in a transaction that the client can't pass on. The commit must not succeed without it: the message
 * is delivered again, so the output of the transaction that processed it would be there twice.
 */
public class V5TransactionLostAckTest extends V5ClientBaseTest {

    private static final String SUBSCRIPTION = "sub";

    @Test
    public void testCommitFailsIfTheQueueConsumerIsClosed() throws Exception {
        PulsarClient client = newTxnClient();
        String topic = newScalableTopic(1);
        QueueConsumer<String> consumer = subscribe(client, topic);
        assertCommitFails(client, topic, consumer, consumer::close);
    }

    @Test
    public void testCommitFailsIfTheNamespaceQueueConsumerIsClosed() throws Exception {
        PulsarClient client = newTxnClient();
        String topic = newScalableTopic(1);
        QueueConsumer<String> consumer = client.newQueueConsumer(Schema.string()).namespace(getNamespace())
                .subscriptionName(SUBSCRIPTION)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST).subscribe();
        assertCommitFails(client, topic, consumer, consumer::close);
    }

    /** The coordinator of V5 transactions doesn't tell a regular topic that a transaction was committed. */
    @Test
    public void testCommitFailsForAMessageFromARegularTopic() throws Exception {
        PulsarClient client = newTxnClient();
        String topic = "persistent://" + getNamespace() + "/regular-" + UUID.randomUUID().toString().substring(0, 8);
        admin.topics().createNonPartitionedTopic(topic);
        QueueConsumer<String> consumer = subscribe(client, topic);
        assertCommitFails(client, topic, consumer, () -> { });
        consumer.close();
    }

    private interface Step {
        void run() throws Exception;
    }

    private void assertCommitFails(PulsarClient client, String topic, QueueConsumer<String> consumer,
                                   Step beforeAcknowledge) throws Exception {
        String outputTopic = newOutputTopic();
        @Cleanup
        Producer<String> input = client.newProducer(Schema.string()).topic(topic).create();
        input.newMessage().value("a").send();
        Message<String> message = consumer.receive(Duration.ofSeconds(10));
        assertThat(message).isNotNull();

        Transaction txn = client.newTransaction();
        @Cleanup
        Producer<String> output = client.newProducer(Schema.string()).topic(outputTopic).create();
        output.newMessage().value("processed").transaction(txn).send();
        beforeAcknowledge.run();
        consumer.acknowledge(message.id(), txn);
        assertThatThrownBy(txn::commit).isInstanceOf(PulsarClientException.TransactionConflictException.class);
        assertThat(txn.state()).isEqualTo(Transaction.State.ABORTED);

        consumer.close();
        @Cleanup
        QueueConsumer<String> next = subscribe(client, topic);
        Message<String> redelivered = next.receive(Duration.ofSeconds(10));
        assertThat(redelivered).as("the message that wasn't acknowledged").isNotNull();
        assertThat(redelivered.value()).isEqualTo("a");

        // The topic has one segment, so the output of the transaction would come first.
        output.newMessage().value("end").send();
        @Cleanup
        QueueConsumer<String> outputs = subscribe(client, outputTopic);
        Message<String> first = outputs.receive(Duration.ofSeconds(10));
        assertThat(first).isNotNull();
        assertThat(first.value()).isEqualTo("end");
    }

    /** In another namespace, so that a namespace consumer of the input doesn't get the output. */
    private String newOutputTopic() throws Exception {
        String namespace = getNamespace() + "-output";
        admin.namespaces().createNamespace(namespace);
        String topic = "topic://" + namespace + "/output";
        admin.scalableTopics().createScalableTopic(topic, 1);
        return topic;
    }

    private PulsarClient newTxnClient() throws Exception {
        return track(PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(1)).build())
                .build());
    }

    private static QueueConsumer<String> subscribe(PulsarClient client, String topic) throws Exception {
        return client.newQueueConsumer(Schema.string()).topic(topic).subscriptionName(SUBSCRIPTION)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST).subscribe();
    }
}
