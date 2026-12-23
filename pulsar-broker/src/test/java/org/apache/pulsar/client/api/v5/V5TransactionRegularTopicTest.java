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
import org.apache.pulsar.client.api.v5.PulsarClientException.TransactionConflictException;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.testng.annotations.Test;

/**
 * Sends in a V5 transaction to a regular topic. The coordinator of these transactions doesn't notify regular topics of
 * a commit or an abort, so a message that the topic took would block its later messages for good.
 */
public class V5TransactionRegularTopicTest extends V5ClientBaseTest {

    @Test
    public void testASendInATransactionFailsAndDoesNotBlockTheTopic() throws Exception {
        PulsarClient client = newTxnClient();
        String topic = newRegularTopic();
        @Cleanup
        QueueConsumer<String> consumer = subscribe(client, topic);
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();
        Transaction txn = client.newTransaction();
        String failure = null;
        try {
            producer.newMessage().value("in a transaction").transaction(txn).send();
        } catch (PulsarClientException e) {
            failure = e.getMessage();
        }
        producer.newMessage().value("plain").send();

        Message<String> message = consumer.receive(Duration.ofSeconds(10));
        assertThat(message).as("the plain message").isNotNull();
        assertThat(message.value()).isEqualTo("plain");
        assertThat(failure).contains(topic).contains("not a scalable topic");
        assertThatThrownBy(txn::commit).isInstanceOf(TransactionConflictException.class);
        assertThat(txn.state()).isEqualTo(Transaction.State.ABORTED);
    }

    /** The same producer goes on after the topic was migrated to a scalable topic. */
    @Test
    public void testSendsInATransactionWorkAfterTheMigration() throws Exception {
        PulsarClient client = newTxnClient();
        String topic = newRegularTopic();
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.string()).topic(topic).create();
        producer.newMessage().value("before").send();
        Transaction refused = client.newTransaction();
        assertThatThrownBy(() -> producer.newMessage().value("refused").transaction(refused).send())
                .hasMessageContaining(topic);
        refused.abort();

        admin.scalableTopics().migrateToScalable(topic, false);
        // The first message without a transaction gets the producer to the new layout.
        producer.newMessage().value("after").send();
        Transaction txn = client.newTransaction();
        producer.newMessage().value("in a transaction").transaction(txn).send();
        txn.commit();

        @Cleanup
        QueueConsumer<String> consumer = subscribe(client, topic);
        assertThat(new String[] {receive(consumer), receive(consumer), receive(consumer)})
                .containsExactlyInAnyOrder("before", "after", "in a transaction");
    }

    @Test
    public void testARefusedSendDiscardsTheOtherMessagesOfTheTransaction() throws Exception {
        PulsarClient client = newTxnClient();
        String regularTopic = "persistent://" + getNamespace() + "/partitioned";
        admin.topics().createPartitionedTopic(regularTopic, 2);
        String scalableTopic = newScalableTopic(1);
        @Cleanup
        Producer<String> regular = client.newProducer(Schema.string()).topic(regularTopic).create();
        @Cleanup
        Producer<String> scalable = client.newProducer(Schema.string()).topic(scalableTopic).create();
        Transaction txn = client.newTransaction();
        scalable.newMessage().value("in a transaction").transaction(txn).send();
        var refused = regular.async().newMessage().value("in a transaction").transaction(txn).send();
        assertThat(refused).failsWithin(Duration.ofSeconds(10)).withThrowableThat().withMessageContaining(regularTopic);
        assertThatThrownBy(txn::commit).isInstanceOf(TransactionConflictException.class);

        // The scalable topic has one segment, so the message of the transaction would come first.
        scalable.newMessage().value("plain").send();
        regular.newMessage().value("plain").send();
        @Cleanup
        QueueConsumer<String> scalableConsumer = subscribe(client, scalableTopic);
        @Cleanup
        QueueConsumer<String> regularConsumer = subscribe(client, regularTopic);
        assertThat(receive(scalableConsumer)).isEqualTo("plain");
        assertThat(receive(regularConsumer)).isEqualTo("plain");
    }

    private static String receive(QueueConsumer<String> consumer) throws Exception {
        Message<String> message = consumer.receive(Duration.ofSeconds(10));
        return message == null ? null : message.value();
    }

    private String newRegularTopic() throws Exception {
        String topic = "persistent://" + getNamespace() + "/regular-" + UUID.randomUUID().toString().substring(0, 8);
        admin.topics().createNonPartitionedTopic(topic);
        return topic;
    }

    private PulsarClient newTxnClient() throws Exception {
        return track(PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(1)).build())
                .build());
    }

    private static QueueConsumer<String> subscribe(PulsarClient client, String topic) throws Exception {
        return client.newQueueConsumer(Schema.string()).topic(topic).subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST).subscribe();
    }
}
