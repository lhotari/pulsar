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
import java.time.Duration;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.naming.TopicName;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** A delete of a scalable topic that is refused, or in which the delete of a segment fails. */
@Test(groups = "broker")
public class ScalableTopicFailedSegmentDeleteTest extends V5ClientBaseTest {

    private String topic;

    @BeforeMethod(alwaysRun = true)
    public void createTopic() throws Exception {
        topic = newScalableTopic(1);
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

    private boolean isMarkedAsDeleted() throws Exception {
        return getPulsar().getPulsarResources().getScalableTopicResources()
                .getScalableTopicMetadataAsync(TopicName.get(topic), true).get().orElseThrow().isDeleted();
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
