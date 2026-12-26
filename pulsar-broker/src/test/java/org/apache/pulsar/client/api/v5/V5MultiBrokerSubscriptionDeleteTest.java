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
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ScalableSubscriptionType;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/**
 * Deleting a subscription of a scalable topic whose metadata is in Oxia, while a consumer is attached to a segment.
 */
public class V5MultiBrokerSubscriptionDeleteTest extends V5MultiBrokerClientBaseTest {

    private static final int MESSAGES = 20;

    /**
     * A consumer is attached to one of two segments. The delete must be refused without changing anything, also on the
     * other segment. Repeating it once the consumer is gone must delete both cursors: a new subscription with the same
     * name starts at the earliest message, not where the old one was.
     */
    @Test
    public void deleteWithConsumerOnOneSegmentChangesNothingAndCanBeRepeated() throws Exception {
        String topic = newScalableTopic(2);
        List<String> segments = segmentsOf(topic);
        admin.scalableTopics().createSubscription(topic, "sub", ScalableSubscriptionType.QUEUE);
        try (Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create()) {
            for (int i = 0; i < MESSAGES; i++) {
                producer.newMessage().key("key-" + i).value("value-" + i).send();
            }
        }
        List<Long> published = backlogs(segments);
        assertThat(published).as("messages of each segment").doesNotContain(0L);
        admin.scalableTopics().clearBacklog(topic, "sub");
        assertThat(backlogs(segments)).as("backlogs after clearing them").containsOnly(0L);

        try (Consumer<byte[]> ignored = attach(segments.get(0))) {
            assertThatThrownBy(() -> admin.scalableTopics().deleteSubscription(topic, "sub"))
                    .isInstanceOf(PulsarAdminException.PreconditionFailedException.class);
            assertThat(isRegistered(topic)).as("subscription registered after the refused delete").isTrue();
            assertThat(backlogs(segments)).as("backlogs after the refused delete").containsOnly(0L);
        }

        admin.scalableTopics().deleteSubscription(topic, "sub");
        // Broker 0 caches the earlier answer until it is notified of the delete by the controller's broker.
        Awaitility.await().untilAsserted(() -> assertThat(isRegistered(topic))
                .as("subscription registered after the repeated delete").isFalse());

        admin.scalableTopics().createSubscription(topic, "sub", ScalableSubscriptionType.QUEUE);
        assertThat(backlogs(segments)).as("backlogs of the new subscription").isEqualTo(published);
    }

    private boolean isRegistered(String topic) throws Exception {
        ScalableTopicResources resources = brokers.get(0).getPulsarResources().getScalableTopicResources();
        return resources.getStore().exists(resources.subscriptionPath(TopicName.get(topic), "sub")).get();
    }

    private List<String> segmentsOf(String topic) throws Exception {
        var segments = admin.scalableTopics().getMetadata(topic).getSegments();
        List<String> names = new ArrayList<>();
        for (long id : new TreeSet<>(segments.keySet())) {
            var range = segments.get(id).getHashRange();
            names.add(SegmentTopicName.fromParent(TopicName.get(topic),
                    HashRange.of(range.getStart(), range.getEnd()), id).toString());
        }
        return names;
    }

    private List<Long> backlogs(List<String> segments) throws Exception {
        List<Long> backlogs = new ArrayList<>();
        for (String segment : segments) {
            backlogs.add(admin.scalableTopics().getSegmentSubscriptionBacklogAsync(segment, "sub").get());
        }
        return backlogs;
    }

    /** Attaches a consumer to one segment only. It receives nothing: the backlog is empty. */
    private Consumer<byte[]> attach(String segment) throws Exception {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setTopicNames(Set.of(segment));
        conf.setSubscriptionName("sub");
        conf.setSubscriptionType(SubscriptionType.Shared);
        return ((PulsarClientImpl) pulsarClient)
                .subscribeSegmentAsync(conf, org.apache.pulsar.client.api.Schema.BYTES).get();
    }
}
