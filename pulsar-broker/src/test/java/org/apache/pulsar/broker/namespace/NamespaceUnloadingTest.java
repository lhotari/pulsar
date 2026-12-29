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
package org.apache.pulsar.broker.namespace;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import com.google.common.collect.Sets;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class NamespaceUnloadingTest extends BrokerTestBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        conf.setTopicLevelPoliciesEnabled(true);
        conf.setForceDeleteNamespaceAllowed(true);
        conf.setTopicLoadTimeoutSeconds(Integer.MAX_VALUE);
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testUnloadNotLoadedNamespace() throws Exception {
        admin.namespaces().createNamespace("prop/ns-test-1");
        admin.namespaces().setNamespaceReplicationClusters("prop/ns-test-1", Sets.newHashSet("test"), false);

        assertTrue(admin.namespaces().getNamespaces("prop").contains("prop/ns-test-1"));

        admin.namespaces().unload("prop/ns-test-1");
    }

    @Test
    public void testUnloadPartiallyLoadedNamespace() throws Exception {
        admin.namespaces().createNamespace("prop/ns-test-2", 16);
        admin.namespaces().setNamespaceReplicationClusters("prop/ns-test-2", Sets.newHashSet("test"), false);

        Producer<byte[]> producer = pulsarClient.newProducer().topic("persistent://prop/ns-test-2/my-topic")
                .create();

        assertTrue(admin.namespaces().getNamespaces("prop").contains("prop/ns-test-2"));

        admin.namespaces().unload("prop/ns-test-2");

        producer.close();
    }

    @Test
    public void testUnloadWithTopicCreation() throws PulsarAdminException, PulsarClientException {
        final String namespaceName = "prop/ns_unloading";
        final String topicName = "persistent://prop/ns_unloading/with_topic_creation";
        final int partitions = 5;
        admin.namespaces().createNamespace(namespaceName, 1);
        admin.topics().createPartitionedTopic(topicName, partitions);
        @Cleanup
        Producer<Integer> producer = pulsarClient.newProducer(Schema.INT32)
                .topic(topicName)
                .create();

        for (int i = 0; i < 100; i++) {
            admin.namespaces().unloadNamespaceBundle(namespaceName, "0x00000000_0xffffffff");
        }

        for (int i = 0; i < partitions; i++) {
            producer.send(i);
        }
        admin.namespaces().deleteNamespace(namespaceName, true);
    }

    /** Lookups have to follow a bundle that moves, although a known owner is answered from a cache. */
    @Test(timeOut = 60000)
    public void testLookupFollowsMovedBundle() throws Exception {
        String namespace = "prop/ns-moved-bundle";
        admin.namespaces().createNamespace(namespace, 1);
        TopicName topic = TopicName.get("persistent://" + namespace + "/t");
        // This broker doesn't own the bundle before the end, since its own clients could then acquire it again
        String ownerPath = ServiceUnitUtils.path(pulsar.getNamespaceService().getBundle(topic));
        MetadataCache<NamespaceEphemeralData> owners =
                pulsar.getLocalMetadataStore().getMetadataCache(NamespaceEphemeralData.class);
        for (int i = 1; i <= 3; i++) {
            String brokerUrl = "pulsar://broker-" + i + ":6650";
            NamespaceEphemeralData owner = new NamespaceEphemeralData("broker-" + i + ":8080", brokerUrl, null,
                    "http://broker-" + i + ":8080", null, false);
            owners.readModifyUpdateOrCreate(ownerPath, __ -> owner).get(10, TimeUnit.SECONDS);
            Awaitility.await().untilAsserted(() -> assertEquals(lookupBrokerUrl(topic), brokerUrl));
        }

        owners.delete(ownerPath).get(10, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> assertEquals(lookupBrokerUrl(topic), pulsar.getBrokerServiceUrl()));
    }

    private String lookupBrokerUrl(TopicName topic) throws Exception {
        LookupOptions options = LookupOptions.builder().authoritative(false).loadTopicsInBundle(false).build();
        return pulsar.getNamespaceService().getBrokerServiceUrlAsync(topic, options).get(30, TimeUnit.SECONDS)
                .orElseThrow().getLookupData().getBrokerUrl();
    }
}
