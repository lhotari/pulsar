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
package org.apache.pulsar.broker.service;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import lombok.CustomLog;
import lombok.Data;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.ChunkMessageIdImpl;
import org.apache.pulsar.zookeeper.LocalBookkeeperEnsemble;
import org.apache.pulsar.zookeeper.ZookeeperServerTest;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker-replication")
public class OneWayReplicatorSchemaValidationEnforcedTest extends OneWayReplicatorTestBase {

    @Override
    @BeforeClass(alwaysRun = true, timeOut = 300000)
    public void setup() throws Exception {
        super.setup();
    }

    @Override
    @AfterClass(alwaysRun = true, timeOut = 300000)
    public void cleanup() throws Exception {
        super.cleanup();
    }

    @Data
    private static class MyClass {
        int field1;
        String field2;
        Long field3;
    }

    @Override
    protected void setConfigDefaults(ServiceConfiguration config, String clusterName,
                                     LocalBookkeeperEnsemble bookkeeperEnsemble, ZookeeperServerTest brokerConfigZk) {
        super.setConfigDefaults(config, clusterName, bookkeeperEnsemble, brokerConfigZk);
        config.setSchemaValidationEnforced(true);
        // disable topic auto creation so that it's possible to reproduce the scenario consistently
        config.setAllowAutoTopicCreation(false);
    }

    @Test(timeOut = 30000)
    public void testReplicationWithAvroSchemaWithSchemaValidationEnforced() throws Exception {
        Schema<MyClass> myClassSchema = Schema.AVRO(MyClass.class);
        final String topicName =
                BrokerTestUtil.newUniqueName("persistent://" + sourceClusterAlwaysSchemaCompatibleNamespace + "/tp_");
        // Create the topic and schema in the remote cluster (r2) first. Creating the topic in the local
        // cluster starts the replicator, which creates the topic on the remote cluster itself when it is
        // missing (GeoPersistentReplicator#createRemoteTopicIfDoesNotExist), so creating r2's topic
        // afterwards races with it and fails with "This topic already exists".
        admin2.topics().createNonPartitionedTopic(topicName);
        admin2.schemas().createSchema(topicName, myClassSchema.getSchemaInfo());
        // create the topic and schema in the local cluster (r1)
        admin1.topics().createNonPartitionedTopic(topicName);
        admin1.schemas().createSchema(topicName, myClassSchema.getSchemaInfo());

        // consume from the remote cluster (r2)
        org.apache.pulsar.client.api.Consumer<MyClass> consumer2 = client2.newConsumer(myClassSchema)
                .topic(topicName).subscriptionName("sub").subscribe();

        // produce to local cluster (r1)
        Producer<MyClass> producer1 = client1.newProducer(myClassSchema).topic(topicName).create();
        MyClass sentBody = new MyClass();
        sentBody.setField1(1);
        sentBody.setField2("test");
        sentBody.setField3(123456789L);
        producer1.send(sentBody);

        // verify that the message was received from the remote cluster (r2)
        Message<MyClass> received = consumer2.receive(10, TimeUnit.SECONDS);
        assertThat(received).isNotNull();
        assertThat(received.getValue()).isNotNull().satisfies(receivedBody -> {
            assertThat(receivedBody.getField1()).isEqualTo(1);
            assertThat(receivedBody.getField2()).isEqualTo("test");
            assertThat(receivedBody.getField3()).isEqualTo(123456789L);
        });
    }

    @Test(timeOut = 30000)
    public void testReplicationOfSchemaLessMessagesWithSchemaValidationEnforced() throws Exception {
        String topicName = BrokerTestUtil.newUniqueName(
                "persistent://" + sourceClusterAlwaysSchemaCompatibleNamespace + "/tp_");
        admin2.topics().createNonPartitionedTopic(topicName);
        admin1.topics().createNonPartitionedTopic(topicName);

        try (org.apache.pulsar.client.api.Consumer<byte[]> consumer = client2.newConsumer()
                .topic(topicName).subscriptionName("sub").subscribe();
                Producer<byte[]> producer = client1.newProducer().topic(topicName).create()) {
            producer.send("schema-less".getBytes(UTF_8));

            Message<byte[]> received = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(received).isNotNull();
            assertThat(received.getData()).isEqualTo("schema-less".getBytes(UTF_8));
        }
    }

    @Test(timeOut = 30000)
    public void testReplicationOfSchemaLessMessagesToRemoteTopicWithSchema() throws Exception {
        String topicName = BrokerTestUtil.newUniqueName(
                "persistent://" + sourceClusterAlwaysSchemaCompatibleNamespace + "/tp_");
        // Only the remote topic has a schema, so the replicator sends the message without a schema version
        admin2.topics().createNonPartitionedTopic(topicName);
        admin2.schemas().createSchema(topicName, Schema.STRING.getSchemaInfo());
        admin1.topics().createNonPartitionedTopic(topicName);

        try (org.apache.pulsar.client.api.Consumer<String> consumer = client2.newConsumer(Schema.STRING)
                .topic(topicName).subscriptionName("sub").subscribe();
                Producer<byte[]> producer = client1.newProducer().topic(topicName).create()) {
            producer.send("schema-less".getBytes(UTF_8));

            Message<String> received = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(received).isNotNull();
            assertThat(received.getValue()).isEqualTo("schema-less");
        }
    }

    /**
     * The replicator starts with chunks in the topic, so it sends some before their schema is registered in the remote
     * cluster. They wait in its producer and must keep their chunk ids.
     */
    @Test(timeOut = 60000)
    public void testReplicationOfChunksThatWaitForTheirSchema() throws Exception {
        String topicName = BrokerTestUtil.newUniqueName("persistent://" + nonReplicatedNamespace + "/tp_");
        admin2.topics().createNonPartitionedTopic(topicName);
        admin1.topics().createNonPartitionedTopic(topicName);
        List<String> sent = new ArrayList<>();
        String replicationStartAt = pulsar1.getConfig().getReplicationStartAt();
        pulsar1.getConfig().setReplicationStartAt("earliest");
        try (org.apache.pulsar.client.api.Consumer<String> consumer = client2.newConsumer(Schema.STRING)
                .topic(topicName).subscriptionName("sub").subscribe();
                Producer<String> producer = client1.newProducer(Schema.STRING).topic(topicName).enableBatching(false)
                        .enableChunking(true).chunkMaxMessageSize(1000).create()) {
            for (int i = 0; i < 5; i++) {
                sent.add(i + "-" + "x".repeat(2000));
                assertThat(producer.send(sent.get(i))).isInstanceOf(ChunkMessageIdImpl.class);
            }

            setTopicLevelClusters(topicName, List.of(cluster1, cluster2), admin1, pulsar1);

            List<String> received = new ArrayList<>();
            for (Message<String> message = consumer.receive(20, TimeUnit.SECONDS); message != null;
                    message = received.size() < sent.size() ? consumer.receive(5, TimeUnit.SECONDS) : null) {
                received.add(message.getValue());
                consumer.acknowledge(message);
            }
            // Only the numbers of the messages, not their content, in the message of a failure
            assertThat(received.stream().map(value -> value.substring(0, 1)).toList())
                    .containsExactly("0", "1", "2", "3", "4");
            assertThat(received.equals(sent)).as("content of the messages").isTrue();
        } finally {
            pulsar1.getConfig().setReplicationStartAt(replicationStartAt);
        }
    }

    @Test(timeOut = 30000)
    public void testReplicationReconnectWithSchemaValidationEnforced() throws Exception {
        Schema<MyClass> myClassSchema = Schema.AVRO(MyClass.class);
        final String topicName =
                BrokerTestUtil.newUniqueName("persistent://" + sourceClusterAlwaysSchemaCompatibleNamespace + "/tp_");
        // With the creation of the topic, replication will be initiated.
        // The schema that the internal producer of replication holes will be "Auto_producer -> bytes".
        admin1.topics().createNonPartitionedTopic(topicName);
        waitReplicatorStarted(topicName);
        // Registers new scheme on the remote-side.
        admin2.schemas().createSchema(topicName, myClassSchema.getSchemaInfo());
        // After a reconnection, the schema that the internal producer of replication holes should be
        // "Auto_producer -> myClassSchema".
        ServerCnx serverCnx2 = (ServerCnx) pulsar2.getBrokerService().getTopic(topicName, false).get().get()
                .getProducers().values().iterator().next().getCnx();
        serverCnx2.ctx().channel().close();
        // Verify: the producer reconnected successfully.
        Thread.sleep(2000);
        waitReplicatorStarted(topicName);
    }

}
