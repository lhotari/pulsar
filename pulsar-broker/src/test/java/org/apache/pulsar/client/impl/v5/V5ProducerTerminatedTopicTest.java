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
package org.apache.pulsar.client.impl.v5;

import static org.assertj.core.api.Assertions.assertThat;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.LostAnswersHandler;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.PulsarClientException.TopicTerminatedException;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/** Messages whose answers were lost, when the topic is terminated before the producer sends them again. */
public class V5ProducerTerminatedTopicTest extends V5ClientBaseTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    /** Nothing takes over the hash range of a regular topic that an operator terminates. */
    @Test
    public void testOperatorTerminatesRegularTopic() throws Exception {
        String topic = "persistent://" + getNamespace() + "/terminated-" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topic);
        PulsarClientV5 client = (PulsarClientV5) newV5Client();
        @Cleanup
        Producer<String> producer =
                client.newProducer(Schema.string()).topic(topic).create();
        producer.newMessage().value("answered").send();
        List<ClientCnx> connections = new ArrayList<>();
        for (CompletableFuture<ClientCnx> cnx : client.v4Client().getCnxPool().getConnections()) {
            connections.add(cnx.get(10, TimeUnit.SECONDS));
        }
        connections.forEach(cnx -> LostAnswersHandler.loseAnswers(cnx, 1));
        CompletableFuture<MessageId> stored = producer.async().newMessage().value("stored").send();
        PersistentTopic brokerTopic = (PersistentTopic) getTopicReference(topic).orElseThrow();
        Awaitility.await().untilAsserted(
                () -> assertThat(brokerTopic.getManagedLedger().getNumberOfEntries()).isEqualTo(2));
        CompletableFuture<MessageId> notStored = producer.async().newMessage().value("not stored").send();

        admin.topics().terminateTopic(topic);
        connections.forEach(cnx -> cnx.ctx().close());

        assertThat(stored).succeedsWithin(TIMEOUT);
        assertThat(notStored).failsWithin(TIMEOUT);
        assertThat(brokerTopic.getManagedLedger().getNumberOfEntries()).isEqualTo(2);
    }

    @Test
    public void testAnswersMessagesOfTransaction() throws Exception {
        String topic = newScalableTopic(1);
        String segment = topic.replace("topic://", "segment://") + "/0000-ffff-0";
        PulsarClientV5 client = (PulsarClientV5) track(PulsarClient.builder().serviceUrl(getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(2)).build())
                .build());
        PulsarClientImpl v4Client = client.v4Client();
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setTopicName(segment);
        conf.setBatchingEnabled(false);
        @Cleanup
        ProducerImpl<byte[]> producer = (ProducerImpl<byte[]>) v4Client.createSegmentProducerAsync(conf,
                org.apache.pulsar.client.api.Schema.BYTES).get(10, TimeUnit.SECONDS);
        var txn = TransactionV5.unwrap(client.newTransaction());
        producer.newMessage(txn).value(new byte[1]).send();
        // Two more messages, of which the topic gets one
        LostAnswersHandler.loseAnswers(producer, 1);
        var stored = producer.newMessage(txn).value(new byte[1]).sendAsync();
        var notStored = producer.newMessage(txn).value(new byte[1]).sendAsync();
        PersistentTopic brokerTopic = (PersistentTopic) getTopicReference(segment).orElseThrow();
        Awaitility.await().untilAsserted(
                () -> assertThat(brokerTopic.getManagedLedger().getNumberOfEntries()).isEqualTo(2));

        brokerTopic.terminate().get(10, TimeUnit.SECONDS);
        producer.getClientCnx().ctx().close();

        assertThat(stored).succeedsWithin(TIMEOUT);
        assertThat(notStored).failsWithin(TIMEOUT).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(TopicTerminatedException.class);
        assertThat(producer.getConnectionHandler().getEpoch()).isEqualTo(1);
    }
}
