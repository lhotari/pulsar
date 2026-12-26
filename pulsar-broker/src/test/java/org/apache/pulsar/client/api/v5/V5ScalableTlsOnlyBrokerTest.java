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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import java.time.Duration;
import java.util.Optional;
import lombok.Cleanup;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.tls.TlsPolicy;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Scalable topics on a broker that serves its binary protocol with TLS only.
 */
public class V5ScalableTlsOnlyBrokerTest extends MockedPulsarServiceBaseTest {

    @Override
    @BeforeClass(alwaysRun = true)
    protected void setup() throws Exception {
        internalSetup();
        setupDefaultTenantAndNamespace();
    }

    @Override
    protected void doInitConf() throws Exception {
        super.doInitConf();
        // after the base class's defaults, which have a plain binary port
        conf.setBrokerServicePort(Optional.empty());
        conf.setBrokerServicePortTls(Optional.of(0));
        conf.setWebServicePortTls(Optional.of(0));
        conf.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        conf.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
        conf.setTlsTrustCertsFilePath(CA_CERT_FILE_PATH);
        conf.setBrokerClientTlsEnabled(true);
        conf.setBrokerClientTrustCertsFilePath(CA_CERT_FILE_PATH);
    }

    @Override
    @AfterClass(alwaysRun = true)
    protected void cleanup() throws Exception {
        internalCleanup();
    }

    @Test(timeOut = 60_000)
    public void testProduceAndConsume() throws Exception {
        String topic = "topic://public/default/" + BrokerTestUtil.newUniqueName("tls-only");
        admin.scalableTopics().createScalableTopic(topic, 2);

        assertNull(pulsar.getBrokerServiceUrl(), "the broker has no plain binary port");

        @Cleanup
        PulsarClient client = PulsarClient.builder()
                .serviceUrl(pulsar.getBrokerServiceUrlTls())
                .tlsPolicy(TlsPolicy.pem(CA_CERT_FILE_PATH, null, null))
                .build();
        @Cleanup
        var stream = client.newStreamConsumer(Schema.string()).topic(topic).subscriptionName("stream")
                .subscribe();
        @Cleanup
        var queue = client.newQueueConsumer(Schema.string()).topic(topic).subscriptionName("queue")
                .subscribe();
        @Cleanup
        var checkpoint = client.newCheckpointConsumer(Schema.string()).topic(topic).consumerGroup("group")
                .startPosition(Checkpoint.earliest())
                .create();
        @Cleanup
        var producer = client.newProducer(Schema.string()).topic(topic).create();

        producer.newMessage().value("hello").send();
        assertEquals(stream.receive(Duration.ofSeconds(10)).value(), "hello");
        assertEquals(queue.receive(Duration.ofSeconds(10)).value(), "hello");
        assertEquals(checkpoint.receive(Duration.ofSeconds(10)).value(), "hello");

        // the producer and the consumers of a segment find its broker again without the layout naming it
        admin.namespaces().unload("public/default");
        producer.newMessage().value("again").send();
        assertEquals(stream.receive(Duration.ofSeconds(10)).value(), "again");
    }
}
