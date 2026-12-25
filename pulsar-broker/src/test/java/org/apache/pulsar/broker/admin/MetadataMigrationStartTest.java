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
package org.apache.pulsar.broker.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import io.oxia.client.api.AsyncOxiaClient;
import io.oxia.client.api.OxiaClientBuilder;
import io.oxia.testcontainers.OxiaContainer;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;
import org.apache.pulsar.broker.service.CanReconnectZKClientPulsarServiceBaseTest;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * The answer to the start of a metadata migration says whether the migration has started.
 */
@Test(groups = "broker-admin")
public class MetadataMigrationStartTest extends CanReconnectZKClientPulsarServiceBaseTest {

    private OxiaContainer server;

    @Override
    @BeforeClass(alwaysRun = true, timeOut = 300000)
    public void setup() throws Exception {
        server = OxiaTestServer.start(1);
        super.setup();
    }

    @Override
    @AfterClass(alwaysRun = true, timeOut = 300000)
    public void cleanup() throws Exception {
        // The broker uses the target after the migration, so stop it first
        super.cleanup();
        if (server != null) {
            server.close();
            server = null;
        }
    }

    /** One test, since a completed migration can't be undone. */
    @Test(timeOut = 180000)
    public void testAnswerToStart() throws Exception {
        String targetUrl = "oxia://" + server.getServiceAddress();

        // Refused because of the target
        try (AsyncOxiaClient client = OxiaClientBuilder.create(server.getServiceAddress()).asyncClient().get()) {
            client.put("/a/b", new byte[]{1}).get();
            assertThatThrownBy(() -> admin.metadataMigration().start(targetUrl).get())
                    .hasCauseInstanceOf(PulsarAdminException.ConflictException.class)
                    .hasMessageContaining("The target isn't empty, it contains for example /a/b.");
            client.delete("/a/b").get();
        }
        assertThat(phase()).isEqualTo(MigrationPhase.NOT_STARTED);
        Awaitility.await().untilAsserted(() -> assertThat(oxiaThreads()).isEmpty());

        // A target that accepts connections, but never answers
        try (ServerSocket silentServer = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            int timeoutSeconds = config.getMetadataStoreOperationTimeoutSeconds();
            config.setMetadataStoreOperationTimeoutSeconds(1);
            try {
                assertThatThrownBy(() -> admin.metadataMigration()
                        .start("oxia://localhost:" + silentServer.getLocalPort()).get())
                        .hasMessageContaining("It can still start, so check its status.");
            } finally {
                config.setMetadataStoreOperationTimeoutSeconds(timeoutSeconds);
            }
        }
        assertThat(phase()).isEqualTo(MigrationPhase.NOT_STARTED);

        // Two starts at the same time
        List<CompletableFuture<Void>> starts = Stream.generate(() -> admin.metadataMigration().start(targetUrl))
                .limit(2).toList();
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() ->
                starts.stream().allMatch(CompletableFuture::isDone));
        assertThat(starts).filteredOn(CompletableFuture::isCompletedExceptionally).singleElement()
                .satisfies(start -> assertThatThrownBy(start::get)
                        .hasCauseInstanceOf(PulsarAdminException.ConflictException.class));
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(phase()).isEqualTo(MigrationPhase.COMPLETED));

        assertThatThrownBy(() -> admin.metadataMigration().start(targetUrl).get())
                .hasCauseInstanceOf(PulsarAdminException.ConflictException.class)
                .hasMessageContaining("Migration has already been completed");
    }

    private MigrationPhase phase() throws Exception {
        return admin.metadataMigration().status().get().getPhase();
    }

    private static List<String> oxiaThreads() {
        return Thread.getAllStackTraces().keySet().stream().map(Thread::getName)
                .filter(name -> name.toLowerCase().contains("oxia")).toList();
    }
}
