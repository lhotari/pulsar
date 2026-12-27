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
import java.util.Set;
import org.apache.pulsar.broker.service.CanReconnectZKClientPulsarServiceBaseTest;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.apache.pulsar.metadata.bookkeeper.BKCluster;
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
    private BKCluster bookies;

    /** Without the bookies of the ensemble, which use BookKeeper's own driver and can't take part in a migration. */
    @Override
    protected void startZKAndBK() throws Exception {
        numberOfBookies = 0;
        super.startZKAndBK();
        bookies = BKCluster.builder().metadataServiceUri("zk:127.0.0.1:" + bkEnsemble.getZookeeperPort())
                .numBookies(3).build();
    }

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
        if (bookies != null) {
            bookies.close();
            bookies = null;
        }
        if (server != null) {
            server.close();
            server = null;
        }
    }

    /** One test, since a completed migration can't be undone. */
    @Test(timeOut = 180000)
    public void testAnswerToStart() throws Exception {
        String targetUrl = "oxia://" + server.getServiceAddress();

        Set<Thread> threadsBefore = Thread.getAllStackTraces().keySet();
        // Refused because of the target
        try (AsyncOxiaClient client = OxiaClientBuilder.create(server.getServiceAddress()).asyncClient().get()) {
            client.put("/a/b", new byte[]{1}).get();
            assertThatThrownBy(() -> admin.metadataMigration().start(targetUrl).get())
                    .hasCauseInstanceOf(PulsarAdminException.ConflictException.class)
                    .hasMessageContaining("The target isn't empty, it contains for example /a/b.");
            client.delete("/a/b").get();
        }
        assertThat(phase()).isEqualTo(MigrationPhase.NOT_STARTED);
        // The client of the refused start is closed
        Awaitility.await().untilAsserted(() -> assertThat(oxiaThreads()).isSubsetOf(threadsBefore));

        // A target that accepts connections, but never answers
        try (ServerSocket silentServer = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            int timeoutSeconds = config.getMetadataStoreOperationTimeoutSeconds();
            config.setMetadataStoreOperationTimeoutSeconds(1);
            try {
                assertThatThrownBy(() -> admin.metadataMigration()
                        .start("oxia://localhost:" + silentServer.getLocalPort()).get())
                        .hasMessageContaining("The migration wasn't started")
                        .cause().isInstanceOfSatisfying(PulsarAdminException.class, e ->
                                assertThat(e.getStatusCode()).isEqualTo(504));
            } finally {
                config.setMetadataStoreOperationTimeoutSeconds(timeoutSeconds);
            }
        }
        assertThat(phase()).isEqualTo(MigrationPhase.NOT_STARTED);

        admin.metadataMigration().start(targetUrl).get();
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(phase()).isEqualTo(MigrationPhase.COMPLETED));

        assertThatThrownBy(() -> admin.metadataMigration().start(targetUrl).get())
                .hasCauseInstanceOf(PulsarAdminException.ConflictException.class)
                .hasMessageContaining("Migration has already been completed");
    }

    private MigrationPhase phase() throws Exception {
        return admin.metadataMigration().status().get().getPhase();
    }

    private static List<Thread> oxiaThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().toLowerCase().contains("oxia")).toList();
    }
}
