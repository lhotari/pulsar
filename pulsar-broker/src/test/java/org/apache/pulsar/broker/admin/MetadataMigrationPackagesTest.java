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
import io.oxia.testcontainers.OxiaContainer;
import java.io.ByteArrayInputStream;
import java.net.URI;
import java.time.Duration;
import java.util.UUID;
import lombok.Cleanup;
import org.apache.distributedlog.api.namespace.Namespace;
import org.apache.distributedlog.api.namespace.NamespaceBuilder;
import org.apache.pulsar.broker.service.CanReconnectZKClientPulsarServiceBaseTest;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.conf.InternalConfigurationData;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.functions.worker.WorkerConfig;
import org.apache.pulsar.functions.worker.WorkerUtils;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.apache.pulsar.metadata.bookkeeper.BKCluster;
import org.apache.pulsar.packages.management.core.PackagesStorage;
import org.apache.pulsar.packages.management.core.PackagesStorageProvider;
import org.apache.pulsar.packages.management.core.impl.DefaultPackagesStorageConfiguration;
import org.apache.pulsar.packages.management.storage.bookkeeper.BookKeeperPackagesStorageProvider;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * A metadata migration isn't started while packages are stored in BookKeeper, with the nodes that DistributedLog
 * creates.
 */
@Test(groups = "broker-admin")
public class MetadataMigrationPackagesTest extends CanReconnectZKClientPulsarServiceBaseTest {

    private OxiaContainer server;
    private BKCluster bookies;

    /** Without the bookies of the ensemble, which use BookKeeper's own driver and can't take part in a migration. */
    @Override
    protected void startZKAndBK() throws Exception {
        numberOfBookies = 0;
        super.startZKAndBK();
        bookies = BKCluster.builder().metadataServiceUri("zk:127.0.0.1:" + bkEnsemble.getZookeeperPort())
                .numBookies(1).build();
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
    public void testPackagesInBookKeeper() throws Exception {
        String zk = "127.0.0.1:" + bkEnsemble.getZookeeperPort();

        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setNumFunctionPackageReplicas(1);
        URI uri = WorkerUtils.initializeDlogNamespace(
                new InternalConfigurationData("zk:" + zk, "zk:" + zk, "/ledgers", null, null));
        @Cleanup
        Namespace functions = NamespaceBuilder.newBuilder().conf(WorkerUtils.getDlogConf(workerConfig))
                .clientId("test-" + UUID.randomUUID()).uri(uri).build();
        WorkerUtils.uploadToBookKeeper(functions, new ByteArrayInputStream("v1".getBytes()), "public/default/f/v1");
        WorkerUtils.uploadToBookKeeper(functions, new ByteArrayInputStream("v2".getBytes()), "public/default/f/v2");
        // As after an update and the deletion of the function, which deletes only the package of its last version
        WorkerUtils.deleteFromBookkeeper(functions, "public/default/f/v2");
        assertRefused("[/pulsar/functions/public/default/f/v1]");
        WorkerUtils.deleteFromBookkeeper(functions, "public/default/f/v1");

        DefaultPackagesStorageConfiguration conf = new DefaultPackagesStorageConfiguration();
        conf.setProperty("metadataStoreUrl", "zk:" + zk);
        conf.setProperty("packagesReplicas", "1");
        conf.setProperty("packagesManagementLedgerRootPath", "/ledgers");
        PackagesStorage packages = PackagesStorageProvider
                .newProvider(BookKeeperPackagesStorageProvider.class.getName()).getStorage(conf);
        packages.initialize();
        try {
            packages.writeAsync("function/public/default/f/v1", new ByteArrayInputStream("v1".getBytes())).get();
            assertRefused("[/pulsar/packages/function/public/default/f/v1]");
            packages.deleteAsync("function/public/default/f/v1").get();
        } finally {
            packages.closeAsync().get();
        }

        // The parents of the packages are still there, but don't contain anything
        admin.metadataMigration().start(targetUrl()).get();
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(phase()).isEqualTo(MigrationPhase.COMPLETED));
    }

    private void assertRefused(String found) throws Exception {
        assertThatThrownBy(() -> admin.metadataMigration().start(targetUrl()).get())
                .hasCauseInstanceOf(PulsarAdminException.ConflictException.class)
                .hasMessageContaining("are stored in BookKeeper, for example: " + found);
        assertThat(phase()).isEqualTo(MigrationPhase.NOT_STARTED);
    }

    private String targetUrl() {
        return "oxia://" + server.getServiceAddress();
    }

    private MigrationPhase phase() throws Exception {
        return admin.metadataMigration().status().get().getPhase();
    }
}
