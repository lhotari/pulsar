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
package org.apache.pulsar.metadata.coordination.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.oxia.client.api.AsyncOxiaClient;
import io.oxia.client.api.OxiaClientBuilder;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import lombok.Cleanup;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.BaseMetadataStoreTest;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.coordination.impl.MigrationCoordinator.MigrationRefusedException;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A migration isn't supported while packages are stored in BookKeeper. {@code MetadataMigrationPackagesTest} in the
 * broker covers the nodes that DistributedLog itself creates.
 */
public class MigrationDistributedLogCheckTest extends BaseMetadataStoreTest {
    private static final String SEGMENT = "/<default>/ledgers/logrecs_000000000000000001";

    private String oxiaUrl;
    private DualMetadataStore store;

    @BeforeMethod(alwaysRun = true)
    @Override
    public void setup() throws Exception {
        super.setup();
        oxiaUrl = "oxia://" + getOxiaServerConnectString();
        store = (DualMetadataStore) MetadataStoreExtended.create("zk:" + zks.getConnectionString(),
                MetadataStoreConfig.builder().build());
    }

    @AfterMethod(alwaysRun = true)
    @Override
    public void cleanup() throws Exception {
        if (store != null) {
            store.close();
            store = null;
        }
        super.cleanup();
    }

    @DataProvider
    public Object[][] data() {
        return new Object[][]{
                {"/pulsar/functions/public/default/f/version-1" + SEGMENT,
                        "[/pulsar/functions/public/default/f/version-1]"},
                {"/pulsar/packages/function/public/default/f/v1/meta" + SEGMENT,
                        "[/pulsar/packages/function/public/default/f/v1/meta]"},
                {"/pulsar/functions/public/default/f/v1/<default>/ledgers/inprogress_000000000000000001",
                        "[/pulsar/functions/public/default/f/v1]"}};
    }

    @Test(dataProvider = "data", timeOut = 60000)
    public void testRefused(String path, String message) throws Exception {
        createNodesWithoutData();
        put(path);

        try (MigrationCoordinator coordinator = new MigrationCoordinator(store, oxiaUrl)) {
            assertThatThrownBy(coordinator::startMigration).isInstanceOf(MigrationRefusedException.class)
                    .hasMessageContaining("are stored in BookKeeper, for example: " + message);
        }
        assertThat(store.getSourceStore().get(MigrationState.MIGRATION_FLAG_PATH).get()).isEmpty();
        @Cleanup
        AsyncOxiaClient target = OxiaClientBuilder.create(getOxiaServerConnectString()).asyncClient().get();
        assertThat(target.list("", "").get()).isEmpty();
    }

    /** The setup of a cluster, an upload that failed at once and deleted packages leave nodes, but no data. */
    @Test(timeOut = 60000)
    public void testNodesWithoutData() throws Exception {
        createNodesWithoutData();

        try (MigrationCoordinator coordinator = new MigrationCoordinator(store, oxiaUrl)) {
            coordinator.startMigration();
        }
        byte[] state = store.getSourceStore().get(MigrationState.MIGRATION_FLAG_PATH).get().orElseThrow().getValue();
        assertThat(ObjectMapperFactory.getMapper().reader().readValue(state, MigrationState.class).getPhase())
                .isEqualTo(MigrationPhase.COMPLETED);
    }

    @Test(timeOut = 60000)
    public void testDeadline() {
        MetadataStore silentStore = mock(MetadataStore.class);
        when(silentStore.sync(any())).thenReturn(CompletableFuture.completedFuture(null));
        when(silentStore.getChildrenFromStore(any())).thenReturn(new CompletableFuture<>());

        assertThatThrownBy(() -> new MigrationDistributedLogCheck(silentStore)
                .checkBeforeStart(System.nanoTime() + Duration.ofMillis(100).toNanos()))
                .isInstanceOf(TimeoutException.class);
    }

    @Test(timeOut = 60000)
    public void testDeadlineWithAnswers() {
        MetadataStore endlessStore = mock(MetadataStore.class);
        when(endlessStore.sync(any())).thenReturn(CompletableFuture.completedFuture(null));
        when(endlessStore.getChildrenFromStore(any()))
                .thenReturn(CompletableFuture.completedFuture(List.of("child")));

        assertThatThrownBy(() -> new MigrationDistributedLogCheck(endlessStore)
                .checkBeforeStart(System.nanoTime() + Duration.ofMillis(100).toNanos()))
                .isInstanceOf(TimeoutException.class);
    }

    /** The packages that were found are the answer, even if the time is up after that. */
    @Test(timeOut = 60000)
    public void testBothStorages() throws Exception {
        put("/pulsar/functions/f" + SEGMENT);
        put("/pulsar/packages/p" + SEGMENT);
        MigrationDistributedLogCheck check = new MigrationDistributedLogCheck(store.getSourceStore());
        assertThatThrownBy(() -> check.checkBeforeStart(System.nanoTime() + Duration.ofSeconds(30).toNanos()))
                .isInstanceOf(MigrationRefusedException.class)
                .hasMessageContaining("[/pulsar/functions/f, /pulsar/packages/p]");

        MetadataStore slowStore = mock(MetadataStore.class);
        when(slowStore.sync(any())).thenReturn(CompletableFuture.completedFuture(null));
        when(slowStore.getChildrenFromStore(any())).thenAnswer(invocation -> {
            String path = invocation.getArgument(0);
            return path.startsWith("/pulsar/functions") ? store.getSourceStore().getChildrenFromStore(path)
                    : new CompletableFuture<>();
        });
        assertThatThrownBy(() -> new MigrationDistributedLogCheck(slowStore)
                .checkBeforeStart(System.nanoTime() + Duration.ofSeconds(5).toNanos()))
                .isInstanceOf(MigrationRefusedException.class).hasMessageContaining("[/pulsar/functions/f]");
    }

    private void createNodesWithoutData() throws Exception {
        put("/pulsar/packages");
        put("/pulsar/functions/public/default/deleted");
        for (String node : new String[]{"allocation", "ledgers", "lock", "maxtxid", "readLock", "version"}) {
            put("/pulsar/functions/public/default/f/failed-upload/<default>/" + node);
        }
    }

    private void put(String path) throws Exception {
        store.getSourceStore().put(path, new byte[0], Optional.empty()).get(10, TimeUnit.SECONDS);
    }
}
