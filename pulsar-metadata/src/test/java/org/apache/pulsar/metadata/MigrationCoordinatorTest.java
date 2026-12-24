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
package org.apache.pulsar.metadata;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiFunction;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.coordination.impl.MigrationCoordinator;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class MigrationCoordinatorTest extends BaseMetadataStoreTest {

    protected String getOxiaServerConnectString() {
        return "oxia://" + super.getOxiaServerConnectString();
    }

    @BeforeMethod(alwaysRun = true)
    @Override
    public void setup() throws Exception {
        super.setup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    public void cleanup() throws Exception {
        super.cleanup();
    }

    @Test
    public void testPersistentDataCopy() throws Exception {
        String prefix = newKey();

        @Cleanup
        MetadataStoreExtended sourceStore =
                (MetadataStoreExtended) MetadataStoreFactory.create(zks.getConnectionString(),
                        MetadataStoreConfig.builder().build());

        String targetUrl = getOxiaServerConnectString();

        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl, MetadataStoreConfig.builder().build());

        // Create persistent nodes
        String key1 = prefix + "/persistent/key1";
        String key2 = prefix + "/persistent/key2";
        String key3 = prefix + "/persistent/nested/key3";

        sourceStore.put(key1, "value1".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        sourceStore.put(key2, "value2".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        sourceStore.put(key3, "value3".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();

        // Create ephemeral node (should NOT be copied)
        String ephemeralKey = prefix + "/ephemeral/key";
        sourceStore.put(ephemeralKey, "ephemeral-value".getBytes(StandardCharsets.UTF_8),
                Optional.empty(), EnumSet.of(CreateOption.Ephemeral)).join();

        // Start migration
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.COMPLETED);

        // Verify persistent nodes were copied
        Optional<GetResult> target1 = targetStore.get(key1).join();
        assertTrue(target1.isPresent());
        assertEquals(new String(target1.get().getValue(), StandardCharsets.UTF_8), "value1");

        Optional<GetResult> target2 = targetStore.get(key2).join();
        assertTrue(target2.isPresent());
        assertEquals(new String(target2.get().getValue(), StandardCharsets.UTF_8), "value2");

        Optional<GetResult> target3 = targetStore.get(key3).join();
        assertTrue(target3.isPresent());
        assertEquals(new String(target3.get().getValue(), StandardCharsets.UTF_8), "value3");

        // Verify ephemeral node is in the target store
        Optional<GetResult> targetEphemeral = targetStore.get(ephemeralKey).join();
        assertTrue(targetEphemeral.isPresent());
        assertEquals(new String(targetEphemeral.get().getValue(), StandardCharsets.UTF_8), "ephemeral-value");
    }

    @Test
    public void testVersionPreservation() throws Exception {
        String prefix = newKey();

        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String targetUrl = getOxiaServerConnectString();

        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl,
                MetadataStoreConfig.builder().build());

        // Create a node and update it multiple times to get a specific version
        String key = prefix + "/versioned-key";
        sourceStore.put(key, "v1".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        sourceStore.put(key, "v2".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        sourceStore.put(key, "v3".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();

        // Get the version from source
        Optional<GetResult> sourceResult = sourceStore.get(key).join();
        assertTrue(sourceResult.isPresent());
        long sourceVersion = sourceResult.get().getStat().getVersion();

        // Start migration
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.COMPLETED);

        // Verify version and modification count were preserved in target
        Optional<GetResult> targetResult = targetStore.get(key).join();
        assertTrue(targetResult.isPresent());
        assertEquals(targetResult.get().getStat().getVersion(), sourceVersion);
        assertEquals(new String(targetResult.get().getValue(), StandardCharsets.UTF_8), "v3");
    }

    @Test
    public void testEmptyMetadataMigration() throws Exception {
        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().build());

        String targetUrl = getOxiaServerConnectString();

        // Start migration with empty metadata
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.COMPLETED);
    }

    @Test
    public void testLargeDatasetMigration() throws Exception {
        String prefix = newKey();

        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String targetUrl = getOxiaServerConnectString();

        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl,
                MetadataStoreConfig.builder().build());

        // Create a larger dataset (100 nodes)
        int nodeCount = 100;
        for (int i = 0; i < nodeCount; i++) {
            String key = prefix + "/data/node-" + i;
            String value = "value-" + i;
            sourceStore.put(key, value.getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        }

        long startTime = System.currentTimeMillis();

        // Start migration
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.COMPLETED);

        long duration = System.currentTimeMillis() - startTime;
        log.info().attr("nodeCount", nodeCount).attr("durationMs", duration).log("Migration completed");

        // Verify all nodes were copied
        for (int i = 0; i < nodeCount; i++) {
            String key = prefix + "/data/node-" + i;
            Optional<GetResult> targetResult = targetStore.get(key).join();
            assertTrue(targetResult.isPresent(), "Node " + key + " should exist in target");
            assertEquals(new String(targetResult.get().getValue(), StandardCharsets.UTF_8),
                    "value-" + i);
        }
    }

    @Test
    public void testNestedPathMigration() throws Exception {
        String prefix = newKey();

        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String targetUrl = getOxiaServerConnectString();

        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl,
                MetadataStoreConfig.builder().build());

        // Create nested paths
        sourceStore.put(prefix + "/level1/key1", "value1".getBytes(StandardCharsets.UTF_8),
                Optional.empty()).join();
        sourceStore.put(prefix + "/level1/level2/key2", "value2".getBytes(StandardCharsets.UTF_8),
                Optional.empty()).join();
        sourceStore.put(prefix + "/level1/level2/level3/key3",
                "value3".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();

        // Start migration
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.COMPLETED);

        // Verify all nested paths were copied
        Optional<GetResult> target1 = targetStore.get(prefix + "/level1/key1").join();
        assertTrue(target1.isPresent());
        assertEquals(new String(target1.get().getValue(), StandardCharsets.UTF_8), "value1");

        Optional<GetResult> target2 = targetStore.get(prefix + "/level1/level2/key2").join();
        assertTrue(target2.isPresent());
        assertEquals(new String(target2.get().getValue(), StandardCharsets.UTF_8), "value2");

        Optional<GetResult> target3 = targetStore.get(prefix + "/level1/level2/level3/key3").join();
        assertTrue(target3.isPresent());
        assertEquals(new String(target3.get().getValue(), StandardCharsets.UTF_8), "value3");
    }

    @Test
    public void testStatusReportsCompletedAfterMigration() throws Exception {
        String prefix = newKey();

        @Cleanup
        DualMetadataStore sourceStore = (DualMetadataStore) MetadataStoreFactory.create(
                "zk:" + zks.getConnectionString(), MetadataStoreConfig.builder().build());

        String targetUrl = getOxiaServerConnectString();

        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl, MetadataStoreConfig.builder().build());

        String key = prefix + "/key1";
        sourceStore.put(key, "value1".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();

        // Run the migration through the DualMetadataStore, like the broker admin endpoint does
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        // The source store holds the authoritative migration state. This is what the status
        // endpoint reports, since reads through the DualMetadataStore are routed to the target
        // store once the migration is completed.
        Optional<GetResult> result = sourceStore.getSourceStore().get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.COMPLETED);

        // Regular data was copied
        assertTrue(targetStore.get(key).join().isPresent());

        // The migration coordination state was not copied: a copied flag would permanently
        // report the stale phase (COPYING) it had at copy time
        assertFalse(targetStore.get(MigrationState.MIGRATION_FLAG_PATH).join().isPresent());
        assertFalse(targetStore.exists(MigrationState.COORDINATOR_PATH).join());
    }

    @Test
    public void testMigrationStateStructure() throws Exception {
        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String targetUrl = getOxiaServerConnectString();

        // Start migration
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        // Verify migration state structure
        Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());

        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);

        assertNotNull(state.getPhase());
        assertNotNull(state.getTargetUrl());
        assertEquals(state.getTargetUrl(), targetUrl);

        // Phase should be PREPARATION or COPYING or COMPLETED
        assertTrue(state.getPhase() == MigrationPhase.PREPARATION
                || state.getPhase() == MigrationPhase.COPYING
                || state.getPhase() == MigrationPhase.COMPLETED);
    }

    @Test
    public void testRetryAfterFailedMigration() throws Exception {
        String prefix = newKey();

        @Cleanup
        MetadataStoreExtended sourceStore =
                (MetadataStoreExtended) MetadataStoreFactory.create(zks.getConnectionString(),
                        MetadataStoreConfig.builder().build());

        // Raw store handle for writing/reading the migration flag deterministically, bypassing the
        // DualMetadataStore phase-based routing
        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zks.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);

        String targetUrl = getOxiaServerConnectString();

        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl, MetadataStoreConfig.builder().build());

        String key1 = prefix + "/persistent/key1";
        sourceStore.put(key1, "value1".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();

        // Simulate a previously failed migration attempt
        rawStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer()
                        .writeValueAsBytes(new MigrationState(MigrationPhase.FAILED, targetUrl)),
                Optional.empty()).join();

        // Re-running the migration must overwrite the leftover FAILED flag and complete
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        Optional<GetResult> result = rawStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.COMPLETED);

        // Verify the data was copied to the target store
        Optional<GetResult> target1 = targetStore.get(key1).join();
        assertTrue(target1.isPresent());
        assertEquals(new String(target1.get().getValue(), StandardCharsets.UTF_8), "value1");
    }

    @Test
    public void testStartRejectedWhileMigrationInProgress() throws Exception {
        @Cleanup
        MetadataStore sourceStore = new ZKMetadataStore(zks.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);

        String targetUrl = getOxiaServerConnectString();

        for (MigrationPhase phase : List.of(MigrationPhase.PREPARATION, MigrationPhase.COPYING,
                MigrationPhase.COMPLETED)) {
            sourceStore.put(MigrationState.MIGRATION_FLAG_PATH,
                    ObjectMapperFactory.getMapper().writer()
                            .writeValueAsBytes(new MigrationState(phase, targetUrl)),
                    Optional.empty()).join();

            @Cleanup
            MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
            expectThrows(MetadataStoreException.class, coordinator::startMigration);

            // The existing migration flag must be left untouched (in particular, not marked FAILED)
            Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
            assertTrue(result.isPresent());
            MigrationState state = ObjectMapperFactory.getMapper().reader()
                    .readValue(result.get().getValue(), MigrationState.class);
            assertEquals(state.getPhase(), phase);
        }
    }

    @Test
    public void testPreparationTimeoutFailsMigration() throws Exception {
        @Cleanup
        MetadataStore sourceStore = new ZKMetadataStore(zks.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);

        // Simulate a participant that never acknowledges the preparation
        sourceStore.put(MigrationState.PARTICIPANTS_PATH + "/id-0000000001", new byte[0],
                Optional.empty()).join();

        String targetUrl = getOxiaServerConnectString();

        @Cleanup
        MigrationCoordinator coordinator =
                new MigrationCoordinator(sourceStore, targetUrl, Duration.ofSeconds(2));
        expectThrows(MetadataStoreException.class, coordinator::startMigration);

        // The migration must have transitioned to FAILED
        Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.FAILED);
    }

    @DataProvider
    public Object[][] directWrites() {
        BiFunction<MetadataStore, String, CompletableFuture<?>> put = (store, path) ->
                store.put(path, "new".getBytes(StandardCharsets.UTF_8), Optional.empty());
        BiFunction<MetadataStore, String, CompletableFuture<?>> delete = (store, path) ->
                store.delete(path, Optional.empty());
        BiFunction<MetadataStore, String, CompletableFuture<?>> deleteRecursive = MetadataStore::deleteRecursive;
        return new Object[][] {{"put", put, "new"}, {"delete", delete, null},
                {"deleteRecursive", deleteRecursive, null}};
    }

    /**
     * A write that found the migration not started, and goes on only after it has, must not be lost: the migration
     * waits for it before it copies the data.
     */
    @Test(dataProvider = "directWrites")
    public void testWriteAdmittedBeforeTheMigrationIsNotLost(String name,
            BiFunction<MetadataStore, String, CompletableFuture<?>> write, String expected) throws Exception {
        String path = newKey();
        @Cleanup
        MetadataStoreExtended store = (MetadataStoreExtended) MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().build());
        String targetUrl = getOxiaServerConnectString();
        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl, MetadataStoreConfig.builder().build());
        store.put(path, "old".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();

        // Pauses the writer when it has read the phase
        CountDownLatch phaseRead = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        String writerName = "writer-of-" + name;
        FieldUtils.writeField(store, "migrationState", new MigrationState(MigrationPhase.NOT_STARTED, null) {
            @Override
            public MigrationPhase getPhase() {
                MigrationPhase phase = super.getPhase();
                if (Thread.currentThread().getName().equals(writerName)) {
                    phaseRead.countDown();
                    try {
                        resume.await();
                    } catch (InterruptedException e) {
                        throw new IllegalStateException(e);
                    }
                }
                return phase;
            }
        }, true);
        @Cleanup("shutdownNow")
        ExecutorService writer = Executors.newSingleThreadExecutor(task -> new Thread(task, writerName));
        @Cleanup("shutdownNow")
        ExecutorService migrator = Executors.newSingleThreadExecutor();
        try {
            Future<?> written = writer.submit(() -> write.apply(store, path).get());
            assertTrue(phaseRead.await(10, TimeUnit.SECONDS));
            @Cleanup
            MigrationCoordinator coordinator = new MigrationCoordinator(store, targetUrl);
            Future<?> migrated = migrator.submit(() -> {
                coordinator.startMigration();
                return null;
            });
            try {
                migrated.get(5, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                log.info("The migration waits for the write");
            }
            resume.countDown();

            written.get(30, TimeUnit.SECONDS);
            migrated.get(60, TimeUnit.SECONDS);
            assertEquals(targetStore.get(path).join().map(r -> new String(r.getValue(), StandardCharsets.UTF_8))
                    .orElse(null), expected);
        } finally {
            resume.countDown();
        }
    }
}
