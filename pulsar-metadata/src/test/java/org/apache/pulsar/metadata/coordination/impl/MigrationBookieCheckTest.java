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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.oxia.client.api.AsyncOxiaClient;
import io.oxia.client.api.OxiaClientBuilder;
import java.io.File;
import java.nio.file.Files;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.BookKeeperAdmin;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.common.allocator.PoolingPolicy;
import org.apache.bookkeeper.common.component.LifecycleComponentStack;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.stats.NullStatsProvider;
import org.apache.commons.io.FileUtils;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.BaseMetadataStoreTest;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.bookkeeper.BookieStatsProviders;
import org.apache.pulsar.metadata.bookkeeper.PulsarMetadataBookieDriver;
import org.apache.pulsar.metadata.bookkeeper.PulsarMetadataClientDriver;
import org.apache.pulsar.metadata.coordination.impl.MigrationCoordinator.MigrationRefusedException;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A migration needs all registered bookies to take part.
 */
public class MigrationBookieCheckTest extends BaseMetadataStoreTest {
    private static final String AVAILABLE = "/ledgers/available/";
    private static final byte[] PASSWORD = new byte[0];

    private String zkUrl;
    private String oxiaUrl;
    /** The store of a broker, or of a bookie that uses Pulsar's driver. */
    private DualMetadataStore store;

    @BeforeMethod(alwaysRun = true)
    @Override
    public void setup() throws Exception {
        super.setup();
        zkUrl = "zk:" + zks.getConnectionString();
        oxiaUrl = "oxia://" + getOxiaServerConnectString();
        store = (DualMetadataStore) newStore(zkUrl);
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
    public Object[][] registrations() {
        return new Object[][]{{""}, {"readonly/"}};
    }

    /** A bookie with BookKeeper's own driver registers in a ZooKeeper session that has no participant. */
    @Test(dataProvider = "registrations", timeOut = 60000)
    public void testBookieWithoutParticipantIsRefused(String parent) throws Exception {
        register(store, "pulsar-bookie");
        @Cleanup
        ZKMetadataStore other = newSessionWithoutParticipant();
        register(other, parent + "other-bookie");

        assertRefused(false, "wouldn't take part in the migration: [other-bookie]");
    }

    @Test(timeOut = 60000)
    public void testBookieThatLostItsParticipantIsRefused() throws Exception {
        ZKMetadataStore source = (ZKMetadataStore) store.getSourceStore();
        @Cleanup
        MetadataStoreExtended bookie = newStore(zkUrl);
        ZKMetadataStore bookieSource = (ZKMetadataStore) ((DualMetadataStore) bookie).getSourceStore();
        register(bookie, "pulsar-bookie");
        long session = bookieSource.getZkSessionId();

        zks.expireSession(session);
        Awaitility.await().until(() -> source.getEphemeralOwner(AVAILABLE + "pulsar-bookie").get().isEmpty());
        Awaitility.await().ignoreExceptions().untilAsserted(() -> {
            assertThat(bookieSource.getZkSessionId()).isNotEqualTo(session);
            register(bookie, "pulsar-bookie");
        });

        assertRefused(false, "[pulsar-bookie]. This request didn't start it. A bookie that already uses Pulsar's"
                + " metadata driver only has to be restarted");
    }

    /** The refusal says more than that the time is up, also if the start timeout is shorter than the retries. */
    @Test(timeOut = 60000)
    public void testShortStartTimeout() throws Exception {
        @Cleanup
        ZKMetadataStore other = newSessionWithoutParticipant();
        register(other, "other-bookie");
        @Cleanup
        MigrationCoordinator coordinator =
                MigrationCoordinator.withStartTimeout(store, oxiaUrl, Duration.ofSeconds(3), false);

        assertThatThrownBy(coordinator::startMigration).isInstanceOf(MigrationRefusedException.class)
                .hasMessageContaining("wouldn't take part in the migration: [other-bookie]");
    }

    /** Bookies that are prepared for another migration don't have participants any more, so don't blame them. */
    @Test(timeOut = 60000)
    public void testAnotherStartDuringTheCheck() throws Exception {
        @Cleanup
        ZKMetadataStore other = newSessionWithoutParticipant();
        register(other, "bookie");
        @Cleanup
        MigrationCoordinator coordinator = coordinator(false);
        // The coordinator has read the state by then, and still waits for the participant of the bookie
        CompletableFuture.delayedExecutor(2, TimeUnit.SECONDS).execute(() ->
                other.put(MigrationState.MIGRATION_FLAG_PATH, "{\"phase\":\"NOT_STARTED\"}".getBytes(),
                        Optional.of(-1L)));
        assertThatThrownBy(coordinator::startMigration).isInstanceOf(MigrationRefusedException.class)
                .hasMessageContaining("The migration state was changed at the same time");
    }

    /** Ledgers that this broker would create through ZooKeeper aren't known to the bookies after the migration. */
    @Test(timeOut = 60000)
    public void testBrokerWithOtherDriver() throws Exception {
        register(store, "pulsar-bookie");
        assertRefused(true, "The BookKeeper client of this broker doesn't use Pulsar's metadata driver");

        // Without bookies in the source, the broker's bookies are elsewhere
        store.delete(AVAILABLE + "pulsar-bookie", Optional.empty()).get();
        @Cleanup
        MigrationCoordinator coordinator = coordinator(true);
        coordinator.startMigration();
        assertThat(readPhase()).isEqualTo(MigrationPhase.COMPLETED);
    }

    @DataProvider
    public Object[][] brokers() {
        return new Object[][]{{false, "these bookies aren't registered in the target: [other-bookie]"},
                {true, "The BookKeeper client of this broker doesn't use Pulsar's metadata driver"}};
    }

    @Test(dataProvider = "brokers", timeOut = 60000)
    public void testBookieThatRegistersAfterTheStart(boolean brokerUsesOtherDriver, String message) throws Exception {
        store.put("/persistent", new byte[]{1}, Optional.empty()).get();
        @Cleanup
        ZKMetadataStore other = newSessionWithoutParticipant();
        @Cleanup
        MigrationCoordinator coordinator = coordinator(brokerUsesOtherDriver);

        assertThatThrownBy(() -> coordinator.startMigration(() -> {
            try {
                register(other, "other-bookie");
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        })).isInstanceOf(MetadataStoreException.class).isNotInstanceOf(MigrationRefusedException.class)
                .hasMessageContaining(message)
                .hasMessageContaining("The last migration failed. Before another attempt");

        assertThat(readPhase()).isEqualTo(MigrationPhase.FAILED);
        @Cleanup
        MetadataStoreExtended target = newStore(oxiaUrl);
        assertThat(target.exists("/persistent").get()).isFalse();
    }

    @Test(timeOut = 60000)
    public void testBookieThatStopsDuringTheCheckOfTheTarget() throws Exception {
        MetadataStoreExtended source = store.getSourceStore();
        @Cleanup
        ZKMetadataStore other = newSessionWithoutParticipant();
        register(other, "other-bookie");
        AsyncOxiaClient client = mock(AsyncOxiaClient.class);
        // The check has seen the bookie in the source when it looks for it in the target
        when(client.list(any(), any())).thenAnswer(invocation -> {
            if (source.getChildrenFromStore("/ledgers/available").get().contains("other-bookie")) {
                other.delete(AVAILABLE + "other-bookie", Optional.empty()).get();
            }
            return CompletableFuture.completedFuture(List.of());
        });

        assertThatThrownBy(() -> new MigrationBookieCheck(source, client, false).checkRegisteredInTarget())
                .hasMessageContaining("aren't registered in the target: [other-bookie]");
        assertThat(source.getChildrenFromStore("/ledgers/available").get()).isEmpty();
    }

    /** Each bookie was registered in the target at some time, but never both of them. */
    @Test(timeOut = 60000)
    public void testBookieThatDisappearsFromTheTarget() throws Exception {
        register(store, "a");
        register(store, "b");
        AsyncOxiaClient client = mock(AsyncOxiaClient.class);
        when(client.list(any(), any())).thenReturn(CompletableFuture.completedFuture(List.of()));
        when(client.list(eq(AVAILABLE), any()))
                .thenReturn(CompletableFuture.completedFuture(List.of(AVAILABLE + "a")))
                .thenReturn(CompletableFuture.completedFuture(List.of(AVAILABLE + "b", AVAILABLE + "readonly")));

        MigrationBookieCheck check = new MigrationBookieCheck(store.getSourceStore(), client, false);
        check.checkBeforeStart(System.nanoTime() + TimeUnit.SECONDS.toNanos(30));
        assertThatThrownBy(check::checkRegisteredInTarget)
                .hasMessageContaining("aren't registered in the target: [a]");
    }

    @DataProvider
    public Object[][] earlierBookies() {
        return new Object[][]{{true}, {false}};
    }

    /** The registration in the target is left over from a process that registered before or after the first check. */
    @Test(dataProvider = "earlierBookies", timeOut = 60000)
    public void testBookieIsReplacedAfterTheFirstCheck(boolean registeredBefore) throws Exception {
        if (registeredBefore) {
            register(store, "bookie");
        }
        AsyncOxiaClient client = mock(AsyncOxiaClient.class);
        when(client.list(any(), any())).thenReturn(CompletableFuture.completedFuture(List.of()));
        when(client.list(eq(AVAILABLE), any()))
                .thenReturn(CompletableFuture.completedFuture(List.of(AVAILABLE + "bookie")));
        MigrationBookieCheck check = new MigrationBookieCheck(store.getSourceStore(), client, false);
        check.checkBeforeStart(System.nanoTime() + TimeUnit.SECONDS.toNanos(30));

        if (registeredBefore) {
            store.delete(AVAILABLE + "bookie", Optional.empty()).get();
        }
        @Cleanup
        ZKMetadataStore other = newSessionWithoutParticipant();
        register(other, "bookie");
        assertThatThrownBy(check::checkRegisteredInTarget)
                .hasMessageContaining("aren't registered in the target: [bookie]");
    }

    /** The bookie is registered all the time, but it changes the directory while they are read. */
    @Test(timeOut = 60000)
    public void testBookieBecomesWritableDuringTheCheck() throws Exception {
        @Cleanup
        LocalMemoryMetadataStore source = new LocalMemoryMetadataStore("memory:local",
                MetadataStoreConfig.builder().build()) {
            @Override
            public CompletableFuture<List<String>> getChildrenFromStore(String path, Set<Option> opts) {
                if (path.equals("/ledgers/available/readonly")) {
                    put(AVAILABLE + "bookie", new byte[0], Optional.empty()).join();
                    if (exists(AVAILABLE + "readonly/bookie").join()) {
                        delete(AVAILABLE + "readonly/bookie", Optional.empty()).join();
                    }
                }
                return super.getChildrenFromStore(path, opts);
            }
        };
        source.put(AVAILABLE + "readonly/bookie", new byte[0], Optional.empty()).get();
        AsyncOxiaClient client = mock(AsyncOxiaClient.class);
        when(client.list(any(), any())).thenReturn(CompletableFuture.completedFuture(List.of()));

        assertThatThrownBy(() -> new MigrationBookieCheck(source, client, false).checkRegisteredInTarget())
                .hasMessageContaining("aren't registered in the target: [bookie]");
    }

    /** A bookie moves to Pulsar's driver while ZooKeeper is still in use. Then the migration works. */
    @Test(timeOut = 120000)
    public void testBookieChangesToPulsarDriver() throws Exception {
        String otherDriver = "zk+hierarchical://" + zks.getConnectionString() + "/ledgers";
        ServerConfiguration conf = new ServerConfiguration();
        conf.setMetadataServiceUri(otherDriver);
        BookKeeperAdmin.initNewCluster(conf);
        File dir = Files.createTempDirectory("bookie").toFile();
        try {
            long ledger;
            try (LifecycleComponentStack ignored = startBookie(otherDriver, dir);
                 BookKeeper client = new BookKeeper(new ClientConfiguration().setMetadataServiceUri(otherDriver))) {
                ledger = createLedger(client, "before");
                assertRefused(false, "wouldn't take part in the migration: [bookie]");
            }
            Awaitility.await().until(() -> !store.getChildrenFromStore("/ledgers/available").get().contains("bookie"));

            try (LifecycleComponentStack ignored = startBookie("metadata-store:" + zkUrl, dir);
                 MigrationCoordinator coordinator = coordinator(false)) {
                coordinator.startMigration();
                assertThat(readPhase()).isEqualTo(MigrationPhase.COMPLETED);

                PulsarMetadataClientDriver.init();
                ClientConfiguration clientConf = new ClientConfiguration();
                clientConf.setMetadataServiceUri("metadata-store:" + oxiaUrl);
                @Cleanup
                BookKeeper client = new BookKeeper(clientConf);
                assertThat(read(client, ledger)).isEqualTo("before");
                assertThat(read(client, createLedger(client, "after"))).isEqualTo("after");
            }
        } finally {
            FileUtils.deleteDirectory(dir);
        }
    }

    private void assertRefused(boolean brokerUsesOtherDriver, String message) throws Exception {
        @Cleanup
        MigrationCoordinator coordinator = coordinator(brokerUsesOtherDriver);
        AtomicBoolean started = new AtomicBoolean();
        assertThatThrownBy(() -> coordinator.startMigration(() -> started.set(true)))
                .isInstanceOf(MigrationRefusedException.class).hasMessageContaining(message);
        assertThat(started).isFalse();
        assertThat(store.getMigrationPhase()).isEqualTo(MigrationPhase.NOT_STARTED);
        assertThat(store.hasTargetStore()).isFalse();
        assertThat(store.getSourceStore().get(MigrationState.MIGRATION_FLAG_PATH).get()).isEmpty();
        @Cleanup
        AsyncOxiaClient target = OxiaClientBuilder.create(getOxiaServerConnectString()).asyncClient().get();
        assertThat(target.list("", "").get()).isEmpty();
    }

    private MigrationCoordinator coordinator(boolean brokerUsesOtherDriver) throws Exception {
        return MigrationCoordinator.withStartTimeout(store, oxiaUrl, Duration.ofSeconds(30),
                brokerUsesOtherDriver);
    }

    private MigrationPhase readPhase() throws Exception {
        return ObjectMapperFactory.getMapper().reader().readValue(store.getSourceStore()
                .get(MigrationState.MIGRATION_FLAG_PATH).get().orElseThrow().getValue(), MigrationState.class)
                .getPhase();
    }

    private ZKMetadataStore newSessionWithoutParticipant() throws Exception {
        return new ZKMetadataStore(zks.getConnectionString(), MetadataStoreConfig.builder().build(), false);
    }

    private static MetadataStoreExtended newStore(String url) throws Exception {
        return MetadataStoreExtended.create(url, MetadataStoreConfig.builder().build());
    }

    private static void register(MetadataStoreExtended store, String bookie) throws Exception {
        store.put(AVAILABLE + bookie, new byte[0], Optional.empty(), EnumSet.of(CreateOption.Ephemeral)).get();
    }

    private static LifecycleComponentStack startBookie(String metadataServiceUri, File dir) throws Exception {
        PulsarMetadataBookieDriver.init();
        ServerConfiguration conf = new ServerConfiguration();
        conf.setMetadataServiceUri(metadataServiceUri);
        conf.setBookieId("bookie");
        conf.setBookiePort(0);
        conf.setAllowEphemeralPorts(true);
        conf.setAllowLoopback(true);
        conf.setAdvertisedAddress("127.0.0.1");
        conf.setJournalDirName(dir.getPath());
        conf.setLedgerDirNames(new String[]{dir.getPath()});
        conf.setProperty("journalPreAllocSizeMB", 1);
        conf.setDiskUsageThreshold(0.999F);
        conf.setDiskUsageWarnThreshold(0.99F);
        conf.setAllocatorPoolingPolicy(PoolingPolicy.UnpooledHeap);
        LifecycleComponentStack bookie = BookieStatsProviders.buildBookieServer(conf, new NullStatsProvider());
        bookie.start();
        return bookie;
    }

    private static long createLedger(BookKeeper client, String entry) throws Exception {
        try (LedgerHandle ledger = client.createLedger(1, 1, 1, BookKeeper.DigestType.CRC32C, PASSWORD)) {
            ledger.addEntry(entry.getBytes());
            return ledger.getId();
        }
    }

    private static String read(BookKeeper client, long ledgerId) throws Exception {
        try (LedgerHandle ledger = client.openLedger(ledgerId, BookKeeper.DigestType.CRC32C, PASSWORD)) {
            return new String(ledger.readEntries(0, 0).nextElement().getEntry());
        }
    }
}
