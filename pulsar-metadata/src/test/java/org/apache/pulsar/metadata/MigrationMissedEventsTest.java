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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.coordination.impl.MigrationCoordinator;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A process (a broker or a bookie) that isn't registered as a participant, or that misses a phase of the migration.
 */
@CustomLog
public class MigrationMissedEventsTest extends BaseMetadataStoreTest {

    private static final byte[] VALUE = "value".getBytes(StandardCharsets.UTF_8);

    private String oxiaUrl() {
        return "oxia://" + getOxiaServerConnectString();
    }

    /** Forwards the connections of one process to ZooKeeper, so that only this process can be disconnected. */
    private static class Network implements AutoCloseable {
        private final ServerSocket serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        private final int zkPort;
        private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
        private boolean connected = true;

        Network(TestZKServer zkServer) throws IOException {
            zkPort = Integer.parseInt(zkServer.getConnectionString().split(":")[1]);
            Thread.ofVirtual().start(this::acceptConnections);
        }

        String url() {
            return "127.0.0.1:" + serverSocket.getLocalPort();
        }

        private void acceptConnections() {
            while (!serverSocket.isClosed()) {
                try {
                    Socket client = serverSocket.accept();
                    synchronized (this) {
                        if (!connected) {
                            client.close();
                            continue;
                        }
                        Socket server = new Socket("localhost", zkPort);
                        client.setTcpNoDelay(true);
                        server.setTcpNoDelay(true);
                        sockets.add(client);
                        sockets.add(server);
                        Thread.ofVirtual().start(() -> forward(client, server));
                        Thread.ofVirtual().start(() -> forward(server, client));
                    }
                } catch (IOException e) {
                    log.info().exceptionMessage(e).log("Connection not forwarded");
                }
            }
        }

        private void forward(Socket from, Socket to) {
            try (from; to) {
                from.getInputStream().transferTo(to.getOutputStream());
            } catch (IOException e) {
                // One of the sides is closed
            }
        }

        synchronized void disconnect() throws IOException {
            connected = false;
            for (Socket socket : sockets) {
                socket.close();
            }
            sockets.clear();
        }

        synchronized void reconnect() {
            connected = true;
        }

        @Override
        public void close() throws IOException {
            serverSocket.close();
            disconnect();
        }
    }

    /** ZooKeeper's store with a write that takes long, repeated or failing requests, and a hook at the registration. */
    private static class TestStore extends ZKMetadataStore {
        private volatile String slowPath;
        private final CompletableFuture<Void> slowWriteReleased = new CompletableFuture<>();
        private volatile Runnable beforeRegistration;
        private volatile boolean repeatRegistration;
        private volatile boolean failFlagReads;
        private final AtomicInteger failedFlagReads = new AtomicInteger();

        TestStore(String url) throws Exception {
            super(url, MetadataStoreConfig.builder().sessionTimeoutMillis(20_000).build(), true);
        }

        @Override
        protected CompletableFuture<Stat> storePut(String path, byte[] data, Optional<Long> version,
                                                   Set<Option> opts) {
            if (path.startsWith(MigrationState.PARTICIPANTS_PATH + "/") && beforeRegistration != null) {
                beforeRegistration.run();
            }
            if (path.startsWith(MigrationState.PARTICIPANTS_PATH + "/") && repeatRegistration) {
                // The store does this when it loses the answer
                return super.storePut(path, data, version, opts)
                        .thenCompose(__ -> super.storePut(path, data, version, opts));
            }
            return path.equals(slowPath)
                    ? slowWriteReleased.thenCompose(__ -> super.storePut(path, data, version, opts))
                    : super.storePut(path, data, version, opts);
        }

        @Override
        public CompletableFuture<Optional<GetResult>> get(String path, Set<Option> opts) {
            if (failFlagReads && path.equals(MigrationState.MIGRATION_FLAG_PATH)) {
                failedFlagReads.incrementAndGet();
                return CompletableFuture.failedFuture(new MetadataStoreException("Injected failure"));
            }
            return super.get(path, opts);
        }
    }

    private static void writePhase(MetadataStore store, MigrationPhase phase, String targetUrl) {
        try {
            store.put(MigrationState.MIGRATION_FLAG_PATH, ObjectMapperFactory.getMapper().writer()
                    .writeValueAsBytes(new MigrationState(phase, targetUrl)), Optional.empty()).join();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private static CompletableFuture<Void> migrate(MigrationCoordinator coordinator) {
        return CompletableFuture.runAsync(() -> {
            try {
                coordinator.startMigration();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
    }

    private static List<String> participants(MetadataStore store) {
        return store.getChildrenFromStore(MigrationState.PARTICIPANTS_PATH).join();
    }

    @DataProvider
    public Object[][] sessionExpired() {
        return new Object[][]{{false}, {true}};
    }

    /**
     * The coordinator has to wait for a write that was accepted before the migration, also when the session of the
     * process expired earlier. The write is delayed artificially.
     */
    @Test(dataProvider = "sessionExpired")
    public void testWriteUnderWayWhenTheSessionExpiredBefore(boolean sessionExpired) throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        @Cleanup
        MetadataStore coordinatorStore = MetadataStoreFactory.create(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build());
        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(oxiaUrl(), MetadataStoreConfig.builder().build());
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        @Cleanup
        DualMetadataStore process = new DualMetadataStore(processSource, MetadataStoreConfig.builder().build());
        assertThat(participants(coordinatorStore)).hasSize(2);
        String key = newKey() + "/key";

        if (sessionExpired) {
            BlockingQueue<SessionEvent> events = new LinkedBlockingQueue<>();
            processSource.registerCancellableSessionListener(events::add);
            zkServer.expireSession(processSource.getZkSessionId());
            Awaitility.await().atMost(Duration.ofSeconds(30)).until(() ->
                    events.contains(SessionEvent.SessionReestablished));
        }
        // The coordinator's own store and the process
        Awaitility.await().untilAsserted(() -> assertThat(participants(coordinatorStore)).hasSize(2));

        processSource.slowPath = key;
        CompletableFuture<Stat> write = process.put(key, VALUE, Optional.empty());
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(coordinatorStore, oxiaUrl());
        CompletableFuture<Void> migration = migrate(coordinator);
        assertThatThrownBy(() -> migration.get(5, TimeUnit.SECONDS)).isInstanceOf(TimeoutException.class);
        processSource.slowWriteReleased.complete(null);
        write.join();
        migration.join();
        assertThat(targetStore.get(key).join()).isPresent();
    }

    /**
     * The process loses its connection and its session, and the migration starts and ends before it's back. This
     * doesn't cover writes between the reconnection and the next read of the migration state.
     */
    @Test
    public void testProcessDisconnectedDuringTheWholeMigration() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        @Cleanup
        Network network = new Network(zkServer);
        @Cleanup
        MetadataStore coordinatorStore = MetadataStoreFactory.create(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build());
        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(oxiaUrl(), MetadataStoreConfig.builder().build());
        TestStore processSource = new TestStore(network.url());
        @Cleanup
        DualMetadataStore process = new DualMetadataStore(processSource, MetadataStoreConfig.builder().build());
        String key = newKey() + "/key";

        network.disconnect();
        zkServer.expireSession(processSource.getZkSessionId());
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(coordinatorStore, oxiaUrl());
        coordinator.startMigration();
        network.reconnect();

        Awaitility.await().atMost(Duration.ofSeconds(90)).until(() ->
                process.getMigrationPhase() == MigrationPhase.COMPLETED);
        // Writes fail until the target store is connected
        Awaitility.await().ignoreExceptions().untilAsserted(() ->
                process.put(key, VALUE, Optional.empty()).join());
        assertThat(targetStore.get(key).join()).isPresent();
        assertThat(processSource.get(key).join()).isEmpty();
    }

    @DataProvider
    public Object[][] lastPhases() {
        return new Object[][]{{MigrationPhase.COMPLETED}, {MigrationPhase.FAILED}};
    }

    /** The process is prepared and disconnected for a short time, in which the last phase is written. */
    @Test(dataProvider = "lastPhases")
    public void testLastPhaseWrittenWhileDisconnected(MigrationPhase lastPhase) throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        @Cleanup
        Network network = new Network(zkServer);
        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);
        String targetUrl = "memory:" + UUID.randomUUID();
        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl, MetadataStoreConfig.builder().build());
        TestStore processSource = new TestStore(network.url());
        @Cleanup
        DualMetadataStore process = new DualMetadataStore(processSource, MetadataStoreConfig.builder().build());
        BlockingQueue<SessionEvent> events = new LinkedBlockingQueue<>();
        processSource.registerCancellableSessionListener(events::add);

        writePhase(rawStore, MigrationPhase.PREPARATION, targetUrl);
        Awaitility.await().untilAsserted(() -> assertThat(participants(rawStore)).isEmpty());
        writePhase(rawStore, MigrationPhase.COPYING, targetUrl);
        Awaitility.await().untilAsserted(() ->
                assertThat(process.getMigrationPhase()).isEqualTo(MigrationPhase.COPYING));
        network.disconnect();
        Awaitility.await().until(() -> events.contains(SessionEvent.ConnectionLost));
        writePhase(rawStore, lastPhase, targetUrl);
        network.reconnect();
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> events.contains(SessionEvent.Reconnected));

        Awaitility.await().untilAsserted(() -> assertThat(process.getMigrationPhase()).isEqualTo(lastPhase));
        String key = newKey() + "/key";
        process.put(key, VALUE, Optional.empty()).join();
        assertThat(targetStore.get(key).join().isPresent()).isEqualTo(lastPhase == MigrationPhase.COMPLETED);
        assertThat(rawStore.get(key).join().isPresent()).isEqualTo(lastPhase == MigrationPhase.FAILED);
    }

    @DataProvider
    public Object[][] phasesDuringTheStart() {
        return new Object[][]{
                {List.of(MigrationPhase.PREPARATION)},
                {List.of(MigrationPhase.PREPARATION, MigrationPhase.COPYING)}};
    }

    /** The phases are written when the process is about to register, which was once after its only read. */
    @Test(dataProvider = "phasesDuringTheStart")
    public void testPhaseWrittenWhileTheProcessStarts(List<MigrationPhase> phases) throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);
        String targetUrl = "memory:" + UUID.randomUUID();
        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl, MetadataStoreConfig.builder().build());
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        processSource.beforeRegistration = () -> {
            phases.forEach(phase -> writePhase(rawStore, phase, targetUrl));
            // Let the notifications of these writes arrive before the process listens
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        };
        @Cleanup
        DualMetadataStore process = new DualMetadataStore(processSource, MetadataStoreConfig.builder().build());

        assertThat(process.getMigrationPhase()).isEqualTo(phases.get(phases.size() - 1));
        assertThatThrownBy(() -> process.put(newKey() + "/key", VALUE, Optional.empty()).join())
                .hasCauseInstanceOf(IllegalStateException.class);
        Awaitility.await().untilAsserted(() -> assertThat(participants(rawStore)).isEmpty());
    }

    /** Without a migration, a process has exactly one participant node after each reconnection. */
    @Test(dataProvider = "sessionExpired")
    public void testOneParticipantAfterReconnections(boolean sessionExpired) throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        @Cleanup
        Network network = new Network(zkServer);
        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);
        TestStore processSource = new TestStore(network.url());
        processSource.repeatRegistration = true;
        @Cleanup
        DualMetadataStore process = new DualMetadataStore(processSource, MetadataStoreConfig.builder().build());
        BlockingQueue<SessionEvent> events = new LinkedBlockingQueue<>();
        processSource.registerCancellableSessionListener(events::add);
        List<String> before = participants(rawStore);
        assertThat(before).hasSize(1);

        for (int i = 0; i < 3; i++) {
            events.clear();
            network.disconnect();
            if (sessionExpired) {
                zkServer.expireSession(processSource.getZkSessionId());
            }
            Awaitility.await().until(() -> events.contains(SessionEvent.ConnectionLost));
            network.reconnect();
            SessionEvent last = sessionExpired ? SessionEvent.SessionReestablished : SessionEvent.Reconnected;
            Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> events.contains(last));
            Awaitility.await().untilAsserted(() -> assertThat(participants(rawStore)).hasSize(1));
            // No second node follows
            Awaitility.await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(participants(rawStore)).hasSize(1));
            if (sessionExpired) {
                assertThat(participants(rawStore)).isNotEqualTo(before);
            } else {
                assertThat(participants(rawStore)).isEqualTo(before);
            }
        }
        assertThat(process.getMigrationPhase()).isEqualTo(MigrationPhase.NOT_STARTED);
    }

    /** An old flag isn't handled again, and a flag that was created again is handled although its version is 0, too. */
    @Test
    public void testFlagCreatedAgainWhileDisconnected() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        @Cleanup
        Network network = new Network(zkServer);
        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);
        String targetUrl = "memory:" + UUID.randomUUID();
        writePhase(rawStore, MigrationPhase.FAILED, targetUrl);
        TestStore processSource = new TestStore(network.url());
        @Cleanup
        DualMetadataStore process = new DualMetadataStore(processSource, MetadataStoreConfig.builder().build());
        BlockingQueue<SessionEvent> events = new LinkedBlockingQueue<>();
        process.registerCancellableSessionListener(events::add);

        network.disconnect();
        Awaitility.await().until(() -> events.contains(SessionEvent.ConnectionLost));
        network.reconnect();
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> events.contains(SessionEvent.Reconnected));
        Thread.sleep(1000);
        assertThat(events).containsExactly(SessionEvent.ConnectionLost, SessionEvent.Reconnected);

        events.clear();
        network.disconnect();
        Awaitility.await().until(() -> events.contains(SessionEvent.ConnectionLost));
        rawStore.delete(MigrationState.MIGRATION_FLAG_PATH, Optional.empty()).join();
        writePhase(rawStore, MigrationPhase.PREPARATION, targetUrl);
        assertThat(rawStore.get(MigrationState.MIGRATION_FLAG_PATH).join().orElseThrow().getStat().getVersion())
                .isZero();
        network.reconnect();
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(process.getMigrationPhase()).isEqualTo(MigrationPhase.PREPARATION));
        Awaitility.await().untilAsserted(() -> assertThat(participants(rawStore)).isEmpty());
    }

    /** The preparation waits for a write. The phase that follows is read meanwhile, and handled after it. */
    @Test
    public void testLastPhaseReadDuringThePreparation() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);
        String targetUrl = "memory:" + UUID.randomUUID();
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        @Cleanup
        DualMetadataStore process = new DualMetadataStore(processSource, MetadataStoreConfig.builder().build());
        BlockingQueue<SessionEvent> events = new LinkedBlockingQueue<>();
        process.registerCancellableSessionListener(events::add);
        processSource.slowPath = newKey() + "/key";
        CompletableFuture<Stat> write = process.put(processSource.slowPath, VALUE, Optional.empty());

        writePhase(rawStore, MigrationPhase.PREPARATION, targetUrl);
        Awaitility.await().until(() -> process.getMigrationPhase() == MigrationPhase.PREPARATION);
        writePhase(rawStore, MigrationPhase.FAILED, targetUrl);
        Awaitility.await().until(() -> process.getMigrationPhase() == MigrationPhase.FAILED);
        assertThat(events).isEmpty();
        processSource.slowWriteReleased.complete(null);
        write.join();

        Awaitility.await().atMost(Duration.ofSeconds(70)).untilAsserted(() ->
                assertThat(events).containsExactly(SessionEvent.SessionLost, SessionEvent.SessionReestablished));
    }

    @DataProvider
    public Object[][] closed() {
        return new Object[][]{{false}, {true}};
    }

    /** A failed read is repeated until it succeeds or the store is closed. */
    @Test(dataProvider = "closed")
    public void testFailedReadIsRepeated(boolean closed) throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        @Cleanup
        DualMetadataStore process = new DualMetadataStore(processSource, MetadataStoreConfig.builder().build());
        processSource.failFlagReads = true;
        writePhase(rawStore, MigrationPhase.PREPARATION, "memory:" + UUID.randomUUID());
        Awaitility.await().until(() -> processSource.failedFlagReads.get() >= 3);
        assertThat(process.getMigrationPhase()).isEqualTo(MigrationPhase.NOT_STARTED);

        if (closed) {
            process.close();
            int reads = processSource.failedFlagReads.get();
            Thread.sleep(3000);
            assertThat(processSource.failedFlagReads).hasValue(reads);
            assertThat(participants(rawStore)).isEmpty();
        } else {
            processSource.failFlagReads = false;
            Awaitility.await().untilAsserted(() ->
                    assertThat(process.getMigrationPhase()).isEqualTo(MigrationPhase.PREPARATION));
            Awaitility.await().untilAsserted(() -> assertThat(participants(rawStore)).isEmpty());
        }
    }
}
