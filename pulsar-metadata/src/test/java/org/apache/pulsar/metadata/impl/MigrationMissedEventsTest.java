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
package org.apache.pulsar.metadata.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.BaseMetadataStoreTest;
import org.apache.pulsar.metadata.TestZKServer;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.MetadataStoreProvider;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.coordination.impl.MigrationCoordinator;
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

    /** ZooKeeper's store with writes and reads that take long, repeated or failing requests, and hooks. */
    private static class TestStore extends ZKMetadataStore {
        private volatile String slowPath;
        private final CompletableFuture<Void> slowWriteReleased = new CompletableFuture<>();
        private volatile Runnable beforeRegistration;
        private volatile Runnable afterListening;
        private volatile boolean repeatRegistration;
        private volatile boolean failFlagReads;
        private volatile CompletableFuture<Void> flagReadsReleased = CompletableFuture.completedFuture(null);
        private final AtomicInteger startedFlagReads = new AtomicInteger();
        private final AtomicInteger heldFlagReads = new AtomicInteger();
        private final AtomicInteger startedSyncs = new AtomicInteger();
        private final AtomicInteger heldRegistrations = new AtomicInteger();
        private volatile CompletableFuture<Void> registrationReleased = CompletableFuture.completedFuture(null);
        private volatile CompletableFuture<Stat> lastRegistration;
        private final CountDownLatch participantDeleted = new CountDownLatch(1);

        TestStore(String url) throws Exception {
            super(url, MetadataStoreConfig.builder().sessionTimeoutMillis(20_000).build(), true);
        }

        @Override
        public Runnable registerCancellableSessionListener(Consumer<SessionEvent> listener) {
            Runnable cancel = super.registerCancellableSessionListener(listener);
            Runnable hook = afterListening;
            if (hook != null) {
                afterListening = null;
                hook.run();
            }
            return cancel;
        }

        @Override
        protected CompletableFuture<Stat> storePut(String path, byte[] data, Optional<Long> version,
                                                   Set<Option> opts) {
            if (path.startsWith(MigrationState.PARTICIPANTS_PATH + "/")) {
                if (beforeRegistration != null) {
                    beforeRegistration.run();
                }
                if (repeatRegistration) {
                    // The store does this when it loses the answer
                    return super.storePut(path, data, version, opts)
                            .thenCompose(__ -> super.storePut(path, data, version, opts));
                }
                CompletableFuture<Void> released = registrationReleased;
                if (!released.isDone()) {
                    lastRegistration = released.thenCompose(__ -> super.storePut(path, data, version, opts));
                    heldRegistrations.incrementAndGet();
                    return lastRegistration;
                }
            }
            return path.equals(slowPath)
                    ? slowWriteReleased.thenCompose(__ -> super.storePut(path, data, version, opts))
                    : super.storePut(path, data, version, opts);
        }

        @Override
        public CompletableFuture<Void> delete(String path, Optional<Long> version) {
            return super.delete(path, version).whenComplete((__, error) -> {
                if (path.startsWith(MigrationState.PARTICIPANTS_PATH + "/")) {
                    participantDeleted.countDown();
                }
            });
        }

        @Override
        public CompletableFuture<Void> sync(String path) {
            startedSyncs.incrementAndGet();
            return super.sync(path);
        }

        @Override
        public CompletableFuture<Optional<GetResult>> get(String path, Set<Option> opts) {
            if (!path.equals(MigrationState.MIGRATION_FLAG_PATH)) {
                return super.get(path, opts);
            }
            startedFlagReads.incrementAndGet();
            if (failFlagReads) {
                return CompletableFuture.failedFuture(new MetadataStoreException("Injected failure"));
            }
            CompletableFuture<Void> released = flagReadsReleased;
            if (!released.isDone()) {
                heldFlagReads.incrementAndGet();
            }
            return released.thenCompose(__ -> super.get(path, opts));
        }
    }

    /** Tells when its preparation waits for a write. */
    private static class Process extends DualMetadataStore {
        private final CountDownLatch waitingForWrite = new CountDownLatch(1);
        private static final Duration SHORT_TIMEOUT = Duration.ofSeconds(2);
        private volatile boolean shortTimeout;
        private volatile Duration targetStoreRetryDelay;
        private final AtomicInteger scheduledTargetStoreRetries = new AtomicInteger();

        Process(MetadataStore source) throws MetadataStoreException {
            super(source, MetadataStoreConfig.builder().build());
        }

        @Override
        void onWaitingForSourceWrites() {
            waitingForWrite.countDown();
        }

        @Override
        Duration getSourceStoreTimeout() {
            return shortTimeout ? SHORT_TIMEOUT : super.getSourceStoreTimeout();
        }

        @Override
        Duration getTargetStoreRetryDelay() {
            // The next try is being scheduled
            scheduledTargetStoreRetries.incrementAndGet();
            return targetStoreRetryDelay == null ? super.getTargetStoreRetryDelay() : targetStoreRetryDelay;
        }
    }

    /** Makes the target stores of a test. */
    public static class TargetProvider implements MetadataStoreProvider {
        private interface Factory {
            MetadataStore create() throws MetadataStoreException;
        }

        private static volatile Factory factory;

        @Override
        public String urlScheme() {
            return "missed-events-test";
        }

        @Override
        public MetadataStore create(String url, MetadataStoreConfig config, boolean enableSessionWatcher)
                throws MetadataStoreException {
            return factory.create();
        }

        /** Registers the provider until the returned resource is closed. */
        static AutoCloseable use(Factory newFactory) {
            String property = MetadataStoreFactoryImpl.METADATASTORE_PROVIDERS_PROPERTY;
            String original = System.getProperty(property);
            factory = newFactory;
            System.setProperty(property, (original == null || original.isBlank() ? "" : original + ",")
                    + TargetProvider.class.getName());
            return () -> {
                if (original == null) {
                    System.clearProperty(property);
                } else {
                    System.setProperty(property, original);
                }
            };
        }
    }

    /** Writes the phases, and waits until the store has notified its listeners of the last one. */
    private static void writePhasesAndAwaitNotifications(MetadataStore writer, TestStore notified,
                                                         List<MigrationPhase> phases, String targetUrl) {
        BlockingQueue<Notification> notifications = new LinkedBlockingQueue<>();
        Runnable cancel = notified.registerCancellableListener(notification -> {
            if (notification.getPath().equals(MigrationState.MIGRATION_FLAG_PATH)) {
                notifications.add(notification);
            }
        });
        phases.forEach(phase -> writePhase(writer, phase, targetUrl));
        Awaitility.await().until(() -> notifications.size() >= phases.size());
        cancel.run();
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
        Process process = new Process(processSource);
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
        // The process has seen the preparation, and it's waiting for the write
        assertThat(process.waitingForWrite.await(20, TimeUnit.SECONDS)).isTrue();
        assertThat(participants(coordinatorStore)).isNotEmpty();
        assertThat(migration).isNotDone();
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
        Process process = new Process(processSource);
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
        Process process = new Process(processSource);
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
        processSource.beforeRegistration = () -> writePhasesAndAwaitNotifications(rawStore, processSource, phases,
                targetUrl);
        @Cleanup
        Process process = new Process(processSource);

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
        Process process = new Process(processSource);
        BlockingQueue<SessionEvent> events = new LinkedBlockingQueue<>();
        processSource.registerCancellableSessionListener(events::add);
        List<String> before = participants(rawStore);
        assertThat(before).hasSize(1);
        long creation = creationOfParticipant(rawStore);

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
            // The node keeps its name. With a new session, it's a new node.
            assertThat(participants(rawStore)).isEqualTo(before);
            long newCreation = creationOfParticipant(rawStore);
            if (sessionExpired) {
                assertThat(newCreation).isGreaterThan(creation);
            } else {
                assertThat(newCreation).isEqualTo(creation);
            }
            creation = newCreation;
        }
        assertThat(process.getMigrationPhase()).isEqualTo(MigrationPhase.NOT_STARTED);
    }

    private static long creationOfParticipant(MetadataStore store) {
        return store.get(MigrationState.PARTICIPANTS_PATH + "/" + participants(store).get(0)).join().orElseThrow()
                .getStat().getCreationTimestamp();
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
        Process process = new Process(processSource);
        BlockingQueue<SessionEvent> events = new LinkedBlockingQueue<>();
        process.registerCancellableSessionListener(events::add);

        network.disconnect();
        Awaitility.await().until(() -> events.contains(SessionEvent.ConnectionLost));
        network.reconnect();
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> events.contains(SessionEvent.Reconnected));
        // The constructor made the first read
        Awaitility.await().until(() -> processSource.startedFlagReads.get() >= 2);

        network.disconnect();
        Awaitility.await().until(() -> events.stream().filter(SessionEvent.ConnectionLost::equals).count() == 2);
        rawStore.delete(MigrationState.MIGRATION_FLAG_PATH, Optional.empty()).join();
        writePhase(rawStore, MigrationPhase.PREPARATION, targetUrl);
        assertThat(rawStore.get(MigrationState.MIGRATION_FLAG_PATH).join().orElseThrow().getStat().getVersion())
                .isZero();
        network.reconnect();
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(participants(rawStore)).isEmpty());
        // Handling the old flag again would have added SessionReestablished
        assertThat(events).containsExactly(SessionEvent.ConnectionLost, SessionEvent.Reconnected,
                SessionEvent.ConnectionLost, SessionEvent.Reconnected, SessionEvent.SessionLost);
        assertThat(process.getMigrationPhase()).isEqualTo(MigrationPhase.PREPARATION);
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
        Process process = new Process(processSource);
        BlockingQueue<SessionEvent> events = new LinkedBlockingQueue<>();
        process.registerCancellableSessionListener(events::add);
        processSource.slowPath = newKey() + "/key";
        CompletableFuture<Stat> write = process.put(processSource.slowPath, VALUE, Optional.empty());

        writePhase(rawStore, MigrationPhase.PREPARATION, targetUrl);
        assertThat(process.waitingForWrite.await(20, TimeUnit.SECONDS)).isTrue();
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
        Process process = new Process(processSource);
        processSource.failFlagReads = true;
        writePhase(rawStore, MigrationPhase.PREPARATION, "memory:" + UUID.randomUUID());
        Awaitility.await().until(() -> processSource.startedFlagReads.get() >= 4);
        assertThat(process.getMigrationPhase()).isEqualTo(MigrationPhase.NOT_STARTED);

        if (closed) {
            process.close();
            // The delays between the reads were shorter than this
            int reads = processSource.startedFlagReads.get();
            Awaitility.await().during(Duration.ofSeconds(3)).atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    assertThat(processSource.startedFlagReads).hasValue(reads));
            assertThat(participants(rawStore)).isEmpty();
        } else {
            processSource.failFlagReads = false;
            Awaitility.await().untilAsserted(() ->
                    assertThat(process.getMigrationPhase()).isEqualTo(MigrationPhase.PREPARATION));
            Awaitility.await().untilAsserted(() -> assertThat(participants(rawStore)).isEmpty());
        }
    }

    /** The process listens already, but it isn't registered yet, and has to acknowledge the preparation later. */
    @Test
    public void testPreparationBeforeTheRegistration() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        processSource.afterListening = () -> writePhasesAndAwaitNotifications(rawStore, processSource,
                List.of(MigrationPhase.PREPARATION), "memory:" + UUID.randomUUID());
        @Cleanup
        Process process = new Process(processSource);
        assertThat(process.getMigrationPhase()).isEqualTo(MigrationPhase.PREPARATION);
        Awaitility.await().untilAsserted(() -> assertThat(participants(rawStore)).isEmpty());
    }

    /** The requests that arrive during a check wait for its end, and result in one more check. */
    @Test
    public void testOneCheckAtATime() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        @Cleanup
        Process process = new Process(processSource);
        BlockingQueue<SessionEvent> events = new LinkedBlockingQueue<>();
        processSource.registerCancellableSessionListener(events::add);
        assertThat(processSource.startedFlagReads).hasValue(1);

        // A failing check is waiting for its next try when the requests arrive
        processSource.failFlagReads = true;
        processSource.receivedSessionEvent(SessionEvent.Reconnected);
        Awaitility.await().until(() -> processSource.startedFlagReads.get() >= 3);
        CompletableFuture<Void> release = new CompletableFuture<>();
        processSource.flagReadsReleased = release;
        processSource.failFlagReads = false;
        processSource.receivedSessionEvent(SessionEvent.Reconnected);
        // This read is held
        Awaitility.await().until(() -> processSource.heldFlagReads.get() == 1);
        int started = processSource.startedFlagReads.get();
        events.clear();
        for (int i = 0; i < 10; i++) {
            processSource.receivedSessionEvent(SessionEvent.Reconnected);
        }
        Awaitility.await().until(() -> events.size() == 10);
        assertThat(processSource.startedFlagReads).hasValue(started);

        release.complete(null);
        Awaitility.await().until(() -> processSource.startedFlagReads.get() > started);
        Awaitility.await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(processSource.startedFlagReads).hasValue(started + 1));
    }

    /** A read that never ends doesn't prevent the later ones. */
    @Test
    public void testReadWithoutAnAnswer() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        @Cleanup
        Process process = new Process(processSource);
        process.shortTimeout = true;
        processSource.flagReadsReleased = new CompletableFuture<>();
        writePhase(rawStore, MigrationPhase.PREPARATION, "memory:" + UUID.randomUUID());
        Awaitility.await().until(() -> processSource.heldFlagReads.get() == 1);
        processSource.flagReadsReleased = CompletableFuture.completedFuture(null);
        Awaitility.await().untilAsserted(() -> assertThat(participants(rawStore)).isEmpty());
    }

    /** A process whose start fails must not leave a participant, which every migration would wait for. */
    @Test
    public void testNoParticipantAfterFailedStart() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);
        rawStore.put(MigrationState.MIGRATION_FLAG_PATH, "invalid".getBytes(StandardCharsets.UTF_8),
                Optional.empty()).join();
        assertThatThrownBy(() -> MetadataStoreFactory.create(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build())).isInstanceOf(MetadataStoreException.class);
        // It was registered
        assertThat(rawStore.exists(MigrationState.PARTICIPANTS_PATH).join()).isTrue();
        assertThat(participants(rawStore)).isEmpty();
    }

    /** The process finds the completed migration, and the target store isn't available at first. */
    @Test
    public void testTargetStoreUnavailableAfterCompletion() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        @Cleanup
        Process process = new Process(processSource);
        AtomicInteger tries = new AtomicInteger();
        LocalMemoryMetadataStore target = new LocalMemoryMetadataStore("memory:local",
                MetadataStoreConfig.builder().build());
        @Cleanup
        AutoCloseable provider = TargetProvider.use(() -> {
            if (tries.incrementAndGet() < 3) {
                throw new MetadataStoreException("Injected failure");
            }
            return target;
        });
        writePhase(processSource, MigrationPhase.COMPLETED, "missed-events-test:target");
        Awaitility.await().until(() -> process.targetStore == target);
        process.put("/key", VALUE, Optional.empty()).join();
        assertThat(target.get("/key").join()).isPresent();
        assertThat(tries).hasValue(3);
    }

    /** The process is closed while the target store is being created. */
    @Test
    public void testTargetStoreCreatedAfterClose() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        @Cleanup
        Process process = new Process(processSource);
        CountDownLatch creating = new CountDownLatch(1);
        CompletableFuture<Void> release = new CompletableFuture<>();
        CountDownLatch targetClosed = new CountDownLatch(1);
        LocalMemoryMetadataStore target = new LocalMemoryMetadataStore("memory:local",
                MetadataStoreConfig.builder().build()) {
            @Override
            public void close() throws Exception {
                super.close();
                targetClosed.countDown();
            }
        };
        @Cleanup
        AutoCloseable provider = TargetProvider.use(() -> {
            creating.countDown();
            release.join();
            return target;
        });
        writePhase(processSource, MigrationPhase.COMPLETED, "missed-events-test:target");
        assertThat(creating.await(20, TimeUnit.SECONDS)).isTrue();
        process.close();
        assertThat(targetClosed.getCount()).isOne();
        release.complete(null);
        assertThat(targetClosed.await(20, TimeUnit.SECONDS)).isTrue();
    }

    /** A creation of the participant that takes too long must not bring it back after the acknowledgement. */
    @Test
    public void testRegistrationThatEndsAfterThePreparation() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        @Cleanup
        Process process = new Process(processSource);
        process.shortTimeout = true;
        CompletableFuture<Void> release = new CompletableFuture<>();
        processSource.registrationReleased = release;
        rawStore.delete(MigrationState.PARTICIPANTS_PATH + "/" + participants(rawStore).get(0), Optional.empty())
                .join();
        // Each check gives up waiting for the same creation, and reads the phase nevertheless
        int reads = processSource.startedFlagReads.get();
        processSource.receivedSessionEvent(SessionEvent.Reconnected);
        Awaitility.await().until(() -> processSource.startedFlagReads.get() >= reads + 2);
        writePhase(rawStore, MigrationPhase.PREPARATION, "memory:" + UUID.randomUUID());
        Awaitility.await().until(() -> process.getMigrationPhase() == MigrationPhase.PREPARATION);
        assertThat(processSource.heldRegistrations).hasValue(1);
        // An acknowledgement that doesn't wait for the creation has ended after this
        boolean deletedTooEarly = processSource.participantDeleted.await(2, TimeUnit.SECONDS);

        release.complete(null);
        processSource.lastRegistration.join();
        Awaitility.await().untilAsserted(() -> assertThat(participants(rawStore)).isEmpty());
        assertThat(deletedTooEarly).isFalse();
    }

    /** The migration fails while the process connects to the target store after its completion. */
    @Test
    public void testFailureDuringTheConnectionToTheTargetStore() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        @Cleanup
        Process process = new Process(processSource);
        String key = newKey();
        processSource.put(key, "1".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        LocalMemoryMetadataStore target = new LocalMemoryMetadataStore("memory:local",
                MetadataStoreConfig.builder().build());
        target.put(key, "2".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        MetadataCache<Integer> cache = process.getMetadataCache(Integer.class);
        CountDownLatch announced = new CountDownLatch(1);
        process.registerCancellableSessionListener(event -> {
            if (event == SessionEvent.SessionReestablished) {
                announced.countDown();
            }
        });
        @Cleanup
        AutoCloseable provider = TargetProvider.use(() -> {
            writePhase(processSource, MigrationPhase.FAILED, "missed-events-test:target");
            Awaitility.await().until(() -> process.getMigrationPhase() == MigrationPhase.FAILED);
            return target;
        });
        writePhase(processSource, MigrationPhase.COMPLETED, "missed-events-test:target");
        assertThat(announced.await(20, TimeUnit.SECONDS)).isTrue();
        assertThat(cache.get(key).join()).contains(1);
    }

    /** The migration fails before the process tries again to connect to the target store. */
    @Test
    public void testFailureBeforeTheNextConnectionToTheTargetStore() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        @Cleanup
        Process process = new Process(processSource);
        process.targetStoreRetryDelay = Duration.ofSeconds(3);
        AtomicInteger tries = new AtomicInteger();
        @Cleanup
        AutoCloseable provider = TargetProvider.use(() -> {
            tries.incrementAndGet();
            throw new MetadataStoreException("Injected failure");
        });
        writePhase(processSource, MigrationPhase.COMPLETED, "missed-events-test:target");
        Awaitility.await().until(() -> process.scheduledTargetStoreRetries.get() == 1);
        writePhase(processSource, MigrationPhase.FAILED, "missed-events-test:target");
        Awaitility.await().until(() -> process.getMigrationPhase() == MigrationPhase.FAILED);
        // Longer than the delay
        Awaitility.await().during(Duration.ofSeconds(5)).atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(tries).hasValue(1));
    }

    /** The switch to the target store is announced once, also when the last phase is written again. */
    @Test
    public void testLastPhaseWrittenTwice() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        @Cleanup
        Process process = new Process(processSource);
        AtomicInteger announcements = new AtomicInteger();
        process.registerCancellableSessionListener(event -> {
            if (event == SessionEvent.SessionReestablished) {
                announcements.incrementAndGet();
            }
        });
        String targetUrl = "memory:" + UUID.randomUUID();
        writePhase(processSource, MigrationPhase.COMPLETED, targetUrl);
        Awaitility.await().until(() -> announcements.get() == 1);
        int reads = processSource.startedFlagReads.get();
        writePhase(processSource, MigrationPhase.COMPLETED, targetUrl);
        Awaitility.await().until(() -> processSource.startedFlagReads.get() > reads);
        Awaitility.await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(announcements).hasValue(1));
    }

    /** Closing the process ends a check that waits for a read, also when the next try would only follow much later. */
    @Test
    public void testCloseDuringARead() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        @Cleanup
        Process process = new Process(processSource);
        // Each request ends the wait for the next try, and the following wait is longer
        processSource.failFlagReads = true;
        for (int i = 0; i < 12; i++) {
            int reads = processSource.startedFlagReads.get();
            processSource.receivedSessionEvent(SessionEvent.Reconnected);
            Awaitility.await().until(() -> processSource.startedFlagReads.get() > reads);
        }
        processSource.flagReadsReleased = new CompletableFuture<>();
        processSource.failFlagReads = false;
        processSource.receivedSessionEvent(SessionEvent.Reconnected);
        Awaitility.await().until(() -> processSource.heldFlagReads.get() == 1);

        process.close();
        assertThat(process.migrationStateChecker.isAlive()).isFalse();
    }

    /** Closing the process during the registration doesn't start new requests to the source store. */
    @Test
    public void testCloseDuringTheRegistration() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        TestStore processSource = new TestStore(zkServer.getConnectionString());
        @Cleanup
        Process process = new Process(processSource);
        processSource.registrationReleased = new CompletableFuture<>();
        processSource.delete(MigrationState.PARTICIPANTS_PATH + "/" + participants(processSource).get(0),
                Optional.empty()).join();
        processSource.receivedSessionEvent(SessionEvent.Reconnected);
        Awaitility.await().until(() -> processSource.heldRegistrations.get() == 1);
        int syncs = processSource.startedSyncs.get();

        process.close();
        assertThat(process.migrationStateChecker.isAlive()).isFalse();
        assertThat(processSource.startedSyncs).hasValue(syncs);
    }

    /** The session expires while the participant is being created. The creation ends in the new session. */
    @Test
    public void testSessionExpiresDuringTheRegistration() throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);
        @Cleanup
        Network network = new Network(zkServer);
        TestStore processSource = new TestStore(network.url());
        @Cleanup
        Process process = new Process(processSource);
        String participant = MigrationState.PARTICIPANTS_PATH + "/" + participants(rawStore).get(0);
        rawStore.delete(participant, Optional.empty()).join();
        CountDownLatch creating = new CountDownLatch(1);
        processSource.beforeRegistration = () -> {
            processSource.beforeRegistration = null;
            try {
                network.disconnect();
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
            creating.countDown();
        };
        processSource.receivedSessionEvent(SessionEvent.Reconnected);
        assertThat(creating.await(20, TimeUnit.SECONDS)).isTrue();
        zkServer.expireSession(processSource.getZkSessionId());
        network.reconnect();
        Awaitility.await().atMost(Duration.ofSeconds(60)).ignoreExceptions().untilAsserted(() ->
                assertThat(processSource.get(participant, Set.of()).get(5, TimeUnit.SECONDS).orElseThrow().getStat()
                        .isCreatedBySelf()).isTrue());
        // The later checks work again
        writePhase(rawStore, MigrationPhase.PREPARATION, "memory:" + UUID.randomUUID());
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(participants(rawStore)).isEmpty());
    }

    @DataProvider
    public Object[][] endOfMigration() {
        return new Object[][]{{MigrationPhase.COMPLETED}, {MigrationPhase.FAILED}};
    }

    /** A listener that throws doesn't keep an announced event from the other one, or stop the acknowledgement. */
    @Test(dataProvider = "endOfMigration")
    public void testSessionListenerThrows(MigrationPhase lastPhase) throws Exception {
        @Cleanup
        TestZKServer zkServer = new TestZKServer();
        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zkServer.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);
        @Cleanup
        Process process = new Process(new TestStore(zkServer.getConnectionString()));
        Map<SessionEvent, AtomicInteger> calls = new ConcurrentHashMap<>();
        // The order of the listeners isn't defined, so the first one that is called throws
        for (int i = 0; i < 2; i++) {
            process.registerCancellableSessionListener(event -> {
                if (calls.computeIfAbsent(event, __ -> new AtomicInteger()).incrementAndGet() == 1) {
                    throw new IllegalStateException("Injected failure");
                }
            });
        }
        String targetUrl = "memory:" + UUID.randomUUID();
        writePhase(rawStore, MigrationPhase.PREPARATION, targetUrl);
        Awaitility.await().untilAsserted(() -> assertThat(participants(rawStore)).isEmpty());
        assertThat(calls.get(SessionEvent.SessionLost)).hasValue(2);

        writePhase(rawStore, lastPhase, targetUrl);
        Awaitility.await().untilAsserted(() ->
                assertThat(calls.get(SessionEvent.SessionReestablished)).isNotNull().hasValue(2));
    }
}
