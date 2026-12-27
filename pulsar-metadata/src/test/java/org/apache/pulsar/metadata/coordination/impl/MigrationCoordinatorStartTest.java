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
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.oxia.client.api.AsyncOxiaClient;
import io.oxia.client.api.OxiaClientBuilder;
import io.oxia.testcontainers.OxiaContainer;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.coordination.impl.MigrationCoordinator.MigrationRefusedException;
import org.apache.pulsar.metadata.coordination.impl.MigrationCoordinator.MigrationStartTimeoutException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Which migrations start: the target has to be empty, and only one start can succeed.
 */
public class MigrationCoordinatorStartTest {

    private MetadataStore sourceStore;

    @BeforeMethod
    public void setup() throws Exception {
        sourceStore = MetadataStoreFactory.create("memory:" + UUID.randomUUID(),
                MetadataStoreConfig.builder().build());
        sourceStore.put("/source/node", new byte[]{1}, Optional.empty()).get();
        sourceStore.put("/source/other", new byte[]{1}, Optional.empty()).get();
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        if (sourceStore != null) {
            sourceStore.close();
            sourceStore = null;
        }
    }

    @DataProvider
    public Object[][] nonEmptyTargets() {
        // The keys in the target, and the one that the message names. If it's null, that depends on the shards.
        List<String> orphan = List.of("/a/b/c");
        List<String> foreignKeyFirst = List.of("!a/b/c", "/a/b");
        return new Object[][]{
                {1, List.of("/a", "/a/b"), "/a"}, {4, List.of("/a", "/a/b"), "/a"},
                {1, orphan, "/a/b/c"}, {4, orphan, "/a/b/c"},
                {1, foreignKeyFirst, "!a/b/c"}, {4, foreignKeyFirst, null}};
    }

    @Test(dataProvider = "nonEmptyTargets")
    public void testTargetIsNotEmpty(int shards, List<String> keys, String namedKey) throws Exception {
        @Cleanup
        OxiaContainer server = OxiaTestServer.start(shards);
        @Cleanup
        AsyncOxiaClient client = client(server);
        for (String key : keys) {
            client.put(key, new byte[]{1}).get();
        }
        Optional<GetResult> before = writeState(MigrationPhase.NOT_STARTED);
        AtomicInteger started = new AtomicInteger();

        @Cleanup
        MigrationCoordinator coordinator = coordinator(client(server));
        assertThatThrownBy(() -> coordinator.startMigration(started::incrementAndGet))
                .isInstanceOf(MigrationRefusedException.class)
                .hasMessageContaining("it contains for example " + (namedKey != null ? namedKey : ""));

        assertThat(readState().orElseThrow().getStat()).isEqualTo(before.orElseThrow().getStat());
        assertThat(started).hasValue(0);
        assertThat(client.list("", "").get()).containsExactlyInAnyOrderElementsOf(keys);
    }

    @DataProvider
    public Object[][] shards() {
        return new Object[][]{{1}, {4}};
    }

    /** Keys with at most one slash that aren't from Pulsar can't collide with its nodes, and don't count. */
    @Test(dataProvider = "shards")
    public void testTargetIsEmpty(int shards) throws Exception {
        for (List<String> foreignKeys : List.of(List.<String>of(), List.of("x", "a/b"))) {
            @Cleanup
            OxiaContainer server = OxiaTestServer.start(shards);
            @Cleanup
            AsyncOxiaClient client = client(server);
            for (String key : foreignKeys) {
                client.put(key, new byte[]{1}).get();
            }
            writeState(MigrationPhase.NOT_STARTED);
            AtomicInteger started = new AtomicInteger();

            @Cleanup
            MigrationCoordinator coordinator = coordinator(client(server));
            coordinator.startMigration(() -> {
                assertThat(readPhase()).isEqualTo(MigrationPhase.PREPARATION);
                started.incrementAndGet();
            });

            assertThat(started).hasValue(1);
            assertThat(readPhase()).isEqualTo(MigrationPhase.COMPLETED);
            assertThat(client.get("/source/node").get()).isNotNull();
        }
    }

    /**
     * The first attempt finds an empty target. Before it writes its state, a second one starts, writes to the target
     * and fails. The first one must not go on then, although a migration can start in that state.
     */
    @Test
    public void testAnotherAttemptDuringTheCheckOfTheTarget() throws Exception {
        CompletableFuture<io.oxia.client.api.GetResult> lookup = new CompletableFuture<>();
        AsyncOxiaClient firstClient = mock(AsyncOxiaClient.class);
        when(firstClient.get(any(), any())).thenReturn(lookup);
        @Cleanup
        MigrationCoordinator first = coordinator(firstClient);
        AtomicInteger started = new AtomicInteger();
        CompletableFuture<Void> firstResult = CompletableFuture.runAsync(() -> {
            try {
                first.startMigration(started::incrementAndGet);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        verify(firstClient, timeout(10_000)).get(any(), any());

        Optional<GetResult> stateOfSecond;
        try {
            AsyncOxiaClient secondClient = mock(AsyncOxiaClient.class);
            when(secondClient.get(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
            // One node is copied to the target before the migration fails
            when(secondClient.put(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null))
                    .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("copy failed")));
            @Cleanup
            MigrationCoordinator second = coordinator(secondClient);
            assertThatThrownBy(second::startMigration).hasStackTraceContaining("copy failed");
            verify(secondClient, atLeast(2)).put(any(), any(), any());
            stateOfSecond = readState();
            assertThat(readPhase()).isEqualTo(MigrationPhase.FAILED);
        } finally {
            lookup.complete(null);
        }

        assertThatThrownBy(firstResult::join).hasRootCauseInstanceOf(MigrationRefusedException.class);
        assertThat(started).hasValue(0);
        assertThat(readState().orElseThrow().getStat()).isEqualTo(stateOfSecond.orElseThrow().getStat());
    }

    @Test
    public void testLookupInTheTargetFails() throws Exception {
        AsyncOxiaClient client = mock(AsyncOxiaClient.class);
        when(client.get(any(), any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("lookup failed")));
        @Cleanup
        MigrationCoordinator coordinator = coordinator(client);

        assertThatThrownBy(coordinator::startMigration).hasStackTraceContaining("lookup failed")
                .isNotInstanceOf(MigrationRefusedException.class);

        assertThat(readState()).isEmpty();
    }

    /** The lookup is answered after the deadline, so that the migration must not start any more. */
    @Test
    public void testStartTimeout() throws Exception {
        AsyncOxiaClient client = mock(AsyncOxiaClient.class);
        CompletableFuture<io.oxia.client.api.GetResult> lookup = new CompletableFuture<>();
        when(client.get(any(), any())).thenReturn(lookup);
        @Cleanup
        MigrationCoordinator coordinator = coordinator(client, Duration.ofMillis(500));

        assertThatThrownBy(coordinator::startMigration).isInstanceOf(MigrationStartTimeoutException.class);
        verify(client).get(any(), any());
        lookup.complete(null);
        assertThatThrownBy(coordinator::startMigration).isInstanceOf(MigrationStartTimeoutException.class);

        assertThat(readState()).isEmpty();
    }

    /** The client would try to connect forever, and the migration would start as soon as it succeeds. */
    @Test(timeOut = 60000)
    public void testTargetDoesNotAnswer() throws Exception {
        try (ServerSocket silentServer = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            silentServer.setSoTimeout(10_000);
            CompletableFuture<Socket> connection = CompletableFuture.supplyAsync(() -> {
                try {
                    return silentServer.accept();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });

            assertThatThrownBy(() -> MigrationCoordinator.withStartTimeout(sourceStore,
                    "oxia://localhost:" + silentServer.getLocalPort(), Duration.ofSeconds(2)))
                    .isInstanceOf(MigrationStartTimeoutException.class);

            // The client closes its connection, and doesn't open another one
            try (Socket socket = connection.join()) {
                socket.setSoTimeout(10_000);
                assertThat(socket.getInputStream().readAllBytes()).isNotNull();
            }
            silentServer.setSoTimeout(3_000);
            assertThatThrownBy(silentServer::accept).isInstanceOf(SocketTimeoutException.class);
        }
    }

    private static AsyncOxiaClient client(OxiaContainer server) throws Exception {
        return OxiaClientBuilder.create(server.getServiceAddress()).asyncClient().get();
    }

    private MigrationCoordinator coordinator(AsyncOxiaClient client) throws Exception {
        return coordinator(client, Duration.ofSeconds(30));
    }

    private MigrationCoordinator coordinator(AsyncOxiaClient client, Duration startTimeout) throws Exception {
        return new MigrationCoordinator(sourceStore, "oxia://localhost:6648", Duration.ofSeconds(1), startTimeout,
                client);
    }

    private Optional<GetResult> writeState(MigrationPhase phase) throws Exception {
        sourceStore.put(MigrationState.MIGRATION_FLAG_PATH, ObjectMapperFactory.getMapper().writer()
                .writeValueAsBytes(new MigrationState(phase, null)), Optional.empty()).get();
        return readState();
    }

    private Optional<GetResult> readState() {
        return sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
    }

    private MigrationPhase readPhase() {
        try {
            return ObjectMapperFactory.getMapper().reader()
                    .readValue(readState().orElseThrow().getValue(), MigrationState.class).getPhase();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
