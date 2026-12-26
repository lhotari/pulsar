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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import io.oxia.testcontainers.OxiaContainer;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.meta.zk.ZKMetadataClientDriver;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.admin.v2.MetadataMigration;
import org.apache.pulsar.broker.storage.BookkeeperManagedLedgerStorageClass;
import org.apache.pulsar.broker.storage.ManagedLedgerStorage;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.policies.data.ErrorData;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class MetadataMigrationConcurrentStartTest {

    /** A store that answers the reads of the migration state only when two of them have arrived. */
    private static class SourceStore extends LocalMemoryMetadataStore {
        private volatile CountDownLatch pendingReads = new CountDownLatch(0);

        SourceStore() throws MetadataStoreException {
            super("memory:local", MetadataStoreConfig.builder().build());
        }

        @Override
        public CompletableFuture<Optional<GetResult>> storeGet(String path, Set<Option> opts) {
            CompletableFuture<Optional<GetResult>> result = super.storeGet(path, opts);
            if (path.equals(MigrationState.MIGRATION_FLAG_PATH) && pendingReads.getCount() > 0) {
                CountDownLatch reads = pendingReads;
                reads.countDown();
                return result.thenApplyAsync(value -> {
                    try {
                        assertThat(reads.await(30, TimeUnit.SECONDS)).isTrue();
                    } catch (InterruptedException e) {
                        throw new IllegalStateException(e);
                    }
                    return value;
                }, command -> new Thread(command).start());
            }
            return result;
        }
    }

    /** Both starts read the same state, so each of them finds that it can start. */
    @Test(timeOut = 120000)
    public void testOnlyOneOfTwoStartsSucceeds() throws Exception {
        @Cleanup
        OxiaContainer server = OxiaTestServer.start(1);
        @Cleanup
        SourceStore sourceStore = new SourceStore();
        @Cleanup
        DualMetadataStore store = new DualMetadataStore(sourceStore, MetadataStoreConfig.builder().build());
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getManagedLedgerStorage()).thenReturn(mock(ManagedLedgerStorage.class));
        when(pulsar.getLocalMetadataStore()).thenReturn(store);
        when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
        when(pulsar.getConfig()).thenReturn(new ServiceConfiguration());
        when(pulsar.getMetadataMigrationExecutor()).thenReturn(executor);
        sourceStore.pendingReads = new CountDownLatch(2);

        List<CompletableFuture<Response>> responses = Stream.generate(() ->
                start(pulsar, "oxia://" + server.getServiceAddress())).limit(2).toList();

        try {
            assertThat(responses).extracting(response -> response.get(60, TimeUnit.SECONDS).getStatus())
                    .containsExactlyInAnyOrder(204, 409);
            // It depends on how far the other start is
            Response refused = responses.stream().map(CompletableFuture::join)
                    .filter(response -> response.getStatus() == 409).findFirst().orElseThrow();
            assertThat(((ErrorData) refused.getEntity()).reason).containsAnyOf(
                    "The migration state was changed at the same time",
                    "This process is connected to the target of another migration.",
                    "The target isn't empty");
            assertThat(sourceStore.pendingReads.getCount()).isZero();
        } finally {
            // The migration goes on after the response. Let it end before the stores are closed.
            executor.shutdown();
            assertThat(executor.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(readPhase(sourceStore)).isEqualTo(MigrationPhase.COMPLETED);
    }

    @Test(timeOut = 120000)
    public void testBrokerWithOtherBookKeeperDriver() throws Exception {
        @Cleanup
        OxiaContainer server = OxiaTestServer.start(1);
        @Cleanup
        SourceStore sourceStore = new SourceStore();
        @Cleanup
        DualMetadataStore store = new DualMetadataStore(sourceStore, MetadataStoreConfig.builder().build());
        store.put("/ledgers/available/bookie", new byte[0], Optional.empty(), EnumSet.of(CreateOption.Ephemeral)).get();
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getManagedLedgerStorage()).thenReturn(mock(ManagedLedgerStorage.class));
        ServiceConfiguration conf = new ServiceConfiguration();
        BookkeeperManagedLedgerStorageClass storageClass = mock(BookkeeperManagedLedgerStorageClass.class);
        BookKeeper bookKeeper = mock(BookKeeper.class);
        when(pulsar.getManagedLedgerStorage().getDefaultStorageClass()).thenReturn(storageClass);
        when(storageClass.getBookKeeperClient()).thenReturn(bookKeeper);
        when(bookKeeper.getMetadataClientDriver()).thenReturn(new ZKMetadataClientDriver());
        when(pulsar.getLocalMetadataStore()).thenReturn(store);
        when(pulsar.getConfiguration()).thenReturn(conf);
        when(pulsar.getConfig()).thenReturn(conf);
        when(pulsar.getMetadataMigrationExecutor()).thenReturn(executor);

        assertRefused(start(pulsar, "oxia://" + server.getServiceAddress()),
                "The BookKeeper client of this broker doesn't use Pulsar's metadata driver");
        assertThat(sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).get()).isEmpty();
    }

    /** After a failure, the state has to be set back and the broker has to be restarted. */
    @Test(timeOut = 120000)
    public void testStartAfterFailure() throws Exception {
        @Cleanup
        OxiaContainer server = OxiaTestServer.start(1);
        String targetUrl = "oxia://" + server.getServiceAddress();
        @Cleanup
        SourceStore sourceStore = new SourceStore();
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getManagedLedgerStorage()).thenReturn(mock(ManagedLedgerStorage.class));
        when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
        when(pulsar.getConfig()).thenReturn(new ServiceConfiguration());
        when(pulsar.getMetadataMigrationExecutor()).thenReturn(executor);

        byte[] failedState;
        try (DualMetadataStore store = new DualMetadataStore(sourceStore, MetadataStoreConfig.builder().build())) {
            when(pulsar.getLocalMetadataStore()).thenReturn(store);
            // The broker takes part in a migration that fails
            String oldTargetUrl = "memory:" + UUID.randomUUID();
            writeState(sourceStore, new MigrationState(MigrationPhase.PREPARATION, oldTargetUrl));
            Awaitility.await().until(store::hasTargetStore);
            writeState(sourceStore, new MigrationState(MigrationPhase.FAILED, oldTargetUrl));
            assertRefused(start(pulsar, targetUrl), "The last migration failed.");

            failedState = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).get().orElseThrow().getValue();
            writeState(sourceStore, MigrationState.NOT_STARTED);
            assertRefused(start(pulsar, targetUrl), "This process is connected to the target of another migration.");
        }

        // After the restart, the broker finds the state FAILED
        @Cleanup
        SourceStore newSourceStore = new SourceStore();
        newSourceStore.put(MigrationState.MIGRATION_FLAG_PATH, failedState, Optional.empty()).get();
        @Cleanup
        DualMetadataStore newStore = new DualMetadataStore(newSourceStore, MetadataStoreConfig.builder().build());
        when(pulsar.getLocalMetadataStore()).thenReturn(newStore);
        assertRefused(start(pulsar, targetUrl), "The last migration failed.");

        writeState(newSourceStore, MigrationState.NOT_STARTED);
        assertThat(start(pulsar, targetUrl).get(60, TimeUnit.SECONDS).getStatus()).isEqualTo(204);
        executor.shutdown();
        assertThat(executor.awaitTermination(30, TimeUnit.SECONDS)).isTrue();
        assertThat(readPhase(newSourceStore)).isEqualTo(MigrationPhase.COMPLETED);
    }

    private static void assertRefused(CompletableFuture<Response> start, String reason) throws Exception {
        Response response = start.get(60, TimeUnit.SECONDS);
        assertThat(response.getStatus()).isEqualTo(409);
        assertThat(((ErrorData) response.getEntity()).reason).contains(reason);
    }

    private static MigrationPhase readPhase(SourceStore store) throws Exception {
        byte[] state = store.get(MigrationState.MIGRATION_FLAG_PATH).get().orElseThrow().getValue();
        return ObjectMapperFactory.getMapper().reader().readValue(state, MigrationState.class).getPhase();
    }

    private static void writeState(SourceStore store, MigrationState state) throws Exception {
        store.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(state), Optional.empty()).get();
    }

    private static CompletableFuture<Response> start(PulsarService pulsar, String targetUrl) {
        MetadataMigration resource = spy(new MetadataMigration());
        resource.setPulsar(pulsar);
        doNothing().when(resource).validateSuperUserAccess();
        CompletableFuture<Response> result = new CompletableFuture<>();
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        when(asyncResponse.resume(any(Object.class))).thenAnswer(invocation -> {
            Object response = invocation.getArgument(0);
            return result.complete((Response) response);
        });
        when(asyncResponse.resume(any(Throwable.class))).thenAnswer(invocation -> {
            WebApplicationException error = invocation.getArgument(0);
            return result.complete(error.getResponse());
        });
        resource.startMigration(asyncResponse, targetUrl);
        return result;
    }
}
