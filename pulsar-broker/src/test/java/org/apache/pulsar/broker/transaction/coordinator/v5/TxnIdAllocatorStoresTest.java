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
package org.apache.pulsar.broker.transaction.coordinator.v5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import io.oxia.testcontainers.OxiaContainer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Cleanup;
import org.apache.pulsar.broker.transaction.metadata.TcSequence;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnPaths;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.apache.pulsar.metadata.TestZKServer;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Runs {@link TxnIdAllocator} on the counter of {@link TxnMetadataStore} in the metadata stores that brokers use.
 */
public class TxnIdAllocatorStoresTest {

    private TestZKServer zkServer;
    private OxiaContainer oxiaServer;

    @BeforeClass(alwaysRun = true)
    public void setup() throws Exception {
        zkServer = new TestZKServer();
        oxiaServer = OxiaTestServer.start(3);
    }

    @AfterClass(alwaysRun = true)
    public void cleanup() throws Exception {
        if (zkServer != null) {
            zkServer.close();
            zkServer = null;
        }
        if (oxiaServer != null) {
            oxiaServer.close();
            oxiaServer = null;
        }
    }

    /** The stores, each with a partition of its own per test. */
    @DataProvider
    public Object[] stores() {
        return new Object[] {"memory", "zookeeper", "oxia"};
    }

    private MetadataStore connect(String name) throws Exception {
        String url = switch (name) {
            case "zookeeper" -> "zk:" + zkServer.getConnectionString();
            case "oxia" -> "oxia://" + oxiaServer.getServiceAddress();
            default -> "memory:txn-id-allocator";
        };
        return MetadataStoreFactory.create(url, MetadataStoreConfig.builder().fsyncEnable(false).build());
    }

    private static TxnIdAllocator allocator(MetadataStore store, long tcId) {
        TxnMetadataStore txn = new TxnMetadataStore(store);
        return new TxnIdAllocator(() -> txn.reserveTxnSequence(tcId, TxnIdAllocator.BLOCK_SIZE),
                Duration.ofSeconds(30));
    }

    /** The allocation of brokers without blocks, as it was in {@link TxnMetadataStore}. */
    private static CompletableFuture<Long> nextTxnSequenceWithoutBlocks(MetadataStore store, long tcId) {
        String path = TxnPaths.tcSequencePath(tcId);
        return store.get(path).thenCompose(opt -> {
            long current = opt.map(gr -> TxnMetadataStore.fromJson(gr.getValue(), TcSequence.class).next() - 1)
                    .orElse(-1L);
            long assigned = current + 1;
            TcSequence updated = new TcSequence(assigned + 1);
            Optional<Long> expectedVersion = opt.map(gr -> gr.getStat().getVersion())
                    .map(Optional::of).orElse(Optional.of(-1L));
            return store.put(path, TxnMetadataStore.toJson(updated), expectedVersion, Set.of())
                    .thenApply(stat -> assigned)
                    .exceptionallyCompose(ex -> {
                        Throwable cause = ex instanceof CompletionException && ex.getCause() != null
                                ? ex.getCause() : ex;
                        if (cause instanceof MetadataStoreException.BadVersionException) {
                            // Concurrent write — retry.
                            return nextTxnSequenceWithoutBlocks(store, tcId);
                        }
                        return FutureUtil.failedFuture(cause);
                    });
        });
    }

    @Test(dataProvider = "stores")
    public void twoOwnersAndABrokerWithoutBlocksNeverGetTheSameId(String name) throws Exception {
        long tcId = 1;
        @Cleanup MetadataStore store = connect(name);
        TxnIdAllocator first = allocator(store, tcId);
        TxnIdAllocator second = allocator(store, tcId);

        List<CompletableFuture<Long>> requests = new ArrayList<>();
        for (int i = 0; i < 5 * TxnIdAllocator.BLOCK_SIZE; i++) {
            requests.add(first.nextId());
            requests.add(second.nextId());
            if (i % 100 == 0) {
                requests.add(nextTxnSequenceWithoutBlocks(store, tcId));
            }
        }
        FutureUtil.waitForAll(requests).get(60, TimeUnit.SECONDS);
        assertThat(new HashSet<>(requests.stream().map(CompletableFuture::join).toList())).hasSize(requests.size());
    }

    @Test(dataProvider = "stores")
    public void laterOwnersContinueAfterTheReservedBlock(String name) throws Exception {
        long tcId = 2;
        @Cleanup MetadataStore store = connect(name);
        assertThat(allocator(store, tcId).nextId().get(30, TimeUnit.SECONDS)).isZero();
        assertThat(allocator(store, tcId).nextId().get(30, TimeUnit.SECONDS)).isEqualTo(1000L);
        // A broker without blocks, and one that is upgraded again
        assertThat(nextTxnSequenceWithoutBlocks(store, tcId).get(30, TimeUnit.SECONDS))
                .isEqualTo(2000L);
        assertThat(allocator(store, tcId).nextId().get(30, TimeUnit.SECONDS)).isEqualTo(2001L);
    }

    /** The write of a reservation is stored, but its answer is lost: its block is never handed out. */
    @Test(dataProvider = "stores")
    public void blockWhoseWriteHasNoAnswerIsLost(String name) throws Exception {
        long tcId = 4;
        String path = TxnPaths.tcSequencePath(tcId);
        @Cleanup MetadataStore store = connect(name);
        MetadataStore losesFirstAnswer = mock(MetadataStore.class, delegatesTo(store));
        AtomicBoolean lost = new AtomicBoolean();
        doAnswer(invocation -> {
            CompletableFuture<Stat> put = store.put(path, invocation.getArgument(1), invocation.getArgument(2),
                    invocation.<Set<Option>>getArgument(3));
            return lost.compareAndSet(false, true)
                    ? put.thenCompose(stat -> CompletableFuture.failedFuture(new MetadataStoreException("lost answer")))
                    : put;
        }).when(losesFirstAnswer).put(eq(path), any(), any(), any());

        TxnIdAllocator allocator = allocator(losesFirstAnswer, tcId);
        assertThatThrownBy(() -> allocator.nextId().get(30, TimeUnit.SECONDS)).hasMessageContaining("lost answer");
        assertThat(TxnMetadataStore.fromJson(store.get(path).get(30, TimeUnit.SECONDS).orElseThrow().getValue(),
                TcSequence.class).next()).as("the write was stored").isEqualTo(1000L);
        assertThat(allocator.nextId().get(30, TimeUnit.SECONDS)).isEqualTo(1000L);
        assertThat(allocator(store, tcId).nextId().get(30, TimeUnit.SECONDS)).isEqualTo(2000L);
    }

    @Test(dataProvider = "stores")
    public void invalidReservationsAreRejected(String name) throws Exception {
        long tcId = 3;
        @Cleanup MetadataStore store = connect(name);
        TxnMetadataStore txn = new TxnMetadataStore(store);
        assertThatThrownBy(() -> txn.reserveTxnSequence(tcId, 0).get(30, TimeUnit.SECONDS))
                .hasCauseInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> txn.reserveTxnSequence(tcId, -1).get(30, TimeUnit.SECONDS))
                .hasCauseInstanceOf(IllegalArgumentException.class);
        for (long next : new long[] {-1, Long.MAX_VALUE - 999}) {
            byte[] counter = ("{\"next\":" + next + "}").getBytes(StandardCharsets.UTF_8);
            store.put(TxnPaths.tcSequencePath(tcId), counter, Optional.empty()).get(30, TimeUnit.SECONDS);
            assertThatThrownBy(() -> txn.reserveTxnSequence(tcId, 1000).get(30, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(MetadataStoreException.class).hasMessageContaining("Can't reserve");
            assertThat(store.get(TxnPaths.tcSequencePath(tcId)).get(30, TimeUnit.SECONDS).orElseThrow().getValue())
                    .isEqualTo(counter);
        }
    }
}
