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
import io.oxia.testcontainers.OxiaContainer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnPaths;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.apache.pulsar.metadata.TestZKServer;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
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

    /** An earlier version reserves its ids one by one, with the same conditional update of the same record. */
    private static CompletableFuture<Long> nextIdOfEarlierVersion(TxnMetadataStore txn, long tcId) {
        return txn.reserveTxnSequence(tcId, 1).exceptionallyCompose(ex ->
                FutureUtil.unwrapCompletionException(ex) instanceof MetadataStoreException.BadVersionException
                        ? nextIdOfEarlierVersion(txn, tcId) : CompletableFuture.failedFuture(ex));
    }

    @Test(dataProvider = "stores")
    public void twoOwnersAndAnEarlierVersionNeverGetTheSameId(String name) throws Exception {
        long tcId = 1;
        @Cleanup MetadataStore store = connect(name);
        TxnIdAllocator first = allocator(store, tcId);
        TxnIdAllocator second = allocator(store, tcId);
        TxnMetadataStore earlierVersion = new TxnMetadataStore(store);

        List<CompletableFuture<Long>> requests = new ArrayList<>();
        for (int i = 0; i < 5 * TxnIdAllocator.BLOCK_SIZE; i++) {
            requests.add(first.nextId());
            requests.add(second.nextId());
            if (i % 1000 == 0) {
                requests.add(nextIdOfEarlierVersion(earlierVersion, tcId));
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
        // A broker of an earlier version, and one that is upgraded again
        assertThat(nextIdOfEarlierVersion(new TxnMetadataStore(store), tcId).get(30, TimeUnit.SECONDS))
                .isEqualTo(2000L);
        assertThat(allocator(store, tcId).nextId().get(30, TimeUnit.SECONDS)).isEqualTo(2001L);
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
