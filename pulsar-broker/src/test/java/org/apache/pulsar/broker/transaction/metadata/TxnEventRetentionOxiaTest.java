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
package org.apache.pulsar.broker.transaction.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import io.oxia.testcontainers.OxiaContainer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import lombok.Cleanup;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Tests on a 3-shard Oxia that {@link TxnMetadataStore} keeps a bounded number of the events of a participant.
 */
public class TxnEventRetentionOxiaTest {

    private static final TxnEvent EVENT = new TxnEvent("1_1", TxnState.COMMITTED);

    private OxiaContainer oxiaServer;
    private MetadataStoreExtended oxia;
    private FaultInjectionMetadataStore store;
    private TxnMetadataStore txn;
    private ExecutorService trimExecutor;

    @BeforeClass(alwaysRun = true)
    public void setup() throws Exception {
        oxiaServer = OxiaTestServer.start(3);
        oxia = MetadataStoreExtended.create("oxia://" + oxiaServer.getServiceAddress(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        store = new FaultInjectionMetadataStore(oxia);
        trimExecutor = TxnMetadataStore.newTrimExecutor(1000);
        txn = new TxnMetadataStore(store, () -> true, trimExecutor);
    }

    @AfterClass(alwaysRun = true)
    public void cleanup() throws Exception {
        if (trimExecutor != null) {
            trimExecutor.shutdownNow();
            trimExecutor = null;
        }
        if (oxia != null) {
            oxia.close();
            oxia = null;
        }
        if (oxiaServer != null) {
            oxiaServer.close();
            oxiaServer = null;
        }
    }

    /** The number of the last event at which the older ones are deleted. */
    private static long lastTrim(String parent, long events) {
        long trim = events - Math.floorMod(events - TxnMetadataStore.trimOffset(parent),
                TxnMetadataStore.EVENTS_PER_TRIM);
        assertThat(trim).isPositive();
        return trim;
    }

    @Test
    public void keepsTheLatestSegmentEvents() throws Exception {
        String segment = newSegment();
        List<String> others = List.of(segment + "0", segment + "-1", segment + "-0000000000000000005");
        for (String other : others) {
            txn.publishSegmentEvent(other, EVENT).get();
        }

        publish(2500, () -> txn.publishSegmentEvent(segment, EVENT));

        String parent = TxnPaths.segmentOutcomesParent(segment);
        awaitNumbers(parent, lastTrim(parent, 2500), 2500);
        for (String other : others) {
            assertThat(numbers(TxnPaths.segmentOutcomesParent(other))).containsExactly(1L);
        }
    }

    @Test
    public void keepsTheLatestSubscriptionEvents() throws Exception {
        String segment = newSegment();
        List<String> others = List.of("sub-a", "sub-2", "su", "sub2", "sub-0", "sub-0000000000000000005",
                "sub-00000000000000000050", "sub:");
        for (String other : others) {
            txn.publishSubscriptionEvent(segment, other, EVENT).get();
        }

        publish(1500, () -> txn.publishSubscriptionEvent(segment, "sub", EVENT));

        String parent = TxnPaths.subscriptionOutcomesParent(segment, "sub");
        awaitNumbers(parent, lastTrim(parent, 1500), 1500);
        for (String other : others) {
            assertThat(numbers(TxnPaths.subscriptionOutcomesParent(segment, other))).containsExactly(1L);
        }

        // A participant that connects now gets the latest event, and the following ones
        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        @Cleanup
        AutoCloseable subscription = txn.subscribeSubscriptionEvents(segment, "sub", received::add);
        assertThat(received.poll(10, TimeUnit.SECONDS)).isEqualTo(parent + "-" + TxnPaths.longKey(1500));
        txn.publishSubscriptionEvent(segment, "sub", EVENT).get();
        assertThat(received.poll(10, TimeUnit.SECONDS)).isEqualTo(parent + "-" + TxnPaths.longKey(1501));
    }

    @Test
    public void aFailedTrimIsLeftToTheNext() throws Exception {
        String segment = newSegment();
        String parent = TxnPaths.segmentOutcomesParent(segment);
        AtomicBoolean failed = new AtomicBoolean();
        store.failConditional(new MetadataStoreException("injected"), (op, path) ->
                op == FaultInjectionMetadataStore.OperationType.DELETE && path.equals(parent)
                        && failed.compareAndSet(false, true));

        publish(1000, () -> txn.publishSegmentEvent(segment, EVENT));
        // The trim is started after the event is published
        Awaitility.await().untilTrue(failed);
        assertThat(numbers(parent)).hasSize(1000);

        publish(1000, () -> txn.publishSegmentEvent(segment, EVENT));
        awaitNumbers(parent, lastTrim(parent, 2000), 2000);
    }

    /** There, a record of another participant can be between two of this one. */
    @Test
    public void keepsAllOnTheEventPaths() throws Exception {
        String segment = newSegment();
        List<String> deletes = new CopyOnWriteArrayList<>();
        store.failConditional(new MetadataStoreException("injected"), (op, path) -> {
            if (op == FaultInjectionMetadataStore.OperationType.DELETE) {
                deletes.add(path);
            }
            return false;
        });
        TxnMetadataStore oldWriter = new TxnMetadataStore(store, () -> false, trimExecutor);

        publish(1000, () -> oldWriter.publishSegmentEvent(segment, EVENT));
        publish(1000, () -> oldWriter.publishSubscriptionEvent(segment, "sub", EVENT));

        assertThat(numbers(TxnPaths.segmentEventsParent(segment))).hasSize(1000);
        assertThat(numbers(TxnPaths.subscriptionEventsParent(segment, "sub"))).hasSize(1000);
        assertThat(deletes).noneMatch(path -> path.contains(TxnPaths.segmentKey(segment)));
    }

    @Test
    public void participantsTrimAtDifferentNumbers() {
        String segment = newSegment();
        assertThat(IntStream.range(0, 1000).mapToObj(i -> TxnPaths.subscriptionOutcomesParent(segment, "sub-" + i))
                .map(TxnMetadataStore::trimOffset).distinct().count()).isGreaterThan(300);
    }

    private static String newSegment() {
        return "segment://public/default/topic-" + System.nanoTime() + "/0000-ffff-0";
    }

    private static void publish(int count, Supplier<CompletableFuture<Stat>> publish) {
        IntStream.range(0, count).mapToObj(i -> publish.get()).toList().forEach(CompletableFuture::join);
    }

    private void awaitNumbers(String parent, long first, long last) {
        Awaitility.await().untilAsserted(() -> assertThat(numbers(parent))
                .hasSize((int) (last - first + 1)).startsWith(first).endsWith(last));
    }

    /** The numbers of the events of one participant. */
    private List<Long> numbers(String parent) throws Exception {
        List<GetResult> results = new ArrayList<>();
        store.scanChildren(parent.substring(0, parent.lastIndexOf('/')), ScanConsumer.collectInto(results)).get();
        return results.stream().map(r -> r.getStat().getPath())
                .filter(path -> path.length() == parent.length() + 21 && path.startsWith(parent + "-"))
                .map(TxnPaths::sequenceOfPath).sorted().toList();
    }
}
