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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.Stat;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Tests when {@link TxnMetadataStore} deletes the old events of a participant, and on which thread.
 */
@Test(groups = "broker")
public class TxnEventTrimTest {

    private static final TxnEvent EVENT = new TxnEvent("1_1", TxnState.COMMITTED);

    private record Delete(String parent, long endExclusive, Thread thread, CompletableFuture<Void> done) {}

    private final BlockingQueue<Delete> deletes = new LinkedBlockingQueue<>();
    private MetadataStore store;
    private ExecutorService trimExecutor;

    @BeforeMethod
    public void setup() {
        deletes.clear();
        store = mock(MetadataStore.class);
        // The number of each event is one at which the older ones are deleted
        when(store.put(anyString(), any(), any(), any())).thenAnswer(invocation ->
                CompletableFuture.completedFuture(statOfTrimmingEvent(invocation.getArgument(0))));
        when(store.deleteSequenceRange(anyString(), anyLong(), anyLong(), any())).thenAnswer(invocation -> {
            CompletableFuture<Void> done = new CompletableFuture<>();
            deletes.add(new Delete(invocation.getArgument(0), invocation.getArgument(2), Thread.currentThread(), done));
            return done;
        });
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() {
        if (trimExecutor != null) {
            trimExecutor.shutdownNow();
        }
    }

    private static Stat statOfTrimmingEvent(String parent) {
        Stat stat = mock(Stat.class);
        when(stat.getPath()).thenReturn(parent + "-" + TxnPaths.longKey(trimmingNumber(parent)));
        return stat;
    }

    private static long trimmingNumber(String parent) {
        return TxnMetadataStore.EVENTS_PER_TRIM + TxnMetadataStore.trimOffset(parent);
    }

    private TxnMetadataStore newTxnStore(int maxWaiting) {
        trimExecutor = TxnMetadataStore.newTrimExecutor(maxWaiting);
        return new TxnMetadataStore(store, () -> true, trimExecutor);
    }

    private static String segment(int i) {
        return "segment://public/default/topic-" + i + "/0000-ffff-0";
    }

    /** With a timeout, since a delete on the calling thread would wait for this test to complete it. */
    @Test(timeOut = 60_000)
    public void deletesOneAtATimeOnAThreadOfItsOwn() throws Exception {
        TxnMetadataStore txn = newTxnStore(10);
        for (int i = 0; i < 3; i++) {
            // Completes while the first delete is still in progress
            assertThat(txn.publishSegmentEvent(segment(i), EVENT)).isCompleted();
        }

        for (int i = 0; i < 3; i++) {
            Delete delete = deletes.poll(10, TimeUnit.SECONDS);
            assertThat(delete).isNotNull();
            String parent = TxnPaths.segmentOutcomesParent(segment(i));
            assertThat(delete.parent()).isEqualTo(parent);
            assertThat(delete.endExclusive()).isEqualTo(trimmingNumber(parent));
            assertThat(delete.thread()).isNotSameAs(Thread.currentThread());
            assertThat(deletes.poll(200, TimeUnit.MILLISECONDS)).as("a second delete at the same time").isNull();
            if (i == 1) {
                delete.done().completeExceptionally(new IllegalStateException("injected"));
            } else {
                delete.done().complete(null);
            }
        }
    }

    @Test
    public void dropsTheDeletesThatDoNotFit() throws Exception {
        TxnMetadataStore txn = newTxnStore(1);
        txn.publishSegmentEvent(segment(0), EVENT).get();
        Delete first = deletes.poll(10, TimeUnit.SECONDS);
        assertThat(first).isNotNull();
        for (int i = 1; i <= 3; i++) {
            assertThat(txn.publishSegmentEvent(segment(i), EVENT)).isCompleted();
        }
        first.done().complete(null);

        Delete second = deletes.poll(10, TimeUnit.SECONDS);
        assertThat(second).isNotNull();
        assertThat(second.parent()).isEqualTo(TxnPaths.segmentOutcomesParent(segment(1)));
        second.done().complete(null);
        assertThat(deletes.poll(200, TimeUnit.MILLISECONDS)).isNull();
    }

    @Test
    public void closingEndsTheDeleteInProgress() throws Exception {
        TxnMetadataStore txn = newTxnStore(10);
        txn.publishSegmentEvent(segment(0), EVENT).get();
        assertThat(deletes.poll(10, TimeUnit.SECONDS)).isNotNull();

        trimExecutor.shutdownNow();

        assertThat(trimExecutor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        // Doesn't fail either
        assertThat(txn.publishSegmentEvent(segment(1), EVENT)).isCompleted();
        assertThat(deletes).isEmpty();
    }
}
