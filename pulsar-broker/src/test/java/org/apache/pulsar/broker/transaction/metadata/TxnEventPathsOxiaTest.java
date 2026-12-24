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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import io.oxia.testcontainers.OxiaContainer;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Cleanup;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Tests the two paths that {@link TxnMetadataStore} publishes the events of a participant to, on an Oxia with a single
 * shard, so that participants with overlapping names are on the same one.
 */
public class TxnEventPathsOxiaTest {

    private static final TxnEvent EVENT = new TxnEvent("1_1", TxnState.COMMITTED);

    private OxiaContainer oxiaServer;
    private MetadataStoreExtended oxia;
    /** Publish without and with the outcome paths. */
    private TxnMetadataStore oldWriter;
    private TxnMetadataStore newWriter;

    @BeforeClass(alwaysRun = true)
    public void setup() throws Exception {
        oxiaServer = OxiaTestServer.start(1);
        oxia = MetadataStoreExtended.create("oxia://" + oxiaServer.getServiceAddress(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        oldWriter = new TxnMetadataStore(oxia);
        newWriter = new TxnMetadataStore(oxia, () -> true);
    }

    @AfterClass(alwaysRun = true)
    public void cleanup() throws Exception {
        if (oxia != null) {
            oxia.close();
            oxia = null;
        }
        if (oxiaServer != null) {
            oxiaServer.close();
            oxiaServer = null;
        }
    }

    @DataProvider
    public Object[][] names() {
        return new Object[][] {{"sub-0x"}, {"sub-1"}, {"sub-10"}, {"sub-18"}, {"sub-1-prod"}, {"sub-0-a"}, {"sub-0"},
                {"sub-"}, {"sub--a"}, {"sub a-b"}, {"sub/a"}, {"sub:1"}, {"sub%3A"}, {"sub-1x"}, {"sub-2"}, {"sub-a"},
                {"sub2"}, {"su"}, {"sub-0000000000000000005"}, {"sub-18446744073709551615"}};
    }

    @Test(dataProvider = "names")
    public void outcomesOfOverlappingSubscriptions(String other) throws Exception {
        for (List<String> order : List.of(List.of(other, "sub"), List.of("sub", other))) {
            String segment = newSegment();
            for (int i = 1; i <= 3; i++) {
                for (String sub : order) {
                    BlockingQueue<String> received = new LinkedBlockingQueue<>();
                    @Cleanup
                    AutoCloseable subscription = newWriter.subscribeSubscriptionEvents(segment, sub, received::add);
                    String path = newWriter.publishSubscriptionEvent(segment, sub, EVENT).get().getPath();
                    assertThat(path).isEqualTo(
                            TxnPaths.subscriptionOutcomesParent(segment, sub) + "-" + TxnPaths.longKey(i));
                    Awaitility.await().untilAsserted(() -> assertThat(received).contains(path));
                    assertThat(received).allMatch(p -> p.startsWith(
                            TxnPaths.subscriptionOutcomesParent(segment, sub) + "-"));
                }
            }
        }
    }

    @Test
    public void outcomesOfOverlappingSegments() throws Exception {
        String topic = "segment://public/default/orders-" + System.nanoTime();
        List<String> segments = List.of(topic + "/0000-ffff-0-1/0000-ffff-0", topic + "/0000-ffff-0/a/0000-ffff-0",
                topic + "/0000-ffff-01", topic + "/0000-ffff-0");
        for (int i = 1; i <= 2; i++) {
            for (String segment : segments) {
                BlockingQueue<String> received = new LinkedBlockingQueue<>();
                @Cleanup
                AutoCloseable subscription = newWriter.subscribeSegmentEvents(segment, received::add);
                String path = newWriter.publishSegmentEvent(segment, EVENT).get().getPath();
                assertThat(path).isEqualTo(TxnPaths.segmentOutcomesParent(segment) + "-" + TxnPaths.longKey(i));
                Awaitility.await().untilAsserted(() -> assertThat(received).contains(path));
            }
        }
    }

    /** A participant is served by coordinators with and without the outcome paths, before and after a change. */
    @Test
    public void participantReceivesFromBothPaths() throws Exception {
        String segment = newSegment();
        BlockingQueue<String> ofSubscription = new LinkedBlockingQueue<>();
        BlockingQueue<String> ofSegment = new LinkedBlockingQueue<>();
        @Cleanup
        AutoCloseable first = oldWriter.subscribeSubscriptionEvents(segment, "sub", ofSubscription::add);
        @Cleanup
        AutoCloseable second = oldWriter.subscribeSegmentEvents(segment, ofSegment::add);
        AtomicBoolean toOutcomes = new AtomicBoolean();
        TxnMetadataStore changing = new TxnMetadataStore(oxia, toOutcomes::get);

        for (int i = 0; i < 2; i++) {
            for (TxnMetadataStore writer : List.of(oldWriter, newWriter, newWriter, oldWriter, changing)) {
                boolean outcomes = writer == newWriter || writer == changing && toOutcomes.get();
                writer.publishSubscriptionEvent(segment, "sub", EVENT).get();
                assertReceived(ofSubscription, outcomes ? TxnPaths.subscriptionOutcomesParent(segment, "sub")
                        : TxnPaths.subscriptionEventsParent(segment, "sub"));
                writer.publishSegmentEvent(segment, EVENT).get();
                assertReceived(ofSegment, outcomes ? TxnPaths.segmentOutcomesParent(segment)
                        : TxnPaths.segmentEventsParent(segment));
            }
            toOutcomes.set(true);
        }
    }

    /** A participant that connects later gets the latest event of both paths. */
    @Test
    public void lateParticipantReceivesTheLatestOfBothPaths() throws Exception {
        String segment = newSegment();
        List<String> latest = new ArrayList<>();
        for (TxnMetadataStore writer : List.of(oldWriter, newWriter)) {
            writer.publishSubscriptionEvent(segment, "sub", EVENT).get();
            latest.add(writer.publishSubscriptionEvent(segment, "sub", EVENT).get().getPath());
        }

        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        @Cleanup
        AutoCloseable subscription = oldWriter.subscribeSubscriptionEvents(segment, "sub", received::add);
        Awaitility.await().untilAsserted(() -> assertThat(received).containsExactlyInAnyOrderElementsOf(latest));
    }

    /** What older brokers publish and subscribe to must stay the same: one put, with these arguments. */
    @Test
    public void writesOnlyTheChosenPath() {
        String segment = newSegment();
        for (boolean outcomes : new boolean[] {false, true}) {
            MetadataStore mocked = mock(MetadataStore.class);
            when(mocked.put(any(), any(), any(), anySet())).thenReturn(new CompletableFuture<>());
            TxnMetadataStore writer = outcomes ? new TxnMetadataStore(mocked, () -> true)
                    : new TxnMetadataStore(mocked);
            writer.publishSubscriptionEvent(segment, "sub", EVENT);
            writer.publishSegmentEvent(segment, EVENT);

            String subKey = TxnPaths.ackIndexKey(segment, "sub");
            String segmentKey = TxnPaths.segmentKey(segment);
            Option deltas = new Option.SequenceKeysDeltas(List.of(1L));
            byte[] value = TxnMetadataStore.toJson(EVENT);
            verify(mocked).put(outcomes ? "/txn/subscription-outcomes/" + subKey + ":"
                            : "/txn/subscription-events/" + subKey, value, Optional.empty(),
                    Set.of(new Option.PartitionKey(subKey), deltas));
            verify(mocked).put(outcomes ? "/txn/segment-outcomes/" + segmentKey + ":"
                            : "/txn/segment-events/" + segmentKey, value, Optional.empty(),
                    Set.of(new Option.PartitionKey(segmentKey), deltas));
            verifyNoMoreInteractions(mocked);
        }
    }

    @Test
    public void subscribesToBothPathsOrNone() throws Exception {
        String segment = newSegment();
        String events = TxnPaths.subscriptionEventsParent(segment, "sub");
        String outcomes = TxnPaths.subscriptionOutcomesParent(segment, "sub");
        MetadataStore failing = mock(MetadataStore.class);
        AutoCloseable first = mock(AutoCloseable.class);
        when(failing.subscribeSequence(eq(events), any(), any())).thenReturn(first);
        when(failing.subscribeSequence(eq(outcomes), any(), any())).thenThrow(new MetadataStoreException("injected"));

        assertThatThrownBy(() -> new TxnMetadataStore(failing).subscribeSubscriptionEvents(segment, "sub", p -> { }))
                .isInstanceOf(MetadataStoreException.class).hasMessage("injected");
        verify(first).close();
    }

    @Test
    public void closesBothSubscriptions() throws Exception {
        String segment = newSegment();
        for (boolean failFirst : new boolean[] {true, false}) {
            MetadataStore mocked = mock(MetadataStore.class);
            AutoCloseable first = mock(AutoCloseable.class);
            AutoCloseable second = mock(AutoCloseable.class);
            doThrow(new IllegalStateException("injected")).when(failFirst ? first : second).close();
            when(mocked.subscribeSequence(eq(TxnPaths.segmentEventsParent(segment)), any(), any())).thenReturn(first);
            when(mocked.subscribeSequence(eq(TxnPaths.segmentOutcomesParent(segment)), any(), any()))
                    .thenReturn(second);

            AutoCloseable subscription = new TxnMetadataStore(mocked).subscribeSegmentEvents(segment, p -> { });
            assertThatThrownBy(subscription::close).hasMessage("injected");
            verify(first).close();
            verify(second).close();
        }
    }

    private static void assertReceived(BlockingQueue<String> received, String parent) throws Exception {
        assertThat(received.poll(10, TimeUnit.SECONDS)).startsWith(parent + "-");
    }

    private static String newSegment() {
        return "segment://public/default/topic-" + System.nanoTime() + "/0000-ffff-0";
    }
}
