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
import io.oxia.testcontainers.OxiaContainer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import lombok.Cleanup;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Tests {@link MetadataStore#deleteSequenceRange} on a 3-shard Oxia.
 */
public class OxiaDeleteSequenceRangeTest {

    private static final Option.PartitionKey PK = new Option.PartitionKey("seq-pk");

    private OxiaContainer oxiaServer;
    private MetadataStore store;

    @BeforeClass(alwaysRun = true)
    public void start() throws Exception {
        oxiaServer = OxiaTestServer.start(3);
        store = newStore();
    }

    @AfterClass(alwaysRun = true)
    public void stop() throws Exception {
        if (store != null) {
            store.close();
            store = null;
        }
        if (oxiaServer != null) {
            oxiaServer.close();
            oxiaServer = null;
        }
    }

    private MetadataStore newStore() throws Exception {
        return MetadataStoreFactory.create("oxia://" + oxiaServer.getServiceAddress(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
    }

    private static String newParent() {
        return "/range-" + System.nanoTime();
    }

    private void delete(String prefix, long startInclusive, long endExclusive) throws Exception {
        store.deleteSequenceRange(prefix, startInclusive, endExclusive, Set.of(PK)).get();
    }

    @Test
    public void deletesOnlyTheRange() throws Exception {
        String parent = newParent();
        String prefix = parent + "/s";
        append(prefix, 10);

        delete(prefix, 3, 8);
        assertThat(children(parent)).containsExactly(key(prefix, 1), key(prefix, 2), key(prefix, 8), key(prefix, 9),
                key(prefix, 10));
        // Again, with nothing in the range, and with an empty range
        delete(prefix, 3, 8);
        delete(prefix, 8, 8);
        assertThat(children(parent)).hasSize(5);
        delete(prefix, 0, 10);
        assertThat(children(parent)).containsExactly(key(prefix, 10));
    }

    @Test
    public void numbersContinueAndANewSubscriptionGetsTheLatest() throws Exception {
        String prefix = newParent() + "/s";
        append(prefix, 10);
        delete(prefix, 0, 10);

        BlockingQueue<String> received = new LinkedBlockingQueue<>();
        @Cleanup
        AutoCloseable subscription = store.subscribeSequence(prefix, received::add, Set.of(PK));

        assertThat(received.poll(10, TimeUnit.SECONDS)).isEqualTo(key(prefix, 10));
        assertThat(append(prefix, 1)).isEqualTo(key(prefix, 11));
        assertThat(received.poll(10, TimeUnit.SECONDS)).isEqualTo(key(prefix, 11));
    }

    /** With a separator at the end, no sequence can be between the records of another one on the same shard. */
    @Test
    public void keepsTheRecordsOfOtherSequences() throws Exception {
        String parent = newParent();
        String prefix = parent + "/a:s:";
        List<String> others = List.of(parent + "/a:s-2:", parent + "/a:s0:", parent + "/a:r:", parent + "/a:s-:",
                parent + "/a:s-0000000000000000005:", parent + "/a:s-00000000000000000050:", parent + "/a-1:s:",
                parent + "/a:", parent + "/a:s%3A:", parent + "/a:s+:");
        List<String> expected = new ArrayList<>();
        for (String other : others) {
            expected.add(append(other, 1));
        }
        String latest = append(prefix, 100);
        expected.add(latest);

        delete(prefix, 0, 100);

        assertThat(children(parent)).containsExactlyInAnyOrderElementsOf(expected);
    }

    @Test
    public void appendsDuringDeletes() throws Exception {
        String parent = newParent();
        String prefix = parent + "/s";
        List<CompletableFuture<Void>> deletes = new ArrayList<>();
        for (int i = 1; i <= 50; i++) {
            append(prefix, 20);
            deletes.add(store.deleteSequenceRange(prefix, 0, i * 20, Set.of(PK)));
        }
        CompletableFuture.allOf(deletes.toArray(new CompletableFuture<?>[0])).get();

        assertThat(children(parent)).containsExactly(key(prefix, 1000));
    }

    @Test
    public void updatesTheCachesOfEveryStore() throws Exception {
        String parent = newParent();
        String prefix = parent + "/s";
        String first = key(prefix, 1);
        // On the shard of the first record's own path, where the cached calls look for it
        Option.PartitionKey pk = new Option.PartitionKey(first);
        for (int i = 0; i < 3; i++) {
            store.put(prefix, "\"value\"".getBytes(StandardCharsets.UTF_8), Optional.empty(),
                    Set.of(pk, new Option.SequenceKeysDeltas(List.of(1L)))).get();
        }
        @Cleanup
        MetadataStore other = newStore();
        MetadataCache<String> cache = store.getMetadataCache(String.class);
        MetadataCache<String> otherCache = other.getMetadataCache(String.class);
        BlockingQueue<Notification> notifications = new LinkedBlockingQueue<>();
        other.registerListener(notifications::add);
        for (MetadataStore s : List.of(store, other)) {
            assertThat(s.getChildren(parent).get()).hasSize(3);
            assertThat(s.exists(first).get()).isTrue();
        }
        for (MetadataCache<String> c : List.of(cache, otherCache)) {
            assertThat(c.get(first).get()).contains("value");
        }

        store.deleteSequenceRange(prefix, 0, 3, Set.of(pk)).get();

        // At once in the store that deleted them
        assertThat(cache.getIfCached(first)).isEmpty();
        assertThat(cache.get(first).get()).isEmpty();
        assertThat(store.exists(first).get()).isFalse();
        assertThat(store.getChildren(parent).get()).containsExactly(key("s", 3));
        Awaitility.await().untilAsserted(() -> {
            assertThat(otherCache.get(first).get()).isEmpty();
            assertThat(other.exists(first).get()).isFalse();
            assertThat(other.getChildren(parent).get()).containsExactly(key("s", 3));
            assertThat(notifications).contains(new Notification(NotificationType.ChildrenChanged, parent));
        });
        assertThat(notifications).noneMatch(n -> n.getType() == NotificationType.Deleted
                && n.getPath().startsWith(prefix));
    }

    @Test
    public void deletesASequenceDirectlyUnderTheRoot() throws Exception {
        String prefix = newParent();
        String first = key(prefix, 1);
        // As in updatesTheCachesOfEveryStore
        Option.PartitionKey pk = new Option.PartitionKey(first);
        for (int i = 0; i < 3; i++) {
            store.put(prefix, new byte[0], Optional.empty(),
                    Set.of(pk, new Option.SequenceKeysDeltas(List.of(1L)))).get();
        }
        assertThat(store.exists(first).get()).isTrue();
        assertThat(store.getChildren("/").get()).contains(first.substring(1));

        store.deleteSequenceRange(prefix, 0, 3, Set.of(pk)).get();

        assertThat(store.exists(first).get()).isFalse();
        assertThat(store.getChildren("/").get()).doesNotContain(first.substring(1))
                .contains(key(prefix, 3).substring(1));
        assertThat(store.get(key(prefix, 3), Set.of(pk)).get()).isPresent();
    }

    @Test
    public void rejectsAMissingPartitionKeyAndInvalidRanges() throws Exception {
        String parent = newParent();
        String prefix = parent + "/s";
        append(prefix, 3);
        assertThatThrownBy(() -> store.deleteSequenceRange(prefix, 0, 3, Set.of()).get())
                .hasCauseInstanceOf(MetadataStoreException.class).hasMessageContaining("partition key");
        assertThatThrownBy(() -> delete(prefix, -1, 3)).hasCauseInstanceOf(MetadataStoreException.class);
        assertThatThrownBy(() -> delete(prefix, 3, 2)).hasCauseInstanceOf(MetadataStoreException.class);
        assertThatThrownBy(() -> delete(prefix + "/", 0, 3)).hasCauseInstanceOf(MetadataStoreException.class);
        assertThat(children(parent)).hasSize(3);
    }

    @Test
    public void digitsDoNotDependOnTheLocale() throws Exception {
        String parent = newParent();
        String prefix = parent + "/s";
        String latest = append(prefix, 5);
        Locale locale = Locale.getDefault();
        Locale.setDefault(Locale.forLanguageTag("ar-u-nu-arab"));
        try {
            assertThat(String.format("%d", 1)).isNotEqualTo("1");
            delete(prefix, 0, 5);
        } finally {
            Locale.setDefault(locale);
        }
        assertThat(children(parent)).containsExactly(latest);
    }

    @Test
    public void doesNothingOnAStoreWithoutSupport() throws Exception {
        @Cleanup
        MetadataStore memory = MetadataStoreFactory.create("memory:local", MetadataStoreConfig.builder().build());
        for (int i = 0; i < 3; i++) {
            memory.put("/p/s", new byte[0], Optional.empty(),
                    Set.of(PK, new Option.SequenceKeysDeltas(List.of(1L)))).get();
        }

        memory.deleteSequenceRange("/p/s", 0, 3, Set.of(PK)).get();

        for (int i = 1; i <= 3; i++) {
            assertThat(memory.exists(key("/p/s", i)).get()).isTrue();
        }
    }

    /** Appends the records and returns the key of the last one. */
    private String append(String prefix, int count) {
        List<CompletableFuture<String>> appends = LongStream.range(0, count)
                .mapToObj(i -> store.put(prefix, new byte[0], Optional.empty(),
                        Set.of(PK, new Option.SequenceKeysDeltas(List.of(1L)))).thenApply(stat -> stat.getPath()))
                .toList();
        return appends.stream().map(CompletableFuture::join).max(String::compareTo).orElseThrow();
    }

    private List<String> children(String parent) throws Exception {
        List<GetResult> results = new ArrayList<>();
        store.scanChildren(parent, ScanConsumer.collectInto(results)).get();
        return results.stream().map(r -> r.getStat().getPath()).sorted().toList();
    }

    private static String key(String prefix, long number) {
        return String.format("%s-%020d", prefix, number);
    }
}
