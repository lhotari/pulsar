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
package org.apache.pulsar.broker.service.scalable;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.LongStream;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class StreamSegmentOwnersTest {
    private static final String TOPIC = "topic://public/default/orders";
    private static final int GROUPS = 200;

    @DataProvider
    public static Object[][] sizes() {
        return new Object[][] {{1, 1}, {1, 4}, {4, 3}, {4, 5}, {16, 4}, {16, 5}, {16, 16}, {16, 17}, {16, 40},
                {64, 40}, {100, 7}, {100, 100}, {7, 100}};
    }

    @Test(dataProvider = "sizes")
    public void balancesTheGroup(int segments, int consumers) {
        Random random = new Random(1);
        for (int group = 0; group < 20; group++) {
            int[] counts = ownerCounts(segments, consumers, 4);
            int[][] owners = StreamSegmentOwners.select(TOPIC, ids(segments), names(random, consumers), counts);
            int[] load = new int[consumers];
            for (int segment = 0; segment < segments; segment++) {
                assertThat(owners[segment]).hasSize(counts[segment]).doesNotHaveDuplicates();
                for (int owner : owners[segment]) {
                    load[owner]++;
                }
            }
            assertThat(Arrays.stream(load).max().orElseThrow() - Arrays.stream(load).min().orElseThrow())
                    .isLessThanOrEqualTo(1);
        }
    }

    @Test
    public void doesNotDependOnTheOrderOfTheSegments() {
        List<String> names = names(new Random(1), 5);
        Map<Long, Set<String>> inOrder = select(ids(16), names, 4);
        List<Long> shuffled = new ArrayList<>(LongStream.range(0, 16).boxed().toList());
        Collections.shuffle(shuffled, new Random(2));
        assertThat(select(shuffled.stream().mapToLong(Long::longValue).toArray(), names, 4)).isEqualTo(inOrder);
    }

    // Averages with a margin: 1.0, 2.2 and 1.3 segments. With the segments dealt in turn, they are 7.4, 10.4 and 9.7
    @DataProvider
    public static Object[][] restarts() {
        return new Object[][] {{16, 4, 1.5}, {16, 8, 3.0}, {16, 10, 2.0}};
    }

    @Test(dataProvider = "restarts")
    public void takesFewSegmentsFromOthersWhenAConsumerLeaves(int segments, int consumers, double limit) {
        Random random = new Random(3);
        int moves = 0;
        for (int group = 0; group < GROUPS; group++) {
            List<String> names = names(random, consumers);
            String gone = names.get(random.nextInt(consumers));
            List<String> others = names.stream().filter(name -> !name.equals(gone)).toList();
            Map<Long, Set<String>> before = select(ids(segments), names, 4);
            Map<Long, Set<String>> after = select(ids(segments), others, 4);
            moves += (int) before.keySet().stream().filter(segment -> !before.get(segment).contains(gone)
                    && !before.get(segment).equals(after.get(segment))).count();
        }
        assertThat((double) moves / GROUPS).isLessThan(limit);
    }

    @Test
    public void movesFewSegmentsWhileAGroupStarts() {
        Random random = new Random(4);
        int moves = 0;
        for (int group = 0; group < GROUPS; group++) {
            List<String> names = new ArrayList<>(names(random, 1));
            for (int joined = 1; joined < 10; joined++) {
                Map<Long, Set<String>> before = select(ids(16), names, 4);
                names.addAll(names(random, 1));
                Collections.sort(names);
                Map<Long, Set<String>> after = select(ids(16), names, 4);
                moves += (int) before.keySet().stream().filter(s -> !before.get(s).equals(after.get(s))).count();
            }
        }
        // 42 on average, and 107 in turn
        assertThat((double) moves / GROUPS).isLessThan(50);
    }

    @Test
    public void movesFewOtherSegmentsAtASplit() {
        Random random = new Random(5);
        int moves = 0;
        for (int group = 0; group < GROUPS; group++) {
            List<String> names = names(random, 4);
            int parent = random.nextInt(16);
            Map<Long, Set<String>> before = select(ids(16), names, 4);
            Map<Long, Set<String>> after = select(LongStream.concat(LongStream.range(0, 16)
                    .filter(segment -> segment != parent), LongStream.of(16, 17)).toArray(), names, 4);
            moves += (int) before.keySet().stream().filter(segment -> segment != parent
                    && !before.get(segment).equals(after.get(segment))).count();
        }
        // 2.1 on average, and 7.6 in turn
        assertThat((double) moves / GROUPS).isLessThan(3);
    }

    @DataProvider
    public static Object[][] borders() {
        // 2.8 and 3.3 on average, and 7.8 and 6.8 in turn
        return new Object[][] {{16, 1, 4}, {16, 4, 4.5}};
    }

    @Test(dataProvider = "borders")
    public void movesFewConsumersWhenTheyBecomeMoreThanTheSegments(int segments, int buckets, double limit) {
        Random random = new Random(6);
        int changed = 0;
        for (int group = 0; group < GROUPS; group++) {
            List<String> names = names(random, segments);
            List<String> more = new ArrayList<>(names);
            more.addAll(names(random, 1));
            Collections.sort(more);
            Map<String, Set<Long>> before = byConsumer(select(ids(segments), names, buckets));
            Map<String, Set<Long>> after = byConsumer(select(ids(segments), more, buckets));
            changed += (int) names.stream().filter(name -> !before.get(name).equals(after.get(name))).count();
        }
        assertThat((double) changed / GROUPS).isLessThan(limit);
    }

    /** Another score would move most segments of every topic. The values are from an implementation in Python. */
    @Test
    public void scoresAreAContractBetweenBrokerVersions() {
        long consumer = StreamSegmentOwners.consumerHash("consumer-1");
        long segment = StreamSegmentOwners.segmentHash(TOPIC, 0);
        assertThat(consumer).isEqualTo(0x8571f2a0f495a20dL);
        assertThat(segment).isEqualTo(0x330410fdad389171L);
        assertThat(StreamSegmentOwners.score(consumer, segment)).isEqualTo(0x0ef932d6b6367303L);
        assertThat(StreamSegmentOwners.score(consumer, StreamSegmentOwners.segmentHash(TOPIC, 1)))
                .isEqualTo(0xf841fff8e964e098L);

        consumer = StreamSegmentOwners.consumerHash("käsittelijä-\uD83D\uDE80");
        segment = StreamSegmentOwners.segmentHash(TOPIC, 0x0102030405060708L);
        assertThat(consumer).isEqualTo(0x6793d012ab01236dL);
        assertThat(segment).isEqualTo(0x192bb108f15012e1L);
        assertThat(StreamSegmentOwners.score(consumer, segment)).isEqualTo(0x289f923820c49a2eL);

        assertThat(byConsumer(select(ids(8), List.of("consumer-1", "consumer-2", "consumer-3"), 4))).isEqualTo(Map.of(
                "consumer-1", Set.of(5L, 7L),
                "consumer-2", Set.of(2L, 3L, 6L),
                "consumer-3", Set.of(0L, 1L, 4L)));
    }

    /** Four names that come before {@code consumer} as owners of the segment. */
    public static List<String> namesAhead(String topic, long segmentId, String consumer) {
        long segment = StreamSegmentOwners.segmentHash(topic, segmentId);
        long score = StreamSegmentOwners.score(StreamSegmentOwners.consumerHash(consumer), segment);
        List<String> names = LongStream.range(0, 10_000_000).mapToObj(i -> "ahead-" + i)
                .filter(name -> Long.compareUnsigned(
                        StreamSegmentOwners.score(StreamSegmentOwners.consumerHash(name), segment), score) > 0)
                .limit(4).toList();
        assertThat(names).hasSize(4);
        return names;
    }

    private static Map<Long, Set<String>> select(long[] segmentIds, List<String> names, int buckets) {
        int[][] owners = StreamSegmentOwners.select(TOPIC, segmentIds, names,
                ownerCounts(segmentIds.length, names.size(), buckets));
        Map<Long, Set<String>> result = new HashMap<>();
        for (int i = 0; i < segmentIds.length; i++) {
            Set<String> ofSegment = new HashSet<>();
            for (int owner : owners[i]) {
                ofSegment.add(names.get(owner));
            }
            result.put(segmentIds[i], ofSegment);
        }
        return result;
    }

    // A consumer without a segment has the empty set
    private static Map<String, Set<Long>> byConsumer(Map<Long, Set<String>> owners) {
        Map<String, Set<Long>> result = new HashMap<>() {
            @Override
            public Set<Long> get(Object name) {
                return getOrDefault(name, Set.of());
            }
        };
        owners.forEach((segment, names) -> names.forEach(name ->
                result.computeIfAbsent(name, ignored -> new HashSet<>()).add(segment)));
        return result;
    }

    // As the coordinator counts them
    private static int[] ownerCounts(int segments, int consumers, int buckets) {
        int[] counts = new int[segments];
        Arrays.fill(counts, 1);
        for (int left = Math.min(consumers, segments * buckets) - segments, i = 0; left > 0; left--, i++) {
            counts[i % segments]++;
        }
        return counts;
    }

    private static long[] ids(int segments) {
        return LongStream.range(0, segments).toArray();
    }

    private static List<String> names(Random random, int count) {
        Set<String> names = new HashSet<>();
        while (names.size() < count) {
            names.add("v5-stream-%08x".formatted(random.nextInt()));
        }
        return names.stream().sorted().toList();
    }
}
