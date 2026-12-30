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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hashing;
import it.unimi.dsi.fastutil.HashCommon;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.stream.IntStream;

/**
 * Selects the consumers of a STREAM group that own each segment, so that few segments move when a consumer
 * joins or leaves, or a segment is split or merged. A moved segment stands still until its old owner has
 * released it.
 *
 * <p>Each segment, in the order of the segment ids, goes to the consumers with the highest score for it among
 * those that still have room (rendezvous hashing with a load limit). Room is what keeps the group balanced:
 * the numbers of segments of any two consumers differ by one at most.
 *
 * <p>The result depends only on the topic, the segments and the consumers' names, not on earlier assignments,
 * so every leader of the topic's controller computes the same one. The score is therefore a contract between
 * broker versions: with another one, a leader that takes over moves most segments of every topic.
 */
final class StreamSegmentOwners {
    private static final HashFunction MURMUR3 = Hashing.murmur3_128(0);
    /** 2^64 divided by the golden ratio. It keeps the two hashes from being interchangeable. */
    private static final long CONSUMER_FACTOR = 0x9E3779B97F4A7C15L;

    private StreamSegmentOwners() {
    }

    /**
     * Selects the owners of each segment.
     *
     * @param topic the scalable topic's name
     * @param segmentIds the segments, in any order
     * @param consumers the names of the group's consumers, sorted, as the order decides between equal scores
     * @param ownerCounts for each segment, how many consumers own it: one each unless there are more consumers
     *                    than segments, and at most as many in total as there are consumers then
     * @return for each segment, in the order of {@code segmentIds}, the indexes of its owners in {@code consumers}
     */
    static int[][] select(String topic, long[] segmentIds, List<String> consumers, int[] ownerCounts) {
        int consumerCount = consumers.size();
        int total = Arrays.stream(ownerCounts).sum();
        int low = total / consumerCount;
        // This many consumers own one more
        int extra = total % consumerCount;
        int[] load = new int[consumerCount];
        long[] consumerHashes = consumers.stream().mapToLong(StreamSegmentOwners::consumerHash).toArray();

        int[][] owners = new int[segmentIds.length][];
        int[] byId = IntStream.range(0, segmentIds.length).boxed()
                .sorted(Comparator.comparingLong(i -> segmentIds[i])).mapToInt(Integer::intValue).toArray();
        long[] scores = new long[consumerCount];
        boolean[] candidate = new boolean[consumerCount];
        for (int segment : byId) {
            long segmentHash = segmentHash(topic, segmentIds[segment]);
            for (int c = 0; c < consumerCount; c++) {
                candidate[c] = hasRoom(load[c], low, extra);
                if (candidate[c]) {
                    scores[c] = score(consumerHashes[c], segmentHash);
                }
            }
            owners[segment] = new int[ownerCounts[segment]];
            for (int n = 0; n < ownerCounts[segment]; n++) {
                int best = -1;
                for (int c = 0; c < consumerCount; c++) {
                    // Several owners can't use up the room of a candidate: no consumer owns two segments then
                    if (candidate[c] && (best < 0 || Long.compareUnsigned(scores[c], scores[best]) > 0)) {
                        best = c;
                    }
                }
                candidate[best] = false;
                if (load[best] == low) {
                    extra--;
                }
                load[best]++;
                owners[segment][n] = best;
            }
        }
        return owners;
    }

    private static boolean hasRoom(int load, int low, int extra) {
        return load < low || load == low && extra > 0;
    }

    @VisibleForTesting
    static long consumerHash(String consumer) {
        return hash(consumer.getBytes(StandardCharsets.UTF_8));
    }

    /** Hashes the topic's name in UTF-8, followed by the segment id in 8 bytes, big-endian. */
    @VisibleForTesting
    static long segmentHash(String topic, long segmentId) {
        byte[] topicBytes = topic.getBytes(StandardCharsets.UTF_8);
        return hash(ByteBuffer.allocate(topicBytes.length + Long.BYTES).put(topicBytes).putLong(segmentId).array());
    }

    /** The first 8 bytes of the hash, little-endian. */
    private static long hash(byte[] bytes) {
        return MURMUR3.hashBytes(bytes).asLong();
    }

    /** Combines the two hashes with an odd factor and the 64-bit finalizer of murmur3. Scores compare as unsigned. */
    @VisibleForTesting
    static long score(long consumerHash, long segmentHash) {
        return HashCommon.murmurHash3(consumerHash * CONSUMER_FACTOR + segmentHash);
    }
}
