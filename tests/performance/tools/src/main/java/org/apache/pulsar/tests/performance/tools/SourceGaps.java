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
package org.apache.pulsar.tests.performance.tools;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * How continuously an application receives from each source, a partition or segment, while brokers restart: for each
 * second, the longest time without a message that ended in it. The restarts' windows are cut out of it afterwards.
 * Only each message's first receipt counts, so redeliveries don't hide that no new message arrives.
 *
 * <p>It also tells when every source has delivered a message published after a broker's process ended. A batch has its
 * first message's publish time, and a message that is sent again its original one, so it may see that too late, but not
 * too early.
 */
final class SourceGaps {
    static final String FILE_NAME = "source-gaps.csv";

    // Guarded by itself
    private static final class Source {
        private long lastEpochMs;
        // By second since the first receipt of any source: the longest gap that ended in it, and when it ended
        private final Map<Long, long[]> longest = new TreeMap<>();
    }

    private record Stopped(long epochMs, Map<String, Boolean> recovered, AtomicLong latestEpochMs) {
    }

    private final int sourceCount;
    private final Map<String, Source> sources = new ConcurrentHashMap<>();
    private volatile Stopped stopped;

    SourceGaps(int sourceCount) {
        this.sourceCount = sourceCount;
    }

    /** Records the first receipt of a measured message. */
    void received(String topic, long publishEpochMs, long receivedEpochMs) {
        Source source = sources.computeIfAbsent(topic, ignored -> new Source());
        synchronized (source) {
            // One that another thread recorded late ends no gap
            if (receivedEpochMs > source.lastEpochMs) {
                if (source.lastEpochMs > 0) {
                    long gap = receivedEpochMs - source.lastEpochMs;
                    long[] second = source.longest.computeIfAbsent(TimeUnit.MILLISECONDS.toSeconds(receivedEpochMs),
                            ignored -> new long[2]);
                    if (gap > second[0]) {
                        second[0] = gap;
                        second[1] = receivedEpochMs;
                    }
                }
                source.lastEpochMs = receivedEpochMs;
            }
        }
        Stopped current = stopped;
        if (current != null && publishEpochMs > current.epochMs()
                && current.recovered().putIfAbsent(topic, true) == null) {
            current.latestEpochMs().accumulateAndGet(receivedEpochMs, Math::max);
        }
    }

    /** A broker's process has ended: starts to look for a newer message from each source. */
    void stopped(long epochMs) {
        stopped = new Stopped(epochMs, new ConcurrentHashMap<>(), new AtomicLong());
    }

    /** When the last source delivered a message published after the process ended, or 0 while one hasn't. */
    long recoveredEpochMs() {
        Stopped current = stopped;
        return current != null && current.recovered().size() >= sourceCount ? current.latestEpochMs().get() : 0;
    }

    /** Writes a line for each source and second in which it delivered, but for its first message. */
    void write(Path path) throws IOException {
        List<String> lines = new ArrayList<>(List.of("topic,endEpochMs,gapMillis"));
        new TreeMap<>(sources).forEach((topic, source) -> {
            synchronized (source) {
                source.longest.values().forEach(gap -> lines.add(DeliveryGaps.Result.csv(topic) + "," + gap[1] + ","
                        + gap[0]));
            }
        });
        Files.write(path, lines);
    }
}
