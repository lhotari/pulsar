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
package org.apache.pulsar.tests.performance.launcher;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.policies.data.SegmentTopicStats;
import org.apache.pulsar.tests.performance.tools.BacklogCheckMarkers;
import org.apache.pulsar.tests.performance.tools.IotScenario;

/**
 * With {@code applications.acknowledgmentBatch}, checks that the brokers have applied what the applications committed:
 * once every message is committed, and while the consumers are still open, the backlog of every subscription on every
 * segment has to reach 0. It asks for the stats of each segment, since those of a whole topic leave out a segment
 * whose stats are missing. No message is published any more, so a segment without a backlog keeps none.
 *
 * <p>It can't see an acknowledgment that was lost when a later cumulative one covers its messages.
 */
final class BacklogCheck implements AutoCloseable {
    private static final long POLL_INTERVAL_MILLIS = 200;

    /** A segment of a scalable topic. */
    private record Segment(String topic, long segmentId) {
    }

    private final PulsarAdmin admin;
    private final IotScenario scenario;
    private final Consumer<String> status;
    // Completed exceptionally when the check fails, which fails the run at once
    private final CompletableFuture<Void> failure = new CompletableFuture<>();
    // Set by close(), whose interrupt ends a check in progress without it having failed
    private volatile boolean closing;
    private volatile boolean passed;
    private Thread thread;

    BacklogCheck(PulsarAdmin admin, IotScenario scenario, Consumer<String> status) {
        this.admin = admin;
        this.scenario = scenario;
        this.status = status;
    }

    /** Starts the check in the background, which waits until the applications have committed every message. */
    static BacklogCheck start(String adminUrl, String adminToken, IotScenario scenario, Path coordinationDirectory,
                              String runId, long timeoutSeconds, Consumer<String> status) throws IOException {
        BacklogCheck check = new BacklogCheck(JwtSettings.adminBuilder(adminUrl, adminToken)
                .connectionTimeout(5, TimeUnit.SECONDS).readTimeout(10, TimeUnit.SECONDS).build(), scenario, status);
        check.thread = new Thread(() -> check.run(coordinationDirectory, runId, timeoutSeconds), "backlog-check");
        check.thread.setDaemon(true);
        check.thread.start();
        return check;
    }

    void run(Path coordinationDirectory, String runId, long timeoutSeconds) {
        try {
            try {
                BacklogCheckMarkers.awaitCommitted(coordinationDirectory, runId,
                        System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds));
            } catch (TimeoutException e) {
                // The applications fail the run at their own timeout, with what they received
                return;
            }
            awaitDrained(TimeUnit.SECONDS.toMillis(scenario.applications().acknowledgmentBatch().timeoutSeconds()));
            passed = true;
            BacklogCheckMarkers.markDrained(coordinationDirectory, runId);
        } catch (Exception e) {
            if (!closing) {
                failure.completeExceptionally(e);
            }
        }
    }

    /** Fails unless the check has passed: applications that ended without it don't make a run valid. */
    void requirePassed() {
        if (!passed) {
            throw new IllegalStateException("The applications finished, but their subscriptions weren't checked for a"
                    + " backlog");
        }
    }

    /**
     * Waits until no segment has a backlog, and fails after the timeout with the segments that have one. An answer
     * after the timeout doesn't count, so only the request that is in progress then can delay the failure.
     */
    void awaitDrained(long timeoutMillis) throws Exception {
        long started = System.nanoTime();
        List<String> subscriptions = IntStream.range(0, scenario.applicationCount())
                .mapToObj(scenario::subscriptionName).toList();
        // With the latest answer
        Map<Segment, String> remaining = new LinkedHashMap<>();
        for (String topic : scenario.topicNames()) {
            admin.scalableTopics().getMetadata(topic).getSegments().keySet()
                    .forEach(segmentId -> remaining.put(new Segment(topic, segmentId), "not asked"));
        }
        if (remaining.isEmpty()) {
            throw new IllegalStateException("The topics have no segments to check for a backlog");
        }
        int segments = remaining.size();
        // The subscriptions' types on the segments, which tell whether consumers share a segment
        TreeSet<String> types = new TreeSet<>();
        while (true) {
            for (Segment segment : List.copyOf(remaining.keySet())) {
                String backlog = backlog(segment, subscriptions, types);
                if (elapsedMillis(started) >= timeoutMillis) {
                    if (backlog != null) {
                        remaining.put(segment, backlog);
                    }
                    throw new IllegalStateException(String.format(Locale.ROOT, "The applications have committed every"
                            + " message, but after %d s, %d of %d segment(s) aren't known to have no backlog: %s",
                            timeoutMillis / 1000, remaining.size(), segments, remaining.entrySet().stream()
                                    .map(left -> left.getKey().topic() + " segment " + left.getKey().segmentId()
                                            + ": " + left.getValue()).collect(Collectors.joining("; "))));
                }
                if (backlog == null) {
                    remaining.remove(segment);
                } else {
                    remaining.put(segment, backlog);
                }
            }
            if (remaining.isEmpty()) {
                status.accept(String.format(Locale.ROOT, "The applications' subscriptions have no backlog left on any"
                        + " of the %d segment(s), %.1f s after the last commit; subscription types: %s", segments,
                        elapsedMillis(started) / 1000.0, types));
                return;
            }
            Thread.sleep(POLL_INTERVAL_MILLIS);
        }
    }

    private static long elapsedMillis(long started) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
    }

    // What is left on the segment, or null when it has every subscription and none of them has a backlog
    private String backlog(Segment segment, List<String> subscriptions, TreeSet<String> types) {
        SegmentTopicStats stats;
        try {
            stats = admin.scalableTopics().getSegmentStats(segment.topic(), segment.segmentId());
        } catch (PulsarAdminException e) {
            return "no stats, " + e.getMessage();
        }
        List<String> left = new ArrayList<>();
        for (String subscription : subscriptions) {
            SegmentTopicStats.SubscriptionStats subscriptionStats = stats.getSubscriptions().get(subscription);
            if (subscriptionStats == null) {
                left.add(subscription + " is missing");
            } else if (subscriptionStats.getMsgBacklog() != 0) {
                left.add(subscription + " has " + subscriptionStats.getMsgBacklog());
            } else {
                types.add(String.valueOf(subscriptionStats.getType()));
            }
        }
        return left.isEmpty() ? null : String.join(", ", left);
    }

    /** Completes exceptionally when the check fails. */
    CompletableFuture<Void> failure() {
        return failure;
    }

    @Override
    public void close() throws InterruptedException {
        closing = true;
        try {
            if (thread != null) {
                thread.interrupt();
                thread.join(TimeUnit.SECONDS.toMillis(10));
            }
        } finally {
            admin.close();
        }
    }
}
