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

import static org.apache.pulsar.broker.service.scalable.TransportCnxMocks.openCnx;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import com.google.common.util.concurrent.RateLimiter;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.TransportCnx;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentInfo;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SubscriptionCoordinatorTest {

    private static final Duration GRACE_PERIOD = Duration.ofMillis(200);

    private TopicName topicName;
    private SegmentLayout initialLayout;
    private ScalableTopicResources resources;
    private ScheduledExecutorService scheduler;
    private SubscriptionCoordinator coordinator;

    @BeforeMethod
    public void setup() {
        topicName = TopicName.get("topic://tenant/ns/my-topic");
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(4, 4, Map.of());
        initialLayout = SegmentLayout.fromMetadata(metadata);
        resources = mock(ScalableTopicResources.class);
        // All persistence ops succeed
        when(resources.registerConsumerAsync(any(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(resources.unregisterConsumerAsync(any(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        scheduler = Executors.newSingleThreadScheduledExecutor();
        coordinator = new SubscriptionCoordinator("test-sub", topicName, initialLayout,
                resources, scheduler, GRACE_PERIOD);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    @Test
    public void testConnectionClosedWhileTheRegistrationIsStored() throws Exception {
        CompletableFuture<Void> write = new CompletableFuture<>();
        when(resources.registerConsumerAsync(any(), anyString(), anyString())).thenReturn(write);
        TransportCnx cnx = openCnx();
        CompletableFuture<Map<ConsumerSession, ConsumerAssignment>> registration =
                coordinator.registerConsumer("consumer-1", 1L, cnx);

        when(cnx.isActive()).thenReturn(false);
        write.complete(null);

        ConsumerSession session = registration.get().keySet().iterator().next();
        assertFalse(session.isConnected());
    }

    /** A consumer that unsubscribes and closes its connection leaves at once, whichever is handled first. */
    @Test
    public void testUnsubscribeAfterTheDisconnect() throws Exception {
        ScheduledExecutorService timer = mock(ScheduledExecutorService.class);
        SubscriptionCoordinator coordinator = coordinatorWith(timer);
        TransportCnx cnx = openCnx();
        coordinator.registerConsumer("consumer-1", 1L, cnx).get();
        coordinator.onConsumerDisconnect("consumer-1", cnx);

        coordinator.unregisterConsumer("consumer-1", 1L, cnx).get();

        assertTrue(coordinator.getConsumers().isEmpty());
    }

    /**
     * A reconnect that isn't attached because its connection has closed leaves the session with the previous one,
     * so the unsubscribe of the reconnect doesn't remove it: the grace period does.
     */
    @Test
    public void testLeaveAfterASkippedReconnectTakesTheGracePeriod() throws Exception {
        ScheduledExecutorService timer = mock(ScheduledExecutorService.class);
        SubscriptionCoordinator coordinator = coordinatorWith(timer);
        TransportCnx first = openCnx();
        coordinator.registerConsumer("consumer-1", 1L, first).get();
        coordinator.onConsumerDisconnect("consumer-1", first);
        TransportCnx second = openCnx();
        when(second.isActive()).thenReturn(false);
        coordinator.registerConsumer("consumer-1", 1L, second).get();

        coordinator.unregisterConsumer("consumer-1", 1L, second).get();

        assertEquals(coordinator.getConsumers().size(), 1);
        ArgumentCaptor<Runnable> graceExpiry = ArgumentCaptor.forClass(Runnable.class);
        verify(timer).schedule(graceExpiry.capture(), eq(GRACE_PERIOD.toMillis()), eq(TimeUnit.MILLISECONDS));
        graceExpiry.getValue().run();
        assertTrue(coordinator.getConsumers().isEmpty());
    }

    /** A coordinator whose timers run only when the test runs them. */
    private SubscriptionCoordinator coordinatorWith(ScheduledExecutorService timer) {
        return new SubscriptionCoordinator("test-sub", topicName, initialLayout, resources, timer, GRACE_PERIOD);
    }

    @Test
    public void testSingleConsumerGetsAllSegments() throws Exception {
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();

        assertEquals(result.size(), 1);
        ConsumerAssignment assignment = findByName(result, "consumer-1");
        assertNotNull(assignment);
        assertEquals(assignment.assignedSegments().size(), 4);
        assertEquals(assignment.layoutEpoch(), 0);
    }

    @Test
    public void testTwoConsumersBalanced() throws Exception {
        coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.registerConsumer("consumer-2", 2L, openCnx()).get();

        assertEquals(result.size(), 2);
        assertEquals(findByName(result, "consumer-1").assignedSegments().size(), 2);
        assertEquals(findByName(result, "consumer-2").assignedSegments().size(), 2);
    }

    @Test
    public void testThreeConsumersWithFourSegments() throws Exception {
        coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
        coordinator.registerConsumer("consumer-2", 2L, openCnx()).get();
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.registerConsumer("consumer-3", 3L, openCnx()).get();

        assertEquals(result.size(), 3);
        int total = result.values().stream()
                .mapToInt(a -> a.assignedSegments().size())
                .sum();
        assertEquals(total, 4);

        Set<Long> assignedIds = new HashSet<>();
        for (ConsumerAssignment assignment : result.values()) {
            for (ConsumerAssignment.AssignedSegment seg : assignment.assignedSegments()) {
                assertTrue(assignedIds.add(seg.segmentId()),
                        "Segment " + seg.segmentId() + " assigned to multiple consumers");
            }
        }
        assertEquals(assignedIds.size(), 4);
    }

    @Test
    public void testUnregisterConsumerRebalances() throws Exception {
        coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
        coordinator.registerConsumer("consumer-2", 2L, openCnx()).get();

        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.unregisterConsumer("consumer-2", 2L).get();

        assertEquals(result.size(), 1);
        assertEquals(findByName(result, "consumer-1").assignedSegments().size(), 4);
    }

    @Test
    public void testLayoutChangeRebalances() throws Exception {
        coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();

        SegmentLayout newLayout = initialLayout.splitSegment(0, 0L);
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.onLayoutChange(newLayout).get();

        // After the split: segment 0 is sealed, two new active children take its place,
        // and segments 1..3 stay active. The default test coordinator runs without a
        // SegmentDrainChecker, so parent-drain ordering is disabled and every segment in
        // the DAG (active + sealed) is assigned — 5 active + 1 sealed = 6.
        assertEquals(result.size(), 1);
        assertEquals(findByName(result, "consumer-1").assignedSegments().size(), 6);
    }

    /**
     * Coordinator running with a {@link SegmentDrainChecker} must hold back active
     * children until <em>every</em> sealed parent is reported as drained. Until then
     * only the sealed parent and the unrelated initial active segments make it into
     * the assignment.
     */
    @Test
    public void testActiveChildrenBlockedUntilParentDrained() throws Exception {
        // Re-create the coordinator with a controllable drain checker. We start with no
        // sealed segments reported as drained.
        Set<Long> drained = ConcurrentHashMap.newKeySet();
        DrainedAnswer checker = (segment, sub) ->
                CompletableFuture.completedFuture(drained.contains(segment.segmentId()));
        SubscriptionCoordinator orderedCoordinator = new SubscriptionCoordinator("test-sub",
                topicName, initialLayout, resources, scheduler, Duration.ofMillis(200),
                drainChecker(checker), Duration.ofMillis(50), Duration.ofSeconds(5));
        try {
            orderedCoordinator.registerConsumer("consumer-1", 1L, openCnx()).get();

            SegmentLayout afterSplit = initialLayout.splitSegment(0, 0L);
            Map<ConsumerSession, ConsumerAssignment> result =
                    orderedCoordinator.onLayoutChange(afterSplit).get();

            // Layout: segment 0 sealed (parent=∅), segments 1..3 active (parent=∅),
            // segments 4 + 5 active (parent=[0]). Children of 0 must be excluded until
            // 0 is drained.
            ConsumerAssignment a = findByName(result, "consumer-1");
            assertNotNull(a);
            Set<Long> assigned = new HashSet<>(segmentIds(a));
            assertTrue(assigned.containsAll(Set.of(0L, 1L, 2L, 3L)),
                    "sealed parent + initial active children must be assigned, got " + assigned);
            assertFalse(assigned.contains(4L), "child of un-drained parent must be blocked");
            assertFalse(assigned.contains(5L), "child of un-drained parent must be blocked");

            // Mark the parent drained — the next poll should pick it up: the children
            // become assigned and the drained parent retires from the assignment (keeping
            // it would pin consumers to a dead segment).
            drained.add(0L);
            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                Set<Long> nowAssigned = new HashSet<>(segmentIds(
                        findByName(orderedCoordinator.currentAssignment(), "consumer-1")));
                assertTrue(nowAssigned.containsAll(Set.of(1L, 2L, 3L, 4L, 5L)),
                        "after parent drain, children + active segments must be assigned, got "
                                + nowAssigned);
                assertFalse(nowAssigned.contains(0L),
                        "the drained parent must retire from the assignment");
            });
        } finally {
            orderedCoordinator.close();
        }
    }

    /**
     * A sealed segment is held back like an active one: after 0 splits into 4 and 5 and 5
     * splits again into 6 and 7, a subscription still behind on 0 must not read 5, which
     * holds newer messages of the same keys.
     */
    @Test
    public void testSealedChildBlockedUntilParentDrained() throws Exception {
        SubscriptionCoordinator orderedCoordinator = coordinatorDrainedOnlyByTest();
        try {
            orderedCoordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
            orderedCoordinator.onLayoutChange(initialLayout.splitSegment(0, 0L).splitSegment(5, 0L)).get();
            assertEquals(assignedTo(orderedCoordinator, "consumer-1"), Set.of(0L, 1L, 2L, 3L),
                    "only the root of the split lineage may be read");

            orderedCoordinator.markSegmentsDrained(Set.of(0L));
            assertEquals(assignedTo(orderedCoordinator, "consumer-1"), Set.of(1L, 2L, 3L, 4L, 5L),
                    "0's children are read once 0 is drained, 5's children still wait");

            orderedCoordinator.markSegmentsDrained(Set.of(5L));
            assertEquals(assignedTo(orderedCoordinator, "consumer-1"), Set.of(1L, 2L, 3L, 4L, 6L, 7L));
        } finally {
            orderedCoordinator.close();
        }
    }

    /**
     * A segment that received nothing before it was split is drained as soon as it is sealed,
     * while its own parent can still have backlog: its children must keep waiting for that
     * parent, not just for the empty segment.
     */
    @Test
    public void testGrandchildrenBlockedUntilRootDrained() throws Exception {
        SubscriptionCoordinator orderedCoordinator = coordinatorDrainedOnlyByTest();
        try {
            orderedCoordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
            orderedCoordinator.onLayoutChange(initialLayout.splitSegment(0, 0L).splitSegment(5, 0L)).get();

            orderedCoordinator.markSegmentsDrained(Set.of(5L));
            assertEquals(assignedTo(orderedCoordinator, "consumer-1"), Set.of(0L, 1L, 2L, 3L),
                    "5's children must wait for 0, not just for 5");

            orderedCoordinator.markSegmentsDrained(Set.of(0L));
            assertEquals(assignedTo(orderedCoordinator, "consumer-1"), Set.of(1L, 2L, 3L, 4L, 6L, 7L));
        } finally {
            orderedCoordinator.close();
        }
    }

    @Test
    public void testBlockedSegmentStatsTrackEveryAncestorAndExcludeDrainedSegments() throws Exception {
        SubscriptionCoordinator orderedCoordinator = coordinatorDrainedOnlyByTest();
        try {
            assertThat(orderedCoordinator.isCheckpointGroup()).as("STREAM coordinator").isFalse();
            assertThat(orderedCoordinator.getBlockedSegmentIds()).as("initial roots have no ancestors").isEmpty();
            orderedCoordinator.onLayoutChange(initialLayout.splitSegment(0, 0L).splitSegment(5, 0L)).get();

            assertThat(orderedCoordinator.getBlockedSegmentIds())
                    .as("both sealed children and active descendants wait for their ancestors")
                    .containsExactlyInAnyOrder(4L, 5L, 6L, 7L);

            orderedCoordinator.markSegmentsDrained(Set.of(5L));
            assertThat(orderedCoordinator.getBlockedSegmentIds())
                    .as("a drained segment is retired, but its children still wait for the undrained root")
                    .containsExactlyInAnyOrder(4L, 6L, 7L);

            orderedCoordinator.markSegmentsDrained(Set.of(0L));
            assertThat(orderedCoordinator.getBlockedSegmentIds())
                    .as("all ancestors drained releases every descendant").isEmpty();
        } finally {
            orderedCoordinator.close();
        }
    }

    @Test
    public void testBlockedSegmentStatsClearAsAncestorsDrainInOrder() throws Exception {
        SubscriptionCoordinator orderedCoordinator = coordinatorDrainedOnlyByTest();
        try {
            orderedCoordinator.onLayoutChange(initialLayout.splitSegment(0, 0L).splitSegment(5, 0L)).get();
            orderedCoordinator.markSegmentsDrained(Set.of(0L));
            assertThat(orderedCoordinator.getBlockedSegmentIds())
                    .as("only grandchildren still wait for their direct parent")
                    .containsExactlyInAnyOrder(6L, 7L);

            orderedCoordinator.markSegmentsDrained(Set.of(5L));
            assertThat(orderedCoordinator.getBlockedSegmentIds())
                    .as("drained ancestors are retired rather than reported as blocked").isEmpty();
        } finally {
            orderedCoordinator.close();
        }
    }

    @Test
    public void testBlockedSegmentStatsDisabledWithoutDrainCheckerAndForCheckpointGroup() throws Exception {
        coordinator.onLayoutChange(initialLayout.splitSegment(0, 0L).splitSegment(5, 0L)).get();
        assertThat(coordinator.isCheckpointGroup()).as("consumer type not yet known").isFalse();
        assertThat(coordinator.getBlockedSegmentIds()).as("ordering is disabled without a drain checker").isEmpty();

        coordinator.installDrainChecker((segment, sub) -> CompletableFuture.completedFuture(1L));
        assertThat(coordinator.getBlockedSegmentIds()).as("STREAM ordering enabled")
                .containsExactlyInAnyOrder(4L, 5L, 6L, 7L);

        coordinator.markCheckpointGroup();
        assertThat(coordinator.isCheckpointGroup()).as("checkpoint consumer type is remembered").isTrue();
        assertThat(coordinator.getBlockedSegmentIds()).as("checkpoint groups have no broker ancestor blocking")
                .isEmpty();
    }

    /** A merged segment waits for the ancestors of both segments it merges. */
    @Test
    public void testMergedChildBlockedUntilGrandparentDrained() throws Exception {
        SubscriptionCoordinator orderedCoordinator = coordinatorDrainedOnlyByTest();
        try {
            orderedCoordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
            // 0 splits into 4 and 5, which merge back into 6.
            orderedCoordinator.onLayoutChange(initialLayout.splitSegment(0, 0L).mergeSegments(4, 5, 0L)).get();

            orderedCoordinator.markSegmentsDrained(Set.of(4L, 5L));
            assertEquals(assignedTo(orderedCoordinator, "consumer-1"), Set.of(0L, 1L, 2L, 3L),
                    "6 must wait for 0, not just for 4 and 5");

            orderedCoordinator.markSegmentsDrained(Set.of(0L));
            assertEquals(assignedTo(orderedCoordinator, "consumer-1"), Set.of(1L, 2L, 3L, 6L));
        } finally {
            orderedCoordinator.close();
        }
    }

    /**
     * After the drain poller has backed off, a fresh consumer registration must cancel
     * the long-delay scheduled task and re-arm at the initial delay — otherwise the new
     * consumer would wait the full backed-off delay before its first drain check.
     * Regression for the review note: {@code ensureDrainPollerRunning} alone is a no-op
     * when a task is already scheduled, so progress events have to cancel-and-rearm.
     */
    @Test
    public void testFreshRegisterCancelsBackedOffPollAndRearmsImmediately() throws Exception {
        java.util.concurrent.atomic.AtomicInteger checks = new java.util.concurrent.atomic.AtomicInteger();
        DrainedAnswer checker = (segment, sub) -> {
            checks.incrementAndGet();
            return CompletableFuture.completedFuture(false);
        };
        // Initial 50ms, max 5s — exponential, several polls happen quickly.
        SubscriptionCoordinator c = new SubscriptionCoordinator("test-sub",
                topicName, initialLayout.splitSegment(0, 0L), resources, scheduler,
                Duration.ofMillis(200), drainChecker(checker), Duration.ofMillis(50), Duration.ofSeconds(5));
        try {
            c.registerConsumer("consumer-1", 1L, openCnx()).get();
            // Let a few polls happen so the backoff grows past the initial delay.
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> checks.get() >= 3);

            int countBefore = checks.get();
            // Pretend the long-delay task is in flight by registering another consumer —
            // the reset+rearm helper must fire a fresh check at ~initial delay (50ms).
            c.registerConsumer("consumer-2", 2L, openCnx()).get();
            // 250ms is well under any plausible backed-off delay; if the task wasn't
            // cancelled and re-armed, no new check would land in this window.
            Thread.sleep(250);
            assertTrue(checks.get() > countBefore,
                    "register-on-progress must cancel pending task and re-arm at initial delay");
        } finally {
            c.close();
        }
    }

    /** Consumers that keep up get the children of a split at the first early check, not at the first regular poll. */
    @Test
    public void testEarlyCheckAfterALayoutChange() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        SubscriptionCoordinator c = orderedCoordinator(timer, initialLayout, "test-sub",
                (segment, sub) -> CompletableFuture.completedFuture(true));
        c.registerConsumer("consumer-1", 1L, openCnx()).get();

        c.onLayoutChange(initialLayout.splitSegment(0, 0L)).get();
        assertEquals(assignedTo(c, "consumer-1"), Set.of(0L, 1L, 2L, 3L));

        timer.advanceTo(249);
        assertEquals(assignedTo(c, "consumer-1"), Set.of(0L, 1L, 2L, 3L));
        timer.advanceTo(250);
        assertEquals(assignedTo(c, "consumer-1"), Set.of(1L, 2L, 3L, 4L, 5L));
    }

    @Test
    public void testEarlyCheckFindsADrainShortlyAfterTheLayoutChange() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        SubscriptionCoordinator c = orderedCoordinator(timer, initialLayout, "test-sub",
                (segment, sub) -> CompletableFuture.completedFuture(timer.nowMs >= 600));
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        c.onLayoutChange(initialLayout.splitSegment(0, 0L)).get();

        timer.advanceTo(999);
        assertEquals(assignedTo(c, "consumer-1"), Set.of(0L, 1L, 2L, 3L));
        timer.advanceTo(1000);
        assertEquals(assignedTo(c, "consumer-1"), Set.of(1L, 2L, 3L, 4L, 5L));
    }

    /** A new controller doesn't know what the previous one knew to be drained, and withholds the children. */
    @Test
    public void testEarlyCheckForTheFirstStreamConsumerOfANewController() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        SubscriptionCoordinator c = orderedCoordinator(timer, initialLayout.splitSegment(0, 0L), "test-sub", null);
        c.restoreConsumers(List.of("consumer-1", "consumer-2"));
        timer.advanceTo(5000);

        c.installDrainChecker((segment, sub) -> CompletableFuture.completedFuture(0L));
        TransportCnx cnx = openCnx();
        c.registerConsumer("consumer-1", 1L, cnx).get();
        assertFalse(c.getBlockedSegmentIds().isEmpty());
        clearInvocations(cnx);

        timer.advanceTo(5250);
        assertTrue(c.getBlockedSegmentIds().isEmpty());
        verify(cnx).sendScalableConsumerAssignment(anyLong(), any());
    }

    @Test
    public void testEarlyCheckForTheFirstConsumerOfAGroup() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        SubscriptionCoordinator c = orderedCoordinator(timer, initialLayout.splitSegment(0, 0L), "test-sub",
                (segment, sub) -> CompletableFuture.completedFuture(true));
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        assertEquals(assignedTo(c, "consumer-1"), Set.of(0L, 1L, 2L, 3L));

        timer.advanceTo(250);
        assertEquals(assignedTo(c, "consumer-1"), Set.of(1L, 2L, 3L, 4L, 5L));
    }

    /**
     * A check that fails or hasn't answered doesn't release the children, and doesn't stop the regular poll. An answer
     * that comes after a newer one of the regular poll is ignored: the subscription may have been reset in between.
     */
    @Test
    public void testChildrenWaitWhileEarlyChecksFailOrAnswerLate() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        CompletableFuture<Boolean> late = new CompletableFuture<>();
        CompletableFuture<Boolean> regularPoll = new CompletableFuture<>();
        List<Long> checkTimes = new ArrayList<>();
        SubscriptionCoordinator c = orderedCoordinator(timer, initialLayout, "test-sub", (segment, sub) -> {
            checkTimes.add(timer.nowMs);
            return switch (checkTimes.size()) {
                case 1 -> CompletableFuture.failedFuture(new IllegalStateException("failed on purpose"));
                case 2 -> late;
                case 3 -> regularPoll;
                default -> CompletableFuture.completedFuture(false);
            };
        });
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        c.onLayoutChange(initialLayout.splitSegment(0, 0L)).get();

        timer.advanceTo(2100);
        assertThat(checkTimes).as("the third early check waits for the second, the regular poll doesn't")
                .startsWith(250L, 500L).hasSize(3);
        assertThat(checkTimes.get(2)).isBetween(1900L, 2100L);

        late.complete(true);
        assertEquals(assignedTo(c, "consumer-1"), Set.of(0L, 1L, 2L, 3L));
        regularPoll.complete(false);
        timer.advanceTo(10_000);
        assertEquals(assignedTo(c, "consumer-1"), Set.of(0L, 1L, 2L, 3L));
        assertThat(checkTimes).as("the regular poll goes on").hasSizeGreaterThan(3);
    }

    /** The regular polls come as if they had found the segment themselves that an early check found drained. */
    @Test
    public void testEarlyCheckDoesNotPostponeTheRegularPolls() throws Exception {
        long[] drainedAtMs = {1500, 3000};
        // The first poll comes after 2 s. It counts as progress, so the next one follows after 2 s, not after 4 s.
        // Both have 5 % of jitter.
        long[] foundAtMs = {2100, 4200};
        for (int i = 0; i < drainedAtMs.length; i++) {
            long secondDrainedAtMs = drainedAtMs[i];
            VirtualTimer timer = new VirtualTimer();
            SubscriptionCoordinator c = orderedCoordinator(timer, initialLayout, "test-sub", (segment, sub) ->
                    CompletableFuture.completedFuture(segment.segmentId() == 0 || timer.nowMs >= secondDrainedAtMs));
            c.registerConsumer("consumer-1", 1L, openCnx()).get();
            c.onLayoutChange(initialLayout.mergeSegments(0, 1, 0L)).get();

            timer.advanceTo(foundAtMs[i] - 300 - i * 200);
            assertEquals(assignedTo(c, "consumer-1"), Set.of(1L, 2L, 3L));
            timer.advanceTo(foundAtMs[i]);
            assertEquals(assignedTo(c, "consumer-1"), Set.of(2L, 3L, 4L));
        }
    }

    @DataProvider(name = "drainsAfterAnotherLineage")
    public Object[][] drainsAfterAnotherLineage() {
        return new Object[][]{
                // Early checks answer, segment 3 drained at, found at
                {false, 15_000, 18_000},
                {true, 15_000, 16_000},
                {false, 17_000, 18_000},
                {true, 17_000, 32_000},
        };
    }

    /**
     * Segment 0 is drained from the start, and its sealed child 5 one second after it is assigned. Without an answer of
     * the early checks, the regular polls after 2 and 4 s find them, and each find starts the polls again: they come
     * after 6, 10 and 18 s. With an early find of 0, the poll after 2 s already finds 5, and the next ones come after
     * 4, 8, 16 and 32 s. So the independent segment 3 can be found sooner or later than without the early checks.
     */
    @Test(dataProvider = "drainsAfterAnotherLineage")
    public void testEarlyFindMovesTheLaterRegularPolls(boolean earlyChecksAnswer, long drainedAtMs, long foundAtMs)
            throws Exception {
        VirtualTimer timer = new VirtualTimer();
        AtomicLong child5AssignedAtMs = new AtomicLong(Long.MAX_VALUE);
        List<Long> checksOfSegment3 = new ArrayList<>();
        SegmentLayout layout = initialLayout.splitSegment(0, 0L).splitSegment(5, 0L).splitSegment(3, 0L);
        SubscriptionCoordinator c = orderedCoordinator(timer, layout, "test-sub", (segment, sub) -> {
            if (timer.nowMs < 1500 && !earlyChecksAnswer) {
                return CompletableFuture.failedFuture(new IllegalStateException("failed on purpose"));
            }
            return CompletableFuture.completedFuture(switch ((int) segment.segmentId()) {
                case 0 -> {
                    child5AssignedAtMs.set(timer.nowMs);
                    yield true;
                }
                case 5 -> timer.nowMs - 1000 >= child5AssignedAtMs.get();
                default -> {
                    checksOfSegment3.add(timer.nowMs);
                    yield timer.nowMs >= drainedAtMs;
                }
            });
        });
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        timer.advanceTo(100_000);
        assertThat(checksOfSegment3.get(checksOfSegment3.size() - 1)).as("the check that finds segment 3 drained")
                .isBetween(foundAtMs * 95 / 100, foundAtMs * 105 / 100);
        assertThat(assignedTo(c, "consumer-1")).doesNotContain(0L, 3L, 5L);
    }

    /** An early find counts only for the poll that starts after it: not for one under way, nor for a later series. */
    @Test
    public void testEarlyFindCountsOnlyForTheNextRegularPoll() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        CompletableFuture<Boolean> slowPoll = new CompletableFuture<>();
        List<Long> checksOfSegment0 = new ArrayList<>();
        SubscriptionCoordinator c = orderedCoordinator(timer, initialLayout, "test-sub", (segment, sub) -> {
            if (segment.segmentId() != 0) {
                return CompletableFuture.completedFuture(true);
            }
            checksOfSegment0.add(timer.nowMs);
            return checksOfSegment0.size() == 4 ? slowPoll : CompletableFuture.completedFuture(false);
        });
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        SegmentLayout layout = initialLayout.splitSegment(0, 0L);
        c.onLayoutChange(layout).get();
        timer.advanceTo(2100);
        assertThat(checksOfSegment0).as("three early checks, and a poll that is under way").hasSize(4);

        // Segment 1 is found drained 0.25 s after its split, while the poll waits for its answer.
        layout = layout.splitSegment(1, 0L);
        c.onLayoutChange(layout).get();
        timer.advanceTo(3000);
        slowPoll.complete(false);
        timer.advanceTo(4200);
        assertThat(checksOfSegment0).as("the next poll comes 2 s after the second split").hasSize(5);
        timer.advanceTo(6300);
        assertThat(checksOfSegment0).as("the early find is this poll's progress: the next comes after 2 s").hasSize(6);

        // Another subscription: the early check finds the only sealed segment drained, so the poll has nothing to do.
        c.close();
        timer.advanceTo(60_000);
        List<Long> checksOfSegment3 = new ArrayList<>();
        SubscriptionCoordinator other = orderedCoordinator(timer, initialLayout, "other-sub", (segment, sub) -> {
            if (segment.segmentId() == 3) {
                checksOfSegment3.add(timer.nowMs);
            }
            return CompletableFuture.completedFuture(segment.segmentId() != 3);
        });
        other.registerConsumer("consumer-1", 1L, openCnx()).get();
        layout = initialLayout.splitSegment(0, 0L);
        other.onLayoutChange(layout).get();
        timer.advanceTo(100_000);
        other.onLayoutChange(layout.splitSegment(3, 0L)).get();
        // Early checks, then polls after 2 and 6 s with 5 % of jitter
        timer.advanceTo(105_600);
        assertThat(checksOfSegment3).hasSize(4);
        timer.advanceTo(106_300);
        assertThat(checksOfSegment3).hasSize(5);
    }

    /** Slow answers move the early checks back, but none starts once the regular poll has. */
    @Test
    public void testNoEarlyCheckAfterTheFirstRegularPoll() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        CompletableFuture<Boolean> slow = new CompletableFuture<>();
        List<Long> checkTimes = new ArrayList<>();
        SubscriptionCoordinator c = orderedCoordinator(timer, initialLayout, "test-sub", (segment, sub) -> {
            checkTimes.add(timer.nowMs);
            return checkTimes.size() == 2 ? slow : CompletableFuture.completedFuture(false);
        });
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        c.onLayoutChange(initialLayout.splitSegment(0, 0L)).get();

        timer.advanceTo(1800);
        slow.complete(false);
        // The third early check would come at 2.3 s, the second regular poll comes at 6 s, with 5 % of jitter.
        timer.advanceTo(5600);
        assertThat(checkTimes).startsWith(250L, 500L).hasSize(3);
        assertThat(checkTimes.get(2)).isBetween(1900L, 2100L);
    }

    /** The topics that legacy segments wrap are terminated only after the layout of the migration is published. */
    @Test
    public void testNoEarlyCheckOfLegacySegments() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        SegmentLayout migrated = SegmentLayout.fromMetadata(ScalableTopicController.createMigratedMetadata(
                TopicName.get("persistent://tenant/ns/my-topic"), 2, 4, 4));
        SubscriptionCoordinator c = orderedCoordinator(timer, migrated, "test-sub",
                (segment, sub) -> CompletableFuture.completedFuture(true));
        c.registerConsumer("consumer-1", 1L, openCnx()).get();

        timer.advanceTo(1800);
        assertFalse(c.getBlockedSegmentIds().isEmpty());
        timer.advanceTo(2100);
        assertTrue(c.getBlockedSegmentIds().isEmpty());
    }

    /** The child of a merge waits for both parents, also when only one of them is found drained early. */
    @Test
    public void testMergedChildWaitsForBothParentsAfterAnEarlyCheck() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        Set<Long> drained = ConcurrentHashMap.newKeySet();
        drained.add(0L);
        SubscriptionCoordinator c = orderedCoordinator(timer, initialLayout, "test-sub",
                (segment, sub) -> CompletableFuture.completedFuture(drained.contains(segment.segmentId())));
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        c.onLayoutChange(initialLayout.mergeSegments(0, 1, 0L)).get();

        timer.advanceTo(499);
        assertEquals(assignedTo(c, "consumer-1"), Set.of(1L, 2L, 3L));
        drained.add(1L);
        timer.advanceTo(500);
        assertEquals(assignedTo(c, "consumer-1"), Set.of(2L, 3L, 4L));
    }

    /**
     * The early checks add at most three requests per undrained segment and subscription: for all sealed segments
     * when the first consumer joins, for the newly sealed ones at a layout change. Further consumers add none.
     */
    @Test
    public void testNumberOfEarlyChecksIsBounded() throws Exception {
        int subscriptions = 20;
        int sealed = 32;
        SegmentLayout layout = SegmentLayout.fromMetadata(
                ScalableTopicController.createInitialMetadata(sealed + 1, 4, Map.of()));
        for (int i = 0; i < sealed; i++) {
            layout = layout.splitSegment(i, 0L);
        }
        VirtualTimer timer = new VirtualTimer();
        AtomicInteger checks = new AtomicInteger();
        List<SubscriptionCoordinator> coordinators = new ArrayList<>();
        for (int i = 0; i < subscriptions; i++) {
            SubscriptionCoordinator c = orderedCoordinator(timer, layout, "sub-" + i, (segment, sub) -> {
                checks.incrementAndGet();
                return CompletableFuture.completedFuture(false);
            });
            coordinators.add(c);
            for (int consumer = 0; consumer < 10; consumer++) {
                c.registerConsumer("consumer-" + consumer, consumer, openCnx()).get();
            }
        }
        timer.advanceTo(1800);
        assertEquals(checks.get(), 3 * sealed * subscriptions);

        // The regular polls come 2, 6, 14 and 30 s after the first consumer, with 5 % of jitter
        timer.advanceTo(20_000);
        assertEquals(checks.get(), 6 * sealed * subscriptions);

        SegmentLayout afterSplit = layout.splitSegment(sealed, 0L);
        for (SubscriptionCoordinator c : coordinators) {
            c.onLayoutChange(afterSplit).get();
        }
        timer.advanceTo(21_800);
        assertEquals(checks.get(), 6 * sealed * subscriptions + 3 * subscriptions);
    }

    /** Each further consumer starts the regular poll again, but not the early checks, and doesn't delay them. */
    @Test
    public void testJoiningConsumersDoNotDelayTheEarlyChecks() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        SubscriptionCoordinator c = orderedCoordinator(timer, initialLayout.splitSegment(0, 0L), "test-sub",
                (segment, sub) -> CompletableFuture.completedFuture(timer.nowMs >= 900));
        for (int i = 0; i < 5; i++) {
            timer.advanceTo(i * 200);
            c.registerConsumer("consumer-" + i, i, openCnx()).get();
        }
        timer.advanceTo(999);
        assertFalse(c.getBlockedSegmentIds().isEmpty());
        timer.advanceTo(1000);
        assertTrue(c.getBlockedSegmentIds().isEmpty());
    }

    @Test
    public void testNoEarlyCheckAfterClose() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        AtomicInteger checks = new AtomicInteger();
        SubscriptionCoordinator c = orderedCoordinator(timer, initialLayout, "test-sub", (segment, sub) -> {
            checks.incrementAndGet();
            return CompletableFuture.completedFuture(false);
        });
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        c.onLayoutChange(initialLayout.splitSegment(0, 0L)).get();
        timer.advanceTo(300);
        assertEquals(checks.get(), 1);

        c.close();
        timer.advanceTo(60_000);
        assertEquals(checks.get(), 1);
    }

    /** The backlog falls steadily: the segment is found drained soon after it is, not at the next regular poll. */
    @Test
    public void testAdditionalChecksFollowTheProgress() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        SubscriptionCoordinator c = coordinatorWithBacklogs(timer, initialLayout.splitSegment(0, 0L), permits(true),
                (segment, sub) -> completed(steady(timer, 200_000)));
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        timer.advanceTo(199_999);
        assertFalse(c.getBlockedSegmentIds().isEmpty());
        timer.advanceTo(202_700);
        assertTrue(c.getBlockedSegmentIds().isEmpty(), "the regular polls come after about 126 and 254 s");
    }

    @DataProvider(name = "withoutProgress")
    public Object[][] withoutProgress() {
        Function<VirtualTimer, Long> still = timer -> 1000L;
        Function<VirtualTimer, Long> rising = timer -> 1000 + timer.nowMs;
        Function<VirtualTimer, Long> unknown = timer -> null;
        return new Object[][]{{still}, {rising}, {unknown}};
    }

    /** Without progress there are only the early checks and the polls after about 2, 6, 14, 30, 62, 126 and 254 s. */
    @Test(dataProvider = "withoutProgress")
    public void testNoAdditionalChecksWithoutProgress(Function<VirtualTimer, Long> backlog) throws Exception {
        VirtualTimer timer = new VirtualTimer();
        AtomicInteger checks = new AtomicInteger();
        SubscriptionCoordinator c = coordinatorWithBacklogs(timer, initialLayout.splitSegment(0, 0L), permits(true),
                (segment, sub) -> {
                    checks.incrementAndGet();
                    return completed(backlog.apply(timer));
                });
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        timer.advanceTo(300_000);
        assertEquals(checks.get(), 3 + 7);
    }

    /**
     * The backlog stands still from 150 s on. An additional check has seen its fall before the poll after 254 s does,
     * which still starts a series: the backlog has fallen since the poll before. The pauses are 30, 60 and 120 s. The
     * poll after 510 s sees no fall and starts none.
     */
    @Test
    public void testPauseDoublesDuringAStandstill() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        List<Long> checkTimes = new ArrayList<>();
        SubscriptionCoordinator c = coordinatorWithBacklogs(timer, initialLayout.splitSegment(0, 0L), permits(true),
                (segment, sub) -> {
                    checkTimes.add(timer.nowMs);
                    return completed(1000 + Math.max(0, 150_000 - timer.nowMs) / 100);
                });
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        timer.advanceTo(900_000);
        List<Long> sinceThePoll = checkTimes.subList(checkTimes.size() - 5, checkTimes.size());
        assertThat(sinceThePoll.get(0)).isBetween(241_000L, 267_000L);
        assertThat(sinceThePoll.get(4)).isBetween(484_000L, 536_000L);
        assertThat(sinceThePoll.get(1) - sinceThePoll.get(0)).isBetween(28_500L, 31_500L);
        assertThat(sinceThePoll.get(2) - sinceThePoll.get(1)).isBetween(57_000L, 63_000L);
        assertThat(sinceThePoll.get(3) - sinceThePoll.get(2)).isBetween(114_000L, 126_000L);
    }

    /** A segment without an answer keeps its last backlog, with which the next answer is compared. */
    @Test
    public void testUnknownBacklogKeepsThePreviousOne() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        SubscriptionCoordinator c = coordinatorWithBacklogs(timer, initialLayout.splitSegment(0, 0L), permits(true),
                (segment, sub) -> timer.nowMs > 50_000 && timer.nowMs < 100_000
                        ? CompletableFuture.failedFuture(new IllegalStateException("test"))
                        : completed(steady(timer, 200_000)));
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        timer.advanceTo(202_700);
        assertTrue(c.getBlockedSegmentIds().isEmpty(), "the poll after about 62 s failed, the one after 126 s didn't");
    }

    /**
     * The regular polls come at the same times as without the additional checks, also when one of these finds a
     * drained segment, until the next poll counts that find as its own and starts again.
     */
    @Test
    public void testAdditionalChecksDoNotMoveTheRegularPolls() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        List<Long> additional = new ArrayList<>();
        RateLimiter permits = mock(RateLimiter.class);
        when(permits.tryAcquire(anyInt())).thenAnswer(__ -> additional.add(timer.nowMs));
        List<Long> regular = new ArrayList<>();
        SubscriptionCoordinator c = coordinatorWithBacklogs(timer,
                initialLayout.splitSegment(0, 0L).splitSegment(1, 0L), permits, (segment, sub) -> {
                    if (segment.segmentId() == 0) {
                        return completed(steady(timer, 200_000));
                    }
                    if (!additional.contains(timer.nowMs)) {
                        regular.add(timer.nowMs);
                    }
                    return completed(1000L);
                });
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        timer.advanceTo(203_000);
        assertThat(c.getBlockedSegmentIds()).as("only the children of segment 1").hasSize(2);
        timer.advanceTo(276_000);
        long[] expectedMs = {250, 500, 1000, 2000, 6000, 14_000, 30_000, 62_000, 126_000, 254_000, 256_000, 260_000};
        assertThat(regular).hasSizeGreaterThanOrEqualTo(expectedMs.length);
        for (int i = 0; i < expectedMs.length; i++) {
            assertThat(regular.get(i)).isBetween(expectedMs[i] * 94 / 100, expectedMs[i] * 106 / 100);
        }
    }

    /** Without permits nothing is sent, and the next attempt follows after the same pause, here 30 s. */
    @Test
    public void testAdditionalChecksNeedPermits() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        AtomicInteger checks = new AtomicInteger();
        List<Long> refusals = new ArrayList<>();
        RateLimiter permits = mock(RateLimiter.class);
        when(permits.tryAcquire(1)).thenAnswer(__ -> !refusals.add(timer.nowMs));
        SubscriptionCoordinator c = coordinatorWithBacklogs(timer, initialLayout.splitSegment(0, 0L), permits,
                (segment, sub) -> {
                    checks.incrementAndGet();
                    return completed(steady(timer, 200_000));
                });
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        timer.advanceTo(200_000);
        assertEquals(checks.get(), 3 + 6);
        int last = refusals.size() - 1;
        assertThat(refusals.get(last) - refusals.get(last - 1)).isBetween(28_500L, 31_500L);

        when(permits.tryAcquire(1)).thenReturn(true);
        timer.advanceTo(231_600);
        assertTrue(c.getBlockedSegmentIds().isEmpty(), "the next regular poll comes after about 254 s");
    }

    /** The answer of an additional check is ignored if a regular poll has started since the check was sent. */
    @Test
    public void testAnswerThatARegularPollHasOvertakenIsIgnored() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        CompletableFuture<Long> late = new CompletableFuture<>();
        AtomicBoolean additional = new AtomicBoolean();
        AtomicBoolean asked = new AtomicBoolean();
        RateLimiter permits = mock(RateLimiter.class);
        when(permits.tryAcquire(1)).thenAnswer(__ -> !additional.getAndSet(true));
        SubscriptionCoordinator c = coordinatorWithBacklogs(timer, initialLayout.splitSegment(0, 0L), permits,
                (segment, sub) -> additional.get() && !asked.getAndSet(true) ? late
                        : completed(steady(timer, 200_000)));
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        timer.advanceTo(140_000);
        assertTrue(asked.get());
        late.complete(0L);
        assertFalse(c.getBlockedSegmentIds().isEmpty(), "the poll after about 126 s has asked since then");
    }

    /** A backlog that rises between two polls and then falls is no progress if it's higher than at the poll before. */
    @Test
    public void testNoAdditionalChecksIfTheBacklogHasRisenSinceThePoll() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        List<Long> additional = new ArrayList<>();
        RateLimiter permits = mock(RateLimiter.class);
        when(permits.tryAcquire(1)).thenAnswer(__ -> additional.add(timer.nowMs));
        // The poll after about 126 s starts a series. Its checks see 1100 entries, the poll after about 254 s 950
        SubscriptionCoordinator c = coordinatorWithBacklogs(timer, initialLayout.splitSegment(0, 0L), permits,
                (segment, sub) -> completed(timer.nowMs < 100_000 ? 1000L : !additional.isEmpty()
                        && timer.nowMs < 235_000 ? 1100L : timer.nowMs < 235_000 ? 900L : 950L));
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        timer.advanceTo(400_000);
        assertThat(additional).isNotEmpty().allMatch(timeMs -> timeMs < 235_000);
    }

    /** A poll that finds nothing left to check ends the series too, so it doesn't go on for a segment sealed later. */
    @Test
    public void testPollWithoutUndrainedSegmentsEndsTheAdditionalChecks() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        List<Long> additional = new ArrayList<>();
        RateLimiter permits = mock(RateLimiter.class);
        when(permits.tryAcquire(1)).thenAnswer(__ -> additional.add(timer.nowMs));
        // The second additional check, 90 s after the poll after about 126 s, finds the segment drained
        SegmentLayout layout = initialLayout.splitSegment(0, 0L);
        SubscriptionCoordinator c = coordinatorWithBacklogs(timer, layout, permits, (segment, sub) -> completed(
                segment.segmentId() != 0 || timer.nowMs < 100_000 ? 1000L : additional.size() < 2 ? 900L : 0L));
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        timer.advanceTo(275_000);
        assertThat(additional).hasSize(2);
        assertTrue(c.getBlockedSegmentIds().isEmpty());

        // Just before the next additional check, which was planned 120 s after the last one
        assertThat(timer.tasks).hasSize(1);
        timer.advanceTo(timer.tasks.peek().atMs() - 100);
        c.onLayoutChange(layout.splitSegment(1, 0L)).get();
        timer.advanceTo(timer.nowMs + 1000);
        assertThat(additional).hasSize(2);
    }

    /** Each segment that a check asks for needs a permit, also of a subscription with more of them than there are. */
    @Test
    public void testPermitsForEachSegment() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        RateLimiter permits = permits(true);
        SubscriptionCoordinator c = coordinatorWithBacklogs(timer,
                initialLayout.splitSegment(0, 0L).splitSegment(1, 0L), permits,
                (segment, sub) -> completed(steady(timer, 200_000)));
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        timer.advanceTo(190_000);
        verify(permits, atLeastOnce()).tryAcquire(2);
        verify(permits, never()).tryAcquire(1);
    }

    /** The estimate at a poll is made from the last additional check, which tells the current speed. */
    @Test
    public void testPauseFollowsTheCurrentSpeed() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        List<Long> additional = new ArrayList<>();
        RateLimiter permits = mock(RateLimiter.class);
        when(permits.tryAcquire(1)).thenAnswer(__ -> additional.add(timer.nowMs));
        List<Long> regular = new ArrayList<>();
        // Falls slowly at first, and 100 times as fast from 200 s on: drained after 285 s
        SubscriptionCoordinator c = coordinatorWithBacklogs(timer, initialLayout.splitSegment(0, 0L), permits,
                (segment, sub) -> {
                    if (!additional.contains(timer.nowMs)) {
                        regular.add(timer.nowMs);
                    }
                    return completed(timer.nowMs < 200_000 ? 850_000 + (200_000 - timer.nowMs) / 10
                            : 10 * Math.max(0, 285_000 - timer.nowMs));
                });
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        timer.advanceTo(300_000);
        long pollMs = regular.stream().filter(timeMs -> timeMs > 235_000).findFirst().orElseThrow();
        long nextMs = additional.stream().filter(timeMs -> timeMs > pollMs).findFirst().orElseThrow();
        double halfOfTheRestMs = (285_000 - pollMs) / 2.0;
        assertThat((double) nextMs - pollMs).isBetween(halfOfTheRestMs * 0.94, halfOfTheRestMs * 1.06);
    }

    @Test
    public void testAnswerAfterCloseIsIgnored() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        CompletableFuture<Long> late = new CompletableFuture<>();
        AtomicBoolean additional = new AtomicBoolean();
        RateLimiter permits = mock(RateLimiter.class);
        when(permits.tryAcquire(1)).thenAnswer(__ -> {
            additional.set(true);
            return true;
        });
        SubscriptionCoordinator c = coordinatorWithBacklogs(timer, initialLayout.splitSegment(0, 0L), permits,
                (segment, sub) -> additional.get() ? late : completed(steady(timer, 200_000)));
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        for (int i = 0; i < 100 && !additional.get(); i++) {
            timer.advanceTo(timer.tasks.peek().atMs());
        }
        assertTrue(additional.get());
        c.close();
        late.complete(0L);
        assertFalse(c.getBlockedSegmentIds().isEmpty());
        assertTrue(timer.tasks.isEmpty());
    }

    @Test
    public void testNoAdditionalChecksAfterClose() throws Exception {
        VirtualTimer timer = new VirtualTimer();
        AtomicInteger checks = new AtomicInteger();
        SubscriptionCoordinator c = coordinatorWithBacklogs(timer, initialLayout.splitSegment(0, 0L), permits(true),
                (segment, sub) -> {
                    checks.incrementAndGet();
                    return completed(steady(timer, 200_000));
                });
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        timer.advanceTo(140_000);
        int before = checks.get();
        c.close();
        assertTrue(timer.tasks.isEmpty());
        timer.advanceTo(300_000);
        assertEquals(checks.get(), before);
    }

    /** A backlog of 100,000 entries that falls steadily until the segment is drained. */
    private static long steady(VirtualTimer timer, long drainedAtMs) {
        return (long) Math.ceil(Math.max(0, drainedAtMs - timer.nowMs) * 100_000.0 / drainedAtMs);
    }

    private static CompletableFuture<Long> completed(Long backlog) {
        return CompletableFuture.completedFuture(backlog);
    }

    private static RateLimiter permits(boolean granted) {
        RateLimiter permits = mock(RateLimiter.class);
        when(permits.tryAcquire(anyInt())).thenReturn(granted);
        return permits;
    }

    private SubscriptionCoordinator coordinatorWithBacklogs(VirtualTimer timer, SegmentLayout layout,
                                                            RateLimiter permits, SegmentDrainChecker checker) {
        SubscriptionCoordinator c = new SubscriptionCoordinator("test-sub", topicName, layout, resources,
                timer.scheduler, Duration.ofMinutes(5), checker, Duration.ofSeconds(2), Duration.ofSeconds(900));
        c.progressCheckPermits = permits;
        c.nanoTime = timer::nanoTime;
        return c;
    }

    private SubscriptionCoordinator orderedCoordinator(VirtualTimer timer, SegmentLayout layout, String subscription,
                                                       DrainedAnswer checker) {
        return new SubscriptionCoordinator(subscription, topicName, layout, resources, timer.scheduler,
                Duration.ofMinutes(5), checker == null ? null : drainChecker(checker), Duration.ofSeconds(2),
                Duration.ofSeconds(900));
    }

    /** Whether a segment is drained, for the tests that don't look at how far it is. */
    private interface DrainedAnswer {
        CompletableFuture<Boolean> isDrained(SegmentInfo segment, String subscription);
    }

    private static SegmentDrainChecker drainChecker(DrainedAnswer answer) {
        return (segment, sub) -> answer.isDrained(segment, sub).thenApply(drained -> drained ? 0L : 1L);
    }

    /** A scheduler whose tasks run in the test's thread, when the test moves the time forward. */
    private static class VirtualTimer {
        private record Task(long atMs, long order, Runnable action) {
        }

        private final PriorityQueue<Task> tasks =
                new PriorityQueue<>(Comparator.comparingLong(Task::atMs).thenComparingLong(Task::order));
        private final ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        private long nowMs;
        private long scheduled;

        VirtualTimer() {
            when(scheduler.schedule(any(Runnable.class), anyLong(), any())).thenAnswer(call -> {
                long delayMs = call.<TimeUnit>getArgument(2).toMillis(call.getArgument(1));
                Task task = new Task(nowMs + delayMs, scheduled++, call.getArgument(0));
                tasks.add(task);
                ScheduledFuture<?> future = mock(ScheduledFuture.class);
                when(future.cancel(false)).thenAnswer(__ -> tasks.remove(task));
                return future;
            });
        }

        long nanoTime() {
            return TimeUnit.MILLISECONDS.toNanos(nowMs);
        }

        void advanceTo(long timeMs) {
            while (!tasks.isEmpty() && tasks.peek().atMs() <= timeMs) {
                Task task = tasks.poll();
                nowMs = task.atMs();
                task.action().run();
            }
            nowMs = timeMs;
        }
    }

    /**
     * close() during an in-flight poll must prevent the {@code whenComplete} rearm path
     * from scheduling a new task — otherwise the controller goes away while a stale
     * drain check is queued for execution.
     */
    @Test
    public void testCloseRaceWithInFlightPollDoesNotLeakRearm() throws Exception {
        // Drain checker that blocks until released — gives us a deterministic in-flight
        // window that overlaps with close().
        CompletableFuture<Boolean> blocking = new CompletableFuture<>();
        java.util.concurrent.atomic.AtomicInteger checks = new java.util.concurrent.atomic.AtomicInteger();
        DrainedAnswer checker = (segment, sub) -> {
            checks.incrementAndGet();
            return blocking;
        };
        SubscriptionCoordinator c = new SubscriptionCoordinator("test-sub",
                topicName, initialLayout.splitSegment(0, 0L), resources, scheduler,
                Duration.ofMillis(200), drainChecker(checker), Duration.ofMillis(20), Duration.ofSeconds(1));
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        // Wait until at least one poll has started.
        Awaitility.await().atMost(2, TimeUnit.SECONDS).until(() -> checks.get() >= 1);

        c.close();
        // Release the in-flight check after close — its whenComplete will run with
        // closed=true and must NOT schedule another task.
        blocking.complete(false);

        int countAfterClose = checks.get();
        Thread.sleep(200);
        assertEquals(checks.get(), countAfterClose,
                "no further drain checks should fire after close()");
    }

    /**
     * On controller-leader failover the restore path creates a coordinator without
     * knowing the consumer type (not yet persisted in metadata). It must default to
     * <em>no parent-drain enforcement</em> — picking STREAM as a "conservative default"
     * would deadlock CHECKPOINT subscriptions, whose parents never report drained.
     */
    @Test
    public void testRestoredCoordinatorStartsWithoutParentDrainOrdering() throws Exception {
        // restoreConsumers installs a session and computes assignment immediately. With
        // no drain checker the active children of the (sealed) split parent are eligible
        // right away.
        coordinator.restoreConsumers(java.util.List.of("consumer-1"));
        SegmentLayout afterSplit = initialLayout.splitSegment(0, 0L);
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.onLayoutChange(afterSplit).get();
        ConsumerAssignment a = findByName(result, "consumer-1");
        assertNotNull(a);
        Set<Long> assigned = new HashSet<>(segmentIds(a));
        // 4 active + 1 sealed + 2 split children — restore-path coordinator has no
        // checker so children are NOT held back.
        assertEquals(assigned.size(), 6,
                "restored coordinator (no drain checker) must hand out every DAG segment "
                        + "right away to avoid deadlocking CHECKPOINT/QUEUE subs, got "
                        + assigned);
    }

    /**
     * After a STREAM consumer reconnects to a restored coordinator, the controller is
     * expected to install a real drain checker via
     * {@link SubscriptionCoordinator#installDrainChecker(SegmentDrainChecker)}. Once
     * installed, parent-drain ordering kicks in: children of an un-drained parent get
     * filtered out of the next assignment.
     */
    @Test
    public void testInstallDrainCheckerAfterRestoreEnablesOrdering() throws Exception {
        coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
        SegmentLayout afterSplit = initialLayout.splitSegment(0, 0L);
        coordinator.onLayoutChange(afterSplit).get();
        // No checker yet → all 6 segments assigned.
        assertEquals(segmentIds(findByName(coordinator.currentAssignment(), "consumer-1")).size(),
                6);

        // Install a checker that says "nothing is drained" → children of segment 0 must
        // disappear from the next assignment.
        Set<Long> drained = ConcurrentHashMap.newKeySet();
        coordinator.installDrainChecker((segment, sub) ->
                CompletableFuture.completedFuture(drained.contains(segment.segmentId()) ? 0L : 1L));
        Set<Long> assigned = new HashSet<>(segmentIds(
                findByName(coordinator.currentAssignment(), "consumer-1")));
        // Parent stays (sealed always assignable); children of 0 are blocked.
        assertTrue(assigned.contains(0L) && assigned.contains(1L) && assigned.contains(2L)
                        && assigned.contains(3L),
                "sealed parent + initial active segments must remain, got " + assigned);
        assertEquals(assigned.size(), 4,
                "active children of un-drained parent must be filtered after install, got "
                        + assigned);
    }

    @Test
    public void testEmptyAfterAllConsumersRemoved() throws Exception {
        coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.unregisterConsumer("consumer-1", 1L).get();

        assertTrue(result.isEmpty());
        assertTrue(coordinator.getConsumers().isEmpty());
    }

    @Test
    public void testAssignmentDeterminism() throws Exception {
        coordinator.registerConsumer("consumer-a", 1L, openCnx()).get();
        Map<ConsumerSession, ConsumerAssignment> result1 =
                coordinator.registerConsumer("consumer-b", 2L, openCnx()).get();

        SubscriptionCoordinator coordinator2 = new SubscriptionCoordinator("test-sub", topicName,
                initialLayout, resources, scheduler, Duration.ofMillis(200));
        coordinator2.registerConsumer("consumer-a", 1L, openCnx()).get();
        Map<ConsumerSession, ConsumerAssignment> result2 =
                coordinator2.registerConsumer("consumer-b", 2L, openCnx()).get();

        assertEquals(segmentIds(findByName(result1, "consumer-a")),
                segmentIds(findByName(result2, "consumer-a")));
        assertEquals(segmentIds(findByName(result1, "consumer-b")),
                segmentIds(findByName(result2, "consumer-b")));
    }

    // --- Session lifecycle tests ---

    @Test
    public void testReconnectWithinGracePeriodPreservesAssignment() throws Exception {
        TransportCnx cnx1 = openCnx();
        coordinator.registerConsumer("consumer-1", 1L, cnx1).get();
        coordinator.registerConsumer("consumer-2", 2L, openCnx()).get();

        // consumer-1 drops
        coordinator.onConsumerDisconnect("consumer-1", cnx1);
        assertEquals(coordinator.getConsumers().size(), 2,
                "session should still be tracked during grace period");

        // Reconnect within the grace period with a new connection
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.registerConsumer("consumer-1", 99L, openCnx()).get();

        assertEquals(result.size(), 2);
        assertEquals(findByName(result, "consumer-1").assignedSegments().size(), 2);
        assertEquals(findByName(result, "consumer-2").assignedSegments().size(), 2);

        // The session was not recreated — still 2 consumers, and consumer-1 is reconnected
        ConsumerSession reconnected = coordinator.getConsumers().stream()
                .filter(s -> s.getConsumerName().equals("consumer-1"))
                .findFirst().orElseThrow();
        assertTrue(reconnected.isConnected());
        assertEquals(reconnected.getConsumerId(), 99L);
    }

    @Test
    public void testExpiredSessionIsEvictedAfterGracePeriod() {
        TransportCnx cnx1 = openCnx();
        coordinator.registerConsumer("consumer-1", 1L, cnx1).join();
        coordinator.registerConsumer("consumer-2", 2L, openCnx()).join();
        assertEquals(coordinator.getConsumers().size(), 2);

        coordinator.onConsumerDisconnect("consumer-1", cnx1);

        // Grace period is 200ms in tests — wait for eviction
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            Set<ConsumerSession> active = coordinator.getConsumers();
            assertEquals(active.size(), 1);
            assertEquals(active.iterator().next().getConsumerName(), "consumer-2");
        });
    }

    @Test
    public void testQueuedExpiryDoesNotEvictAReconnectedConsumerOnItsNextDisconnect() throws Exception {
        CompletableFuture<Supplier<CompletableFuture<Void>>> queued = new CompletableFuture<>();
        coordinator.setEvictionScheduler(queued::complete);
        TransportCnx first = openCnx();
        coordinator.registerConsumer("a", 1L, first).get();
        coordinator.onConsumerDisconnect("a", first);
        var expiry = queued.get(5, TimeUnit.SECONDS);

        TransportCnx second = openCnx();
        coordinator.registerConsumer("a", 2L, second).get();
        coordinator.onConsumerDisconnect("a", second);
        expiry.get().get(5, TimeUnit.SECONDS);

        assertThat(coordinator.getConsumers()).extracting(ConsumerSession::getConsumerId).containsExactly(2L);
        verify(resources, never()).unregisterConsumerAsync(any(), anyString(), anyString());
    }

    @Test
    public void testCloseOfPreviousConnectionAfterReconnectIsIgnored() throws Exception {
        TransportCnx previousCnx = openCnx();
        TransportCnx currentCnx = openCnx();
        coordinator.registerConsumer("consumer-1", 1L, previousCnx).get();
        // The consumer registers again on a new connection, keeping its consumer id as the Java
        // client does, before the broker notices that the previous connection is gone.
        coordinator.registerConsumer("consumer-1", 1L, currentCnx).get();
        clearInvocations(currentCnx);

        // Only now does the previous connection close.
        coordinator.onConsumerDisconnect("consumer-1", previousCnx);

        ConsumerSession session = coordinator.getConsumers().iterator().next();
        assertThat(session.isConnected())
                .as("the session is attached to the new connection, which is still open")
                .isTrue();
        assertThat(session.getCnx()).as("the session's connection").isSameAs(currentCnx);
        assertThat((Object) session.getGraceTimer()).as("no grace period must start").isNull();

        // The consumer still gets the rebalance that a new consumer causes.
        coordinator.registerConsumer("consumer-2", 2L, openCnx()).get();
        verify(currentCnx).sendScalableConsumerAssignment(eq(1L), any());

        // The close of the connection the session is attached to still starts the grace period.
        coordinator.onConsumerDisconnect("consumer-1", currentCnx);
        assertThat(session.isConnected()).as("the session once its own connection closed").isFalse();
        assertThat((Object) session.getGraceTimer()).as("the grace period timer").isNotNull();
    }

    @Test
    public void testClosedCoordinatorNeitherRegistersNorPushes() {
        TransportCnx cnx1 = openCnx();
        coordinator.registerConsumer("consumer-1", 1L, cnx1).join();
        CompletableFuture<Void> persisted = new CompletableFuture<>();
        when(resources.registerConsumerAsync(any(), anyString(), eq("consumer-2"))).thenReturn(persisted);
        TransportCnx cnx2 = openCnx();
        CompletableFuture<Map<ConsumerSession, ConsumerAssignment>> inFlight =
                coordinator.registerConsumer("consumer-2", 2L, cnx2);

        // The controller stops serving as the leader while consumer-2 registers.
        coordinator.close();
        clearInvocations(cnx1);
        persisted.complete(null);
        coordinator.onLayoutChange(initialLayout.splitSegment(0, System.currentTimeMillis()));

        assertThatThrownBy(inFlight::join).as("the registration completing after close")
                .hasCauseInstanceOf(NotControllerLeaderException.class);
        assertThatThrownBy(coordinator.registerConsumer("consumer-3", 3L, openCnx())::join)
                .as("a registration after close").hasCauseInstanceOf(NotControllerLeaderException.class);
        verify(cnx1, never()).sendScalableConsumerAssignment(anyLong(), any());
        verify(cnx2, never()).sendScalableConsumerAssignment(anyLong(), any());
    }

    @Test
    public void testClosedCoordinatorDoesNotEvictExpiredSession() {
        TransportCnx cnx1 = openCnx();
        coordinator.registerConsumer("consumer-1", 1L, cnx1).join();
        coordinator.onConsumerDisconnect("consumer-1", cnx1);

        // The controller stops serving as the leader: the session is the next leader's to restore.
        coordinator.close();

        // Past the 200ms grace period, the persisted registration must still be there.
        Awaitility.await().during(1, TimeUnit.SECONDS).atMost(2, TimeUnit.SECONDS).untilAsserted(() ->
                verify(resources, never()).unregisterConsumerAsync(topicName, "test-sub", "consumer-1"));
    }

    @Test
    public void testRestoreConsumersInstallsDisconnectedSessions() {
        Map<ConsumerSession, ConsumerAssignment> assignments =
                coordinator.restoreConsumers(List.of("consumer-1", "consumer-2"));

        assertEquals(assignments.size(), 2);
        assertEquals(coordinator.getConsumers().size(), 2);
        // Restored sessions start in the disconnected state
        for (ConsumerSession session : coordinator.getConsumers()) {
            assertFalse(session.isConnected());
            assertNotNull(session.getGraceTimer());
        }
    }

    @Test
    public void testRestoredConsumerResumesAssignmentOnReconnect() throws Exception {
        coordinator.restoreConsumers(List.of("consumer-1", "consumer-2"));

        // Reconnect consumer-1 — it should find its existing session and reuse the assignment
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.registerConsumer("consumer-1", 42L, openCnx()).get();

        assertEquals(result.size(), 2);
        assertEquals(findByName(result, "consumer-1").assignedSegments().size(), 2);

        ConsumerSession reconnected = coordinator.getConsumers().stream()
                .filter(s -> s.getConsumerName().equals("consumer-1"))
                .findFirst().orElseThrow();
        assertTrue(reconnected.isConnected());
    }

    // --- PIP-486 entry-bucket assignment ---

    @Test
    public void testSingleBucketSegmentsHaveNoBucketRanges() throws Exception {
        // The default 4-segment layout is N=1 per segment: each whole segment is assigned to one
        // consumer with empty bucketRanges (single-active / Exclusive).
        Map<ConsumerSession, ConsumerAssignment> result =
                coordinator.registerConsumer("consumer-1", 1L, openCnx()).get();
        for (ConsumerAssignment.AssignedSegment seg : findByName(result, "consumer-1").assignedSegments()) {
            assertTrue(seg.bucketRanges().isEmpty());
        }
    }

    @Test
    public void testLoneConsumerOwnsBucketedSegmentWhole() throws Exception {
        // One segment with N=4 entry-buckets, one consumer: no surplus, so the segment stays whole
        // (empty bucketRanges -> Exclusive single-active dispatch).
        SubscriptionCoordinator c = bucketedCoordinator();
        Map<ConsumerSession, ConsumerAssignment> result =
                c.registerConsumer("consumer-1", 1L, openCnx()).get();

        ConsumerAssignment assignment = findByName(result, "consumer-1");
        assertEquals(assignment.assignedSegments().size(), 1);
        assertTrue(assignment.assignedSegments().get(0).bucketRanges().isEmpty());
    }

    @Test
    public void testSurplusConsumersFanOutBucketedSegment() throws Exception {
        // One segment with N=4 entry-buckets, two consumers: the surplus consumer shares the
        // segment. Every sharer carries the segment's FULL bucket boundary list (identical for
        // all) — which buckets each consumer owns is decided broker-side by the segment
        // dispatcher, and handoffs drain broker-side.
        SubscriptionCoordinator c = bucketedCoordinator();
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        Map<ConsumerSession, ConsumerAssignment> result =
                c.registerConsumer("consumer-2", 2L, openCnx()).get();

        assertEquals(result.size(), 2);
        for (ConsumerAssignment assignment : result.values()) {
            assertEquals(assignment.assignedSegments().size(), 1);
            ConsumerAssignment.AssignedSegment seg = assignment.assignedSegments().get(0);
            assertEquals(seg.segmentId(), 0);
            assertEquals(seg.bucketRanges(), List.of(
                HashRange.of(0x0000, 0x3FFF), HashRange.of(0x4000, 0x7FFF),
                HashRange.of(0x8000, 0xBFFF), HashRange.of(0xC000, 0xFFFF)));
        }
    }

    @Test
    public void testFanOutCapsAtBucketCountAndLeavesRestIdle() throws Exception {
        // One segment with N=4 entry-buckets, five consumers: four sharers (each carrying the full
        // boundary list); the fifth exceeds the segment's bucket capacity and stays idle.
        SubscriptionCoordinator c = bucketedCoordinator();
        for (int i = 1; i <= 4; i++) {
            c.registerConsumer("consumer-" + i, i, openCnx()).get();
        }
        Map<ConsumerSession, ConsumerAssignment> result =
                c.registerConsumer("consumer-5", 5L, openCnx()).get();

        assertEquals(result.size(), 5);
        int idle = 0;
        int sharers = 0;
        for (ConsumerAssignment assignment : result.values()) {
            if (assignment.assignedSegments().isEmpty()) {
                idle++;
                continue;
            }
            sharers++;
            assertEquals(assignment.assignedSegments().get(0).bucketRanges(), List.of(
                HashRange.of(0x0000, 0x3FFF), HashRange.of(0x4000, 0x7FFF),
                HashRange.of(0x8000, 0xBFFF), HashRange.of(0xC000, 0xFFFF)));
        }
        assertEquals(idle, 1);
        assertEquals(sharers, 4);
    }

    @Test
    public void testCheckpointGroupNeverSharesSegment() throws Exception {
        // One segment with N=4 entry-buckets and three members of a CHECKPOINT group. A member reads
        // the segment through its own Reader, so instead of fanning out by entry-bucket the segment
        // goes whole to one member and the surplus members stay idle.
        SubscriptionCoordinator c = bucketedCoordinator();
        c.markCheckpointGroup();
        c.registerConsumer("consumer-1", 1L, openCnx()).get();
        c.registerConsumer("consumer-2", 2L, openCnx()).get();
        Map<ConsumerSession, ConsumerAssignment> result =
                c.registerConsumer("consumer-3", 3L, openCnx()).get();

        assertEquals(result.size(), 3);
        ConsumerAssignment owner = findByName(result, "consumer-1");
        assertEquals(owner.assignedSegments().size(), 1);
        assertTrue(owner.assignedSegments().get(0).bucketRanges().isEmpty());
        assertTrue(findByName(result, "consumer-2").assignedSegments().isEmpty());
        assertTrue(findByName(result, "consumer-3").assignedSegments().isEmpty());
    }

    @Test
    public void testRestoredCheckpointGroupNeverSharesSegmentOnReconnect() throws Exception {
        // Controller failover: the restored coordinator doesn't know its consumer type. The
        // controller marks the CHECKPOINT group before the first member's reconnect computes the
        // assignment it sends.
        SubscriptionCoordinator c = bucketedCoordinator();
        c.restoreConsumers(List.of("consumer-1", "consumer-2", "consumer-3"));
        c.markCheckpointGroup();
        Map<ConsumerSession, ConsumerAssignment> result =
                c.registerConsumer("consumer-2", 2L, openCnx()).get();

        assertEquals(findByName(result, "consumer-1").assignedSegments().size(), 1);
        assertTrue(findByName(result, "consumer-1").assignedSegments().get(0).bucketRanges().isEmpty());
        assertTrue(findByName(result, "consumer-2").assignedSegments().isEmpty());
        assertTrue(findByName(result, "consumer-3").assignedSegments().isEmpty());
    }

    @Test
    public void testOnlyAStreamSubscriptionCanShareSegmentsByEntryBucket() {
        // No drain checker: the consumer type is unknown (e.g. restored on failover), and the
        // subscription may be a checkpoint group.
        assertFalse(coordinator.canShareSegmentsByEntryBucket());
        // A STREAM register installs the drain checker.
        coordinator.installDrainChecker((segment, sub) -> CompletableFuture.completedFuture(0L));
        assertTrue(coordinator.canShareSegmentsByEntryBucket());
        // Once marked as a checkpoint group, the subscription gets whole segments only.
        coordinator.markCheckpointGroup();
        assertFalse(coordinator.canShareSegmentsByEntryBucket());
    }

    @Test
    public void testLegacySegmentIsAssignedTheTopicItWraps() throws Exception {
        // A regular-to-scalable migration (PIP-475) keeps the old topic as a sealed legacy parent, which
        // has no segment:// topic of its own.
        SubscriptionCoordinator c = new SubscriptionCoordinator("test-sub", topicName,
                SegmentLayout.fromMetadata(ScalableTopicController.createMigratedMetadata(
                        TopicName.get("persistent://tenant/ns/my-topic"), 0, 1)),
                resources, scheduler, Duration.ofMillis(200));

        ConsumerAssignment assignment = findByName(
                c.registerConsumer("consumer-1", 1L, openCnx()).get(), "consumer-1");

        assertEquals(assignment.assignedSegments().stream().collect(Collectors.toMap(
                        ConsumerAssignment.AssignedSegment::segmentId,
                        ConsumerAssignment.AssignedSegment::underlyingTopicName)),
                Map.of(0L, "persistent://tenant/ns/my-topic",
                        1L, "segment://tenant/ns/my-topic/0000-ffff-1"));
    }

    private SubscriptionCoordinator bucketedCoordinator() {
        // One segment carrying the whole default budget: N = 4 entry-buckets.
        return new SubscriptionCoordinator("test-sub", topicName,
                SegmentLayout.fromMetadata(ScalableTopicController.createInitialMetadata(1, 4, Map.of())),
                resources, scheduler, Duration.ofMillis(200));
    }

    // --- Helpers ---

    /**
     * PIP-486 review: a sealed parent must retire from the assignable set once drained.
     * Rollover topology (parent sealed with 4 buckets, same-range successor with 8), five
     * consumers: before the drain the parent's buckets cap the group at 4 owners (successor
     * gated, one consumer idle); after the drain every consumer moves to the successor and
     * none stays pinned to the dead parent.
     */
    @Test
    public void testDrainedParentRetiresFromAssignment() throws Exception {
        Set<Long> drained = ConcurrentHashMap.newKeySet();
        DrainedAnswer checker = (segment, sub) ->
                CompletableFuture.completedFuture(drained.contains(segment.segmentId()));
        SegmentLayout base = SegmentLayout.fromMetadata(
                ScalableTopicController.createInitialMetadata(1, 4, Map.of()));
        SegmentLayout rolled = base.rebucketSegment(0, EntryBucketSplits.equalWidth(8), 0L);
        SubscriptionCoordinator coordinator = new SubscriptionCoordinator("test-sub",
                topicName, base, resources, scheduler, Duration.ofMillis(200),
                drainChecker(checker), Duration.ofMillis(50), Duration.ofSeconds(5));
        try {
            for (int i = 1; i <= 5; i++) {
                coordinator.registerConsumer("consumer-" + i, i, openCnx()).get();
            }
            Map<ConsumerSession, ConsumerAssignment> before = coordinator.onLayoutChange(rolled).get();
            assertEquals(countAssignedTo(before, 0L), 4,
                    "undrained parent caps the group at its 4 buckets");
            assertEquals(countAssignedTo(before, 1L), 0,
                    "successor must be gated while the parent is undrained");
            assertEquals(countIdle(before), 1, "one consumer beyond the parent's capacity idles");

            drained.add(0L);
            coordinator.markSegmentsDrained(Set.of(0L));
            Map<ConsumerSession, ConsumerAssignment> after = coordinator.onLayoutChange(rolled).get();
            assertEquals(countAssignedTo(after, 0L), 0,
                    "a drained parent must not be assigned to anyone");
            assertEquals(countAssignedTo(after, 1L), 5,
                    "every consumer moves to the successor");
            assertEquals(countIdle(after), 0);
        } finally {
            coordinator.close();
        }
    }

    private static int countAssignedTo(Map<ConsumerSession, ConsumerAssignment> m, long segmentId) {
        int count = 0;
        for (ConsumerAssignment a : m.values()) {
            for (var seg : a.assignedSegments()) {
                if (seg.segmentId() == segmentId) {
                    count++;
                    break;
                }
            }
        }
        return count;
    }

    private static int countIdle(Map<ConsumerSession, ConsumerAssignment> m) {
        int count = 0;
        for (ConsumerAssignment a : m.values()) {
            if (a.assignedSegments().isEmpty()) {
                count++;
            }
        }
        return count;
    }

    /**
     * PIP-486 review: the identity guard on explicit unregister. A same-name rejoin attaches
     * a new consumer id to the session; a leave carrying the OLD id (the departed consumer's)
     * must not remove the rejoined session, while a leave with the current id must.
     */
    @Test
    public void testUnregisterWithStaleConsumerIdKeepsRejoinedSession() throws Exception {
        coordinator.registerConsumer("c1", 1L, openCnx()).get();
        // Same-name rejoin: the reconnect branch attaches the new id to the existing session.
        coordinator.registerConsumer("c1", 2L, openCnx()).get();

        // The departed consumer's leave (id 1) arrives after the rejoin: no-op.
        coordinator.unregisterConsumer("c1", 1L).get();
        assertEquals(coordinator.getConsumers().size(), 1,
                "a stale-id leave must not remove the rejoined session");

        // A leave with the live id removes it.
        coordinator.unregisterConsumer("c1", 2L).get();
        assertEquals(coordinator.getConsumers().size(), 0);
    }

    /** A coordinator with parent-drain ordering, whose segments only drain through markSegmentsDrained. */
    private SubscriptionCoordinator coordinatorDrainedOnlyByTest() {
        return new SubscriptionCoordinator("test-sub", topicName, initialLayout, resources, scheduler,
                Duration.ofMillis(200), (segment, sub) -> CompletableFuture.completedFuture(1L),
                Duration.ofMillis(50), Duration.ofSeconds(5));
    }

    private static Set<Long> assignedTo(SubscriptionCoordinator c, String consumerName) {
        return new HashSet<>(segmentIds(findByName(c.currentAssignment(), consumerName)));
    }

    private static ConsumerAssignment findByName(Map<ConsumerSession, ConsumerAssignment> m, String name) {
        return m.entrySet().stream()
                .filter(e -> name.equals(e.getKey().getConsumerName()))
                .map(Map.Entry::getValue)
                .findFirst()
                .orElse(null);
    }

    private static List<Long> segmentIds(ConsumerAssignment assignment) {
        return assignment.assignedSegments().stream()
                .map(ConsumerAssignment.AssignedSegment::segmentId)
                .toList();
    }
}
