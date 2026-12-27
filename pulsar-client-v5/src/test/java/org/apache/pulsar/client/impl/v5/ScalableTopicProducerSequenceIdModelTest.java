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
package org.apache.pulsar.client.impl.v5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopGroup;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongPredicate;
import org.apache.pulsar.client.api.EncodeData;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException.AlreadyClosedException;
import org.apache.pulsar.client.api.PulsarClientException.CryptoException;
import org.apache.pulsar.client.api.PulsarClientException.TopicTerminatedException;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.MemoryLimitController;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.TypedMessageBuilderImpl;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.ScalableTopicDAG;
import org.apache.pulsar.common.api.proto.SegmentState;
import org.apache.pulsar.common.naming.TopicName;
import org.testng.annotations.Test;

/**
 * Runs {@link ScalableTopicProducer} against a model of the broker: segments with deduplication, which drop a
 * message whose sequence ID isn't above the highest one they have stored, but report it as sent, and which
 * refuse new messages once they are sealed by a split or merge. They still confirm those that they have stored.
 * Whatever happens, a send that succeeds must have stored its message in some segment, and only once if the
 * application didn't send it again.
 */
public class ScalableTopicProducerSequenceIdModelTest {

    private static final TopicName TOPIC = TopicName.get("topic://public/default/sequence-id-model");
    private static final int HISTORIES = 1000;
    private static final int STEPS = 60;

    /**
     * An application that sends increasing IDs, and sends all that failed again in the order of their IDs before
     * anything new. It calls send one at a time, on one thread or on several that take turns, and looks at the
     * results before each call. A failure is published as soon as it is decided, which the producer doesn't
     * guarantee. Meanwhile sends are answered, refused, lost, timed out and cancelled, segments
     * split and merge, layouts arrive late, and segment producers take their time to be created, or fail to.
     * Sends can also time out, be cancelled and be sent again while a message is being built, which can fail.
     */
    @Test(timeOut = 60_000)
    public void aSuccessfulSendIsStoredInAnyHistory() throws Exception {
        verifyHistories(false, false);
    }

    /**
     * The same application, but it also calls send on one thread while a call on another one hasn't returned. A
     * message can fail during its call. Nobody has seen that when a higher ID is called then, which so isn't held
     * back. Only such a higher ID may make a segment drop the lower one when it is sent again.
     */
    @Test(timeOut = 60_000)
    public void aLowerIdIsOnlyLostToOneThatWasCalledDuringItsFailedCall() throws Exception {
        verifyHistories(true, false);
    }

    /**
     * One call at a time again, but a failure reaches the application some time after the producer has decided it.
     * Looking at the results before each call isn't enough then: only a higher ID that was called in between may make
     * a segment drop the lower one when it is sent again.
     */
    @Test(timeOut = 60_000)
    public void aLowerIdIsOnlyLostToOneThatWasCalledBeforeItsFailureWasPublished() throws Exception {
        verifyHistories(false, true);
    }

    private static void verifyHistories(boolean callsOverlap, boolean lateFailures) {
        for (int seed = 0; seed < HISTORIES; seed++) {
            History history = new History(seed, callsOverlap, lateFailures);
            try {
                history.run();
            } catch (Throwable failure) {
                throw new AssertionError("seed " + seed + ":\n" + String.join("\n", history.log), failure);
            }
        }
    }

    /**
     * Several threads that share the producer and call send one at a time, on real executors, while segments
     * split and merge: each segment must be given the IDs in order, and store every message.
     */
    @Test(timeOut = 60_000)
    public void sendsOfSeveralThreadsKeepTheOrderOfTheirCalls() throws Exception {
        ExecutorService dispatchExecutor = Executors.newSingleThreadExecutor();
        ExecutorService threads = Executors.newCachedThreadPool();
        try {
            for (int round = 0; round < 40; round++) {
                verifyThreads(round, dispatchExecutor, threads);
            }
        } finally {
            threads.shutdownNow();
            dispatchExecutor.shutdownNow();
        }
    }

    private static void verifyThreads(int round, ExecutorService dispatchExecutor, ExecutorService threads)
            throws Exception {
        Cluster cluster = new Cluster(new Random(round));
        Client client = new Client(cluster, dispatchExecutor, MoreExecutors.newDirectExecutorService());
        Map<Long, CompletableFuture<?>> sends = new TreeMap<>();
        AtomicBoolean done = new AtomicBoolean();
        List<CompletableFuture<Void>> senders = new ArrayList<>();
        for (int thread = 0; thread < 4; thread++) {
            Random random = new Random(round * 10L + thread);
            senders.add(CompletableFuture.runAsync(() -> {
                for (int i = 0; i < 100; i++) {
                    String key = random.nextInt(4) == 0 ? null : "key-" + random.nextInt(50);
                    synchronized (sends) {
                        long id = sends.size();
                        sends.put(id, client.send(key, id, id));
                    }
                    if (random.nextInt(10) == 0) {
                        Thread.yield();
                    }
                }
            }, threads));
        }
        var layouts = CompletableFuture.runAsync(() -> {
            Random random = new Random(round);
            for (int i = 0; i < 6; i++) {
                sleep(2);
                cluster.changeLayout(random);
                if (random.nextBoolean()) {
                    sleep(1);
                }
                client.deliverLayout();
            }
        }, threads);
        var broker = CompletableFuture.runAsync(() -> {
            while (!done.get() && !Thread.currentThread().isInterrupted()) {
                if (!cluster.answerNext(false)) {
                    Thread.yield();
                }
            }
        }, threads);
        try {
            CompletableFuture.allOf(senders.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
            layouts.get(30, TimeUnit.SECONDS);
            CompletableFuture.allOf(sends.values().toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
        } finally {
            done.set(true);
        }
        broker.get(30, TimeUnit.SECONDS);

        assertThat(cluster.mixedUp).isNull();
        assertThat(cluster.stored()).as("round %s", round).containsExactlyElementsOf(sends.keySet());
        for (var segment : cluster.segments.values()) {
            assertThat(segment.received).as("round %s, segment %s", round, segment.id).isSorted();
        }
        assertThat(client.memory.currentUsage()).isZero();
        client.producer.closeAsync().get(10, TimeUnit.SECONDS);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    /** One random history, in which everything runs on the test thread. */
    private static final class History {
        final List<String> log = new ArrayList<>();
        private final Random random;
        private final Cluster cluster;
        private final StepExecutor executor = new StepExecutor();
        private final Client client;
        /** The application's sends that it has not seen the result of yet. */
        private final Map<Long, CompletableFuture<?>> pending = new TreeMap<>();
        private final Map<Long, String> keys = new HashMap<>();
        private final TreeSet<Long> failed = new TreeSet<>();
        private final Set<Long> succeeded = new TreeSet<>();
        /** The sends that failed at some time: the application sends them again, although a segment can have them. */
        private final Set<Long> sentAgain = new TreeSet<>();
        private long nextId = 1;
        private boolean building;
        /** Whether the application calls send while another call of it hasn't returned. */
        private final boolean callsOverlap;
        /** The sequence IDs of the calls of send that haven't returned. */
        private final Deque<Long> calls = new ArrayDeque<>();
        /** Runs the publication of failures, or null if they are published at once. */
        private final StepExecutor publications;
        /** For each ID, the sends of higher IDs that were called when it had failed but nobody could see that. */
        private final Map<Long, Set<Long>> overtakenBy = new HashMap<>();
        private final Set<Long> lost = new TreeSet<>();
        /** The number of the last send of each ID. */
        private final Map<Long, Long> numbers = new HashMap<>();
        /** The numbers of the sends that the application cancelled before they had a result. */
        private final Set<Long> cancelled = new TreeSet<>();
        private long sends;
        /** What was wrong while a message was built, where the producer would catch it. */
        private Throwable violation;

        History(int seed, boolean callsOverlap, boolean lateFailures) {
            this.callsOverlap = callsOverlap;
            publications = lateFailures ? new StepExecutor() : null;
            random = new Random(seed);
            cluster = new Cluster(random);
            client = new Client(cluster, executor,
                    publications == null ? MoreExecutors.newDirectExecutorService() : publications);
            cluster.whileBuilding = this::whileBuilding;
        }

        void run() throws Exception {
            for (int step = 0; step < STEPS; step++) {
                switch (random.nextInt(20)) {
                    case 0, 1, 2, 3, 4, 5, 6 -> sendNext();
                    case 7, 8, 9, 10, 11 -> {
                        cluster.onIoThread = true;
                        log.add("answer " + cluster.answerNext(random.nextInt(8) == 0));
                        cluster.onIoThread = false;
                    }
                    case 12, 13 -> {
                        cluster.changeLayout(random);
                        log.add("layout is now " + cluster.active());
                    }
                    case 14, 15 -> {
                        client.deliverLayout();
                        log.add("layout delivered");
                    }
                    case 16, 17 -> {
                        cluster.onIoThread = true;
                        log.add("producer created: " + cluster.finishCreation(random.nextInt(6) == 0));
                        cluster.onIoThread = false;
                    }
                    case 18 -> {
                        log.add("time out " + client.fireTimeout(random));
                    }
                    default -> cancelOne();
                }
                executor.runAll();
                publishSometimes();
                observe();
                assertThat(violation).isNull();
            }
            cluster.whileBuilding = null;
            // Everything recovers, and the application sends what has failed again.
            for (int round = 0; !pending.isEmpty() || !failed.isEmpty(); round++) {
                assertThat(round).as("rounds until all is sent, pending %s, failed %s", pending.keySet(), failed)
                        .isLessThan(1000);
                client.deliverLayout();
                executor.runAll();
                cluster.finishCreation(false);
                executor.runAll();
                cluster.answerNext(false);
                executor.runAll();
                publishAll();
                observe();
                if (!failed.isEmpty()) {
                    sendNext();
                    observe();
                }
            }
            succeeded.removeAll(lost);
            if (!callsOverlap && publications == null) {
                assertThat(overtakenBy).isEmpty();
            }
            assertThat(cluster.stored()).as("stored").containsAll(succeeded);
            while (cluster.finishCreation(false) != null || cluster.answerNext(false)) {
                executor.runAll();
            }
            assertThat(cluster.stored()).as("stored, of those that the application sent once")
                    .filteredOn(id -> !sentAgain.contains(id)).doesNotHaveDuplicates();
            assertThat(client.producer.waitingSendCount()).isZero();
            assertThat(client.producer.unsentCount()).isZero();
            assertThat(client.producer.inFlightSendCount()).isZero();
            assertThat(client.memory.currentUsage()).isZero();
            client.producer.closeAsync();
        }

        private void publishSometimes() {
            if (publications != null && random.nextInt(3) == 0) {
                publishAll();
            }
        }

        private void publishAll() {
            if (publications != null) {
                publications.runAll();
            }
        }

        /** What happens while a message is being built: on other threads if a call of send is building it. */
        private void whileBuilding() {
            if (building || random.nextInt(4) != 0) {
                return;
            }
            building = true;
            log.add("building");
            try {
                for (int i = random.nextInt(5); i >= 0; i--) {
                    switch (random.nextInt(4)) {
                        case 0, 1 -> {
                            if (callsOverlap || calls.isEmpty()) {
                                sendNext();
                            }
                        }
                        case 2 -> log.add("time out " + client.fireTimeout(random));
                        default -> cancelOne();
                    }
                    publishSometimes();
                    observe();
                }
            } catch (Throwable failure) {
                violation = failure;
            } finally {
                building = false;
            }
            boolean fails = random.nextInt(3) == 0;
            log.add(fails ? "building failed" : "built");
            if (fails) {
                throw new IllegalStateException("can't be built");
            }
        }

        /** Looks at the results, and sends the lowest ID that failed again, or else a new one. */
        private void sendNext() {
            observe();
            Long id = failed.pollFirst();
            if (id == null) {
                id = nextId++;
                keys.put(id, random.nextInt(3) == 0 ? null : "key-" + random.nextInt(20));
            }
            log.add("send " + id + " key " + keys.get(id));
            long number = ++sends;
            Set<Long> withoutResult = new TreeSet<>(pending.keySet());
            withoutResult.addAll(calls);
            for (long lower : withoutResult) {
                if (lower < id && client.isFinished(numbers.get(lower))) {
                    overtakenBy.computeIfAbsent(lower, __ -> new TreeSet<>()).add(number);
                    log.add("  overtakes " + lower);
                }
            }
            numbers.put(id, number);
            calls.push(id);
            CompletableFuture<?> result = client.send(keys.get(id), id, number);
            calls.pop();
            pending.put(id, result);
            executor.runAll();
        }

        /** Who sees that a send has failed must be able to see all failures that were decided before it. */
        private void verifyFailuresInOrder() {
            long lastSeen = pending.entrySet().stream()
                    .filter(send -> send.getValue().isCompletedExceptionally() && !send.getValue().isCancelled())
                    .mapToLong(send -> client.finishedAt(numbers.get(send.getKey()))).max().orElse(0);
            assertThat(pending.entrySet()).filteredOn(send -> !send.getValue().isDone())
                    .extracting(send -> client.finishedAt(numbers.get(send.getKey())))
                    .as("when the sends without a visible result ended")
                    .allMatch(finishedAt -> finishedAt == 0 || finishedAt > lastSeen);
        }

        private void cancelOne() {
            if (!pending.isEmpty()) {
                long id = new ArrayList<>(pending.keySet()).get(random.nextInt(pending.size()));
                log.add("cancel " + id);
                if (pending.get(id).cancel(false)) {
                    cancelled.add(numbers.get(id));
                }
            }
        }

        private void observe() {
            assertThat(cluster.mixedUp).isNull();
            verifyFailuresInOrder();
            pending.entrySet().removeIf(send -> {
                if (!send.getValue().isDone()) {
                    return false;
                }
                boolean success = !send.getValue().isCompletedExceptionally();
                log.add("  " + send.getKey() + (success ? " succeeded" : " failed"));
                (success ? succeeded : failed).add(send.getKey());
                if (!success) {
                    sentAgain.add(send.getKey());
                }
                if (success && !cluster.stored().contains(send.getKey())) {
                    lost.add(send.getKey());
                    log.add("  lost " + send.getKey());
                    verifyPermitted(send.getKey());
                }
                return true;
            });
        }

        /**
         * A lost message must have been dropped because of a send that overtook it. Or an earlier attempt was, and
         * the application cancelled it: then it didn't see that this attempt succeeded, and sent the message again.
         */
        private void verifyPermitted(long id) {
            Set<Long> overtakers = overtakenBy.getOrDefault(id, Set.of());
            List<Drop> drops = cluster.drops(id);
            Drop last = drops.get(drops.size() - 1);
            assertThat(drops).as("drops of %s, overtaken by %s, cancelled %s", id, overtakers, cancelled)
                    .anyMatch(drop -> (drop == last || cancelled.contains(drop.number()))
                            && !Collections.disjoint(drop.stored(), overtakers));
        }
    }

    /**
     * A message that a segment dropped as a duplicate.
     *
     * @param number the number of its send
     * @param stored the numbers of the sends that the segment had stored then
     */
    private record Drop(long number, Set<Long> stored) {
    }

    private record Frame(long sequenceId, long number, CompletableFuture<MessageId> result) {
    }

    /** A segment, with what its producer has sent and the broker hasn't answered yet. */
    private static final class Segment {
        final long id;
        final int start;
        final int end;
        boolean sealed;
        long highest = -1;
        final List<Long> stored = new ArrayList<>();
        /** The numbers of the sends whose messages it has stored. */
        final Set<Long> storedSends = new TreeSet<>();
        /** The sequence IDs in the order in which the producer was given them. */
        final List<Long> received = new ArrayList<>();
        final Queue<Frame> frames = new ArrayDeque<>();

        Segment(long id, int start, int end) {
            this.id = id;
            this.start = start;
            this.end = end;
        }
    }

    /** The segments and the connection to them. Results are completed outside its lock. */
    private static final class Cluster {
        final Map<Long, Segment> segments = Collections.synchronizedMap(new TreeMap<>());
        private final Map<Long, CompletableFuture<Producer<String>>> creations = new TreeMap<>();
        private final Random random;
        /** For each ID the messages that were dropped, in order. */
        private final Map<Long, List<Drop>> drops = new HashMap<>();
        /** Whether creating a segment producer waits for {@link #finishCreation}. */
        private boolean slowCreation;
        /** Whether the client's IO thread is running, which completes some results in place. */
        private volatile boolean onIoThread;
        /** Runs before a segment producer returns the builder of a message. */
        private Runnable whileBuilding;
        private int epoch;
        /** The sequence ID of each send, by its number. */
        private final Map<Long, Long> sent = new ConcurrentHashMap<>();
        /** Whether the send with this number has a result. */
        private LongPredicate finished;
        /** The first message that a segment was given with the wrong ID, or after its send had a result, or null. */
        private volatile String mixedUp;

        Cluster(Random random) {
            this.random = random;
            segments.put(0L, new Segment(0, 0, 0x7fff));
            segments.put(1L, new Segment(1, 0x8000, 0xffff));
        }

        synchronized List<Long> active() {
            return segments.values().stream().filter(s -> !s.sealed).map(s -> s.id).toList();
        }

        /** The sequence IDs of all stored messages in order, one for each copy. */
        synchronized List<Long> stored() {
            return segments.values().stream().flatMap(s -> s.stored.stream()).sorted().toList();
        }

        synchronized List<Drop> drops(long sequenceId) {
            return List.copyOf(drops.getOrDefault(sequenceId, List.of()));
        }

        /** Splits a segment, or merges two neighbors. */
        synchronized void changeLayout(Random random) {
            var active = segments.values().stream().filter(s -> !s.sealed)
                    .sorted((a, b) -> Integer.compare(a.start, b.start)).toList();
            long next = segments.size();
            int index = random.nextInt(active.size());
            Segment segment = active.get(index);
            segment.sealed = true;
            if (index + 1 < active.size() && (active.size() > 3 || random.nextBoolean())) {
                Segment neighbor = active.get(index + 1);
                neighbor.sealed = true;
                segments.put(next, new Segment(next, segment.start, neighbor.end));
            } else {
                int middle = (segment.start + segment.end) / 2;
                segments.put(next, new Segment(next, segment.start, middle));
                segments.put(next + 1, new Segment(next + 1, middle + 1, segment.end));
            }
            epoch++;
        }

        synchronized ClientSegmentLayout layout() {
            ScalableTopicDAG dag = new ScalableTopicDAG().setEpoch(epoch);
            for (var segment : segments.values()) {
                dag.addSegment().setSegmentId(segment.id).setHashStart(segment.start).setHashEnd(segment.end)
                        .setState(segment.sealed ? SegmentState.SEALED : SegmentState.ACTIVE).setCreatedAtEpoch(0);
            }
            return ClientSegmentLayout.fromProto(dag, TOPIC);
        }

        /**
         * Answers the first send of a random segment that has any. A sealed segment confirms one that it has
         * stored. It refuses any other, and the ones behind it, as the v4 producer fails all its sends then.
         * If {@code answerLost}, the segment stores the message and is sealed, but the answer doesn't arrive: the
         * v4 producer sends the message again after it has reconnected.
         */
        boolean answerNext(boolean answerLost) {
            List<Frame> refused = new ArrayList<>();
            Frame answered = null;
            synchronized (this) {
                var waiting = segments.values().stream().filter(s -> !s.frames.isEmpty()).toList();
                if (waiting.isEmpty()) {
                    return false;
                }
                Segment segment = waiting.get(random.nextInt(waiting.size()));
                Frame first = segment.frames.element();
                boolean stored = first.sequenceId() <= segment.highest;
                if (segment.sealed && !stored) {
                    refused.addAll(segment.frames);
                    segment.frames.clear();
                } else {
                    if (!stored) {
                        segment.highest = first.sequenceId();
                        segment.stored.add(first.sequenceId());
                        segment.storedSends.add(first.number());
                    } else {
                        drops.computeIfAbsent(first.sequenceId(), __ -> new ArrayList<>())
                                .add(new Drop(first.number(), Set.copyOf(segment.storedSends)));
                    }
                    if (answerLost && !segment.sealed) {
                        segment.sealed = true;
                        long next = segments.size();
                        segments.put(next, new Segment(next, segment.start, segment.end));
                        epoch++;
                    } else {
                        answered = segment.frames.remove();
                    }
                }
            }
            if (answered != null) {
                answered.result().complete(MessageId.earliest);
            }
            refused.forEach(frame ->
                    frame.result().completeExceptionally(new TopicTerminatedException("sealed")));
            return true;
        }

        CompletableFuture<Producer<String>> createProducer(long segmentId) {
            synchronized (this) {
                if (slowCreation && random.nextInt(2) == 0) {
                    var creation = new CompletableFuture<Producer<String>>();
                    creations.put(segmentId, creation);
                    return creation;
                }
            }
            return CompletableFuture.completedFuture(producer(segmentId));
        }

        /** Ends the creation of a segment producer; returns its segment, or null if none was pending. */
        Long finishCreation(boolean fail) {
            Long segmentId;
            CompletableFuture<Producer<String>> creation;
            synchronized (this) {
                if (creations.isEmpty()) {
                    return null;
                }
                segmentId = new ArrayList<>(creations.keySet()).get(random.nextInt(creations.size()));
                creation = creations.remove(segmentId);
            }
            if (fail) {
                creation.completeExceptionally(new CryptoException("no key"));
            } else {
                creation.complete(producer(segmentId));
            }
            return segmentId;
        }

        private synchronized CompletableFuture<MessageId> receive(long segmentId, AtomicBoolean closed,
                                                                  long sequenceId, long number) {
            if (!Objects.equals(sent.get(number), sequenceId) && mixedUp == null) {
                mixedUp = "send " + number + " with sequence ID " + sequenceId + " instead of " + sent.get(number);
            }
            if (finished.test(number) && mixedUp == null) {
                mixedUp = "send " + number + " with sequence ID " + sequenceId + " after it had a result";
            }
            Segment segment = segments.get(segmentId);
            if (closed.get()) {
                return CompletableFuture.failedFuture(new AlreadyClosedException("closed"));
            }
            Frame frame = new Frame(sequenceId, number, new CompletableFuture<>());
            segment.received.add(sequenceId);
            segment.frames.add(frame);
            return frame.result();
        }

        @SuppressWarnings("unchecked")
        private Producer<String> producer(long segmentId) {
            AtomicBoolean closed = new AtomicBoolean();
            return mock(Producer.class, withSettings().stubOnly().defaultAnswer(call ->
                    switch (call.getMethod().getName()) {
                        case "newMessage" -> {
                            if (whileBuilding != null) {
                                whileBuilding.run();
                            }
                            yield message(segmentId, closed);
                        }
                        case "closeAsync" -> {
                            List<Frame> unanswered;
                            synchronized (this) {
                                Segment segment = segments.get(segmentId);
                                closed.set(true);
                                unanswered = new ArrayList<>(segment.frames);
                                segment.frames.clear();
                            }
                            unanswered.forEach(frame ->
                                    frame.result().completeExceptionally(new AlreadyClosedException("closed")));
                            yield CompletableFuture.completedFuture(null);
                        }
                        default -> null;
                    }));
        }

        private Object message(long segmentId, AtomicBoolean closed) {
            long[] sequenceId = new long[1];
            long[] number = new long[1];
            return mock(TypedMessageBuilderImpl.class, withSettings().stubOnly().defaultAnswer(call ->
                    switch (call.getMethod().getName()) {
                        case "sequenceId" -> {
                            sequenceId[0] = call.getArgument(0);
                            yield call.getMock();
                        }
                        case "value" -> {
                            number[0] = Long.parseLong(call.getArgument(0));
                            yield call.getMock();
                        }
                        case "encodedValue" -> {
                            byte[] value = call.<EncodeData>getArgument(0).data();
                            number[0] = Long.parseLong(new String(value, StandardCharsets.UTF_8));
                            yield call.getMock();
                        }
                        case "sendAsync" -> receive(segmentId, closed, sequenceId[0], number[0]);
                        default -> call.getMock();
                    }));
        }
    }

    /** The producer under test. */
    private static final class Client {
        final ScalableTopicProducer<String> producer;
        final MemoryLimitController memory = new MemoryLimitController(64 * 1024 * 1024);
        private final Cluster cluster;
        /** How many sends have ended. */
        private final AtomicLong ends = new AtomicLong();
        private final List<ModelTimeout> timeouts = Collections.synchronizedList(new ArrayList<>());
        /** The timeout of each send, by its number. */
        private final Map<Long, ModelTimeout> timeoutsByNumber = new ConcurrentHashMap<>();
        /** The number of the send in the innermost call. Several threads call it one at a time. */
        private volatile long calling;
        private DagWatchClient.LayoutChangeListener listener;
        private ClientSegmentLayout layout;

        Client(Cluster cluster, ExecutorService dispatchExecutor, ExecutorService completionExecutor) {
            this.cluster = cluster;
            cluster.finished = this::isFinished;
            cluster.slowCreation = dispatchExecutor instanceof StepExecutor;
            PulsarClientImpl v4 = mock(PulsarClientImpl.class, withSettings().stubOnly());
            Timer timer = mock(Timer.class, withSettings().stubOnly().defaultAnswer(call -> {
                ModelTimeout timeout = new ModelTimeout(call.getArgument(0), ends);
                timeouts.add(timeout);
                timeoutsByNumber.put(calling, timeout);
                return timeout;
            }));
            EventLoopGroup eventLoops = mock(EventLoopGroup.class, withSettings().stubOnly());
            EventLoop ioThread = mock(EventLoop.class, withSettings().stubOnly());
            when(ioThread.inEventLoop()).thenAnswer(__ -> cluster.onIoThread);
            when(eventLoops.iterator()).thenAnswer(__ -> List.of(ioThread).iterator());
            ExecutorProvider external = mock(ExecutorProvider.class, withSettings().stubOnly());
            when(external.getExecutor()).thenReturn(completionExecutor);
            when(v4.timer()).thenReturn(timer);
            when(v4.getMemoryLimitController()).thenReturn(memory);
            when(v4.getInternalExecutorService()).thenReturn(dispatchExecutor);
            when(v4.eventLoopGroup()).thenReturn(eventLoops);
            when(v4.externalExecutorProvider()).thenReturn(external);
            when(v4.createSegmentProducerAsync(any(), any())).thenAnswer(call -> {
                String name = call.<ProducerConfigurationData>getArgument(0).getTopicName();
                return cluster.createProducer(Long.parseLong(name.substring(name.lastIndexOf('-') + 1)));
            });
            DagWatchClient watch = mock(DagWatchClient.class, withSettings().stubOnly());
            when(watch.topicName()).thenReturn(TOPIC);
            doAnswer(call -> {
                listener = call.getArgument(0);
                return null;
            }).when(watch).setListener(any());
            ProducerConfigurationData conf = new ProducerConfigurationData();
            conf.setTopicName(TOPIC.toString());
            layout = cluster.layout();
            producer = new ScalableTopicProducer<>(new PulsarClientV5(v4, "test", null), Schema.string(), conf,
                    watch, layout);
        }

        CompletableFuture<?> send(String key, long sequenceId, long number) {
            long outer = calling;
            calling = number;
            cluster.sent.put(number, sequenceId);
            try {
                return producer.sendInternalAsync(key, String.valueOf(number), null, null, sequenceId,
                        null, null, null, null);
            } finally {
                calling = outer;
            }
        }

        /** Whether a send has a result: its timeout has expired or was cancelled. */
        boolean isFinished(long number) {
            return timeoutsByNumber.get(number).done;
        }

        /** The position of its end among the ends of all sends, or 0 if it has no result. */
        long finishedAt(long number) {
            return timeoutsByNumber.get(number).doneAt;
        }

        void deliverLayout() {
            ClientSegmentLayout previous = layout;
            layout = cluster.layout();
            listener.onLayoutChange(layout, previous);
        }

        /** Lets one of the sends time out that still can. */
        boolean fireTimeout(Random random) throws Exception {
            timeouts.removeIf(timeout -> timeout.done);
            if (timeouts.isEmpty()) {
                return false;
            }
            // Mostly the oldest one, as they all have the same delay.
            var timeout = timeouts.get(random.nextInt(3) == 0 ? random.nextInt(timeouts.size()) : 0);
            timeout.end();
            timeout.task.run(timeout);
            return true;
        }
    }

    private static final class ModelTimeout implements Timeout {
        private final TimerTask task;
        private final AtomicLong ends;
        private volatile boolean done;
        private volatile long doneAt;

        ModelTimeout(TimerTask task, AtomicLong ends) {
            this.task = task;
            this.ends = ends;
        }

        void end() {
            if (!done) {
                doneAt = ends.incrementAndGet();
                done = true;
            }
        }

        @Override
        public Timer timer() {
            return null;
        }

        @Override
        public TimerTask task() {
            return task;
        }

        @Override
        public boolean isExpired() {
            return done;
        }

        @Override
        public boolean isCancelled() {
            return done;
        }

        @Override
        public boolean cancel() {
            boolean cancelled = !done;
            end();
            return cancelled;
        }
    }

    /** Runs its tasks when the history says so, as a dispatch thread that is behind. */
    private static final class StepExecutor extends AbstractExecutorService {
        private final Queue<Runnable> tasks = new ConcurrentLinkedQueue<>();

        @Override
        public void execute(Runnable task) {
            tasks.add(task);
        }

        void runAll() {
            Runnable task;
            while ((task = tasks.poll()) != null) {
                task.run();
            }
        }

        @Override
        public void shutdown() {
        }

        @Override
        public List<Runnable> shutdownNow() {
            return List.of();
        }

        @Override
        public boolean isShutdown() {
            return false;
        }

        @Override
        public boolean isTerminated() {
            return false;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return false;
        }
    }
}
