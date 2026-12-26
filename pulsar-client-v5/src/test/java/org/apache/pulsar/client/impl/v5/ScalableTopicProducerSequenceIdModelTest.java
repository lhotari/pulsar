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
import io.netty.channel.EventLoopGroup;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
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
     * One application thread that sends increasing IDs, and sends all that failed again in the order of their
     * IDs before anything new, while sends are answered, refused, lost, timed out and cancelled, segments
     * split and merge, layouts arrive late, and segment producers take their time to be created, or fail to.
     */
    @Test(timeOut = 60_000)
    public void aSuccessfulSendIsStoredInAnyHistory() throws Exception {
        for (int seed = 0; seed < HISTORIES; seed++) {
            History history = new History(seed);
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
        Client client = new Client(cluster, dispatchExecutor);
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
                        sends.put(id, client.send(key, id));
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

        History(int seed) {
            random = new Random(seed);
            cluster = new Cluster(random);
            client = new Client(cluster, executor);
        }

        void run() throws Exception {
            for (int step = 0; step < STEPS; step++) {
                switch (random.nextInt(20)) {
                    case 0, 1, 2, 3, 4, 5, 6 -> sendNext();
                    case 7, 8, 9, 10, 11 -> {
                        log.add("answer " + cluster.answerNext(random.nextInt(8) == 0));
                    }
                    case 12, 13 -> {
                        cluster.changeLayout(random);
                        log.add("layout is now " + cluster.active());
                    }
                    case 14, 15 -> {
                        client.deliverLayout();
                        log.add("layout delivered");
                    }
                    case 16, 17 -> log.add("producer created: " + cluster.finishCreation(random.nextInt(6) == 0));
                    case 18 -> {
                        log.add("time out " + client.fireTimeout(random));
                    }
                    default -> cancelOne();
                }
                executor.runAll();
                observe();
            }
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
                observe();
                if (!failed.isEmpty()) {
                    sendNext();
                    observe();
                }
            }
            assertThat(cluster.stored()).as("stored").containsAll(succeeded);
            while (cluster.finishCreation(false) != null || cluster.answerNext(false)) {
                executor.runAll();
            }
            assertThat(cluster.stored()).as("stored, of those that the application sent once")
                    .filteredOn(id -> !sentAgain.contains(id)).doesNotHaveDuplicates();
            assertThat(client.producer.waitingSendCount()).isZero();
            assertThat(client.producer.inFlightSendCount()).isZero();
            assertThat(client.memory.currentUsage()).isZero();
            client.producer.closeAsync();
        }

        /** Sends the lowest ID that failed again, or else a new one. */
        private void sendNext() {
            Long id = failed.pollFirst();
            if (id == null) {
                id = nextId++;
                keys.put(id, random.nextInt(3) == 0 ? null : "key-" + random.nextInt(20));
            }
            log.add("send " + id + " key " + keys.get(id));
            pending.put(id, client.send(keys.get(id), id));
            executor.runAll();
        }

        private void cancelOne() {
            if (!pending.isEmpty()) {
                long id = new ArrayList<>(pending.keySet()).get(random.nextInt(pending.size()));
                log.add("cancel " + id);
                pending.get(id).cancel(false);
            }
        }

        private void observe() {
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
                if (success) {
                    assertThat(cluster.stored()).as("stored").contains(send.getKey());
                }
                return true;
            });
        }
    }

    private record Frame(long sequenceId, CompletableFuture<MessageId> result) {
    }

    /** A segment, with what its producer has sent and the broker hasn't answered yet. */
    private static final class Segment {
        final long id;
        final int start;
        final int end;
        boolean sealed;
        long highest = -1;
        final List<Long> stored = new ArrayList<>();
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
        /** Whether creating a segment producer waits for {@link #finishCreation}. */
        private boolean slowCreation;
        private int epoch;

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
                                                                  long sequenceId) {
            Segment segment = segments.get(segmentId);
            if (closed.get()) {
                return CompletableFuture.failedFuture(new AlreadyClosedException("closed"));
            }
            Frame frame = new Frame(sequenceId, new CompletableFuture<>());
            segment.received.add(sequenceId);
            segment.frames.add(frame);
            return frame.result();
        }

        @SuppressWarnings("unchecked")
        private Producer<String> producer(long segmentId) {
            AtomicBoolean closed = new AtomicBoolean();
            return mock(Producer.class, withSettings().stubOnly().defaultAnswer(call ->
                    switch (call.getMethod().getName()) {
                        case "newMessage" -> message(segmentId, closed);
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
            return mock(TypedMessageBuilderImpl.class, withSettings().stubOnly().defaultAnswer(call ->
                    switch (call.getMethod().getName()) {
                        case "sequenceId" -> {
                            sequenceId[0] = call.getArgument(0);
                            yield call.getMock();
                        }
                        case "sendAsync" -> receive(segmentId, closed, sequenceId[0]);
                        default -> call.getMock();
                    }));
        }
    }

    /** The producer under test. */
    private static final class Client {
        final ScalableTopicProducer<String> producer;
        final MemoryLimitController memory = new MemoryLimitController(64 * 1024 * 1024);
        private final Cluster cluster;
        private final List<ModelTimeout> timeouts = Collections.synchronizedList(new ArrayList<>());
        private DagWatchClient.LayoutChangeListener listener;
        private ClientSegmentLayout layout;

        Client(Cluster cluster, ExecutorService dispatchExecutor) {
            this.cluster = cluster;
            cluster.slowCreation = dispatchExecutor instanceof StepExecutor;
            PulsarClientImpl v4 = mock(PulsarClientImpl.class, withSettings().stubOnly());
            Timer timer = mock(Timer.class, withSettings().stubOnly().defaultAnswer(call -> {
                ModelTimeout timeout = new ModelTimeout(call.getArgument(0));
                timeouts.add(timeout);
                return timeout;
            }));
            EventLoopGroup eventLoops = mock(EventLoopGroup.class, withSettings().stubOnly());
            when(eventLoops.iterator()).thenAnswer(__ -> Collections.emptyIterator());
            ExecutorProvider external = mock(ExecutorProvider.class, withSettings().stubOnly());
            ExecutorService direct = MoreExecutors.newDirectExecutorService();
            when(external.getExecutor()).thenReturn(direct);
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

        CompletableFuture<?> send(String key, long sequenceId) {
            return producer.sendInternalAsync(key, "v", null, null, sequenceId, null, null, null, null);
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
            timeout.done = true;
            timeout.task.run(timeout);
            return true;
        }
    }

    private static final class ModelTimeout implements Timeout {
        private final TimerTask task;
        private volatile boolean done;

        ModelTimeout(TimerTask task) {
            this.task = task;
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
            done = true;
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
