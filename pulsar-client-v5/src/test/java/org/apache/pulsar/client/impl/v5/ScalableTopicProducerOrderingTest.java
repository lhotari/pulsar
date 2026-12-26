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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopGroup;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import java.lang.ref.WeakReference;
import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.pulsar.client.api.EncodeData;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.PulsarClientException.AlreadyClosedException;
import org.apache.pulsar.client.api.PulsarClientException.CryptoException;
import org.apache.pulsar.client.api.PulsarClientException.IncompatibleSchemaException;
import org.apache.pulsar.client.api.PulsarClientException.InvalidMessageException;
import org.apache.pulsar.client.api.PulsarClientException.NotAllowedException;
import org.apache.pulsar.client.api.PulsarClientException.NotFoundException;
import org.apache.pulsar.client.api.PulsarClientException.ProducerBusyException;
import org.apache.pulsar.client.api.PulsarClientException.ProducerFencedException;
import org.apache.pulsar.client.api.PulsarClientException.TopicTerminatedException;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.v5.PulsarClientException.MemoryBufferIsFullException;
import org.apache.pulsar.client.api.v5.PulsarClientException.TimeoutException;
import org.apache.pulsar.client.api.v5.PulsarClientException.TransactionConflictException;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.api.v5.schema.SchemaInfo;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.DagWatchSession;
import org.apache.pulsar.client.impl.MemoryLimitController;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.TypedMessageBuilderImpl;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.ScalableTopicDAG;
import org.apache.pulsar.common.api.proto.SegmentState;
import org.apache.pulsar.common.naming.TopicName;
import org.awaitility.Awaitility;
import org.mockito.stubbing.Answer;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The per-key ordering of {@link ScalableTopicProducer}'s async sends across layout changes, driven
 * step by step: the layouts are applied by the test, the segment producers are fakes whose sends
 * the test acknowledges or fails, and the dispatch executor runs its tasks on the test thread.
 *
 * <p>The layouts: segment 0 covers every key; it splits into segment 1 (the low half of the hash
 * space) and segment 2 (the high half); segment 1 then splits into segments 3 and 4. Or segments 1
 * and 2 merge into segment 5, which then splits into segments 6 (the low half) and 7 (the high half).
 */
public class ScalableTopicProducerOrderingTest {

    private static final TopicName TOPIC = TopicName.get("topic://public/default/ordering-test");

    private static final ClientSegmentLayout L0 = layout(0);
    private static final ClientSegmentLayout L1 = layout(1);
    private static final ClientSegmentLayout L2 = layout(2);
    /** L2 with its segments 3, 4 and 2 merged into segment 9. */
    private static final ClientSegmentLayout ALL_MERGED = layout(3);
    private static final ClientSegmentLayout MERGED = mergedLayout(false);
    private static final ClientSegmentLayout MERGED_THEN_SPLIT = mergedLayout(true);

    /** A key of segments 3 and 6, and so of segments 1, 5 and 0. */
    private static final String KEY_A = keyIn(0x0000, 0x3fff);
    /** A key of segments 2 and 7, and so of segments 5 and 0. */
    private static final String KEY_B = keyIn(0x8000, 0xffff);

    /** A message handed to a segment producer, with the future its result is delivered on. */
    private record Sent(Producer<String> producer, long segmentId, String key, String value,
                        CompletableFuture<MessageId> result) {
    }

    private final List<Sent> sent = Collections.synchronizedList(new ArrayList<>());
    private final Set<Long> closedSegments = ConcurrentHashMap.newKeySet();
    /** The segment producers that have ended, as the topic is terminated or deleted: they refuse every message. */
    private final Map<Producer<String>, Throwable> ended = new ConcurrentHashMap<>();
    /** The segments with a producer that the broker hasn't closed yet. */
    private final Set<Long> attached = ConcurrentHashMap.newKeySet();
    private String producerName;
    private volatile Thread closeThread;
    /** The segments whose producer was closed, once for each call. */
    private final List<Long> closes = Collections.synchronizedList(new ArrayList<>());
    private final Map<String, Long> segmentIds = new HashMap<>();
    private final List<TestTimeout> sendTimeouts = new ArrayList<>();
    /** What the segment producers' {@code getLastSequenceId} returns, -1 by default. */
    private final Map<Long, Long> lastSequenceIds = new ConcurrentHashMap<>();
    private TestExecutor dispatchExecutor;
    private ExecutorService completionExecutor;
    private ExecutorProvider external;
    /** What the segment producers' {@code closeAsync} returns. */
    private volatile CompletableFuture<Void> segmentCloseResult;
    /** Runs once, while the value is encoded. */
    private final Map<String, Runnable> whileEncoding = new ConcurrentHashMap<>();
    /** Runs once, while the next message is built for a segment producer. */
    private Runnable whileBuilding;
    /** Runs once when a message is handed to a segment producer, before that has it. */
    private Runnable whileHandingOver;
    /** Runs once, when the last message was taken from the queue but its registration isn't checked yet. */
    private Runnable afterTaken;
    /** The number of messages that wait behind the one for {@link #afterTaken}. */
    private int waitingAfterTaken;
    /** The values of the messages in a transaction that a closed segment producer was given. */
    private final List<String> refused = Collections.synchronizedList(new ArrayList<>());
    private boolean batching;
    private ProducerAccessMode accessMode;
    /** The transaction of the message that is being built for a segment producer. */
    private volatile TransactionImpl buildingIn;
    private MemoryLimitController memory;
    private PulsarClientImpl v4;
    private PulsarClientV5 client;
    private DagWatchClient.LayoutChangeListener listener;
    private ScalableTopicProducer<String> producer;

    @BeforeMethod
    public void setup() {
        sent.clear();
        sendTimeouts.clear();
        closedSegments.clear();
        ended.clear();
        attached.clear();
        producerName = null;
        closes.clear();
        whileEncoding.clear();
        whileBuilding = null;
        whileHandingOver = null;
        afterTaken = null;
        waitingAfterTaken = 0;
        refused.clear();
        batching = false;
        accessMode = ProducerAccessMode.Shared;
        lastSequenceIds.clear();
        segmentCloseResult = CompletableFuture.completedFuture(null);
        for (var layout : List.of(L0, L1, L2, ALL_MERGED, MERGED, MERGED_THEN_SPLIT)) {
            for (var segment : layout.activeSegments()) {
                segmentIds.put(segment.attachTopicName(), segment.segmentId());
            }
        }
        dispatchExecutor = new TestExecutor();
        completionExecutor = MoreExecutors.newDirectExecutorService();
        memory = new MemoryLimitController(64 * 1024 * 1024);
        v4 = mock(PulsarClientImpl.class);
        external = mock(ExecutorProvider.class);
        Timer timer = mock(Timer.class);
        when(v4.timer()).thenReturn(timer);
        when(timer.newTimeout(any(), anyLong(), any())).thenAnswer(invocation -> {
            TimerTask task = invocation.getArgument(0);
            long delay = invocation.getArgument(1);
            TimeUnit unit = invocation.getArgument(2);
            TestTimeout timeout = new TestTimeout(timer, task, unit.toNanos(delay));
            sendTimeouts.add(timeout);
            return timeout;
        });
        EventLoopGroup eventLoopGroup = mock(EventLoopGroup.class);
        when(v4.getMemoryLimitController()).thenReturn(memory);
        when(v4.getInternalExecutorService()).thenReturn(dispatchExecutor);
        when(v4.eventLoopGroup()).thenReturn(eventLoopGroup);
        when(eventLoopGroup.iterator()).thenAnswer(__ -> Collections.emptyIterator());
        when(v4.externalExecutorProvider()).thenReturn(external);
        when(external.getExecutor()).thenReturn(completionExecutor);
        when(v4.createSegmentProducerAsync(any(), any())).thenAnswer(invocation -> {
            ProducerConfigurationData conf = invocation.getArgument(0);
            long segmentId = segmentIds.get(conf.getTopicName());
            if (attached.contains(segmentId) && conf.getProducerName() != null) {
                return CompletableFuture.failedFuture(new ProducerBusyException("The name is in use"));
            }
            return CompletableFuture.completedFuture(segmentProducer(segmentId));
        });
        when(v4.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        client = new PulsarClientV5(v4, "test", null);
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() {
        if (producer != null) {
            producer.closeAsync();
            dispatchExecutor.paused = false;
            dispatchExecutor.runAll();
            assertThat(producer.unsentCount()).isZero();
        }
        completionExecutor.shutdown();
    }

    @Test
    public void resendsTheSendsOfASealedSegmentBeforeTheNewerOnes() {
        create(L0);
        var a1 = send(KEY_A, "a1");
        var b1 = send(KEY_B, "b1");
        assertThat(values(0)).containsExactly("a1", "b1");

        // The split: segment 0 retires, and the new sends of its keys, every key, are held.
        applyLayout(L1, L0);
        var a2 = send(KEY_A, "a2");
        var b2 = send(KEY_B, "b2");
        assertThat(producer.waitingSendCount()).isEqualTo(2);
        assertThat(sent).hasSize(2);

        // Segment 0 is sealed: its sends fail, and are re-sent before the held ones.
        complete(0, new TopicTerminatedException("sealed"));
        assertThat(values(1)).containsExactly("a1", "a2");
        assertThat(values(2)).containsExactly("b1", "b2");
        assertThat(producer.sendsParkedOrHeld.get()).isEqualTo(4);

        complete(1, null);
        complete(2, null);
        assertThat(segmentOf(a1)).isEqualTo(1);
        assertThat(segmentOf(a2)).isEqualTo(1);
        assertThat(segmentOf(b1)).isEqualTo(2);
        assertThat(segmentOf(b2)).isEqualTo(2);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void retirementRetriesStayBoundedWhenTheConfiguredSendTimeoutIsLonger() {
        create(L0, 120_000);
        var a1 = send(KEY_A, "a1");
        var terminated = new TopicTerminatedException("sealed");
        complete(0, terminated);

        // A send timeout is an additional bound, not permission to retry indefinitely. Drive the
        // original retirement checks explicitly; no scheduler timing is needed for this contract.
        for (int check = 1; check < 10; check++) {
            producer.checkRetirement(0, check);
            dispatchExecutor.runAll();
            assertThat(a1).isNotDone();
            assertThat(producer.waitingSendCount()).isEqualTo(1);
        }
        producer.checkRetirement(0, 10);
        dispatchExecutor.runAll();
        assertThat(a1).isCompletedExceptionally();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(sendTimeouts).hasSize(1).allMatch(TestTimeout::isCancelled);

        // A layout arriving after exhaustion must not send the failed message again.
        applyLayout(L1, L0);
        assertThat(values(1)).isEmpty();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aParkedSendExpiresWithATimeoutCausedByItsSegmentFailure() throws Exception {
        create(L0, 1000);
        var a1 = send(KEY_A, "a1");
        var terminated = new TopicTerminatedException("sealed");
        complete(0, terminated);
        assertThat(producer.waitingSendCount()).isEqualTo(1);
        assertThat(sendTimeouts).hasSize(1);
        assertThat(sendTimeouts.get(0).delayNanos).isPositive().isLessThanOrEqualTo(TimeUnit.SECONDS.toNanos(1));

        sendTimeouts.get(0).fire();
        dispatchExecutor.runAll();
        assertThat(a1).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .isInstanceOf(TimeoutException.class)
                .withCause(terminated);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(producer.inFlightSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void reSendingDoesNotRestartTheLogicalSendTimeout() throws Exception {
        create(L0, 1000);
        var a1 = send(KEY_A, "a1");
        var terminated = new TopicTerminatedException("sealed");
        complete(0, terminated);
        var a2 = send(KEY_A, "a2");
        TestTimeout originalTimeout = sendTimeouts.get(0);
        applyLayout(L1, L0);
        assertThat(values(1)).containsExactly("a1", "a2");
        assertThat(sendTimeouts).hasSize(2);
        assertThat(originalTimeout.isCancelled()).isFalse();

        // The original timer still owns a1's deadline after routing it to the successor. The
        // successor's eventual acknowledgement must not complete or release its reservation twice.
        originalTimeout.fire();
        dispatchExecutor.runAll();
        assertThat(a1).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .isInstanceOf(TimeoutException.class)
                .withCause(terminated);
        assertThat(a2).isNotDone();
        complete(1, null);
        assertThat(segmentOf(a2)).isEqualTo(1);
        assertThat(sendTimeouts.get(1).isCancelled()).isTrue();
        assertThat(producer.inFlightSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aHeldSendCanExpireWhileAnOlderSendStillBlocksItsKey() throws Exception {
        create(L0, 1000);
        var a1 = send(KEY_A, "a1");
        applyLayout(L1, L0);
        var a2 = send(KEY_A, "a2");
        assertThat(producer.waitingSendCount()).isEqualTo(1);

        // Drive this timer independently: expiry of a held send must not remove the retiring
        // segment's older, unresolved send or release later sends of its key ahead of it.
        sendTimeouts.get(1).fire();
        dispatchExecutor.runAll();
        assertThat(a2).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .isInstanceOf(TimeoutException.class);
        assertThat(a1).isNotDone();
        var a3 = send(KEY_A, "a3");
        assertThat(values(1)).isEmpty();
        assertThat(producer.waitingSendCount()).isEqualTo(1);

        complete(0, new TopicTerminatedException("sealed"));
        assertThat(values(1)).containsExactly("a1", "a3");
        complete(1, null);
        assertThat(segmentOf(a1)).isEqualTo(1);
        assertThat(segmentOf(a3)).isEqualTo(1);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aSendThatTimesOutBeforeProducerCreationIsNotDispatchedLater() throws Exception {
        var creation = new CompletableFuture<Producer<String>>();
        doAnswer(__ -> creation).when(v4).createSegmentProducerAsync(any(), any());
        create(L0, 1000);
        var a1 = send(KEY_A, "a1");
        var a2 = send(KEY_A, "a2");
        sendTimeouts.get(0).fire();
        dispatchExecutor.runAll();
        assertThat(a1).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .isInstanceOf(TimeoutException.class);

        creation.complete(segmentProducer(0));
        dispatchExecutor.runAll();
        assertThat(values(0)).containsExactly("a2");
        complete(0, null);
        assertThat(segmentOf(a2)).isZero();
        assertThat(sendTimeouts.get(1).isCancelled()).isTrue();
        assertThat(producer.inFlightSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void zeroDisablesTheLogicalSendTimeoutAndCloseStillFailsWaitingSends() {
        create(L0, 0);
        var a1 = send(KEY_A, "a1");
        complete(0, new TopicTerminatedException("sealed"));
        var a2 = send(KEY_A, "a2");
        assertThat(sendTimeouts).isEmpty();
        assertThat(a1).isNotDone();
        assertThat(a2).isNotDone();
        assertThat(producer.waitingSendCount()).isEqualTo(2);

        assertThat(producer.closeAsync()).isCompleted();
        assertClosedFailure(a1);
        assertClosedFailure(a2);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void closeCancelsTheTimeoutsOfParkedAndHeldSends() throws Exception {
        create(L0, 120_000);
        var a1 = send(KEY_A, "a1");
        complete(0, new TopicTerminatedException("sealed"));
        var a2 = send(KEY_A, "a2");
        assertThat(producer.closeAsync()).isCompleted();
        assertClosedFailure(a1);
        assertClosedFailure(a2);
        assertThat(sendTimeouts).hasSize(2).allMatch(TestTimeout::isCancelled);
        for (var timeout : sendTimeouts) {
            timeout.fire();
        }
        dispatchExecutor.runAll();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aKnownDeletedTopicFailsImmediatelyAndCancelsTheSendTimeout() {
        create(L0, 120_000);
        var a1 = send(KEY_A, "a1");
        complete(0, new NotFoundException("topic deleted"));
        assertThat(a1).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .isInstanceOf(org.apache.pulsar.client.api.v5.PulsarClientException.NotFoundException.class);
        assertThat(sendTimeouts).hasSize(1).allMatch(TestTimeout::isCancelled);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    /** Failures that say nothing about the segment, although their text or their cause looks like it. */
    @DataProvider
    public static Object[][] misleadingFailures() {
        String text = "The producer %s can not send message to the topic %s within given timeout";
        List<Throwable> failures = new ArrayList<>();
        for (String name : List.of("AlreadyClosed", "TopicTerminated", "already terminated",
                "not found in active segments")) {
            var timeout = new org.apache.pulsar.client.api.PulsarClientException.TimeoutException(
                    String.format(text, name, "topic"));
            failures.add(timeout);
            // Their text repeats that of the cause
            failures.add(new CompletionException(timeout));
            failures.add(new org.apache.pulsar.client.api.PulsarClientException(timeout));
            // The type that the broker's unknown errors get
            failures.add(new org.apache.pulsar.client.api.PulsarClientException("Unknown error: " + name));
        }
        var closedLater = new org.apache.pulsar.client.api.PulsarClientException.TimeoutException("timed out");
        closedLater.initCause(new AlreadyClosedException("closed"));
        failures.add(closedLater);
        // Failures of their own that have such a cause, for example when a key reader uses a closed client
        for (var gone : List.of(new TopicTerminatedException("sealed"), new AlreadyClosedException("closed"))) {
            var plain = new org.apache.pulsar.client.api.PulsarClientException(gone);
            failures.add(plain);
            failures.add(new CompletionException(plain));
        }
        return failures.stream().map(failure -> new Object[]{failure}).toArray(Object[][]::new);
    }

    /**
     * The timeout of a segment producer fails all its pending messages, also those whose own timeout isn't over.
     * They can be stored: they must not be sent to another segment because of a name in the text.
     */
    @Test(dataProvider = "misleadingFailures")
    public void aFailureIsNotTakenForAGoneSegmentBecauseOfItsText(Throwable failure) {
        create(L0);
        var a1 = send(KEY_A, "a1");
        var a2 = send(KEY_A, "a2");
        complete(0, failure);
        applyLayout(L1, L0);

        assertThat(values(1)).isEmpty();
        assertThat(a1).isCompletedExceptionally();
        assertThat(a2).isCompletedExceptionally();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    /** The first message ends with its own timeout, before the segment producer's timeout fails the second one. */
    @Test
    public void aMessageThatTheTimeoutOfAnOlderOneFailsIsNotSentToAnotherSegment() {
        create(L0, 1000);
        var a1 = send(KEY_A, "a1");
        var a2 = send(KEY_A, "a2");
        fire(sendTimeouts.get(0));
        dispatchExecutor.runAll();
        assertTimedOut(a1);
        assertThat(a2).isNotDone();

        complete(0, new org.apache.pulsar.client.api.PulsarClientException.TimeoutException(
                "The producer AlreadyClosed can not send message to the topic topic within given timeout"));
        applyLayout(L1, L0);
        dispatchExecutor.runAll();
        assertTimedOut(a2);
        assertThat(values(1)).isEmpty();
        assertThat(memory.currentUsage()).isZero();
    }

    @DataProvider
    public static Object[][] creationFailures() {
        return new Object[][]{
                // The broker's unknown error, for example when a ledger is closed during a transfer
                {new org.apache.pulsar.client.api.PulsarClientException("org.apache.bookkeeper.mledger."
                        + "ManagedLedgerException$ManagedLedgerAlreadyClosedException: closed")},
                // A key reader that uses a closed client
                {new org.apache.pulsar.client.api.PulsarClientException(
                        new CompletionException(new AlreadyClosedException("closed")))}};
    }

    @Test(dataProvider = "creationFailures")
    public void aFailedProducerCreationIsNotTakenForAGoneSegment(Throwable failure) {
        var creation = new CompletableFuture<Producer<String>>();
        doAnswer(__ -> creation).when(v4).createSegmentProducerAsync(any(), any());
        create(L0);
        var a1 = send(KEY_A, "a1");
        creation.completeExceptionally(failure);
        dispatchExecutor.runAll();
        assertThat(a1).isCompletedExceptionally();

        applyLayout(L1, L0);
        dispatchExecutor.runAll();
        assertThat(sent).isEmpty();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @DataProvider
    public static Object[][] segmentGoneFailures() {
        List<Throwable> failures = new ArrayList<>();
        for (var gone : List.of(new TopicTerminatedException("sealed"), new AlreadyClosedException("closed"))) {
            failures.add(gone);
            failures.add(new CompletionException(gone));
            failures.add(new ExecutionException(gone));
        }
        return failures.stream().map(failure -> new Object[]{failure}).toArray(Object[][]::new);
    }

    @Test(dataProvider = "segmentGoneFailures")
    public void aGoneSegmentIsRecognizedByTheTypeOfTheFailure(Throwable failure) {
        create(L0);
        var a1 = send(KEY_A, "a1");
        complete(0, failure);
        assertThat(producer.waitingSendCount()).isEqualTo(1);

        applyLayout(L1, L0);
        assertThat(values(1)).containsExactly("a1");
        complete(1, null);
        assertThat(segmentOf(a1)).isEqualTo(1);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void holdsOnlyTheSendsOfTheKeysOfTheRetiringSegment() {
        create(L1);
        var a1 = send(KEY_A, "a1");
        var b1 = send(KEY_B, "b1");

        // Segment 1 is terminated underneath the layout: a1 waits for the next layout, and so does
        // a2 behind it.
        complete(1, new TopicTerminatedException("terminated"));
        var a2 = send(KEY_A, "a2");
        assertThat(producer.waitingSendCount()).isEqualTo(2);

        // The sends of segment 2's keys, and those without a key, go out meanwhile.
        var b2 = send(KEY_B, "b2");
        assertThat(values(2)).containsExactly("b1", "b2");
        var keyless = send(null, "k");
        // If it went to segment 1, that one's producer has refused it, and it waits for the layout too.
        boolean taken = values(2).contains("k");
        assertThat(producer.waitingSendCount()).isEqualTo(taken ? 2 : 3);
        complete(2, null);
        assertThat(b1).isCompleted();
        assertThat(b2).isCompleted();

        // Segment 1 splits: its keys' sends go to its children, in order.
        applyLayout(L2, L1);
        assertThat(valuesOfKey(3, KEY_A)).containsExactly("a1", "a2");
        completeAll();
        assertThat(segmentOf(a1)).isEqualTo(3);
        assertThat(segmentOf(a2)).isEqualTo(3);
        assertThat(keyless).isCompleted();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aLayoutAppliedWhileReleasingStopsTheRestOfTheBatch() {
        create(L0);
        var a1 = send(KEY_A, "a1");
        var a2 = send(KEY_A, "a2");
        applyLayout(L1, L0);
        // Sends without a key are not held: they start the dispatch chains of segments 1 and 2, so
        // that the re-sent a1 is handed to segment 1's producer while the batch is released.
        send(null, "k1");
        send(null, "k2");
        complete(1, null);
        complete(2, null);
        var a3 = send(KEY_A, "a3");

        // Segment 1 splits right after a1 is re-sent to it, before a2 is: a2 must wait for a1 to be
        // re-sent again, rather than go to segment 3 ahead of it.
        AtomicBoolean split = new AtomicBoolean();
        producer.afterV4EnqueueHook = __ -> {
            Sent last = sent.get(sent.size() - 1);
            if (last.segmentId() == 1 && last.value().equals("a1") && split.compareAndSet(false, true)) {
                listener.onLayoutChange(L2, L1);
            }
        };
        complete(0, new TopicTerminatedException("sealed"));
        assertThat(split).isTrue();
        assertThat(valuesOfKey(1, KEY_A)).containsExactly("a1");
        assertThat(values(3)).isEmpty();

        complete(1, new TopicTerminatedException("sealed"));
        assertThat(values(3)).containsExactly("a1", "a2", "a3");
        completeAll();
        assertThat(segmentOf(a1)).isEqualTo(3);
        assertThat(segmentOf(a2)).isEqualTo(3);
        assertThat(segmentOf(a3)).isEqualTo(3);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void closingTheClientFailsTheWaitingSendsWhenTheirReleaseIsDropped() throws Exception {
        create(L0);
        client.registerProducer(producer);
        // Shutting the v4 client down drops the dispatch executor's queued tasks.
        doAnswer(__ -> {
            dispatchExecutor.shutdownNow();
            return null;
        }).when(v4).close();

        var a1 = send(KEY_A, "a1");
        applyLayout(L1, L0);
        var a2 = send(KEY_A, "a2");
        // a1 fails on the sealed segment while the dispatch executor is behind: the release of a1
        // and a2 is queued when the client closes.
        dispatchExecutor.paused = true;
        complete(0, new TopicTerminatedException("sealed"));
        assertThat(dispatchExecutor.tasks).isNotEmpty();

        client.close();
        Class<?> alreadyClosed = org.apache.pulsar.client.api.v5.PulsarClientException.AlreadyClosedException.class;
        assertThat(a1).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                .havingCause().isInstanceOf(alreadyClosed);
        assertThat(a2).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                .havingCause().isInstanceOf(alreadyClosed);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void closingTheClientFailsTheSendsBehindAQueuedChainHop() {
        create(L0);
        client.registerProducer(producer);
        // The send's dispatch chain starts with a hop to the dispatch executor, which is behind.
        dispatchExecutor.paused = true;
        var a1 = send(KEY_A, "a1");
        assertThat(sent).isEmpty();

        // Closing the v4 client would drop the hop: closing the producer fails the send without it.
        var closed = client.closeAsync();
        assertThat(closed).isCompleted();
        verify(v4).closeAsync();
        assertClosedFailure(a1);
        assertThat(memory.currentUsage()).isZero();

        dispatchExecutor.paused = false;
        dispatchExecutor.runAll();
        assertThat(sent).isEmpty();
    }

    @Test
    public void closingTheClientCompletesTheWaitingSendsBeforeItsExecutorsShutDown() {
        // The completion executor is behind, and closing the v4 client drops its queued tasks.
        var completions = new TestExecutor();
        completions.paused = true;
        completionExecutor = completions;
        when(external.getExecutor()).thenReturn(completionExecutor);
        when(v4.closeAsync()).thenAnswer(__ -> {
            completions.shutdownNow();
            dispatchExecutor.shutdownNow();
            return CompletableFuture.completedFuture(null);
        });
        create(L0);
        client.registerProducer(producer);

        send(KEY_A, "a1");
        applyLayout(L1, L0);
        // Held behind a1, which is in flight on the retiring segment 0.
        var a2 = send(KEY_A, "a2");
        assertThat(producer.waitingSendCount()).isEqualTo(1);

        assertThat(client.closeAsync()).isCompleted();
        assertClosedFailure(a2);
    }

    @Test
    public void closingTheClientWaitsForAProducerThatIsAlreadyClosing() {
        create(L0);
        client.registerProducer(producer);
        var a1 = send(KEY_A, "a1");
        assertThat(values(0)).containsExactly("a1");

        // The segment producer takes its time to close.
        var segmentClosed = new CompletableFuture<Void>();
        segmentCloseResult = segmentClosed;
        var producerClosed = producer.closeAsync();
        assertThat(producerClosed).isNotDone();

        var clientClosed = client.closeAsync();
        assertThat(clientClosed).isNotDone();
        verify(v4, never()).closeAsync();

        complete(0, new AlreadyClosedException("closed"));
        segmentClosed.complete(null);
        assertThat(producerClosed).isCompleted();
        assertThat(clientClosed).isCompleted();
        verify(v4).closeAsync();
        assertThat(a1).isCompletedExceptionally();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void lastSequenceIdDoesNotFallBackWhenALayoutDropsItsSegment() {
        segmentCloseResult = new CompletableFuture<>();
        create(L0);
        lastSequenceIds.put(0L, 41L);
        send(KEY_A, "a");
        assertThat(producer.lastSequenceId()).isEqualTo(41);

        // Dropped, but not closed yet: the acknowledgement still arrives.
        applyLayout(L1, L0);
        assertThat(closedSegments).isEmpty();
        assertThat(producer.lastSequenceId()).isEqualTo(41);
        lastSequenceIds.put(0L, 42L);
        assertThat(producer.lastSequenceId()).isEqualTo(42);

        // Being closed.
        complete(0, null);
        assertThat(closedSegments).containsExactly(0L);
        assertThat(producer.lastSequenceId()).isEqualTo(42);

        segmentCloseResult.complete(null);
        assertThat(producer.lastSequenceId()).isEqualTo(42);
        lastSequenceIds.put(1L, 43L);
        send(KEY_A, "b");
        completeAll();
        assertThat(producer.lastSequenceId()).isEqualTo(43);
    }

    @Test
    public void closingTheClientDoesNotWaitForASegmentProducerThatIsNotCreatedYet() {
        // The segment producer waits for exclusive access, which another client holds.
        var creation = new CompletableFuture<Producer<String>>();
        doAnswer(__ -> creation).when(v4).createSegmentProducerAsync(any(), any());
        create(L0);
        client.registerProducer(producer);
        var a1 = send(KEY_A, "a1");
        assertThat(a1).isNotDone();

        assertThat(client.closeAsync()).isCompleted();
        verify(v4).closeAsync();
        assertClosedFailure(a1);
        assertThat(memory.currentUsage()).isZero();

        // Created after all: it is closed, and nothing is sent to it.
        creation.complete(segmentProducer(0));
        dispatchExecutor.runAll();
        assertThat(closedSegments).contains(0L);
        assertThat(sent).isEmpty();
    }

    @Test
    public void sequenceIdsAreSentInCallOrderToTheSegmentOfAMerge() {
        create(L1);
        var s7 = send(KEY_B, 7);
        applyLayout(MERGED, L1);

        // Segment 1, which owned this key, had nothing in flight. But segment 5 would take 7 for a
        // duplicate once it has stored 10.
        var s10 = send(KEY_A, 10);
        assertThat(values(5)).isEmpty();
        assertThat(producer.waitingSendCount()).isEqualTo(1);

        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(5)).containsExactly("7", "10");
        // Nothing is held any more.
        var s11 = send(KEY_A, 11);
        assertThat(values(5)).containsExactly("7", "10", "11");
        completeAll();
        assertThat(List.of(s7, s10, s11)).allMatch(send -> segmentOf(send) == 5);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void parkedSequenceIdsWaitForEveryRetiringSegment() {
        create(L1);
        send(KEY_B, 5);
        send(KEY_A, 7);
        applyLayout(MERGED, L1);
        var s8 = send(KEY_A, 8);

        // Segment 1 has retired, but 5 can still come back from segment 2.
        complete(1, new TopicTerminatedException("sealed"));
        assertThat(values(5)).isEmpty();
        assertThat(producer.waitingSendCount()).isEqualTo(2);

        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(5)).containsExactly("5", "7", "8");
        completeAll();
        assertThat(segmentOf(s8)).isEqualTo(5);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aSequenceIdWithoutAKeyIsReSentToASuccessorOfItsSegment() {
        create(L1);
        long low = sequenceIdIn(0, 0x0000, 0x7fff);
        long high = sequenceIdIn(low + 1, 0x8000, 0xffff);
        var lowSend = send(null, low);
        send(null, high);
        assertThat(values(1)).containsExactly(String.valueOf(low));
        assertThat(values(2)).containsExactly(String.valueOf(high));
        complete(2, null);

        // Segment 2 has stored the higher ID and stays: it would take the lower one for a duplicate.
        applyLayout(L2, L1);
        complete(1, new TopicTerminatedException("sealed"));
        assertThat(values(2)).containsExactly(String.valueOf(high));
        completeAll();
        assertThat(segmentOf(lowSend)).isIn(3L, 4L);
    }

    @Test
    public void aMergeAppliedWhileReleasingKeepsTheSequenceIdsInOrder() {
        create(L1);
        send(KEY_A, 7);
        applyLayout(L2, L1);
        send(KEY_A, 8);

        // Segment 1 has retired. Right after 7 is routed to segment 3, before 8 is, all segments merge,
        // and the application sends 10, with a key that segment 1 didn't own.
        AtomicBoolean merged = new AtomicBoolean();
        producer.queuedDispatchHook = __ -> {
            if (merged.compareAndSet(false, true)) {
                listener.onLayoutChange(ALL_MERGED, L2);
                send(KEY_B, 10);
            }
        };
        complete(1, new TopicTerminatedException("sealed"));
        assertThat(merged).isTrue();
        assertThat(values(3)).isEmpty();
        assertThat(values(9)).containsExactly("7", "8", "10");
        completeAll();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void sequenceIdsStayInOrderWhenAMergedSegmentSplitsWhileItsParentRetires() {
        create(L1);
        send(KEY_B, 7);
        applyLayout(MERGED, L1);
        send(KEY_A, 15);
        applyLayout(MERGED_THEN_SPLIT, MERGED);
        // In this layout, no key of segment 6 overlaps segment 2, which still retires.
        send(KEY_A, 20);
        assertThat(sent).hasSize(1);

        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(5)).isEmpty();
        assertThat(values(6)).containsExactly("15", "20");
        assertThat(values(7)).containsExactly("7");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void heldSequenceIdsFailWithAnEarlierOneThatTimesOut() throws Exception {
        create(L1, 1000);
        List<String> failures = new ArrayList<>();
        var s7 = send(KEY_B, 7);
        recordFailure(s7, "7", failures);
        applyLayout(MERGED, L1);
        var s8 = send(KEY_A, 8);
        recordFailure(s8, "8", failures);
        var s9 = send(KEY_B, 9);
        recordFailure(s9, "9", failures);

        sendTimeouts.get(0).fire();
        dispatchExecutor.runAll();
        // Sent now, 8 would make segment 5 drop a second attempt to send 7.
        assertThat(values(5)).isEmpty();
        assertThat(failures).containsExactly("7", "8", "9");
        assertThat(List.of(s7, s8, s9)).allSatisfy(ScalableTopicProducerOrderingTest::assertTimedOut);
        assertThat(sendTimeouts.subList(1, 3)).allMatch(TestTimeout::isCancelled);
        assertThat(memory.currentUsage()).isZero();

        // The application sends them again, in order.
        send(KEY_B, 7);
        send(KEY_A, 8);
        assertThat(values(5)).containsExactly("7", "8");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aSequenceIdInFlightIsNotReSentAfterAnEarlierOneTimedOut() throws Exception {
        create(L1, 1000);
        var s7 = send(KEY_B, 7);
        var s8 = send(KEY_B, 8);
        var s9 = send(KEY_A, 9);
        sendTimeouts.get(0).fire();
        dispatchExecutor.runAll();
        assertTimedOut(s7);
        // Their segments' producers have them: they can still be stored.
        assertThat(s8).isNotDone();
        assertThat(s9).isNotDone();

        applyLayout(MERGED, L1);
        complete(1, null);
        assertThat(segmentOf(s9)).isEqualTo(1);
        complete(s -> s.value().equals("8"), new TopicTerminatedException("sealed"));
        assertTimedOut(s8);
        assertThat(values(5)).isEmpty();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(producer.inFlightSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();

        send(KEY_B, 7);
        assertThat(values(5)).containsExactly("7");
    }

    /** Which messages go to segment 1 (A), whose producer is there first, and which to segment 2 (B). */
    @DataProvider
    public static Object[][] sentWhileOthersWait() {
        return new Object[][] {{"A"}, {"ABB"}, {"BAB"}, {"BBA"}, {"ABABA"}};
    }

    @Test(dataProvider = "sentWhileOthersWait")
    public void onlyTheSequenceIdsThatStillWaitFailTogether(String keys) throws Exception {
        Map<Long, CompletableFuture<Producer<String>>> creations =
                Map.of(1L, new CompletableFuture<>(), 2L, new CompletableFuture<>());
        doAnswer(invocation -> {
            ProducerConfigurationData conf = invocation.getArgument(0);
            return creations.get(segmentIds.get(conf.getTopicName()));
        }).when(v4).createSegmentProducerAsync(any(), any());
        create(L1, 1000);
        List<String> failures = new ArrayList<>();
        List<String> waiting = new ArrayList<>();
        for (int id = 0; id < keys.length(); id++) {
            boolean waits = keys.charAt(id) == 'B';
            recordFailure(send(waits ? KEY_B : KEY_A, id), String.valueOf(id), failures);
            if (waits) {
                waiting.add(String.valueOf(id));
            }
        }
        assertThat(producer.unsentCount()).isEqualTo(keys.length());

        creations.get(1L).complete(segmentProducer(1));
        dispatchExecutor.runAll();
        assertThat(producer.unsentCount()).isEqualTo(waiting.size());
        if (!waiting.isEmpty()) {
            sendTimeouts.get(Integer.parseInt(waiting.get(0))).fire();
        }
        assertThat(failures).isEqualTo(waiting);
        assertThat(producer.unsentCount()).isZero();

        send(KEY_B, 10);
        send(KEY_B, 11);
        assertThat(producer.unsentCount()).isEqualTo(2);
        creations.get(2L).complete(segmentProducer(2));
        dispatchExecutor.runAll();
        assertThat(producer.unsentCount()).isZero();
        assertThat(values(2)).containsExactly("10", "11");
        completeAll();
        assertThat(failures).isEqualTo(waiting);
        assertThat(producer.inFlightSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void sequenceIdsQueuedForASegmentProducerFailWithAnEarlierOneThatTimesOut() throws Exception {
        create(L1, 1000);
        send(KEY_B, 7);
        var creation = new CompletableFuture<Producer<String>>();
        doAnswer(__ -> creation).when(v4).createSegmentProducerAsync(any(), any());
        applyLayout(MERGED, L1);
        var s8 = send(KEY_A, 8);
        complete(2, new TopicTerminatedException("sealed"));
        // Both were released, and wait for the producer of segment 5.
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(producer.queuedDispatchCount()).isEqualTo(2);

        sendTimeouts.get(0).fire();
        assertTimedOut(s8);
        assertThat(producer.queuedDispatchCount()).isZero();
        send(KEY_B, 7);
        creation.complete(segmentProducer(5));
        dispatchExecutor.runAll();
        assertThat(values(5)).containsExactly("7");
        completeAll();
        assertThat(producer.inFlightSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void heldSequenceIdsFailWithAnEarlierOneWhoseRetirementExpires() {
        create(L1);
        var s7 = send(KEY_B, 7);
        complete(2, new TopicTerminatedException("sealed"));
        var s8 = send(KEY_B, 8);
        var s9 = send(KEY_A, 9);
        assertThat(producer.waitingSendCount()).isEqualTo(3);

        // No layout arrives.
        producer.checkRetirement(2, 10);
        dispatchExecutor.runAll();
        assertThat(List.of(s7, s8, s9)).allMatch(CompletableFuture::isCompletedExceptionally);
        assertThat(sent).hasSize(1);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();

        send(KEY_A, 10);
        assertThat(values(1)).containsExactly("10");
    }

    @Test
    public void anySequenceIdThatExpiresFailsAllThatNoSegmentProducerHas() throws Exception {
        create(L1, 1000);
        var s7 = send(KEY_B, 7);
        applyLayout(MERGED, L1);
        var s8 = send(KEY_A, 8);
        var s9 = send(KEY_A, 9);
        var s10 = send(KEY_A, 10);

        sendTimeouts.get(2).fire();
        dispatchExecutor.runAll();
        assertThat(List.of(s8, s9, s10)).allSatisfy(ScalableTopicProducerOrderingTest::assertTimedOut);
        // Its segment's producer has it, so it can still be stored. But it isn't sent anywhere else.
        assertThat(s7).isNotDone();
        var retried = send(KEY_A, 8);
        complete(2, new TopicTerminatedException("sealed"));
        assertTimedOut(s7);
        // The application must send 7 again before it.
        assertTimedOut(retried);
        assertThat(values(5)).isEmpty();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aSequenceIdThatTimesOutWhileReleasingStopsTheRestOfTheBatch() {
        create(L1, 1000);
        var s7 = send(KEY_B, 7);
        applyLayout(MERGED, L1);
        var s8 = send(KEY_A, 8);
        // Right after 7 is routed to segment 5, before 8 is.
        AtomicBoolean expired = new AtomicBoolean();
        producer.queuedDispatchHook = __ -> {
            if (expired.compareAndSet(false, true)) {
                fire(sendTimeouts.get(0));
            }
        };
        complete(2, new TopicTerminatedException("sealed"));
        assertThat(expired).isTrue();
        assertTimedOut(s7);
        assertTimedOut(s8);
        assertThat(values(5)).isEmpty();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(producer.inFlightSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aTimeoutAfterTheAnswerFailsNoOtherSequenceId() throws Exception {
        create(L1, 1000);
        var s7 = send(KEY_B, 7);
        send(KEY_B, 8);
        applyLayout(MERGED, L1);
        var s9 = send(KEY_A, 9);
        complete(s -> s.value().equals("7"), null);
        // The timer had already started to run it.
        sendTimeouts.get(0).task().run(sendTimeouts.get(0));
        assertThat(segmentOf(s7)).isEqualTo(2);
        assertThat(s9).isNotDone();

        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(5)).containsExactly("8", "9");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aFailedProducerCreationFailsTheWaitingSequenceIdsWhateverItsCause() {
        var creation = new CompletableFuture<Producer<String>>();
        doAnswer(__ -> creation).when(v4).createSegmentProducerAsync(any(), any());
        create(L1);
        var s7 = send(KEY_B, 7);
        applyLayout(MERGED, L1);
        var s8 = send(KEY_A, 8);
        doAnswer(__ -> CompletableFuture.completedFuture(segmentProducer(5)))
                .when(v4).createSegmentProducerAsync(any(), any());

        // The key could not be loaded for the producer: it says nothing about message 7.
        creation.completeExceptionally(new CryptoException("no key"));
        dispatchExecutor.runAll();
        assertThat(s7).isCompletedExceptionally();
        assertThat(s8).isCompletedExceptionally();
        assertThat(sent).isEmpty();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aSequenceIdBlockedOnTheMemoryLimitFailsWithAnEarlierOne() throws Exception {
        memory = new MemoryLimitController(ScalableTopicProducer.PER_MESSAGE_OVERHEAD_BYTES - 1);
        when(v4.getMemoryLimitController()).thenReturn(memory);
        create(L1, 1000, true);
        // One send takes up the limit.
        var s7 = send(KEY_B, 7);
        applyLayout(MERGED, L1);
        var blocked = new CompletableFuture<org.apache.pulsar.client.api.v5.MessageId>();
        Thread caller = new Thread(() -> producer.sendInternalAsync(KEY_A, "8", null, null, 8L,
                null, null, null, null).whenComplete((id, failure) -> {
                    if (failure != null) {
                        blocked.completeExceptionally(failure);
                    } else {
                        blocked.complete(id);
                    }
                }));
        caller.start();
        Awaitility.await().until(() -> caller.getState() == Thread.State.WAITING);

        sendTimeouts.get(0).fire();
        caller.join(10_000);
        dispatchExecutor.runAll();
        assertTimedOut(s7);
        assertTimedOut(blocked);
        assertThat(values(5)).isEmpty();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void anInterruptedSynchronousSendFailsTheWaitingSequenceIds() throws Exception {
        create(L1);
        var s7 = send(KEY_B, 7);
        applyLayout(MERGED, L1);
        var interrupted = new CompletableFuture<Void>();
        Thread caller = new Thread(() -> {
            try {
                producer.sendInternal(KEY_A, "8", null, null, 8L, null, null, null, null);
            } catch (Exception e) {
                interrupted.completeExceptionally(e);
            }
        });
        caller.start();
        Awaitility.await().until(() -> producer.waitingSendCount() == 1);
        var s9 = send(KEY_A, 9);
        caller.interrupt();
        caller.join(10_000);
        assertThat(interrupted).isCompletedExceptionally();
        assertThat(s9).isCompletedExceptionally();
        dispatchExecutor.runAll();
        complete(2, null);
        assertThat(segmentOf(s7)).isEqualTo(2);
        assertThat(values(5)).isEmpty();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void flushWaitsForASequenceIdThatIsSentAfterItsFutureWasCancelled() {
        create(L1);
        send(KEY_B, 7);
        applyLayout(MERGED, L1);
        send(KEY_A, 8).cancel(false);
        complete(2, null);
        assertThat(values(5)).containsExactly("8");
        var flushed = producer.flushAsync();
        assertThat(flushed).isNotDone();
        complete(5, null);
        assertThat(flushed).isCompleted();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aRejectedMessageDoesNotFailTheLaterSequenceIds() {
        create(L1);
        var s7 = send(KEY_B, 7);
        var s8 = send(KEY_B, 8);
        applyLayout(MERGED, L1);
        var s9 = send(KEY_A, 9);
        complete(s -> s.value().equals("7"), new InvalidMessageException("too large"));
        assertThat(s7).isCompletedExceptionally();

        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(5)).containsExactly("8", "9");
        completeAll();
        assertThat(segmentOf(s8)).isEqualTo(5);
        assertThat(segmentOf(s9)).isEqualTo(5);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aSequenceIdWhoseFutureTheCallerCompletedIsStillSentInItsPlace() {
        create(L1);
        var s7 = send(KEY_B, 7);
        applyLayout(MERGED, L1);
        send(KEY_A, 8);
        // The caller may send 7 again: segment 5 must have stored it before 8, or not at all.
        s7.cancel(false);

        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(5)).containsExactly("7", "8");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void closeAndFlushCoverHeldSequenceIds() {
        create(L1);
        send(KEY_B, 7);
        applyLayout(MERGED, L1);
        var s8 = send(KEY_A, 8);
        var flushed = producer.flushAsync();
        assertThat(producer.waitingSendCount()).isEqualTo(1);
        assertThat(flushed).isNotDone();

        assertThat(producer.closeAsync()).isCompleted();
        assertClosedFailure(s8);
        complete(2, new AlreadyClosedException("closed"));
        assertThat(flushed).isDone();
        assertThat(sent).hasSize(1);
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    /** Refusals that say nothing permanent about the message. */
    @DataProvider
    private Object[][] refusals() {
        return new Object[][] {
                {new NotAllowedException("exceeds the maximum delivery delay"), false},
                {new CryptoException("the key provider failed"), false},
                {new IncompatibleSchemaException("incompatible"), false},
                // The batch was too large.
                {new InvalidMessageException("too large"), true}};
    }

    @Test(dataProvider = "refusals")
    public void aRefusalThatIsNotPermanentFailsTheWaitingSequenceIds(Exception refusal, boolean batched) {
        batching = batched;
        create(L2);
        var s7 = send(KEY_B, 7);
        var s8 = send(KEY_A, 8);
        applyLayout(ALL_MERGED, L2);
        var s9 = send(KEY_B, 9);
        assertThat(producer.waitingSendCount()).isEqualTo(1);

        complete(2, refusal);
        assertThat(s7).isCompletedExceptionally();
        assertThat(s9).isCompletedExceptionally();
        completeAll();
        assertThat(s8).isCompleted();
        assertThat(values(9)).isEmpty();
        assertThat(memory.currentUsage()).isZero();
    }

    /** Segment 1's producer waits for exclusive access, so nothing but the failure of 7 can end 8. */
    @Test
    public void aSequenceIdQueuedJustAfterAnEarlierOneFailedDoesNotWaitForItsSegmentProducer() {
        create(L1, 0);
        var s7 = send(KEY_B, 7);
        doAnswer(__ -> new CompletableFuture<>()).when(v4).createSegmentProducerAsync(any(), any());
        // 8 is routed, but not in the queue yet.
        producer.queuedDispatchHook = __ -> complete(2, new ProducerFencedException("fenced"));
        var s8 = send(KEY_A, 8);
        assertThat(s7).isCompletedExceptionally();
        assertThat(s8).isCompletedExceptionally();
        assertThat(producer.queuedDispatchCount()).isZero();
        assertThat(producer.inFlightSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aSequenceIdIsNotHandedOverWhenAnEarlierOneFailsWhileItsMessageIsBuilt() {
        create(L1);
        var s7 = send(KEY_B, 7);
        whileBuilding = () -> complete(2, new ProducerFencedException("fenced"));
        var s8 = send(KEY_B, 8);
        assertThat(s7).isCompletedExceptionally();
        assertThat(s8).isCompletedExceptionally();
        assertThat(values(2)).containsExactly("7");
        assertThat(memory.currentUsage()).isZero();
    }

    /** The first message for a segment is handed over by the dispatch executor, a later one by the caller. */
    @DataProvider(name = "errorsWhileBuilding")
    public static Object[][] errorsWhileBuilding() {
        return new Object[][] {{true, 0}, {true, 30_000}, {false, 0}, {false, 30_000}};
    }

    @Test(dataProvider = "errorsWhileBuilding")
    public void anErrorWhileAMessageIsBuiltFailsOnlyItsSend(boolean firstMessage, long sendTimeoutMs) {
        create(L1, sendTimeoutMs);
        if (!firstMessage) {
            send(KEY_B, "a");
            completeAll();
            sent.clear();
        }
        Error error = new AssertionError("injected");
        whileBuilding = () -> {
            throw error;
        };
        var b = send(KEY_B, "b");
        assertThat(b).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                .havingCause().isInstanceOf(org.apache.pulsar.client.api.v5.PulsarClientException.class)
                .withCause(error);
        assertThat(memory.currentUsage()).isZero();
        assertThat(sendTimeouts).allMatch(TestTimeout::isCancelled);

        var c = send(KEY_B, "c");
        assertThat(values(2)).containsExactly("c");
        completeAll();
        assertThat(c).isCompleted();
        assertThat(memory.currentUsage()).isZero();
        assertThat(producer.closeAsync()).isCompleted();
    }

    private enum HandOverStep { CHECK_REGISTRATION, BUILD, HAND_OVER }

    /** A message in a transaction goes through the queue, the others are handed over directly. */
    @DataProvider(name = "stepsOfAHandOver")
    public static Object[][] stepsOfAHandOver() {
        return new Object[][] {{HandOverStep.BUILD, false}, {HandOverStep.HAND_OVER, false},
                {HandOverStep.CHECK_REGISTRATION, true}, {HandOverStep.BUILD, true}, {HandOverStep.HAND_OVER, true}};
    }

    /** Without a send timeout, nothing else would end the send. */
    @Test(dataProvider = "stepsOfAHandOver")
    public void anErrorBeforeAMessageIsHandedOverEndsItsSend(HandOverStep step, boolean transactional) {
        create(L1, 0);
        var test = new TestTransaction();
        send(KEY_B, "a");
        send(KEY_B, "b", test);
        // Another thread can hand this one over, once its topic is registered.
        awaitValues(2, "a", "b");
        completeAll();
        sent.clear();

        Error error = new AssertionError("injected");
        Runnable failing = () -> {
            throw error;
        };
        switch (step) {
            case CHECK_REGISTRATION -> afterTaken = failing;
            case BUILD -> whileBuilding = failing;
            case HAND_OVER -> whileHandingOver = failing;
        }
        var c = transactional ? send(KEY_B, "c", test) : send(KEY_B, "c");
        Awaitility.await().pollInSameThread().untilAsserted(() -> {
            dispatchExecutor.runAll();
            assertThat(c).isDone();
        });
        assertThat(c).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                .havingCause().isInstanceOf(org.apache.pulsar.client.api.v5.PulsarClientException.class)
                .withCause(error);
        assertThat(memory.currentUsage()).isZero();

        var d = send(KEY_B, "d");
        awaitValues(2, "d");
        completeAll();
        assertThat(d).isCompleted();
        assertThat(producer.closeAsync()).isCompleted();
    }

    @Test
    public void anErrorAfterAMessageIsHandedOverDoesNotFailItsSend() {
        create(L1, 1000);
        send(KEY_B, "a");
        completeAll();
        sent.clear();
        producer.afterV4EnqueueHook = __ -> {
            producer.afterV4EnqueueHook = null;
            throw new AssertionError("injected");
        };
        var b = send(KEY_B, "b");
        assertThat(b).isNotDone();
        var c = send(KEY_B, "c");
        assertThat(values(2)).containsExactly("b", "c");
        completeAll();
        assertThat(c).isCompleted();
        fire(sendTimeouts.get(1));
        assertTimedOut(b);
        assertThat(memory.currentUsage()).isZero();
        assertThat(producer.closeAsync()).isCompleted();
    }

    /** The segment is dropped while the message is built, and an error follows when a successor has the message. */
    @Test
    public void anErrorAfterASuccessorHasAMessageDoesNotFailItsSend() {
        create(L0, 0);
        send(KEY_A, "a");
        completeAll();
        sent.clear();
        AtomicBoolean thrown = new AtomicBoolean();
        whileBuilding = () -> {
            applyLayout(L1, L0);
            dispatchExecutor.afterExecute = () -> {
                if (!values(1).isEmpty() && thrown.compareAndSet(false, true)) {
                    throw new AssertionError("injected");
                }
            };
        };
        var b = send(KEY_A, "b");
        assertThat(thrown).isTrue();
        assertThat(b).isNotDone();
        assertThat(values(0)).isEmpty();
        assertThat(values(1)).containsExactly("b");

        var c = send(KEY_A, "c");
        assertThat(values(1)).containsExactly("b", "c");
        completeAll();
        assertThat(segmentOf(b)).isEqualTo(1);
        assertThat(c).isCompleted();
        assertThat(memory.currentUsage()).isZero();
        assertThat(producer.closeAsync()).isCompleted();
    }

    @Test
    public void anErrorWhileAMessageIsBuiltLetsTheMessagesBehindItGo() {
        create(L1, 0);
        dispatchExecutor.paused = true;
        var a = send(KEY_B, "a");
        var b = send(KEY_B, "b");
        whileBuilding = () -> {
            throw new AssertionError("injected");
        };
        dispatchExecutor.paused = false;
        dispatchExecutor.runAll();
        assertThat(a).isCompletedExceptionally();
        assertThat(values(2)).containsExactly("b");
        completeAll();
        assertThat(b).isCompleted();
        assertThat(memory.currentUsage()).isZero();
    }

    @DataProvider(name = "buildFails")
    public static Object[][] buildFails() {
        return new Object[][] {{false}, {true}};
    }

    /**
     * 8 waits behind 7, which is being built, and times out. 7 fails at the same moment, not only when it is built:
     * the application must know that before it sends 8 again.
     */
    @Test(dataProvider = "buildFails")
    public void aSequenceIdThatIsBeingBuiltFailsTogetherWithAHigherOne(boolean buildFails) {
        create(L1, 1000);
        dispatchExecutor.paused = true;
        var s7 = send(KEY_B, 7);
        whileBuilding = () -> {
            var s8 = send(KEY_B, 8);
            fire(sendTimeouts.get(1));
            assertTimedOut(s8);
            assertTimedOut(s7);
            send(KEY_B, 7);
            send(KEY_B, 8);
            if (buildFails) {
                throw new IllegalStateException("injected");
            }
        };
        dispatchExecutor.paused = false;
        dispatchExecutor.runAll();
        // Only those that were sent again
        assertThat(values(2)).containsExactly("7", "8");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    /** 7 has a segment but isn't in its queue yet when 8 times out. */
    @Test
    public void aSequenceIdOnItsWayToTheQueueFailsTogetherWithAHigherOne() {
        create(L1, 1000);
        var creation = new CompletableFuture<Producer<String>>();
        doReturn(creation).when(v4).createSegmentProducerAsync(any(), any());
        producer.queuedDispatchHook = __ -> {
            producer.queuedDispatchHook = null;
            var s8 = send(KEY_B, 8);
            fire(sendTimeouts.get(1));
            assertTimedOut(s8);
            assertThat(producer.unsentCount()).isZero();
        };
        var s7 = send(KEY_B, 7);
        assertTimedOut(s7);
        assertThat(producer.queuedDispatchCount()).isZero();

        send(KEY_B, 7);
        send(KEY_B, 8);
        creation.complete(segmentProducer(2));
        dispatchExecutor.runAll();
        assertThat(values(2)).containsExactly("7", "8");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    /**
     * Two threads send with sequence IDs, and both are in a call when an earlier send times out. Both sends fail, but
     * not the ones that the threads send again while the other one is still in its call.
     */
    @Test(dataProvider = "booleans")
    public void aTimeoutDoesNotKeepThreadsFailingEachOther(boolean whileBuilding) {
        create(L1, 1000);
        send(KEY_A, 1);
        send(KEY_B, 2);
        completeAll();
        var s3 = send(KEY_A, 3);
        try (var threads = Executors.newFixedThreadPool(2)) {
            var s4 = sendPaused(threads, KEY_A, 4, whileBuilding);
            var s5 = sendPaused(threads, KEY_B, 5, whileBuilding);
            fire(sendTimeouts.get(2));
            assertTimedOut(s3);
            assertTimedOut(s4.resume());
            var again4 = sendPaused(threads, KEY_A, 4, whileBuilding);
            assertTimedOut(s5.resume());
            var again5 = sendPaused(threads, KEY_B, 5, whileBuilding);
            var result4 = again4.resume();
            var result5 = again5.resume();
            completeAll();
            assertThat(result4).isCompleted();
            assertThat(result5).isCompleted();
        }
        assertThat(memory.currentUsage()).isZero();
    }

    /**
     * As before, but the threads are building messages of calls that have returned, for two segments. An application
     * that sends them again at once finds the queues still being drained by these threads.
     */
    @Test
    public void aTimeoutDoesNotKeepMessagesOfTwoSegmentsFailingEachOther() {
        create(L1, 1000);
        send(KEY_A, 1);
        send(KEY_B, 2);
        completeAll();
        var s3 = send(KEY_A, 3);
        try (var threads = Executors.newFixedThreadPool(2)) {
            var s4 = sendPaused(threads, KEY_A, 4, true);
            var s5 = sendPaused(threads, KEY_B, 5, true);
            var s6 = new PausedSend(KEY_A, 6, true, Runnable::run);
            var s7 = new PausedSend(KEY_B, 7, true, Runnable::run);
            var again6 = new CompletableFuture<PausedSend>();
            var again7 = new CompletableFuture<PausedSend>();
            s6.result().whenComplete((__, ___) -> again6.complete(new PausedSend(KEY_A, 6, true, Runnable::run)));
            s7.result().whenComplete((__, ___) -> again7.complete(new PausedSend(KEY_B, 7, true, Runnable::run)));
            s4.go.complete(null);
            s6.awaitEntered();
            s5.go.complete(null);
            s7.awaitEntered();

            fire(sendTimeouts.get(2));
            assertTimedOut(s3);
            s6.go.complete(null);
            again6.orTimeout(10, TimeUnit.SECONDS).join().awaitEntered();
            s7.go.complete(null);
            again7.orTimeout(10, TimeUnit.SECONDS).join().awaitEntered();
            again6.join().go.complete(null);
            again7.join().go.complete(null);
            // The threads return when their queues are empty.
            s4.result();
            s5.result();
            assertTimedOut(s6.result());
            assertTimedOut(s7.result());
            completeAll();
            assertThat(again6.join().result()).isCompleted();
            assertThat(again7.join().result()).isCompleted();
        }
        assertThat(memory.currentUsage()).isZero();
    }

    /** 3 times out at the moment when 4 is built: either 4 fails with it, or the segment gets 4, never both. */
    @Test
    public void aSequenceIdThatFailsWhenItIsBuiltIsNotHandedOver() throws Exception {
        create(L1, 1000);
        send(KEY_A, 1);
        send(KEY_B, 2);
        completeAll();
        try (var threads = Executors.newFixedThreadPool(1)) {
            for (int id = 3; id < 1000; id += 2) {
                send(KEY_A, id);
                var timeout = sendTimeouts.get(sendTimeouts.size() - 1);
                var next = sendPaused(threads, KEY_B, id + 1, true);
                next.go.complete(null);
                fire(timeout);
                var result = next.result();
                boolean handedOver = values(2).contains(String.valueOf(id + 1));
                assertThat(result.isCompletedExceptionally()).as("%s failed", id + 1).isEqualTo(!handedOver);
                completeAll();
                sent.clear();
            }
        }
        assertThat(memory.currentUsage()).isZero();
    }

    private PausedSend sendPaused(Executor thread, String key, long sequenceId, boolean whileBuilding) {
        var paused = new PausedSend(key, sequenceId, whileBuilding, thread);
        paused.awaitEntered();
        return paused;
    }

    /** A send that waits where its value is encoded, or its message is built for the segment producer. */
    private final class PausedSend {
        final CompletableFuture<Void> entered = new CompletableFuture<>();
        final CompletableFuture<Void> go = new CompletableFuture<>();
        final CompletableFuture<CompletableFuture<org.apache.pulsar.client.api.v5.MessageId>> call;

        PausedSend(String key, long sequenceId, boolean whileBuilding, Executor thread) {
            // Read when the message is built
            Map<String, String> properties = !whileBuilding ? null : new AbstractMap<>() {
                @Override
                public Set<Entry<String, String>> entrySet() {
                    pause();
                    return Map.of("name", "value").entrySet();
                }
            };
            if (!whileBuilding) {
                whileEncoding.put(String.valueOf(sequenceId), this::pause);
            }
            call = CompletableFuture.supplyAsync(() -> producer.sendInternalAsync(key, String.valueOf(sequenceId),
                    properties, null, sequenceId, null, null, null, null), thread);
        }

        private void pause() {
            if (entered.complete(null)) {
                go.orTimeout(10, TimeUnit.SECONDS).join();
            }
        }

        void awaitEntered() {
            assertThat(entered).succeedsWithin(10, TimeUnit.SECONDS);
        }

        /** Go on, and wait until the call returns. */
        CompletableFuture<org.apache.pulsar.client.api.v5.MessageId> resume() {
            go.complete(null);
            return result();
        }

        CompletableFuture<org.apache.pulsar.client.api.v5.MessageId> result() {
            return call.orTimeout(10, TimeUnit.SECONDS).join();
        }
    }

    /** 8, behind 7 in the same batch, fails with it at once, so that it can't fail the 7 that is sent again. */
    @Test
    public void theRestOfAReleasedBatchFailsWithASequenceIdButNotTheOneSentAgain() {
        create(L1, 1000);
        var s7 = send(KEY_B, 7);
        applyLayout(MERGED, L1);
        var s8 = send(KEY_A, 8);
        List<CompletableFuture<?>> retried = new ArrayList<>();
        s7.whenComplete((__, ___) -> retried.add(send(KEY_B, 7)));
        producer.queuedDispatchHook = __ -> {
            producer.queuedDispatchHook = null;
            fire(sendTimeouts.get(0));
            assertTimedOut(s8);
        };
        complete(2, new TopicTerminatedException("sealed"));
        assertTimedOut(s7);
        assertThat(values(5)).containsExactly("7");

        send(KEY_A, 8);
        assertThat(values(5)).containsExactly("7", "8");
        completeAll();
        assertThat(retried).singleElement().satisfies(retry -> assertThat(retry).isCompleted());
        assertThat(memory.currentUsage()).isZero();
    }

    /**
     * 7 has failed, and its result is on its way to the application, when 8 fails on an IO thread. When the
     * application is called back for 8, it sees that 7 has failed: otherwise it could send 8 again before 7.
     *
     * @param together whether 7 is being built and fails because of 8, or has timed out before
     */
    @Test(dataProvider = "booleans")
    public void aFailureOnAnIoThreadIsReportedAfterThatOfALowerSequenceId(boolean together) {
        TestExecutor completions = new TestExecutor();
        completions.testThread = Thread.currentThread();
        completions.paused = true;
        when(external.getExecutor()).thenReturn(completions);
        AtomicBoolean ioThread = new AtomicBoolean();
        EventLoop eventLoop = mock(EventLoop.class);
        when(eventLoop.inEventLoop()).thenAnswer(__ -> ioThread.get());
        when(v4.eventLoopGroup().iterator()).thenAnswer(__ -> List.of(eventLoop).iterator());
        create(L1, 1000);
        send(KEY_A, 1);
        completeAll();
        dispatchExecutor.paused = together;
        var s7 = send(KEY_B, 7);
        List<Boolean> failed = new ArrayList<>();
        Runnable failureOf8 = () -> {
            var s8 = send(KEY_A, 8);
            s8.whenComplete((__, ___) -> failed.add(s7.isCompletedExceptionally()));
            if (!together) {
                fire(sendTimeouts.get(1));
            }
            ioThread.set(true);
            complete(1, new ProducerFencedException("fenced"));
            ioThread.set(false);
        };
        if (together) {
            whileBuilding = failureOf8;
            dispatchExecutor.paused = false;
            dispatchExecutor.runAll();
            assertThat(values(2)).isEmpty();
        } else {
            failureOf8.run();
        }
        completions.paused = false;
        completions.runAll();
        assertThat(failed).containsExactly(true);
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void flushFailsWithASequenceIdWhoseFutureTheCallerCompletesMeanwhile() {
        TestExecutor completions = new TestExecutor();
        completions.testThread = Thread.currentThread();
        completions.paused = true;
        when(external.getExecutor()).thenReturn(completions);
        create(L1);
        var s7 = send(KEY_B, 7);
        var flushed = producer.flushAsync();
        complete(2, new ProducerFencedException("fenced"));
        // The failure is on its way to the caller.
        assertThat(s7.complete(null)).isTrue();
        completions.paused = false;
        completions.runAll();
        assertThat(flushed).isCompletedExceptionally();
        assertThat(memory.currentUsage()).isZero();
    }

    private static void fire(TestTimeout timeout) {
        try {
            timeout.fire();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    /** The caller ends its futures; the messages belong to the transaction all the same. */
    @Test
    public void aCommitWaitsForHeldSendsWhoseFuturesTheCallerHasCompleted() {
        create(L0);
        send(KEY_A, "a");
        applyLayout(L1, L0);
        var test = new TestTransaction();
        send(KEY_A, "b", test).cancel(false);
        send(KEY_A, "c", test).complete(null);
        var flushed = producer.flushAsync();
        assertThat(producer.waitingSendCount()).isEqualTo(2);
        var commit = test.txn.async().commit();
        assertThat(commit).isNotDone();

        complete(0, null);
        awaitValues(1, "b", "c");
        assertThat(commit).isNotDone();
        assertThat(flushed).isNotDone();
        completeAll();
        assertThat(flushed).isCompleted();
        assertThat(commit).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aCommitFailsIfAHeldSendFails() throws Exception {
        create(L0, 1000);
        send(KEY_A, "a");
        applyLayout(L1, L0);
        var test = new TestTransaction();
        var b = send(KEY_A, "b", test);
        var commit = test.txn.async().commit();
        fire(sendTimeouts.get(1));
        assertTimedOut(b);
        assertConflict(commit);
        assertThat(test.txn.state()).isEqualTo(org.apache.pulsar.client.api.v5.Transaction.State.ABORTED);
    }

    /** The segment's producer is never created and there is no send timeout. */
    @Test
    public void theTimeoutOfTheTransactionEndsACommitWhoseSendNeverEnds() {
        create(L0, 0);
        doAnswer(__ -> new CompletableFuture<>()).when(v4).createSegmentProducerAsync(any(), any());
        var test = new TestTransaction();
        var a = send(KEY_A, "a", test);
        var commit = test.txn.async().commit();
        assertThat(commit).isNotDone();
        test.timeOut();
        assertConflict(commit);
        assertThat(a).isNotDone();
        producer.closeAsync();
        assertClosedFailure(a);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aSynchronousSendThatIsHeldBelongsToTheCommit() throws Exception {
        create(L0);
        send(KEY_A, "a");
        applyLayout(L1, L0);
        var test = new TestTransaction();
        var sentB = new CompletableFuture<Void>();
        Thread caller = new Thread(() -> {
            try {
                producer.sendInternal(KEY_A, "b", null, null, null, null, null, null, test.txn);
                sentB.complete(null);
            } catch (Exception e) {
                sentB.completeExceptionally(e);
            }
        });
        caller.start();
        Awaitility.await().until(() -> producer.waitingSendCount() == 1);
        var commit = test.txn.async().commit();
        complete(0, null);
        awaitValues(1, "b");
        assertThat(commit).isNotDone();
        completeAll();
        assertThat(sentB).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(commit).succeedsWithin(10, TimeUnit.SECONDS);
        caller.join(10_000);
    }

    @Test
    public void aSendAfterTheCommitStartedIsRefused() {
        create(L0);
        var test = new TestTransaction();
        send(KEY_A, "a", test);
        var commit = test.txn.async().commit();
        var b = send(KEY_A, "b", test);
        assertThat(b).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                .havingCause().isInstanceOf(TransactionConflictException.class);
        awaitValues(0, "a");
        completeAll();
        assertThat(commit).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(values(0)).containsExactly("a");
        assertThat(producer.inFlightSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aCommitFromTheContinuationOfItsLastSendDoesNotWaitForItself() {
        create(L0);
        var test = new TestTransaction();
        var committed = send(KEY_A, "a", test).thenCompose(__ -> test.txn.async().commit());
        awaitValues(0, "a");
        completeAll();
        assertThat(committed).succeedsWithin(10, TimeUnit.SECONDS);
    }

    /** With sequence IDs, a failed send can fail the waiting ones, but not one that was never taken. */
    @Test
    public void aRefusedSendDoesNotFailTheSequenceIdThatTheCommitWaitsFor() {
        create(L0);
        send(KEY_A, 6);
        applyLayout(L1, L0);
        var test = new TestTransaction();
        var s7 = send(KEY_A, 7, test);
        assertThat(producer.waitingSendCount()).isEqualTo(1);
        var commit = test.txn.async().commit();
        var s8 = send(KEY_A, 8, test);
        assertThat(s8).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                .havingCause().isInstanceOf(TransactionConflictException.class);
        assertThat(s7).isNotDone();

        complete(0, null);
        awaitValues(1, "7");
        completeAll();
        assertThat(s7).isCompleted();
        assertThat(commit).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aCommitWaitsForTheCreationOfTheSegmentProducer() {
        create(L0);
        var creation = new CompletableFuture<Producer<String>>();
        doAnswer(__ -> creation).when(v4).createSegmentProducerAsync(any(), any());
        var test = new TestTransaction();
        var a = send(KEY_A, "a", test);
        var commit = test.txn.async().commit();
        assertThat(commit).isNotDone();
        verify(test.coordinator, never()).commitAsync(any());

        creation.complete(segmentProducer(0));
        awaitValues(0, "a");
        assertThat(commit).isNotDone();
        completeAll();
        assertThat(a).isCompleted();
        assertThat(commit).succeedsWithin(10, TimeUnit.SECONDS);
    }

    @Test
    public void aMessageRejectedAtTheMemoryLimitCanBeSentAgainInTheSameTransaction() {
        memory = new MemoryLimitController(ScalableTopicProducer.PER_MESSAGE_OVERHEAD_BYTES - 1);
        when(v4.getMemoryLimitController()).thenReturn(memory);
        create(L0);
        var test = new TestTransaction();
        // One send takes up the limit.
        send(KEY_A, "a", test);
        assertThat(send(KEY_A, "b", test)).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                .havingCause().isInstanceOf(MemoryBufferIsFullException.class);
        awaitValues(0, "a");
        completeAll();
        var b = send(KEY_A, "b", test);
        completeAll();
        assertThat(b).isCompleted();
        assertThat(test.txn.async().commit()).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(memory.currentUsage()).isZero();
    }

    /** Until segment 0 is registered with the transaction, the first message to it waits, and so do the others. */
    @Test
    public void nothingOvertakesTheFirstMessageOfATransactionToASegment() {
        create(L0);
        send(KEY_A, "a");
        var test = new TestTransaction();
        var registration = pendingRegistration(test, 0);
        send(KEY_A, "b", test);
        send(KEY_A, "c");
        send(KEY_A, "d", test);
        awaitRegistrationRequest(test, 1);
        assertThat(values(0)).containsExactly("a");
        assertThat(producer.queuedDispatchCount()).isEqualTo(3);

        registration.complete(null);
        awaitValues(0, "a", "b", "c", "d");
        assertThat(producer.queuedDispatchCount()).isZero();
        // It's registered: no more waiting.
        send(KEY_A, "e", test);
        assertThat(values(0)).endsWith("e");
        awaitRegistrationRequest(test, 1);
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void theTimeoutOfAMessageThatWaitsForItsRegistrationLetsTheOthersGo() {
        create(L0, 1000);
        var test = new TestTransaction();
        var registration = pendingRegistration(test, 0);
        var a = send(KEY_A, "a", test);
        send(KEY_A, "b");
        awaitRegistrationRequest(test, 1);
        fire(sendTimeouts.get(0));
        dispatchExecutor.runAll();
        assertTimedOut(a);
        assertThat(values(0)).containsExactly("b");

        registration.complete(null);
        dispatchExecutor.runAll();
        assertThat(values(0)).containsExactly("b");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void closeEndsTheWaitForARegistration() {
        create(L0);
        send(KEY_A, "a");
        complete(0, null);
        var test = new TestTransaction();
        pendingRegistration(test, 0);
        var b = send(KEY_A, "b", test);
        var c = send(KEY_A, "c");
        awaitRegistrationRequest(test, 1);
        assertThat(producer.closeAsync()).isCompleted();
        assertClosedFailure(b);
        assertClosedFailure(c);

        dispatchExecutor.paused = true;
        completeRegistration(test, 0);
        assertThat(dispatchExecutor.tasks).isEmpty();
        assertThat(values(0)).containsExactly("a");
        assertThat(memory.currentUsage()).isZero();
    }

    /** The registration of the dropped segment never has to end. */
    @Test
    public void aSplitEndsTheWaitForARegistration() {
        create(L0);
        var test = new TestTransaction();
        var registration = pendingRegistration(test, 0);
        send(KEY_A, "a", test);
        send(KEY_A, "b");
        send(KEY_B, "c", test);
        awaitRegistrationRequest(test, 1);
        applyLayout(L1, L0);
        send(KEY_A, "d");
        awaitValues(1, "a", "b", "d");
        awaitValues(2, "c");
        assertThat(producer.waitingSendCount()).isZero();

        registration.complete(null);
        dispatchExecutor.runAll();
        assertThat(sent).hasSize(4);
        var commit = test.txn.async().commit();
        completeAll();
        assertThat(commit).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(memory.currentUsage()).isZero();
    }

    @DataProvider
    private Object[][] registrationResults() {
        return new Object[][] {{null}, {new IllegalStateException("no coordinator")}};
    }

    /** The registration ends first, but the queue goes on only after the split. */
    @Test(dataProvider = "registrationResults")
    public void aSplitRightAfterTheRegistrationKeepsTheMessageFromTheClosedProducer(Throwable failure) {
        create(L0);
        var test = new TestTransaction();
        var registration = pendingRegistration(test, 0);
        var a = send(KEY_A, "a", test);
        var b = send(KEY_A, "b");
        awaitRegistrationRequest(test, 1);
        dispatchExecutor.paused = true;
        if (failure == null) {
            registration.complete(null);
        } else {
            registration.completeExceptionally(failure);
        }
        Awaitility.await().until(() -> !dispatchExecutor.tasks.isEmpty());
        applyLayout(L1, L0);
        dispatchExecutor.paused = false;
        awaitValues(1, "a", "b");
        assertThat(values(0)).isEmpty();
        assertThat(refused).isEmpty();
        var commit = test.txn.async().commit();
        completeAll();
        assertThat(a).isCompleted();
        assertThat(b).isCompleted();
        assertThat(commit).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(memory.currentUsage()).isZero();
    }

    /** The queue waits for another transaction when the registration of the first one ends. */
    @Test
    public void aLateRegistrationDoesNotEndTheWaitForAnotherOne() {
        create(L0, 1000);
        var first = new TestTransaction();
        var second = new TestTransaction();
        pendingRegistration(first, 0);
        var secondRegistration = pendingRegistration(second, 0);
        var a = send(KEY_A, "a", first);
        send(KEY_A, "b", second);
        send(KEY_A, "c");
        awaitRegistrationRequest(first, 1);
        fire(sendTimeouts.get(0));
        dispatchExecutor.runAll();
        assertTimedOut(a);
        awaitRegistrationRequest(second, 1);

        dispatchExecutor.paused = true;
        completeRegistration(first, 0);
        assertThat(dispatchExecutor.tasks).isEmpty();
        dispatchExecutor.paused = false;
        assertThat(sent).isEmpty();

        secondRegistration.complete(null);
        awaitValues(0, "b", "c");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    /** 7 has failed before the application learns that 8 has, although its registration hasn't been checked yet. */
    @Test
    public void aSequenceIdWhoseRegistrationFailsFailsTogetherWithAHigherOne() {
        create(L0, 1000);
        var test = new TestTransaction();
        var registration = pendingRegistration(test, 0);
        var s7 = send(KEY_A, 7, test);
        var s8 = send(KEY_A, 8);
        awaitRegistrationRequest(test, 1);
        // 7 was taken from the queue when 8 times out, and the application sends all that failed again at once.
        List<Boolean> failed = new ArrayList<>();
        s8.whenComplete((__, ___) -> {
            failed.add(s7.isCompletedExceptionally());
            send(KEY_A, 7);
            send(KEY_A, 8);
        });
        waitingAfterTaken = 1;
        afterTaken = () -> fire(sendTimeouts.get(1));
        registration.completeExceptionally(new IllegalStateException("no coordinator"));
        awaitValues(0, "7", "8");
        assertThat(failed).containsExactly(true);
        assertTimedOut(s7);
        assertTimedOut(s8);
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aFailedRegistrationFailsOnlyTheMessagesOfItsTransaction() {
        create(L0);
        var test = new TestTransaction();
        var registration = pendingRegistration(test, 0);
        var a = send(KEY_A, "a", test);
        var b = send(KEY_A, "b");
        var c = send(KEY_A, "c", test);
        registration.completeExceptionally(new IllegalStateException("no coordinator"));
        awaitValues(0, "b");
        assertThat(a).isCompletedExceptionally();
        assertThat(c).isCompletedExceptionally();
        completeAll();
        assertThat(b).isCompleted();
        // The segment's producer is fine.
        send(KEY_A, "d", new TestTransaction());
        awaitValues(0, "b", "d");
        assertConflict(test.txn.async().commit());
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aFailedRegistrationFailsTheWaitingSequenceIds() {
        create(L0);
        var test = new TestTransaction();
        var registration = pendingRegistration(test, 0);
        var s7 = producer.sendInternalAsync(KEY_A, "7", null, null, 7L, null, null, null, test.txn);
        dispatchExecutor.runAll();
        var s8 = send(KEY_A, 8);
        registration.completeExceptionally(new IllegalStateException("no coordinator"));
        Awaitility.await().pollInSameThread().until(() -> {
            dispatchExecutor.runAll();
            return s7.isDone() && s8.isDone();
        });
        assertThat(s7).isCompletedExceptionally();
        assertThat(s8).isCompletedExceptionally();
        assertThat(sent).isEmpty();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void producersThatShareATransactionKeepTheirOrder() {
        create(L0);
        var first = producer;
        create(L0);
        var test = new TestTransaction();
        var registration = pendingRegistration(test, 0);
        first.sendInternalAsync(KEY_A, "a1", null, null, null, null, null, null, test.txn);
        first.sendInternalAsync(KEY_A, "a2", null, null, null, null, null, null, null);
        dispatchExecutor.runAll();
        send(KEY_A, "b1", test);
        send(KEY_A, "b2");
        awaitRegistrationRequest(test, 1);
        assertThat(sent).isEmpty();
        registration.complete(null);
        Awaitility.await().pollInSameThread().until(() -> {
            dispatchExecutor.runAll();
            return sent.size() == 4;
        });
        assertThat(values(0)).containsSubsequence("a1", "a2").containsSubsequence("b1", "b2");
        awaitRegistrationRequest(test, 1);
        completeAll();
        first.closeAsync();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void theProducerOfADroppedSegmentIsClosedOnceItHasAllAnswers() {
        create(L0);
        var a1 = send(KEY_A, "a1");
        var b1 = send(KEY_B, "b1");
        var a2 = send(KEY_A, "a2");
        applyLayout(L1, L0);
        var a3 = send(KEY_A, "a3");
        assertThat(closes).isEmpty();
        var flush = producer.flushAsync();

        // The segment has stored a1, which must not be sent again, and refuses the others.
        complete(s -> s.value().equals("a1"), null);
        assertThat(segmentOf(a1)).isZero();
        assertThat(closes).isEmpty();
        assertThat(sent).hasSize(3);
        complete(0, new TopicTerminatedException("sealed"));
        assertThat(closes).containsExactly(0L);
        assertThat(values(1)).containsExactly("a2", "a3");
        assertThat(values(2)).containsExactly("b1");
        assertThat(flush).isNotDone();

        completeAll();
        assertThat(List.of(segmentOf(a2), segmentOf(a3), segmentOf(b1))).containsExactly(1L, 1L, 2L);
        assertThat(flush).isCompleted();
        assertThat(producer.closeAsync()).isCompleted();
        assertThat(closes).containsExactlyInAnyOrder(0L, 1L, 2L);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void theProducerOfAnIdleSegmentIsClosedWhenTheLayoutDropsIt() {
        create(L0);
        send(KEY_A, "a");
        complete(0, null);
        applyLayout(L1, L0);
        assertThat(closes).containsExactly(0L);
    }

    @Test
    public void theTimeoutOfTheLastSendClosesTheProducerOfADroppedSegment() {
        create(L0, 1000);
        var a = send(KEY_A, "a");
        applyLayout(L1, L0);
        fire(sendTimeouts.get(0));
        dispatchExecutor.runAll();
        assertTimedOut(a);
        assertThat(closes).containsExactly(0L);

        // The outcome is unknown: it isn't sent again, whatever comes later.
        complete(0, new AlreadyClosedException("closed"));
        assertThat(values(1)).isEmpty();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aSecondSplitBeforeTheFirstSegmentHasAnsweredRoutesByTheLatestLayout() {
        create(L0);
        send(KEY_A, "a1");
        send(KEY_B, "b1");
        applyLayout(L1, L0);
        send(KEY_A, "a2");
        applyLayout(L2, L1);
        send(KEY_A, "a3");
        assertThat(sent).hasSize(2);

        complete(0, new TopicTerminatedException("sealed"));
        assertThat(values(1)).isEmpty();
        assertThat(values(3)).containsExactly("a1", "a2", "a3");
        assertThat(values(2)).containsExactly("b1");
        completeAll();
        assertThat(closes).containsExactly(0L);
        assertThat(memory.currentUsage()).isZero();
    }

    /** The segment's topic was deleted: its producer closes itself, and the outcome of its messages is unknown. */
    @Test
    public void theMessagesOfADeletedSegmentAreSentAgain() {
        create(L0);
        var a1 = send(KEY_A, "a1");
        var a2 = send(KEY_A, "a2");
        applyLayout(L1, L0);
        List<String> warnings = warningsDuring(() -> complete(0, new AlreadyClosedException("closed")));
        assertThat(warnings).as("one for all messages of the segment").singleElement().asString()
                .contains("unknown whether the segment stored the messages in flight");
        assertThat(values(1)).containsExactly("a1", "a2");
        completeAll();
        assertThat(a1).isCompleted();
        assertThat(a2).isCompleted();
        assertThat(closes).containsExactly(0L);
    }

    @Test
    public void withSequenceIdsNothingIsSentBeforeAllDroppedSegmentsHaveAnswered() {
        create(L1);
        send(KEY_A, 1);
        send(KEY_B, 2);
        applyLayout(MERGED, L1);
        send(KEY_A, 3);
        complete(1, null);
        assertThat(closes).containsExactly(1L);
        assertThat(values(5)).isEmpty();

        complete(2, new TopicTerminatedException("sealed"));
        assertThat(values(5)).containsExactly("2", "3");
        assertThat(closes).containsExactly(1L, 2L);
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    /** The segment is dropped when the message is routed, but not in the segment's queue yet. */
    @Test
    public void aMessageThatIsNotHandedOverYetSkipsADroppedSegment() {
        create(L0);
        send(KEY_A, "a1");
        producer.queuedDispatchHook = __ -> {
            producer.queuedDispatchHook = null;
            applyLayout(L1, L0);
        };
        send(KEY_A, "a2");
        assertThat(values(0)).containsExactly("a1");
        // It keeps its place behind the message that the segment has.
        assertThat(values(1)).isEmpty();
        assertThat(closes).isEmpty();

        complete(0, null);
        assertThat(values(1)).containsExactly("a2");
        assertThat(closes).containsExactly(0L);
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aMessageWhoseSegmentIsDroppedWhileItIsBuiltSkipsIt() {
        create(L0);
        whileBuilding = () -> applyLayout(L1, L0);
        var a = send(KEY_A, "a");
        assertThat(values(0)).isEmpty();
        assertThat(values(1)).containsExactly("a");
        completeAll();
        assertThat(segmentOf(a)).isEqualTo(1);
        assertThat(closes).containsExactly(0L);
    }

    /** As the one before, but not the first message of the segment: it is handed over without a queue. */
    @Test
    public void aLaterMessageWhoseSegmentIsDroppedWhileItIsBuiltSkipsIt() {
        create(L0);
        send(KEY_A, "a");
        completeAll();
        whileBuilding = () -> applyLayout(L1, L0);
        var b = send(KEY_A, "b");
        assertThat(values(0)).containsExactly("a");
        assertThat(values(1)).containsExactly("b");
        completeAll();
        assertThat(segmentOf(b)).isEqualTo(1);
        assertThat(closes).containsExactly(0L);
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aMessageThatTimesOutWhileItIsBuiltIsNotHandedOver() {
        create(L1, 1000);
        send(KEY_B, "a");
        completeAll();
        whileBuilding = () -> fire(sendTimeouts.get(1));
        var b = send(KEY_B, "b");
        assertTimedOut(b);
        send(KEY_B, "c");
        assertThat(values(2)).containsExactly("a", "c");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void aMessageSentWhileAnotherIsBuiltComesAfterIt() {
        create(L1);
        send(KEY_B, "a");
        whileBuilding = () -> {
            send(KEY_B, "c");
            assertThat(values(2)).containsExactly("a");
            assertThat(producer.queuedDispatchCount()).isEqualTo(1);
        };
        send(KEY_B, "b");
        assertThat(values(2)).containsExactly("a", "b", "c");
        assertThat(producer.queuedDispatchCount()).isZero();
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void messagesOfSeveralThreadsKeepTheirOrderBehindOneThatIsBuilt() {
        // Without a send timeout: the test's timer isn't made for several threads.
        create(L1, 0);
        send(KEY_B, "first");
        int threads = 4;
        int messages = 50;
        whileBuilding = () -> {
            List<CompletableFuture<Void>> senders = new ArrayList<>();
            try (var executor = Executors.newFixedThreadPool(threads)) {
                for (int i = 0; i < threads; i++) {
                    int thread = i;
                    senders.add(CompletableFuture.runAsync(() -> {
                        for (int j = 0; j < messages; j++) {
                            producer.sendInternalAsync(KEY_B, thread + "-" + j,
                                    null, null, null, null, null, null, null);
                        }
                    }, executor));
                }
            }
            assertThat(senders).allSatisfy(sender -> assertThat(sender).isCompleted());
            assertThat(producer.queuedDispatchCount()).isEqualTo(threads * messages);
        };
        send(KEY_B, "second");
        List<String> values = values(2);
        assertThat(values).hasSize(2 + threads * messages).startsWith("first", "second");
        for (int i = 0; i < threads; i++) {
            String thread = i + "-";
            assertThat(values.stream().filter(value -> value.startsWith(thread)))
                    .containsExactlyElementsOf(IntStream.range(0, messages).mapToObj(j -> thread + j).toList());
        }
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    /**
     * "c" is on its way to the queue behind "b", which is handed over directly, when their segment is dropped. The
     * segment comes back later.
     */
    @Test
    public void aSegmentThatComesBackDoesNotInheritTheFailureOfAQueueStartedAfterItWasDropped() {
        create(L0, 0);
        send(KEY_A, "a");
        completeAll();
        whileBuilding = () -> {
            producer.queuedDispatchHook = __ -> {
                producer.queuedDispatchHook = null;
                applyLayout(L1, L0);
            };
            send(KEY_A, "c");
        };
        send(KEY_A, "b");
        assertThat(values(1)).containsExactly("b", "c");
        completeAll();

        applyLayout(L0, L1);
        var d = send(KEY_A, "d");
        assertThat(values(0)).containsExactly("a", "d");
        completeAll();
        assertThat(d).isCompleted();
        assertThat(producer.inFlightSendCount()).isZero();
        assertThat(producer.waitingSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
        assertThat(producer.closeAsync()).isCompleted();
    }

    /** "b" times out while it is handed over. Its segment is dropped and comes back, with a new producer. */
    @Test(dataProvider = "booleans")
    public void aMessageOfASegmentThatIsBackGoesToItsNewProducer(boolean transactional) {
        create(L0, 1000);
        send(KEY_A, "a");
        completeAll();
        var test = new TestTransaction();
        AtomicReference<CompletableFuture<?>> c = new AtomicReference<>();
        whileBuilding = () -> {
            fire(sendTimeouts.get(1));
            applyLayout(L1, L0);
            applyLayout(L0, L1);
            assertThat(closes).containsExactly(0L);
            c.set(transactional ? send(KEY_A, "c", test) : send(KEY_A, "c"));
        };
        var b = send(KEY_A, "b");
        assertTimedOut(b);
        awaitValues(0, "a", "c");
        assertThat(refused).isEmpty();
        assertThat(sent.get(1).producer()).isNotSameAs(sent.get(0).producer());
        completeAll();
        assertThat(c.get()).isCompleted();
        if (transactional) {
            assertThat(test.txn.async().commit()).succeedsWithin(10, TimeUnit.SECONDS);
        }
        assertThat(closes).containsExactly(0L);
        assertThat(memory.currentUsage()).isZero();
        assertThat(producer.closeAsync()).isCompleted();
    }

    /**
     * As above, with an exclusive producer, which attaches to the segment by itself when it is back. That fails while
     * "c" is about to follow "b".
     */
    @Test
    public void aMessageOfASegmentThatIsBackIsSentIfTheAttachmentFailsMeanwhile() {
        accessMode = ProducerAccessMode.Exclusive;
        create(L0, 1000);
        send(KEY_A, "a");
        completeAll();
        var creation = new CompletableFuture<Producer<String>>();
        createSegment0With(() -> creation);
        AtomicReference<CompletableFuture<?>> c = new AtomicReference<>();
        whileBuilding = () -> {
            fire(sendTimeouts.get(1));
            applyLayout(L1, L0);
            applyLayout(L0, L1);
            c.set(send(KEY_A, "c"));
            producer.currentProducerHook = () -> {
                producer.currentProducerHook = null;
                createSegment0With(() -> CompletableFuture.completedFuture(segmentProducer(0)));
                creation.completeExceptionally(new ProducerBusyException("injected"));
            };
        };
        assertTimedOut(send(KEY_A, "b"));
        assertThat(creation).isCompletedExceptionally();
        awaitValues(0, "a", "c");
        completeAll();
        assertThat(c.get()).isCompleted();
        assertThat(memory.currentUsage()).isZero();
        assertThat(producer.closeAsync()).isCompleted();
    }

    /** If something goes wrong with the messages behind a hand-over, they fail, and the segment stays usable. */
    @Test
    public void anUnexpectedFailureFailsTheMessagesBehindAHandOver() {
        create(L1, 0);
        send(KEY_B, "a");
        completeAll();
        TransactionV5 txn = spy(new TestTransaction().txn);
        AtomicReference<CompletableFuture<?>> c = new AtomicReference<>();
        AtomicReference<CompletableFuture<?>> d = new AtomicReference<>();
        whileBuilding = () -> {
            c.set(producer.sendInternalAsync(KEY_B, "c", null, null, null, null, null, null, txn));
            d.set(send(KEY_B, "d"));
            doThrow(new IllegalStateException("injected")).when(txn).doneRegistration(any());
        };
        var b = send(KEY_B, "b");
        for (var send : List.of(c.get(), d.get())) {
            assertThat(send).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().withStackTraceContaining("injected");
        }
        var e = send(KEY_B, "e");
        assertThat(values(2)).containsExactly("a", "b", "e");
        completeAll();
        assertThat(b).isCompleted();
        assertThat(e).isCompleted();
        assertThat(memory.currentUsage()).isZero();
        assertThat(producer.closeAsync()).isCompleted();
    }

    @Test
    public void aRegistrationThatCannotBeStartedFailsOnlyItsMessage() {
        create(L1, 0);
        send(KEY_B, "a");
        completeAll();
        TransactionV5 txn = spy(new TestTransaction().txn);
        doThrow(new RejectedExecutionException("injected")).when(txn).registerTopic(any());
        AtomicReference<CompletableFuture<?>> c = new AtomicReference<>();
        AtomicReference<CompletableFuture<?>> d = new AtomicReference<>();
        whileBuilding = () -> {
            c.set(producer.sendInternalAsync(KEY_B, "c", null, null, null, null, null, null, txn));
            d.set(send(KEY_B, "d"));
        };
        var b = send(KEY_B, "b");
        assertThat(values(2)).containsExactly("a", "b", "d");
        assertThat(c.get()).failsWithin(0, TimeUnit.SECONDS).withThrowableThat().havingCause()
                .withCauseInstanceOf(RejectedExecutionException.class);
        completeAll();
        assertThat(b).isCompleted();
        assertThat(d.get()).isCompleted();
        assertThat(memory.currentUsage()).isZero();
        assertThat(producer.closeAsync()).isCompleted();
    }

    /**
     * The message has timed out and nothing is in flight to its segment, which is dropped, but its hand-over
     * isn't over.
     *
     * @param back the segment comes back meanwhile and gets another message
     */
    @Test(dataProvider = "booleans")
    public void closeWaitsForAHandOverThatOutlivesItsMessageAndItsSegment(boolean back) {
        create(L0, 1000);
        send(KEY_A, "a");
        completeAll();
        AtomicReference<CompletableFuture<Void>> closed = new AtomicReference<>();
        whileBuilding = () -> {
            fire(sendTimeouts.get(1));
            applyLayout(L1, L0);
            if (back) {
                applyLayout(L0, L1);
                send(KEY_A, "c");
            }
            assertThat(producer.inFlightSendCount()).isEqualTo(back ? 1 : 0);
            closed.set(producer.closeAsync());
            assertThat(closed.get()).isNotDone();
        };
        var b = send(KEY_A, "b");
        assertTimedOut(b);
        assertThat(closed.get()).isCompleted();
        assertThat(values(0)).containsExactly("a");
        assertThat(producer.inFlightSendCount()).isZero();
        assertThat(memory.currentUsage()).isZero();
    }

    @Test
    public void theClientCanBeClosedWhenTheProducerHasClosedAfterAHandOver() {
        create(L1);
        client.registerProducer(producer);
        send(KEY_B, "a");
        completeAll();
        AtomicReference<CompletableFuture<Void>> clientClosed = new AtomicReference<>();
        whileBuilding = () -> producer.closeAsync().thenRun(() -> clientClosed.set(client.closeAsync()));
        var b = send(KEY_B, "b");
        assertClosedFailure(b);
        assertThat(clientClosed.get()).isCompleted();
        assertThat(values(2)).containsExactly("a");
        assertThat(memory.currentUsage()).isZero();
    }

    /** The segment's refusal would make the commit fail. */
    @Test
    public void aTransactionCanBeCommittedWhenASegmentIsDroppedWhileItsMessageIsBuilt() {
        create(L0);
        var test = new TestTransaction();
        whileBuilding = () -> applyLayout(L1, L0);
        send(KEY_A, "a", test);
        awaitValues(1, "a");
        assertThat(values(0)).isEmpty();
        assertThat(refused).isEmpty();
        var commit = test.txn.async().commit();
        completeAll();
        assertThat(commit).succeedsWithin(10, TimeUnit.SECONDS);
    }

    @DataProvider
    public static Object[][] creationsOfADroppedSegment() {
        return new Object[][]{{false}, {true}};
    }

    /**
     * @param whileCreating the segment is dropped inside the call that creates its producer, before the producer can
     *                      be found
     */
    @Test(dataProvider = "creationsOfADroppedSegment")
    public void aQueueDoesNotWaitForTheProducerOfADroppedSegment(boolean whileCreating) {
        var creation = new CompletableFuture<Producer<String>>();
        createSegment0With(() -> {
            if (whileCreating) {
                applyLayout(L1, L0);
            }
            return creation;
        });
        create(L0);
        var a1 = send(KEY_A, "a1");
        var a2 = send(KEY_A, "a2");
        if (!whileCreating) {
            applyLayout(L1, L0);
        }
        dispatchExecutor.runAll();
        assertThat(values(1)).containsExactly("a1", "a2");
        completeAll();
        assertThat(a1).isCompleted();
        assertThat(a2).isCompleted();
        assertThat(producer.lastSequenceId()).isEqualTo(-1);
        assertThat(memory.currentUsage()).isZero();

        // Nothing else happens to the segment, but its producer must not stay open.
        assertThat(closes).isEmpty();
        creation.complete(segmentProducer(0));
        dispatchExecutor.runAll();
        assertThat(closes).containsExactly(0L);
        assertThat(values(0)).isEmpty();
    }

    @Test
    public void aCreationThatNeverEndsDoesNotKeepTheProducerFromClosing() {
        createSegment0With(CompletableFuture::new);
        create(L0);
        send(KEY_A, "a");
        applyLayout(L1, L0);
        completeAll();
        assertThat(producer.closeAsync()).isCompleted();
    }

    /** An exclusive producer attaches to all segments without a send. */
    @Test
    public void aProducerCreatedWithoutASendIsClosedIfItsSegmentWasDroppedMeanwhile() {
        createSegment0With(() -> {
            applyLayout(L1, L0);
            return CompletableFuture.completedFuture(segmentProducer(0));
        });
        accessMode = ProducerAccessMode.Exclusive;
        create(L0);
        assertThat(producer.eagerAttachInitialAsync()).succeedsWithin(10, TimeUnit.SECONDS);
        Awaitility.await().pollInSameThread().untilAsserted(() -> {
            dispatchExecutor.runAll();
            assertThat(closes).containsExactly(0L);
        });
    }

    /** The topic was deleted and created again, or an earlier layout arrives late. */
    @Test
    public void aSegmentThatIsBackInTheLayoutGetsMessagesAgain() {
        create(L0);
        send(KEY_A, "a1");
        applyLayout(L1, L0);
        applyLayout(L0, L1);
        complete(0, null);
        send(KEY_A, "a2");
        assertThat(values(0)).containsExactly("a1", "a2");
        assertThat(closes).isEmpty();
        completeAll();
        applyLayout(L1, L0);
        assertThat(closes).containsExactly(0L);
        assertThat(memory.currentUsage()).isZero();
    }

    @DataProvider
    public static Object[][] booleans() {
        return new Object[][]{{false}, {true}};
    }

    /** @param refusedFirst the segment refuses the message before it is back, but the message is released after that */
    @Test(dataProvider = "booleans")
    public void aMessageRefusedByASegmentThatIsBackIsSentAgain(boolean refusedFirst) {
        create(L0);
        var a1 = send(KEY_A, "a1");
        applyLayout(L1, L0);
        var a2 = send(KEY_A, "a2");
        if (refusedFirst) {
            dispatchExecutor.paused = true;
            complete(0, new TopicTerminatedException("sealed"));
            applyLayout(L0, L1);
            dispatchExecutor.paused = false;
            dispatchExecutor.runAll();
        } else {
            applyLayout(L0, L1);
            complete(0, new TopicTerminatedException("sealed"));
        }
        assertThat(values(0)).containsExactly("a1", "a1", "a2");
        completeAll();
        assertThat(a1).isCompleted();
        assertThat(a2).isCompleted();
        assertThat(producer.flushAsync()).isCompleted();
        assertThat(memory.currentUsage()).isZero();
    }

    /** An earlier layout brings a sealed segment back, which refuses the message each time. */
    @Test(dataProvider = "booleans")
    public void aMessageRefusedAgainByASegmentThatIsBackDoesNotWaitWithoutEnd(boolean laterLayoutComes) {
        create(L0);
        var a1 = send(KEY_A, "a1");
        applyLayout(L1, L0);
        applyLayout(L0, L1);
        complete(0, new TopicTerminatedException("sealed"));
        assertThat(values(0)).containsExactly("a1", "a1");
        complete(0, new TopicTerminatedException("sealed"));
        assertThat(producer.waitingSendCount()).isEqualTo(1);
        assertThat(a1).isNotDone();
        if (laterLayoutComes) {
            applyLayout(L1, L0);
            assertThat(values(1)).containsExactly("a1");
            completeAll();
            assertThat(a1).isCompleted();
        } else {
            producer.checkRetirement(0, 10);
            assertThat(a1).isCompletedExceptionally();
        }
        assertThat(producer.flushAsync()).isDone();
        assertThat(memory.currentUsage()).isZero();
    }

    /** The broker doesn't let a new producer attach under the name of one that it hasn't closed yet. */
    @Test
    public void aSegmentThatIsBackGetsANewProducerAfterTheOldOneIsClosed() {
        producerName = "producer";
        create(L0);
        send(KEY_A, "a");
        complete(0, null);
        dispatchExecutor.paused = true;
        segmentCloseResult = new CompletableFuture<>();
        applyLayout(L1, L0);
        applyLayout(L0, L1);
        var b = producer.sendInternalAsync(KEY_A, "b", null, null, null, null, null, null, null);
        assertThat(b).isNotDone();
        dispatchExecutor.paused = false;
        dispatchExecutor.runAll();
        assertThat(closes).containsExactly(0L);
        assertThat(values(0)).containsExactly("a");

        segmentCloseResult.complete(null);
        dispatchExecutor.runAll();
        assertThat(values(0)).containsExactly("a", "b");
        completeAll();
        assertThat(b).isCompleted();
        assertThat(memory.currentUsage()).isZero();
    }

    /** The new producer of the segment waits for the close of the old one when the whole producer closes. */
    @Test
    public void closeEndsTheWaitForTheOldProducerOfASegment() {
        producerName = "producer";
        create(L0);
        send(KEY_A, "a");
        complete(0, null);
        segmentCloseResult = new CompletableFuture<>();
        applyLayout(L1, L0);
        dispatchExecutor.runAll();
        applyLayout(L0, L1);
        var b = send(KEY_A, "b");
        var closed = producer.closeAsync();
        assertClosedFailure(b);
        segmentCloseResult.complete(null);
        dispatchExecutor.runAll();
        assertThat(closed).isCompleted();
        assertThat(values(0)).containsExactly("a");
        assertThat(closes).containsExactly(0L);
        assertThat(memory.currentUsage()).isZero();
    }

    /** A registration that never ends refers to its message, and so to the segment that was dropped. */
    @Test
    public void aRegistrationThatNeverEndsDoesNotKeepOtherMessages() {
        // A timeout would refer to the message, too.
        create(L0, 0);
        var kept = new WeakReference<>(new String("a"));
        send(KEY_A, kept.get());
        var test = new TestTransaction();
        var registration = pendingRegistration(test, 0);
        send(KEY_A, "b", test);
        awaitRegistrationRequest(test, 1);
        applyLayout(L1, L0);
        complete(0, new TopicTerminatedException("sealed"));
        awaitValues(1, "a", "b");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
        Awaitility.await().until(() -> {
            System.gc();
            return kept.get() == null;
        });
        registration.complete(null);
        dispatchExecutor.runAll();
        assertThat(values(1)).containsExactly("a", "b");
    }

    /** The result of a creation arrives on the thread of a connection. A callback that waits would block that. */
    @Test(dataProvider = "booleans")
    public void aResultIsDeliveredOnTheThreadOfTheApplication(boolean fails) {
        completionExecutor = Executors.newSingleThreadExecutor(task -> new Thread(task, "application"));
        when(external.getExecutor()).thenReturn(completionExecutor);
        var result = new CompletableFuture<String>();
        var thread = client.deliverToApplication(result).handle((__, failure) -> {
            assertThat(failure != null).isEqualTo(fails);
            return Thread.currentThread().getName();
        });
        assertThat(thread).isNotDone();
        if (fails) {
            result.completeExceptionally(new ProducerFencedException("fenced"));
        } else {
            result.complete("created");
        }
        assertThat(thread).succeedsWithin(10, TimeUnit.SECONDS).isEqualTo("application");
    }

    /** The client's shutdown drops the tasks that its executors have accepted but not started. */
    @Test
    public void closingTheClientDeliversTheResultsThatItsExecutorDrops() {
        ExecutorService dropsAll = mock(ExecutorService.class);
        when(external.getExecutor()).thenReturn(dropsAll);
        var before = client.deliverToApplication(CompletableFuture.completedFuture("before"));
        verify(dropsAll).execute(any());
        assertThat(before).isNotDone();
        client.closeAsync();
        assertThat(before).succeedsWithin(10, TimeUnit.SECONDS).isEqualTo("before");
        assertThat(client.deliverToApplication(CompletableFuture.completedFuture("after")))
                .succeedsWithin(10, TimeUnit.SECONDS).isEqualTo("after");
    }

    /** The application goes on with the builder, for another producer, before the layout arrives. */
    @Test
    public void aCreationDoesNotSeeLaterChangesOfItsBuilder() {
        var watch = new CompletableFuture<DagWatchSession>();
        ChannelHandlerContext ctx = mock(ChannelHandlerContext.class);
        when(ctx.writeAndFlush(any())).thenAnswer(invocation -> {
            ReferenceCountUtil.release(invocation.getArgument(0));
            return mock(ChannelFuture.class);
        });
        ClientCnx cnx = mock(ClientCnx.class);
        when(cnx.isSupportsScalableTopics()).thenReturn(true);
        when(cnx.ctx()).thenReturn(ctx);
        doAnswer(invocation -> watch.complete(invocation.getArgument(1)))
                .when(cnx).registerDagWatchSession(anyLong(), any());
        when(v4.getConnection(anyString())).thenReturn(CompletableFuture.completedFuture(cnx));

        var builder = client.newProducer(Schema.string())
                .topic(TOPIC.toString()).producerName("first");
        var created = builder.createAsync();
        assertThat(created).isNotDone();
        builder.accessMode(org.apache.pulsar.client.api.v5.config.ProducerAccessMode.EXCLUSIVE)
                .producerName("second");
        ScalableTopicDAG dag = new ScalableTopicDAG().setEpoch(0);
        dag.addSegment().setSegmentId(0).setHashStart(0).setHashEnd(0xffff)
                .setState(SegmentState.ACTIVE).setCreatedAtEpoch(0);
        watch.join().onUpdate(dag, TOPIC.toString());
        dispatchExecutor.runAll();

        assertThat(created).isCompleted();
        assertThat(created.join().producerName()).isEqualTo("first");
        // Only an exclusive producer attaches to the segments without a message.
        verify(v4, never()).createSegmentProducerAsync(any(), any());
        client.closeAsync();
    }

    /** The lookup of the layout ends after the client has closed the producers that it knew. */
    @Test
    public void aProducerThatComesAfterTheClientHasClosedIsClosed() {
        accessMode = ProducerAccessMode.WaitForExclusive;
        createSegment0With(CompletableFuture::new);
        create(L0);
        client.closeAsync();
        assertThat(client.registerProducer(producer)).isFalse();
        assertThat(producer.closeAsync()).isCompleted();
        assertThat(producer.eagerAttachInitialAsync()).isCompletedExceptionally();
    }

    /** The send timeout wins the race with the answer that ends the segment's producer. */
    @Test
    public void aProducerThatEndsAfterTheTimeoutOfItsLastSendIsReplaced() {
        create(L0, 1000);
        var a = send(KEY_A, "a");
        applyLayout(L1, L0);
        applyLayout(L0, L1);
        fire(sendTimeouts.get(0));
        dispatchExecutor.runAll();
        assertTimedOut(a);
        assertThat(closes).isEmpty();
        complete(0, new TopicTerminatedException("sealed"));
        assertThat(closes).containsExactly(0L);

        var b = send(KEY_A, "b");
        assertThat(values(0)).containsExactly("a", "b");
        completeAll();
        assertThat(b).isCompleted();
        assertThat(memory.currentUsage()).isZero();
    }

    /** The broker doesn't answer the close of the old producer: the send timeout ends the wait for the new one. */
    @Test
    public void aSendThatWaitsForTheCloseOfTheOldProducerTimesOut() {
        producerName = "producer";
        create(L0, 1000);
        send(KEY_A, "a");
        complete(0, null);
        segmentCloseResult = new CompletableFuture<>();
        applyLayout(L1, L0);
        applyLayout(L0, L1);
        sendTimeouts.clear();
        var b = send(KEY_A, "b");
        var flushed = producer.flushAsync();
        assertThat(flushed).isNotDone();
        fire(sendTimeouts.get(0));
        dispatchExecutor.runAll();
        assertTimedOut(b);
        assertThat(flushed).isDone();
        assertThat(memory.currentUsage()).isZero();

        // The close fails, but the broker has let the producer go.
        segmentCloseResult.completeExceptionally(new AlreadyClosedException("closed"));
        dispatchExecutor.runAll();
        var c = send(KEY_A, "c");
        assertThat(values(0)).containsExactly("a", "c");
        completeAll();
        assertThat(c).isCompleted();
    }

    /** The queue is being worked off when its segment is dropped and comes back, and waits when it's dropped again. */
    @Test
    public void aQueueOfASegmentThatIsDroppedAgainDoesNotWaitForItsRegistration() {
        create(L0);
        var test = new TestTransaction();
        pendingRegistration(test, 0);
        whileBuilding = () -> {
            send(KEY_A, "b", test);
            applyLayout(L1, L0);
            applyLayout(L0, L1);
        };
        send(KEY_A, "a");
        awaitRegistrationRequest(test, 1);
        applyLayout(L1, L0);
        assertThat(values(0)).containsExactly("a");
        complete(0, null);
        awaitValues(1, "b");
        completeAll();
        assertThat(memory.currentUsage()).isZero();
    }

    /** Another producer holds one of the new segments. The segments' producers share a thread with the sends. */
    @Test
    public void anExclusiveProducerThatWaitsForASegmentDoesNotHoldUpTheOthers() throws Exception {
        ExecutorService singleThread = Executors.newSingleThreadExecutor();
        CompletableFuture<Void> attaching = new CompletableFuture<>();
        try {
            when(v4.getInternalExecutorService()).thenReturn(singleThread);
            doAnswer(invocation -> {
                ProducerConfigurationData conf = invocation.getArgument(0);
                long segmentId = segmentIds.get(conf.getTopicName());
                if (segmentId == 1) {
                    attaching.complete(null);
                    return new CompletableFuture<>();
                }
                return CompletableFuture.completedFuture(segmentProducer(segmentId));
            }).when(v4).createSegmentProducerAsync(any(), any());
            accessMode = ProducerAccessMode.WaitForExclusive;
            create(L0);
            producer.eagerAttachInitialAsync().get(10, TimeUnit.SECONDS);
            send(KEY_A, "a");
            send(KEY_B, "b");
            Awaitility.await().untilAsserted(() -> assertThat(values(0)).containsExactly("a", "b"));
            applyLayout(L1, L0);
            attaching.get(10, TimeUnit.SECONDS);
            complete(0, new TopicTerminatedException("sealed"));
            Awaitility.await().untilAsserted(() -> {
                assertThat(closes).containsExactly(0L);
                assertThat(values(2)).containsExactly("b");
            });
        } finally {
            singleThread.shutdownNow();
        }
    }

    /** Closing doesn't depend on the task that closes the producer of a dropped segment. */
    @Test(dataProvider = "creationsOfADroppedSegment")
    public void closeDoesNotDependOnTheDispatchExecutor(boolean refuses) {
        create(L0);
        send(KEY_A, "a");
        applyLayout(L1, L0);
        dispatchExecutor.paused = true;
        dispatchExecutor.shutdown = refuses;
        segmentCloseResult = new CompletableFuture<>();
        complete(0, null);
        if (refuses) {
            // Not on this thread: the segment's producer is still going through its pending messages.
            Awaitility.await().until(() -> !closes.isEmpty());
            assertThat(closeThread).isNotSameAs(Thread.currentThread());
        } else {
            assertThat(closes).isEmpty();
        }

        var closed = producer.closeAsync();
        assertThat(closes).containsExactly(0L);
        assertThat(closed).isNotDone();
        segmentCloseResult.complete(null);
        assertThat(closed).isCompleted();
        // Nothing keeps the segment's producer, although the task hasn't run.
        assertThat(producer.closingSegmentProducerCount()).isZero();

        // The task does nothing more, if it ever runs.
        dispatchExecutor.shutdown = false;
        dispatchExecutor.paused = false;
        dispatchExecutor.runAll();
        assertThat(closes).containsExactly(0L);
    }

    /** The answers of a batch fail its messages one after the other, on the thread that completes them. */
    @Test
    public void aRefusedCloseTaskDoesNotDisturbTheFailureOfABatch() {
        create(L0);
        var failed = List.of(send(KEY_A, "a1"), send(KEY_B, "b"), send(KEY_A, "a2"));
        assertThat(memory.currentUsage()).isPositive();
        applyLayout(L1, L0);
        dispatchExecutor.shutdown = true;
        List<Long> closesSeen = new ArrayList<>();
        failed.get(0).whenComplete((__, ___) -> closesSeen.addAll(closes));

        complete(0, new InvalidMessageException("refused"));
        assertThat(failed).allMatch(CompletableFuture::isCompletedExceptionally);
        assertThat(memory.currentUsage()).isZero();
        assertThat(closesSeen).as("closed before the last failure").isEmpty();
        Awaitility.await().until(() -> producer.closingSegmentProducerCount() == 0);
        assertThat(closes).containsExactly(0L);
        assertThat(closeThread).isNotSameAs(Thread.currentThread());
        assertThat(memory.currentUsage()).isZero();
        dispatchExecutor.shutdown = false;
    }

    @Test
    public void closeFailsTheMessagesThatADroppedSegmentHasNotAnswered() {
        create(L0);
        var a = send(KEY_A, "a");
        applyLayout(L1, L0);
        var held = send(KEY_A, "held");
        segmentCloseResult = new CompletableFuture<>();
        var closed = producer.closeAsync();
        assertThat(closes).containsExactly(0L);
        assertThat(closed).isNotDone();
        assertClosedFailure(held);

        complete(0, new AlreadyClosedException("closed"));
        segmentCloseResult.complete(null);
        assertClosedFailure(a);
        assertThat(closed).isCompleted();
        assertThat(sent).hasSize(1);
        assertThat(closes).containsExactly(0L);
        assertThat(memory.currentUsage()).isZero();
    }

    private void createSegment0With(Supplier<CompletableFuture<Producer<String>>> creation) {
        doAnswer(invocation -> {
            ProducerConfigurationData conf = invocation.getArgument(0);
            long segmentId = segmentIds.get(conf.getTopicName());
            return segmentId == 0 ? creation.get() : CompletableFuture.completedFuture(segmentProducer(segmentId));
        }).when(v4).createSegmentProducerAsync(any(), any());
    }

    private String segmentTopic(long segmentId) {
        return segmentIds.entrySet().stream().filter(entry -> entry.getValue() == segmentId)
                .findFirst().orElseThrow().getKey();
    }

    private CompletableFuture<Void> pendingRegistration(TestTransaction test, long segmentId) {
        var registration = new CompletableFuture<Void>();
        test.registrations.put(segmentTopic(segmentId), registration);
        return registration;
    }

    /** Ends a registration on this thread, so that what the producer does then is done when this returns. */
    private void completeRegistration(TestTransaction test, long segmentId) {
        assertThat(test.txn.registerTopic(segmentTopic(segmentId)).complete(null)).isTrue();
    }

    private static void awaitRegistrationRequest(TestTransaction test, int count) {
        verify(test.coordinator, timeout(10_000).times(count)).addPublishPartitionToTxnAsync(any(), any());
    }

    /** The registration with a transaction is started on another thread, and then goes on in the dispatch executor. */
    private void awaitValues(long segmentId, String... expected) {
        Awaitility.await().pollInSameThread().untilAsserted(() -> {
            dispatchExecutor.runAll();
            assertThat(values(segmentId)).containsExactly(expected);
        });
    }

    private static void assertConflict(CompletableFuture<Void> commit) {
        assertThat(commit).failsWithin(10, TimeUnit.SECONDS).withThrowableThat()
                .havingCause().isInstanceOf(TransactionConflictException.class);
    }

    private CompletableFuture<org.apache.pulsar.client.api.v5.MessageId> send(String key, String value,
                                                                              TestTransaction test) {
        var future = producer.sendInternalAsync(key, value, null, null, null, null, null, null, test.txn);
        dispatchExecutor.runAll();
        return future;
    }

    private CompletableFuture<org.apache.pulsar.client.api.v5.MessageId> send(String key, long sequenceId,
                                                                              TestTransaction test) {
        var future = producer.sendInternalAsync(key, String.valueOf(sequenceId), null, null, sequenceId,
                null, null, null, test.txn);
        dispatchExecutor.runAll();
        return future;
    }

    private static void recordFailure(CompletableFuture<?> send, String value, List<String> failures) {
        send.whenComplete((__, failure) -> {
            if (failure != null) {
                failures.add(value);
            }
        });
    }

    private static void assertTimedOut(CompletableFuture<org.apache.pulsar.client.api.v5.MessageId> send) {
        assertThat(send).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                .havingCause().isInstanceOf(TimeoutException.class);
    }

    private static void assertClosedFailure(CompletableFuture<org.apache.pulsar.client.api.v5.MessageId> send) {
        Class<?> alreadyClosed = org.apache.pulsar.client.api.v5.PulsarClientException.AlreadyClosedException.class;
        assertThat(send).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                .havingCause().isInstanceOf(alreadyClosed);
    }

    private void create(ClientSegmentLayout initial) {
        create(initial, 30_000);
    }

    private void create(ClientSegmentLayout initial, long sendTimeoutMs) {
        create(initial, sendTimeoutMs, false);
    }

    private void create(ClientSegmentLayout initial, long sendTimeoutMs, boolean blockIfQueueFull) {
        DagWatchClient watch = mock(DagWatchClient.class);
        when(watch.topicName()).thenReturn(TOPIC);
        doAnswer(invocation -> {
            listener = invocation.getArgument(0);
            return null;
        }).when(watch).setListener(any());
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setTopicName(TOPIC.toString());
        conf.setSendTimeoutMs(sendTimeoutMs);
        conf.setBlockIfQueueFull(blockIfQueueFull);
        conf.setBatchingEnabled(batching);
        conf.setAccessMode(accessMode);
        if (producerName != null) {
            conf.setProducerName(producerName);
        }
        dispatchExecutor.testThread = Thread.currentThread();
        producer = new ScalableTopicProducer<>(client, schema(), conf, watch, initial);
    }

    /** The string schema, with {@link #whileEncoding}. */
    private Schema<String> schema() {
        Schema<String> string = Schema.string();
        return new Schema<>() {
            @Override
            public byte[] encode(String message) {
                Runnable action = whileEncoding.remove(message);
                if (action != null) {
                    action.run();
                }
                return string.encode(message);
            }

            @Override
            public String decode(byte[] bytes) {
                return string.decode(bytes);
            }

            @Override
            public SchemaInfo schemaInfo() {
                return string.schemaInfo();
            }
        };
    }

    private CompletableFuture<org.apache.pulsar.client.api.v5.MessageId> send(String key, String value) {
        var future = producer.sendInternalAsync(key, value, null, null, null, null, null, null, null);
        dispatchExecutor.runAll();
        return future;
    }

    /** Send a message with a sequence ID set by the application, which is its value too. */
    private CompletableFuture<org.apache.pulsar.client.api.v5.MessageId> send(String key, long sequenceId) {
        var future = producer.sendInternalAsync(key, String.valueOf(sequenceId), null, null, sequenceId,
                null, null, null, null);
        dispatchExecutor.runAll();
        return future;
    }

    private void applyLayout(ClientSegmentLayout layout, ClientSegmentLayout previous) {
        listener.onLayoutChange(layout, previous);
        dispatchExecutor.runAll();
    }

    /** The warnings that the producer logs while the action runs. */
    private static List<String> warningsDuring(Runnable action) {
        String loggerName = ScalableTopicProducer.class.getName();
        LoggerContext context = (LoggerContext) LogManager.getContext(false);
        LoggerConfig loggerConfig = context.getConfiguration().getLoggerConfig(loggerName);
        List<String> warnings = Collections.synchronizedList(new ArrayList<>());
        AbstractAppender appender = new AbstractAppender("warnings", null, null, false, null) {
            @Override
            public void append(LogEvent event) {
                if (loggerName.equals(event.getLoggerName())) {
                    warnings.add(event.getMessage().getFormattedMessage());
                }
            }
        };
        appender.start();
        loggerConfig.addAppender(appender, Level.WARN, null);
        context.updateLoggers();
        try {
            action.run();
        } finally {
            loggerConfig.removeAppender(appender.getName());
            context.updateLoggers();
            appender.stop();
        }
        return warnings;
    }

    /** Deliver the result of the sends pending on a segment: acknowledge them, or fail them. */
    private void complete(long segmentId, Throwable failure) {
        complete(s -> s.segmentId() == segmentId, failure);
    }

    private void completeAll() {
        complete(__ -> true, null);
    }

    private void complete(Predicate<Sent> which, Throwable failure) {
        List<Sent> pending;
        synchronized (sent) {
            pending = sent.stream().filter(s -> !s.result().isDone() && which.test(s)).toList();
        }
        if (failure instanceof TopicTerminatedException || failure instanceof AlreadyClosedException) {
            pending.forEach(s -> ended.put(s.producer(), failure));
        }
        for (Sent s : pending) {
            if (failure == null) {
                s.result().complete(MessageId.earliest);
            } else {
                s.result().completeExceptionally(failure);
            }
        }
        dispatchExecutor.runAll();
    }

    /** The values handed to a segment's producer, in the order it was given them. */
    private List<String> values(long segmentId) {
        return valuesOfKey(segmentId, null);
    }

    private List<String> valuesOfKey(long segmentId, String key) {
        synchronized (sent) {
            return sent.stream()
                    .filter(s -> s.segmentId() == segmentId && (key == null || key.equals(s.key())))
                    .map(Sent::value)
                    .toList();
        }
    }

    private static long segmentOf(CompletableFuture<org.apache.pulsar.client.api.v5.MessageId> send) {
        return ((MessageIdV5) send.join()).segmentId();
    }

    /** A segment producer that records the messages it is given, for the test to complete. */
    @SuppressWarnings("unchecked")
    private Producer<String> segmentProducer(long segmentId) {
        closedSegments.remove(segmentId);
        attached.add(segmentId);
        Producer<String> producer = mock(Producer.class);
        when(producer.getTopic()).thenAnswer(__ -> {
            Runnable action = afterTaken;
            if (action != null && this.producer.queuedDispatchCount() == waitingAfterTaken) {
                afterTaken = null;
                action.run();
            }
            return segmentTopic(segmentId);
        });
        when(producer.newMessage(any(Transaction.class))).thenAnswer(invocation -> {
            TransactionImpl txn = invocation.getArgument(0);
            buildingIn = txn;
            try {
                return producer.newMessage();
            } finally {
                buildingIn = null;
            }
        });
        when(producer.newMessage()).thenAnswer(__ -> {
            Runnable action = whileBuilding;
            whileBuilding = null;
            if (action != null) {
                action.run();
            }
            TypedMessageBuilderImpl<String> builder = mock(TypedMessageBuilderImpl.class, RETURNS_SELF);
            TransactionImpl txn = buildingIn;
            String[] key = new String[1];
            String[] value = new String[1];
            when(builder.key(anyString())).thenAnswer(invocation -> {
                key[0] = invocation.getArgument(0);
                return builder;
            });
            when(builder.encodedValue(any())).thenAnswer(invocation -> {
                value[0] = new String(((EncodeData) invocation.getArgument(0)).data(), StandardCharsets.UTF_8);
                return builder;
            });
            Answer<CompletableFuture<MessageId>> enqueue = invocation -> {
                Runnable handingOver = whileHandingOver;
                whileHandingOver = null;
                if (handingOver != null) {
                    handingOver.run();
                }
                CompletableFuture<MessageId> result = new CompletableFuture<>();
                Throwable end = ended.get(producer);
                if (end != null || closedSegments.contains(segmentId)) {
                    result.completeExceptionally(end != null ? end : new AlreadyClosedException("closed"));
                    if (txn != null) {
                        refused.add(value[0]);
                        txn.registerSendOp(result);
                    }
                    return result;
                }
                if (txn != null) {
                    // As the real one, so that a commit or an abort waits for the segment producer.
                    txn.registerSendOp(result);
                }
                sent.add(new Sent(producer, segmentId, key[0], value[0], result));
                return result;
            };
            // A message in a transaction must not register the topic again: sendAsync() isn't stubbed for it.
            if (txn == null) {
                when(builder.sendAsync()).thenAnswer(enqueue);
            } else {
                when(builder.sendWithRegisteredTopicAsync()).thenAnswer(enqueue);
            }
            return builder;
        });
        when(producer.getLastSequenceId()).thenAnswer(__ -> lastSequenceIds.getOrDefault(segmentId, -1L));
        when(producer.closeAsync()).thenAnswer(__ -> {
            closedSegments.add(segmentId);
            closeThread = Thread.currentThread();
            closes.add(segmentId);
            // The broker releases the name before it answers.
            return segmentCloseResult.whenComplete((___, ____) -> attached.remove(segmentId));
        });
        return producer;
    }

    /** A key whose segment-routing hash is in {@code [start, end]}. */
    private static String keyIn(int start, int end) {
        for (int i = 0; ; i++) {
            String key = "key-" + i;
            int hash = SegmentRouter.hash(key);
            if (hash >= start && hash <= end) {
                return key;
            }
        }
    }

    /** The first ID from {@code first} on whose segment-routing hash is in {@code [start, end]}. */
    private static long sequenceIdIn(long first, int start, int end) {
        for (long id = first; ; id++) {
            int hash = SegmentRouter.hash(String.valueOf(id));
            if (hash >= start && hash <= end) {
                return id;
            }
        }
    }

    /** Segments 1 and 2 merged into segment 5, and that one split into segments 6 and 7 if {@code split}. */
    private static ClientSegmentLayout mergedLayout(boolean split) {
        ScalableTopicDAG dag = new ScalableTopicDAG().setEpoch(split ? 3 : 2);
        dag.addSegment().setSegmentId(1).setHashStart(0).setHashEnd(0x7fff)
                .setState(SegmentState.SEALED).setCreatedAtEpoch(1);
        dag.addSegment().setSegmentId(2).setHashStart(0x8000).setHashEnd(0xffff)
                .setState(SegmentState.SEALED).setCreatedAtEpoch(1);
        var merged = dag.addSegment().setSegmentId(5).setHashStart(0).setHashEnd(0xffff)
                .setState(split ? SegmentState.SEALED : SegmentState.ACTIVE).setCreatedAtEpoch(2);
        merged.addParentId(1);
        merged.addParentId(2);
        if (split) {
            dag.addSegment().setSegmentId(6).setHashStart(0).setHashEnd(0x7fff)
                    .setState(SegmentState.ACTIVE).setCreatedAtEpoch(3).addParentId(5);
            dag.addSegment().setSegmentId(7).setHashStart(0x8000).setHashEnd(0xffff)
                    .setState(SegmentState.ACTIVE).setCreatedAtEpoch(3).addParentId(5);
        }
        return ClientSegmentLayout.fromProto(dag, TOPIC);
    }

    private static ClientSegmentLayout layout(long epoch) {
        ScalableTopicDAG dag = new ScalableTopicDAG().setEpoch(epoch);
        SegmentState last = epoch >= 3 ? SegmentState.SEALED : SegmentState.ACTIVE;
        dag.addSegment().setSegmentId(0).setHashStart(0).setHashEnd(0xffff)
                .setState(epoch >= 1 ? SegmentState.SEALED : SegmentState.ACTIVE).setCreatedAtEpoch(0);
        if (epoch >= 1) {
            dag.addSegment().setSegmentId(1).setHashStart(0).setHashEnd(0x7fff)
                    .setState(epoch >= 2 ? SegmentState.SEALED : SegmentState.ACTIVE).setCreatedAtEpoch(1)
                    .addParentId(0);
            dag.addSegment().setSegmentId(2).setHashStart(0x8000).setHashEnd(0xffff)
                    .setState(last).setCreatedAtEpoch(1).addParentId(0);
        }
        if (epoch >= 2) {
            dag.addSegment().setSegmentId(3).setHashStart(0).setHashEnd(0x3fff)
                    .setState(last).setCreatedAtEpoch(2).addParentId(1);
            dag.addSegment().setSegmentId(4).setHashStart(0x4000).setHashEnd(0x7fff)
                    .setState(last).setCreatedAtEpoch(2).addParentId(1);
        }
        if (epoch >= 3) {
            var merged = dag.addSegment().setSegmentId(9).setHashStart(0).setHashEnd(0xffff)
                    .setState(SegmentState.ACTIVE).setCreatedAtEpoch(3);
            merged.addParentId(3);
            merged.addParentId(4);
            merged.addParentId(2);
        }
        return ClientSegmentLayout.fromProto(dag, TOPIC);
    }

    /** A manually fired client timer; no scheduler thread or wall-clock wait for timeout tests. */
    private static final class TestTimeout implements Timeout {
        private final Timer timer;
        private final TimerTask task;
        final long delayNanos;
        private boolean cancelled;
        private boolean expired;

        TestTimeout(Timer timer, TimerTask task, long delayNanos) {
            this.timer = timer;
            this.task = task;
            this.delayNanos = delayNanos;
        }

        void fire() throws Exception {
            if (!cancelled && !expired) {
                expired = true;
                task.run(this);
            }
        }

        @Override
        public Timer timer() {
            return timer;
        }

        @Override
        public TimerTask task() {
            return task;
        }

        @Override
        public boolean isExpired() {
            return expired;
        }

        @Override
        public boolean isCancelled() {
            return cancelled;
        }

        @Override
        public boolean cancel() {
            if (cancelled || expired) {
                return false;
            }
            cancelled = true;
            return true;
        }
    }

    /**
     * The dispatch executor: runs its tasks in order on the test thread, one at a time, as the
     * client's single dispatch thread would. A task submitted on the test thread runs right away,
     * unless another is running, or the executor is paused, as one that is behind; then it waits for
     * the next {@link #runAll}. Tasks from other threads, such as the retirement check's timer, wait
     * for it too.
     */
    private static final class TestExecutor extends AbstractExecutorService {
        /** The thread running the test: the one that created the producer. */
        volatile Thread testThread;
        final ConcurrentLinkedQueue<Runnable> tasks = new ConcurrentLinkedQueue<>();
        private boolean running;
        volatile boolean paused;
        private volatile boolean shutdown;
        /** Runs at the end of each call of {@link #execute} that isn't made by a task. */
        private Runnable afterExecute;

        @Override
        public void execute(Runnable task) {
            if (shutdown) {
                throw new RejectedExecutionException("shut down");
            }
            boolean calledByTask = running;
            tasks.add(task);
            runAll();
            if (afterExecute != null && !calledByTask) {
                afterExecute.run();
            }
        }

        void runAll() {
            if (running || paused || Thread.currentThread() != testThread) {
                return;
            }
            running = true;
            try {
                Runnable task;
                while ((task = tasks.poll()) != null) {
                    task.run();
                }
            } finally {
                running = false;
            }
        }

        @Override
        public List<Runnable> shutdownNow() {
            shutdown = true;
            List<Runnable> dropped = new ArrayList<>(tasks);
            tasks.clear();
            return dropped;
        }

        @Override
        public void shutdown() {
            shutdown = true;
        }

        @Override
        public boolean isShutdown() {
            return shutdown;
        }

        @Override
        public boolean isTerminated() {
            return shutdown && tasks.isEmpty();
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return isTerminated();
        }
    }
}
