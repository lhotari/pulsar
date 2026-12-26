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

import static org.apache.pulsar.client.impl.v5.ScalableStreamConsumerPositionVectorTest.isWaitingForDeliveryLock;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import io.netty.util.HashedWheelTimer;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException.AlreadyClosedException;
import org.apache.pulsar.client.api.PulsarClientException.TopicTerminatedException;
import org.apache.pulsar.client.api.PulsarClientException.TransactionConflictException;
import org.apache.pulsar.client.api.transaction.Transaction.State;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.client.impl.v5.SegmentRouter.ActiveSegment;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.ScheduledExecutorProvider;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.mockito.ArgumentMatchers;
import org.mockito.MockedConstruction;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A cumulative ack may only acknowledge what the application has received, on the attachment of the segment that
 * delivered it, whatever happens to the segment's ownership in between.
 */
public class ScalableStreamConsumerAckOwnershipTest {

    private static final TopicName TOPIC = TopicName.get("topic://public/default/ack-ownership-test");
    private static final TopicName OTHER_TOPIC = TopicName.get("topic://public/default/ack-ownership-other");
    private static final HashRange FULL_RANGE = HashRange.of(0, 0xffff);
    private static final Duration SHORT = Duration.ofMillis(300);

    /** Every segment consumer subscribed, in order. */
    private final List<SegmentConsumer> segmentConsumers = new CopyOnWriteArrayList<>();
    /** Scheduled release drain polls, run by the test. */
    private final ConcurrentLinkedQueue<Callable<?>> drainPolls = new ConcurrentLinkedQueue<>();
    private CountDownLatch resume;
    private ExecutorService externalExecutor;
    private HashedWheelTimer timer;
    private PulsarClientV5 client;
    private ScalableConsumerClient.AssignmentChangeListener assignmentListener;
    private ScalableTopicsWatcher.Listener topicsListener;
    private StreamConsumer<byte[]> consumer;

    @BeforeMethod
    public void setup() {
        segmentConsumers.clear();
        drainPolls.clear();
        resume = new CountDownLatch(1);
        consumer = null;
        externalExecutor = Executors.newSingleThreadExecutor();
        timer = new HashedWheelTimer();
        PulsarClientImpl v4 = mock(PulsarClientImpl.class);
        client = mock(PulsarClientV5.class);
        ExecutorProvider external = mock(ExecutorProvider.class);
        ScheduledExecutorProvider scheduledProvider = mock(ScheduledExecutorProvider.class);
        ScheduledExecutorService scheduler = mock(ScheduledExecutorService.class);
        when(client.v4Client()).thenReturn(v4);
        when(v4.externalExecutorProvider()).thenReturn(external);
        when(external.getExecutor()).thenReturn(externalExecutor);
        when(v4.timer()).thenReturn(timer);
        when(v4.getConfiguration()).thenReturn(new ClientConfigurationData());
        when(v4.getScheduledExecutorProvider()).thenReturn(scheduledProvider);
        when(scheduledProvider.getExecutor()).thenReturn(scheduler);
        when(scheduler.schedule(ArgumentMatchers.<Callable<Object>>any(), anyLong(), any())).thenAnswer(invocation -> {
            drainPolls.add(invocation.getArgument(0));
            return null;
        });
        when(v4.<byte[]>subscribeSegmentAsync(any(), any())).thenAnswer(invocation -> {
            SegmentConsumer segmentConsumer = new SegmentConsumer(invocation.getArgument(0));
            segmentConsumers.add(segmentConsumer);
            return CompletableFuture.completedFuture(segmentConsumer.proxy());
        });
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        resume.countDown();
        // A test that failed can have left a segment's close open.
        segmentConsumers.forEach(segmentConsumer -> segmentConsumer.closeResult.complete(null));
        if (consumer != null) {
            consumer.async().close().get(30, TimeUnit.SECONDS);
        }
        externalExecutor.shutdownNow();
        timer.stop();
    }

    /**
     * A bucket-shared segment can deliver a message after one with a higher position, such as one with a delivery
     * delay. Acking the earlier received message must not ack the later one, which the application hasn't received.
     */
    @Test(timeOut = 60_000)
    public void sharedSegmentAckExcludesMessagesDeliveredLater() throws Exception {
        create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(10);
        var received = consumer.receive(SHORT);
        assertPosition(received, 0, 10);

        // Delivered, and waiting in the receive queue.
        segment.deliver(9);
        consumer.acknowledgeCumulative(received.id());
        assertEquals(segment.acked, List.of(position(0, 10)), "only the received message may be acked");
    }

    /**
     * A vector captured while a segment was shared must not be applied to the segment's next, Exclusive attachment
     * as a cumulative ack, which would cover messages that the segment's other owners received and didn't ack.
     */
    @Test(timeOut = 60_000)
    public void sharedSegmentPositionIsNotAckedOnTheExclusiveAttachment() throws Exception {
        create(List.of(sharedSegment(TOPIC, 0), segment(TOPIC, 1)));
        segmentConsumer(0).deliver(10);
        var shared = consumer.receive(SHORT);
        assertPosition(shared, 0, 10);
        segmentConsumer(1).deliver(0);
        var held = consumer.receive(SHORT);
        assertPosition(held, 1, 0);
        consumer.acknowledgeCumulative(shared.id());

        // The other owner leaves without having acked position 9: this consumer gets the whole segment.
        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 0), segment(TOPIC, 1)), List.of());
        runDrainPolls();
        assertEquals(segmentConsumers.size(), 3, "the segment must have been subscribed again");
        SegmentConsumer exclusive = segmentConsumer(0);

        consumer.acknowledgeCumulative(held.id());
        assertEquals(exclusive.cumulativelyAcked, List.of(),
                "a position of the shared attachment covers messages that this consumer never received");
        assertEquals(segmentConsumer(1).cumulativelyAcked, List.of(position(1, 0)));
    }

    /** A receive that found the segment attached just before the release must not publish after it. */
    @Test(timeOut = 60_000)
    public void receiveInProgressAtTheReleaseIsPartOfTheDrain() throws Exception {
        ScalableStreamConsumer<byte[]> impl = create(List.of(segment(TOPIC, 0), segment(TOPIC, 1)));
        SegmentConsumer released = segmentConsumer(0);
        released.deliver(0);
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id());

        CountDownLatch checked = new CountDownLatch(1);
        impl.afterOpenCheckHook = () -> {
            checked.countDown();
            await(resume);
        };
        Worker receive = start(() -> released.deliver(1));
        assertTrue(checked.await(30, TimeUnit.SECONDS));
        Worker release = start(() -> assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 1)), List.of()));
        while (release.isAlive() && !isWaitingForDeliveryLock(release, receive)) {
            Thread.sleep(1);
        }
        if (!release.isAlive()) {
            runDrainPolls();
        }
        resume.countDown();
        receive.finish();
        release.finish();
        runDrainPolls();

        // Either the receive was part of the drain, which then waits for its ack, or it was discarded.
        if (consumer.receive(SHORT) != null) {
            assertFalse(released.closed, "a message was delivered from a segment that had been released");
        }
    }

    /**
     * A receive whose continuation runs only after the release has ended must be discarded, although nothing is left
     * of the release by then.
     */
    @Test(timeOut = 60_000)
    public void receiveObservedAfterTheReleaseIsDiscarded() throws Exception {
        create(List.of(segment(TOPIC, 0), segment(TOPIC, 1)));
        SegmentConsumer released = segmentConsumer(0);
        // The next receive takes a message, and the thread is suspended before it registers the continuation.
        CountDownLatch taken = new CountDownLatch(1);
        released.beforeReceiveReturns = receive -> {
            released.beforeReceiveReturns = null;
            receive.complete(message(0, 1));
            taken.countDown();
            await(resume);
        };
        Worker receive = start(() -> released.deliver(0));
        assertTrue(taken.await(30, TimeUnit.SECONDS));
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id());

        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 1)), List.of());
        runDrainPolls();
        assertTrue(released.closed, "the segment must have been released");
        resume.countDown();
        receive.finish();
        assertNull(consumer.receive(SHORT), "a message was delivered from a segment that had been released");
    }

    /** A delivery in progress when its topic leaves the matching set must not bring the topic's positions back. */
    @Test(timeOut = 60_000)
    public void deliveryInProgressDoesNotRestoreTheSliceOfARemovedTopic() throws Exception {
        Map<String, List<ActiveSegment>> assignments = Map.of(
                TOPIC.toString(), List.of(segment(TOPIC, 0)),
                OTHER_TOPIC.toString(), List.of(segment(OTHER_TOPIC, 1)));
        try (var watchers = mockWatcher(List.copyOf(assignments.keySet()));
             var sessions = mockConstruction(ScalableConsumerClient.class, (session, context) ->
                     when(session.start()).thenReturn(CompletableFuture.completedFuture(
                             assignments.get(context.arguments().get(1).toString()))))) {
            MultiTopicStreamConsumer<byte[]> impl = createNamespaceConsumer();
            CountDownLatch stalled = new CountDownLatch(1);
            impl.beforeEnqueueHook = msg -> {
                stalled.countDown();
                await(resume);
            };
            // The other topic's delivery holds the lock that the delivery of the topic to remove waits for.
            Worker other = start(() -> segmentConsumer(1).deliver(0));
            assertTrue(stalled.await(30, TimeUnit.SECONDS));
            Worker removed = start(() -> segmentConsumer(0).deliver(0));
            while (removed.isAlive() && !isWaitingForDeliveryLock(removed, other)) {
                Thread.sleep(1);
            }
            assertTrue(removed.isAlive(), "the delivery must be in progress when the topic is removed");
            Worker removal = start(() -> topicsListener.onDiff(List.of(), List.of(TOPIC.toString())));
            while (removal.isAlive() && !isWaitingForDeliveryLock(removal, other)) {
                Thread.sleep(1);
            }
            resume.countDown();
            other.finish();
            removed.finish();
            removal.finish();
            impl.beforeEnqueueHook = null;

            // The topic joins the set again, with a new attachment that hasn't delivered anything yet.
            topicsListener.onDiff(List.of(TOPIC.toString()), List.of());
            assertEquals(segmentConsumers.size(), 3, "the topic must have been attached again");
            segmentConsumer(1).deliver(1);
            org.apache.pulsar.client.api.v5.Message<byte[]> last = null;
            org.apache.pulsar.client.api.v5.Message<byte[]> msg;
            while ((msg = consumer.receive(SHORT)) != null) {
                last = msg;
            }
            assertPosition(last, 1, 1);
            assertEquals(((MessageIdV5) last.id()).multiTopicVector().keySet(), Set.of(
                    OTHER_TOPIC.toString()), "the vector must not name the topic that was removed");
            consumer.acknowledgeCumulative(last.id());
            assertEquals(segmentConsumer(0).cumulativelyAcked, List.of(),
                    "the new attachment must not get the acks of the old one");
        }
    }

    /** A topic's messages can be received as soon as it starts to deliver, so their acks must have an effect. */
    @Test(timeOut = 60_000)
    public void ackOfATopicThatIsStillBeingAttachedIsNotDropped() throws Exception {
        try (var watchers = mockWatcher(List.of());
             var sessions = mockConstruction(ScalableConsumerClient.class, (session, context) -> {
                 when(session.start()).thenReturn(CompletableFuture.completedFuture(List.of(segment(TOPIC, 0))));
                 // Set once the topic delivers, and before the namespace consumer knows its consumer.
                 doAnswer(invocation -> {
                     segmentConsumer(0).deliver(0);
                     var received = consumer.receive(Duration.ofSeconds(10));
                     assertPosition(received, 0, 0);
                     consumer.acknowledgeCumulative(received.id());
                     return null;
                 }).when(session).setListener(any());
             })) {
            createNamespaceConsumer();
            topicsListener.onDiff(List.of(TOPIC.toString()), List.of());
            assertEquals(segmentConsumer(0).cumulativelyAcked, List.of(position(0, 0)), "the ack was dropped");
        }
    }

    /** The release must wait for an ack that is issued but not yet registered with the drain. */
    @Test(timeOut = 60_000)
    public void releaseWaitsForAnAckBeingIssued() throws Exception {
        ScalableStreamConsumer<byte[]> impl = create(List.of(segment(TOPIC, 0), segment(TOPIC, 1)));
        SegmentConsumer released = segmentConsumer(0);
        released.deliver(0);
        var received = consumer.receive(SHORT);
        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 1)), List.of());

        released.ackResult = new CompletableFuture<>();
        CountDownLatch issued = new CountDownLatch(1);
        impl.beforeAckWatermarkUpdateHook = () -> {
            issued.countDown();
            await(resume);
        };
        Worker ack = start(() -> consumer.acknowledgeCumulative(received.id()));
        assertTrue(issued.await(30, TimeUnit.SECONDS));
        runDrainPolls();
        assertFalse(released.closed, "the segment was released while the ack was in flight");
        resume.countDown();
        ack.finish();
        runDrainPolls();
        assertFalse(released.closed, "the segment was released while the ack was in flight");
        released.ackResult.complete(null);
        runDrainPolls();
        assertTrue(released.closed, "the release must end once the ack has settled");
    }

    /** The release must wait for an ack that was issued before the release started, however it ends. */
    @Test(timeOut = 60_000, dataProvider = "ackFails")
    public void releaseWaitsForAnAckIssuedBeforeIt(boolean ackFails) throws Exception {
        create(List.of(segment(TOPIC, 0), segment(TOPIC, 1)));
        SegmentConsumer released = segmentConsumer(0);
        released.deliver(0);
        released.ackResult = new CompletableFuture<>();
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id());

        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 1)), List.of());
        runDrainPolls();
        assertFalse(released.closed, "the segment was released while the ack was in flight");
        if (ackFails) {
            released.ackResult.completeExceptionally(new IllegalStateException("ack failed"));
        } else {
            released.ackResult.complete(null);
        }
        runDrainPolls();
        assertTrue(released.closed, "the release must end once the ack has settled");
    }

    @DataProvider
    public Object[][] ackFails() {
        return new Object[][]{{false}, {true}};
    }

    /** Vectors keep naming a segment that is being released: acking the newest message must end the release. */
    @Test(timeOut = 60_000)
    public void ackOfAnotherSegmentsMessageCompletesTheRelease() throws Exception {
        create(List.of(segment(TOPIC, 0), segment(TOPIC, 1)));
        SegmentConsumer released = segmentConsumer(0);
        released.deliver(0);
        assertPosition(consumer.receive(SHORT), 0, 0);
        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 1)), List.of());
        segmentConsumer(1).deliver(0);
        var last = consumer.receive(SHORT);
        assertPosition(last, 1, 0);
        runDrainPolls();
        assertFalse(released.closed, "the application hasn't acked the segment's message");

        consumer.acknowledgeCumulative(last.id());
        runDrainPolls();
        assertEquals(released.cumulativelyAcked, List.of(position(0, 0)));
        assertTrue(released.closed, "the release must end");
    }

    /** The end of a segment, observed late on a released attachment, must not detach the next one. */
    @Test(timeOut = 60_000)
    public void lateErrorOfAReleasedAttachmentLeavesTheNextOneAlone() throws Exception {
        create(List.of(segment(TOPIC, 0), segment(TOPIC, 1)));
        SegmentConsumer released = segmentConsumer(0);
        CountDownLatch failed = new CountDownLatch(1);
        released.beforeReceiveReturns = receive -> {
            released.beforeReceiveReturns = null;
            receive.completeExceptionally(new TopicTerminatedException("end of segment"));
            failed.countDown();
            await(resume);
        };
        Worker receive = start(() -> released.deliver(0));
        assertTrue(failed.await(30, TimeUnit.SECONDS));
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id());
        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 1)), List.of());
        runDrainPolls();
        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 0), segment(TOPIC, 1)), List.of());
        SegmentConsumer next = segmentConsumer(0);
        assertNotSame(next, released, "the segment must have been attached again");

        resume.countDown();
        receive.finish();
        next.deliver(1);
        var received = consumer.receive(SHORT);
        assertPosition(received, 0, 1);
        consumer.acknowledgeCumulative(received.id());
        assertEquals(next.cumulativelyAcked, List.of(position(0, 1)), "the ack was dropped");
    }

    /**
     * An id from the owner of a whole segment works on the application's next consumer, saved or kept in memory, and
     * also before the messages are redelivered.
     */
    @Test(timeOut = 60_000, dataProvider = "idIsRestored")
    public void idOfAWholeSegmentIsAckedByAnotherConsumer(boolean restored) throws Exception {
        create(List.of(segment(TOPIC, 0)));
        segmentConsumer(0).deliver(0);
        segmentConsumer(0).deliver(1);
        consumer.receive(SHORT);
        MessageIdV5 id = (MessageIdV5) consumer.receive(SHORT).id();
        consumer.close();

        create(List.of(segment(TOPIC, 0), segment(TOPIC, 1)));
        SegmentConsumer next = segmentConsumer(0);
        consumer.acknowledgeCumulative(restored ? MessageIdV5.fromByteArray(id.toByteArray()) : id);
        assertEquals(next.cumulativelyAcked, List.of(position(0, 1)));

        // Redelivered because they were sent before the ack arrived. They are acked, so nothing holds up a release.
        next.deliver(0);
        next.deliver(1);
        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 1)), List.of());
        runDrainPolls();
        assertTrue(next.closed, "everything delivered was acked before");
    }

    @DataProvider
    public Object[][] idIsRestored() {
        return new Object[][]{{false}, {true}};
    }

    /** What another consumer got of a shared segment says nothing about the segment's other messages. */
    @Test(timeOut = 60_000)
    public void sharedPositionOfAnotherConsumerIsNotAcked() throws Exception {
        create(List.of(sharedSegment(TOPIC, 0), segment(TOPIC, 1)));
        segmentConsumer(0).deliver(10);
        consumer.receive(SHORT);
        segmentConsumer(1).deliver(0);
        var held = consumer.receive(SHORT);
        assertPosition(held, 1, 0);
        consumer.close();

        create(List.of(segment(TOPIC, 0), segment(TOPIC, 1)));
        consumer.acknowledgeCumulative(held.id());
        assertEquals(segmentConsumer(0).cumulativelyAcked, List.of(), "the ack covers other consumers' messages");
        assertEquals(segmentConsumer(1).cumulativelyAcked, List.of(position(1, 0)));
    }

    /** A release and the close of the consumer close a segment's consumer once, and the close waits for that. */
    @Test(timeOut = 60_000)
    public void closeDuringAReleaseClosesTheSegmentOnce() throws Exception {
        ScalableStreamConsumer<byte[]> impl = create(List.of(segment(TOPIC, 0), segment(TOPIC, 1)));
        SegmentConsumer released = segmentConsumer(0);
        released.closeResult = new CompletableFuture<>();
        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 1)), List.of());
        runDrainPolls();
        assertTrue(released.closed, "the release must be closing the segment");

        CompletableFuture<Void> close = impl.closeAsync();
        assertFalse(close.isDone(), "the segment is still closing");
        released.closeResult.complete(null);
        close.get(10, TimeUnit.SECONDS);
        assertEquals(released.closeCount.get(), 1);
    }

    /** Closing the consumer ends a drain, without attaching the segment again. */
    @Test(timeOut = 60_000)
    public void closeDuringAModeChangeDoesNotAttachTheSegmentAgain() throws Exception {
        create(List.of(sharedSegment(TOPIC, 0)));
        segmentConsumer(0).deliver(0);
        assertPosition(consumer.receive(SHORT), 0, 0);
        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 0)), List.of());
        runDrainPolls();
        assertFalse(segmentConsumer(0).closed, "the application hasn't acked the segment's message");

        consumer.close();
        runDrainPolls();
        assertEquals(segmentConsumers.size(), 1, "a closed consumer must not subscribe");
        assertTrue(segmentConsumer(0).closed);
    }

    /** Once a release has found everything acked, the segment's consumer is about to close and takes no more acks. */
    @Test(timeOut = 60_000)
    public void segmentBeingClosedAcceptsNoAck() throws Exception {
        create(List.of(segment(TOPIC, 0), segment(TOPIC, 1)));
        SegmentConsumer released = segmentConsumer(0);
        released.deliver(0);
        released.ackResult = CompletableFuture.failedFuture(new IllegalStateException("ack failed"));
        released.closeResult = new CompletableFuture<>();
        var received = consumer.receive(SHORT);
        consumer.acknowledgeCumulative(received.id());
        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 1)), List.of());
        runDrainPolls();
        assertTrue(released.closed);

        consumer.acknowledgeCumulative(received.id());
        released.closeResult.complete(null);
        assertEquals(released.cumulativelyAcked, List.of(position(0, 0)), "an ack was issued on a closing consumer");
    }

    /** The close abandons what is unacked: an ack that comes while it is in progress has no effect. */
    @Test(timeOut = 60_000)
    public void consumerBeingClosedAcceptsNoAck() throws Exception {
        ScalableStreamConsumer<byte[]> impl = create(List.of(segment(TOPIC, 0), sharedSegment(TOPIC, 1)));
        segmentConsumer(0).deliver(0);
        segmentConsumer(1).deliver(0);
        consumer.receive(SHORT);
        var received = consumer.receive(SHORT);
        segmentConsumer(0).closeResult = new CompletableFuture<>();
        CompletableFuture<Void> close = impl.closeAsync();
        assertFalse(close.isDone());

        consumer.acknowledgeCumulative(received.id());
        assertEquals(segmentConsumer(0).cumulativelyAcked, List.of(), "an ack was issued on a closing consumer");
        assertEquals(segmentConsumer(1).acked, List.of(), "an ack was issued on a closing consumer");
        segmentConsumer(0).closeResult.complete(null);
        close.get(10, TimeUnit.SECONDS);
    }

    /** An ack that comes between the close and the end of the attachments isn't applied to a part of them. */
    @Test(timeOut = 60_000)
    public void closeEndsTheAcksOfAllSegmentsAtOnce() throws Exception {
        ScalableStreamConsumer<byte[]> impl = create(List.of(segment(TOPIC, 0), sharedSegment(TOPIC, 1)));
        segmentConsumer(0).deliver(0);
        segmentConsumer(1).deliver(0);
        consumer.receive(SHORT);
        var received = consumer.receive(SHORT);
        AtomicInteger acksDuringClose = new AtomicInteger();
        impl.afterClosedHook = () -> {
            consumer.acknowledgeCumulative(received.id());
            consumer.acknowledgeCumulative(received.id(), transaction());
            acksDuringClose.incrementAndGet();
        };
        impl.closeAsync().get(10, TimeUnit.SECONDS);
        assertEquals(acksDuringClose.get(), 1);
        assertEquals(segmentConsumer(0).cumulativelyAcked, List.of());
        assertEquals(segmentConsumer(1).acked, List.of());
    }

    /** A message that is redelivered has to be acked again before the segment is released. */
        @Test(timeOut = 60_000)
    public void redeliveredMessageIsPartOfTheDrain() throws Exception {
        create(List.of(segment(TOPIC, 0), segment(TOPIC, 1)));
        SegmentConsumer released = segmentConsumer(0);
        released.deliver(0);
        released.deliver(1);
        consumer.receive(SHORT);
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id());
        // The consumer has reconnected.
        released.deliver(0);
        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 1)), List.of());
        runDrainPolls();
        assertFalse(released.closed, "a delivered message is unacked");

        consumer.acknowledgeCumulative(consumer.receive(SHORT).id());
        runDrainPolls();
        assertTrue(released.closed, "the release must end");
    }

    /** The message of a failed ack isn't redelivered while the consumer stays connected: a retry has to ack it. */
    @Test(timeOut = 60_000, dataProvider = "ackIsCancelled")
    public void failedAckOnASharedSegmentCanBeRetried(boolean cancelled) throws Exception {
        create(List.of(sharedSegment(TOPIC, 0), segment(TOPIC, 1)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        var received = consumer.receive(SHORT);
        segment.ackResult = new CompletableFuture<>();
        consumer.acknowledgeCumulative(received.id());
        if (cancelled) {
            segment.ackResult.cancel(false);
        } else {
            segment.ackResult.completeExceptionally(new IllegalStateException("ack failed"));
        }
        segment.ackResult = CompletableFuture.completedFuture(null);
        consumer.acknowledgeCumulative(received.id());
        consumer.acknowledgeCumulative(received.id());
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 0)),
                "the failed ack must be retried, and the successful one not repeated");
        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 1)), List.of());
        runDrainPolls();
        assertTrue(segment.closed, "the release must end");
    }

    @DataProvider
    public Object[][] ackIsCancelled() {
        return new Object[][]{{false}, {true}};
    }

    /** Acking an id twice in a transaction is a conflict that aborts it. */
    @Test(timeOut = 60_000)
    public void redeliveredMessageIsAckedOnceInATransaction() throws Exception {
        create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        segment.deliver(0);
        consumer.receive(SHORT);
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id(), transaction());
        assertEquals(segment.acked, List.of(position(0, 0)));
    }

    /** A transaction that has acked one delivery of a message doesn't ack another one, whether the ack is in flight. */
    @Test(timeOut = 60_000, dataProvider = "ackIsSettled")
    public void redeliveredMessageIsAckedOnceAcrossCallsOfATransaction(boolean settled) throws Exception {
        create(List.of(sharedSegment(TOPIC, 0), segment(TOPIC, 1)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        segment.deliver(0);
        segment.deliver(1);
        var first = consumer.receive(SHORT);
        var second = consumer.receive(SHORT);
        var last = consumer.receive(SHORT);
        Transaction txn = transaction();
        CompletableFuture<Void> firstAck = new CompletableFuture<>();
        segment.ackResult = firstAck;
        consumer.acknowledgeCumulative(first.id(), txn);
        segment.ackResult = CompletableFuture.completedFuture(null);
        if (settled) {
            firstAck.complete(null);
        }
        consumer.acknowledgeCumulative(second.id(), txn);
        assertEquals(segment.acked, List.of(position(0, 0)));
        consumer.acknowledgeCumulative(last.id(), txn);
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 1)));

        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 1)), List.of());
        runDrainPolls();
        assertEquals(segment.closed, settled, "the release must wait for the first ack only");
        firstAck.complete(null);
        runDrainPolls();
        assertTrue(segment.closed, "the release must end");
    }

    /**
     * Another transaction, or a plain ack that hasn't succeeded, may still leave the message unacked. A transaction
     * that covers another delivery of it must not commit without an ack of its own: the broker decides about it.
     */
    @Test(timeOut = 60_000, dataProvider = "earlierAcks")
    public void transactionAcksAMessageWhoseEarlierAckMayNotHold(boolean inTransaction, boolean settled)
            throws Exception {
        create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        segment.deliver(0);
        var first = consumer.receive(SHORT);
        var second = consumer.receive(SHORT);
        segment.ackResult = settled ? CompletableFuture.completedFuture(null) : new CompletableFuture<>();
        if (inTransaction) {
            consumer.acknowledgeCumulative(first.id(), transaction(1));
        } else {
            consumer.acknowledgeCumulative(first.id());
        }
        consumer.acknowledgeCumulative(second.id(), transaction(2));
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 0)));
    }

    @DataProvider
    public Object[][] earlierAcks() {
        return new Object[][]{{true, false}, {true, true}, {false, false}};
    }

    /** The broker would reject the ack of a message that is acked, and the transaction would be aborted. */
    @Test(timeOut = 60_000)
    public void transactionDoesNotAckAMessageThatIsAcked() throws Exception {
        create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        segment.deliver(0);
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id());
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id(), transaction());
        assertEquals(segment.acked, List.of(position(0, 0)));

        // Redelivered after that, it needs an ack again: the first one may not have reached the broker.
        segment.deliver(0);
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id(), transaction());
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 0)));
    }

    @DataProvider
    public Object[][] ackIsSettled() {
        return new Object[][]{{false}, {true}};
    }

    /** A failed ack that covered several deliveries of a message can be retried with the id of the first one. */
    @Test(timeOut = 60_000)
    public void failedAcksOfARedeliveredMessageCanBeRetriedWithTheEarlierId() throws Exception {
        create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        segment.ackResult = CompletableFuture.failedFuture(new IllegalStateException("ack failed"));
        var first = consumer.receive(SHORT);
        consumer.acknowledgeCumulative(first.id());
        segment.deliver(0);
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id());
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 0)));

        segment.ackResult = CompletableFuture.completedFuture(null);
        consumer.acknowledgeCumulative(first.id());
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 0), position(0, 0)));
    }

    /**
     * A message conflicts with another transaction's ack, whose abort redelivers it while the ack of a further message
     * is still in flight. The redelivered message needs an ack of its own.
     */
    @Test(timeOut = 60_000, dataProvider = "conflictComesFirst")
    public void messageRedeliveredAfterAConflictIsAckedAgain(boolean conflictComesFirst) throws Exception {
        create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        segment.deliver(1);
        consumer.receive(SHORT);
        var last = consumer.receive(SHORT);
        CompletableFuture<Void> conflicting = new CompletableFuture<>();
        CompletableFuture<Void> other = new CompletableFuture<>();
        segment.beforeAck = messageId -> segment.ackResult = messageId.equals(position(0, 0)) ? conflicting : other;
        consumer.acknowledgeCumulative(last.id(), transaction(1));
        var conflict = new TransactionConflictException("in pending ack status");
        if (conflictComesFirst) {
            conflicting.completeExceptionally(conflict);
        }
        segment.deliver(0);
        var redelivered = consumer.receive(SHORT);
        conflicting.completeExceptionally(conflict);
        other.complete(null);

        consumer.acknowledgeCumulative(redelivered.id(), transaction(2));
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 1), position(0, 0)));
    }

    @DataProvider
    public Object[][] conflictComesFirst() {
        return new Object[][]{{false}, {true}};
    }

    /** Acks of two transactions overlap and both fail: the message can still be acked with the id of its first copy. */
    @Test(timeOut = 60_000)
    public void failedAcksOfOverlappingTransactionsCanBeRetriedWithTheEarlierId() throws Exception {
        create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        segment.deliver(0);
        var first = consumer.receive(SHORT);
        var second = consumer.receive(SHORT);
        CompletableFuture<Void> firstAck = new CompletableFuture<>();
        segment.ackResult = firstAck;
        consumer.acknowledgeCumulative(first.id(), transaction(1));
        CompletableFuture<Void> secondAck = new CompletableFuture<>();
        segment.ackResult = secondAck;
        Transaction txn = transaction(2);
        consumer.acknowledgeCumulative(second.id(), txn);
        firstAck.completeExceptionally(new IllegalStateException("ack failed"));
        consumer.acknowledgeCumulative(first.id(), txn);
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 0)));
        secondAck.completeExceptionally(new IllegalStateException("ack failed"));

        segment.ackResult = CompletableFuture.completedFuture(null);
        consumer.acknowledgeCumulative(first.id(), transaction(3));
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 0), position(0, 0)));
    }

    /** Nothing of a message is kept once its deliveries are acked, in whichever order they came and were acked. */
    @Test(timeOut = 60_000)
    public void ackedMessageIsNotTrackedAnyMore() throws Exception {
        ScalableStreamConsumer<byte[]> impl = create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        segment.deliver(0);
        MutableTransaction aborted = new MutableTransaction(1);
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id(), aborted.handle);
        consumer.receive(SHORT);
        aborted.state = State.ABORTED;
        segment.deliver(0);
        MutableTransaction committed = new MutableTransaction(2);
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id(), committed.handle);
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 0)));
        committed.state = State.COMMITTED;
        segment.deliver(1);
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id());
        assertEquals(impl.attachments.get(0L).trackedCount(), 0);
    }

    /** The end of a transaction can fail and leave it in between: that must not keep what it has acked. */
    @Test(timeOut = 60_000, dataProvider = "endingStates")
    public void transactionThatDoesNotEndIsNotKept(State ending) throws Exception {
        ScalableStreamConsumer<byte[]> impl = create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        MutableTransaction txn = new MutableTransaction(1);
        var received = consumer.receive(SHORT);
        consumer.acknowledgeCumulative(received.id(), txn.handle);
        txn.state = ending;
        consumer.acknowledgeCumulative(received.id(), new MutableTransaction(2).handle);
        assertEquals(segment.acked, List.of(position(0, 0)));
        assertEquals(impl.attachments.get(0L).trackedCount(), 0);
    }

    @DataProvider
    public Object[][] endingStates() {
        return new Object[][]{{State.COMMITTING}, {State.ABORTING}, {State.COMMITTED}};
    }

    /** A plain ack in flight can still fail, so another delivery of the message is acked too, but once per call. */
    @Test(timeOut = 60_000)
    public void plainAckIsIssuedWhileAnotherOneIsInFlight() throws Exception {
        ScalableStreamConsumer<byte[]> impl = create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        for (int i = 0; i < 3; i++) {
            segment.deliver(0);
        }
        CompletableFuture<Void> firstAck = new CompletableFuture<>();
        segment.ackResult = firstAck;
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id());
        consumer.receive(SHORT);
        segment.ackResult = CompletableFuture.completedFuture(null);
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id());
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 0)));
        firstAck.complete(null);
        assertEquals(impl.attachments.get(0L).trackedCount(), 0);
    }

    /** A plain ack covers all deliveries of the message before it, also one after the abort of a transaction. */
    @Test(timeOut = 60_000)
    public void plainAckCoversADeliveryAfterAnAbort() throws Exception {
        create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        segment.deliver(0);
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id(), transaction(1));
        var second = consumer.receive(SHORT);
        segment.deliver(0);
        var redelivered = consumer.receive(SHORT);
        consumer.acknowledgeCumulative(second.id());
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 0)));
        consumer.acknowledgeCumulative(redelivered.id(), transaction(2));
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 0)));
    }

    /**
     * A transaction with a conflict is given the redelivered message too, before the application notices that it can't
     * commit. The next transaction must not commit without an ack of the message.
     */
    @Test(timeOut = 60_000)
    public void messageAckedInATransactionThatHasAConflictCanBeAckedAgain() throws Exception {
        create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        Transaction conflicting = transaction(1);
        segment.ackResult = CompletableFuture.failedFuture(new TransactionConflictException("in pending ack status"));
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id(), conflicting);
        segment.deliver(0);
        var redelivered = consumer.receive(SHORT);
        segment.ackResult = CompletableFuture.failedFuture(new IllegalStateException("ack failed"));
        consumer.acknowledgeCumulative(redelivered.id(), conflicting);
        segment.ackResult = CompletableFuture.completedFuture(null);
        consumer.acknowledgeCumulative(redelivered.id(), transaction(2));
        assertEquals(segment.acked.size(), 3, "the redelivered message must be acked in the second transaction");
    }

    /**
     * The transaction that holds a message is aborted, and the redelivered message is acked in a transaction whose own
     * conflict on it hasn't been noticed yet. The conflict doesn't cover the redelivery, but earlier copies.
     */
    @Test(timeOut = 60_000, dataProvider = "redeliveredAfterTheAck")
    public void deliveryAfterAConflictingAckCanBeAckedAgain(boolean redeliveredAfterTheAck) throws Exception {
        create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        if (!redeliveredAfterTheAck) {
            segment.deliver(0);
        }
        CompletableFuture<Void> conflicting = new CompletableFuture<>();
        segment.ackResult = conflicting;
        Transaction txn = transaction(2);
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id(), txn);
        if (redeliveredAfterTheAck) {
            segment.deliver(0);
        }
        var second = consumer.receive(SHORT);
        consumer.acknowledgeCumulative(second.id(), txn);
        conflicting.completeExceptionally(new TransactionConflictException("in pending ack status"));
        segment.ackResult = CompletableFuture.completedFuture(null);
        consumer.acknowledgeCumulative(second.id(), transaction(3));
        assertEquals(segment.acked.size(), redeliveredAfterTheAck ? 2 : 1);
    }

    @DataProvider
    public Object[][] redeliveredAfterTheAck() {
        return new Object[][]{{false}, {true}};
    }

    /** A message is acked in one transaction after the other, each aborted, while one of its deliveries is unacked. */
    @Test(timeOut = 60_000)
    public void acksOfAbortedTransactionsAreNotKept() throws Exception {
        ScalableStreamConsumer<byte[]> impl = create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        for (int i = 1; i <= 10; i++) {
            segment.deliver(0);
            consumer.acknowledgeCumulative(consumer.receive(SHORT).id(), transaction(i));
            assertEquals(segment.acked.size(), i);
            assertEquals(impl.attachments.get(0L).trackedCount(), 2, "the message and its latest ack");
        }
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id());
        assertEquals(impl.attachments.get(0L).trackedCount(), 0);
    }

    /** The messages whose ack wasn't issued can be acked at once, while the acks issued before them are in flight. */
    @Test(timeOut = 60_000)
    public void acksThatWereNotIssuedCanBeRetriedAtOnce() throws Exception {
        create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        segment.deliver(1);
        segment.deliver(2);
        consumer.receive(SHORT);
        consumer.receive(SHORT);
        var last = consumer.receive(SHORT);
        Transaction txn = transaction();
        segment.ackResult = new CompletableFuture<>();
        segment.beforeAck = messageId -> {
            if (messageId.equals(position(0, 1))) {
                throw new IllegalStateException("ack not issued");
            }
        };
        assertThrows(IllegalStateException.class, () -> consumer.acknowledgeCumulative(last.id(), txn));
        assertEquals(segment.acked, List.of(position(0, 0)));
        segment.beforeAck = messageId -> { };
        consumer.acknowledgeCumulative(last.id(), txn);
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 1), position(0, 2)));
    }

    /** The broker would reject a message with a conflict again, and each transaction with it would be aborted. */
    @Test(timeOut = 60_000)
    public void conflictingMessageIsNotAckedInTheNextTransaction() throws Exception {
        create(List.of(sharedSegment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        segment.deliver(1);
        var first = consumer.receive(SHORT);
        var second = consumer.receive(SHORT);
        segment.ackResult = CompletableFuture.failedFuture(new TransactionConflictException("already acked"));
        consumer.acknowledgeCumulative(first.id(), transaction(1));
        segment.ackResult = CompletableFuture.completedFuture(null);
        consumer.acknowledgeCumulative(second.id(), transaction(2));
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 1)));

        // It wasn't taken for acked: if it is redelivered, it is acked again.
        segment.deliver(0);
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id(), transaction(3));
        assertEquals(segment.acked, List.of(position(0, 0), position(0, 1), position(0, 0)));
    }

    /** A transaction doesn't know about an ack that wasn't issued, and would commit without it. */
    @Test(timeOut = 60_000, dataProvider = "segmentIsShared")
    public void transactionalAckThatIsNotIssuedFailsTheCall(boolean shared) throws Exception {
        create(List.of(shared ? sharedSegment(TOPIC, 0) : segment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        var received = consumer.receive(SHORT);
        Transaction txn = transaction();
        segment.beforeAck = messageId -> {
            throw new IllegalStateException("ack not issued");
        };
        assertThrows(IllegalStateException.class, () -> consumer.acknowledgeCumulative(received.id(), txn));
        segment.beforeAck = messageId -> { };
        consumer.acknowledgeCumulative(received.id(), txn);
        assertEquals(shared ? segment.acked : segment.cumulativelyAcked, List.of(position(0, 0)),
                "the ack must be issued when it is tried again");
    }

    @DataProvider
    public Object[][] segmentIsShared() {
        return new Object[][]{{false}, {true}};
    }

    /** The release waits for each of the acks issued for one call, also if a later one can't be issued. */
    @Test(timeOut = 60_000)
    public void releaseWaitsForAllAcksOfATransactionalCall() throws Exception {
        create(List.of(sharedSegment(TOPIC, 0), segment(TOPIC, 1)));
        SegmentConsumer released = segmentConsumer(0);
        released.deliver(0);
        released.deliver(1);
        CompletableFuture<Void> firstAck = new CompletableFuture<>();
        released.beforeAck = messageId -> {
            released.ackResult = firstAck;
            if (messageId.equals(position(0, 1))) {
                throw new IllegalStateException("ack not issued");
            }
        };
        consumer.receive(SHORT);
        var last = consumer.receive(SHORT);
        assertThrows(IllegalStateException.class, () -> consumer.acknowledgeCumulative(last.id(), transaction()));
        assertEquals(released.acked, List.of(position(0, 0)));
        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 1)), List.of());
        runDrainPolls();
        assertFalse(released.closed, "the segment was released while an ack was in flight");
        firstAck.complete(null);
        runDrainPolls();
        assertTrue(released.closed, "the release must end once the acks have settled");
    }

    /** The broker rejects a position below one that the same transaction has already acked. */
    @Test(timeOut = 60_000)
    public void transactionalAcksOfASegmentAreIssuedInOrder() throws Exception {
        create(List.of(segment(TOPIC, 0)));
        SegmentConsumer segment = segmentConsumer(0);
        segment.deliver(0);
        segment.deliver(1);
        var first = consumer.receive(SHORT);
        var second = consumer.receive(SHORT);
        Transaction txn = transaction();
        CountDownLatch issuing = new CountDownLatch(1);
        segment.beforeAck = messageId -> {
            if (messageId.equals(position(0, 0))) {
                issuing.countDown();
                await(resume);
            }
        };
        Worker firstAck = start(() -> consumer.acknowledgeCumulative(first.id(), txn));
        assertTrue(issuing.await(30, TimeUnit.SECONDS));
        Worker secondAck = start(() -> consumer.acknowledgeCumulative(second.id(), txn));
        while (secondAck.isAlive() && secondAck.getState() != Thread.State.BLOCKED) {
            Thread.sleep(1);
        }
        resume.countDown();
        firstAck.finish();
        secondAck.finish();
        assertEquals(segment.cumulativelyAcked, List.of(position(0, 0), position(0, 1)));
    }

    /** A commit after the release says nothing about what the segment's next attachment has acked. */
    @Test(timeOut = 60_000)
    public void commitAfterTheReleaseDoesNotAffectTheNextAttachment() throws Exception {
        create(List.of(segment(TOPIC, 0), segment(TOPIC, 1)));
        segmentConsumer(0).deliver(0);
        TransactionImpl v4Txn = mock(TransactionImpl.class);
        when(v4Txn.getTxnID()).thenReturn(new TxnID(0, 1));
        AtomicReference<Runnable> commitAction = new AtomicReference<>();
        doAnswer(invocation -> {
            commitAction.set(invocation.getArgument(0));
            return null;
        }).when(v4Txn).registerCommitAction(any());
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id(), new TransactionV5(v4Txn));
        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 1)), List.of());
        runDrainPolls();
        assignmentListener.onAssignmentChange(List.of(segment(TOPIC, 0), segment(TOPIC, 1)), List.of());

        SegmentConsumer next = segmentConsumer(0);
        next.deliver(0);
        commitAction.get().run();
        consumer.acknowledgeCumulative(consumer.receive(SHORT).id());
        assertEquals(next.cumulativelyAcked, List.of(position(0, 0)), "the ack was taken for redundant");
    }

    /** A message from before its topic was removed can be acked in a transaction while the topic is attached again. */
    @Test(timeOut = 60_000)
    public void transactionalAckSkipsAnEarlierAttachmentOfATopicBeingAttached() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        try (var watchers = mockWatcher(List.of(TOPIC.toString()));
             var sessions = mockConstruction(ScalableConsumerClient.class, (session, context) ->
                     when(session.start()).thenReturn(attempts.incrementAndGet() == 1
                             ? CompletableFuture.completedFuture(List.of(segment(TOPIC, 0)))
                             : new CompletableFuture<>()))) {
            createNamespaceConsumer();
            segmentConsumer(0).deliver(0);
            MessageIdV5 id = (MessageIdV5) consumer.receive(SHORT).id();
            topicsListener.onDiff(List.of(), List.of(TOPIC.toString()));
            topicsListener.onDiff(List.of(TOPIC.toString()), List.of());
            assertEquals(attempts.get(), 2, "the topic must be being attached again");

            consumer.acknowledgeCumulative(id, transaction());
            assertEquals(segmentConsumer(0).cumulativelyAcked, List.of());
            // As before, the position of a restored id may be meant for the attachment that isn't there yet.
            MessageIdV5 restored = MessageIdV5.fromByteArray(id.toByteArray());
            assertThrows(IllegalStateException.class, () -> consumer.acknowledgeCumulative(restored, transaction()));
        }
    }

    /** Ids of a topic's earlier attachment are skipped, but not those of an earlier consumer of the application. */
    @Test(timeOut = 60_000, dataProvider = "consumerIsRecreated")
    public void positionOfATopicsEarlierAttachmentIsSkipped(boolean consumerIsRecreated) throws Exception {
        try (var watchers = mockWatcher(List.of(TOPIC.toString()));
             var sessions = mockConstruction(ScalableConsumerClient.class, (session, context) ->
                     when(session.start()).thenReturn(CompletableFuture.completedFuture(
                             List.of(segment(TOPIC, 0)))))) {
            createNamespaceConsumer();
            segmentConsumer(0).deliver(0);
            var received = consumer.receive(SHORT);
            assertPosition(received, 0, 0);
            if (consumerIsRecreated) {
                consumer.close();
                createNamespaceConsumer();
            } else {
                topicsListener.onDiff(List.of(), List.of(TOPIC.toString()));
                topicsListener.onDiff(List.of(TOPIC.toString()), List.of());
            }
            assertEquals(segmentConsumers.size(), 2, "the topic must have been attached again");
            consumer.acknowledgeCumulative(received.id());
            assertEquals(segmentConsumer(0).cumulativelyAcked,
                    consumerIsRecreated ? List.of(position(0, 0)) : List.of());
        }
    }

    @DataProvider
    public Object[][] consumerIsRecreated() {
        return new Object[][]{{false}, {true}};
    }

    private static Transaction transaction() {
        return transaction(1);
    }

    private static Transaction transaction(long id) {
        return new MutableTransaction(id).handle;
    }

    /** A transaction whose state is set by the test. */
    private static final class MutableTransaction {
        private volatile State state = State.OPEN;
        private final Transaction handle;

        MutableTransaction(long id) {
            var v4Txn = mock(org.apache.pulsar.client.api.transaction.Transaction.class);
            when(v4Txn.getTxnID()).thenReturn(new TxnID(0, id));
            when(v4Txn.getState()).thenAnswer(__ -> state);
            handle = new TransactionV5(v4Txn);
        }
    }

    private ScalableStreamConsumer<byte[]> create(List<ActiveSegment> assignment) {
        ScalableConsumerClient session = mock(ScalableConsumerClient.class);
        doAnswer(invocation -> {
            assignmentListener = invocation.getArgument(0);
            return null;
        }).when(session).setListener(any());
        ScalableStreamConsumer<byte[]> impl = ScalableStreamConsumer.createAsyncImpl(client, Schema.bytes(), conf(),
                session, TOPIC.toString(), assignment, null).join();
        consumer = impl;
        return impl;
    }

    private MultiTopicStreamConsumer<byte[]> createNamespaceConsumer() {
        consumer = MultiTopicStreamConsumer.createAsync(client, Schema.bytes(), conf(),
                NamespaceName.get("public/default"), Map.of()).join();
        return (MultiTopicStreamConsumer<byte[]>) consumer;
    }

    private MockedConstruction<ScalableTopicsWatcher> mockWatcher(List<String> initialTopics) {
        return mockConstruction(ScalableTopicsWatcher.class, (watcher, context) -> {
            when(watcher.start()).thenReturn(CompletableFuture.completedFuture(initialTopics));
            doAnswer(invocation -> {
                topicsListener = invocation.getArgument(0);
                return null;
            }).when(watcher).setListener(any());
        });
    }

    /** Run the release drain polls. A drain that keeps waiting schedules a new one each time. */
    private void runDrainPolls() throws Exception {
        for (int i = 0; i < 10; i++) {
            Callable<?> poll = drainPolls.poll();
            if (poll != null) {
                poll.call();
            }
        }
    }

    private SegmentConsumer segmentConsumer(long segmentId) {
        SegmentConsumer latest = null;
        for (SegmentConsumer segmentConsumer : segmentConsumers) {
            if (segmentConsumer.segmentId == segmentId) {
                latest = segmentConsumer;
            }
        }
        assertNotNull(latest, "segment " + segmentId + " must have been subscribed");
        return latest;
    }

    private static Worker start(Runnable task) {
        Worker worker = new Worker(task);
        worker.start();
        return worker;
    }

    /** A thread whose failure is the test's. */
    private static final class Worker extends Thread {
        private volatile Throwable failure;

        Worker(Runnable task) {
            super(task, "ack-ownership-test-worker");
            setDaemon(true);
            setUncaughtExceptionHandler((thread, ex) -> failure = ex);
        }

        void finish() throws Exception {
            join();
            if (failure != null) {
                throw new AssertionError("a worker thread failed", failure);
            }
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void assertPosition(org.apache.pulsar.client.api.v5.Message<byte[]> msg, long segmentId,
                                       long entryId) {
        assertNotNull(msg, "a message must be delivered");
        assertEquals(((MessageIdV5) msg.id()).v4MessageId(), position(segmentId, entryId));
    }

    private static MessageId position(long segmentId, long entryId) {
        return new MessageIdImpl(segmentId, entryId, -1);
    }

    @SuppressWarnings("unchecked")
    private static Message<byte[]> message(long segmentId, long entryId) {
        Message<byte[]> message = mock(Message.class);
        when(message.getMessageId()).thenReturn(position(segmentId, entryId));
        return message;
    }

    private static ConsumerConfigurationData<byte[]> conf() {
        ConsumerConfigurationData<byte[]> conf = new ConsumerConfigurationData<>();
        conf.setSubscriptionName("test");
        return conf;
    }

    /** A segment this consumer owns whole. */
    private static ActiveSegment segment(TopicName topic, long segmentId) {
        return new ActiveSegment(segmentId, FULL_RANGE,
                SegmentTopicName.fromParent(topic, FULL_RANGE, segmentId).toString(), null, List.of(), List.of());
    }

    /** A segment this consumer shares, owning half of its entry-buckets. */
    private static ActiveSegment sharedSegment(TopicName topic, long segmentId) {
        return new ActiveSegment(segmentId, FULL_RANGE,
                SegmentTopicName.fromParent(topic, FULL_RANGE, segmentId).toString(), null, List.of(0x8000),
                List.of(HashRange.of(0, 0x7fff)));
    }

    /** One attachment to a segment, whose receives are completed by the test. */
    private static final class SegmentConsumer {
        private final long segmentId;
        private final ConcurrentLinkedQueue<CompletableFuture<Message<byte[]>>> receives =
                new ConcurrentLinkedQueue<>();
        private final List<MessageId> acked = new CopyOnWriteArrayList<>();
        private final List<MessageId> cumulativelyAcked = new CopyOnWriteArrayList<>();
        private volatile CompletableFuture<Void> ackResult = CompletableFuture.completedFuture(null);
        private volatile java.util.function.Consumer<CompletableFuture<Message<byte[]>>> beforeReceiveReturns;
        private volatile java.util.function.Consumer<MessageId> beforeAck = messageId -> { };
        private volatile CompletableFuture<Void> closeResult = CompletableFuture.completedFuture(null);
        private volatile boolean closed;
        private final AtomicInteger closeCount = new AtomicInteger();

        SegmentConsumer(ConsumerConfigurationData<byte[]> conf) {
            String topic = conf.getTopicNames().iterator().next();
            this.segmentId = Long.parseLong(topic.substring(topic.lastIndexOf('-') + 1));
        }

        /** Completes the pending receive, on the calling thread. */
        void deliver(long entryId) {
            CompletableFuture<Message<byte[]>> receive = receives.poll();
            assertNotNull(receive, "segment " + segmentId + " must have a pending receive");
            receive.complete(message(segmentId, entryId));
        }

        @SuppressWarnings("unchecked")
        Consumer<byte[]> proxy() {
            return (Consumer<byte[]>) Proxy.newProxyInstance(Consumer.class.getClassLoader(),
                    new Class<?>[]{Consumer.class}, (proxy, method, args) -> switch (method.getName()) {
                        case "receiveAsync" -> {
                            CompletableFuture<Message<byte[]>> receive = new CompletableFuture<>();
                            var hook = beforeReceiveReturns;
                            if (hook != null) {
                                hook.accept(receive);
                            } else {
                                receives.add(receive);
                            }
                            yield receive;
                        }
                        case "acknowledgeCumulativeAsync" -> {
                            beforeAck.accept((MessageId) args[0]);
                            cumulativelyAcked.add((MessageId) args[0]);
                            yield ackResult;
                        }
                        case "acknowledgeAsync" -> {
                            for (MessageId messageId : args[0] instanceof List<?> list ? (List<MessageId>) list
                                    : List.of((MessageId) args[0])) {
                                beforeAck.accept(messageId);
                                acked.add(messageId);
                            }
                            yield ackResult;
                        }
                        case "closeAsync" -> {
                            closed = true;
                            closeCount.incrementAndGet();
                            CompletableFuture<Message<byte[]>> receive;
                            while ((receive = receives.poll()) != null) {
                                receive.completeExceptionally(new AlreadyClosedException("closed"));
                            }
                            yield closeResult;
                        }
                        case "hashCode" -> System.identityHashCode(proxy);
                        case "equals" -> proxy == args[0];
                        case "toString" -> "segment-consumer-" + segmentId;
                        default -> throw new UnsupportedOperationException(method.getName());
                    });
        }
    }
}
