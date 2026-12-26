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

import com.google.common.annotations.VisibleForTesting;
import io.github.merlimat.slog.Logger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.apache.pulsar.client.api.KeySharedPolicy;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Messages;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.async.AsyncStreamConsumer;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.v5.SegmentRouter.ActiveSegment;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.ScalableTopicConstants;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * V5 StreamConsumer implementation for scalable topics.
 *
 * <p>Maintains a v4 Consumer per assigned segment. A segment this consumer owns whole is subscribed
 * {@code Exclusive} (single-active dispatch); a segment shared by entry-bucket (PIP-486, when the
 * controller fans it out across several consumers) is subscribed {@code Key_Shared} STICKY declaring
 * exactly the owned bucket ranges. Messages from all segments are multiplexed into a single receive
 * queue.
 *
 * <p>Each delivered message carries a <em>position vector</em>: a snapshot of the
 * latest delivered message ID per segment at the moment that message enters the
 * queue. When the application calls {@link #acknowledgeCumulative(MessageId)},
 * every segment is acknowledged up to the position recorded in that vector —
 * cumulatively for whole segments, and as individual acks of the delivered ids for
 * bucket-shared segments (Key_Shared forbids cumulative acks). This ensures that
 * acknowledging a single message correctly advances all segments, not just the one
 * it came from.
 */
final class ScalableStreamConsumer<T>
        implements StreamConsumer<T>, ScalableConsumerClient.AssignmentChangeListener {

    private static final Logger LOG = Logger.get(ScalableStreamConsumer.class);
    private final Logger log;

    private final PulsarClientV5 client;
    private final Schema<T> v5Schema;
    private final org.apache.pulsar.client.api.Schema<T> v4Schema;
    private final ConsumerConfigurationData<T> consumerConf;
    private final ScalableConsumerClient session;
    private final String topicName;
    private final String subscriptionName;

    /**
     * The attachment to each segment, from before it is subscribed until it is closed. A release keeps it here while
     * it drains and closes, so that the acks that complete the drain reach the consumer being drained; only then is
     * the segment attached again. Reconciles are the only ones to attach and release segments, one at a time.
     */
    @VisibleForTesting
    final ConcurrentHashMap<Long, SegmentAttachment<T>> attachments = new ConcurrentHashMap<>();

    // The receive loops of the segments subscribed before the initial subscribe completed, which start once it
    // has; both fields are guarded by deferredReceiveLoops
    private final List<Runnable> deferredReceiveLoops = new ArrayList<>();
    private boolean deliveryStarted;

    /**
     * Tracks the latest position delivered from each segment. {@link #startReceiveLoop} updates it, snapshots
     * it into the message's {@link MessageIdV5} so cumulative acks cover all segments, and enqueues the message,
     * all while holding {@link #deliveryLock}. A segment stays here while it is being released, so that an
     * application that acks only its newest message, of any segment, completes the drain.
     */
    private final Map<Long, SegmentPosition> latestDelivered = new HashMap<>();

    /**
     * Makes publishing a message's position, snapshotting the position vector and enqueueing the message one step.
     * The segments' receive loops run on different threads: if another segment's message could be enqueued between
     * these, its vector would cover a message that the application receives only later, and acking it would lose
     * that message if the application stopped there. No future may be completed while holding it.
     */
    private final Object deliveryLock = new Object();

    /** Test seam: runs after a plain ack has been issued and before its completion is observed. */
    @VisibleForTesting
    volatile Runnable beforeAckWatermarkUpdateHook;

    /** Test seam: runs under the delivery lock, once a message's position is published and before it is enqueued. */
    @VisibleForTesting
    volatile Consumer<MessageV5<T>> beforeEnqueueHook;

    /** Test seam: runs under the delivery lock, once the consumer is closed and before its attachments end. */
    @VisibleForTesting
    volatile Runnable afterClosedHook;

    /** Test seam: runs under the delivery lock, once a message is found to be from an open attachment. */
    @VisibleForTesting
    volatile Runnable afterOpenCheckHook;

    /** Latest controller assignment; {@link #reconcile()} converges the segment consumers onto it. */
    private volatile List<ActiveSegment> latestAssignment;
    /** Coalesces concurrent reconcile attempts; only one runs at a time. */
    private final AtomicBoolean reconcileInProgress = new AtomicBoolean(false);
    /** Whether a reconcile retry is scheduled. Guarded by {@code this}. */
    private boolean retryScheduled = false;
    /** Whether the backoff was reset after the pending retry was scheduled. Guarded by {@code this}. */
    private boolean backoffResetSinceRetry = false;
    /** Identifies the latest retry: a retry it replaced does nothing. Guarded by {@code this}. */
    private long retryGeneration = 0;
    /** Paces the retries. Guarded by {@code this}. */
    private final Backoff reconcileBackoff = Backoff.builder()
            .initialDelay(Duration.ofMillis(100))
            .maxBackoff(Duration.ofSeconds(30))
            .build();

    private final V5ReceiveQueue<T> receiveQueue;
    /**
     * Where each per-segment receive loop deposits a freshly-arrived message. Defaults
     * to {@link #receiveQueue} for the user's {@link #receive()} to pull;
     * the multi-topic wrapper overrides this to forward into its shared multiplexed
     * queue, applying its own multi-topic position-vector capture in the process.
     */
    private final StreamMessageSink<T> messageSink;
    /** Tells the message ids of this consumer from another one's. */
    private final SegmentAttachment.Owner owner;

    private volatile boolean closed = false;
    private final AsyncStreamConsumerV5<T> asyncView;

    private ScalableStreamConsumer(PulsarClientV5 client,
                                   Schema<T> v5Schema,
                                   ConsumerConfigurationData<T> consumerConf,
                                   ScalableConsumerClient session,
                                   String topicName,
                                   StreamMessageSink<T> messageSink,
                                   SegmentAttachment.Owner owner) {
        this.owner = owner;
        this.client = client;
        this.v5Schema = v5Schema;
        this.v4Schema = SchemaAdapter.toV4(v5Schema);
        this.consumerConf = consumerConf;
        this.session = session;
        this.topicName = topicName;
        this.subscriptionName = consumerConf.getSubscriptionName();
        this.receiveQueue = new V5ReceiveQueue<>(
                client.v4Client().externalExecutorProvider().getExecutor(), client.v4Client().timer(),
                consumerConf.getReceiverQueueSize());
        this.messageSink = messageSink != null ? messageSink : receiveQueue;
        this.log = LOG.with().attr("topic", topicName).attr("subscription", subscriptionName).build();
        this.asyncView = new AsyncStreamConsumerV5<>(this);
    }

    /**
     * Create a fully initialized consumer asynchronously. The session has already
     * registered with the controller and the {@code initialAssignment} list contains
     * the segments this consumer should attach to. The returned future completes only
     * after every assigned segment has been successfully subscribed.
     */
    static <T> CompletableFuture<StreamConsumer<T>> createAsync(PulsarClientV5 client,
                                                                Schema<T> v5Schema,
                                                                ConsumerConfigurationData<T> consumerConf,
                                                                ScalableConsumerClient session,
                                                                String topicName,
                                                                List<ActiveSegment> initialAssignment) {
        return createAsyncImpl(client, v5Schema, consumerConf, session, topicName, initialAssignment, null)
                .thenApply(c -> c);
    }

    /**
     * Like {@link #createAsync} but resolves to the concrete impl type and accepts an
     * optional external message sink. Used by {@link MultiTopicStreamConsumer}: it
     * passes a sink that forwards into the shared multiplexed queue, replacing the
     * per-topic pump thread with direct delivery.
     */
    static <T> CompletableFuture<ScalableStreamConsumer<T>> createAsyncImpl(
            PulsarClientV5 client,
            Schema<T> v5Schema,
            ConsumerConfigurationData<T> consumerConf,
            ScalableConsumerClient session,
            String topicName,
            List<ActiveSegment> initialAssignment,
            StreamMessageSink<T> messageSink) {
        return createAsyncImpl(client, v5Schema, consumerConf, session, topicName, initialAssignment, messageSink,
                new SegmentAttachment.Owner(), __ -> { });
    }

    /**
     * Like the other {@code createAsyncImpl}, for a consumer that is a part of {@code owner}.
     * {@code beforeDelivery} gets the consumer once it is subscribed and
     * before it delivers the first message, whose ack can come at any time from then on. If it closes the consumer,
     * no message is delivered.
     */
    static <T> CompletableFuture<ScalableStreamConsumer<T>> createAsyncImpl(
            PulsarClientV5 client,
            Schema<T> v5Schema,
            ConsumerConfigurationData<T> consumerConf,
            ScalableConsumerClient session,
            String topicName,
            List<ActiveSegment> initialAssignment,
            StreamMessageSink<T> messageSink,
            SegmentAttachment.Owner owner,
            Consumer<ScalableStreamConsumer<T>> beforeDelivery) {
        ScalableStreamConsumer<T> consumer = new ScalableStreamConsumer<>(
                client, v5Schema, consumerConf, session, topicName, messageSink, owner);
        consumer.latestAssignment = initialAssignment;
        return consumer.subscribeInitialWithRetry(initialAssignment)
                .thenApply(__ -> {
                    beforeDelivery.accept(consumer);
                    // Neither is expected to fail with an open client: the listener's exceptions are caught there. If
                    // it does, this consumer is closed, and a namespace's consumer doesn't attach the topic again.
                    consumer.startDelivery();
                    session.setListener(consumer);
                    return consumer;
                })
                .exceptionallyCompose(ex -> consumer.closeAsync().handle((__, ___) -> {
                    throw ex instanceof CompletionException ce ? ce : new CompletionException(ex);
                }));
    }

    /**
     * Ack each segment up to its position in the vector. {@link MultiTopicStreamConsumer} calls this
     * to fan out a cumulative ack across every per-topic consumer.
     */
    void ackUpToVector(Map<Long, SegmentPosition> vector, Transaction txn) {
        var v4Txn = txn != null ? TransactionV5.unwrap(txn) : null;
        vector.forEach((segmentId, position) -> {
            var attachment = attachments.get(segmentId);
            var ackable = attachment != null ? ackablePosition(segmentId, position) : null;
            if (ackable != null) {
                attachment.ackUpTo(ackable, v4Txn, beforeAckWatermarkUpdateHook);
            }
        });
    }

    /**
     * What is left of a position that another consumer instance delivered, or null if it can't be acked. An application
     * that has created its consumer anew can still hold such message ids.
     */
    private SegmentPosition ackablePosition(long segmentId, SegmentPosition position) {
        var token = position.attachment();
        if (token == null || token.owner == owner) {
            return position;
        }
        if (!token.shared) {
            // It had the whole segment. Treated like a restored id, which doesn't know its attachment either.
            return SegmentPosition.withoutAttachment(position.messageId());
        }
        if (owner.foreignPositionReported.compareAndSet(false, true)) {
            log.warn().attr("segmentId", segmentId)
                    .log("Not acknowledging the messages of a segment with a message id of another consumer instance: "
                            + "that instance shared the segment with other consumers, whose messages the ack could "
                            + "cover. The messages will be redelivered. This is logged once per consumer");
        }
        return null;
    }

    @Override
    public String topic() {
        return topicName;
    }

    @Override
    public String subscription() {
        return subscriptionName;
    }

    @Override
    public String consumerName() {
        return consumerConf.getConsumerName();
    }

    @Override
    public Message<T> receive() throws PulsarClientException {
        return receiveQueue.take();
    }

    @Override
    public Message<T> receive(Duration timeout) throws PulsarClientException {
        return receiveQueue.poll(timeout);
    }

    @Override
    public Messages<T> receiveMulti(int maxNumMessages, Duration timeout) throws PulsarClientException {
        return new MessagesV5<>(receiveQueue.receiveMulti(maxNumMessages, timeout));
    }

    @Override
    public void acknowledgeCumulative(MessageId messageId) {
        if (!(messageId instanceof MessageIdV5 id)) {
            throw new IllegalArgumentException("Expected MessageIdV5, got: " + messageId.getClass());
        }

        // Ack each segment up to the position recorded in the vector
        ackUpToVector(id.segmentPositions(), null);
    }

    @Override
    public void acknowledgeCumulative(MessageId messageId, Transaction txn) {
        if (!(messageId instanceof MessageIdV5 id)) {
            throw new IllegalArgumentException("Expected MessageIdV5, got: " + messageId.getClass());
        }
        ackUpToVector(id.segmentPositions(), txn);
    }

    @Override
    public AsyncStreamConsumer<T> async() {
        return asyncView;
    }

    @Override
    public void close() throws PulsarClientException {
        try {
            closeAsync().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PulsarClientException("Close interrupted", e);
        } catch (ExecutionException e) {
            throw V5ExceptionMappings.toV5Exception(e);
        }
    }

    // --- Async internals ---

    CompletableFuture<Message<T>> receiveAsync() {
        return receiveQueue.receiveAsync();
    }

    CompletableFuture<Message<T>> receiveAsync(Duration timeout) {
        return receiveQueue.receiveAsync(timeout);
    }

    CompletableFuture<List<Message<T>>> receiveMultiAsync(int maxNumMessages, Duration timeout) {
        return receiveQueue.receiveMultiAsync(maxNumMessages, timeout);
    }

    CompletableFuture<Void> closeAsync() {
        List<SegmentAttachment<T>> closing;
        // Under the lock that attachSegment takes: either a segment is part of the snapshot, or it isn't attached.
        synchronized (deliveryLock) {
            closed = true;
            Runnable hook = afterClosedHook;
            if (hook != null) {
                hook.run();
            }
            closing = List.copyOf(attachments.values());
            closing.forEach(this::endDelivery);
        }
        receiveQueue.close();
        session.close();

        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (var attachment : closing) {
            futures.add(attachment.closeConsumer());
        }
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .whenComplete((__, ___) -> attachments.clear())
                .exceptionallyCompose(V5ExceptionMappings::failWithV5Exception);
    }

    // --- Assignment change handling ---

    @Override
    public void onAssignmentChange(List<ActiveSegment> newSegments, List<ActiveSegment> oldSegments) {
        // Store the target and kick off a reconcile; a reconcile already in flight re-reads
        // latestAssignment when it finishes. Fully async: safe on the netty IO thread that
        // delivered the update.
        latestAssignment = newSegments;
        reconcile();
    }

    /**
     * Initial subscribe with retries for the transient rebalance rejections. Joining a group
     * rebalances it: until a previous owner has released a segment (or shrunk its declared bucket
     * ranges), our subscribe is rejected — {@code ConsumerBusy} while it still holds the segment,
     * {@code ConsumerAssignError} while its STICKY ranges still overlap ours — and neither is
     * retried at the v4 layer. Bounded by the client operation timeout; any other failure fails
     * the subscribe immediately, preserving fail-fast for real errors.
     */
    private CompletableFuture<Void> subscribeInitialWithRetry(List<ActiveSegment> assigned) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(
                client.v4Client().getConfiguration().getOperationTimeoutMs());
        attemptInitialSubscribe(assigned, deadlineNanos, result);
        return result;
    }

    private void attemptInitialSubscribe(List<ActiveSegment> assigned, long deadlineNanos,
                                         CompletableFuture<Void> result) {
        subscribeAssigned(assigned).whenComplete((__, ex) -> {
            if (ex == null) {
                synchronized (this) {
                    reconcileBackoff.reset();
                }
                result.complete(null);
                return;
            }
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            boolean transientRebalance = cause instanceof org.apache.pulsar.client.api
                    .PulsarClientException.ConsumerBusyException
                    || cause instanceof org.apache.pulsar.client.api
                            .PulsarClientException.ConsumerAssignException;
            if (closed || !transientRebalance || System.nanoTime() >= deadlineNanos) {
                result.completeExceptionally(ex);
                return;
            }
            evictFailedAttachments();
            Duration delay;
            synchronized (this) {
                delay = reconcileBackoff.next();
            }
            log.info().attr("delayMs", delay.toMillis()).exceptionMessage(ex)
                    .log("Initial subscribe rejected during rebalance, retrying after backoff");
            // Retry with the session's current assignment, not the one this attempt started with: the
            // rebalance that rejected us usually also moved segments away from this consumer, and
            // retrying the stale assignment would keep asking for a segment another member now owns.
            // The assignment listener is only registered once the initial subscribe succeeds, so the
            // session, not latestAssignment, holds the updates that arrived in the meantime.
            scheduler().schedule(() -> {
                List<ActiveSegment> current = session.currentAssignment();
                latestAssignment = current;
                attemptInitialSubscribe(current, deadlineNanos, result);
            }, delay.toMillis(), TimeUnit.MILLISECONDS);
        });
    }

    /**
     * Converge the per-segment consumers onto {@link #latestAssignment}, retrying with backoff.
     * Retrying here is what makes rebalances converge: during a fan-out or a bucket move another
     * consumer may not have released a segment or bucket range yet, so our subscribe is rejected
     * ({@code ConsumerBusy} on Exclusive, {@code ConsumerAssignError} on overlapping STICKY
     * ranges) — and neither is retried at the v4 layer.
     *
     * <p>The next reconcile starts only once this one's releases have drained and its subscribes
     * have settled: applying a newer assignment meanwhile could release a segment again that is
     * still draining, or take it for attached.
     */
    private void reconcile() {
        if (closed || !reconcileInProgress.compareAndSet(false, true)) {
            return;
        }
        // Evict failed subscribe futures so this attempt re-tries them.
        evictFailedAttachments();
        List<ActiveSegment> target = latestAssignment;
        subscribeAssigned(target).whenComplete((__, ex) -> {
            reconcileInProgress.set(false);
            if (closed) {
                return;
            }
            if (ex == null) {
                synchronized (this) {
                    reconcileBackoff.reset();
                    backoffResetSinceRetry = retryScheduled;
                }
            }
            // If a newer assignment arrived during this reconcile, run again to converge: that run also
            // re-tries what failed in this one.
            if (latestAssignment != target) {
                reconcile();
            } else if (ex != null) {
                scheduleRetry(ex);
            }
        });
    }

    /**
     * Retry the reconcile after a backoff, with at most one retry scheduled. A retry scheduled before
     * the backoff was last reset is replaced, so a new failure doesn't wait out the longer delay of
     * earlier ones.
     */
    private void scheduleRetry(Throwable ex) {
        Duration delay;
        long generation;
        synchronized (this) {
            if (retryScheduled && !backoffResetSinceRetry) {
                return;
            }
            retryScheduled = true;
            backoffResetSinceRetry = false;
            generation = ++retryGeneration;
            delay = reconcileBackoff.next();
        }
        log.warn().attr("delayMs", delay.toMillis()).exceptionMessage(ex)
                .log("Failed to apply assignment update, retrying after backoff");
        scheduler().schedule(() -> {
            synchronized (this) {
                if (generation != retryGeneration) {
                    // Replaced by a later retry.
                    return;
                }
                retryScheduled = false;
            }
            reconcile();
        }, delay.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void evictFailedAttachments() {
        for (var attachment : attachments.values()) {
            if (attachment.consumer.isCompletedExceptionally()) {
                retire(attachment);
            }
        }
    }

    private ScheduledExecutorService scheduler() {
        return (ScheduledExecutorService) client.v4Client().getScheduledExecutorProvider().getExecutor();
    }

    private CompletableFuture<Void> subscribeAssigned(List<ActiveSegment> assigned) {
        // Controller-driven assignment: the broker's SubscriptionCoordinator decides
        // which segments this consumer owns at any moment. We subscribe to exactly
        // those, regardless of whether the controller picked them from the active or
        // sealed set — to the v4 layer they're just per-segment Exclusive subscriptions.
        var assignedIds = ConcurrentHashMap.<Long>newKeySet();
        for (var seg : assigned) {
            assignedIds.add(seg.segmentId());
        }

        // Segments that fell out of our assignment (rebalanced away to another
        // consumer): close our v4 consumer so the Exclusive lock is released and
        // the new owner can attach. Sealed-and-drained segments take a different
        // path: the receive loop closes them on TopicTerminated.
        List<CompletableFuture<?>> futures = new ArrayList<>();
        for (var attachment : attachments.values()) {
            if (!assignedIds.contains(attachment.segmentId)) {
                log.info().attr("segmentId", attachment.segmentId)
                        .log("Releasing segment removed from assignment");
                futures.add(drainAndClose(attachment));
            }
        }

        // Subscribe to newly-assigned segments.
        for (var seg : assigned) {
            // PIP-486: if the controller changed which entry-buckets we own on a segment we are
            // already subscribed to (a consumer joined or left), re-subscribe with the new ranges so
            // the broker's exclusive bucket selector sees a consistent, non-overlapping assignment.
            var existing = attachments.get(seg.segmentId());
            if (existing == null) {
                futures.add(attachSegment(seg));
            } else if (!seg.ownedBucketRanges().equals(existing.bucketRanges)) {
                log.info().attr("segmentId", seg.segmentId())
                        .log("Re-subscribing segment for changed entry-bucket ownership");
                // Drain what the application already holds, then await our own close before
                // re-subscribing with the new mode: the subscription type cannot change while the
                // old consumer is still attached.
                futures.add(drainAndClose(existing).thenCompose(__ -> attachSegment(seg)));
            } else {
                futures.add(existing.consumer);
            }
        }

        log.info().attr("segments", assignedIds).log("Stream consumer assignment applied");
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new));
    }

    /**
     * PIP-486 release: pause the segment's receive loop (stop handing its messages to the
     * application), wait until every message already handed out is acked, then close the v4
     * consumer — anything still prefetched goes back to the broker unread for in-order
     * redelivery to the next owner. Deliberately unbounded: ownership must not move while the
     * application still holds unacked messages, so a stalled application stalls the release,
     * visibly, rather than silently breaking per-key order. Terminates early only when this
     * consumer closes.
     */
    private CompletableFuture<Void> drainAndClose(SegmentAttachment<T> attachment) {
        // Waits for a delivery in progress, which is then part of the drain. None happens from here on.
        synchronized (deliveryLock) {
            if (attachment.state == SegmentAttachment.State.OPEN) {
                attachment.state = SegmentAttachment.State.DRAINING;
            }
        }
        return awaitReleaseDrained(attachment)
                .thenCompose(__ -> attachment.closeConsumer())
                .whenComplete((__, ___) -> retire(attachment));
    }

    /** Forget an attachment, leaving alone the one that may have followed it. */
    private void retire(SegmentAttachment<T> attachment) {
        synchronized (deliveryLock) {
            endDelivery(attachment);
        }
        attachments.remove(attachment.segmentId, attachment);
    }

    /** End what an attachment delivers and accepts acks for. Called with {@link #deliveryLock} held. */
    private void endDelivery(SegmentAttachment<T> attachment) {
        attachment.retire();
        var position = latestDelivered.get(attachment.segmentId);
        if (position != null && position.attachment() == attachment.token) {
            latestDelivered.remove(attachment.segmentId);
        }
    }

    /** Poll until the segment's delivered messages are all acked (or this consumer closes). */
    private CompletableFuture<Void> awaitReleaseDrained(SegmentAttachment<T> attachment) {
        CompletableFuture<Void> drained = new CompletableFuture<>();
        pollReleaseDrained(attachment, 0, drained);
        return drained;
    }

    private void pollReleaseDrained(SegmentAttachment<T> attachment, int pollCount, CompletableFuture<Void> drained) {
        if (closed || attachment.closeAcksIfDrained()) {
            drained.complete(null);
            return;
        }
        if (pollCount > 0 && pollCount % 200 == 0) {
            // ~every 10s at the 50ms poll interval: make a stalled release observable.
            log.warn().attr("segmentId", attachment.segmentId)
                    .log("Still waiting for the application to ack the segment's messages "
                            + "before releasing it");
        }
        scheduler().schedule(() -> {
            pollReleaseDrained(attachment, pollCount + 1, drained);
            return null;
        }, 50, TimeUnit.MILLISECONDS);
    }

    /** Attach a segment that isn't attached, unless this consumer is closed. */
    private CompletableFuture<Void> attachSegment(ActiveSegment segment) {
        var attachment = new SegmentAttachment<T>(owner, segment.segmentId(), segment.ownedBucketRanges(),
                () -> closed);
        synchronized (deliveryLock) {
            if (closed) {
                return CompletableFuture.completedFuture(null);
            }
            attachments.put(segment.segmentId(), attachment);
        }
        CompletableFuture<org.apache.pulsar.client.api.Consumer<T>> subscribe;
        try {
            subscribe = createSegmentConsumerAsync(segment);
        } catch (RuntimeException e) {
            subscribe = CompletableFuture.failedFuture(e);
        }
        return subscribe
                .whenComplete((v4Consumer, ex) -> {
                    // Before the first message is delivered, so that its ack finds the consumer.
                    if (ex != null) {
                        attachment.consumer.completeExceptionally(ex);
                    } else {
                        attachment.consumer.complete(v4Consumer);
                    }
                })
                .thenAccept(v4Consumer -> startReceiveLoopWhenDelivering(v4Consumer, attachment));
    }

    private CompletableFuture<org.apache.pulsar.client.api.Consumer<T>> createSegmentConsumerAsync(
            ActiveSegment segment) {
        PulsarClientImpl v4Client = client.v4Client();
        // Clone so per-segment consumers inherit every builder knob the user set
        // (ackTimeout, readCompacted, encryption, ...).
        var segConf = consumerConf.clone();
        segConf.getTopicNames().clear();
        segConf.setTopicsPattern(null);
        // Legacy segments wrap an externally managed persistent:// topic; regular ones use the
        // computed segment:// URI. attachTopicName() collapses both into the right URI.
        segConf.getTopicNames().add(segment.attachTopicName());
        List<HashRange> ownedBucketRanges = segment.ownedBucketRanges();
        if (ownedBucketRanges.isEmpty()) {
            // Single-bucket segment: this consumer owns the whole segment exclusively (pre-PIP-486).
            segConf.setSubscriptionType(SubscriptionType.Exclusive);
        } else {
            // PIP-486: this consumer owns a subset of the segment's entry-buckets. Subscribe Key_Shared
            // STICKY declaring exactly those bucket hash-ranges, so the broker dispatches each entry to
            // the consumer owning its bucket; other owners of the same segment share the subscription
            // with disjoint ranges.
            List<Range> ranges = new ArrayList<>(ownedBucketRanges.size());
            for (HashRange r : ownedBucketRanges) {
                ranges.add(Range.of(r.start(), r.end()));
            }
            segConf.setSubscriptionType(SubscriptionType.Key_Shared);
            segConf.setKeySharedPolicy(KeySharedPolicy.stickyHashRange().ranges(ranges));
            // Route whole entries by their producer-stamped entry-bucket range on this subscription
            // (the gate that keeps plain Key_Shared subscriptions dispatching by key).
            segConf.setEntryBucketDispatch(true);
        }
        // Only legacy segments wrap a persistent:// topic that the regular-to-scalable
        // migration pre-check inspects, so mark just those connections as V5-managed —
        // connections to real segment:// topics are never examined.
        if (segment.isLegacy()) {
            segConf.getProperties().put(
                    ScalableTopicConstants.V5_MANAGED_METADATA_KEY,
                    ScalableTopicConstants.V5_MANAGED_METADATA_VALUE);
        }
        if (consumerConf.getConsumerName() != null) {
            segConf.setConsumerName(consumerConf.getConsumerName() + "-seg-" + segment.segmentId());
        }
        return v4Client.subscribeSegmentAsync(segConf, v4Schema);
    }

    /**
     * Starts the segment's receive loop, or defers it until the initial subscribe completes. Until then the
     * application has no consumer to ack with, so a message handed out early could never be acked: an
     * initial-subscribe retry that releases the segment would wait forever for its drain.
     */
    private void startReceiveLoopWhenDelivering(org.apache.pulsar.client.api.Consumer<T> v4Consumer,
                                                SegmentAttachment<T> attachment) {
        synchronized (deferredReceiveLoops) {
            if (!deliveryStarted) {
                deferredReceiveLoops.add(() -> startReceiveLoop(v4Consumer, attachment));
                return;
            }
        }
        startReceiveLoop(v4Consumer, attachment);
    }

    /**
     * Starts the receive loops deferred during the initial subscribe. A loop whose segment was released in the
     * meantime finds its attachment retired, and stops.
     */
    private void startDelivery() {
        if (closed) {
            return;
        }
        List<Runnable> loops;
        synchronized (deferredReceiveLoops) {
            deliveryStarted = true;
            loops = new ArrayList<>(deferredReceiveLoops);
            deferredReceiveLoops.clear();
        }
        loops.forEach(Runnable::run);
    }

    /**
     * Async receive loop for a single segment consumer. Each received message:
     * 1. Updates {@link #latestDelivered} for this segment
     * 2. Snapshots the current position vector across all segments
     * 3. Wraps the message with a {@link MessageIdV5} carrying that vector
     * 4. Enqueues the wrapped message for the application to receive
     *
     * <p>These steps run under {@link #deliveryLock}, so that a message's vector covers only the messages enqueued
     * before it, and itself. Waking receivers and re-arming the loop happen after releasing it.
     *
     * <p>The loop belongs to one attachment, and ends with it: a message that it receives after a release has started
     * is discarded. It stays unacked and redelivers, in order, to the segment's next owner.
     */
    private void startReceiveLoop(org.apache.pulsar.client.api.Consumer<T> v4Consumer,
                                  SegmentAttachment<T> attachment) {
        if (attachment.state != SegmentAttachment.State.OPEN) {
            return;
        }
        long segmentId = attachment.segmentId;
        v4Consumer.receiveAsync().thenAccept(v4Msg -> {
            org.apache.pulsar.client.api.MessageId v4MsgId = v4Msg.getMessageId();
            boolean enqueued;
            synchronized (deliveryLock) {
                if (attachment.state != SegmentAttachment.State.OPEN) {
                    return;
                }
                Runnable openHook = afterOpenCheckHook;
                if (openHook != null) {
                    openHook.run();
                }
                latestDelivered.put(segmentId, attachment.recordDelivery(v4MsgId));

                // Snapshot the position vector (all segments, including this one).
                Map<Long, SegmentPosition> positionVector = Map.copyOf(latestDelivered);

                // Create the V5 message with the position vector embedded in the ID
                var message = new MessageV5<>(v4Msg, MessageIdV5.delivered(v4MsgId, segmentId, positionVector));
                var hook = beforeEnqueueHook;
                if (hook != null) {
                    hook.accept(message);
                }
                enqueued = messageSink.enqueueToBuffer(message);
            }
            // A sink that is closed drops the message: the loop then stops when it finds this consumer closed.
            CompletableFuture<Void> ready = enqueued ? messageSink.afterEnqueue()
                    : CompletableFuture.completedFuture(null);
            // Re-arm only once the sink has room, so a slow consumer pauses this segment's
            // receive loop (and the v4 flow-control permits) instead of buffering unboundedly.
            ready.thenRun(() -> {
                // Stops here if the segment is being released (PIP-486), so that the messages
                // already handed to the application can drain before the close.
                if (!closed) {
                    startReceiveLoop(v4Consumer, attachment);
                }
            });
        }).exceptionally(ex -> {
            Throwable cause = ex instanceof java.util.concurrent.CompletionException ce
                    && ce.getCause() != null ? ce.getCause() : ex;
            if (closed
                    || cause instanceof org.apache.pulsar.client.api.PulsarClientException
                            .AlreadyClosedException) {
                // The whole consumer is shutting down or the v4 consumer was closed
                // externally; stop the receive loop without touching the map.
                return null;
            }
            if (cause instanceof org.apache.pulsar.client.api.PulsarClientException
                    .TopicTerminatedException) {
                // Segment fully drained server-side. Drop it from the map and close the
                // v4 consumer; pending acks from this point on are no-ops (cursor is at
                // the end and the entry is gone).
                log.info().attr("segmentId", segmentId)
                        .log("Sealed segment drained, closing v4 consumer");
                retire(attachment);
                attachment.closeConsumer();
                return null;
            }
            log.warn().attr("segmentId", segmentId)
                    .exception(ex).log("Error receiving from segment, retrying");
            startReceiveLoop(v4Consumer, attachment);
            return null;
        });
    }
}
