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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException.TransactionConflictException;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * One attachment of a {@link ScalableStreamConsumer} to a segment: the segment's v4 consumer, from its subscribe to its
 * close, and what has been delivered and acknowledged through it.
 *
 * <p>The object's monitor guards the state of the acks. It may be taken while holding the consumer's delivery lock, but
 * not the other way around, and no ack is issued and no future completed while holding it.
 */
final class SegmentAttachment<T> {

    /** The stream consumer that attaches: one for a namespace's consumer and all its topics. */
    static final class Owner {
        final AtomicBoolean foreignPositionReported = new AtomicBoolean();
    }

    /**
     * Identifies an attachment in the position vectors, which outlive it. Carries no reference to a consumer, so that
     * message ids kept by the application don't keep consumers and undelivered messages in memory.
     */
    static final class Token {
        final Owner owner;
        /** Whether the attachment had only a part of the segment's messages. */
        final boolean shared;

        Token(Owner owner, boolean shared) {
            this.owner = owner;
            this.shared = shared;
        }
    }

    enum State {
        /** Delivering messages, or about to. */
        OPEN,
        /**
         * PIP-486: being released. Nothing more is delivered, while the application acks what it was handed. A message
         * received meanwhile stays unacked and is redelivered, in order, to the segment's next owner.
         */
        DRAINING,
        /** Done with the segment. Acks of what was delivered have no effect any more. */
        RETIRED
    }

    final long segmentId;
    final Token token;

    /**
     * Written while holding the consumer's delivery lock, under which it is also checked before a delivery: a delivery
     * is either complete when a release starts, and part of what the release waits for, or it doesn't happen.
     */
    volatile State state = State.OPEN;

    /**
     * PIP-486: the entry-bucket ranges subscribed with, so that a change in ownership (a consumer joined or left)
     * attaches the segment again with the new ranges. Empty if this consumer owns the whole segment.
     */
    final List<HashRange> bucketRanges;

    /** Completes with the segment's consumer once it is subscribed, before it delivers. */
    final CompletableFuture<Consumer<T>> consumer = new CompletableFuture<>();
    private CompletableFuture<Void> closeResult;

    /** The number of messages delivered, and the latest one. */
    private long deliveredCount;
    private MessageId lastDelivered;

    /**
     * PIP-486: for bucket-shared segments — Key_Shared under the hood, where cumulative acks are not
     * permitted — the deliveries that the application hasn't tried to ack, by sequence. A cumulative ack is
     * translated into individually acking each message delivered up to the point where the vector was captured.
     */
    private final TreeMap<Long, TrackedMessage> unattempted = new TreeMap<>();
    /** The deliveries whose ack has failed, which a later ack covers again. */
    private final TreeMap<Long, TrackedMessage> failed = new TreeMap<>();
    /** The messages of these deliveries, and of the acks in flight. */
    private final Map<MessageId, TrackedMessage> trackedMessages = new HashMap<>();

    /**
     * A message of a shared segment. Deliveries of the same message share it until its ack has settled: the broker
     * rejects a second ack in a transaction, which aborts the transaction. A message delivered after that needs an ack
     * of its own, since the broker redelivers it if the first one didn't reach it, or its transaction was aborted.
     */
    private static final class TrackedMessage {
        private final MessageId messageId;
        private boolean ackInFlight;
        /** Whether the deliveries that share this object need no ack any more. */
        private boolean settled;

        TrackedMessage(MessageId messageId) {
            this.messageId = messageId;
        }
    }

    /**
     * PIP-486: for whole-segment (Exclusive) consumers, how far in the order of delivery the application has
     * tried to ack — the release drain barrier for segments without individual-ack tracking. Counting deliveries
     * makes a redelivered message count again, although its position was acked before.
     */
    private long ackedSequence;
    /** The highest position acked with an id that doesn't know the order of delivery. */
    private MessageId ackedWithoutSequence;

    /**
     * The acks issued and not yet settled. The release waits for these, so that the consumer is not closed while its
     * acks are still in flight (a close racing an unapplied ack would redeliver messages the application already
     * processed). Settling, not succeeding: a failed ack resolves to redelivery, which is the correct at-least-once
     * outcome and must not wedge the release. An ack in a transaction settles without waiting for the transaction's
     * end. A plain ack settles once the v4 consumer has it, which sends it before closing, unless the
     * subscription is configured to wait for the broker's receipt.
     */
    private int acksInFlight;
    /** Set in one step with finding everything acked, so that no ack is issued on a consumer about to be closed. */
    private boolean acksClosed;

    /**
     * The highest position known to be cumulatively acked at the broker — a plain
     * ack that completed at the v4 consumer, or a transactional ack whose transaction has
     * committed — tagged with the delivery generation it belongs to. Only this decides whether a
     * later ack is redundant: a transactional ack may still abort and a failed ack never reached
     * the broker, so neither advances it until the commit is confirmed, and retrying the same
     * position afterwards still goes through. A backwards delivery (the broker redelivering after
     * a reconnect, seek or nack) bumps the generation, and a completion that captured an older one
     * is rejected rather than resurrecting a position the broker may never have received.
     * {@link #ackedSequence} keeps recording every attempt, which is what the PIP-486
     * release drain compares against.
     */
    private AckWatermark cumulativeAckWatermark = new AckWatermark(0, null);

    private record AckWatermark(long generation, MessageId position) {

        boolean covers(MessageId other) {
            return position != null && position.compareTo(other) >= 0;
        }
    }

    /**
     * The highest position each not-yet-terminal transaction has cumulatively acked.
     * The broker rejects a transactional cumulative ack at or below the subscription's
     * mark-delete position (and a repeat of a position the same transaction already acked), and
     * the failed operation then aborts the whole transaction at commit — so a transactional ack
     * must only be issued for a position that advances past both {@link #cumulativeAckWatermark}
     * and this transaction's own entry here. On commit the position is promoted into the
     * watermark; on abort it never is, and the entry is pruned lazily by the next transactional
     * ack on the segment once the transaction is terminal.
     */
    private final Map<TxnID, PendingTransactionalAck> pendingTransactionalAcks = new HashMap<>();

    private record PendingTransactionalAck(Transaction txn, MessageId position) {
    }

    /**
     * Held while a transactional cumulative ack is checked and issued, so that the v4 consumer gets them in the order
     * of their checks: the broker rejects a position below one that the same transaction has already acked, which
     * aborts the transaction. The v4 consumer can still send them in another order while the transaction is being
     * registered with the subscription. Taken before the monitor, never while holding it.
     */
    private final Object transactionalIssueLock = new Object();

    SegmentAttachment(Owner owner, long segmentId, List<HashRange> bucketRanges) {
        this.token = new Token(owner, !bucketRanges.isEmpty());
        this.segmentId = segmentId;
        this.bucketRanges = bucketRanges;
    }

    /**
     * Record a message about to be handed to the application. Called with the consumer's delivery lock held.
     *
     * @return the position to record in the vectors from this message on
     */
    synchronized SegmentPosition recordDelivery(MessageId messageId) {
        if (lastDelivered != null && lastDelivered.compareTo(messageId) >= 0) {
            // Delivery went backwards: the broker is redelivering (reconnect, seek, nack).
            // Acks issued before it may never have reached the broker, so forget what this
            // segment has covered and let the application's re-acks through.
            cumulativeAckWatermark = new AckWatermark(cumulativeAckWatermark.generation() + 1, null);
            ackedWithoutSequence = null;
        }
        lastDelivered = messageId;
        long sequence = ++deliveredCount;
        if (token.shared) {
            unattempted.put(sequence, trackedMessages.computeIfAbsent(messageId, TrackedMessage::new));
        } else if (ackedWithoutSequence != null && ackedWithoutSequence.compareTo(messageId) >= 0) {
            ackedSequence = sequence;
        }
        return new SegmentPosition(messageId, token, sequence);
    }

    /**
     * Ack up to the given position, unless it is another attachment's. Whole-segment (Exclusive) consumers ack
     * cumulatively. PIP-486 bucket-shared segments are Key_Shared underneath, where cumulative acks
     * are not permitted — the ack is translated into individually acking every delivered-but-unacked
     * id up to the position (exactly the messages this consumer received: its buckets' share).
     */
    void ackUpTo(SegmentPosition position, Transaction txn, Runnable afterPlainAckIssuedHook) {
        if (position.attachment() != null && position.attachment() != token) {
            // An earlier attachment delivered it. What was acked there needs no ack here, and what wasn't is
            // redelivered. In between, other consumers may have owned the segment, or a part of it.
            return;
        }
        if (token.shared) {
            ackTrackedUpTo(position, txn);
        } else if (txn != null) {
            ackCumulativelyInTransaction(position, txn);
        } else {
            ackCumulatively(position, afterPlainAckIssuedHook);
        }
    }

    private void ackCumulatively(SegmentPosition position, Runnable afterIssuedHook) {
        long generation;
        synchronized (this) {
            if (acksClosed) {
                return;
            }
            recordCumulativeAck(position);
            // The vector names every segment on every message, so all but the message's own
            // segment usually repeat a position an earlier ack already covered. Skip those
            // rather than issuing one v4 cumulative ack per segment per message.
            if (cumulativeAckWatermark.covers(position.messageId())) {
                return;
            }
            generation = cumulativeAckWatermark.generation();
            acksInFlight++;
        }
        CompletableFuture<Void> ack = consumer.thenCompose(c -> c.acknowledgeCumulativeAsync(position.messageId()));
        if (afterIssuedHook != null) {
            afterIssuedHook.run();
        }
        ack.whenComplete((__, ex) -> {
            synchronized (this) {
                if (ex == null) {
                    advanceAckWatermark(generation, position.messageId());
                }
                acksInFlight--;
            }
        });
    }

    private void ackTrackedUpTo(SegmentPosition position, Transaction txn) {
        TreeMap<Long, TrackedMessage> deliveries;
        synchronized (this) {
            if (acksClosed) {
                return;
            }
            deliveries = takeCovered(failed, position, takeCovered(unattempted, position, null));
            if (deliveries == null) {
                return;
            }
            acksInFlight++;
        }
        if (txn == null) {
            List<MessageId> messageIds = new ArrayList<>(deliveries.size());
            deliveries.values().forEach(message -> messageIds.add(message.messageId));
            consumer.thenCompose(c -> c.acknowledgeAsync(messageIds))
                    .whenComplete((__, ex) -> settle(deliveries, messageId -> ex != null));
            return;
        }
        Map<MessageId, CompletableFuture<Void>> acks = new HashMap<>();
        var issueFailure = new AtomicReference<RuntimeException>();
        consumer.thenCompose(c -> {
            for (TrackedMessage message : deliveries.values()) {
                try {
                    acks.put(message.messageId, c.acknowledgeAsync(message.messageId, txn));
                } catch (RuntimeException e) {
                    // The acks issued before it are still in flight.
                    issueFailure.set(e);
                    break;
                }
            }
            // Completes once all of them have settled, also if one has failed.
            return FutureUtil.waitForAll(acks.values());
        }).whenComplete((__, ex) -> settle(deliveries, messageId -> {
            var ack = acks.get(messageId);
            return ack == null || isRetryable(ack);
        }));
        throwIfNotIssued(issueFailure);
    }

    /**
     * Remove the deliveries that an ack of the position covers, and add those to {@code taken} whose message needs an
     * ack. The others are done with: an ack of the message is in flight or has settled. If the one in flight fails,
     * its own delivery is acked again. Called with the monitor held.
     */
    private static TreeMap<Long, TrackedMessage> takeCovered(TreeMap<Long, TrackedMessage> deliveries,
                                                             SegmentPosition position,
                                                             TreeMap<Long, TrackedMessage> taken) {
        // A restored id doesn't know the order of delivery: all that is left is to compare the positions.
        boolean bySequence = position.attachment() != null;
        var candidates = bySequence ? deliveries.headMap(position.sequence(), true) : deliveries;
        for (var it = candidates.entrySet().iterator(); it.hasNext();) {
            var delivery = it.next();
            long sequence = delivery.getKey();
            TrackedMessage message = delivery.getValue();
            if (!bySequence && message.messageId.compareTo(position.messageId()) > 0) {
                continue;
            }
            it.remove();
            if (!message.ackInFlight && !message.settled) {
                message.ackInFlight = true;
                if (taken == null) {
                    taken = new TreeMap<>();
                }
                taken.put(sequence, message);
            }
        }
        return taken;
    }

    /**
     * Whether to ack the message again after an ack in a transaction. Not after a conflict: the broker reports one
     * for a message that is acked, or in a transaction, whose abort redelivers it. It would reject the next ack too.
     */
    private static boolean isRetryable(CompletableFuture<Void> ack) {
        return FutureUtil.getException(ack)
                .map(ex -> !(FutureUtil.unwrapCompletionException(ex) instanceof TransactionConflictException))
                .orElse(false);
    }

    /** An ack that wasn't issued isn't known to the transaction, so the caller has to know that it is missing. */
    private static void throwIfNotIssued(AtomicReference<RuntimeException> issueFailure) {
        RuntimeException e = issueFailure.get();
        if (e != null) {
            throw e;
        }
    }

    private synchronized void settle(Map<Long, TrackedMessage> deliveries, Predicate<MessageId> needsAnotherAck) {
        deliveries.forEach((sequence, message) -> {
            message.ackInFlight = false;
            if (needsAnotherAck.test(message.messageId)) {
                failed.put(sequence, message);
            } else {
                message.settled = true;
                trackedMessages.remove(message.messageId);
            }
        });
        acksInFlight--;
    }

    /**
     * Transactional cumulative ack of one whole segment. Unlike a plain ack, issuing one for a
     * position the subscription has already acked — the idle segments/topics a position vector
     * repeats on every message — is not a harmless no-op: the broker rejects the pending ack and
     * the transaction aborts at commit. So issue only when the position advances past the
     * committed watermark and past what this same transaction has already acked, record it as
     * pending for the transaction, and promote it into the watermark only once the coordinator
     * confirms the commit. An abort (or timeout) never promotes it, so the position stays
     * ackable by a later transaction.
     */
    private void ackCumulativelyInTransaction(SegmentPosition position, Transaction txn) {
        MessageId messageId = position.messageId();
        CompletableFuture<Void> ack;
        var issueFailure = new AtomicReference<RuntimeException>();
        synchronized (transactionalIssueLock) {
            long generation;
            PendingTransactionalAck previous;
            synchronized (this) {
                if (acksClosed) {
                    return;
                }
                recordCumulativeAck(position);
                if (cumulativeAckWatermark.covers(messageId)) {
                    return;
                }
                generation = cumulativeAckWatermark.generation();
                // Entries of terminal transactions are dead weight: a committed one's position was
                // promoted into the watermark by its commit action, an aborted one's must not dedup
                // anything. Prune them here so the map only ever holds open transactions.
                pendingTransactionalAcks.values().removeIf(pending -> isTerminal(pending.txn().getState()));
                previous = pendingTransactionalAcks.get(txn.getTxnID());
                if (previous != null && previous.position().compareTo(messageId) >= 0) {
                    return;
                }
                pendingTransactionalAcks.put(txn.getTxnID(), new PendingTransactionalAck(txn, messageId));
                acksInFlight++;
            }
            // Register the commit promotion before issuing the ack, so commit cannot overtake
            // the registration. The promotion additionally requires the ack itself to have
            // completed successfully: if the segment consumer never became ready the ack was
            // never registered as a transaction operation, commit can still succeed, and the
            // position must not be recorded as acked. It belongs to this attachment, whenever the commit comes.
            var ackFutureRef = new AtomicReference<CompletableFuture<Void>>();
            if (txn instanceof TransactionImpl txnImpl) {
                txnImpl.registerCommitAction(() -> {
                    var ackFuture = ackFutureRef.get();
                    synchronized (this) {
                        pendingTransactionalAcks.remove(txn.getTxnID());
                        if (ackFuture != null && ackFuture.isDone() && !ackFuture.isCompletedExceptionally()) {
                            advanceAckWatermark(generation, messageId);
                        }
                    }
                });
            }
            // A message is only delivered once the consumer is there, so this registers the ack with the transaction
            // before returning, and before the application can commit.
            ack = consumer.thenCompose(c -> {
                try {
                    return c.acknowledgeCumulativeAsync(messageId, txn);
                } catch (RuntimeException e) {
                    issueFailure.set(e);
                    throw e;
                }
            });
            ackFutureRef.set(ack);
            if (issueFailure.get() != null) {
                synchronized (this) {
                    if (previous != null) {
                        pendingTransactionalAcks.put(txn.getTxnID(), previous);
                    } else {
                        pendingTransactionalAcks.remove(txn.getTxnID());
                    }
                }
            }
        }
        ack.whenComplete((__, ex) -> {
            synchronized (this) {
                acksInFlight--;
            }
        });
        throwIfNotIssued(issueFailure);
    }

    private static boolean isTerminal(Transaction.State state) {
        return state == Transaction.State.COMMITTED
                || state == Transaction.State.ABORTED
                || state == Transaction.State.ERROR
                || state == Transaction.State.TIME_OUT;
    }

    /** Record how far the application has tried to ack. Called with the monitor held. */
    private void recordCumulativeAck(SegmentPosition position) {
        if (position.attachment() != null) {
            ackedSequence = Math.max(ackedSequence, position.sequence());
            return;
        }
        MessageId messageId = position.messageId();
        if (ackedWithoutSequence == null || ackedWithoutSequence.compareTo(messageId) < 0) {
            ackedWithoutSequence = messageId;
        }
        if (lastDelivered != null && messageId.compareTo(lastDelivered) >= 0) {
            ackedSequence = deliveredCount;
        }
    }

    /**
     * A cumulative ack is now durable at the broker (a plain ack completed, or a transactional
     * ack's transaction committed): record its position for the deduplication, unless the
     * segment's delivery restarted since the ack was issued — the broker may never have received
     * it, so the application's re-ack must go through. Called with the monitor held.
     */
    private void advanceAckWatermark(long issuedIn, MessageId position) {
        if (cumulativeAckWatermark.generation() == issuedIn && !cumulativeAckWatermark.covers(position)) {
            cumulativeAckWatermark = new AckWatermark(issuedIn, position);
        }
    }

    /**
     * PIP-486: end the drain if the application has acked everything it was handed, and these acks have settled. No
     * ack is accepted from then on: what the application acks again is either acked or redelivered.
     *
     * @return whether the consumer can be closed
     */
    synchronized boolean closeAcksIfDrained() {
        if (acksInFlight == 0 && (token.shared ? unattempted.isEmpty() : ackedSequence == deliveredCount)) {
            acksClosed = true;
        }
        return acksClosed;
    }

    /** End this attachment. Called with the consumer's delivery lock held. */
    synchronized void retire() {
        state = State.RETIRED;
        acksClosed = true;
        pendingTransactionalAcks.clear();
        unattempted.clear();
        failed.clear();
        trackedMessages.clear();
    }

    /**
     * Close the segment's consumer, once it is subscribed if it is not yet. A release and the close of the stream
     * consumer can overlap: the consumer is closed once, and both wait for that.
     */
    CompletableFuture<Void> closeConsumer() {
        CompletableFuture<Void> result = new CompletableFuture<>();
        synchronized (this) {
            if (closeResult != null) {
                return closeResult;
            }
            closeResult = result;
        }
        consumer.handle((c, ex) -> c)
                .thenCompose(c -> c != null ? c.closeAsync() : CompletableFuture.completedFuture(null))
                .whenComplete((__, ex) -> {
                    if (ex != null) {
                        result.completeExceptionally(ex);
                    } else {
                        result.complete(null);
                    }
                });
        return result;
    }
}
