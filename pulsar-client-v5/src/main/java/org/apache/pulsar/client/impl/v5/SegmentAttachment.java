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
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * One attachment of a {@link ScalableStreamConsumer} to a segment: the segment's v4 consumer, from its subscribe to its
 * close, and what has been delivered and acknowledged through it.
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

    /** The number of messages delivered, and the latest one. Written while holding the delivery lock. */
    private volatile long deliveredCount;
    private volatile MessageId lastDelivered;

    /**
     * PIP-486: for bucket-shared segments — Key_Shared under the hood, where cumulative acks are not
     * permitted — the ids delivered to this consumer and not yet acked, in delivery order. A cumulative
     * ack is translated into individually acking every tracked id that was delivered up to the point where
     * the vector was captured. Null for whole-segment (Exclusive) consumers, which ack cumulatively.
     */
    private final ConcurrentLinkedQueue<Delivery> unacked;

    private record Delivery(long sequence, MessageId messageId) {

        boolean isCoveredBy(SegmentPosition position) {
            // A restored id doesn't know the order of delivery: all that is left is to compare the positions.
            return position.attachment() != null ? sequence <= position.sequence()
                    : messageId.compareTo(position.messageId()) <= 0;
        }
    }

    /**
     * PIP-486: for whole-segment (Exclusive) consumers, the highest position the application has
     * cumulatively acked — the release drain barrier for segments without individual-ack tracking.
     */
    private MessageId lastCumulativeAcked;

    /**
     * The highest position known to be cumulatively acked at the broker — a plain
     * ack that completed at the v4 consumer, or a transactional ack whose transaction has
     * committed — tagged with the delivery generation it belongs to. Only this decides whether a
     * later ack is redundant: a transactional ack may still abort and a failed ack never reached
     * the broker, so neither advances it until the commit is confirmed, and retrying the same
     * position afterwards still goes through. A backwards delivery (the broker redelivering after
     * a reconnect, seek or nack) bumps the generation, and a completion that captured an older one
     * is rejected rather than resurrecting a position the broker may never have received.
     * {@link #lastCumulativeAcked} keeps recording every attempt, which is what the PIP-486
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
    private final ConcurrentHashMap<TxnID, PendingTransactionalAck> pendingTransactionalAcks =
            new ConcurrentHashMap<>();

    private record PendingTransactionalAck(Transaction txn, MessageId position) {
    }

    /**
     * PIP-486: the broker acks issued while draining. The release barrier
     * waits for these to settle, so the consumer is not closed while its acks are still in
     * flight (a close racing an unapplied ack would redeliver messages the application already
     * processed). Settling, not succeeding: a failed ack resolves to redelivery, which is the
     * correct at-least-once outcome and must not wedge the release.
     */
    private final ConcurrentLinkedQueue<CompletableFuture<?>> pendingDrainAcks = new ConcurrentLinkedQueue<>();

    /**
     * Guards the state of the cumulative acks, and serializes transactional-ack dedup decisions against watermark
     * advances (plain-ack completions and transaction-commit promotions), so an ack is never issued for a position
     * a just-completed ack or just-committed transaction already covered.
     */
    private final Object cumulativeAckLock = new Object();

    SegmentAttachment(Owner owner, long segmentId, List<HashRange> bucketRanges) {
        this.token = new Token(owner, !bucketRanges.isEmpty());
        this.segmentId = segmentId;
        this.bucketRanges = bucketRanges;
        this.unacked = bucketRanges.isEmpty() ? null : new ConcurrentLinkedQueue<>();
    }

    /**
     * Record a message about to be handed to the application. Called with the consumer's delivery lock held.
     *
     * @return the position to record in the vectors from this message on
     */
    SegmentPosition recordDelivery(MessageId messageId) {
        if (lastDelivered != null && lastDelivered.compareTo(messageId) >= 0) {
            // Delivery went backwards: the broker is redelivering (reconnect, seek, nack).
            // Acks issued before it may never have reached the broker, so forget what this
            // segment has covered and let the application's re-acks through.
            resetAckWatermark();
        }
        lastDelivered = messageId;
        long sequence = deliveredCount + 1;
        deliveredCount = sequence;
        if (unacked != null) {
            unacked.add(new Delivery(sequence, messageId));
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
        if (unacked != null) {
            ackTrackedUpTo(position, txn);
        } else if (txn != null) {
            ackCumulativelyInTransaction(position.messageId(), txn);
        } else {
            ackCumulatively(position.messageId(), afterPlainAckIssuedHook);
        }
    }

    private void ackCumulatively(MessageId position, Runnable afterIssuedHook) {
        long generation;
        synchronized (cumulativeAckLock) {
            // The vector names every segment on every message, so all but the message's own
            // segment usually repeat a position an earlier ack already covered. Skip those
            // rather than issuing one v4 cumulative ack per segment per message.
            if (cumulativeAckWatermark.covers(position)) {
                return;
            }
            generation = cumulativeAckWatermark.generation();
            recordCumulativeAck(position);
        }
        CompletableFuture<Void> ack = consumer.thenCompose(c -> c.acknowledgeCumulativeAsync(position));
        if (afterIssuedHook != null) {
            afterIssuedHook.run();
        }
        ack.thenRun(() -> advanceAckWatermark(generation, position));
        trackDrainAck(ack);
    }

    private void ackTrackedUpTo(SegmentPosition position, Transaction txn) {
        // Concurrent acks may race on an id; individually re-acking an already-acked id is a harmless no-op.
        List<MessageId> toAck = new ArrayList<>();
        for (var it = unacked.iterator(); it.hasNext();) {
            var delivery = it.next();
            if (delivery.isCoveredBy(position)) {
                it.remove();
                toAck.add(delivery.messageId());
            } else if (position.attachment() != null) {
                break;
            }
        }
        if (toAck.isEmpty()) {
            return;
        }
        trackDrainAck(consumer.thenCompose(c -> {
            if (txn == null) {
                return c.acknowledgeAsync(toAck);
            }
            List<CompletableFuture<Void>> acks = new ArrayList<>(toAck.size());
            for (var msgId : toAck) {
                acks.add(c.acknowledgeAsync(msgId, txn));
            }
            return FutureUtil.waitForAll(acks);
        }));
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
    private void ackCumulativelyInTransaction(MessageId position, Transaction txn) {
        synchronized (cumulativeAckLock) {
            if (cumulativeAckWatermark.covers(position)) {
                return;
            }
            long generation = cumulativeAckWatermark.generation();
            // Entries of terminal transactions are dead weight: a committed one's position was
            // promoted into the watermark by its commit action, an aborted one's must not dedup
            // anything. Prune them here so the map only ever holds open transactions.
            pendingTransactionalAcks.values().removeIf(pending -> isTerminal(pending.txn().getState()));
            var pending = pendingTransactionalAcks.get(txn.getTxnID());
            if (pending != null && pending.position().compareTo(position) >= 0) {
                return;
            }
            pendingTransactionalAcks.put(txn.getTxnID(), new PendingTransactionalAck(txn, position));
            recordCumulativeAck(position);
            // Register the commit promotion before issuing the ack, so commit cannot overtake
            // the registration. The promotion additionally requires the ack itself to have
            // completed successfully: if the segment consumer never became ready the ack was
            // never registered as a transaction operation, commit can still succeed, and the
            // position must not be recorded as acked.
            var ackFutureRef = new AtomicReference<CompletableFuture<Void>>();
            if (txn instanceof TransactionImpl txnImpl) {
                txnImpl.registerCommitAction(() -> {
                    pendingTransactionalAcks.remove(txn.getTxnID());
                    var ackFuture = ackFutureRef.get();
                    if (ackFuture != null && ackFuture.isDone()
                            && !ackFuture.isCompletedExceptionally() && !ackFuture.isCancelled()) {
                        advanceAckWatermark(generation, position);
                    }
                });
            }
            CompletableFuture<Void> ack = consumer.thenCompose(c -> c.acknowledgeCumulativeAsync(position, txn));
            ackFutureRef.set(ack);
            trackDrainAck(ack);
        }
    }

    private static boolean isTerminal(Transaction.State state) {
        return state == Transaction.State.COMMITTED
                || state == Transaction.State.ABORTED
                || state == Transaction.State.ERROR
                || state == Transaction.State.TIME_OUT;
    }

    /** Guarded by {@link #cumulativeAckLock}. */
    private void recordCumulativeAck(MessageId position) {
        if (lastCumulativeAcked == null || lastCumulativeAcked.compareTo(position) < 0) {
            lastCumulativeAcked = position;
        }
    }

    /**
     * A cumulative ack is now durable at the broker (a plain ack completed, or a transactional
     * ack's transaction committed): record its position for the deduplication, unless the
     * segment's delivery restarted since the ack was issued — the broker may never have received
     * it, so the application's re-ack must go through.
     */
    private void advanceAckWatermark(long issuedIn, MessageId position) {
        synchronized (cumulativeAckLock) {
            if (cumulativeAckWatermark.generation() == issuedIn && !cumulativeAckWatermark.covers(position)) {
                cumulativeAckWatermark = new AckWatermark(issuedIn, position);
            }
        }
    }

    /**
     * Forget what plain acks have covered and start a new delivery generation, so
     * completions of acks issued before this point can no longer count.
     */
    private void resetAckWatermark() {
        synchronized (cumulativeAckLock) {
            cumulativeAckWatermark = new AckWatermark(cumulativeAckWatermark.generation() + 1, null);
        }
    }

    private void trackDrainAck(CompletableFuture<?> ackFuture) {
        if (state == State.DRAINING) {
            pendingDrainAcks.add(ackFuture.exceptionally(ex -> null));
        }
    }

    /**
     * Whether everything handed to the application has been acked:
     * bucket-shared segments track individual ids; whole (Exclusive) segments compare the
     * cumulative-ack high-water mark against the latest delivered position. Additionally, every
     * broker ack issued during the drain must have settled, so the close cannot overtake an ack
     * still in flight.
     */
    boolean isDrained() {
        for (var ack : pendingDrainAcks) {
            if (!ack.isDone()) {
                return false;
            }
        }
        if (unacked != null) {
            return unacked.isEmpty();
        }
        MessageId latestDelivered = lastDelivered;
        if (latestDelivered == null) {
            return true; // nothing was ever handed to the application
        }
        synchronized (cumulativeAckLock) {
            return lastCumulativeAcked != null && lastCumulativeAcked.compareTo(latestDelivered) >= 0;
        }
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
