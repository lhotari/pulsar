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

import io.github.merlimat.slog.Logger;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import org.apache.pulsar.client.api.PulsarClientException.TransactionHasOperationFailedException;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.async.AsyncTransaction;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * V5 {@link Transaction} that wraps a v4 {@code org.apache.pulsar.client.api.transaction.Transaction}.
 * Per-message and per-ack hand-off uses the underlying v4 instance via {@link #unwrap}.
 *
 * <p>The v4 transaction learns of a message when it is handed to a segment's producer. Until then, the message can
 * wait in the V5 producer, for the segment's producer to be created or for a new layout. So this class counts the
 * sends itself, from the call on, and a commit waits for them before it goes to the v4 transaction. That one stays
 * open in the meantime, as it wouldn't take these messages otherwise, and its timeout keeps running.
 *
 * <p>An ack is counted while it is handed to the segment's consumer, which registers it with the v4 transaction. One
 * that can't be handed over makes the commit fail: the message would be delivered again, although the transaction
 * that processed it was committed.
 */
final class TransactionV5 implements Transaction {

    private static final Logger LOG = Logger.get(TransactionV5.class);

    private final TransactionImpl v4Transaction;
    private final AsyncTransaction asyncView;

    /**
     * Guards the fields below, and with them the decision which of a send, an ack, a commit and an abort comes
     * first. Not
     * held while calling the v4 transaction or completing a future.
     */
    private final Object lock = new Object();
    /** The sends of this transaction that have no result yet, and the acks that are being issued. */
    private int pendingOperations;
    /** The acks among them. */
    private int pendingAcks;
    /** Set when a send failed or an ack couldn't be issued: the transaction can only be aborted. */
    private boolean operationFailed;
    /** Set by the first commit or abort of an open transaction; no send or ack is taken after that. */
    private boolean committing;
    private boolean aborting;
    /** Set once a commit has decided whether to commit or to abort the v4 transaction. */
    private boolean commitDecided;
    /** The last commit, which all callers share while it isn't done. A failed one can be followed by another. */
    private CompletableFuture<Void> commitAttempt;
    /** The last abort, shared as the last commit is. */
    private CompletableFuture<Void> abortAttempt;
    /** Completed when {@link #pendingOperations} gets to zero; set while a commit waits for that. */
    private CompletableFuture<Void> operationsSettled;
    /** Completed when {@link #pendingAcks} gets to zero; set while an abort waits for that. */
    private CompletableFuture<Void> acksIssued;

    /** The segment topics registered with the transaction, each before the first message is sent to it. */
    private final Map<String, CompletableFuture<Void>> registeredTopics = new ConcurrentHashMap<>();

    TransactionV5(TransactionImpl v4Transaction) {
        this.v4Transaction = v4Transaction;
        this.asyncView = new AsyncView();
    }

    @Override
    public void commit() throws PulsarClientException {
        try {
            commitAsync().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PulsarClientException("Commit interrupted", e);
        } catch (ExecutionException e) {
            throw V5ExceptionMappings.toV5Exception(e);
        }
    }

    @Override
    public void abort() throws PulsarClientException {
        try {
            abortAsync().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PulsarClientException("Abort interrupted", e);
        } catch (ExecutionException e) {
            throw V5ExceptionMappings.toV5Exception(e);
        }
    }

    @Override
    public AsyncTransaction async() {
        return asyncView;
    }

    @Override
    public State state() {
        return switch (v4Transaction.getState()) {
            case OPEN -> {
                synchronized (lock) {
                    yield committing ? State.COMMITTING : aborting ? State.ABORTING : State.OPEN;
                }
            }
            case COMMITTING -> State.COMMITTING;
            case ABORTING -> State.ABORTING;
            case COMMITTED -> State.COMMITTED;
            case ABORTED -> State.ABORTED;
            case ERROR -> State.ERROR;
            case TIME_OUT -> State.TIMED_OUT;
        };
    }

    /**
     * Add a send, which a later commit waits for. If this returns true, {@link #sendSettled} has to follow once.
     *
     * @return false if the transaction takes no more sends
     */
    boolean registerSend() {
        synchronized (lock) {
            if (committing || aborting || !isV4Open()) {
                return false;
            }
            pendingOperations++;
            return true;
        }
    }

    /** A send has its final result. If it failed, the transaction can only be aborted. */
    void sendSettled(boolean failed) {
        operationSettled(failed);
    }

    /**
     * Issue an ack, which the v4 transaction knows of when {@code issue} returns. If it can't be issued, a commit
     * fails, also one that waits already. Reported by the commit only, as the caller's ack has no result.
     *
     * @param issue passes the ack on; a future that has failed on return, or an exception, says that it couldn't
     */
    void acknowledge(Function<TransactionImpl, CompletableFuture<Void>> issue) {
        if (!registerAck()) {
            return;
        }
        Throwable failure = null;
        try {
            failure = FutureUtil.getException(issue.apply(v4Transaction)).orElse(null);
        } catch (Throwable t) {
            failure = t;
        }
        CompletableFuture<Void> issued = null;
        synchronized (lock) {
            if (--pendingAcks == 0) {
                issued = acksIssued;
                acksIssued = null;
            }
        }
        operationSettled(failure != null);
        if (issued != null) {
            issued.complete(null);
        }
        if (failure != null) {
            LOG.warn().attr("txnId", v4Transaction.getTxnID()).exceptionMessage(failure)
                    .log("Failed to acknowledge a message in a transaction, which can't be committed any more");
        }
    }

    /** Add an ack, which a later commit or abort waits for. */
    private boolean registerAck() {
        boolean failsCommit = false;
        synchronized (lock) {
            if (!commitDecided && !aborting && isV4Open()) {
                if (!committing) {
                    pendingOperations++;
                    pendingAcks++;
                    return true;
                }
                failsCommit = true;
                operationFailed = true;
            }
        }
        LOG.warn().attr("txnId", v4Transaction.getTxnID()).attr("state", state()).attr("failsCommit", failsCommit)
                .log("Ignored an acknowledgment in a transaction that isn't open any more");
        return false;
    }

    private void operationSettled(boolean failed) {
        CompletableFuture<Void> settled = null;
        synchronized (lock) {
            operationFailed |= failed;
            if (--pendingOperations == 0) {
                settled = operationsSettled;
                operationsSettled = null;
            }
        }
        if (settled != null) {
            settled.complete(null);
        }
    }

    /** The registration of a segment topic, which may have failed, or null if it isn't done. */
    CompletableFuture<Void> doneRegistration(String topic) {
        CompletableFuture<Void> registration = registeredTopics.get(topic);
        return registration != null && registration.isDone() ? registration : null;
    }

    /**
     * Register a segment topic with the transaction, once for all producers. Started in the common pool: the
     * coordinator client can block the calling thread, which may hold a producer's lock or be the one that has to
     * handle the coordinator's responses.
     *
     * <p>Fails for a regular topic. The coordinator of V5 transactions doesn't notify such a topic of a commit or an
     * abort, so a message that the topic took would never be delivered, nor would the ones behind it.
     */
    CompletableFuture<Void> registerTopic(String topic) {
        return registeredTopics.computeIfAbsent(topic, __ -> TopicName.get(topic).isSegment()
                ? CompletableFuture.supplyAsync(() -> v4Transaction.registerProducedTopic(topic))
                        .thenCompose(registration -> registration)
                : CompletableFuture.failedFuture(new PulsarClientException("Can't send a message to " + topic
                        + " in a transaction: it is not a scalable topic, which transactions of the V5 client need")));
    }

    /** The failure of an operation that this transaction doesn't take any more. */
    PulsarClientException notOpen() {
        return new PulsarClientException.TransactionConflictException(
                "Transaction " + v4Transaction.getTxnID() + " is not open: " + state());
    }

    /** Whether the application has aborted the transaction, which the v4 transaction may not know of yet. */
    boolean isAborting() {
        synchronized (lock) {
            return aborting;
        }
    }

    private boolean isV4Open() {
        return v4Transaction.getState() == org.apache.pulsar.client.api.transaction.Transaction.State.OPEN;
    }

    private CompletableFuture<Void> commitAsync() {
        CompletableFuture<Void> attempt;
        CompletableFuture<Void> operations = null;
        boolean started = false;
        synchronized (lock) {
            if (commitAttempt != null && !commitAttempt.isDone()) {
                attempt = commitAttempt;
            } else if (aborting) {
                attempt = null;
            } else {
                started = true;
                committing = true;
                attempt = new CompletableFuture<>();
                commitAttempt = attempt;
                if (pendingOperations > 0) {
                    operations = new CompletableFuture<>();
                    operationsSettled = operations;
                }
            }
        }
        if (attempt == null) {
            return CompletableFuture.failedFuture(notOpen());
        }
        if (started) {
            if (operations == null) {
                commitV4(attempt);
            } else {
                // The transaction can time out while a send waits without a timeout of its own. The v4 commit
                // fails then. Not on the thread that settles the last send, which can hold locks of a producer
                // and be the one that the coordinator client needs, nor on the timer. The common pool runs it even
                // if the client is closed meanwhile, whose own executors could drop it.
                CompletableFuture.anyOf(operations, v4Transaction.terminalState())
                        .whenCompleteAsync((__, ___) -> commitV4(attempt));
            }
        }
        // Each caller gets a future of its own, so that none can complete the shared one.
        return attempt.exceptionallyCompose(V5ExceptionMappings::failWithV5Exception);
    }

    private void commitV4(CompletableFuture<Void> attempt) {
        boolean failed;
        synchronized (lock) {
            commitDecided = true;
            failed = operationFailed;
        }
        if (failed) {
            // As the v4 commit does for the failures it knows of.
            v4Transaction.abort().whenComplete((__, ___) -> attempt.completeExceptionally(
                    new TransactionHasOperationFailedException()));
            return;
        }
        v4Transaction.commit().whenComplete((__, failure) -> {
            if (failure == null) {
                attempt.complete(null);
            } else {
                attempt.completeExceptionally(failure);
            }
        });
    }

    private CompletableFuture<Void> abortAsync() {
        CompletableFuture<Void> attempt;
        CompletableFuture<Void> acks = null;
        boolean started = false;
        synchronized (lock) {
            if (committing && isV4Open()) {
                // The v4 transaction doesn't know of the commit yet, and would take the abort.
                attempt = null;
            } else if (abortAttempt != null && !abortAttempt.isDone()) {
                attempt = abortAttempt;
            } else {
                started = true;
                attempt = new CompletableFuture<>();
                abortAttempt = attempt;
                if (!committing) {
                    aborting = true;
                    if (pendingAcks > 0) {
                        acks = new CompletableFuture<>();
                        acksIssued = acks;
                    }
                }
            }
        }
        if (attempt == null) {
            return CompletableFuture.failedFuture(notOpen());
        }
        if (started) {
            if (acks == null) {
                abortV4(attempt);
            } else {
                // The v4 transaction doesn't know of an ack that is being issued, which could get to the broker after
                // the abort. Issuing it can block, so the timeout of the transaction ends the wait, as for a commit.
                // Held sends aren't waited for: they can take long, and aren't handed over any more.
                CompletableFuture.anyOf(acks, v4Transaction.terminalState())
                        .whenCompleteAsync((__, ___) -> abortV4(attempt));
            }
        }
        return attempt.exceptionallyCompose(V5ExceptionMappings::failWithV5Exception);
    }

    private void abortV4(CompletableFuture<Void> attempt) {
        v4Transaction.abort().whenComplete((__, failure) -> {
            if (failure == null) {
                attempt.complete(null);
            } else {
                attempt.completeExceptionally(failure);
            }
        });
    }

    /**
     * Validate the type of a V5 handle. Returns null when the handle is null (no transaction context).
     */
    static TransactionV5 of(Transaction txn) {
        if (txn == null) {
            return null;
        }
        if (!(txn instanceof TransactionV5 v5)) {
            throw new IllegalArgumentException("Expected TransactionV5, got: " + txn.getClass());
        }
        return v5;
    }

    /** The v4 transaction of a V5 handle: see {@link #of}. */
    static org.apache.pulsar.client.api.transaction.Transaction unwrap(Transaction txn) {
        TransactionV5 v5 = of(txn);
        return v5 == null ? null : v5.v4Transaction;
    }

    private final class AsyncView implements AsyncTransaction {
        @Override
        public CompletableFuture<Void> commit() {
            return commitAsync();
        }

        @Override
        public CompletableFuture<Void> abort() {
            return abortAsync();
        }
    }
}
