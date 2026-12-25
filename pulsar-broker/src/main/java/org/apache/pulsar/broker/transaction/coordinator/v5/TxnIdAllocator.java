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
package org.apache.pulsar.broker.transaction.coordinator.v5;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStoreException;

/**
 * Hands out the transaction ids ({@code leastSigBits}) of one coordinator partition from memory. It reserves them in
 * the metadata store in blocks of {@link #BLOCK_SIZE}, so that not every transaction has to update the partition's
 * counter.
 *
 * <p>Ids are never reused, because each block comes from its own conditional update of the counter. The rest of a
 * block is lost when the broker stops or the partition moves, and each reservation with an unclear outcome can lose a
 * block. One allocator assigns its ids in ascending order, in the order of the requests, but a later request can
 * complete before an earlier one. Another broker's block can have higher or lower ids.
 *
 * <p>One reservation runs at a time, and requests wait for it when no ids are left. A reservation ends exactly once:
 * with its block, a failure, its time limit, or {@link #reset}. What the store answers after that is ignored.
 *
 * <p>The time limit holds per reservation. If more than {@link #BLOCK_SIZE} requests wait, some of them wait for
 * several reservations.
 *
 * <p>The store is never called, and no future is completed, while the lock of this object is held. The waiting requests
 * are completed one after the other, so what is chained to a request must not block. The coordinator only chains the
 * asynchronous creation of the transaction's header.
 */
class TxnIdAllocator {

    static final int BLOCK_SIZE = 1000;

    private static final class Reservation {
        /** Ends the reservation at its time limit. The store's own future is never completed from here. */
        private final CompletableFuture<Void> timeLimit = new CompletableFuture<>();
        private boolean attemptDue = true;
    }

    private final Supplier<CompletableFuture<Long>> reserveBlock;
    private final Duration reservationTimeout;

    private final Queue<CompletableFuture<Long>> waiting = new ArrayDeque<>();
    private long nextId;
    /** The end of the block, exclusive. */
    private long endId;
    /** The running reservation, or {@code null}. */
    private Reservation reservation;
    private boolean draining;
    private Throwable closedCause;

    /**
     * @param reserveBlock makes one attempt to reserve {@link #BLOCK_SIZE} ids and returns the first one. It fails
     *                     with {@link MetadataStoreException.BadVersionException} if another update of the counter
     *                     came first, and is then called again
     * @param reservationTimeout the time limit of a reservation, including its repeated attempts
     */
    TxnIdAllocator(Supplier<CompletableFuture<Long>> reserveBlock, Duration reservationTimeout) {
        this.reserveBlock = reserveBlock;
        this.reservationTimeout = reservationTimeout;
    }

    CompletableFuture<Long> nextId() {
        CompletableFuture<Long> request = new CompletableFuture<>();
        synchronized (this) {
            if (closedCause != null) {
                return FutureUtil.failedFuture(closedCause);
            }
            if (waiting.isEmpty() && nextId < endId) {
                return CompletableFuture.completedFuture(nextId++);
            }
            waiting.add(request);
        }
        drain();
        return request;
    }

    /**
     * Drop the rest of the block, and end the running reservation and the waiting requests with {@code cause}. Later
     * requests reserve a new block. The requests fail on another thread, so that the caller can hold locks.
     */
    void reset(Throwable cause) {
        reset(cause, false);
    }

    /** Like {@link #reset(Throwable)}, and later requests fail with {@code cause} too. */
    void close(Throwable cause) {
        reset(cause, true);
    }

    private void reset(Throwable cause, boolean close) {
        Reservation ended;
        List<CompletableFuture<Long>> failed;
        synchronized (this) {
            if (close) {
                closedCause = cause;
            }
            nextId = 0;
            endId = 0;
            ended = reservation;
            reservation = null;
            failed = takeWaiting();
        }
        if (ended != null) {
            ended.timeLimit.complete(null);
        }
        failAsync(failed, cause);
    }

    /**
     * Serve the waiting requests and make the attempts to reserve blocks. Only one thread does it at a time. It's a
     * loop, so that a store that answers at once doesn't lead to a recursion.
     */
    private void drain() {
        while (true) {
            CompletableFuture<Long> request = null;
            long id = 0;
            Reservation started = null;
            Reservation attempted = null;
            synchronized (this) {
                if (draining) {
                    return;
                }
                if (!waiting.isEmpty() && nextId < endId) {
                    request = waiting.remove();
                    id = nextId++;
                } else if (!waiting.isEmpty() && reservation == null) {
                    reservation = new Reservation();
                    started = reservation;
                }
                if (reservation != null && reservation.attemptDue) {
                    reservation.attemptDue = false;
                    attempted = reservation;
                }
                if (request == null && attempted == null) {
                    return;
                }
                draining = true;
            }
            if (request != null) {
                request.complete(id);
            }
            if (started != null) {
                startTimeLimit(started);
            }
            if (attempted != null) {
                Reservation current = attempted;
                FutureUtil.supplySafely(reserveBlock)
                        .whenComplete((firstId, error) -> attemptCompleted(current, firstId, error));
            }
            synchronized (this) {
                draining = false;
            }
        }
    }

    private void startTimeLimit(Reservation started) {
        // The timer of orTimeout belongs to the JDK, so closing the coordinator doesn't stop it
        started.timeLimit.orTimeout(reservationTimeout.toMillis(), TimeUnit.MILLISECONDS)
                .exceptionally(error -> {
                    MetadataStoreException timeout = new MetadataStoreException(
                            "Reserving transaction ids didn't complete within " + reservationTimeout);
                    failAsync(endWithFailure(started), timeout);
                    return null;
                });
    }

    private void attemptCompleted(Reservation attempted, Long firstId, Throwable error) {
        Throwable cause = FutureUtil.unwrapCompletionException(error);
        if (error == null) {
            synchronized (this) {
                if (reservation != attempted) {
                    return;
                }
                nextId = firstId;
                endId = firstId + BLOCK_SIZE;
                reservation = null;
            }
            attempted.timeLimit.complete(null);
        } else if (cause instanceof MetadataStoreException.BadVersionException) {
            synchronized (this) {
                if (reservation != attempted) {
                    return;
                }
                attempted.attemptDue = true;
            }
        } else {
            List<CompletableFuture<Long>> failed = endWithFailure(attempted);
            attempted.timeLimit.complete(null);
            failed.forEach(request -> request.completeExceptionally(cause));
        }
        drain();
    }

    /** End the reservation, if it still runs, and return the requests that fail with it. */
    private synchronized List<CompletableFuture<Long>> endWithFailure(Reservation ended) {
        if (reservation != ended) {
            return Collections.emptyList();
        }
        reservation = null;
        return takeWaiting();
    }

    private List<CompletableFuture<Long>> takeWaiting() {
        List<CompletableFuture<Long>> requests = new ArrayList<>(waiting);
        waiting.clear();
        return requests;
    }

    private static void failAsync(List<CompletableFuture<Long>> requests, Throwable cause) {
        if (!requests.isEmpty()) {
            CompletableFuture.runAsync(() -> requests.forEach(request -> request.completeExceptionally(cause)));
        }
    }
}
