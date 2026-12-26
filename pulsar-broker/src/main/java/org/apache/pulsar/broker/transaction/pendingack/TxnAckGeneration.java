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
package org.apache.pulsar.broker.transaction.pendingack;

import java.time.Duration;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException.BadVersionException;
import org.apache.pulsar.broker.transaction.metadata.TxnOp;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * The generation that the records of a segment's individual transactional acks name, see {@link TxnOp#getGeneration()}.
 * It is an internal property of the subscription's cursor, stored before the first of these acks and deleted with the
 * cursor.
 *
 * <p>A reset of the cursor undoes the acks from before it, so it stores a new generation first. Until the cursor is
 * reset, the acks are still recorded with the one from before, or without any: a record names the new generation only
 * if its ack was accepted after the reset, and so its commit was also applied after it.
 */
public class TxnAckGeneration {

    /** The cursor's property with the generation. The properties of the subscription don't show it. */
    public static final String PROPERTY = ManagedCursor.CURSOR_INTERNAL_PROPERTY_PREFIX + "txn.ack.generation";
    private static final int MAX_WRITES = 5;

    private final ManagedCursor cursor;
    /** Null until it is needed, and after it couldn't be stored. Guarded by this. */
    private CompletableFuture<String> current;
    /** The resets in progress. Guarded by this. */
    private final Set<Reset> resets = new HashSet<>();
    /** The last one that a reset has stored since there are resets in progress. Guarded by this. */
    private String storedByResets;
    /**
     * Whether {@link #storedByResets} may not be the one that the cursor has, since a reset has ended without storing
     * one, or more than one was stored and the answers can come in another order. Guarded by this.
     */
    private boolean loadAfterResets;

    public TxnAckGeneration(ManagedCursor cursor) {
        this.cursor = cursor;
    }

    /**
     * @return the generation for the record of an ack once it is stored, or null if a reset is in progress and it isn't
     *         known whether the cursor had one before
     */
    public CompletableFuture<String> getOrCreate() {
        CompletableFuture<String> created;
        synchronized (this) {
            if (current != null) {
                return current;
            }
            if (!resets.isEmpty()) {
                return CompletableFuture.completedFuture(null);
            }
            created = new CompletableFuture<>();
            current = created;
        }
        FutureUtil.supplySafely(this::loadOrStore).whenComplete((generation, e) -> {
            if (e != null) {
                synchronized (this) {
                    // The next ack tries again
                    if (current == created) {
                        current = null;
                    }
                }
                created.completeExceptionally(e);
            } else {
                created.complete(generation);
            }
        });
        return created;
    }

    /**
     * Whether an ack from before the load still counts. From the start of a reset until its end none does, since it
     * isn't known on which side of the reset the cursor would get the ack.
     */
    public synchronized boolean isCurrent(String generation) {
        return generation != null && resets.isEmpty() && generation.equals(getStored());
    }

    /** Doesn't start the reset yet, see {@link Reset}. */
    public Reset newReset() {
        return new Reset();
    }

    /**
     * A reset of the cursor. Resets can overlap: the new generation is used once the last one has ended, because a
     * reset undoes all acks from before it, also those from after an earlier reset.
     */
    public final class Reset {
        /** Guarded by the generation. */
        private boolean stored;

        private Reset() {
        }

        /**
         * Has to be called before the cursor is reset, which must not be done if this fails. If the answer of the
         * metadata store was lost, the new generation can be stored in spite of the failure. The acks from before then
         * don't count after a reload, and their messages are delivered again.
         *
         * @param timeout for the metadata store to answer, since not all of them limit that themselves
         * @param applying where the acks from before the load are checked with {@link #isCurrent} and given to the
         *                 cursor. The reset waits for such a task that is running already.
         */
        public CompletableFuture<Void> start(Duration timeout, Executor applying) {
            CompletableFuture<String> previous;
            synchronized (TxnAckGeneration.this) {
                resets.add(this);
                previous = current != null ? current : CompletableFuture.completedFuture(null);
            }
            // Also if the cursor has none yet: a previous owner of the topic could still store the first one. The
            // cursor's reset alone wouldn't prevent that.
            // A first one that is still being stored must not lose against the new one: its ack would take that over.
            return previous.handle((__, e) -> null)
                    .thenRunAsync(() -> { }, applying)
                    .thenCompose(__ -> store(newGeneration(), this, MAX_WRITES))
                    .thenAccept(this::stored)
                    // On a future of its own, so that a late success still gets to stored()
                    .copy().orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS);
        }

        private void stored(String generation) {
            synchronized (TxnAckGeneration.this) {
                if (resets.contains(this)) {
                    stored = true;
                    loadAfterResets |= storedByResets != null;
                    storedByResets = generation;
                } else if (resets.isEmpty()) {
                    // After the timeout, so the acks may use the one from before
                    loadAgain();
                } else {
                    // After the timeout, and maybe also after the answer to a reset that is still in progress
                    loadAfterResets = true;
                }
            }
        }

        /**
         * Has to be called after the reset of the cursor, also if it failed: once the new generation is stored, records
         * with the old one don't count. Does nothing if the reset wasn't started.
         */
        public void end() {
            synchronized (TxnAckGeneration.this) {
                if (!resets.remove(this)) {
                    return;
                }
                loadAfterResets |= !stored;
                if (!resets.isEmpty()) {
                    return;
                }
                if (loadAfterResets) {
                    // It isn't known which one is stored
                    loadAgain();
                } else {
                    current = CompletableFuture.completedFuture(storedByResets);
                }
                loadAfterResets = false;
                storedByResets = null;
            }
        }
    }

    private synchronized void loadAgain() {
        // One that is still being stored stays: a later reset has to wait for it too
        if (current != null && current.isDone()) {
            current = null;
        }
    }

    private synchronized boolean isInProgress(Reset ofReset) {
        return resets.contains(ofReset);
    }

    public boolean isStored() {
        return getStored() != null;
    }

    private CompletableFuture<String> loadOrStore() {
        String stored = getStored();
        return stored != null ? CompletableFuture.completedFuture(stored) : store(newGeneration(), null, MAX_WRITES);
    }

    /**
     * The cursor's own writes use the same version, for example when it changes to a new ledger. The cursor has read
     * the present version when the write fails because of that.
     *
     * @param ofReset the reset for which a stored generation is replaced, or null to use a stored one instead
     */
    private CompletableFuture<String> store(String generation, Reset ofReset, int remainingWrites) {
        if (ofReset != null && !isInProgress(ofReset)) {
            // It must not replace the one of a later reset
            return FutureUtil.failedFuture(new IllegalStateException("The reset has failed with a timeout"));
        }
        return cursor.putCursorProperty(PROPERTY, generation).handle((__, e) -> {
            if (e == null) {
                return CompletableFuture.completedFuture(generation);
            }
            if (!(FutureUtil.unwrapCompletionException(e) instanceof BadVersionException) || remainingWrites <= 1) {
                return FutureUtil.<String>failedFuture(e);
            }
            String stored = getStored();
            return stored != null && ofReset == null ? CompletableFuture.completedFuture(stored)
                    : store(generation, ofReset, remainingWrites - 1);
        }).thenCompose(result -> result);
    }

    private String getStored() {
        Map<String, String> properties = cursor.getCursorProperties();
        return properties == null ? null : properties.get(PROPERTY);
    }

    private static String newGeneration() {
        return HexFormat.of().toHexDigits(ThreadLocalRandom.current().nextLong());
    }
}
