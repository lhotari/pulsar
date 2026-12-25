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
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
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
    /** Identifies the reset in progress, null if there is none. Guarded by this. */
    private Object reset;
    /** The one that the reset in progress has stored. Guarded by this. */
    private CompletableFuture<String> storedByReset;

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
            if (reset != null) {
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
     * Has to be called before the cursor is reset, which must not be done if this fails. If the answer of the metadata
     * store was lost, the new generation can be stored in spite of the failure. The acks from before then don't count
     * after a reload, and their messages are delivered again.
     *
     * @param timeout for the metadata store to answer, since not all of them limit that themselves
     */
    public CompletableFuture<Void> startReset(Duration timeout) {
        Object started = new Object();
        CompletableFuture<String> previous;
        synchronized (this) {
            reset = started;
            storedByReset = null;
            previous = current != null ? current : CompletableFuture.completedFuture(null);
        }
        // Also if the cursor has none yet: a previous owner of the topic could still store the first one. The cursor's
        // reset alone wouldn't prevent that.
        // A first one that is still being stored must not lose against the new one: its ack would take that over.
        return previous.handle((__, e) -> newGeneration())
                .thenCompose(generation -> store(generation, started, MAX_WRITES))
                .thenAccept(generation -> {
                    synchronized (this) {
                        if (reset == started) {
                            storedByReset = CompletableFuture.completedFuture(generation);
                        }
                    }
                }).orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    /**
     * Has to be called after the reset of the cursor, also if it failed: once the new generation is stored, records
     * with the old one don't count.
     */
    public synchronized void endReset() {
        if (reset == null) {
            return;
        }
        reset = null;
        if (storedByReset != null) {
            current = storedByReset;
        } else if (current != null && current.isDone()) {
            // It isn't known whether the new one is stored. One that is still being stored stays: a later reset has to
            // wait for it too.
            current = null;
        }
    }

    private synchronized boolean isInProgress(Object ofReset) {
        return reset == ofReset;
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
    private CompletableFuture<String> store(String generation, Object ofReset, int remainingWrites) {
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
