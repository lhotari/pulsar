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

import static org.apache.pulsar.broker.transaction.coordinator.v5.TxnIdAllocator.BLOCK_SIZE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.LongStream;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link TxnIdAllocator} with a counter whose answers the tests control.
 */
public class TxnIdAllocatorTest {

    private static final Duration NO_TIMEOUT = Duration.ofMinutes(10);

    /** The attempts to reserve a block that haven't been answered yet. */
    private final Queue<CompletableFuture<Long>> attempts = new ConcurrentLinkedQueue<>();

    private TxnIdAllocator allocator(Duration reservationTimeout) {
        attempts.clear();
        return new TxnIdAllocator(() -> {
            CompletableFuture<Long> attempt = new CompletableFuture<>();
            attempts.add(attempt);
            return attempt;
        }, reservationTimeout);
    }

    private static List<CompletableFuture<Long>> request(TxnIdAllocator allocator, int count) {
        List<CompletableFuture<Long>> requests = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            requests.add(allocator.nextId());
        }
        return requests;
    }

    private static List<Long> ids(List<CompletableFuture<Long>> requests) throws Exception {
        List<Long> ids = new ArrayList<>();
        for (CompletableFuture<Long> request : requests) {
            ids.add(request.get(10, TimeUnit.SECONDS));
        }
        return ids;
    }

    private static List<Long> range(long from, long count) {
        return LongStream.range(from, from + count).boxed().toList();
    }

    private static void assertFailsWith(CompletableFuture<?> request, Class<? extends Throwable> cause) {
        assertThatThrownBy(() -> request.get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(cause);
    }

    @Test
    public void requestsWaitForOneReservationAndAreServedInOrder() throws Exception {
        TxnIdAllocator allocator = allocator(NO_TIMEOUT);
        List<CompletableFuture<Long>> waiting = request(allocator, 10);
        assertThat(attempts).hasSize(1);
        assertThat(waiting).noneMatch(CompletableFuture::isDone);

        attempts.remove().complete(5000L);

        assertThat(ids(waiting)).isEqualTo(range(5000, 10));
        // The rest of the block comes from memory
        assertThat(ids(request(allocator, BLOCK_SIZE - 10))).isEqualTo(range(5010, BLOCK_SIZE - 10));
        assertThat(attempts).isEmpty();
        assertThat(allocator.nextId()).isNotDone();
        assertThat(attempts).hasSize(1);
    }

    @Test
    public void burstTakesSeveralBlocksOneAfterTheOther() throws Exception {
        TxnIdAllocator allocator = allocator(NO_TIMEOUT);
        List<CompletableFuture<Long>> waiting = request(allocator, 2 * BLOCK_SIZE + 1);
        List<Long> expected = new ArrayList<>();
        // Another broker took blocks in between
        for (long first : new long[] {0, 7000, 9000}) {
            assertThat(attempts).hasSize(1);
            attempts.remove().complete(first);
            expected.addAll(range(first, BLOCK_SIZE));
        }
        assertThat(attempts).isEmpty();
        assertThat(ids(waiting)).isEqualTo(expected.subList(0, waiting.size()));
    }

    /** Neither the blocks, nor conflicts, nor requests from callbacks may nest when the store answers at once. */
    @Test
    public void storeThatAnswersAtOnceDoesntLeadToRecursion() throws Exception {
        int conflicts = 50_000;
        AtomicInteger calls = new AtomicInteger();
        AtomicLong counter = new AtomicLong();
        CompletableFuture<Long> firstAnswer = new CompletableFuture<>();
        TxnIdAllocator allocator = new TxnIdAllocator(() -> {
            int call = calls.getAndIncrement();
            if (call == 0) {
                return firstAnswer;
            }
            return call <= conflicts
                    ? CompletableFuture.failedFuture(new MetadataStoreException.BadVersionException("conflict"))
                    : CompletableFuture.completedFuture(counter.getAndAdd(BLOCK_SIZE));
        }, NO_TIMEOUT);
        int count = 200 * BLOCK_SIZE;
        List<CompletableFuture<Long>> waiting = request(allocator, count);
        CompletableFuture<Long> fromCallback = waiting.get(0).thenCompose(id -> allocator.nextId());

        firstAnswer.completeExceptionally(new MetadataStoreException.BadVersionException("conflict"));

        assertThat(ids(waiting)).isEqualTo(range(0, count));
        assertThat(fromCallback.get(10, TimeUnit.SECONDS)).isEqualTo(count);
    }

    @Test
    public void failedReservationFailsTheWaitingRequestsOnly() throws Exception {
        TxnIdAllocator allocator = allocator(NO_TIMEOUT);
        List<CompletableFuture<Long>> waiting = request(allocator, 3);
        attempts.remove().completeExceptionally(new MetadataStoreException("write failed or its answer was lost"));
        waiting.forEach(request -> assertFailsWith(request, MetadataStoreException.class));
        assertThat(attempts).isEmpty();

        CompletableFuture<Long> next = allocator.nextId();
        attempts.remove().complete(1000L);
        assertThat(next.get(10, TimeUnit.SECONDS)).isEqualTo(1000L);
    }

    @Test
    public void reservationThatFailsBeforeItReachesTheStoreIsRepeatedByTheNextRequest() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        TxnIdAllocator allocator = new TxnIdAllocator(() -> {
            if (calls.getAndIncrement() == 0) {
                throw new IllegalStateException("not ready");
            }
            return CompletableFuture.completedFuture(0L);
        }, NO_TIMEOUT);
        assertFailsWith(allocator.nextId(), IllegalStateException.class);
        assertThat(allocator.nextId().get(10, TimeUnit.SECONDS)).isZero();
    }

    @Test
    public void lateAnswersAfterTheTimeLimitAreIgnored() throws Exception {
        TxnIdAllocator allocator = allocator(Duration.ofMillis(100));
        CompletableFuture<Long> timedOut = allocator.nextId();
        CompletableFuture<Long> lateBlock = attempts.remove();
        assertThatThrownBy(() -> timedOut.get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(MetadataStoreException.class).hasMessageContaining("didn't complete within");
        // The store's own future isn't completed by the time limit
        assertThat(lateBlock).isNotDone();

        // Late, while no reservation runs: the block isn't installed
        lateBlock.complete(0L);
        CompletableFuture<Long> timedOutToo = allocator.nextId();
        assertThat(timedOutToo).isNotDone();
        CompletableFuture<Long> lateConflict = attempts.remove();
        assertFailsWith(timedOutToo, MetadataStoreException.class);

        // Late conflict: no other attempt starts
        lateConflict.completeExceptionally(new MetadataStoreException.BadVersionException("conflict"));
        assertThat(attempts).isEmpty();
    }

    @Test
    public void lateAnswersDontEndTheNextReservation() throws Exception {
        TxnIdAllocator allocator = allocator(NO_TIMEOUT);
        for (boolean conflict : new boolean[] {false, true}) {
            allocator.nextId();
            CompletableFuture<Long> late = attempts.remove();
            allocator.reset(new IllegalStateException("reset"));
            CompletableFuture<Long> next = allocator.nextId();
            CompletableFuture<Long> attempt = attempts.remove();
            if (conflict) {
                late.completeExceptionally(new MetadataStoreException.BadVersionException("conflict"));
            } else {
                late.complete(0L);
            }
            assertThat(attempts).isEmpty();
            assertThat(next).isNotDone();
            attempt.complete(3000L);
            assertThat(next.get(10, TimeUnit.SECONDS)).isEqualTo(3000L);
            allocator.reset(new IllegalStateException("reset"));
        }
    }

    @Test
    public void timeLimitIncludesTheRepeatedAttempts() {
        TxnIdAllocator allocator = new TxnIdAllocator(() -> new CompletableFuture<Long>().orTimeout(10,
                TimeUnit.MILLISECONDS).exceptionallyCompose(ex -> CompletableFuture.failedFuture(
                        new MetadataStoreException.BadVersionException("conflict"))), Duration.ofMillis(200));
        assertThatThrownBy(() -> allocator.nextId().get(10, TimeUnit.SECONDS))
                .hasMessageContaining("didn't complete within");
    }

    @Test
    public void resetDropsTheBlockAndFailsTheWaitingRequestsOnAnotherThread() throws Exception {
        TxnIdAllocator allocator = allocator(NO_TIMEOUT);
        CompletableFuture<Long> first = allocator.nextId();
        attempts.remove().complete(0L);
        assertThat(first.get(10, TimeUnit.SECONDS)).isZero();

        allocator.reset(new IllegalStateException("reset"));
        CompletableFuture<Thread> failedOn = new CompletableFuture<>();
        CompletableFuture<Long> waiting = allocator.nextId();
        waiting.whenComplete((id, ex) -> failedOn.complete(Thread.currentThread()));
        assertThat(attempts).as("the block was dropped").hasSize(1);

        allocator.reset(new IllegalStateException("reset"));
        // Don't wait for the request itself first: a thread that waits for a future can run its callbacks
        assertThat(failedOn.get(10, TimeUnit.SECONDS)).isNotSameAs(Thread.currentThread());
        assertFailsWith(waiting, IllegalStateException.class);
    }

    @Test
    public void closeFailsWaitingAndLaterRequests() {
        TxnIdAllocator allocator = allocator(NO_TIMEOUT);
        CompletableFuture<Long> waiting = allocator.nextId();
        CompletableFuture<Long> late = attempts.remove();
        allocator.close(new IllegalStateException("closed"));
        assertFailsWith(waiting, IllegalStateException.class);
        late.complete(0L);
        assertFailsWith(allocator.nextId(), IllegalStateException.class);
        assertThat(attempts).isEmpty();
    }

    @Test
    public void concurrentRequestsGetDistinctIds() throws Exception {
        AtomicLong counter = new AtomicLong();
        TxnIdAllocator allocator = new TxnIdAllocator(
                () -> CompletableFuture.supplyAsync(() -> counter.getAndAdd(BLOCK_SIZE)), NO_TIMEOUT);
        int threads = 8;
        int perThread = 20_000;
        Set<Long> ids = ConcurrentHashMap.newKeySet();
        List<CompletableFuture<Void>> done = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            CompletableFuture<Void> thread = new CompletableFuture<>();
            done.add(thread);
            new Thread(() -> {
                List<CompletableFuture<Boolean>> requests = new ArrayList<>();
                for (int j = 0; j < perThread; j++) {
                    requests.add(allocator.nextId().thenApply(ids::add));
                }
                CompletableFuture.allOf(requests.toArray(CompletableFuture[]::new))
                        .whenComplete((ignored, ex) -> {
                            if (ex != null) {
                                thread.completeExceptionally(ex);
                            } else {
                                thread.complete(null);
                            }
                        });
            }, "txn-id-requests-" + i).start();
        }
        CompletableFuture.allOf(done.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
        // No id is missing either, since no reservation failed
        assertThat(ids).hasSize(threads * perThread);
        assertThat(counter.get()).isEqualTo(threads * perThread);
    }
}
