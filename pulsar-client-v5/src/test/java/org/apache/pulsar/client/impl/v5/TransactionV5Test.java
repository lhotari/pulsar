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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.CoordinatorNotFoundException;
import org.apache.pulsar.client.api.v5.PulsarClientException.TransactionConflictException;
import org.apache.pulsar.client.api.v5.Transaction.State;
import org.apache.pulsar.common.util.FutureUtil;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** How {@link TransactionV5} decides between sends, commits, aborts and the timeout of the transaction. */
public class TransactionV5Test {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @Test
    public void aCommitWaitsForThePendingSends() {
        var test = new TestTransaction();
        assertThat(test.txn.registerSend()).isTrue();
        assertThat(test.txn.registerSend()).isTrue();
        var commit = test.txn.async().commit();
        test.txn.sendSettled(false);
        assertThat(commit).isNotDone();
        assertThat(test.txn.state()).isEqualTo(State.COMMITTING);
        assertThat(test.txn.registerSend()).isFalse();
        verify(test.coordinator, never()).commitAsync(any());

        test.txn.sendSettled(false);
        assertThat(commit).succeedsWithin(TIMEOUT);
        assertThat(test.txn.state()).isEqualTo(State.COMMITTED);
        verify(test.coordinator).commitAsync(any());
    }

    @Test
    public void aCommitFailsAndAbortsIfASendFailed() {
        var test = new TestTransaction();
        test.txn.registerSend();
        test.txn.registerSend();
        var commit = test.txn.async().commit();
        test.txn.sendSettled(true);
        test.txn.sendSettled(false);
        assertConflict(commit);
        assertThat(test.txn.state()).isEqualTo(State.ABORTED);
        verify(test.coordinator, never()).commitAsync(any());
        assertConflict(test.txn.async().commit());
    }

    /** The coordinator can't be reached for the abort, so the application has to be able to abort again. */
    @Test
    public void anAbortCanFollowACommitWhoseAbortFailed() {
        var test = new TestTransaction();
        test.txn.registerSend();
        test.txn.sendSettled(true);
        test.abortResult = CompletableFuture.failedFuture(new CoordinatorNotFoundException("not found"));
        assertConflict(test.txn.async().commit());
        assertThat(test.txn.state()).isEqualTo(State.ABORTING);
        test.abortResult = CompletableFuture.completedFuture(null);
        assertThat(test.txn.async().abort()).succeedsWithin(TIMEOUT);
        assertThat(test.txn.state()).isEqualTo(State.ABORTED);
    }

    @Test
    public void theTimeoutOfTheTransactionEndsAWaitingCommit() {
        var test = new TestTransaction();
        test.txn.registerSend();
        var commit = test.txn.async().commit();
        test.timeOut();
        assertConflict(commit);
        assertThat(test.txn.state()).isEqualTo(State.TIMED_OUT);

        // The send ends later, and changes nothing.
        test.txn.sendSettled(false);
        assertThat(test.txn.state()).isEqualTo(State.TIMED_OUT);
        assertConflict(test.txn.async().commit());
        verify(test.coordinator, never()).commitAsync(any());
        verify(test.coordinator, never()).abortAsync(any());
    }

    @Test
    public void anAbortIsRejectedWhileACommitWaits() {
        var test = new TestTransaction();
        test.txn.registerSend();
        var commit = test.txn.async().commit();
        assertConflict(test.txn.async().abort());
        assertThatThrownBy(() -> test.txn.abort()).isInstanceOf(TransactionConflictException.class);
        verify(test.coordinator, never()).abortAsync(any());

        test.txn.sendSettled(false);
        assertThat(commit).succeedsWithin(TIMEOUT);
    }

    /** The timeout has to keep running after a rejected abort: nothing else ends a commit whose send never ends. */
    @Test
    public void aRejectedAbortDoesNotCancelTheTimeout() {
        var test = new TestTransaction();
        test.txn.registerSend();
        var commit = test.txn.async().commit();
        assertConflict(test.txn.async().abort());
        test.timeOut();
        assertConflict(commit);
    }

    @Test
    public void anAbortDoesNotWaitForSendsAndEndsTheTransaction() {
        var test = new TestTransaction();
        test.txn.registerSend();
        assertThat(test.txn.async().abort()).succeedsWithin(TIMEOUT);
        assertThat(test.txn.state()).isEqualTo(State.ABORTED);
        assertThat(test.txn.registerSend()).isFalse();
        assertConflict(test.txn.async().commit());
        test.txn.sendSettled(true);
        verify(test.coordinator, never()).commitAsync(any());
    }

    /** The segment's consumer hasn't registered the ack with the v4 transaction yet when another thread commits. */
    @Test
    public void aCommitWaitsForAnAckThatIsBeingIssued() {
        var test = new TestTransaction();
        List<CompletableFuture<Void>> commit = new ArrayList<>();
        CompletableFuture<Void> ack = new CompletableFuture<>();
        test.txn.acknowledge(v4Txn -> {
            commit.add(callOnAnotherThread(test.txn.async()::commit));
            verify(test.coordinator, never()).commitAsync(any());
            v4Txn.registerAckOp(ack);
            return ack;
        });
        verify(test.coordinator, never()).commitAsync(any());
        assertThat(commit.get(0)).isNotDone();
        ack.complete(null);
        assertThat(commit.get(0)).succeedsWithin(TIMEOUT);
        verify(test.coordinator).commitAsync(any());
    }

    @Test
    public void anAbortWaitsForAnAckThatIsBeingIssued() {
        var test = new TestTransaction();
        test.txn.registerSend();
        List<CompletableFuture<Void>> abort = new ArrayList<>();
        List<Object> states = new ArrayList<>();
        CompletableFuture<Void> ack = new CompletableFuture<>();
        test.txn.acknowledge(v4Txn -> {
            abort.add(callOnAnotherThread(test.txn.async()::abort));
            states.add(test.txn.state());
            states.add(v4Txn.getState());
            v4Txn.registerAckOp(ack);
            return ack;
        });
        assertThat(states).containsExactly(State.ABORTING,
                org.apache.pulsar.client.api.transaction.Transaction.State.OPEN);
        assertThat(abort.get(0)).isNotDone();
        verify(test.coordinator, never()).abortAsync(any());
        ack.complete(null);
        // Not for the send.
        assertThat(abort.get(0)).succeedsWithin(TIMEOUT);
        verify(test.coordinator).abortAsync(any());
    }

    /** The coordinator client can block the thread that issues the ack. */
    @Test
    public void theTimeoutOfTheTransactionEndsAnAbortThatWaitsForAnAck() {
        var test = new TestTransaction();
        List<Throwable> failures = new ArrayList<>();
        test.txn.acknowledge(v4Txn -> {
            var abort = callOnAnotherThread(test.txn.async()::abort);
            test.timeOut();
            failures.add(abort.orTimeout(5, TimeUnit.SECONDS).handle((__, failure) -> failure).join());
            return CompletableFuture.completedFuture(null);
        });
        assertThat(failures).singleElement()
                .satisfies(failure -> assertThat(FutureUtil.unwrapCompletionException(failure))
                        .isInstanceOf(TransactionConflictException.class));
        assertThat(test.txn.state()).isEqualTo(State.TIMED_OUT);
        verify(test.coordinator, never()).abortAsync(any());
    }

    @Test
    public void abortsShareOneAttemptThatCanBeRepeatedIfItFailed() {
        var test = new TestTransaction();
        test.abortResult = new CompletableFuture<>();
        List<CompletableFuture<Void>> aborts = new ArrayList<>();
        test.txn.acknowledge(v4Txn -> {
            aborts.add(callOnAnotherThread(test.txn.async()::abort));
            aborts.add(callOnAnotherThread(test.txn.async()::abort));
            return CompletableFuture.completedFuture(null);
        });
        verify(test.coordinator, timeout(TIMEOUT.toMillis())).abortAsync(any());
        aborts.add(test.txn.async().abort());
        // No caller can end it for the others.
        aborts.get(0).cancel(true);
        assertThat(aborts.get(1)).isNotDone();
        test.abortResult.completeExceptionally(new CoordinatorNotFoundException("not found"));
        assertThat(aborts.get(1)).failsWithin(TIMEOUT);
        assertThat(aborts.get(2)).failsWithin(TIMEOUT);
        verify(test.coordinator, times(1)).abortAsync(any());

        test.abortResult = CompletableFuture.completedFuture(null);
        assertThat(test.txn.async().abort()).succeedsWithin(TIMEOUT);
        assertThat(test.txn.state()).isEqualTo(State.ABORTED);
        verify(test.coordinator, times(2)).abortAsync(any());
    }

    private static CompletableFuture<Void> callOnAnotherThread(Supplier<CompletableFuture<Void>> call) {
        List<CompletableFuture<Void>> result = new ArrayList<>();
        assertThat(CompletableFuture.runAsync(() -> result.add(call.get()))).succeedsWithin(TIMEOUT);
        return result.get(0);
    }

    @Test
    public void anAckWhileACommitWaitsMakesItFail() {
        var test = new TestTransaction();
        test.txn.registerSend();
        var commit = test.txn.async().commit();
        assertNotIssued(test);
        assertThat(commit).isNotDone();
        test.txn.sendSettled(false);
        assertConflict(commit);
        assertThat(test.txn.state()).isEqualTo(State.ABORTED);
        verify(test.coordinator, never()).commitAsync(any());
    }

    /** The coordinator may have committed the transaction, although it didn't answer. */
    @Test
    public void anAckAfterTheCommitHasDecidedChangesNothing() {
        var test = new TestTransaction();
        test.commitResult = new CompletableFuture<>();
        var commit = test.txn.async().commit();
        verify(test.coordinator).commitAsync(any());
        assertNotIssued(test);
        test.commitResult.completeExceptionally(new CoordinatorNotFoundException("not found"));
        assertThat(commit).failsWithin(TIMEOUT);

        assertNotIssued(test);
        test.commitResult = CompletableFuture.completedFuture(null);
        assertThat(test.txn.async().commit()).succeedsWithin(TIMEOUT);
        assertThat(test.txn.state()).isEqualTo(State.COMMITTED);
        verify(test.coordinator, never()).abortAsync(any());
    }

    @Test
    public void anAckAfterAnAbortOrTheTimeoutIsNotIssued() {
        var aborted = new TestTransaction();
        assertThat(aborted.txn.async().abort()).succeedsWithin(TIMEOUT);
        var timedOut = new TestTransaction();
        timedOut.timeOut();
        for (var test : List.of(aborted, timedOut)) {
            assertNotIssued(test);
            assertConflict(test.txn.async().commit());
        }
    }

    private static void assertNotIssued(TestTransaction test) {
        var issued = new AtomicInteger();
        test.txn.acknowledge(v4Txn -> {
            issued.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        });
        assertThat(issued).hasValue(0);
    }

    @DataProvider
    private Object[][] callerCompletions() {
        return new Object[][] {{"cancel"}, {"complete"}, {"completeExceptionally"}};
    }

    @Test(dataProvider = "callerCompletions")
    public void commitsShareOneAttemptThatNoCallerCanEnd(String completion) {
        var test = new TestTransaction();
        test.txn.registerSend();
        var first = test.txn.async().commit();
        var second = test.txn.async().commit();
        switch (completion) {
            case "cancel" -> first.cancel(true);
            case "complete" -> first.complete(null);
            default -> first.completeExceptionally(new IllegalStateException("by the caller"));
        }
        assertThat(second).isNotDone();
        test.commitResult = new CompletableFuture<>();
        test.txn.sendSettled(false);
        verify(test.coordinator, timeout(TIMEOUT.toMillis())).commitAsync(any());
        var third = test.txn.async().commit();
        test.commitResult.complete(null);
        assertThat(second).succeedsWithin(TIMEOUT);
        assertThat(third).succeedsWithin(TIMEOUT);
        verify(test.coordinator, times(1)).commitAsync(any());
    }

    @Test
    public void aCommitCanBeRetriedAfterARetryableFailure() {
        var test = new TestTransaction();
        test.txn.registerSend();
        test.commitResult = CompletableFuture.failedFuture(new CoordinatorNotFoundException("not found"));
        var commit = test.txn.async().commit();
        test.txn.sendSettled(false);
        assertThat(commit).failsWithin(TIMEOUT);
        assertThat(test.txn.state()).isEqualTo(State.COMMITTING);
        assertConflict(test.txn.async().abort());

        test.commitResult = CompletableFuture.completedFuture(null);
        assertThat(test.txn.async().commit()).succeedsWithin(TIMEOUT);
        assertThat(test.txn.state()).isEqualTo(State.COMMITTED);
    }

    /** Whoever comes first: every send that was taken is covered by a commit that succeeds. */
    @Test(timeOut = 60_000)
    public void sendsCommitsAndAbortsRace() throws Exception {
        ExecutorService threads = Executors.newFixedThreadPool(4);
        try {
            for (int round = 0; round < 500; round++) {
                var test = new TestTransaction();
                var start = new CyclicBarrier(4);
                var settled = new AtomicInteger();
                var taken = new AtomicInteger();
                List<CompletableFuture<Integer>> sends = new ArrayList<>();
                for (int i = 0; i < 2; i++) {
                    sends.add(CompletableFuture.supplyAsync(() -> {
                        await(start);
                        int count = 0;
                        while (count < 20 && test.txn.registerSend()) {
                            taken.incrementAndGet();
                            Thread.yield();
                            settled.incrementAndGet();
                            test.txn.sendSettled(false);
                            count++;
                        }
                        return count;
                    }, threads));
                }
                var commit = CompletableFuture.supplyAsync(() -> {
                    await(start);
                    return test.txn.async().commit().handle((__, failure) -> failure == null
                            ? taken.get() - settled.get() : -1).join();
                }, threads);
                var abort = CompletableFuture.supplyAsync(() -> {
                    await(start);
                    return test.txn.async().abort().handle((__, failure) -> failure == null).join();
                }, threads);
                int missed = commit.get(10, TimeUnit.SECONDS);
                boolean aborted = abort.get(10, TimeUnit.SECONDS);
                assertThat(aborted).as("round %s", round).isEqualTo(missed == -1);
                assertThat(missed).as("round %s", round).isIn(0, -1);
                assertThat(test.txn.state()).isEqualTo(aborted ? State.ABORTED : State.COMMITTED);
                for (var send : sends) {
                    send.get(10, TimeUnit.SECONDS);
                }
            }
        } finally {
            threads.shutdownNow();
        }
    }

    private static void await(CyclicBarrier barrier) {
        try {
            barrier.await(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static void assertConflict(CompletableFuture<Void> operation) {
        assertThat(operation).failsWithin(TIMEOUT).withThrowableThat().havingCause()
                .isInstanceOf(TransactionConflictException.class);
    }
}
