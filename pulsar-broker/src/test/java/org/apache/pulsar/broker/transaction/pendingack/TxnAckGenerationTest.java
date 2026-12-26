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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.mockito.invocation.InvocationOnMock;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class TxnAckGenerationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    private ManagedCursor cursor;
    private Map<String, String> properties;
    private TxnAckGeneration generation;
    private TxnAckGeneration.Reset reset;

    @BeforeMethod
    public void setUp() {
        cursor = mock(ManagedCursor.class);
        properties = new ConcurrentHashMap<>();
        when(cursor.getCursorProperties()).thenReturn(properties);
        doAnswer(this::store).when(cursor).putCursorProperty(any(), any());
        generation = new TxnAckGeneration(cursor);
    }

    @Test
    public void testStoredOnceAndUsedAgainByNextOwner() {
        assertThat(generation.isStored()).isFalse();

        String first = generation.getOrCreate().join();

        assertThat(first).matches("[0-9a-f]{16}").isEqualTo(stored());
        assertThat(generation.isStored()).isTrue();
        assertThat(generation.getOrCreate()).isCompletedWithValue(first);
        assertThat(new TxnAckGeneration(cursor).getOrCreate()).isCompletedWithValue(first);
        verify(cursor, times(1)).putCursorProperty(any(), any());
    }

    @Test
    public void testStoredAgainAfterConflictWithOtherWriteOfCursor() {
        doReturn(conflict()).doReturn(conflict()).doAnswer(this::store).when(cursor).putCursorProperty(any(), any());

        assertThat(generation.getOrCreate()).isCompletedWithValueMatching(value -> value.equals(stored()));
    }

    @Test
    public void testUsesGenerationOfOtherOwnerAfterConflict() {
        doAnswer(invocation -> {
            properties.put(TxnAckGeneration.PROPERTY, "other");
            return conflict();
        }).when(cursor).putCursorProperty(any(), any());

        assertThat(generation.getOrCreate()).isCompletedWithValue("other");
        verify(cursor, times(1)).putCursorProperty(any(), any());
    }

    @Test
    public void testGivesUpIfConflictsDontEnd() {
        doReturn(conflict()).when(cursor).putCursorProperty(any(), any());

        assertThat(generation.getOrCreate()).isCompletedExceptionally();
        assertThat(startReset(TIMEOUT)).isCompletedExceptionally();
    }

    @Test
    public void testAcksDuringResetKeepGenerationFromBefore() {
        String before = generation.getOrCreate().join();
        CompletableFuture<Void> storing = new CompletableFuture<>();
        doAnswer(invocation -> storing.thenCompose(__ -> store(invocation)))
                .when(cursor).putCursorProperty(any(), any());

        CompletableFuture<Void> started = startReset(TIMEOUT);
        assertThat(started).isNotDone();
        assertThat(generation.getOrCreate()).isCompletedWithValue(before);
        storing.complete(null);
        assertThat(started).isCompleted();

        // The cursor isn't reset yet: the reset undoes an ack that is applied now
        assertThat(stored()).isNotEqualTo(before);
        assertThat(generation.getOrCreate()).isCompletedWithValue(before);

        reset.end();
        assertThat(generation.getOrCreate()).isCompletedWithValue(stored());
    }

    @Test
    public void testAcksDuringResetHaveNoGenerationIfNoneIsKnown() {
        startReset(TIMEOUT).join();

        // Not the new one, which is stored already
        assertThat(stored()).isNotNull();
        assertThat(generation.getOrCreate()).isCompletedWithValue(null);

        reset.end();
        assertThat(generation.getOrCreate()).isCompletedWithValue(stored());
    }

    @Test
    public void testResetWaitsForFirstGeneration() {
        CompletableFuture<Void> storing = new CompletableFuture<>();
        // The first write also has a conflict with another write of the cursor
        doAnswer(invocation -> storing.thenCompose(__ -> conflict())).doAnswer(this::store)
                .when(cursor).putCursorProperty(any(), any());
        CompletableFuture<String> ofFirstAck = generation.getOrCreate();

        CompletableFuture<Void> started = startReset(TIMEOUT);
        assertThat(started).isNotDone();
        verify(cursor, times(1)).putCursorProperty(any(), any());

        storing.complete(null);
        assertThat(started).isCompleted();
        assertThat(ofFirstAck).isCompletedWithValueMatching(value -> !value.equals(stored()));
        assertThat(generation.getOrCreate()).isCompletedWithValue(ofFirstAck.join());
    }

    @Test
    public void testResetGoesOnIfFirstGenerationIsNotStored() {
        CompletableFuture<Void> storing = new CompletableFuture<>();
        doReturn(storing).doAnswer(this::store).when(cursor).putCursorProperty(any(), any());
        CompletableFuture<String> ofFirstAck = generation.getOrCreate();
        CompletableFuture<Void> started = startReset(TIMEOUT);
        assertThat(started).isNotDone();

        storing.completeExceptionally(new ManagedLedgerException("not stored"));

        assertThat(started).isCompleted();
        assertThat(ofFirstAck).isCompletedExceptionally();
        assertThat(stored()).isNotNull();
        assertThat(generation.getOrCreate()).isCompletedWithValue(null);
    }

    @Test
    public void testResetFailsIfFirstGenerationIsNotStoredInTime() {
        CompletableFuture<Void> storing = new CompletableFuture<>();
        doAnswer(invocation -> storing.thenCompose(__ -> store(invocation))).doAnswer(this::store)
                .when(cursor).putCursorProperty(any(), any());
        CompletableFuture<String> ofFirstAck = generation.getOrCreate();

        assertThat(startReset(Duration.ofMillis(10))).failsWithin(10, TimeUnit.SECONDS)
                .withThrowableThat().withCauseInstanceOf(TimeoutException.class);
        reset.end();
        // The next one has to wait for the first generation too
        CompletableFuture<Void> secondReset = startReset(TIMEOUT);
        assertThat(secondReset).isNotDone();

        storing.complete(null);
        assertThat(secondReset).isCompleted();
        assertThat(ofFirstAck.join()).isNotEqualTo(stored());
        reset.end();
        assertThat(generation.getOrCreate()).isCompletedWithValue(stored());
        // The one that failed has stored nothing after all
        verify(cursor, times(2)).putCursorProperty(any(), any());
    }

    @Test
    public void testLateWriteOfFailedResetDoesNotReplaceLaterOne() {
        CompletableFuture<Void> lateConflict = new CompletableFuture<>();
        doReturn(lateConflict).doAnswer(this::store).when(cursor).putCursorProperty(any(), any());
        assertThat(startReset(Duration.ofMillis(10))).failsWithin(10, TimeUnit.SECONDS);
        reset.end();

        startReset(TIMEOUT).join();
        String ofSecondReset = stored();
        lateConflict.completeExceptionally(
                new ManagedLedgerException.BadVersionException("the cursor's metadata has changed"));

        assertThat(stored()).isEqualTo(ofSecondReset);
        reset.end();
        assertThat(generation.getOrCreate()).isCompletedWithValue(ofSecondReset);
    }

    @Test
    public void testResetReplacesGenerationAfterConflict() {
        String before = generation.getOrCreate().join();
        doReturn(conflict()).doAnswer(this::store).when(cursor).putCursorProperty(any(), any());

        assertThat(startReset(TIMEOUT)).isCompleted();

        assertThat(stored()).isNotEqualTo(before);
    }

    @Test
    public void testEachResetUsesTheGenerationThatItStored() {
        startReset(TIMEOUT).join();
        String ofFirstReset = stored();
        reset.end();
        // For example, another owner has stored it since
        properties.put(TxnAckGeneration.PROPERTY, "other");
        assertThat(generation.getOrCreate()).isCompletedWithValue(ofFirstReset);

        startReset(TIMEOUT).join();
        String ofSecondReset = stored();
        assertThat(ofSecondReset).isNotEqualTo(ofFirstReset).isNotEqualTo("other");
        assertThat(generation.getOrCreate()).isCompletedWithValue(ofFirstReset);
        reset.end();
        assertThat(generation.getOrCreate()).isCompletedWithValue(ofSecondReset);
    }

    @Test
    public void testFailedResetKeepsStoredGeneration() {
        String before = generation.getOrCreate().join();
        doReturn(CompletableFuture.failedFuture(new ManagedLedgerException("not stored")))
                .when(cursor).putCursorProperty(any(), any());

        assertThat(startReset(TIMEOUT)).isCompletedExceptionally();
        reset.end();

        assertThat(generation.getOrCreate()).isCompletedWithValue(before);
    }

    @Test
    public void testEndWithoutStartedResetChangesNothing() {
        generation.newReset().end();
        verify(cursor, never()).putCursorProperty(any(), any());

        String before = generation.getOrCreate().join();
        generation.newReset().end();
        assertThat(generation.getOrCreate()).isCompletedWithValue(before);
        verify(cursor, times(1)).putCursorProperty(eq(TxnAckGeneration.PROPERTY), any());
    }

    /** The reset that ends last still undoes the acks from before its end. */
    @Test(dataProvider = "booleans")
    public void testOverlappingResetsUseNewGenerationAfterTheLastOne(boolean firstStartedEndsFirst) {
        String before = generation.getOrCreate().join();
        TxnAckGeneration.Reset first = generation.newReset();
        TxnAckGeneration.Reset second = generation.newReset();
        first.start(TIMEOUT, Runnable::run).join();
        second.start(TIMEOUT, Runnable::run).join();

        TxnAckGeneration.Reset endsFirst = firstStartedEndsFirst ? first : second;
        endsFirst.end();
        assertThat(generation.getOrCreate()).isCompletedWithValue(before);
        // Only once
        endsFirst.end();
        assertThat(generation.getOrCreate()).isCompletedWithValue(before);

        (firstStartedEndsFirst ? second : first).end();
        assertThat(stored()).isNotEqualTo(before);
        assertThat(generation.getOrCreate()).isCompletedWithValue(stored());
    }

    /** The second reset fails because the first one is still resetting the cursor. */
    @Test(dataProvider = "booleans")
    public void testFailedResetDuringAnotherOneKeepsGenerationFromBefore(boolean secondHasStored) {
        TxnAckGeneration.Reset first = generation.newReset();
        first.start(TIMEOUT, Runnable::run).join();
        if (!secondHasStored) {
            doReturn(CompletableFuture.failedFuture(new ManagedLedgerException("not stored")))
                    .when(cursor).putCursorProperty(any(), any());
        }
        TxnAckGeneration.Reset second = generation.newReset();
        assertThat(second.start(TIMEOUT, Runnable::run)).isDone().matches(started -> started.isCompletedExceptionally()
                != secondHasStored);

        second.end();
        assertThat(generation.getOrCreate()).isCompletedWithValue(null);

        first.end();
        assertThat(generation.getOrCreate()).isCompletedWithValue(stored());
    }

    @Test
    public void testLateSuccessOfFailedResetIsUsed() {
        String before = generation.getOrCreate().join();
        CompletableFuture<Void> storing = new CompletableFuture<>();
        doAnswer(invocation -> storing.thenCompose(__ -> store(invocation)))
                .when(cursor).putCursorProperty(any(), any());
        assertThat(startReset(Duration.ofMillis(10))).failsWithin(10, TimeUnit.SECONDS);
        reset.end();
        assertThat(generation.getOrCreate()).isCompletedWithValue(before);

        storing.complete(null);

        assertThat(stored()).isNotEqualTo(before);
        assertThat(generation.getOrCreate()).isCompletedWithValue(stored());
    }

    /** The answer to the write of the reset that has timed out comes after the one of the other reset. */
    @Test(dataProvider = "booleans")
    public void testLateSuccessOfFailedResetDuringAnotherOneIsUsed(boolean endsBeforeTheOtherStarts) {
        String before = generation.getOrCreate().join();
        CompletableFuture<Void> storing = new CompletableFuture<>();
        doAnswer(invocation -> storing.thenCompose(__ -> store(invocation))).doAnswer(this::store)
                .when(cursor).putCursorProperty(any(), any());
        TxnAckGeneration.Reset failed = generation.newReset();
        assertThat(failed.start(Duration.ofMillis(10), Runnable::run)).failsWithin(10, TimeUnit.SECONDS)
                .withThrowableThat().withCauseInstanceOf(TimeoutException.class);
        TxnAckGeneration.Reset other = generation.newReset();
        if (endsBeforeTheOtherStarts) {
            failed.end();
            other.start(TIMEOUT, Runnable::run).join();
        } else {
            other.start(TIMEOUT, Runnable::run).join();
            failed.end();
        }
        String ofOther = stored();

        storing.complete(null);
        assertThat(stored()).isNotEqualTo(ofOther);
        // After the failed reset it isn't known which one is stored
        assertThat(generation.getOrCreate()).isCompletedWithValue(endsBeforeTheOtherStarts ? null : before);

        other.end();
        assertThat(generation.getOrCreate()).isCompletedWithValue(stored());
    }

    @Test(dataProvider = "booleans")
    public void testOverlappingResetsUseTheGenerationThatTheCursorHas(boolean answersInOrder) {
        List<CompletableFuture<Void>> answers = List.of(new CompletableFuture<>(), new CompletableFuture<>());
        doAnswer(invocation -> store(invocation).thenCompose(__ -> answers.get(0)))
                .doAnswer(invocation -> store(invocation).thenCompose(__ -> answers.get(1)))
                .when(cursor).putCursorProperty(any(), any());
        TxnAckGeneration.Reset first = generation.newReset();
        TxnAckGeneration.Reset second = generation.newReset();
        CompletableFuture<Void> firstStarted = first.start(TIMEOUT, Runnable::run);
        CompletableFuture<Void> secondStarted = second.start(TIMEOUT, Runnable::run);

        answers.get(answersInOrder ? 0 : 1).complete(null);
        answers.get(answersInOrder ? 1 : 0).complete(null);
        assertThat(firstStarted).isCompleted();
        assertThat(secondStarted).isCompleted();
        first.end();
        second.end();

        assertThat(generation.getOrCreate()).isCompletedWithValue(stored());
    }

    @Test
    public void testAcksFromBeforeTheLoadDontCountFromTheStartOfAReset() {
        String before = generation.getOrCreate().join();
        assertThat(generation.isCurrent(before)).isTrue();
        assertThat(generation.isCurrent("other")).isFalse();
        assertThat(generation.isCurrent(null)).isFalse();

        startReset(TIMEOUT).join();
        assertThat(generation.isCurrent(before)).isFalse();
        assertThat(generation.isCurrent(stored())).isFalse();
        TxnAckGeneration.Reset first = reset;
        startReset(TIMEOUT).join();
        first.end();
        assertThat(generation.isCurrent(stored())).as("another reset is in progress").isFalse();

        reset.end();
        assertThat(generation.isCurrent(before)).isFalse();
        assertThat(generation.isCurrent(stored())).isTrue();
    }

    @Test
    public void testAcksFromBeforeTheLoadCountAgainAfterAResetThatChangedNothing() {
        String before = generation.getOrCreate().join();
        doReturn(CompletableFuture.failedFuture(new ManagedLedgerException("not stored")))
                .when(cursor).putCursorProperty(any(), any());

        assertThat(startReset(TIMEOUT)).isCompletedExceptionally();
        reset.end();

        assertThat(generation.isCurrent(before)).isTrue();
    }

    @DataProvider
    public Object[] booleans() {
        return new Object[] {true, false};
    }

    private CompletableFuture<Void> startReset(Duration timeout) {
        reset = generation.newReset();
        return reset.start(timeout, Runnable::run);
    }

    private CompletableFuture<Void> store(InvocationOnMock invocation) {
        properties.put(invocation.getArgument(0), invocation.getArgument(1));
        return CompletableFuture.completedFuture(null);
    }

    private String stored() {
        return properties.get(TxnAckGeneration.PROPERTY);
    }

    private static CompletableFuture<Void> conflict() {
        return CompletableFuture.failedFuture(
                new ManagedLedgerException.BadVersionException("the cursor's metadata has changed"));
    }
}
