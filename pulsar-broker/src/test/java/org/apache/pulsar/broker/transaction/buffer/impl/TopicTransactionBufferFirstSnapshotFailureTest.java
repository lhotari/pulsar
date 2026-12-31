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
package org.apache.pulsar.broker.transaction.buffer.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.google.common.util.concurrent.ListeningScheduledExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.HashedWheelTimer;
import io.netty.util.TimerTask;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.buffer.AbortedTxnProcessor;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** The timer runs when a test runs its tasks. */
@Test(groups = "broker")
public class TopicTransactionBufferFirstSnapshotFailureTest {

    private static final TxnID TXN = new TxnID(0, 1);

    private final Deque<TimerTask> timerTasks = new ArrayDeque<>();
    private final List<String> results = new ArrayList<>();
    private ListeningScheduledExecutorService executor;
    private HashedWheelTimer timer;
    private ManagedLedger ledger;
    private PersistentTopic topic;
    private AbortedTxnProcessor processor;
    private TopicTransactionBuffer buffer;
    private volatile boolean closingOrDeleting;

    @BeforeMethod
    public void setup() throws Exception {
        timerTasks.clear();
        results.clear();
        executor = MoreExecutors.listeningDecorator(Executors.newSingleThreadScheduledExecutor());
        timer = mock(HashedWheelTimer.class);
        when(timer.newTimeout(any(), anyLong(), any())).thenAnswer(invocation -> {
            assertThat(invocation.<TimeUnit>getArgument(2).toMillis(invocation.getArgument(1))).isBetween(1L, 5000L);
            timerTasks.add(invocation.getArgument(0));
            return null;
        });
        ledger = mock(ManagedLedger.class);
        when(ledger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(1, 1));
        topic = mock(PersistentTopic.class, RETURNS_DEEP_STUBS);
        when(topic.getName()).thenReturn("persistent://public/default/first-snapshot-failure");
        when(topic.getManagedLedger()).thenReturn(ledger);
        closingOrDeleting = false;
        when(topic.isClosingOrDeleting()).thenAnswer(__ -> closingOrDeleting);
        when(topic.close(true)).thenAnswer(__ -> closeTopic());
        PulsarService pulsar = topic.getBrokerService().getPulsar();
        when(pulsar.getTransactionTimer()).thenReturn(timer);
        when(pulsar.getTransactionExecutorProvider().getExecutor(any(Object.class))).thenReturn(executor);
        when(pulsar.getTransactionSnapshotRecoverExecutorProvider().chooseThread(any(Object.class)))
                .thenReturn(executor);
        when(pulsar.getConfiguration().getTransactionBufferSnapshotMinTimeInMillis()).thenReturn(1000);
        processor = mock(AbortedTxnProcessor.class);
        when(processor.recoverFromSnapshot()).thenReturn(CompletableFuture.completedFuture(null));
        when(processor.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        when(processor.takeAbortedTxnsSnapshot(any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("injected")));
        buffer = new TopicTransactionBuffer(topic, processor, AbortedTxnProcessor.SnapshotType.Single);
        buffer.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);
        assertThat(buffer.checkIfNoSnapshot()).isTrue();
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() {
        executor.shutdownNow();
    }

    @Test
    public void testMessagesFailInOrderAfterDelay() throws Exception {
        publishTransactional("first");
        publishPlain("second");
        assertThat(results).isEmpty();
        assertThat(buffer.checkIfFirstSnapshotting()).isTrue();
        verify(topic, never()).close(true);

        timerTasks.remove().run(null);
        verify(topic).close(true);
        assertThat(results).containsExactly("first failed", "second failed");

        publishPlain("third");
        publishTransactional("fourth");
        publishPlain("fifth");
        assertThat(results).endsWith("third failed", "fourth failed", "fifth failed");
        assertThat(buffer.commitTxn(TXN, 0)).isCompletedExceptionally();
        assertThat(buffer.abortTxn(TXN, 0)).isCompletedExceptionally();
        verifyNothingStored();
        assertThat(timerTasks).isEmpty();
    }

    @Test
    public void testSnapshotThatThrows() throws Exception {
        when(processor.takeAbortedTxnsSnapshot(any())).thenThrow(new IllegalStateException("injected"));
        publishTransactional("first");
        timerTasks.remove().run(null);
        verify(topic).close(true);
        assertThat(results).containsExactly("first failed");
        verifyNothingStored();
    }

    @Test
    public void testTimerThatRefuses() {
        doThrow(new RejectedExecutionException("injected")).when(timer).newTimeout(any(), anyLong(), any());
        publishTransactional("first");
        verify(topic).close(true);
        assertThat(results).containsExactly("first failed");
        verifyNothingStored();
    }

    @Test
    public void testBufferClosedDuringDelay() throws Exception {
        publishTransactional("first");
        buffer.closeAsync().get(10, TimeUnit.SECONDS);
        assertThat(results).containsExactly("first failed");
        timerTasks.remove().run(null);
        verify(topic, never()).close(true);
        assertThat(results).hasSize(1);
        assertThat(timerTasks).isEmpty();
    }

    /** The deletion of the topic hasn't reached the buffer when the delay ends, and fails later. */
    @Test
    public void testDeletionThatFailsDuringDelay() throws Exception {
        publishTransactional("first");
        closingOrDeleting = true;
        timerTasks.remove().run(null);
        assertThat(buffer.checkIfClosed()).isFalse();
        assertThat(results).isEmpty();

        closingOrDeleting = false;
        timerTasks.remove().run(null);
        assertThat(buffer.checkIfClosed()).isTrue();
        assertThat(results).containsExactly("first failed");
        verifyNothingStored();
        assertThat(timerTasks).isEmpty();
    }

    /** A deletion starts just before the topic is closed after the failure, and fails later. */
    @Test(dataProvider = "booleans")
    public void testDeletionThatStartsBeforeCloseAndFails(boolean failedFlush) throws Exception {
        AtomicBoolean deletionStarted = new AtomicBoolean();
        doAnswer(__ -> {
            if (deletionStarted.compareAndSet(false, true)) {
                closingOrDeleting = true;
            }
            return closeTopic();
        }).when(topic).close(true);
        if (failedFlush) {
            when(processor.takeAbortedTxnsSnapshot(any())).thenReturn(CompletableFuture.completedFuture(null));
            doThrow(new IllegalStateException("injected")).when(ledger).asyncAddEntry(any(ByteBuf.class), any(),
                    any());
        }
        publishTransactional("first");
        if (failedFlush) {
            // The one for the next snapshot
            timerTasks.remove();
        } else {
            timerTasks.remove().run(null);
        }
        publishPlain("second");
        assertThat(deletionStarted).isTrue();
        assertThat(buffer.checkIfClosed()).isFalse();
        assertThat(results).isEmpty();

        closingOrDeleting = false;
        timerTasks.remove().run(null);
        assertThat(buffer.checkIfClosed()).isTrue();
        assertThat(results).containsExactly("first failed", "second failed");
        verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
        assertThat(timerTasks).isEmpty();
    }

    /** The snapshot is stored, and the ledger then takes the first message, but not the second one. */
    @Test
    public void testFailedFlush() {
        CompletableFuture<Void> snapshot = new CompletableFuture<>();
        when(processor.takeAbortedTxnsSnapshot(any())).thenReturn(snapshot);
        List<AsyncCallbacks.AddEntryCallback> added = new ArrayList<>();
        doAnswer(invocation -> {
            if (!added.isEmpty()) {
                throw new IllegalStateException("injected");
            }
            added.add(invocation.getArgument(1));
            return null;
        }).when(ledger).asyncAddEntry(any(ByteBuf.class), any(), any());
        List<ByteBuf> buffers = List.of(publishTransactional("first"), publishTransactional("second"),
                publishPlain("third"), publishTransactional("fourth"));
        assertThat(results).isEmpty();

        snapshot.complete(null);
        verify(topic).close(true);
        assertThat(results).containsExactly("second failed", "third failed", "fourth failed");
        publishPlain("fifth");
        assertThat(results).endsWith("fifth failed");
        verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
        assertThat(buffers).extracting(ByteBuf::refCnt).containsExactly(1, 0, 0, 0);
        added.get(0).addFailed(new ManagedLedgerException("injected"), null);
        assertThat(results).endsWith("first failed");
        assertThat(buffers.get(0).refCnt()).isZero();
    }

    @DataProvider
    public Object[][] booleans() {
        return new Object[][] {{false}, {true}};
    }

    /** A failed deletion or close leaves the topic in use with a closed buffer. */
    @Test
    public void testPlainMessagesAfterFailedDeletion() throws Exception {
        publishTransactional("first");
        closingOrDeleting = true;
        buffer.closeAsync().get(10, TimeUnit.SECONDS);
        publishPlain("second");
        assertThat(results).containsExactly("first failed", "second failed");
        verifyNothingStored();

        closingOrDeleting = false;
        publishPlain("third");
        assertThat(results).hasSize(2);
        verify(ledger).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
    }

    @DataProvider
    public Object[][] failures() {
        return new Object[][] {{"after the delay"}, {"at once"}, {"by a close"}};
    }

    /** Failing a publish takes the topic's monitor, and its holder can wait for the lock of the queue. */
    @Test(dataProvider = "failures")
    public void testMessagesFailOutsideLockOfQueue(String failure) throws Exception {
        if (failure.equals("at once")) {
            doThrow(new RejectedExecutionException("injected")).when(timer).newTimeout(any(), anyLong(), any());
        }
        CompletableFuture<Void> closedOutsideLock = new CompletableFuture<>();
        doAnswer(__ -> {
            checkLockOfQueueIsFree(closedOutsideLock);
            return closeTopic();
        }).when(topic).close(true);
        CompletableFuture<Void> failedOutsideLock = new CompletableFuture<>();
        publishTransactional("first");
        buffer.addEntryInPublishOrder(ledger, Unpooled.wrappedBuffer(new byte[] {1}), 1,
                callback(() -> checkLockOfQueueIsFree(failedOutsideLock)), null);
        if (failure.equals("by a close")) {
            buffer.closeAsync();
        } else {
            if (failure.equals("after the delay")) {
                timerTasks.remove().run(null);
            }
            assertThat(closedOutsideLock).succeedsWithin(10, TimeUnit.SECONDS);
        }
        assertThat(failedOutsideLock).succeedsWithin(10, TimeUnit.SECONDS);
    }

    /** Takes the lock of the queue in another thread. */
    private void checkLockOfQueueIsFree(CompletableFuture<Void> result) {
        try {
            CompletableFuture.runAsync(() -> publishPlain("other")).get(5, TimeUnit.SECONDS);
            result.complete(null);
        } catch (Exception e) {
            result.completeExceptionally(e);
        }
    }

    /** As the topic does it: it is fenced before it closes the buffer, unless it is being closed or deleted already. */
    private CompletableFuture<Void> closeTopic() {
        if (closingOrDeleting) {
            return new CompletableFuture<>();
        }
        closingOrDeleting = true;
        return buffer.closeAsync();
    }

    /** Returns the message's buffer after the publisher has released it. */
    private ByteBuf publishTransactional(String name) {
        ByteBuf data = Unpooled.wrappedBuffer(new byte[] {1});
        buffer.appendBufferToTxn(TXN, 0, data)
                .whenComplete((__, e) -> results.add(name + (e == null ? " stored" : " failed")));
        data.release();
        return data;
    }

    private ByteBuf publishPlain(String name) {
        ByteBuf data = Unpooled.wrappedBuffer(new byte[] {1});
        buffer.addEntryInPublishOrder(ledger, data, 1, callback(() -> results.add(name + " failed")), null);
        data.release();
        return data;
    }

    private static AsyncCallbacks.AddEntryCallback callback(Runnable failed) {
        return new AsyncCallbacks.AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                throw new AssertionError("Stored without a snapshot");
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                failed.run();
            }
        };
    }

    private void verifyNothingStored() {
        verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), any(), any());
        verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
    }
}
