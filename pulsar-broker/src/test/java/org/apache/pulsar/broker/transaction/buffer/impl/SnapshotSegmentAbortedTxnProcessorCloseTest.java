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

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import com.google.common.util.concurrent.ListeningScheduledExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.ReadOnlyManagedLedger;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.SystemTopicTxnBufferSnapshotService;
import org.apache.pulsar.broker.service.SystemTopicTxnBufferSnapshotService.ReferenceCountedWriter;
import org.apache.pulsar.broker.service.TransactionBufferSnapshotServiceFactory;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.systopic.SystemTopicClient;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotIndex;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotIndexes;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotIndexesMetadata;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotSegment;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class SnapshotSegmentAbortedTxnProcessorCloseTest {

    // As the first test, it also takes the time in which Mockito generates its classes
    @Test(timeOut = 30_000)
    public void testCloseWaitsForRecoveryIndexUpdate() throws Exception {
        CompletableFuture<MessageId> indexUpdateFuture = new CompletableFuture<>();
        CountDownLatch indexUpdateStarted = new CountDownLatch(1);
        try (var fixture = new RecoveryFixture(5_000)) {
            when(fixture.indexSystemWriter.writeAsync(anyString(), any())).thenAnswer(invocation -> {
                indexUpdateStarted.countDown();
                return indexUpdateFuture;
            });
            doAnswer(invocation -> {
                AsyncCallbacks.OpenReadOnlyManagedLedgerCallback callback = invocation.getArgument(1);
                callback.openReadOnlyManagedLedgerComplete(fixture.readOnlyManagedLedger, invocation.getArgument(3));
                return null;
            }).when(fixture.managedLedgerFactory).asyncOpenReadOnlyManagedLedger(anyString(), any(), any(), isNull());
            doAnswer(invocation -> {
                AsyncCallbacks.ReadEntryCallback callback = invocation.getArgument(1);
                callback.readEntryFailed(new ManagedLedgerException("missing segment"), invocation.getArgument(2));
                return null;
            }).when(fixture.readOnlyManagedLedger).asyncReadEntry(any(), any(), isNull());

            try {
                fixture.processor.recoverFromSnapshot().get(5, TimeUnit.SECONDS);
                assertTrue(indexUpdateStarted.await(5, TimeUnit.SECONDS));
                // A later recovery must not replace the in-flight update in the close barrier.
                fixture.processor.recoverFromSnapshot().get(5, TimeUnit.SECONDS);
                verify(fixture.readOnlyManagedLedger, times(2)).asyncClose();

                CompletableFuture<Void> closeFuture = fixture.processor.closeAsync();

                assertFalse(closeFuture.isDone(), "Closing must wait for the recovery index update");
                verify(fixture.indexWriter, never()).release();

                indexUpdateFuture.complete(MessageId.earliest);
                closeFuture.get(5, TimeUnit.SECONDS);
                verify(fixture.indexWriter).release();
            } finally {
                indexUpdateFuture.complete(MessageId.earliest);
            }
        }
    }

    @Test(timeOut = 10_000)
    public void testClosesReadOnlyManagedLedgerWhenOpenCompletesAfterTimeout() throws Exception {
        try (var fixture = new RecoveryFixture(0)) {
            assertThatThrownBy(() -> fixture.processor.recoverFromSnapshot().get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(TimeoutException.class);

            var callback = ArgumentCaptor.forClass(AsyncCallbacks.OpenReadOnlyManagedLedgerCallback.class);
            verify(fixture.managedLedgerFactory)
                    .asyncOpenReadOnlyManagedLedger(anyString(), callback.capture(), any(), isNull());
            verify(fixture.readOnlyManagedLedger, never()).asyncClose();

            callback.getValue().openReadOnlyManagedLedgerComplete(fixture.readOnlyManagedLedger, null);

            verify(fixture.readOnlyManagedLedger).asyncClose();
            verify(fixture.readOnlyManagedLedger, never()).asyncReadEntry(any(), any(), isNull());
        }
    }

    /** An index that is stored without the property isn't found after segmented snapshots have been disabled. */
    @Test(timeOut = 10_000)
    public void testIndexIsOnlyWrittenAfterProperty() throws Exception {
        try (var fixture = new RecoveryFixture(5_000)) {
            fixture.holdPropertyUpdates = true;
            when(fixture.indexSystemWriter.writeAsync(anyString(), any()))
                    .thenReturn(CompletableFuture.completedFuture(MessageId.earliest));

            CompletableFuture<Void> failed = fixture.processor.takeAbortedTxnsSnapshot(PositionFactory.create(1, 1));
            assertFalse(failed.isDone());
            verify(fixture.indexSystemWriter, never()).writeAsync(anyString(), any());
            fixture.finishPropertyUpdate(false).get(5, TimeUnit.SECONDS);
            assertThatThrownBy(() -> failed.get(5, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(ManagedLedgerException.class);
            verify(fixture.indexSystemWriter, never()).writeAsync(anyString(), any());

            // The next snapshot tries both again
            CompletableFuture<Void> stored = fixture.processor.takeAbortedTxnsSnapshot(PositionFactory.create(1, 2));
            assertFalse(stored.isDone());
            verify(fixture.indexSystemWriter, never()).writeAsync(anyString(), any());
            fixture.finishPropertyUpdate(true).get(5, TimeUnit.SECONDS);
            stored.get(5, TimeUnit.SECONDS);
            verify(fixture.indexSystemWriter).writeAsync(anyString(), any());

            // The property is there now
            fixture.processor.takeAbortedTxnsSnapshot(PositionFactory.create(1, 3)).get(5, TimeUnit.SECONDS);
            assertEquals(fixture.propertyUpdates.get(), 2);
        }
    }

    /** The snapshot is from a broker that didn't store the property. Nothing writes the index after the load. */
    @Test(timeOut = 10_000)
    public void testRecoveryStoresMissingProperty() throws Exception {
        try (var fixture = new RecoveryFixture(5_000)) {
            fixture.setSnapshotWithoutSegments();
            fixture.holdPropertyUpdates = true;
            CompletableFuture<Position> failed = fixture.processor.recoverFromSnapshot();
            fixture.finishPropertyUpdate(false).get(5, TimeUnit.SECONDS);
            assertThatThrownBy(() -> failed.get(5, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(ManagedLedgerException.class);
            assertFalse(fixture.hasProperty());

            CompletableFuture<Position> recovered = fixture.processor.recoverFromSnapshot();
            fixture.finishPropertyUpdate(true).get(5, TimeUnit.SECONDS);
            assertEquals(recovered.get(5, TimeUnit.SECONDS), PositionFactory.create(3, 3));
            assertTrue(fixture.hasProperty());

            // Another load finds the property and doesn't write it again
            assertEquals(fixture.processor.recoverFromSnapshot().get(5, TimeUnit.SECONDS),
                    PositionFactory.create(3, 3));
            assertEquals(fixture.propertyUpdates.get(), 2);
            verify(fixture.indexSystemWriter, never()).writeAsync(anyString(), any());
        }
    }

    /** With the timeout of 0, the recovery can only succeed without waiting for the property. */
    @Test(timeOut = 10_000)
    public void testRecoveryDoesNotEndBeforePropertyIsStored() throws Exception {
        try (var fixture = new RecoveryFixture(0)) {
            fixture.setSnapshotWithoutSegments();
            fixture.holdPropertyUpdates = true;
            assertThatThrownBy(() -> fixture.processor.recoverFromSnapshot().get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(TimeoutException.class);

            fixture.finishPropertyUpdate(true).get(5, TimeUnit.SECONDS);
            assertEquals(fixture.processor.recoverFromSnapshot().get(5, TimeUnit.SECONDS),
                    PositionFactory.create(3, 3));
            assertEquals(fixture.propertyUpdates.get(), 1);
        }
    }

    /** The recovery writes the index again if a segment is missing. */
    @Test(timeOut = 10_000)
    public void testRecoveryStoresPropertyBeforeItReadsSegments() throws Exception {
        try (var fixture = new RecoveryFixture(0)) {
            fixture.holdPropertyUpdates = true;
            assertThatThrownBy(() -> fixture.processor.recoverFromSnapshot().get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(TimeoutException.class);
            assertEquals(fixture.propertyUpdates.get(), 1);
            verify(fixture.managedLedgerFactory, never())
                    .asyncOpenReadOnlyManagedLedger(anyString(), any(), any(), isNull());
            fixture.finishPropertyUpdate(true).get(5, TimeUnit.SECONDS);
        }
    }

    private static final class RecoveryFixture implements AutoCloseable {
        private final ListeningScheduledExecutorService recoveryExecutor =
                MoreExecutors.listeningDecorator(Executors.newSingleThreadScheduledExecutor());
        private final ManagedLedgerFactory managedLedgerFactory = mock(ManagedLedgerFactory.class);
        private final ReadOnlyManagedLedger readOnlyManagedLedger = mock(ReadOnlyManagedLedger.class);
        private final ReferenceCountedWriter<TransactionBufferSnapshotIndexes> indexWriter;
        private final SystemTopicClient.Writer<TransactionBufferSnapshotIndexes> indexSystemWriter;
        private final TableView<TransactionBufferSnapshotIndexes> tableView;
        private final Map<String, String> properties = new ConcurrentHashMap<>();
        private final AtomicInteger propertyUpdates = new AtomicInteger();
        private final BlockingQueue<Runnable> heldPropertyUpdates = new LinkedBlockingQueue<>();
        private final BlockingQueue<Runnable> heldPropertyFailures = new LinkedBlockingQueue<>();
        private volatile boolean holdPropertyUpdates;
        private final SnapshotSegmentAbortedTxnProcessorImpl processor;

        @SuppressWarnings("unchecked")
        RecoveryFixture(long operationTimeoutMs) throws Exception {
            String topicName = "persistent://public/default/test-close-during-index-update";
            PersistentTopic topic = mock(PersistentTopic.class);
            BrokerService brokerService = mock(BrokerService.class);
            PulsarService pulsar = mock(PulsarService.class);
            ServiceConfiguration configuration = mock(ServiceConfiguration.class);
            PulsarClientImpl client = mock(PulsarClientImpl.class);
            ClientConfigurationData clientConfiguration = new ClientConfigurationData();
            clientConfiguration.setOperationTimeoutMs(operationTimeoutMs);
            OrderedScheduler recoveryScheduler = mock(OrderedScheduler.class);
            TransactionBufferSnapshotServiceFactory serviceFactory =
                    mock(TransactionBufferSnapshotServiceFactory.class);

            when(topic.getName()).thenReturn(topicName);
            when(topic.getBrokerService()).thenReturn(brokerService);
            when(brokerService.getPulsar()).thenReturn(pulsar);
            when(pulsar.getConfiguration()).thenReturn(configuration);
            when(pulsar.getClient()).thenReturn(client);
            when(client.getConfiguration()).thenReturn(clientConfiguration);
            when(configuration.getTransactionBufferSnapshotSegmentSize()).thenReturn(1024);
            when(pulsar.getTransactionSnapshotRecoverExecutorProvider()).thenReturn(recoveryScheduler);
            when(recoveryScheduler.chooseThread(any(Object.class))).thenReturn(recoveryExecutor);
            when(pulsar.getTransactionBufferSnapshotServiceFactory()).thenReturn(serviceFactory);

            SystemTopicTxnBufferSnapshotService<TransactionBufferSnapshotSegment> segmentService =
                    mock(SystemTopicTxnBufferSnapshotService.class);
            SystemTopicTxnBufferSnapshotService<TransactionBufferSnapshotIndexes> indexService =
                    mock(SystemTopicTxnBufferSnapshotService.class);
            ReferenceCountedWriter<TransactionBufferSnapshotSegment> segmentWriter =
                    mock(ReferenceCountedWriter.class);
            indexWriter = mock(ReferenceCountedWriter.class);
            SystemTopicClient.Writer<TransactionBufferSnapshotSegment> segmentSystemWriter =
                    mock(SystemTopicClient.Writer.class);
            indexSystemWriter = mock(SystemTopicClient.Writer.class);

            when(serviceFactory.getTxnBufferSnapshotSegmentService()).thenReturn(segmentService);
            when(serviceFactory.getTxnBufferSnapshotIndexService()).thenReturn(indexService);
            when(segmentService.getReferenceWriter(any())).thenReturn(segmentWriter);
            when(indexService.getReferenceWriter(any())).thenReturn(indexWriter);
            when(segmentWriter.getFuture()).thenReturn(CompletableFuture.completedFuture(segmentSystemWriter));
            when(indexWriter.getFuture()).thenReturn(CompletableFuture.completedFuture(indexSystemWriter));

            TransactionBufferSnapshotIndex invalidIndex = new TransactionBufferSnapshotIndex(0, 1, 1, 2, 2);
            TransactionBufferSnapshotIndexesMetadata metadata =
                    new TransactionBufferSnapshotIndexesMetadata(3, 3, Collections.emptyList());
            TransactionBufferSnapshotIndexes indexes =
                    new TransactionBufferSnapshotIndexes(topicName, Collections.singletonList(invalidIndex), metadata);
            tableView = mock(TableView.class);
            when(indexService.getTableView(recoveryExecutor)).thenReturn(tableView);
            when(tableView.readLatest(topicName)).thenReturn(indexes);

            ManagedLedgerImpl managedLedger = mock(ManagedLedgerImpl.class);
            when(topic.getManagedLedger()).thenReturn(managedLedger);
            when(managedLedger.getConfig()).thenReturn(new ManagedLedgerConfig());
            when(managedLedger.getLedgersInfo()).thenReturn(new TreeMap<>());
            when(managedLedger.getProperties()).thenReturn(properties);
            doAnswer(invocation -> {
                AsyncCallbacks.UpdatePropertiesCallback callback = invocation.getArgument(2);
                String key = invocation.getArgument(0);
                String value = invocation.getArgument(1);
                Runnable update = () -> {
                    properties.put(key, value);
                    callback.updatePropertiesComplete(properties, null);
                };
                propertyUpdates.incrementAndGet();
                if (holdPropertyUpdates) {
                    heldPropertyFailures.add(() ->
                            callback.updatePropertiesFailed(new ManagedLedgerException("injected"), null));
                    heldPropertyUpdates.add(update);
                } else {
                    update.run();
                }
                return null;
            }).when(managedLedger).asyncSetProperty(anyString(), anyString(), any(), any());
            when(readOnlyManagedLedger.asyncClose()).thenReturn(CompletableFuture.completedFuture(null));
            when(brokerService.fetchPartitionedTopicMetadataAsync(any()))
                    .thenReturn(CompletableFuture.completedFuture(new PartitionedTopicMetadata()));
            when(brokerService.getManagedLedgerFactoryForTopic(any()))
                    .thenReturn(CompletableFuture.completedFuture(managedLedgerFactory));

            processor = new SnapshotSegmentAbortedTxnProcessorImpl(topic);
        }

        boolean hasProperty() {
            return properties.containsKey(SnapshotSegmentAbortedTxnProcessorImpl.SEGMENTED_SNAPSHOT_PROPERTY_NAME);
        }

        void setSnapshotWithoutSegments() throws Exception {
            when(tableView.readLatest(anyString())).thenReturn(new TransactionBufferSnapshotIndexes("topic",
                    Collections.emptyList(),
                    new TransactionBufferSnapshotIndexesMetadata(3, 3, Collections.emptyList())));
        }

        /** Waits for the next held update of the property and completes it on another thread. */
        CompletableFuture<Void> finishPropertyUpdate(boolean successful) throws Exception {
            Runnable update = heldPropertyUpdates.poll(5, TimeUnit.SECONDS);
            assertNotNull(update);
            Runnable failure = heldPropertyFailures.remove();
            return CompletableFuture.runAsync(successful ? update : failure);
        }

        @Override
        public void close() throws Exception {
            try {
                processor.closeAsync().get(5, TimeUnit.SECONDS);
            } finally {
                recoveryExecutor.shutdownNow();
                assertTrue(recoveryExecutor.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }
}
