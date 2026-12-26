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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.transaction.TransactionBuilderImpl;
import org.apache.pulsar.client.impl.transaction.TransactionCoordinatorClientImpl;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;

/** A V5 transaction on a real v4 one, whose coordinator and timeout the test controls. */
final class TestTransaction {
    final TransactionCoordinatorClientImpl coordinator = mock(TransactionCoordinatorClientImpl.class);
    /** The coordinator's answers to the next commit and abort. */
    volatile CompletableFuture<Void> commitResult = CompletableFuture.completedFuture(null);
    volatile CompletableFuture<Void> abortResult = CompletableFuture.completedFuture(null);
    /** The coordinator's answers to the registration of topics; it answers for the others right away. */
    final Map<String, CompletableFuture<Void>> registrations = new ConcurrentHashMap<>();
    final TransactionV5 txn;
    private final AtomicBoolean timeoutCancelled = new AtomicBoolean();
    private TimerTask timeout;

    TestTransaction() {
        PulsarClientImpl client = mock(PulsarClientImpl.class);
        Timer timer = mock(Timer.class);
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setEnableTransaction(true);
        when(client.getConfiguration()).thenReturn(conf);
        when(client.getTransactionCoordinatorClient()).thenReturn(coordinator);
        when(client.getTimer()).thenReturn(timer);
        when(timer.newTimeout(any(), anyLong(), any())).thenAnswer(invocation -> {
            timeout = invocation.getArgument(0);
            Timeout handle = mock(Timeout.class);
            when(handle.cancel()).thenAnswer(__ -> timeoutCancelled.compareAndSet(false, true));
            return handle;
        });
        when(coordinator.newTransactionAsync(anyLong(), any()))
                .thenReturn(CompletableFuture.completedFuture(new TxnID(1, 2)));
        when(coordinator.addPublishPartitionToTxnAsync(any(), any())).thenAnswer(invocation -> {
            List<String> topics = invocation.getArgument(1);
            return registrations.getOrDefault(topics.get(0), CompletableFuture.completedFuture(null));
        });
        when(coordinator.commitAsync(any())).thenAnswer(__ -> commitResult);
        when(coordinator.abortAsync(any())).thenAnswer(__ -> abortResult);
        txn = new TransactionV5((TransactionImpl) new TransactionBuilderImpl(client, coordinator).build().join());
    }

    /** The transaction times out, unless a commit or an abort has cancelled that. */
    void timeOut() {
        if (!timeoutCancelled.get()) {
            try {
                timeout.run(null);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }
}
