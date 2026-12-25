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
package org.apache.pulsar.metadata.impl.oxia;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import io.oxia.client.OxiaClientBuilderImpl;
import io.oxia.client.api.AsyncOxiaClient;
import io.oxia.client.api.OxiaClientBuilder;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;
import org.apache.pulsar.metadata.api.MetadataEventSynchronizer;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.awaitility.Awaitility;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * A store whose start fails after its threads were started has to stop them, and to close the client, since the caller
 * doesn't get a store that it could close.
 */
public class OxiaMetadataStoreFailedStartTest {

    private final CompletableFuture<AsyncOxiaClient> clientFuture = new CompletableFuture<>();
    private Set<Thread> threadsBefore;

    @BeforeMethod
    public void findThreads() {
        threadsBefore = storeThreads();
    }

    private static Set<Thread> storeThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().startsWith("oxia-metadata")).collect(Collectors.toSet());
    }

    private Set<Thread> newThreads() {
        Set<Thread> threads = storeThreads();
        threads.removeAll(threadsBefore);
        return threads;
    }

    private static OxiaMetadataStore start(CompletableFuture<AsyncOxiaClient> clientFuture) throws Exception {
        return start(clientFuture, null);
    }

    private static OxiaMetadataStore start(CompletableFuture<AsyncOxiaClient> clientFuture,
                                           MetadataEventSynchronizer synchronizer) throws Exception {
        OxiaClientBuilderImpl builder = spy((OxiaClientBuilderImpl) OxiaClientBuilder.create("localhost:6648"));
        doReturn(clientFuture).when(builder).asyncClient();
        return new OxiaMetadataStore(identity -> builder,
                MetadataStoreConfig.builder().synchronizer(synchronizer).build());
    }

    @Test
    public void testClientFails() {
        CompletableFuture<AsyncOxiaClient> failed = CompletableFuture.failedFuture(new IllegalStateException("test"));
        assertThatThrownBy(() -> start(failed)).isInstanceOf(ExecutionException.class);
        Awaitility.await().untilAsserted(() -> assertThat(newThreads()).isEmpty());
    }

    @Test
    public void testClientArrivesAfterInterruptedStart() throws Exception {
        AsyncOxiaClient client = mock(AsyncOxiaClient.class);
        CompletableFuture<Throwable> failure = new CompletableFuture<>();
        Thread starting = new Thread(() -> {
            try {
                start(clientFuture);
                failure.complete(null);
            } catch (Throwable t) {
                failure.complete(t);
            }
        });
        starting.start();
        // The threads of the superclass are running, and the constructor waits for the client
        Awaitility.await().until(() -> !newThreads().isEmpty() && clientFuture.getNumberOfDependents() == 1);
        starting.interrupt();
        assertThat(failure.join()).isInstanceOf(InterruptedException.class);
        Awaitility.await().untilAsserted(() -> assertThat(newThreads()).isEmpty());
        verify(client, never()).close();

        clientFuture.complete(client);
        verify(client, timeout(10_000)).close();
    }

    @Test
    public void testInitializationFails() throws Exception {
        AsyncOxiaClient client = mock(AsyncOxiaClient.class);
        doThrow(new IllegalStateException("test")).when(client).notifications(any());
        MetadataEventSynchronizer synchronizer = mock(MetadataEventSynchronizer.class);
        assertThatThrownBy(() -> start(CompletableFuture.completedFuture(client), synchronizer))
                .isInstanceOf(IllegalStateException.class);
        verify(synchronizer, never()).registerSyncListener(any());
        verify(client, timeout(10_000)).close();
        Awaitility.await().untilAsserted(() -> assertThat(newThreads()).isEmpty());
    }
}
