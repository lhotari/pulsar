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
package org.apache.pulsar.broker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class BrokerShutdownTest {
    @Test
    public void blockedServiceCloseDoesNotBlockSessions() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch exited = new CountDownLatch(1);
        AtomicInteger sessionsClosed = new AtomicInteger();
        CompletableFuture<Void> result = new CompletableFuture<>();
        BrokerShutdown shutdown = new BrokerShutdown(500, result, () -> {
            sessionsClosed.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }, () -> { });
        shutdown.start(() -> {
            entered.countDown();
            try {
                release.await();
                return CompletableFuture.completedFuture(null);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return CompletableFuture.failedFuture(e);
            } finally {
                exited.countDown();
            }
        });
        try {
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(TimeoutException.class);
            assertThat(sessionsClosed).hasValue(1);
            assertThat(shutdown.remainingServiceCloseNanos()).isZero();
        } finally {
            release.countDown();
            assertThat(exited.await(5, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(sessionsClosed).hasValue(1);
    }

    @Test
    public void hungSessionCloseIsBounded() {
        CountDownLatch attempted = new CountDownLatch(1);
        CompletableFuture<Void> result = new CompletableFuture<>();
        BrokerShutdown shutdown = new BrokerShutdown(500, result, () -> {
            attempted.countDown();
            return new CompletableFuture<>();
        }, () -> { });
        shutdown.start(() -> CompletableFuture.completedFuture(null));
        assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(TimeoutException.class);
        assertThat(attempted.getCount()).isZero();
    }

    @Test
    public void failureStillClosesSessions() {
        AtomicInteger sessionsClosed = new AtomicInteger();
        IllegalStateException failure = new IllegalStateException("injected close failure");
        CompletableFuture<Void> result = new CompletableFuture<>();
        BrokerShutdown shutdown = new BrokerShutdown(5000, result, () -> {
            sessionsClosed.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }, () -> { });
        shutdown.start(() -> {
            throw failure;
        });
        assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS)).hasCause(failure);
        assertThat(sessionsClosed).hasValue(1);
    }

    @Test
    public void healthyShutdownKeepsSessionsUntilServicesClose() throws Exception {
        CompletableFuture<Void> services = new CompletableFuture<>();
        AtomicInteger sessionsClosed = new AtomicInteger();
        CompletableFuture<Void> result = new CompletableFuture<>();
        BrokerShutdown shutdown = new BrokerShutdown(5000, result, () -> {
            sessionsClosed.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }, () -> { });
        shutdown.start(() -> services);
        assertThat(result).isNotDone();
        assertThat(sessionsClosed).hasValue(0);
        services.complete(null);
        result.get(5, TimeUnit.SECONDS);
        assertThat(sessionsClosed).hasValue(1);
    }

    @Test
    public void nonPositiveTimeoutDisablesDeadline() throws Exception {
        for (long timeout : new long[]{0, -1}) {
            CompletableFuture<Void> services = new CompletableFuture<>();
            CompletableFuture<Void> result = new CompletableFuture<>();
            BrokerShutdown shutdown = new BrokerShutdown(timeout, result,
                    () -> CompletableFuture.completedFuture(null),
                    () -> { });
            shutdown.start(() -> services);
            assertThat(shutdown.remainingServiceCloseNanos()).isEqualTo(Long.MAX_VALUE);
            assertThat(result).isNotDone();
            services.complete(null);
            result.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void servicesClosedInTimeAreNotReportedAsTimedOut() throws Exception {
        CompletableFuture<Void> result = new CompletableFuture<>();
        CompletableFuture<Void> sessionsClosed = new CompletableFuture<>();
        BrokerShutdown shutdown = new BrokerShutdown(5000, result, () -> sessionsClosed, () -> { });
        shutdown.start(() -> CompletableFuture.completedFuture(null));
        // closing the sessions goes on when the time for closing the services, 4 seconds, is over
        assertThatThrownBy(() -> result.get(4200, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
        assertThat(result).isNotDone();
        sessionsClosed.complete(null);
        result.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void closesStillRunningAtTheEndAreCancelled() {
        CompletableFuture<Void> result = new CompletableFuture<>();
        CompletableFuture<Void> services = new CompletableFuture<>();
        BrokerShutdown shutdown = new BrokerShutdown(500, result, () -> CompletableFuture.completedFuture(null),
                () -> { });
        shutdown.start(() -> services);
        assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(TimeoutException.class);
        Awaitility.await().untilAsserted(() -> assertThat(services).isCancelled());
    }

    @Test
    public void cancellingTheResultStillClosesSessions() throws Exception {
        CompletableFuture<Void> result = new CompletableFuture<>();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger sessionsClosed = new AtomicInteger();
        BrokerShutdown shutdown = new BrokerShutdown(60_000, result, () -> {
            sessionsClosed.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }, () -> { });
        shutdown.start(() -> {
            entered.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return CompletableFuture.completedFuture(null);
        });
        try {
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            result.cancel(false);
            assertThat(sessionsClosed).hasValue(1);
            assertThat(shutdown.remainingServiceCloseNanos()).isZero();
        } finally {
            release.countDown();
        }
    }
}
