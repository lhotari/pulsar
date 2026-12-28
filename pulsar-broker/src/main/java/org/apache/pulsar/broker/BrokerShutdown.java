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

import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import lombok.CustomLog;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.ThreadDumpUtil;

/**
 * The deadline of a broker's shutdown. A part of the time is reserved for closing the metadata store sessions: when the
 * services haven't closed by then, or have failed to close, the sessions are closed nevertheless. The deadline is
 * watched by a thread of its own, since any thread or lock of the broker can be what the shutdown is stuck on.
 */
@CustomLog
final class BrokerShutdown {
    private static final long MAX_SESSION_CLOSE_NANOS = TimeUnit.SECONDS.toNanos(5);

    private final long startNanos = System.nanoTime();
    // Long.MAX_VALUE when there is no deadline
    private final long timeoutNanos;
    private final long sessionCloseNanos;
    private final CompletableFuture<Void> closeFuture;
    private final Supplier<CompletableFuture<Void>> closeSessions;
    private final Runnable onClosed;
    private final AtomicBoolean closingSessions = new AtomicBoolean();

    /**
     * @param timeoutMs     the time for the whole shutdown, or no deadline if it isn't positive
     * @param closeFuture   completed when the shutdown has ended or its time is over
     * @param closeSessions stops serving and starts closing the metadata store sessions; must not block
     * @param onClosed      called before closeFuture is completed
     */
    BrokerShutdown(long timeoutMs, CompletableFuture<Void> closeFuture,
                   Supplier<CompletableFuture<Void>> closeSessions, Runnable onClosed) {
        this.timeoutNanos = timeoutMs > 0 ? TimeUnit.MILLISECONDS.toNanos(timeoutMs) : Long.MAX_VALUE;
        this.sessionCloseNanos = sessionCloseNanos(timeoutMs);
        this.closeFuture = closeFuture;
        this.closeSessions = closeSessions;
        this.onClosed = onClosed;
    }

    /** The time reserved for closing the metadata store sessions: 20% of the timeout, at most 5 seconds. */
    static long sessionCloseNanos(long timeoutMs) {
        return timeoutMs > 0 ? Math.min(MAX_SESSION_CLOSE_NANOS, TimeUnit.MILLISECONDS.toNanos(timeoutMs) / 5)
                : MAX_SESSION_CLOSE_NANOS;
    }

    void start(Supplier<CompletableFuture<Void>> closeServices) {
        if (timeoutNanos != Long.MAX_VALUE) {
            // two threads, so that a blocked log or thread dump can't delay the end
            ScheduledThreadPoolExecutor watchdog = new ScheduledThreadPoolExecutor(2,
                    runnable -> newDaemonThread("pulsar-shutdown-watchdog", runnable));
            watchdog.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
            watchdog.schedule(() -> {
                if (closeSessions(timeoutException("closing the broker's services"))) {
                    log.warn().log("The broker's services didn't close in time; closing the metadata store sessions");
                    log.info(ThreadDumpUtil.buildThreadDiagnosticString());
                }
            }, remainingServiceCloseNanos(), TimeUnit.NANOSECONDS);
            watchdog.schedule(() -> complete(timeoutException("closing the metadata store sessions")),
                    remainingNanos(), TimeUnit.NANOSECONDS);
            closeFuture.whenComplete((__, ___) -> watchdog.shutdown());
        }
        // also when a caller cancels the future: nothing would limit the shutdown then
        closeFuture.whenComplete((__, error) -> closeSessions(error));
        newDaemonThread("pulsar-shutdown", () -> {
            CompletableFuture<Void> servicesClosed = FutureUtil.supplySafely(closeServices);
            servicesClosed.whenComplete((__, error) -> closeSessions(error));
            // makes the executors that are still shutting down gracefully stop at once
            FutureUtil.whenCancelledOrTimedOut(closeFuture, () -> servicesClosed.cancel(false));
        }).start();
    }

    /** The time left for unloading the bundles and closing the services, or Long.MAX_VALUE without a deadline. */
    long remainingServiceCloseNanos() {
        if (closingSessions.get()) {
            return 0;
        }
        return timeoutNanos == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(0, remainingNanos() - sessionCloseNanos);
    }

    /** The {@link System#nanoTime()} at which the time is over, or empty without a deadline. */
    OptionalLong deadlineNanos() {
        return timeoutNanos == Long.MAX_VALUE ? OptionalLong.empty() : OptionalLong.of(startNanos + timeoutNanos);
    }

    private long remainingNanos() {
        return Math.max(0, timeoutNanos - (System.nanoTime() - startNanos));
    }

    /** Only the first call has an effect, so that the deadline can't fail services that have closed just in time. */
    private boolean closeSessions(Throwable serviceCloseError) {
        if (!closingSessions.compareAndSet(false, true)) {
            return false;
        }
        FutureUtil.supplySafely(closeSessions)
                .whenComplete((__, error) -> complete(serviceCloseError != null ? serviceCloseError : error));
        return true;
    }

    private void complete(Throwable error) {
        onClosed.run();
        if (error == null) {
            closeFuture.complete(null);
        } else {
            closeFuture.completeExceptionally(error);
        }
    }

    private static TimeoutException timeoutException(String phase) {
        return FutureUtil.createTimeoutException("Timeout in close while " + phase, BrokerShutdown.class, "start");
    }

    static Thread newDaemonThread(String name, Runnable runnable) {
        Thread thread = new Thread(runnable, name);
        thread.setDaemon(true);
        return thread;
    }
}
