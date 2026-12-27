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
package org.apache.pulsar.metadata.coordination.impl;

import com.google.common.annotations.VisibleForTesting;
import io.oxia.client.api.AsyncOxiaClient;
import io.oxia.client.api.SharedResources;
import io.oxia.client.api.options.GetOption;
import io.oxia.client.api.options.defs.OptionOverrideModificationsCount;
import io.oxia.client.api.options.defs.OptionOverrideVersionId;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import lombok.CustomLog;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.pulsar.metadata.impl.oxia.OxiaMetadataStoreProvider;

/**
 * Coordinates metadata store migration process.
 *
 * <p>The coordinator owns an Oxia client for the target store; {@link #close()} must be called once the
 * coordinator is no longer needed.
 */
@CustomLog
public class MigrationCoordinator implements AutoCloseable {
    private final MetadataStore sourceStore;
    /** The store of this process if it takes part in migrations, or null. */
    private final DualMetadataStore dualStore;
    private final String targetUrl;
    private final AsyncOxiaClient oxiaClient;
    /** The threads and connections of the client, or null if the client was passed in. */
    private final SharedResources oxiaResources;
    private final Duration preparationTimeout;
    private final Duration startTimeout;
    private final long startDeadlineNanos;
    private final MigrationBookieCheck bookieCheck;
    private final AtomicBoolean closed = new AtomicBoolean();

    private static final int MAX_PENDING_OPS = 1000;
    private static final Duration DEFAULT_PREPARATION_TIMEOUT = Duration.ofSeconds(60);
    private static final Duration DEFAULT_START_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration RECOVERY_TIMEOUT = Duration.ofSeconds(10);

    private static final String STATE_CHANGED_MESSAGE =
            "The migration state was changed at the same time, for example by another start."
                    + " Check the migration status.";

    static final String FAILED_BEFORE_MESSAGE = """
            The last migration failed. Before another attempt: \
            1. Read the migration state in ZooKeeper with 'get -s %1$s'. If metadataStoreUrl contains a path, the node \
            is below it. Go on only if the phase is FAILED, and note the dataVersion. \
            2. Restart all processes that use the source metadata store, such as brokers and bookies, because they can \
            still be connected to the old target. Wait until all of them are back. \
            3. Run 'set -v <dataVersion> %1$s {"phase":"NOT_STARTED"}' with the version from before the restarts. If \
            it's refused or its result is unclear, read the state again. With FAILED, start over with step 1. With \
            NOT_STARTED, it has been set back already: make sure that all processes were restarted before that, then \
            start the migration. With any other phase, leave the state alone. \
            Never change the state COMPLETED, and don't delete the node. The next attempt needs an empty Oxia \
            namespace."""
            .formatted(MigrationState.MIGRATION_FLAG_PATH);

    /** This coordinator doesn't run the migration: it can't start in the current state, or the state has changed. */
    public static class MigrationRefusedException extends MetadataStoreException {
        MigrationRefusedException(String message) {
            super(message);
        }
    }

    /** The migration wasn't started in time, and this coordinator doesn't start it later. */
    public static class MigrationStartTimeoutException extends MetadataStoreException {
        MigrationStartTimeoutException(Duration timeout) {
            super("The migration wasn't started, because the source or the target metadata store didn't answer within "
                    + timeout.toSeconds() + " seconds");
        }
    }

    public MigrationCoordinator(MetadataStore sourceStore, String targetUrl) throws MetadataStoreException {
        this(sourceStore, targetUrl, DEFAULT_PREPARATION_TIMEOUT);
    }

    @VisibleForTesting
    static MigrationCoordinator withStartTimeout(MetadataStore sourceStore, String targetUrl, Duration startTimeout)
            throws MetadataStoreException {
        return withStartTimeout(sourceStore, targetUrl, startTimeout, false);
    }

    /**
     * Create a coordinator for a migration that has to start within a time limit, which begins now.
     *
     * @param brokerUsesOtherDriver whether the BookKeeper client of this broker uses another metadata driver than
     *                              Pulsar's. Then the source must not have any bookies.
     * @throws MigrationStartTimeoutException if the target can't be reached in time
     */
    public static MigrationCoordinator withStartTimeout(MetadataStore sourceStore, String targetUrl,
                                                        Duration startTimeout, boolean brokerUsesOtherDriver)
            throws MetadataStoreException {
        return new MigrationCoordinator(sourceStore, targetUrl, DEFAULT_PREPARATION_TIMEOUT, startTimeout,
                brokerUsesOtherDriver, null);
    }

    @VisibleForTesting
    public MigrationCoordinator(MetadataStore sourceStore, String targetUrl, Duration preparationTimeout)
            throws MetadataStoreException {
        this(sourceStore, targetUrl, preparationTimeout, DEFAULT_START_TIMEOUT, null);
    }

    @VisibleForTesting
    MigrationCoordinator(MetadataStore sourceStore, String targetUrl, Duration preparationTimeout,
                         Duration startTimeout, AsyncOxiaClient oxiaClient) throws MetadataStoreException {
        this(sourceStore, targetUrl, preparationTimeout, startTimeout, false, oxiaClient);
    }

    /**
     * @param oxiaClient the Oxia client for the target store, or {@code null} to create one from {@code targetUrl}.
     *                   The coordinator takes ownership of the client and closes it in {@link #close()}.
     */
    private MigrationCoordinator(MetadataStore sourceStore, String targetUrl, Duration preparationTimeout,
                                 Duration startTimeout, boolean brokerUsesOtherDriver,
                                 AsyncOxiaClient oxiaClient) throws MetadataStoreException {
        // Work on the source store directly: a DualMetadataStore rejects writes while the migration is in progress, and
        // the coordinator has to keep updating the migration state
        this.dualStore = sourceStore instanceof DualMetadataStore store ? store : null;
        this.sourceStore = dualStore != null ? dualStore.getSourceStore() : sourceStore;
        this.targetUrl = targetUrl;
        this.preparationTimeout = preparationTimeout;
        this.startTimeout = startTimeout;
        this.startDeadlineNanos = System.nanoTime() + startTimeout.toNanos();

        if (!targetUrl.startsWith("oxia://")) {
            throw new MetadataStoreException("Expected target metadata store to be Oxia");
        }

        // Create the client last, so that no client is leaked if a check above fails
        if (oxiaClient != null) {
            this.oxiaResources = null;
            this.oxiaClient = oxiaClient;
            this.bookieCheck = new MigrationBookieCheck(this.sourceStore, oxiaClient, brokerUsesOtherDriver);
            return;
        }
        this.oxiaResources = SharedResources.builder().build();
        try {
            this.oxiaClient = new OxiaMetadataStoreProvider().getOxiaClient(targetUrl, oxiaResources, startTimeout);
        } catch (Throwable t) {
            oxiaResources.close();
            if (t.getCause() instanceof TimeoutException) {
                throw new MigrationStartTimeoutException(startTimeout);
            }
            throw t;
        }
        this.bookieCheck = new MigrationBookieCheck(this.sourceStore, this.oxiaClient, brokerUsesOtherDriver);
    }

    /**
     * Close the Oxia client of the target store. Calling this method more than once has no effect.
     */
    @Override
    public void close() throws MetadataStoreException {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            oxiaClient.close();
        } catch (Exception e) {
            throw new MetadataStoreException(e);
        } finally {
            if (oxiaResources != null) {
                oxiaResources.close();
            }
        }
    }

    /**
     * Start the migration process and wait for its end.
     *
     * @throws MigrationRefusedException if the migration can't start in the current state
     * @throws Exception if migration fails
     */
    public void startMigration() throws Exception {
        startMigration(() -> { });
    }

    /**
     * Start the migration process and wait for its end.
     *
     * @param onStarted called once the migration has started. It isn't called if the start fails or is refused.
     * @throws MigrationRefusedException if the migration can't start in the current state
     * @throws Exception if migration fails
     */
    public void startMigration(Runnable onStarted) throws Exception {
        log.info("=== Starting Migration ===");
        log.info().attr("source", sourceStore.getClass().getSimpleName()).log("Source (current)");
        log.info().attr("target", targetUrl).log("Target");

        // 1. Create migration flag. If another migration is already in progress, this fails without
        // affecting the existing migration state.
        long version = setInitialMigrationPhase();
        onStarted.run();

        // 2. Wait for participants to prepare
        version = runStep(version, () -> {
            waitForPreparation();
            bookieCheck.checkRegisteredInTarget();
        }, MigrationPhase.COPYING);

        // 3. Copy persistent data and set state to completed
        runStep(version, this::copyPersistentData, MigrationPhase.COMPLETED);

        log.info("=== Migration Complete ===");
    }

    /**
     * @return the version of the state that was written
     */
    private long setInitialMigrationPhase() throws MetadataStoreException {
        try {
            Optional<GetResult> existing = awaitBeforeStart(sourceStore.get(MigrationState.MIGRATION_FLAG_PATH));
            Optional<Long> expectedVersion;
            if (existing.isEmpty()) {
                // Create-only, to guard against concurrent migration starts
                expectedVersion = Optional.of(-1L);
            } else {
                MigrationState currentState = ObjectMapperFactory.getMapper().reader()
                        .readValue(existing.get().getValue(), MigrationState.class);
                expectedVersion = switch (currentState.getPhase()) {
                    // The expected version guards against concurrent migration starts
                    case NOT_STARTED -> Optional.of(existing.get().getStat().getVersion());
                    // Processes that took part keep their connection to the old target until they are restarted, and
                    // the coordinator can't find out whether they were
                    case FAILED -> throw new MigrationRefusedException(FAILED_BEFORE_MESSAGE);
                    case PREPARATION, COPYING -> throw new MigrationRefusedException(
                            "Migration is already in progress (phase: " + currentState.getPhase() + ")");
                    case COMPLETED -> throw new MigrationRefusedException("Migration has already been completed");
                };
            }

            if (dualStore != null && dualStore.hasTargetStore()) {
                throw new MigrationRefusedException("This process is connected to the target of another migration."
                        + " Check the migration status. If no migration is running, restart all processes that use the"
                        + " source metadata store, such as brokers and bookies, before another attempt.");
            }

            // Before the bookies, since their operators would otherwise prepare them for nothing
            new MigrationDistributedLogCheck(sourceStore).checkBeforeStart(startDeadlineNanos);
            checkBookies(expectedVersion.get());

            // Check the target between the read of the state and the write on its version. Another attempt that writes
            // to the target meanwhile also changes the state, so this one is refused then.
            checkTargetIsEmpty();
            if (System.nanoTime() - startDeadlineNanos >= 0) {
                throw new MigrationStartTimeoutException(startTimeout);
            }

            return writePhase(MigrationPhase.PREPARATION, expectedVersion).get().getVersion();
        } catch (MetadataStoreException e) {
            throw e;
        } catch (TimeoutException e) {
            throw new MigrationStartTimeoutException(startTimeout);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof MetadataStoreException.BadVersionException) {
                // It can also be this coordinator's own write, if the source store repeated it after a lost response
                throw new MigrationRefusedException(STATE_CHANGED_MESSAGE);
            }
            throw new MetadataStoreException(e);
        } catch (Exception e) {
            throw new MetadataStoreException(e);
        }
    }

    private void checkBookies(long stateVersion) throws ExecutionException, InterruptedException, TimeoutException,
            MetadataStoreException {
        try {
            bookieCheck.checkBeforeStart(startDeadlineNanos);
        } catch (MigrationRefusedException e) {
            // In another migration that has started meanwhile, the participants disappear when they are prepared
            awaitBeforeStart(sourceStore.sync(MigrationState.MIGRATION_FLAG_PATH));
            long currentVersion = awaitBeforeStart(sourceStore.get(MigrationState.MIGRATION_FLAG_PATH))
                    .map(state -> state.getStat().getVersion()).orElse(-1L);
            if (currentVersion != stateVersion) {
                throw new MigrationRefusedException(STATE_CHANGED_MESSAGE);
            }
            throw e;
        }
    }

    /** The copy doesn't delete anything, so nodes that are already in the target would become metadata, too. */
    private void checkTargetIsEmpty() throws ExecutionException, InterruptedException, MetadataStoreException {
        // The first key from "/" on. A list of the first level could miss nodes, since a node can be left without its
        // parents.
        var first = awaitBeforeStart(
                oxiaClient.get("/", Set.of(GetOption.ComparisonCeiling, GetOption.ExcludeValue)));
        // Don't check for a leading slash: a key that isn't from Pulsar can come before a node that is left over
        if (first != null) {
            throw new MigrationRefusedException("The target isn't empty, it contains for example " + first.key()
                    + ". The migration wasn't started. Use an empty Oxia namespace of its own. After a failed"
                    + " migration, restart all processes that use the source metadata store before trying again,"
                    + " also with another target.");
        }
    }

    private <T> T awaitBeforeStart(CompletableFuture<T> future)
            throws ExecutionException, InterruptedException, MigrationStartTimeoutException {
        try {
            return future.get(startDeadlineNanos - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException e) {
            throw new MigrationStartTimeoutException(startTimeout);
        }
    }

    private CompletableFuture<Stat> writePhase(MigrationPhase phase, Optional<Long> expectedVersion)
            throws IOException {
        return sourceStore.put(MigrationState.MIGRATION_FLAG_PATH, ObjectMapperFactory.getMapper().writer()
                .writeValueAsBytes(new MigrationState(phase, targetUrl)), expectedVersion);
    }

    private interface Step {
        void run() throws Exception;
    }

    /**
     * Run a step of the migration and write the phase that follows it.
     *
     * @param version the version of the state that this attempt wrote last
     * @return the version of the state with the next phase
     */
    private long runStep(long version, Step step, MigrationPhase nextPhase) throws Exception {
        MigrationPhase unconfirmedPhase = null;
        try {
            step.run();
            unconfirmedPhase = nextPhase;
            return writePhase(nextPhase, Optional.of(version)).get().getVersion();
        } catch (Exception e) {
            return recover(version, unconfirmedPhase, e);
        }
    }

    /**
     * Mark the migration as failed, unless the write that failed was stored. That happens for example when its response
     * is lost. If it was {@link MigrationPhase#COMPLETED}, participants may already use the target store, and sending
     * them back to the source store would lose what they have written since.
     *
     * <p>Every write is conditional on the previous one of this attempt, so its next write is stored at the next
     * version. A state at any other version was written by somebody else, for example by a later attempt, and is kept.
     *
     * @param stateVersion     the version of the state that this attempt wrote last
     * @param unconfirmedPhase the phase whose write failed, or null if something else failed
     * @return the version of the state with the unconfirmed phase, if it was stored and the migration can go on
     * @throws Exception the failure, if the migration is marked as failed. If it's not known how the
     *                   migration ended, a {@link MetadataStoreException} that says so.
     */
    private long recover(long stateVersion, MigrationPhase unconfirmedPhase, Exception failure)
            throws Exception {
        log.warn().attr("unconfirmedPhase", unconfirmedPhase).exception(failure)
                .log("A migration step failed, checking the migration state");
        long deadline = System.nanoTime() + RECOVERY_TIMEOUT.toNanos();
        Backoff backoff = Backoff.builder().initialDelay(Duration.ofMillis(100)).maxBackoff(Duration.ofSeconds(1))
                .mandatoryStop(RECOVERY_TIMEOUT).build();
        boolean interrupted = failure instanceof InterruptedException;
        MigrationPhase outcome = null;
        MigrationState foreignState = null;
        Exception lastError = null;
        boolean waitBeforeRetry = false;
        while (outcome == null && foreignState == null && System.nanoTime() < deadline) {
            try {
                if (waitBeforeRetry) {
                    waitBeforeRetry = false;
                    TimeUnit.NANOSECONDS.sleep(Math.min(backoff.next().toNanos(), deadline - System.nanoTime()));
                    continue;
                }
                // Without the sync, the read could return an older state
                callUntil(deadline, () -> sourceStore.sync(MigrationState.MIGRATION_FLAG_PATH));
                GetResult current = callUntil(deadline, () -> sourceStore.get(MigrationState.MIGRATION_FLAG_PATH))
                        .orElse(null);
                MigrationState state = current == null ? MigrationState.NOT_STARTED : ObjectMapperFactory.getMapper()
                        .reader().readValue(current.getValue(), MigrationState.class);
                long version = current == null ? -1 : current.getStat().getVersion();
                boolean written = version == stateVersion + 1 && targetUrl.equals(state.getTargetUrl())
                        && (state.getPhase() == unconfirmedPhase || state.getPhase() == MigrationPhase.FAILED);
                if (version != stateVersion && !written) {
                    foreignState = state;
                    continue;
                }
                stateVersion = version;
                if (written && (state.getPhase() != MigrationPhase.COPYING || !interrupted)) {
                    outcome = state.getPhase();
                } else {
                    callUntil(deadline, () -> writePhase(MigrationPhase.FAILED, Optional.of(version)));
                    outcome = MigrationPhase.FAILED;
                }
            } catch (InterruptedException e) {
                // Finish the recovery nevertheless, it takes a limited time
                interrupted = true;
            } catch (Exception e) {
                log.warn().exception(e).log("Failed to check or update the migration state");
                lastError = e;
                waitBeforeRetry = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }

        if (outcome == MigrationPhase.FAILED) {
            log.error().exception(failure).log("Migration failed");
            throw failure;
        } else if (outcome == null) {
            MetadataStoreException unclear = new MetadataStoreException("The outcome of the migration is unclear: "
                    + (foreignState != null ? "its state was changed by somebody else, to " + foreignState
                    : "its state couldn't be read or updated"), failure);
            if (lastError != null) {
                unclear.addSuppressed(lastError);
            }
            throw unclear;
        }
        log.info().attr("phase", outcome).log("The migration phase was stored although its write failed");
        return stateVersion;
    }

    private static <T> T callUntil(long deadline, Callable<CompletableFuture<T>> operation) throws Exception {
        if (System.nanoTime() >= deadline) {
            throw new TimeoutException("No time left to check or update the migration state");
        }
        return operation.call().get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
    }

    private void waitForPreparation() throws Exception {
        log.info("Waiting for all participants to prepare...");

        long deadline = System.currentTimeMillis() + preparationTimeout.toMillis();
        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofMillis(100))
                .mandatoryStop(Duration.ofSeconds(60))
                .maxBackoff(Duration.ofSeconds(60)).build();
        while (true) {
            List<String> pending = sourceStore.getChildren(MigrationState.PARTICIPANTS_PATH).get();
            if (pending.isEmpty()) {
                log.info("All migration participants ready");
                return;
            }

            if (System.currentTimeMillis() >= deadline) {
                log.error().attr("pendingParticipants", pending)
                        .log("Failed to wait for all participants to prepare");
                throw new MetadataStoreException(
                        "Timed out waiting for migration participants to prepare: " + pending);
            }

            log.info().attr("pending", pending).log("Waiting for participants to prepare");
            Thread.sleep(backoff.next().toMillis());
        }
    }

    private void copyPersistentData() throws Exception {
        log.info("Starting persistent data copy...");

        AtomicLong copiedCount = new AtomicLong(0);
        Semaphore semaphore = new Semaphore(MAX_PENDING_OPS);
        AtomicReference<Throwable> exception = new AtomicReference<>();

        // Bootstrap first level
        BlockingQueue<String> workQueue = new LinkedBlockingQueue<>(getChildren("/").get());

        while (true) {
            String path = workQueue.poll(1, TimeUnit.SECONDS);
            if (path == null) {
                // Wait until all pending ops are done
                if (semaphore.availablePermits() != MAX_PENDING_OPS) {
                    continue;
                } else {
                    break;
                }
            }

            if (path.equals(MigrationState.COORDINATOR_PATH)
                    || path.startsWith(MigrationState.COORDINATOR_PATH + "/")) {
                // The migration coordination state is only meaningful in the source store. Copying it
                // would leave a permanently stale migration flag in the target store.
                continue;
            }

            semaphore.acquire();
            copy(path).whenComplete((res, e) -> {
                semaphore.release();
                if (e != null) {
                    exception.compareAndSet(null, e);
                }

                copiedCount.incrementAndGet();
            });

            semaphore.acquire();
            getChildren(path).whenComplete((res, e) -> {
                if (e != null) {
                    exception.compareAndSet(null, e);
                } else {
                    workQueue.addAll(res);
                }

                semaphore.release();
            });

            if (exception.get() != null) {
                break;
            }
        }

        if (exception.get() != null) {
            throw new Exception(exception.get());
        }

        log.info().attr("totalRecords", copiedCount.get()).log("All data copied");
    }

    private CompletableFuture<List<String>> getChildren(String parent) {
        return sourceStore.getChildren(parent)
                .thenApply(list -> list.stream().map(x -> {
                    if ("/".equals(parent)) {
                        return "/" + x;
                    } else {
                        return parent + "/" + x;
                    }
                }).toList());
    }

    private CompletableFuture<Void> copy(String path) {
        return sourceStore.get(path)
                .thenCompose(ogr -> {
                    if (ogr.isPresent()) {
                        var gr = ogr.get();
                        if (gr.getStat().isEphemeral()) {
                            // Ignore ephemeral at this point
                            return CompletableFuture.completedFuture(null);
                        } else {
                            return oxiaClient.put(path, gr.getValue(),
                                    Set.of(new OptionOverrideVersionId(gr.getStat().getVersion()),
                                            new OptionOverrideModificationsCount(gr.getStat().getVersion())
                                    )
                            ).thenRun(() -> log.debug().attr("path", path).log("--- Copied"));
                        }
                    } else {
                        return CompletableFuture.completedFuture(null);
                    }
                }).thenApply(x -> null);
    }
}
