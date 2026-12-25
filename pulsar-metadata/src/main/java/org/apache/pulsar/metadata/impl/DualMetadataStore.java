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
package org.apache.pulsar.metadata.impl;

import com.fasterxml.jackson.core.type.TypeReference;
import com.google.common.annotations.VisibleForTesting;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import lombok.CustomLog;
import lombok.Getter;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataCacheConfig;
import org.apache.pulsar.metadata.api.MetadataEvent;
import org.apache.pulsar.metadata.api.MetadataEventSynchronizer;
import org.apache.pulsar.metadata.api.MetadataSerde;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreLifecycle;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.OptionsHelper;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;

/**
 * Wrapper around a metadata store that provides transparent migration capability.
 *
 * <p>When migration is not active, all operations are forwarded to the source store.
 * When migration starts (detected via flag in source store), this wrapper:
 * <ul>
 *   <li>Initializes connection to target store</li>
 *   <li>Recreates ephemeral nodes in target store</li>
 *   <li>Routes reads/writes based on migration phase</li>
 * </ul>
 */
@CustomLog
public class DualMetadataStore implements MetadataStoreExtended {

    @Getter
    final MetadataStoreExtended sourceStore;
    volatile MetadataStoreExtended targetStore = null;

    private volatile MigrationState migrationState = MigrationState.NOT_STARTED;
    private final Object migrationLock = new Object();
    private volatile boolean closed;

    // The constructor makes the first check of the migration state, and this thread all the later ones, one after
    // the other. The queue has a single place, so the requests that arrive during a check result in one more check.
    @VisibleForTesting
    final Thread migrationStateChecker;
    private final BlockingQueue<Boolean> checkRequests = new ArrayBlockingQueue<>(1);
    // The migration flag that was handled last, empty if there was none, or null before the first check
    private Optional<FlagVersion> handledFlag;
    // The last creation of the participant node. It can still be under way after a check has given up waiting for it.
    private volatile CompletableFuture<?> participantCreation = CompletableFuture.completedFuture(null);
    // Whether the switch to the target store was announced. Only used by the constructor and the executor.
    private boolean completionHandled;
    private static final Duration SOURCE_STORE_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration TARGET_STORE_RETRY_DELAY = Duration.ofSeconds(1);

    private final MetadataStoreConfig config;
    // The name is chosen here instead of using a sequential node: a create that is repeated after a lost answer can't
    // leave a second node, which would never be deleted, so that every migration would wait for it in vain.
    private final String participantId = MigrationState.PARTICIPANTS_PATH + "/id-" + UUID.randomUUID();
    private final Set<String> localEphemeralPaths = ConcurrentHashMap.newKeySet();
    private final Map<EphemeralAcquisition, CompletableFuture<Void>> targetEphemeralCopies = new ConcurrentHashMap<>();

    private record EphemeralAcquisition(String path, ByteBuffer value) {
        private EphemeralAcquisition(String path, byte[] value) {
            this(path, ByteBuffer.wrap(value.clone()).asReadOnlyBuffer());
        }
    }

    /** The versions of a flag that was deleted and created again start at 0 again, so they need the creation time. */
    private record FlagVersion(long version, long creationTimestamp) {
    }

    private final ScheduledExecutorService executor;
    private final Runnable cancelMigrationEventsListener;
    private final Runnable cancelMigrationSessionListener;

    private final Set<ListenerRegistration<Notification>> listeners = ConcurrentHashMap.newKeySet();
    private final Set<ListenerRegistration<SessionEvent>> sessionListeners = ConcurrentHashMap.newKeySet();

    /**
     * A listener registered before the migration completed. It's registered with the source store, and with the
     * target store when the migration completes, so unregistering it has to cancel both registrations.
     */
    private static final class ListenerRegistration<T> {
        private final Consumer<T> listener;
        private final Set<ListenerRegistration<T>> registrations;
        private Runnable cancelSourceRegistration;
        private Runnable cancelTargetRegistration;
        private boolean cancelled;

        private ListenerRegistration(Consumer<T> listener, Set<ListenerRegistration<T>> registrations) {
            this.listener = listener;
            this.registrations = registrations;
        }

        private synchronized void registerWithSource(Function<Consumer<T>, Runnable> register) {
            if (!cancelled) {
                cancelSourceRegistration = register.apply(listener);
            }
        }

        private synchronized void registerWithTarget(Function<Consumer<T>, Runnable> register) {
            if (!cancelled && cancelTargetRegistration == null) {
                cancelTargetRegistration = register.apply(listener);
            }
        }

        private void accept(T event) {
            listener.accept(event);
        }

        private synchronized void cancel() {
            if (cancelled) {
                return;
            }
            cancelled = true;
            registrations.remove(this);
            if (cancelSourceRegistration != null) {
                cancelSourceRegistration.run();
            }
            if (cancelTargetRegistration != null) {
                cancelTargetRegistration.run();
            }
        }
    }

    private final AtomicInteger pendingSourceWrites = new AtomicInteger();

    private final Set<DualMetadataCache<?>> caches = ConcurrentHashMap.newKeySet();

    private static final IllegalStateException READ_ONLY_STATE_EXCEPTION =
            new IllegalStateException("Write operations not allowed during migrations");

    /** Returns the current migration phase used to route metadata operations. */
    public MigrationPhase getMigrationPhase() {
        return migrationState.getPhase();
    }

    public DualMetadataStore(MetadataStore sourceStore, MetadataStoreConfig config) throws MetadataStoreException {
        this.sourceStore = (MetadataStoreExtended) sourceStore;
        this.config = config;
        this.executor = new ScheduledThreadPoolExecutor(1,
                new DefaultThreadFactory("pulsar-dual-metadata-store", true));

        if (sourceStore instanceof MetadataStoreLifecycle msl) {
            msl.initializeCluster();
        }

        // Listen before the first read, so that no change of the migration state is missed in between
        cancelMigrationEventsListener = this.sourceStore.registerCancellableListener(notification -> {
            if (MigrationState.MIGRATION_FLAG_PATH.equals(notification.getPath())) {
                checkRequests.offer(true);
            }
        });
        // The notifications of a lost connection aren't repeated, and an expired session takes the participant node
        // with it. A new session sends both events, and it only gets notifications again before the second one.
        cancelMigrationSessionListener = this.sourceStore.registerCancellableSessionListener(event -> {
            // After a completed migration, the source store is no longer needed
            if ((event == SessionEvent.Reconnected || event == SessionEvent.SessionReestablished)
                    && migrationState.getPhase() != MigrationPhase.COMPLETED) {
                checkRequests.offer(true);
            }
        });

        try {
            checkMigrationState();
            if (migrationState.getPhase() == MigrationPhase.COMPLETED) {
                initializeTargetStore(migrationState.getTargetUrl());
                completionHandled = true;
            }
        } catch (Exception e) {
            synchronized (migrationLock) {
                closed = true;
            }
            cancelMigrationEventsListener.run();
            cancelMigrationSessionListener.run();
            executor.shutdownNow();
            throw MetadataStoreException.wrap(e);
        }
        migrationStateChecker = new DefaultThreadFactory("pulsar-dual-metadata-store-check", true)
                .newThread(this::runMigrationStateChecks);
        migrationStateChecker.start();
    }

    private void runMigrationStateChecks() {
        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofMillis(100))
                .maxBackoff(Duration.ofSeconds(30)).build();
        try {
            while (!closed) {
                checkRequests.take();
                // When close() interrupts a check, the check fails and the interrupt is gone
                while (!closed && !tryCheckMigrationState() && !closed) {
                    // A request, for example after a reconnection, ends the wait
                    checkRequests.poll(backoff.next().toMillis(), TimeUnit.MILLISECONDS);
                }
                backoff.reset();
            }
        } catch (InterruptedException e) {
            // The store is closed
        }
    }

    private boolean tryCheckMigrationState() {
        try {
            checkMigrationState();
            return true;
        } catch (Exception e) {
            if (!closed) {
                log.warn().exception(e).log("Failed to check the metadata migration state. Retrying.");
            }
            return false;
        }
    }

    /**
     * Registers this store as a participant if needed, and then reads the migration state. In this order, either the
     * coordinator of a migration that starts meanwhile finds the participant, or the read finds the migration.
     */
    private void checkMigrationState() throws Exception {
        try {
            registerAsParticipant();
        } finally {
            // Read the state also after a failed registration: it can stop the writes to the source store.
            if (!closed) {
                // Force ZK to sync to read the latest value.
                await(sourceStore.sync(MigrationState.MIGRATION_FLAG_PATH));
                handleMigrationFlag(await(sourceStore.get(MigrationState.MIGRATION_FLAG_PATH)));
            }
        }
    }

    private void registerAsParticipant() throws MetadataStoreException {
        if (handledFlag != null) {
            if (!writesToSource(migrationState.getPhase())) {
                // The node is deleted to acknowledge the preparation
                return;
            }
            Optional<GetResult> existing = await(sourceStore.get(participantId));
            if (existing.isPresent()) {
                if (existing.get().getStat().isCreatedBySelf()) {
                    return;
                }
                throw new MetadataStoreException("The participant node of the expired session still exists");
            }
        }
        try {
            // A retry waits for a creation that is still under way, so there is never more than one
            if (participantCreation.isDone()) {
                participantCreation = sourceStore.put(participantId, new byte[0], Optional.of(-1L),
                        EnumSet.of(CreateOption.Ephemeral));
            }
            await(participantCreation);
        } catch (MetadataStoreException.BadVersionException e) {
            // Only this store uses the name, so the answer to an earlier try of this create was lost
            log.debug().attr("participantId", participantId).log("Participant was already created");
        }
        log.info().attr("participantId", participantId).log("Participant metadata store created");
    }

    /** Waits for an operation of a migration state check. Without a limit, it could prevent all the later checks. */
    private <T> T await(CompletableFuture<T> future) throws MetadataStoreException {
        try {
            return future.get(getSourceStoreTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            throw MetadataStoreException.unwrap(e);
        }
    }

    @VisibleForTesting
    Duration getSourceStoreTimeout() {
        return SOURCE_STORE_TIMEOUT;
    }

    private void handleMigrationFlag(Optional<GetResult> flag) throws IOException {
        MigrationState newState = flag.isEmpty() ? MigrationState.NOT_STARTED : ObjectMapperFactory.getMapper()
                .reader().readValue(flag.get().getValue(), MigrationState.class);
        Optional<FlagVersion> version = flag.map(GetResult::getStat)
                .map(stat -> new FlagVersion(stat.getVersion(), stat.getCreationTimestamp()));
        if (version.equals(handledFlag)) {
            return;
        }
        boolean firstRead = handledFlag == null;
        boolean preparationHandled = !firstRead && (migrationState.getPhase() == MigrationPhase.PREPARATION
                || migrationState.getPhase() == MigrationPhase.COPYING);
        handledFlag = version;
        synchronized (migrationLock) {
            migrationState = newState;
        }

        // The executor has a single thread, so the phases are handled one after the other
        switch (newState.getPhase()) {
            case PREPARATION -> executor.execute(this::handleMigrationStart);
            case COPYING -> {
                // Without a handled preparation, its notification was missed. Run the preparation handler now, so
                // that the target store gets initialized and the participant acknowledges instead of stalling the
                // migration coordinator.
                if (!preparationHandled) {
                    executor.execute(this::handleMigrationStart);
                }
            }
            case COMPLETED -> {
                // After the first read, the constructor initializes the target store
                if (!firstRead) {
                    executor.execute(this::handleMigrationComplete);
                }
            }
            case FAILED -> {
                if (!firstRead) {
                    executor.execute(this::handleMigrationFailed);
                }
            }
            default -> {
                // no-op
            }
        }
    }

    private void handleMigrationStart() {
        try {
            log.info("=== Starting Metadata Migration Preparation ===");
            log.info().attr("targetUrl", migrationState.getTargetUrl()).log("Target metadata store URL");
            completionHandled = false;

            long startTime = System.currentTimeMillis();
            Backoff backoff = Backoff.builder()
                    .initialDelay(Duration.ofMillis(100))
                    .mandatoryStop(Duration.ofSeconds(60))
                    .maxBackoff(Duration.ofSeconds(60)).build();
            int pending;
            // Only the value read by the loop counts: a write that is refused because of this preparation can also be
            // counted for a moment
            while ((pending = pendingSourceWrites.get()) != 0 && System.currentTimeMillis() - startTime < 60_000) {
                log.info().attr("pending", pending).log("Waiting for pending source writes to complete");
                onWaitingForSourceWrites();
                Thread.sleep(backoff.next().toMillis());
            }

            if (pending != 0) {
                log.error("Failed to wait for pending writes to complete");
                return;
            }

            // Mark the session as lost so that all the component will avoid trying to make metadata writes
            // for anything that can be deferred (eg: ledgers rollovers)
            announce(SessionEvent.SessionLost);

            // Initialize target store
            initializeTargetStore(migrationState.getTargetUrl());

            this.recreateEphemeralNodesInTarget();

            // A creation that is still under way would bring the node back after it was deleted
            participantCreation.handle((ignored, error) -> null).get();

            // Acknowledge preparation by deleting the participant id
            sourceStore.delete(participantId, Optional.empty()).exceptionallyCompose(error ->
                    // An expired session has already deleted it
                    FutureUtil.unwrapCompletionException(error) instanceof MetadataStoreException.NotFoundException
                            ? CompletableFuture.completedFuture(null) : CompletableFuture.failedFuture(error)).get();

            log.info("=== Migration Preparation Complete ===");

        } catch (Exception e) {
            log.error().exception(e).log("Failed during migration preparation");
        }
    }

    private void handleMigrationComplete() {
        // This can be a retry that was scheduled before a later change of the state
        if (!isCompletionPending()) {
            return;
        }
        log.info("=== Metadata Migration Complete ===");

        try {
            // The target store might not have been initialized yet, if this store was created while
            // the migration was already in progress
            initializeTargetStore(migrationState.getTargetUrl());
        } catch (Exception e) {
            if (!closed && migrationState.getPhase() == MigrationPhase.COMPLETED) {
                log.error().exception(e).log("Failed to initialize target store on migration completion. Retrying.");
                executor.schedule(this::handleMigrationComplete, getTargetStoreRetryDelay().toMillis(),
                        TimeUnit.MILLISECONDS);
            }
            return;
        }
        // Connecting to the target store can take long
        if (!isCompletionPending()) {
            return;
        }

        // A second pass, after one that failed, only does what is still missing
        caches.forEach(DualMetadataCache::handleSwitchToTargetStore);
        listeners.forEach(registration -> registration.registerWithTarget(targetStore::registerCancellableListener));
        sessionListeners.forEach(registration ->
                registration.registerWithTarget(targetStore::registerCancellableSessionListener));

        completionHandled = true;
        announce(SessionEvent.SessionReestablished);
    }

    private boolean isCompletionPending() {
        return !closed && !completionHandled && migrationState.getPhase() == MigrationPhase.COMPLETED;
    }

    @VisibleForTesting
    Duration getTargetStoreRetryDelay() {
        return TARGET_STORE_RETRY_DELAY;
    }

    private void handleMigrationFailed() {
        log.info("=== Metadata Migration Failed ===");
        announce(SessionEvent.SessionReestablished);
    }

    /** A listener that throws must not keep the event from the other ones, or stop the handling of the phase. */
    private void announce(SessionEvent event) {
        sessionListeners.forEach(registration -> {
            try {
                registration.accept(event);
            } catch (Throwable t) {
                log.warn().attr("event", event).exception(t).log("Error in processing session event");
            }
        });
    }


    private synchronized void initializeTargetStore(String targetUrl) throws MetadataStoreException {
        if (this.targetStore != null) {
            return;
        }

        log.info().attr("targetUrl", targetUrl).log("Initializing target metadata store");
        MetadataStoreExtended newTargetStore = (MetadataStoreExtended) MetadataStoreFactoryImpl.create(
                targetUrl,
                MetadataStoreConfig.builder()
                        .sessionTimeoutMillis(config.getSessionTimeoutMillis())
                        .batchingEnabled(config.isBatchingEnabled())
                        .batchingMaxDelayMillis(config.getBatchingMaxDelayMillis())
                        .batchingMaxOperations(config.getBatchingMaxOperations())
                        .batchingMaxSizeKb(config.getBatchingMaxSizeKb())
                        .build()
        );

        synchronized (migrationLock) {
            if (!closed) {
                this.targetStore = newTargetStore;
                log.info("Target store initialized successfully");
                return;
            }
        }
        // close() didn't find it
        try {
            newTargetStore.close();
        } catch (Exception e) {
            log.error().exception(e).log("Error closing target store");
        }
        throw new MetadataStoreException.AlreadyClosedException();
    }

    private void recreateEphemeralNodesInTarget() throws Exception {
        log.info().attr("count", localEphemeralPaths.size()).log("Found local ephemeral nodes to recreate");
        var futures = localEphemeralPaths.stream()
                .map(path ->
                        sourceStore.get(path)
                                .thenCompose(ogr ->
                                        ogr.map(gr -> copyEphemeralToTarget(path, gr))
                                                .orElse(
                                                        CompletableFuture.completedFuture(null))
                                )
                ).toList();

        FutureUtil.waitForAll(futures).get();
    }

    private CompletableFuture<Void> copyEphemeralToTarget(String path, GetResult source) {
        if (!source.getStat().isEphemeral() || !source.getStat().isCreatedBySelf()) {
            // A path retained after source session expiration may now belong to another store session.
            return CompletableFuture.completedFuture(null);
        }
        byte[] value = source.getValue().clone();
        EphemeralAcquisition acquisition = new EphemeralAcquisition(path, value);
        CompletableFuture<Void> copy = new CompletableFuture<>();
        synchronized (migrationLock) {
            MigrationPhase phase = migrationState.getPhase();
            if (phase != MigrationPhase.PREPARATION && phase != MigrationPhase.COPYING) {
                return CompletableFuture.completedFuture(null);
            }
            // Register the acquisition before submitting the write, including ambiguous failures.
            // FAILED cleanup waits for every submitted copy of this acquisition, but not other acquisitions.
            targetEphemeralCopies.compute(acquisition, (key, previous) -> previous == null ? copy
                    : previous.handle((ignored, error) -> null).thenCompose(ignored -> copy));
        }
        FutureUtil.supplySafely(() -> targetStore.put(path, value, Optional.empty(),
                        EnumSet.of(CreateOption.Ephemeral)))
                .whenComplete((ignored, error) -> {
                    if (error == null) {
                        copy.complete(null);
                    } else {
                        copy.completeExceptionally(FutureUtil.unwrapCompletionException(error));
                    }
                });
        return copy;
    }

    @Override
    public CompletableFuture<Void> sync(String path) {
        return switch (migrationState.getPhase()) {
            case NOT_STARTED, PREPARATION, COPYING, FAILED -> sourceStore.sync(path);
            case COMPLETED -> targetStore.sync(path);
        };
    }

    @Override
    public CompletableFuture<Optional<GetResult>> get(String path, Set<Option> opts) {
        return switch (migrationState.getPhase()) {
            case NOT_STARTED, PREPARATION, COPYING, FAILED -> sourceStore.get(path, opts);
            case COMPLETED -> targetStore.get(path, opts);
        };
    }

    @Override
    public CompletableFuture<List<String>> getChildren(String path, Set<Option> opts) {
        return switch (migrationState.getPhase()) {
            case NOT_STARTED, PREPARATION, COPYING, FAILED -> sourceStore.getChildren(path, opts);
            case COMPLETED -> targetStore.getChildren(path, opts);
        };
    }

    @Override
    public CompletableFuture<List<String>> getChildrenFromStore(String path, Set<Option> opts) {
        return switch (migrationState.getPhase()) {
            case NOT_STARTED, PREPARATION, COPYING, FAILED -> sourceStore.getChildrenFromStore(path, opts);
            case COMPLETED -> targetStore.getChildrenFromStore(path, opts);
        };
    }

    @Override
    public CompletableFuture<List<String>> getChildrenFromStore(String path) {
        return switch (migrationState.getPhase()) {
            case NOT_STARTED, PREPARATION, COPYING, FAILED -> sourceStore.getChildrenFromStore(path);
            case COMPLETED -> targetStore.getChildrenFromStore(path);
        };
    }

    @Override
    public CompletableFuture<Boolean> exists(String path, Set<Option> opts) {
        return switch (migrationState.getPhase()) {
            case NOT_STARTED, PREPARATION, COPYING, FAILED -> sourceStore.exists(path, opts);
            case COMPLETED -> targetStore.exists(path, opts);
        };
    }

    @Override
    public CompletableFuture<Void> scanByIndex(
            String scanPathPrefix, String indexName,
            String fromKeyInclusive, String toKeyInclusive,
            Predicate<GetResult> fallbackFilter,
            ScanConsumer consumer, Set<Option> opts) {
        return switch (migrationState.getPhase()) {
            case NOT_STARTED, PREPARATION, COPYING, FAILED ->
                    sourceStore.scanByIndex(scanPathPrefix, indexName, fromKeyInclusive, toKeyInclusive,
                            fallbackFilter, consumer, opts);
            case COMPLETED ->
                    targetStore.scanByIndex(scanPathPrefix, indexName, fromKeyInclusive, toKeyInclusive,
                            fallbackFilter, consumer, opts);
        };
    }

    @Override
    public CompletableFuture<Void> scanChildren(String parentPath, ScanConsumer consumer, Set<Option> opts) {
        return switch (migrationState.getPhase()) {
            case NOT_STARTED, PREPARATION, COPYING, FAILED ->
                    sourceStore.scanChildren(parentPath, consumer, opts);
            case COMPLETED ->
                    targetStore.scanChildren(parentPath, consumer, opts);
        };
    }

    @Override
    public AutoCloseable subscribeSequence(String prefix, Consumer<String> listener, Set<Option> opts)
            throws MetadataStoreException {
        return switch (migrationState.getPhase()) {
            case NOT_STARTED, PREPARATION, COPYING, FAILED ->
                    sourceStore.subscribeSequence(prefix, listener, opts);
            case COMPLETED ->
                    targetStore.subscribeSequence(prefix, listener, opts);
        };
    }

    @Override
    public CompletableFuture<Stat> put(String path, byte[] value, Optional<Long> expectedVersion, Set<Option> opts) {
        return write(() -> {
            if (OptionsHelper.isEphemeral(opts)) {
                localEphemeralPaths.add(path);
            }
        }, () -> sourceStore.put(path, value, expectedVersion, opts),
                () -> targetStore.put(path, value, expectedVersion, opts));
    }

    @Override
    public CompletableFuture<Void> delete(String path, Optional<Long> expectedVersion, Set<Option> opts) {
        return write(() -> localEphemeralPaths.remove(path),
                () -> sourceStore.delete(path, expectedVersion, opts),
                () -> targetStore.delete(path, expectedVersion, opts));
    }

    /**
     * Makes a write to the store of the current migration phase. It fails during PREPARATION and COPYING. In
     * NOT_STARTED and FAILED, it's counted as a pending source write, which the preparation waits for.
     *
     * @param trackEphemeral updates {@link #localEphemeralPaths} for a write to the source store
     */
    private <T> CompletableFuture<T> write(Runnable trackEphemeral, Supplier<CompletableFuture<T>> sourceWrite,
                                           Supplier<CompletableFuture<T>> targetWrite) {
        MigrationPhase phase = migrationState.getPhase();
        if (writesToSource(phase)) {
            // Check the phase again after counting the write: a preparation changes the phase before it reads the
            // count, so it waits for every write that still finds the earlier phase here. The first check keeps the
            // writes that are refused later out of the count.
            onBeforeSourceWriteCount();
            pendingSourceWrites.incrementAndGet();
            phase = migrationState.getPhase();
            if (!writesToSource(phase)) {
                pendingSourceWrites.decrementAndGet();
            }
        }
        return switch (phase) {
            case NOT_STARTED, FAILED -> {
                // Everything after the count is in here, so that any failure ends the count
                CompletableFuture<T> future = FutureUtil.supplySafely(() -> {
                    onSourceWriteAdmitted();
                    trackEphemeral.run();
                    return sourceWrite.get();
                });
                future.whenComplete((result, e) -> pendingSourceWrites.decrementAndGet());
                // Return a copy: a caller completing it, e.g. with orTimeout(), must not end the count before the
                // write completes
                CompletableFuture<T> copy = new CompletableFuture<>();
                FutureUtil.completeAfter(copy, future);
                yield copy;
            }
            case PREPARATION, COPYING -> CompletableFuture.failedFuture(READ_ONLY_STATE_EXCEPTION);
            case COMPLETED -> FutureUtil.supplySafely(targetWrite);
        };
    }

    private static boolean writesToSource(MigrationPhase phase) {
        return phase == MigrationPhase.NOT_STARTED || phase == MigrationPhase.FAILED;
    }

    /** Called between the first check of the phase and the count of a write to the source store. */
    @VisibleForTesting
    void onBeforeSourceWriteCount() {
    }

    /** Called between the admission of a write to the source store and the write. */
    @VisibleForTesting
    void onSourceWriteAdmitted() {
    }

    /** Called when a preparation finds pending source writes and waits for them. */
    @VisibleForTesting
    void onWaitingForSourceWrites() {
    }

    @VisibleForTesting
    int getPendingSourceWriteCount() {
        return pendingSourceWrites.get();
    }

    /**
     * Applies the migration phase handling of {@link #put} and {@link #delete} to a write made through a
     * {@link DualMetadataCache}, whose inner cache writes to its own store directly. The write fails during
     * PREPARATION and COPYING, and after the completion until the cache has switched to the target store. In
     * NOT_STARTED and FAILED, it's counted as a pending source write, which the preparation waits for, and an
     * ephemeral put is tracked to be recreated in the target store.
     */
    <T> CompletableFuture<T> cacheWrite(DualMetadataCache<?> cache, String path, Set<Option> opts,
                                        Supplier<CompletableFuture<T>> write) {
        return write(() -> {
            if (OptionsHelper.isEphemeral(opts)) {
                localEphemeralPaths.add(path);
            }
        }, write,
                // The completion switches the caches after changing the phase. Until then, the cache would write to
                // the source store, which has already been copied.
                () -> cache.isOnTargetStore() ? write.get()
                        : CompletableFuture.failedFuture(READ_ONLY_STATE_EXCEPTION));
    }

    /**
     * Deletes an ephemeral acquisition, including its owned target-store copy after a failed migration.
     * The caller must supply the acquisition's value and, if the source is still owned, its current version.
     * An empty source version cleans only the target copy, preserving any replacement in the source.
     * Target ownership is checked before a version-conditional delete; this does not atomically fence node
     * recreation on backends that reuse versions.
     */
    public CompletableFuture<Void> deleteEphemeral(String path, byte[] expectedValue, Optional<Long> sourceVersion) {
        if (expectedValue == null || sourceVersion == null) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("Acquisition value/version is null"));
        }
        MigrationState state = migrationState;
        if (state.getPhase() != MigrationPhase.FAILED) {
            if (sourceVersion.isEmpty()) {
                return CompletableFuture.failedFuture(
                        new MetadataStoreException("Metadata migration changed during ephemeral cleanup; retry"));
            }
            return FutureUtil.supplySafely(() -> delete(path, sourceVersion));
        }

        // Migration preparation must wait until both copies have been cleaned up before recreating ephemerals.
        pendingSourceWrites.incrementAndGet();
        CompletableFuture<Void> cleanup = FutureUtil.supplySafely(() -> {
            if (migrationState != state) {
                return CompletableFuture.<Void>failedFuture(
                        new MetadataStoreException("Metadata migration changed during ephemeral cleanup; retry"));
            }
            EphemeralAcquisition acquisition = new EphemeralAcquisition(path, expectedValue);
            CompletableFuture<Void> copied = targetEphemeralCopies.get(acquisition);
            if (copied == null) {
                // A source-only acquisition must remain releasable when the failed target is unavailable.
                return CompletableFuture.<Void>completedFuture(null);
            }
            MetadataStoreExtended target = targetStore;
            if (target == null) {
                return CompletableFuture.<Void>failedFuture(
                        new MetadataStoreException("Target unavailable for copied acquisition; retry cleanup"));
            }
            return copied.handle((ignored, error) -> null).thenCompose(ignored -> target.get(path))
                    .thenCompose(existing -> {
                        if (existing.isEmpty() || !existing.get().getStat().isEphemeral()
                                || !existing.get().getStat().isCreatedBySelf()
                                || !Arrays.equals(existing.get().getValue(), expectedValue)) {
                            return CompletableFuture.<Void>completedFuture(null);
                        }
                        return target.delete(path, Optional.of(existing.get().getStat().getVersion()))
                                .exceptionallyCompose(error -> {
                                    Throwable cause = FutureUtil.unwrapCompletionException(error);
                                    return cause instanceof MetadataStoreException.NotFoundException
                                            ? CompletableFuture.completedFuture(null)
                                            : CompletableFuture.failedFuture(cause);
                                });
                    }).thenRun(() -> targetEphemeralCopies.remove(acquisition, copied));
        }).thenCompose(ignored -> {
            if (sourceVersion.isEmpty()) {
                return CompletableFuture.completedFuture(null);
            }
            // Remove tracking before submitting the source delete so a later acquisition can register the path.
            localEphemeralPaths.remove(path);
            return sourceStore.delete(path, sourceVersion);
        });
        return cleanup.whenComplete((ignored, error) -> {
            Throwable cause = FutureUtil.unwrapCompletionException(error);
            if (sourceVersion.isPresent() && cause != null
                    && !(cause instanceof MetadataStoreException.NotFoundException)) {
                // Preparation after a failed delete must still recreate the surviving source acquisition.
                localEphemeralPaths.add(path);
            }
            pendingSourceWrites.decrementAndGet();
        });
    }

    @Override
    public CompletableFuture<Void> deleteRecursive(String path, Set<Option> opts) {
        return write(() -> { }, () -> sourceStore.deleteRecursive(path, opts),
                () -> targetStore.deleteRecursive(path, opts));
    }

    @Override
    public Runnable registerCancellableListener(Consumer<Notification> listener) {
        return registerCancellableListener(listener, listeners, sourceStore::registerCancellableListener,
                targetListener -> targetStore.registerCancellableListener(targetListener));
    }

    @Override
    public Runnable registerCancellableSessionListener(Consumer<SessionEvent> listener) {
        return registerCancellableListener(listener, sessionListeners, sourceStore::registerCancellableSessionListener,
                targetListener -> targetStore.registerCancellableSessionListener(targetListener));
    }

    private <T> Runnable registerCancellableListener(Consumer<T> listener, Set<ListenerRegistration<T>> registrations,
                                                   Function<Consumer<T>, Runnable> registerWithSource,
                                                   Function<Consumer<T>, Runnable> registerWithTarget) {
        MigrationPhase phase = getMigrationPhase();
        ListenerRegistration<T> registration = new ListenerRegistration<>(listener, registrations);
        registrations.add(registration);
        if (phase != MigrationPhase.COMPLETED) {
            registration.registerWithSource(registerWithSource);
        }
        // Completion may have traversed the registry before this registration was added. Recheck after publishing
        // it. If the target is not initialized yet, the completion handler will find it after initialization.
        if (getMigrationPhase() == MigrationPhase.COMPLETED && targetStore != null) {
            registration.registerWithTarget(registerWithTarget);
        }
        return registration::cancel;
    }

    @Override
    public <T> MetadataCache<T> getMetadataCache(Class<T> clazz, MetadataCacheConfig<?> cacheConfig) {
        return registerCache(new DualMetadataCache<>(this, clazz, null, null, null, cacheConfig));
    }

    @Override
    public <T> MetadataCache<T> getMetadataCache(TypeReference<T> typeRef, MetadataCacheConfig<?> cacheConfig) {
        return registerCache(new DualMetadataCache<>(this, null, typeRef, null, null, cacheConfig));
    }

    @Override
    public <T> MetadataCache<T> getMetadataCache(String cacheName, MetadataSerde<T> serde,
                                                 MetadataCacheConfig<?> cacheConfig) {
        return registerCache(new DualMetadataCache<>(this, null, null, cacheName, serde, cacheConfig));
    }

    private <T> MetadataCache<T> registerCache(DualMetadataCache<T> cache) {
        caches.add(cache);
        // The cache picked its store before it was added, and completion may have traversed the caches in between.
        // Recheck after adding it. If the target is not initialized yet, the completion handler will find it after
        // initialization.
        if (getMigrationPhase() == MigrationPhase.COMPLETED && targetStore != null) {
            cache.handleSwitchToTargetStore();
        }
        return cache;
    }

    void unregisterMetadataCache(DualMetadataCache<?> cache) {
        caches.remove(cache);
    }

    @VisibleForTesting
    int getMetadataCacheCount() {
        return caches.size();
    }

    @Override
    public Optional<MetadataEventSynchronizer> getMetadataEventSynchronizer() {
        return sourceStore.getMetadataEventSynchronizer();
    }

    @Override
    public void updateMetadataEventSynchronizer(MetadataEventSynchronizer synchronizer) {
        sourceStore.updateMetadataEventSynchronizer(synchronizer);
    }

    @Override
    public CompletableFuture<Void> handleMetadataEvent(MetadataEvent event) {
        return sourceStore.handleMetadataEvent(event);
    }

    @Override
    public void close() throws Exception {
        log.info("Closing DualMetadataStore");
        synchronized (migrationLock) {
            closed = true;
        }
        cancelMigrationEventsListener.run();
        cancelMigrationSessionListener.run();

        // Close target store first (if exists)
        if (targetStore != null) {
            try {
                targetStore.close();
                log.info("Target store closed");
            } catch (Exception e) {
                log.error().exception(e).log("Error closing target store");
            }
        }

        // Close source store
        try {
            sourceStore.close();
            log.info("Source store closed");
        } catch (Exception e) {
            log.error().exception(e).log("Error closing source store");
        }

        migrationStateChecker.interrupt();
        executor.shutdownNow();
        executor.awaitTermination(5, TimeUnit.SECONDS);
        migrationStateChecker.join(TimeUnit.SECONDS.toMillis(5));
    }
}
