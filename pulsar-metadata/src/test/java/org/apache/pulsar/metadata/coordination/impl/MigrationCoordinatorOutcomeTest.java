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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.oxia.client.api.AsyncOxiaClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The phase that a migration ends with when a write of its state fails.
 */
public class MigrationCoordinatorOutcomeTest {

    private static final String TARGET_URL = "oxia://localhost:6648/default";

    private SourceStore sourceStore;
    private MigrationCoordinator coordinator;

    /** A source store whose reads and writes of the migration state the tests can replace. */
    private static class SourceStore extends LocalMemoryMetadataStore {
        /** The phases that were stored, in this order. */
        private final List<MigrationPhase> storedPhases = new CopyOnWriteArrayList<>();
        private volatile WriteHook writeHook = (phase, write) -> write.get();
        /** The number of the next reads of the state that fail. */
        private final AtomicInteger failingReads = new AtomicInteger();

        interface WriteHook {
            CompletableFuture<Stat> write(MigrationPhase phase, Supplier<CompletableFuture<Stat>> write);
        }

        SourceStore() throws MetadataStoreException {
            super("memory:local", MetadataStoreConfig.builder().build());
        }

        @Override
        public CompletableFuture<Stat> storePut(String path, byte[] data, Optional<Long> optExpectedVersion,
                                                Set<Option> opts) {
            if (!path.equals(MigrationState.MIGRATION_FLAG_PATH)) {
                return super.storePut(path, data, optExpectedVersion, opts);
            }
            MigrationPhase phase = phase(data);
            return writeHook.write(phase, () -> super.storePut(path, data, optExpectedVersion, opts)
                    .thenApply(stat -> {
                        storedPhases.add(phase);
                        return stat;
                    }));
        }

        @Override
        public CompletableFuture<Optional<GetResult>> storeGet(String path, Set<Option> opts) {
            return path.equals(MigrationState.MIGRATION_FLAG_PATH)
                    && failingReads.getAndUpdate(reads -> Math.max(0, reads - 1)) > 0
                    ? CompletableFuture.failedFuture(new MetadataStoreException("read failed"))
                    : super.storeGet(path, opts);
        }

        private static MigrationPhase phase(byte[] state) {
            try {
                return ObjectMapperFactory.getMapper().reader().readValue(state, MigrationState.class).getPhase();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
    }

    @BeforeMethod
    public void setup() throws Exception {
        sourceStore = new SourceStore();
        AsyncOxiaClient oxiaClient = mock(AsyncOxiaClient.class);
        when(oxiaClient.put(any(), any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        when(oxiaClient.get(any(), any())).thenReturn(CompletableFuture.completedFuture(null));
        coordinator = new MigrationCoordinator(sourceStore, TARGET_URL, Duration.ofSeconds(1), Duration.ofSeconds(30),
                oxiaClient);
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        if (coordinator != null) {
            coordinator.close();
            coordinator = null;
        }
        if (sourceStore != null) {
            sourceStore.close();
            sourceStore = null;
        }
    }

    private static byte[] state(MigrationPhase phase) {
        try {
            return ObjectMapperFactory.getMapper().writer().writeValueAsBytes(new MigrationState(phase, TARGET_URL));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static CompletableFuture<Stat> writeFailed() {
        return CompletableFuture.failedFuture(new MetadataStoreException("write failed"));
    }

    @Test
    public void testCompletedPhaseIsKeptWhenItsResponseIsLost() {
        sourceStore.writeHook = (phase, write) -> phase == MigrationPhase.COMPLETED
                ? write.get().thenCompose(stat -> writeFailed()) : write.get();

        Throwable failure = catchThrowable(coordinator::startMigration);

        assertThat(sourceStore.storedPhases).containsExactly(
                MigrationPhase.PREPARATION, MigrationPhase.COPYING, MigrationPhase.COMPLETED);
        assertThat(failure).isNull();
    }

    @Test
    public void testCompletedPhaseThatWasNotStoredFailsTheMigration() {
        sourceStore.writeHook = (phase, write) -> phase == MigrationPhase.COMPLETED ? writeFailed() : write.get();

        assertThatThrownBy(coordinator::startMigration).hasStackTraceContaining("write failed")
                .hasMessageNotContaining("unclear");

        assertThat(sourceStore.storedPhases).containsExactly(
                MigrationPhase.PREPARATION, MigrationPhase.COPYING, MigrationPhase.FAILED);
    }

    /** The completion becomes visible only after the state was read: the write of the failure must not replace it. */
    @Test
    public void testFailedPhaseDoesNotReplaceANewerState() {
        sourceStore.writeHook = (phase, write) -> switch (phase) {
            case COMPLETED -> writeFailed();
            case FAILED -> {
                sourceStore.writeHook = (laterPhase, laterWrite) -> laterWrite.get();
                sourceStore.put(MigrationState.MIGRATION_FLAG_PATH, state(MigrationPhase.COMPLETED), Optional.empty())
                        .join();
                yield write.get();
            }
            default -> write.get();
        };

        Throwable failure = catchThrowable(coordinator::startMigration);

        assertThat(sourceStore.storedPhases).containsExactly(
                MigrationPhase.PREPARATION, MigrationPhase.COPYING, MigrationPhase.COMPLETED);
        assertThat(failure).isNull();
    }

    @Test
    public void testUnclearOutcomeIsReportedAndDoesNotChangeThePhase() {
        sourceStore.writeHook = (phase, write) -> {
            if (phase != MigrationPhase.COMPLETED) {
                return write.get();
            }
            sourceStore.failingReads.set(Integer.MAX_VALUE);
            return write.get().thenCompose(stat -> writeFailed());
        };

        Throwable failure = catchThrowable(coordinator::startMigration);

        assertThat(sourceStore.storedPhases).containsExactly(
                MigrationPhase.PREPARATION, MigrationPhase.COPYING, MigrationPhase.COMPLETED);
        assertThat(failure).isInstanceOf(MetadataStoreException.class)
                .hasMessageContaining("The outcome of the migration is unclear")
                .hasStackTraceContaining("read failed").hasStackTraceContaining("write failed");
    }

    @Test
    public void testMigrationGoesOnWhenTheResponseOfTheCopyingPhaseIsLost() {
        sourceStore.writeHook = (phase, write) -> phase == MigrationPhase.COPYING
                ? write.get().thenCompose(stat -> writeFailed()) : write.get();

        Throwable failure = catchThrowable(coordinator::startMigration);

        assertThat(sourceStore.storedPhases).containsExactly(
                MigrationPhase.PREPARATION, MigrationPhase.COPYING, MigrationPhase.COMPLETED);
        assertThat(failure).isNull();
    }

    @Test
    public void testStateIsReadAgainWhenReadsFailAtFirst() {
        sourceStore.writeHook = (phase, write) -> {
            if (phase != MigrationPhase.COMPLETED) {
                return write.get();
            }
            sourceStore.failingReads.set(2);
            return write.get().thenCompose(stat -> writeFailed());
        };

        Throwable failure = catchThrowable(coordinator::startMigration);

        assertThat(sourceStore.storedPhases).containsExactly(
                MigrationPhase.PREPARATION, MigrationPhase.COPYING, MigrationPhase.COMPLETED);
        assertThat(failure).isNull();
    }

    @DataProvider
    public Object[][] phasesOfTheSecondAttempt() {
        return new Object[][]{
                {List.of(MigrationPhase.PREPARATION)},
                {List.of(MigrationPhase.PREPARATION, MigrationPhase.COPYING, MigrationPhase.COMPLETED)}};
    }

    /** The response of FAILED is lost and a second attempt starts, before the store repeats the write of FAILED. */
    @Test(dataProvider = "phasesOfTheSecondAttempt")
    public void testSecondAttemptIsKeptWhenTheResponseOfTheFailedPhaseIsLost(List<MigrationPhase> secondAttempt) {
        sourceStore.writeHook = (phase, write) -> switch (phase) {
            case COMPLETED -> writeFailed();
            case FAILED -> {
                sourceStore.writeHook = (laterPhase, laterWrite) -> laterWrite.get();
                write.get().join();
                for (MigrationPhase laterPhase : secondAttempt) {
                    sourceStore.put(MigrationState.MIGRATION_FLAG_PATH, state(laterPhase), Optional.empty()).join();
                }
                yield write.get();
            }
            default -> write.get();
        };

        Throwable failure = catchThrowable(coordinator::startMigration);

        List<MigrationPhase> expected = new ArrayList<>(
                List.of(MigrationPhase.PREPARATION, MigrationPhase.COPYING, MigrationPhase.FAILED));
        expected.addAll(secondAttempt);
        assertThat(sourceStore.storedPhases).containsExactlyElementsOf(expected);
        assertThat(failure).isInstanceOf(MetadataStoreException.class)
                .hasMessageContaining("changed by somebody else")
                .hasMessageContaining(secondAttempt.get(secondAttempt.size() - 1).name());
    }

    /** An interrupt ends the wait for the write of COMPLETED, but not the write. */
    @Test
    public void testCompletedPhaseIsNotStoredAfterTheFailedPhase() {
        Thread migrationThread = Thread.currentThread();
        AtomicReference<Supplier<CompletableFuture<Stat>>> lateWrite = new AtomicReference<>();
        sourceStore.writeHook = (phase, write) -> {
            if (phase != MigrationPhase.COMPLETED) {
                return write.get();
            }
            lateWrite.set(write);
            migrationThread.interrupt();
            return new CompletableFuture<>();
        };

        Throwable failure = catchThrowable(coordinator::startMigration);
        boolean interrupted = Thread.interrupted();
        Throwable lateFailure = catchThrowable(() -> lateWrite.get().get().join());

        assertThat(sourceStore.storedPhases).containsExactly(
                MigrationPhase.PREPARATION, MigrationPhase.COPYING, MigrationPhase.FAILED);
        assertThat(lateFailure).hasCauseInstanceOf(MetadataStoreException.BadVersionException.class);
        assertThat(failure).isInstanceOf(InterruptedException.class);
        assertThat(interrupted).isTrue();
    }

    @Test
    public void testCompletedPhaseIsKeptWhenTheWaitForItIsInterrupted() {
        Thread migrationThread = Thread.currentThread();
        sourceStore.writeHook = (phase, write) -> {
            CompletableFuture<Stat> written = write.get();
            if (phase != MigrationPhase.COMPLETED) {
                return written;
            }
            migrationThread.interrupt();
            return new CompletableFuture<>();
        };

        Throwable failure = catchThrowable(coordinator::startMigration);
        boolean interrupted = Thread.interrupted();

        assertThat(sourceStore.storedPhases).containsExactly(
                MigrationPhase.PREPARATION, MigrationPhase.COPYING, MigrationPhase.COMPLETED);
        assertThat(failure).isNull();
        assertThat(interrupted).isTrue();
    }

    @DataProvider
    public Object[][] conditionalPhases() {
        return new Object[][]{{MigrationPhase.COPYING}, {MigrationPhase.COMPLETED}};
    }

    /** ZooKeeper's store repeats a write after a lost connection. If the first one was stored, the version is wrong. */
    @Test(dataProvider = "conditionalPhases")
    public void testMigrationGoesOnWhenTheStoreRepeatsAStoredWrite(MigrationPhase repeatedPhase) {
        sourceStore.writeHook = (phase, write) -> phase == repeatedPhase
                ? write.get().thenCompose(stat -> write.get()) : write.get();

        Throwable failure = catchThrowable(coordinator::startMigration);

        // The repeated write isn't stored a second time
        assertThat(sourceStore.storedPhases).containsExactly(
                MigrationPhase.PREPARATION, MigrationPhase.COPYING, MigrationPhase.COMPLETED);
        assertThat(failure).isNull();
    }

    /** The interrupt asks the migration to stop, so it doesn't go on although COPYING was stored. */
    @Test
    public void testMigrationFailsWhenTheWaitForTheCopyingPhaseIsInterrupted() {
        Thread migrationThread = Thread.currentThread();
        sourceStore.writeHook = (phase, write) -> {
            CompletableFuture<Stat> written = write.get();
            if (phase != MigrationPhase.COPYING) {
                return written;
            }
            migrationThread.interrupt();
            return new CompletableFuture<>();
        };

        Throwable failure = catchThrowable(coordinator::startMigration);
        boolean interrupted = Thread.interrupted();

        assertThat(sourceStore.storedPhases).containsExactly(
                MigrationPhase.PREPARATION, MigrationPhase.COPYING, MigrationPhase.FAILED);
        assertThat(failure).isInstanceOf(InterruptedException.class);
        assertThat(interrupted).isTrue();
    }

    @Test
    public void testFailedPhaseIsStoredOnceWhenItsResponseIsLost() {
        sourceStore.writeHook = (phase, write) -> switch (phase) {
            case COMPLETED -> writeFailed();
            case FAILED -> write.get().thenCompose(stat -> writeFailed());
            default -> write.get();
        };

        Throwable failure = catchThrowable(coordinator::startMigration);

        assertThat(sourceStore.storedPhases).containsExactly(
                MigrationPhase.PREPARATION, MigrationPhase.COPYING, MigrationPhase.FAILED);
        assertThat(failure).hasStackTraceContaining("write failed").hasMessageNotContaining("unclear");
    }

    @Test(dataProvider = "conditionalPhases")
    public void testPhaseIsKeptWhenTheNextOneIsNotStoredAndTheStateCannotBeRead(MigrationPhase failingPhase) {
        sourceStore.writeHook = (phase, write) -> {
            if (phase != failingPhase) {
                return write.get();
            }
            sourceStore.failingReads.set(Integer.MAX_VALUE);
            return writeFailed();
        };

        Throwable failure = catchThrowable(coordinator::startMigration);

        assertThat(sourceStore.storedPhases).containsExactlyElementsOf(failingPhase == MigrationPhase.COPYING
                ? List.of(MigrationPhase.PREPARATION) : List.of(MigrationPhase.PREPARATION, MigrationPhase.COPYING));
        assertThat(failure).isInstanceOf(MetadataStoreException.class)
                .hasMessageContaining("The outcome of the migration is unclear");
    }
}
