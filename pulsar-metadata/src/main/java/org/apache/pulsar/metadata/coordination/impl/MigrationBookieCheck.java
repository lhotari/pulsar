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

import io.oxia.client.api.AsyncOxiaClient;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import lombok.CustomLog;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.coordination.impl.MigrationCoordinator.MigrationRefusedException;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;

/**
 * Checks that all registered bookies take part in a migration.
 *
 * <p>A bookie that uses BookKeeper's own ZooKeeper driver doesn't notice a migration. Brokers that use the target store
 * don't find it any more. And ledgers that are created through one of the stores are unknown to bookies that use the
 * other one, so the garbage collection of these bookies deletes them.
 */
@CustomLog
class MigrationBookieCheck {
    private static final String LEDGERS_PATH = "/ledgers";
    private static final String AVAILABLE_PATH = LEDGERS_PATH + "/available";
    private static final String READ_ONLY_NODE = "readonly";
    private static final String READ_ONLY_PATH = AVAILABLE_PATH + "/" + READ_ONLY_NODE;
    private static final String COOKIES_PATH = LEDGERS_PATH + "/cookies";

    /** A session that is just being replaced looks like a bookie that doesn't take part. */
    private static final Duration PARTICIPANTS_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration TARGET_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration POLL_INTERVAL = Duration.ofMillis(200);

    private static final String BROKER_MESSAGE = "The BookKeeper client of this broker doesn't use Pulsar's metadata"
            + " driver. After the migration, the bookies could delete the ledgers that it creates. If its bookies"
            + " belong to another cluster with its own metadata, remove bookkeeper_metadataServiceUri and set"
            + " bookkeeperMetadataServiceUri to"
            + " metadata-store: with the same servers and path, with ';' instead of ',' between the servers and without"
            + " /ledgers at the end.";
    private static final String COPY_NOT_STARTED = " The copy of the metadata wasn't started.";
    private static final String ADVICE = """
             Before a migration, while ZooKeeper is still in use, all bookies, autorecovery processes and brokers have \
            to use Pulsar's metadata driver for the same metadata as before. If that is in the metadata store of the \
            brokers: set metadataServiceUri=metadata-store:<metadataStoreUrl of the brokers> for bookies and \
            autorecovery, with ';' instead of ',' between the servers and without /ledgers at the end, remove \
            bookkeeperMetadataServiceUri and bookkeeper_metadataServiceUri from the brokers, and restart them. Do \
            this only if /ledgers/LAYOUT names a HierarchicalLedgerManagerFactory. It doesn't cover function packages \
            and package management that are stored in BookKeeper: they still use ZooKeeper, and lose packages after \
            the migration.""";

    private final MetadataStore sourceStore;
    private final AsyncOxiaClient oxiaClient;
    /** Whether the BookKeeper client of this broker uses another driver than Pulsar's. */
    private final boolean brokerUsesOtherDriver;
    /** The ZooKeeper sessions of the bookies that passed the check before the start. */
    private Map<String, Set<Long>> checkedSessions = Map.of();

    MigrationBookieCheck(MetadataStore sourceStore, AsyncOxiaClient oxiaClient, boolean brokerUsesOtherDriver) {
        this.sourceStore = sourceStore;
        this.oxiaClient = oxiaClient;
        this.brokerUsesOtherDriver = brokerUsesOtherDriver;
    }

    /** The registered bookies with the sessions of their registrations. These are empty if the store has none. */
    private record Registrations(Map<String, Set<Long>> sessions, Set<String> disappeared) {
    }

    /**
     * Check before the migration starts, so that no process has connected to the target if it's refused.
     *
     * @param deadlineNanos the {@link System#nanoTime()} at which the start times out
     */
    void checkBeforeStart(long deadlineNanos)
            throws ExecutionException, InterruptedException, TimeoutException, MetadataStoreException {
        // Leave some time to find out whether another migration is the reason
        long retryUntil = Math.min(System.nanoTime() + PARTICIPANTS_TIMEOUT.toNanos(),
                deadlineNanos - Duration.ofSeconds(1).toNanos());
        Set<String> withoutParticipant = Set.of();
        while (true) {
            try {
                withoutParticipant = findBookiesWithoutParticipant(
                        withoutParticipant.isEmpty() ? deadlineNanos : retryUntil);
            } catch (TimeoutException e) {
                // The result of the previous attempt says more than that the time is up
                if (withoutParticipant.isEmpty()) {
                    throw e;
                }
            }
            if (withoutParticipant.isEmpty()) {
                break;
            }
            if (System.nanoTime() - retryUntil >= 0) {
                throw new MigrationRefusedException("These bookies wouldn't take part in the migration: "
                        + withoutParticipant + ". This request didn't start it. A bookie that already uses Pulsar's"
                        + " metadata driver only has to be restarted, since it has lost its registration for"
                        + " migrations. Check the migration status first, and don't restart anything while a migration"
                        + " is running." + ADVICE);
            }
            TimeUnit.NANOSECONDS.sleep(POLL_INTERVAL.toNanos());
        }

        Set<String> notRunning = new TreeSet<>(await(sourceStore.getChildrenFromStore(COOKIES_PATH), deadlineNanos));
        notRunning.removeAll(checkedSessions.keySet());
        if (!notRunning.isEmpty()) {
            log.warn().attr("bookies", notRunning).log("These bookies have a cookie, but aren't registered. If they"
                    + " are only stopped, make sure that they use Pulsar's metadata driver before they start again");
        }
    }

    /**
     * Pulsar's driver registers the bookie and its participant in migrations in the same ZooKeeper session.
     */
    private Set<String> findBookiesWithoutParticipant(long deadlineNanos)
            throws ExecutionException, InterruptedException, TimeoutException, MetadataStoreException {
        // The participant is created before the bookie is registered, so read them in the opposite order
        Registrations registrations = registeredInSource(deadlineNanos);
        if (brokerUsesOtherDriver && !registrations.sessions().isEmpty()) {
            throw new MigrationRefusedException(BROKER_MESSAGE + " This request didn't start the migration." + ADVICE);
        }
        checkedSessions = registrations.sessions();
        if (!(sourceStore instanceof ZKMetadataStore zkStore)) {
            return Set.of();
        }
        Set<Long> participants = new HashSet<>();
        for (CompletableFuture<Optional<Long>> session
                : await(zkStore.getChildrenFromStore(MigrationState.PARTICIPANTS_PATH), deadlineNanos).stream()
                .map(node -> zkStore.getEphemeralOwner(MigrationState.PARTICIPANTS_PATH + "/" + node)).toList()) {
            await(session, deadlineNanos).ifPresent(participants::add);
        }

        // A bookie whose registration has just disappeared can be about to register again
        Set<String> result = new TreeSet<>(registrations.disappeared());
        registrations.sessions().forEach((bookie, sessions) -> {
            if (!participants.containsAll(sessions)) {
                result.add(bookie);
            }
        });
        return result;
    }

    /**
     * Check after the preparation that every bookie of the source is registered in the target, too. This finds bookies
     * that were registered after the first check.
     */
    void checkRegisteredInTarget() throws ExecutionException, InterruptedException, MetadataStoreException {
        long deadlineNanos = System.nanoTime() + TARGET_TIMEOUT.toNanos();
        // A bookie that stops meanwhile stays in this set. Otherwise the check would pass because of that.
        Set<String> expected = new TreeSet<>();
        // A bookie with Pulsar's driver can't register in the source any more. So a session that the first check hasn't
        // seen belongs to another process, and a registration in the target can be left over from an earlier one. This
        // also rejects a bookie that registered between the first check and the start.
        Set<String> unchecked = new TreeSet<>();
        Set<String> missing = Set.of();
        while (true) {
            boolean timedOut = System.nanoTime() + POLL_INTERVAL.toNanos() - deadlineNanos >= 0;
            try {
                Registrations registrations = registeredInSource(deadlineNanos);
                expected.addAll(registrations.sessions().keySet());
                expected.addAll(registrations.disappeared());
                if (expected.isEmpty()) {
                    return;
                }
                if (brokerUsesOtherDriver) {
                    throw new MetadataStoreException(BROKER_MESSAGE + COPY_NOT_STARTED + ADVICE
                            + " " + MigrationCoordinator.FAILED_BEFORE_MESSAGE);
                }
                registrations.sessions().forEach((bookie, sessions) -> {
                    if (!checkedSessions.getOrDefault(bookie, Set.of()).containsAll(sessions)) {
                        unchecked.add(bookie);
                    }
                });
                Set<String> notInTarget = new TreeSet<>(expected);
                // Compare with the current registrations only: one that was seen earlier can be gone
                notInTarget.removeAll(registeredInTarget(deadlineNanos));
                notInTarget.addAll(unchecked);
                missing = notInTarget;
            } catch (TimeoutException e) {
                // The result of the previous attempt says more than that the time is up
                if (missing.isEmpty()) {
                    throw new MetadataStoreException("Timed out checking the registered bookies."
                            + COPY_NOT_STARTED + " " + MigrationCoordinator.FAILED_BEFORE_MESSAGE, e);
                }
                timedOut = true;
            }
            if (missing.isEmpty()) {
                return;
            }
            if (timedOut) {
                throw new MetadataStoreException("After the preparation, these bookies aren't registered in the"
                        + " target: " + missing + ". They don't take part in the migration, or were stopped or"
                        + " restarted during it." + COPY_NOT_STARTED + ADVICE + " "
                        + MigrationCoordinator.FAILED_BEFORE_MESSAGE);
            }
            TimeUnit.NANOSECONDS.sleep(POLL_INTERVAL.toNanos());
        }
    }

    private Registrations registeredInSource(long deadlineNanos)
            throws ExecutionException, InterruptedException, TimeoutException {
        await(sourceStore.sync(AVAILABLE_PATH), deadlineNanos);
        Map<String, Set<String>> paths = new HashMap<>();
        // A bookie that becomes writable registers there before it leaves the read-only ones, so read these in between
        for (String parent : List.of(AVAILABLE_PATH, READ_ONLY_PATH, AVAILABLE_PATH)) {
            // Not from the cache, which can be older
            for (String node : await(sourceStore.getChildrenFromStore(parent), deadlineNanos)) {
                if (!node.equals(READ_ONLY_NODE)) {
                    paths.computeIfAbsent(node, __ -> new HashSet<>()).add(parent + "/" + node);
                }
            }
        }

        Map<String, Set<Long>> sessions = new HashMap<>();
        Set<String> disappeared = new HashSet<>();
        if (!(sourceStore instanceof ZKMetadataStore zkStore)) {
            paths.keySet().forEach(bookie -> sessions.put(bookie, Set.of()));
            return new Registrations(sessions, disappeared);
        }
        Map<String, List<CompletableFuture<Optional<Long>>>> owners = new HashMap<>();
        paths.forEach((bookie, nodes) -> owners.put(bookie, nodes.stream().map(zkStore::getEphemeralOwner).toList()));
        for (var entry : owners.entrySet()) {
            Set<Long> found = new HashSet<>();
            for (CompletableFuture<Optional<Long>> owner : entry.getValue()) {
                await(owner, deadlineNanos).ifPresent(found::add);
            }
            if (found.isEmpty()) {
                disappeared.add(entry.getKey());
            } else {
                sessions.put(entry.getKey(), found);
            }
        }
        return new Registrations(sessions, disappeared);
    }

    private Set<String> registeredInTarget(long deadlineNanos)
            throws ExecutionException, InterruptedException, TimeoutException {
        Set<String> bookies = new HashSet<>();
        for (String parent : List.of(AVAILABLE_PATH, READ_ONLY_PATH)) {
            await(oxiaClient.list(parent + "/", parent + "//"), deadlineNanos)
                    .forEach(key -> bookies.add(key.substring(parent.length() + 1)));
        }
        return bookies;
    }

    private static <T> T await(CompletableFuture<T> future, long deadlineNanos)
            throws ExecutionException, InterruptedException, TimeoutException {
        return future.get(deadlineNanos - System.nanoTime(), TimeUnit.NANOSECONDS);
    }
}
