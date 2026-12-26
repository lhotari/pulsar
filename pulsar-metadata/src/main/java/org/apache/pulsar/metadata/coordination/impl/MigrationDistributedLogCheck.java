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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.coordination.impl.MigrationCoordinator.MigrationRefusedException;

/**
 * Checks that no packages are stored in BookKeeper with DistributedLog.
 *
 * <p>Function packages and the package management can use it. It keeps its own metadata in
 * ZooKeeper, and creates its ledgers with BookKeeper's own ZooKeeper driver. So it doesn't take part in a migration:
 * the bookies delete ledgers that it creates afterwards, and the logs can't be found with the target store.
 */
class MigrationDistributedLogCheck {
    /** The node of the only stream of a log. */
    private static final String STREAM_NODE = "<default>";
    /** The parent of the log segments. Each of these has a ledger. */
    private static final String SEGMENTS_NODE = "ledgers";
    private static final String SEGMENTS_SUFFIX = "/" + STREAM_NODE + "/" + SEGMENTS_NODE;

    private static final List<String> NAMESPACES =
            List.of("/pulsar/functions", "/pulsar/packages");

    private final MetadataStore sourceStore;

    MigrationDistributedLogCheck(MetadataStore sourceStore) {
        this.sourceStore = sourceStore;
    }

    /**
     * Check before the migration starts.
     *
     * @param deadlineNanos the {@link System#nanoTime()} at which the start times out
     */
    void checkBeforeStart(long deadlineNanos)
            throws ExecutionException, InterruptedException, TimeoutException, MigrationRefusedException {
        List<String> found = new ArrayList<>();
        for (String namespace : NAMESPACES) {
            String logPath = findLogWithSegments(namespace, deadlineNanos);
            if (logPath != null) {
                found.add(logPath);
            }
        }
        if (!found.isEmpty()) {
            throw new MigrationRefusedException("Packages of functions (/pulsar/functions) or of the package"
                    + " management (/pulsar/packages) are stored in BookKeeper, for example: " + found + ". This"
                    + " storage can't take part in a migration: the packages couldn't be read any more afterwards, and"
                    + " new ones would be lost. A migration isn't supported while any of them exists, also if it's an"
                    + " old version that isn't used any more. This request didn't start the migration.");
        }
    }

    /**
     * Only a log segment shows that something was stored. The setup of a cluster creates the nodes of the namespaces,
     * opening a log creates its other nodes, and the parents of a deleted log stay.
     */
    private String findLogWithSegments(String namespace, long deadlineNanos)
            throws ExecutionException, InterruptedException, TimeoutException {
        sourceStore.sync(namespace).get(deadlineNanos - System.nanoTime(), TimeUnit.NANOSECONDS);
        List<String> level = List.of(namespace);
        while (!level.isEmpty()) {
            List<String> nextLevel = new ArrayList<>();
            for (Map.Entry<String, List<String>> node : children(level, deadlineNanos).entrySet()) {
                String path = node.getKey();
                if (path.endsWith(SEGMENTS_SUFFIX)) {
                    if (!node.getValue().isEmpty()) {
                        return path.substring(0, path.length() - SEGMENTS_SUFFIX.length());
                    }
                } else if (path.endsWith("/" + STREAM_NODE)) {
                    nextLevel.add(path + "/" + SEGMENTS_NODE);
                } else {
                    node.getValue().forEach(child -> nextLevel.add(path + "/" + child));
                }
            }
            level = nextLevel;
        }
        return null;
    }

    private Map<String, List<String>> children(List<String> paths, long deadlineNanos)
            throws ExecutionException, InterruptedException, TimeoutException {
        // Not from the cache, which can be older
        Map<String, CompletableFuture<List<String>>> futures = new LinkedHashMap<>();
        paths.forEach(path -> futures.put(path, sourceStore.getChildrenFromStore(path)));
        Map<String, List<String>> result = new LinkedHashMap<>();
        for (Map.Entry<String, CompletableFuture<List<String>>> future : futures.entrySet()) {
            result.put(future.getKey(),
                    future.getValue().get(deadlineNanos - System.nanoTime(), TimeUnit.NANOSECONDS));
        }
        return result;
    }
}
