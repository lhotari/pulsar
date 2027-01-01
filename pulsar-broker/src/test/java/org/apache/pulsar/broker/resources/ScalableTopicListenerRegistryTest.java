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
package org.apache.pulsar.broker.resources;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Coverage for the {@code MetadataPathListener} registry on
 * {@link ScalableTopicResources}: register / deregister behaviour, exact-path
 * dispatch, and the no-leak property the registry exists to enforce.
 *
 * <p>The bug it prevents: pre-registry, every {@code DagWatchSession} called
 * {@code MetadataStore.registerListener} directly. The store has no
 * {@code unregisterListener}, so each closed session left a stale listener
 * registered for the broker's lifetime — both a memory leak and a
 * per-notification dispatch tax that grew linearly with total sessions ever
 * opened.
 */
public class ScalableTopicListenerRegistryTest {

    private MetadataStoreExtended store;
    private ScalableTopicResources resources;

    @BeforeMethod
    public void setUp() throws Exception {
        store = new LocalMemoryMetadataStore("memory:local",
                MetadataStoreConfig.builder().build());
        resources = new ScalableTopicResources(store, 30);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (store != null) {
            store.close();
        }
    }

    @Test
    public void deregisterStopsDispatchToListener() {
        // The whole point of the registry: a deregistered listener must NOT receive
        // events even if the path still matches. This is the leak fix proper —
        // pre-registry, a closed session would keep ticking on every namespace event
        // for the broker's lifetime.
        var listener = new RecordingListener("/topics/tenant/ns/some-topic");
        resources.registerPathListener(listener);
        resources.handleNotification(new Notification(NotificationType.Modified,
                "/topics/tenant/ns/some-topic"));
        assertEquals(listener.received.size(), 1, "registered listener should see its event");

        resources.deregisterPathListener(listener);
        resources.handleNotification(new Notification(NotificationType.Modified,
                "/topics/tenant/ns/some-topic"));
        assertEquals(listener.received.size(), 1,
                "deregistered listener must not see further events");
    }

    @Test
    public void dispatchesOnlyOnExactPathMatch() {
        // Path filter is exact-equal — a notification for a sibling topic must not
        // wake up listeners on a different topic.
        var watching = new RecordingListener("/topics/tenant/ns/a");
        var bystander = new RecordingListener("/topics/tenant/ns/b");
        resources.registerPathListener(watching);
        resources.registerPathListener(bystander);

        resources.handleNotification(new Notification(NotificationType.Modified,
                "/topics/tenant/ns/a"));

        assertEquals(watching.received.size(), 1);
        assertTrue(bystander.received.isEmpty(),
                "sibling topic listener must not receive events on /a");
    }

    @Test
    public void multipleListenersOnSamePathAllReceive() {
        // Two sessions can watch the same topic (rare but legal) — both must fire.
        String path = "/topics/tenant/ns/shared";
        var l1 = new RecordingListener(path);
        var l2 = new RecordingListener(path);
        resources.registerPathListener(l1);
        resources.registerPathListener(l2);

        resources.handleNotification(new Notification(NotificationType.Modified, path));

        assertEquals(l1.received.size(), 1);
        assertEquals(l2.received.size(), 1);
    }

    @Test
    public void listenerExceptionDoesNotInterruptOtherListeners() {
        // One bad listener throwing must not poison the dispatch loop — the next
        // listener on the same path must still see the event.
        String path = "/topics/tenant/ns/x";
        var throwing = new ScalableTopicResources.MetadataPathListener() {
            @Override public String getMetadataPath() {
                return path;
            }
            @Override public void onNotification(Notification notification) {
                throw new RuntimeException("boom");
            }
        };
        var ok = new RecordingListener(path);
        resources.registerPathListener(throwing);
        resources.registerPathListener(ok);

        resources.handleNotification(new Notification(NotificationType.Modified, path));

        assertEquals(ok.received.size(), 1, "well-behaved listener should still see the event");
    }

    @Test
    public void deregisterIsIdempotent() {
        var listener = new RecordingListener("/topics/tenant/ns/a");
        resources.registerPathListener(listener);
        resources.deregisterPathListener(listener);
        resources.deregisterPathListener(listener); // must not throw
        // Deregistering one we never registered must also be silent.
        resources.deregisterPathListener(new RecordingListener("/topics/tenant/ns/never"));
    }

    @Test
    public void registeringAgainRefreshesThePath() {
        var listener = new RecordingListener("/topics/tenant/ns/a");
        resources.registerPathListener(listener);
        resources.registerPathListener(listener);
        resources.handleNotification(new Notification(NotificationType.Modified, "/topics/tenant/ns/a"));
        assertEquals(listener.received.size(), 1, "a listener that registered twice must see an event once");

        listener.path = "/topics/tenant/ns/b";
        resources.registerPathListener(listener);
        resources.handleNotification(new Notification(NotificationType.Modified, "/topics/tenant/ns/a"));
        assertEquals(listener.received.size(), 1, "the previous path must not reach the listener");
        resources.handleNotification(new Notification(NotificationType.Modified, "/topics/tenant/ns/b"));
        assertEquals(listener.received.size(), 2);

        // By the path that it registered with, whatever it returns now
        listener.path = "/topics/tenant/ns/c";
        resources.deregisterPathListener(listener);
        resources.handleNotification(new Notification(NotificationType.Modified, "/topics/tenant/ns/b"));
        assertEquals(listener.received.size(), 2);
    }

    @Test
    public void listenerThatAnotherOneMovesDoesNotReceiveItsPreviousPath() {
        String path = "/topics/tenant/ns/a";
        List<RecordingListener> both = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            both.add(new RecordingListener(path) {
                @Override
                public void onNotification(Notification notification) {
                    super.onNotification(notification);
                    // Whichever comes first moves the other
                    RecordingListener other = both.get(both.get(0) == this ? 1 : 0);
                    other.path = "/topics/tenant/ns/b";
                    resources.registerPathListener(other);
                }
            });
        }
        both.forEach(resources::registerPathListener);

        resources.handleNotification(new Notification(NotificationType.Modified, path));

        assertEquals(both.get(0).received.size() + both.get(1).received.size(), 1);
    }

    @Test
    public void namespaceListenerThatAnotherOneMovesDoesNotReceiveItsPreviousNamespace() {
        class Listener implements ScalableTopicResources.NamespaceListener {
            NamespaceName namespace = NamespaceName.get("tenant/ns");
            Listener other;
            int received;

            @Override public NamespaceName getNamespaceName() {
                return namespace;
            }
            @Override public void onNotification(Notification notification) {
                received++;
                // Whichever comes first moves the other
                other.namespace = NamespaceName.get("tenant/ns2");
                resources.registerNamespaceListener(other);
            }
        }
        var first = new Listener();
        var second = new Listener();
        first.other = second;
        second.other = first;
        resources.registerNamespaceListener(first);
        resources.registerNamespaceListener(second);

        resources.handleNotification(new Notification(NotificationType.Modified, "/topics/tenant/ns/a"));

        assertEquals(first.received + second.received, 1);
    }

    @Test
    public void failedRefreshKeepsThePreviousPath() {
        var listener = new RecordingListener("/topics/tenant/ns/a");
        resources.registerPathListener(listener);
        listener.path = null;
        assertThrows(NullPointerException.class, () -> resources.registerPathListener(listener));

        resources.handleNotification(new Notification(NotificationType.Modified, "/topics/tenant/ns/a"));
        assertEquals(listener.received.size(), 1);
    }

    @Test
    public void listenerIsKeptWhileOthersOfItsPathComeAndGo() throws Exception {
        String path = "/topics/tenant/ns/a";
        var stop = new AtomicBoolean();
        var started = new CountDownLatch(1);
        var others = CompletableFuture.runAsync(() -> {
            var other = new RecordingListener(path);
            while (!stop.get()) {
                resources.registerPathListener(other);
                resources.deregisterPathListener(other);
                started.countDown();
            }
        });
        try {
            assertTrue(started.await(10, TimeUnit.SECONDS));
            for (int i = 0; i < 20_000; i++) {
                var listener = new RecordingListener(path);
                resources.registerPathListener(listener);
                resources.handleNotification(new Notification(NotificationType.Modified, path));
                assertEquals(listener.received.size(), 1);
                resources.deregisterPathListener(listener);
            }
        } finally {
            stop.set(true);
            others.get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    public void namespaceListenerReceivesOnlyTheRecordsOfItsNamespace() {
        List<String> received = new ArrayList<>();
        var namespace = new AtomicReference<>(NamespaceName.get("tenant/ns"));
        var listener = new ScalableTopicResources.NamespaceListener() {
            @Override public NamespaceName getNamespaceName() {
                return namespace.get();
            }
            @Override public void onNotification(Notification notification) {
                received.add(notification.getPath());
                throw new RuntimeException("boom");
            }
        };
        var second = new ArrayList<String>();
        resources.registerNamespaceListener(listener);
        resources.registerNamespaceListener(new ScalableTopicResources.NamespaceListener() {
            @Override public NamespaceName getNamespaceName() {
                return NamespaceName.get("tenant/ns");
            }
            @Override public void onNotification(Notification notification) {
                second.add(notification.getPath());
            }
        });
        List<String> paths = List.of("/topics/tenant/ns/a", "/topics/tenant/ns", "/topics/tenant/ns/a/controller",
                "/topics/tenant/ns/a/subscriptions/s", "/topics/tenant/ns2/b", "/topics/other/ns/c",
                "/topics/tenant/ns//a", "/topics/tenant/ns/a/",
                "/admin/tenant/ns/d", "/topics", "/");
        paths.forEach(path -> resources.handleNotification(new Notification(NotificationType.Modified, path)));
        assertEquals(received, List.of("/topics/tenant/ns/a"));
        assertEquals(second, received, "a listener that throws must not stop the others");

        namespace.set(NamespaceName.get("tenant/ns2"));
        resources.registerNamespaceListener(listener);
        paths.forEach(path -> resources.handleNotification(new Notification(NotificationType.Modified, path)));
        assertEquals(received, List.of("/topics/tenant/ns/a", "/topics/tenant/ns2/b"));
        assertEquals(second.size(), 2, "moving a listener must not affect the others of its namespace");

        resources.deregisterNamespaceListener(listener);
        resources.deregisterNamespaceListener(listener);
        paths.forEach(path -> resources.handleNotification(new Notification(NotificationType.Modified, path)));
        assertEquals(received.size(), 2);
    }

    private static class RecordingListener
            implements ScalableTopicResources.MetadataPathListener {
        String path;
        final List<Notification> received = new ArrayList<>();

        RecordingListener(String path) {
            this.path = path;
        }

        @Override
        public String getMetadataPath() {
            return path;
        }

        @Override
        public void onNotification(Notification notification) {
            received.add(notification);
        }
    }
}
