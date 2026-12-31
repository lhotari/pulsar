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
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.impl.ModularLoadManagerImpl;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.service.TopicPoliciesService;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfo;
import org.apache.pulsar.zookeeper.LocalBookkeeperEnsemble;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** Shuts down brokers that use a ZooKeeper server, with a session timeout that is longer than the shutdown may take. */
@Test(groups = "broker")
public class BrokerShutdownDeadlineTest {
    private static final long SHUTDOWN_TIMEOUT_MS = 5_000;
    private static final long SESSION_TIMEOUT_MS = 60_000;

    private final List<PulsarService> brokers = new CopyOnWriteArrayList<>();
    private LocalBookkeeperEnsemble bookkeeper;
    private String namespace;

    @BeforeMethod
    public void setup() throws Exception {
        bookkeeper = new LocalBookkeeperEnsemble(1, 0);
        bookkeeper.start();
        namespace = "tenant/ns-" + UUID.randomUUID();
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        for (PulsarService broker : brokers) {
            broker.getConfiguration().setBrokerShutdownTimeoutMs(0);
            closeAsync(broker).exceptionally(__ -> null).get(60, TimeUnit.SECONDS);
        }
        brokers.clear();
        bookkeeper.stop();
    }

    @DataProvider
    public Object[][] loadManagers() {
        return new Object[][] {{ModularLoadManagerImpl.class.getName()}, {ExtensibleLoadManagerImpl.class.getName()}};
    }

    @Test(dataProvider = "loadManagers", timeOut = 180_000)
    public void shutdownEndsWhileMetadataStoreIsUnreachable(String loadManager) throws Exception {
        try (Forwarder zookeeper = new Forwarder(bookkeeper.getZookeeperPort())) {
            PulsarService broker = startBroker(loadManager, zookeeper.getPort());
            createNamespace(broker, 1);
            @Cleanup
            PulsarClient client = PulsarClient.builder().serviceUrl(broker.getBrokerServiceUrl()).build();
            @Cleanup("closeAsync")
            Producer<byte[]> producer = client.newProducer().topic(namespace + "/topic")
                    .sendTimeout(2, TimeUnit.SECONDS).create();
            producer.send(new byte[1]);

            zookeeper.cut();
            assertClosesWithTimeout(closeAsync(broker));
            // another broker can own the bundle once the session has expired
            assertThatThrownBy(() -> producer.send(new byte[1]))
                    .isInstanceOf(PulsarClientException.TimeoutException.class);
        }
    }

    @Test(timeOut = 180_000)
    public void otherBrokerServesBundleThatWasNotUnloadedInTime() throws Exception {
        String loadManager = ModularLoadManagerImpl.class.getName();
        PulsarService broker = startBroker(loadManager, bookkeeper.getZookeeperPort());
        createNamespace(broker, 1);
        String topic = namespace + "/topic";
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(broker.getBrokerServiceUrl()).build();
        client.newProducer().topic(topic).create().close();
        holdUpUnload(broker, broker.getNamespaceService().getBundle(TopicName.get(topic)));
        PulsarService otherBroker = startBroker(loadManager, bookkeeper.getZookeeperPort());

        assertClosesWithTimeout(closeAsync(broker));

        assertServedWithin(Duration.ofSeconds(20), otherBroker, topic);
    }

    /** The shutdown gets stuck before it has told the load manager. */
    @Test(dataProvider = "loadManagers", timeOut = 180_000)
    public void otherBrokerServesBundleAfterShutdownThatIsStuck(String loadManager) throws Exception {
        PulsarService broker = startBroker(loadManager, bookkeeper.getZookeeperPort());
        createNamespace(broker, 1);
        String topic = namespace + "/topic";
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(broker.getBrokerServiceUrl()).build();
        client.newProducer().topic(topic).create().close();
        PulsarService otherBroker = startBroker(loadManager, bookkeeper.getZookeeperPort());
        CountDownLatch release = new CountDownLatch(1);
        TopicPoliciesService topicPoliciesService = broker.getTopicPoliciesService();
        TopicPoliciesService stuckOnClose = mock(TopicPoliciesService.class, delegatesTo(topicPoliciesService));
        doAnswer(invocation -> {
            release.await();
            topicPoliciesService.close();
            return null;
        }).when(stuckOnClose).close();
        broker.setTopicPoliciesService(stuckOnClose);
        try {
            assertClosesWithTimeout(closeAsync(broker));

            assertServedWithin(Duration.ofSeconds(20), otherBroker, topic);
        } finally {
            release.countDown();
        }
    }

    @Test(dataProvider = "loadManagers", timeOut = 180_000)
    public void otherBrokerServesBundlesAfterShutdownInTime(String loadManager) throws Exception {
        PulsarService broker = startBroker(loadManager, bookkeeper.getZookeeperPort());
        createNamespace(broker, 4);
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(broker.getBrokerServiceUrl()).build();
        for (int i = 0; i < 8; i++) {
            client.newProducer().topic(namespace + "/topic-" + i).create().close();
        }
        PulsarService otherBroker = startBroker(loadManager, bookkeeper.getZookeeperPort());

        closeAsync(broker).get(SHUTDOWN_TIMEOUT_MS, TimeUnit.MILLISECONDS);

        for (int i = 0; i < 8; i++) {
            assertServedWithin(Duration.ofSeconds(10), otherBroker, namespace + "/topic-" + i);
        }
    }

    /** 16 bundles take a second each, and the shutdown has 8 seconds for unloading them and closing the services. */
    @Test(timeOut = 180_000)
    public void bundlesAreUnloadedConcurrently() throws Exception {
        AtomicInteger maxUnloading = new AtomicInteger();
        PulsarService broker = startBrokerWithSlowBundles(4, maxUnloading);

        closeAsync(broker).get(10, TimeUnit.SECONDS);

        assertThat(maxUnloading).hasValue(4);
    }

    @Test(timeOut = 180_000)
    public void bundlesUnloadedOneByOneDoNotFitInTheTimeout() throws Exception {
        AtomicInteger maxUnloading = new AtomicInteger();
        PulsarService broker = startBrokerWithSlowBundles(1, maxUnloading);

        assertThatThrownBy(() -> closeAsync(broker).get(12, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
        assertThat(maxUnloading).hasValue(1);
    }

    private PulsarService startBrokerWithSlowBundles(int maxConcurrentUnload, AtomicInteger maxUnloading)
            throws Exception {
        PulsarService broker = startBroker(ModularLoadManagerImpl.class.getName(), bookkeeper.getZookeeperPort());
        broker.getConfiguration().setBrokerShutdownTimeoutMs(10_000);
        broker.getConfiguration().setBrokerShutdownMaxConcurrentUnload(maxConcurrentUnload);
        createNamespace(broker, 16);
        for (int i = 0; broker.getNamespaceService().getOwnedServiceUnits().stream()
                .filter(bundle -> bundle.getNamespaceObject().toString().equals(namespace)).count() < 16; i++) {
            broker.getAdminClient().lookups().lookupTopic(namespace + "/topic-" + i);
        }
        NamespaceService namespaceService = spy(broker.getNamespaceService());
        AtomicInteger unloading = new AtomicInteger();
        doAnswer(invocation -> {
            maxUnloading.accumulateAndGet(unloading.incrementAndGet(), Math::max);
            CompletableFuture<?> future = (CompletableFuture<?>) invocation.callRealMethod();
            return future.thenRunAsync(() -> { }, CompletableFuture.delayedExecutor(1, TimeUnit.SECONDS))
                    .whenComplete((__, ___) -> unloading.decrementAndGet());
        }).when(namespaceService).unloadNamespaceBundle(any(), anyLong(), any(), anyBoolean());
        broker.setNsService(namespaceService);
        return broker;
    }

    /** A new client can publish through the other broker long before the first broker's session expires. */
    private static void assertServedWithin(Duration time, PulsarService broker, String topic) throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(broker.getBrokerServiceUrl())
                .operationTimeout(2, TimeUnit.SECONDS).build();
        Awaitility.await().atMost(time).ignoreExceptions().untilAsserted(() -> {
            try (Producer<byte[]> producer = client.newProducer().topic(topic)
                    .sendTimeout(2, TimeUnit.SECONDS).create()) {
                producer.send(new byte[1]);
            }
            assertThat(broker.getBrokerService().getTopicReference(TopicName.get(topic).toString())).isPresent();
        });
    }

    /** On a thread of its own, so that the test also ends if the call itself doesn't return. */
    private static CompletableFuture<Void> closeAsync(PulsarService broker) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        Thread thread = new Thread(() -> broker.closeAsync().whenComplete((__, e) -> {
            if (e != null) {
                future.completeExceptionally(e);
            } else {
                future.complete(null);
            }
        }), "test-close-broker");
        thread.setDaemon(true);
        thread.start();
        return future;
    }

    /** Lets the bundle's unload wait until it times out, for a topic whose loading never ends. */
    private static void holdUpUnload(PulsarService broker, NamespaceBundle bundle) {
        for (int i = 0;; i++) {
            TopicName topic = TopicName.get("persistent://" + bundle.getNamespaceObject() + "/never-loaded-" + i);
            if (bundle.includes(topic)) {
                broker.getBrokerService().getTopics().put(topic.toString(), new CompletableFuture<>());
                return;
            }
        }
    }

    private static void assertClosesWithTimeout(CompletableFuture<Void> closeFuture) {
        assertThatThrownBy(() -> closeFuture.get(SHUTDOWN_TIMEOUT_MS + 2_000, TimeUnit.MILLISECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
        assertThat(closeFuture).isDone();
    }

    private void createNamespace(PulsarService broker, int bundles) throws Exception {
        PulsarAdmin admin = broker.getAdminClient();
        admin.clusters().createCluster("test", ClusterData.builder().serviceUrl(broker.getWebServiceAddress()).build());
        admin.tenants().createTenant("tenant", TenantInfo.builder().allowedClusters(Set.of("test")).build());
        admin.namespaces().createNamespace(namespace, bundles);
    }

    private PulsarService startBroker(String loadManager, int zookeeperPort) throws Exception {
        ServiceConfiguration config = new ServiceConfiguration();
        config.setClusterName("test");
        config.setAdvertisedAddress("localhost");
        config.setBrokerServicePort(Optional.of(0));
        config.setWebServicePort(Optional.of(0));
        config.setMetadataStoreUrl("zk:127.0.0.1:" + zookeeperPort);
        config.setMetadataStoreSessionTimeoutMillis(SESSION_TIMEOUT_MS);
        config.setBrokerShutdownTimeoutMs(SHUTDOWN_TIMEOUT_MS);
        config.setLoadManagerClassName(loadManager);
        config.setLoadBalancerSheddingEnabled(false);
        config.setManagedLedgerDefaultEnsembleSize(1);
        config.setManagedLedgerDefaultWriteQuorum(1);
        config.setManagedLedgerDefaultAckQuorum(1);
        PulsarService broker = new PulsarService(config);
        brokers.add(broker);
        broker.start();
        return broker;
    }

    /** Forwards connections to ZooKeeper until it is cut, so that only the broker under test loses its connection. */
    private static final class Forwarder implements AutoCloseable {
        private final ServerSocket server;
        private final List<Socket> sockets = new CopyOnWriteArrayList<>();
        private volatile boolean cut;

        Forwarder(int targetPort) throws IOException {
            server = new ServerSocket(0);
            startThread(() -> {
                while (!server.isClosed()) {
                    try {
                        Socket in = server.accept();
                        sockets.add(in);
                        if (cut) {
                            in.close();
                            continue;
                        }
                        Socket out = new Socket("127.0.0.1", targetPort);
                        sockets.add(out);
                        startThread(() -> transfer(in, out));
                        startThread(() -> transfer(out, in));
                    } catch (IOException e) {
                        // closed
                    }
                }
            });
        }

        int getPort() {
            return server.getLocalPort();
        }

        void cut() throws IOException {
            cut = true;
            for (Socket socket : sockets) {
                socket.close();
            }
        }

        @Override
        public void close() throws IOException {
            server.close();
            cut();
        }

        private static void startThread(Runnable runnable) {
            Thread thread = new Thread(runnable, "test-zookeeper-forwarder");
            thread.setDaemon(true);
            thread.start();
        }

        private static void transfer(Socket from, Socket to) {
            try (InputStream in = from.getInputStream(); OutputStream out = to.getOutputStream()) {
                in.transferTo(out);
            } catch (IOException e) {
                // cut
            }
        }
    }
}
