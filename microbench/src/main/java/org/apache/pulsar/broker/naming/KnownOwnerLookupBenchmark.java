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
package org.apache.pulsar.broker.naming;

import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.NoopLoadManager;
import org.apache.pulsar.broker.lookup.LookupResult;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.PoliciesUtil;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.coordination.CoordinationService;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.coordination.impl.CoordinationServiceImpl;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Threads;
import org.openjdk.jmh.annotations.Warmup;

/**
 * Measures topic lookups by several threads when this broker owns all bundles of the namespace, such as after a
 * restart of clients or while the layouts of scalable topics are pushed. The metadata store is in memory.
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
@Threads(8)
@Fork(3)
public class KnownOwnerLookupBenchmark {
    private static final NamespaceName NAMESPACE = NamespaceName.get("public/known-owner-lookup-benchmark");
    private static final int BUNDLES = 4;
    private static final int TOPICS = 64;

    /** Has only what lookups need, and isn't started. */
    private static class LookupPulsarService extends PulsarService {
        private final MetadataStoreExtended store;
        private final CoordinationService coordinationService;
        private final PulsarResources resources;
        private final AtomicReference<LoadManager> loadManager = new AtomicReference<>(new NoopLoadManager());

        LookupPulsarService(ServiceConfiguration conf) throws Exception {
            super(conf);
            store = MetadataStoreExtended.create("memory:known-owner-lookup", MetadataStoreConfig.builder().build());
            coordinationService = new CoordinationServiceImpl(store);
            resources = new PulsarResources(store, store);
        }

        @Override
        public MetadataStoreExtended getLocalMetadataStore() {
            return store;
        }

        @Override
        public CoordinationService getCoordinationService() {
            return coordinationService;
        }

        @Override
        public PulsarResources getPulsarResources() {
            return resources;
        }

        @Override
        public AtomicReference<LoadManager> getLoadManager() {
            return loadManager;
        }

        @Override
        public String getBrokerId() {
            return "localhost:8080";
        }

        @Override
        public String getBrokerServiceUrl() {
            return "pulsar://localhost:6650";
        }

        @Override
        public String getWebServiceAddress() {
            return "http://localhost:8080";
        }
    }

    @State(Scope.Benchmark)
    public static class Broker {
        private final TopicName[] topics = new TopicName[TOPICS];
        private final LookupOptions options = LookupOptions.builder().readOnly(false).authoritative(false).build();
        private LookupPulsarService pulsar;
        private NamespaceService namespaceService;

        @Setup(Level.Trial)
        public void setup() throws Exception {
            ServiceConfiguration conf = new ServiceConfiguration();
            conf.setClusterName("benchmark");
            conf.setAdvertisedAddress("localhost");
            conf.setMetadataStoreUrl("memory:known-owner-lookup");
            pulsar = new LookupPulsarService(conf);
            Policies policies = new Policies();
            policies.bundles = PoliciesUtil.getBundles(BUNDLES);
            pulsar.resources.getNamespaceResources().createPolicies(NAMESPACE, policies);
            namespaceService = new NamespaceService(pulsar);
            for (int i = 0; i < TOPICS; i++) {
                topics[i] = TopicName.get("persistent", NAMESPACE, "topic-" + i);
                NamespaceBundle bundle = namespaceService.getBundleAsync(topics[i]).get(10, TimeUnit.SECONDS);
                namespaceService.getOwnershipCache().tryAcquiringOwnership(bundle).get(10, TimeUnit.SECONDS);
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() throws Exception {
            namespaceService.close();
            pulsar.store.close();
            // The rest is left to the end of the fork. Closing the coordination service would unload the bundles,
            // which needs a broker that is started.
            pulsar.getExecutor().shutdownNow();
        }
    }

    @State(Scope.Thread)
    public static class Position {
        private int next;
    }

    @Benchmark
    public Optional<LookupResult> lookup(Broker broker, Position position) throws Exception {
        TopicName topic = broker.topics[position.next++ & (TOPICS - 1)];
        return broker.namespaceService.getBrokerServiceUrlAsync(topic, broker.options).get();
    }
}
