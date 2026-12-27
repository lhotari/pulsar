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
package org.apache.pulsar.client.api.v5;

import io.oxia.testcontainers.OxiaContainer;
import org.apache.pulsar.broker.testcontext.NonClosingProxyHandler;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

/** Runs the tests of {@link V5TransactionPendingAckTest} on a broker with Oxia as its metadata store. */
@Test(groups = "broker")
public class V5TransactionPendingAckOxiaTest extends V5TransactionPendingAckTest {

    private OxiaContainer oxiaServer;
    private MetadataStoreExtended metadataStore;

    @Override
    protected void configureMetadataStores(PulsarTestContext.Builder builder) {
        oxiaServer = OxiaTestServer.start(1);
        try {
            metadataStore = MetadataStoreExtended.create("oxia://" + oxiaServer.getServiceAddress(),
                    MetadataStoreConfig.builder().fsyncEnable(false)
                            .metadataStoreName(MetadataStoreConfig.METADATA_STORE).build());
        } catch (MetadataStoreException e) {
            throw new IllegalStateException(e);
        }
        MetadataStoreExtended shared =
                NonClosingProxyHandler.createNonClosingProxy(metadataStore, MetadataStoreExtended.class);
        builder.localMetadataStore(shared).configurationMetadataStore(shared);
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        try {
            super.cleanup();
        } finally {
            if (metadataStore != null) {
                metadataStore.close();
                metadataStore = null;
            }
            if (oxiaServer != null) {
                oxiaServer.close();
                oxiaServer = null;
            }
        }
    }
}
