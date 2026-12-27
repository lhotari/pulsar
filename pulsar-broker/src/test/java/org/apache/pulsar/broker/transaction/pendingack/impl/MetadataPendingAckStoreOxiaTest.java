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
package org.apache.pulsar.broker.transaction.pendingack.impl;

import io.oxia.testcontainers.OxiaContainer;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

/**
 * Runs the tests of {@link MetadataPendingAckStoreTest} on Oxia. Each test gets its own server, since the tests use
 * the same transactions.
 */
@Test
public class MetadataPendingAckStoreOxiaTest extends MetadataPendingAckStoreTest {

    private OxiaContainer oxiaServer;

    @Override
    protected String startMetadataStore() {
        oxiaServer = OxiaTestServer.start(3);
        return "oxia://" + oxiaServer.getServiceAddress();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    public void tearDown() throws Exception {
        try {
            super.tearDown();
        } finally {
            if (oxiaServer != null) {
                oxiaServer.close();
                oxiaServer = null;
            }
        }
    }
}
