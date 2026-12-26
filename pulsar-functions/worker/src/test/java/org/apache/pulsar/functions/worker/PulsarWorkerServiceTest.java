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
package org.apache.pulsar.functions.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.common.conf.InternalConfigurationData;
import org.apache.pulsar.functions.worker.PulsarWorkerService.PulsarClientCreator;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class PulsarWorkerServiceTest {

    @DataProvider
    public Object[][] packageManagement() {
        return new Object[][]{{true}, {false}};
    }

    /** DistributedLog, which stores packages in BookKeeper, needs ZooKeeper. */
    @Test(dataProvider = "packageManagement")
    public void testStandaloneWorkerWithoutZooKeeper(boolean enabled) throws Exception {
        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setFunctionsWorkerEnablePackageManagement(enabled);

        assertThat(initAsStandalone(workerConfig, "oxia://localhost:6648/broker")).isNull();
    }

    @Test
    public void testStandaloneWorkerWithZooKeeper() throws Exception {
        WorkerConfig workerConfig = new WorkerConfig();
        // Don't connect to ZooKeeper
        workerConfig.setInitializedDlogMetadata(true);

        assertThat(initAsStandalone(workerConfig, "zk:localhost:2181"))
                .isEqualTo(URI.create("distributedlog://localhost:2181/pulsar/functions"));
    }

    @Test
    public void testPackagesWithoutBookKeeperStorage() {
        String message = "This functions worker can't store packages in BookKeeper";
        assertThatThrownBy(() -> WorkerUtils.uploadToBookKeeper(null, new ByteArrayInputStream(new byte[0]), "path"))
                .isInstanceOf(IOException.class).hasMessageContaining(message);
        assertThatThrownBy(() -> WorkerUtils.downloadFromBookkeeper(null, new ByteArrayOutputStream(), "path"))
                .isInstanceOf(IOException.class).hasMessageContaining(message);
        assertThatThrownBy(() -> WorkerUtils.deleteFromBookkeeper(null, "path"))
                .isInstanceOf(IOException.class).hasMessageContaining(message);
    }

    private static URI initAsStandalone(WorkerConfig workerConfig, String metadataStoreUrl) throws Exception {
        workerConfig.setPulsarFunctionsNamespace("public/functions");
        workerConfig.setPulsarFunctionsCluster("test");
        PulsarAdmin admin = mock(PulsarAdmin.class, RETURNS_DEEP_STUBS);
        when(admin.brokers().getInternalConfigurationData()).thenReturn(
                new InternalConfigurationData(metadataStoreUrl, metadataStoreUrl, "/ledgers", null, null));
        PulsarClientCreator clientCreator = mock(PulsarClientCreator.class);
        when(clientCreator.newPulsarAdmin(any(), any())).thenReturn(admin);
        PulsarWorkerService workerService = new PulsarWorkerService(clientCreator);
        try {
            workerService.initAsStandalone(workerConfig);
            return workerService.getDlogUri();
        } finally {
            workerService.stop();
        }
    }
}
