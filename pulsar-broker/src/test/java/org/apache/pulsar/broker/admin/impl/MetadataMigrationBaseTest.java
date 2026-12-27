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
package org.apache.pulsar.broker.admin.impl;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.Optional;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.functions.worker.WorkerConfig;
import org.apache.pulsar.packages.management.storage.bookkeeper.BookKeeperPackagesStorageProvider;
import org.apache.pulsar.packages.management.storage.filesystem.FileSystemPackagesStorageProvider;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class MetadataMigrationBaseTest {

    @DataProvider
    public Object[][] settings() {
        String bookKeeper = BookKeeperPackagesStorageProvider.class.getName();
        String files = FileSystemPackagesStorageProvider.class.getName();
        // Functions worker, whether it uses the package management, whether that is enabled, its storage, expected
        return new Object[][]{
                {false, false, false, bookKeeper, false},
                {false, false, true, bookKeeper, true},
                {false, false, true, files, false},
                {true, false, false, bookKeeper, true},
                {true, false, true, files, true},
                {true, true, true, bookKeeper, true},
                {true, true, true, files, false}};
    }

    @Test(dataProvider = "settings")
    public void testStoresPackagesInBookKeeper(boolean worker, boolean workerUsesPackageManagement,
                                               boolean packageManagement, String provider, boolean expected) {
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setEnablePackagesManagement(packageManagement);
        conf.setPackagesManagementStorageProvider(provider);
        WorkerConfig workerConfig = new WorkerConfig();
        workerConfig.setFunctionsWorkerEnablePackageManagement(workerUsesPackageManagement);

        assertThat(MetadataMigrationBase.storesPackagesInBookKeeper(conf,
                worker ? Optional.of(workerConfig) : Optional.empty())).isEqualTo(expected);
    }
}
