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
package org.apache.pulsar.client.admin.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.testng.annotations.Test;

public class MetadataMigrationImplTest {

    /** A second request would be refused, although the first one has started the migration. */
    @Test
    public void testStartIsNotRepeatedWhenTheResponseIsLost() throws Exception {
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/admin/v2/metadata/migration/start", exchange -> {
            requests.incrementAndGet();
            // Closes the connection without a response
            exchange.close();
        });
        server.start();
        try (PulsarAdmin admin = PulsarAdmin.builder()
                .serviceHttpUrl("http://127.0.0.1:" + server.getAddress().getPort()).build()) {
            assertThatThrownBy(() -> admin.metadataMigration().start("oxia://localhost:6648")
                    .get(30, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
        } finally {
            server.stop(0);
        }
        assertThat(requests).hasValue(1);
    }
}
