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
package org.apache.pulsar.tests.performance.launcher;

import static org.assertj.core.api.Assertions.assertThat;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.testng.annotations.Test;

public class BrokerRestartsTest {
    @Test
    public void tellsAGracefulStopFromAKill() {
        assertThat(BrokerRestarts.exit("""
                2026-12-28 20:00:00,000 INFO waiting for broker to stop
                2026-12-28 20:00:03,000 INFO stopped: broker (exit status 143)
                2026-12-28 20:00:03,100 INFO spawned: 'broker' with pid 300
                """)).isEqualTo("exit status 143");
        assertThat(BrokerRestarts.exit("""
                2026-12-28 20:01:30,000 WARN killing 'broker' (52) with SIGKILL
                2026-12-28 20:01:30,010 WARN stopped: broker (terminated by SIGKILL)
                """)).isEqualTo("SIGKILL");
        assertThat(BrokerRestarts.exit("INFO waiting for broker to stop")).isNull();
    }

    @Test
    public void readsHowLongTheUnloadingTook() {
        assertThat(BrokerRestarts.unloadSeconds("INFO other\nINFO BrokerService - Unloading namespace-bundles completed"
                + " in seconds {closeTopicsTimeSeconds=2.25, size=70}")).isEqualTo(2.25);
        assertThat(BrokerRestarts.unloadSeconds("INFO other closeTopicsTimeSeconds=1.0")).isNull();
    }

    @Test
    public void findsTheBundleOfATopicByItsNamesHash() {
        // The CRC-32 of 123456789 is 0xcbf43926
        assertThat(BrokerRestarts.contains("public/restarts/0xcbf43926_0xcbf43927", "123456789")).isTrue();
        assertThat(BrokerRestarts.contains("public/restarts/0xcbf43925_0xcbf43926", "123456789")).isFalse();
        assertThat(BrokerRestarts.contains("public/restarts/0x80000000_0xffffffff", "123456789")).isTrue();
    }

    @Test
    public void takesEachSourcesLongestGapInTheWindow() throws Exception {
        Path file = Files.createTempFile("source-gaps", ".csv");
        Files.write(file, List.of("topic,endEpochMs,gapMillis", "p0,1000,900", "p0,1500,40", "p0,1900,300",
                "p1,2000,50", "p1,2001,700"));
        // The end of the window counts, its start doesn't
        assertThat(BrokerRestarts.gaps(List.of(file, file), 1_000, 2_000))
                .isEqualTo(new BrokerRestarts.Gaps(4, 50, 300, 300));
        assertThat(BrokerRestarts.gaps(List.of(file), 5_000, 6_000)).isEqualTo(new BrokerRestarts.Gaps(0, 0, 0, 0));
        Files.delete(file);
    }

    @Test
    public void hasTheSupervisorGiveTheBrokerTimeToStop() throws Exception {
        Path directory = Files.createTempDirectory("supervisor");
        Path file = BrokerRestarts.writeSupervisorFile(directory, 90);
        assertThat(file).content().contains("stopwaitsecs=90\n", "autostart=true\n", "autorestart=false\n",
                "command=/pulsar/bin/pulsar broker\n");
        Files.delete(file);
        Files.delete(directory);
    }
}
