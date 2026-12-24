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
package org.apache.pulsar.tests.performance.tools;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.testng.annotations.Test;

public class BacklogCheckMarkersTest {
    private static long deadline(long millis) {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
    }

    @Test
    public void eachSideWaitsForTheOthersMarkerOfTheRun() throws Exception {
        Path directory = Files.createTempDirectory("coordination").resolve("created");
        BacklogCheckMarkers.markCommitted(directory, "run-1");

        assertThatCode(() -> BacklogCheckMarkers.awaitCommitted(directory, "run-1", deadline(10_000)))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> BacklogCheckMarkers.awaitDrained(directory, "run-1", deadline(50)))
                .isInstanceOf(TimeoutException.class)
                .hasMessageContaining("the launcher to see the subscriptions without a backlog");
        BacklogCheckMarkers.markDrained(directory, "run-1");
        assertThatCode(() -> BacklogCheckMarkers.awaitDrained(directory, "run-1", deadline(10_000)))
                .doesNotThrowAnyException();
        // another run's marker isn't this run's
        assertThatThrownBy(() -> BacklogCheckMarkers.awaitCommitted(directory, "run-2", deadline(50)))
                .isInstanceOf(TimeoutException.class);
    }
}
