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

import static org.assertj.core.api.Assertions.assertThat;
import java.nio.file.Files;
import java.nio.file.Path;
import org.testng.annotations.Test;

public class SourceGapsTest {
    @Test
    public void keepsTheLongestGapOfEachSecond() throws Exception {
        SourceGaps gaps = new SourceGaps(1);
        gaps.received("p0", 10_000, 10_100);
        gaps.received("p0", 10_100, 10_150);
        gaps.received("p0", 10_200, 10_400);
        // recorded late by another thread
        gaps.received("p0", 10_200, 10_300);
        gaps.received("p0", 10_900, 15_000);
        Path file = Files.createTempFile("gaps", ".csv");
        gaps.write(file);
        assertThat(file).hasContent("topic,endEpochMs,gapMillis\np0,10400,250\np0,15000,4600\n");
        Files.delete(file);
    }

    @Test
    public void recoversWithAMessagePublishedAfterTheStopFromEverySource() {
        SourceGaps gaps = new SourceGaps(2);
        gaps.received("p0", 10_000, 10_100);
        gaps.received("p1", 10_000, 10_100);
        assertThat(gaps.recoveredEpochMs()).isZero();
        gaps.stopped(20_000);
        gaps.received("p0", 20_100, 20_200);
        // published before it
        gaps.received("p1", 19_900, 20_300);
        assertThat(gaps.recoveredEpochMs()).isZero();
        gaps.received("p1", 20_400, 25_000);
        gaps.received("p0", 26_000, 26_100);
        assertThat(gaps.recoveredEpochMs()).isEqualTo(25_000);
        // the next broker
        gaps.stopped(30_000);
        assertThat(gaps.recoveredEpochMs()).isZero();
    }
}
