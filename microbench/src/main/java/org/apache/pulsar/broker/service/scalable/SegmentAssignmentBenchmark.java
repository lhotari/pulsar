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
package org.apache.pulsar.broker.service.scalable;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.pulsar.common.naming.TopicName;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

/**
 * One computation of a group's assignment. The controller does one at each registration, one after the other, so a
 * group of N consumers that reconnects at once takes about N of them, beside the rest of a registration, which isn't
 * measured. A CHECKPOINT group gets its segments in turn, and is also spared the check for undrained ancestors.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class SegmentAssignmentBenchmark {
    @Param({"STREAM", "CHECKPOINT"})
    public String type;

    /** Segments and consumers. */
    @Param({"16x4", "64x40", "64x64", "1000x64"})
    public String size;

    private ScheduledExecutorService scheduler;
    private SubscriptionCoordinator coordinator;

    @Setup
    public void setup() {
        String[] sizes = size.split("x");
        scheduler = Executors.newSingleThreadScheduledExecutor();
        coordinator = new SubscriptionCoordinator("subscription", TopicName.get("topic://public/default/orders"),
                SegmentLayout.fromMetadata(ScalableTopicController.createInitialMetadata(
                        Integer.parseInt(sizes[0]), 4, Map.of())), null, scheduler, Duration.ofDays(1));
        if (type.equals("STREAM")) {
            coordinator.installDrainChecker((segment, subscription) -> CompletableFuture.completedFuture(false));
        } else {
            coordinator.markCheckpointGroup();
        }
        List<String> names = IntStream.range(0, Integer.parseInt(sizes[1]))
                .mapToObj(i -> "v5-stream-%08x".formatted(i * 0x9E3779B9)).toList();
        coordinator.restoreConsumers(names);
    }

    @TearDown
    public void tearDown() {
        coordinator.close();
        scheduler.shutdownNow();
    }

    @Benchmark
    public Map<ConsumerSession, ConsumerAssignment> assign() {
        return coordinator.currentAssignment();
    }
}
