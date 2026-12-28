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
package org.apache.pulsar.client.impl;

/**
 * The common moments at which the producers of a connection flush their batches when they align their flushes: an
 * origin plus the multiples of a producer's publish delay. Only differences of {@link System#nanoTime()} values are
 * used, so the times stay right when the clock's value wraps.
 */
final class BatchFlushGrid {

    private BatchFlushGrid() {
    }

    /** The time until the next point after {@code now}: above 0, and at most the delay. */
    static long nanosUntilNextPoint(long now, long origin, long delay) {
        return delay - Math.floorMod(now - origin, delay);
    }

    /** The last point at or before {@code now}. */
    static long lastPoint(long now, long origin, long delay) {
        return now - Math.floorMod(now - origin, delay);
    }
}
