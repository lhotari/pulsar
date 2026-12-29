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
package org.apache.pulsar.client.impl.v5;

import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.BiConsumer;

/**
 * An immutable position vector of two or more segments, made to be cheap to derive from the previous one: a stream
 * consumer creates one for each message, and only the position of the message's own segment differs. The segment ids
 * are shared by all vectors derived from the same copy.
 *
 * <p>The iteration order is that of the {@link Map#copyOf} it was derived from.
 *
 * @param <V> the position of a segment
 */
final class SegmentVector<V> extends AbstractMap<Long, V> {

    private final Long[] segmentIds;
    private final V[] positions;

    private SegmentVector(Long[] segmentIds, V[] positions) {
        this.segmentIds = segmentIds;
        this.positions = positions;
    }

    /** An immutable copy of the positions, from which {@link #with} can derive others. */
    @SuppressWarnings("unchecked")
    static <V> Map<Long, V> copyOf(Map<Long, V> positionsBySegment) {
        Map<Long, V> copy = Map.copyOf(positionsBySegment);
        if (copy.size() < 2) {
            return copy;
        }
        Long[] segmentIds = new Long[copy.size()];
        V[] positions = (V[]) new Object[copy.size()];
        int i = 0;
        for (var entry : copy.entrySet()) {
            segmentIds[i] = entry.getKey();
            positions[i++] = entry.getValue();
        }
        return new SegmentVector<>(segmentIds, positions);
    }

    /** The vector, which {@link #copyOf} or this method returned, with another position of one of its segments. */
    static <V> Map<Long, V> with(Map<Long, V> vector, long segmentId, V position) {
        if (vector instanceof SegmentVector<V> segmentVector) {
            return segmentVector.with(segmentId, position);
        }
        Long onlySegmentId = vector.isEmpty() ? null : vector.keySet().iterator().next();
        if (onlySegmentId == null || onlySegmentId != segmentId) {
            throw new IllegalArgumentException("The vector doesn't have segment " + segmentId);
        }
        // The same boxed id, so that the vectors of held message ids don't each keep another one
        return Map.of(onlySegmentId, position);
    }

    private SegmentVector<V> with(long segmentId, V position) {
        int index = indexOf(segmentId);
        if (index < 0) {
            throw new IllegalArgumentException("The vector doesn't have segment " + segmentId);
        }
        V[] newPositions = positions.clone();
        newPositions[index] = position;
        return new SegmentVector<>(segmentIds, newPositions);
    }

    private int indexOf(long segmentId) {
        for (int i = 0; i < segmentIds.length; i++) {
            if (segmentIds[i] == segmentId) {
                return i;
            }
        }
        return -1;
    }

    @Override
    public int size() {
        return positions.length;
    }

    @Override
    public V get(Object segmentId) {
        int index = segmentId instanceof Long id ? indexOf(id) : -1;
        return index < 0 ? null : positions[index];
    }

    @Override
    public boolean containsKey(Object segmentId) {
        return get(segmentId) != null;
    }

    @Override
    public void forEach(BiConsumer<? super Long, ? super V> action) {
        for (int i = 0; i < positions.length; i++) {
            action.accept(segmentIds[i], positions[i]);
        }
    }

    @Override
    public Set<Entry<Long, V>> entrySet() {
        return new AbstractSet<>() {
            @Override
            public int size() {
                return positions.length;
            }

            @Override
            public Iterator<Entry<Long, V>> iterator() {
                return new Iterator<>() {
                    private int next;

                    @Override
                    public boolean hasNext() {
                        return next < positions.length;
                    }

                    @Override
                    public Entry<Long, V> next() {
                        if (!hasNext()) {
                            throw new NoSuchElementException();
                        }
                        return Map.entry(segmentIds[next], positions[next++]);
                    }
                };
            }
        };
    }
}
