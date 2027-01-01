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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import java.util.Map;
import java.util.NoSuchElementException;
import org.testng.annotations.Test;

public class SegmentVectorTest {

    @Test
    public void behavesLikeAnImmutableMap() {
        Map<Long, String> expected = Map.of(1L, "a", 1000L, "c", 3L, "d");
        Map<Long, String> vector =
                SegmentVector.with(SegmentVector.copyOf(Map.of(1L, "a", 1000L, "b", 3L, "d")), 1000, "c");

        assertTrue(vector instanceof SegmentVector);
        assertTrue(vector.equals(expected) && expected.equals(vector));
        assertEquals(vector.hashCode(), expected.hashCode());
        assertEquals(Map.copyOf(vector), expected);
        assertEquals(vector.size(), 3);
        assertEquals(vector.get(1000L), "c");
        assertNull(vector.get(2L));
        assertNull(vector.get(null));
        assertNull(vector.get(1));
        assertTrue(vector.containsKey(3L));
        assertFalse(vector.containsKey(2L));

        var entries = vector.entrySet().iterator();
        var first = entries.next();
        assertThrows(UnsupportedOperationException.class, () -> first.setValue("e"));
        assertThrows(UnsupportedOperationException.class, entries::remove);
        entries.next();
        entries.next();
        assertFalse(entries.hasNext());
        assertThrows(NoSuchElementException.class, entries::next);
        assertThrows(UnsupportedOperationException.class, () -> vector.put(1L, "e"));
    }

    @Test
    public void aDerivedVectorLeavesTheOriginalAlone() {
        Map<Long, String> original = SegmentVector.copyOf(Map.of(1L, "a", 2L, "b"));
        assertEquals(SegmentVector.with(original, 2, "c"), Map.of(1L, "a", 2L, "c"));
        assertEquals(original, Map.of(1L, "a", 2L, "b"));
        assertThrows(IllegalArgumentException.class, () -> SegmentVector.with(original, 3, "c"));
    }

    @Test
    public void vectorsOfOneSegmentShareItsId() {
        Map<Long, String> original = SegmentVector.copyOf(Map.of(1000L, "a"));
        Map<Long, String> derived = SegmentVector.with(original, 1000, "b");
        assertEquals(derived, Map.of(1000L, "b"));
        assertSame(derived.keySet().iterator().next(), original.keySet().iterator().next());
        assertThrows(IllegalArgumentException.class, () -> SegmentVector.with(original, 1, "b"));
        assertThrows(IllegalArgumentException.class, () -> SegmentVector.with(Map.of(), 1, "b"));
    }
}
