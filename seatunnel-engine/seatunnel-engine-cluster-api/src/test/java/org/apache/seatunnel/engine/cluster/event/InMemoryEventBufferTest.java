/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.engine.cluster.event;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

class InMemoryEventBufferTest {

    @Test
    void readsTheEventsItStored() {
        InMemoryEventBuffer<String> buffer = new InMemoryEventBuffer<>(4);
        buffer.add("a");
        buffer.add("b");

        Assertions.assertEquals(0L, buffer.headSequence());
        Assertions.assertEquals(1L, buffer.tailSequence());

        EventBufferBatch<String> batch = buffer.readMany(0L, 0, 10);
        Assertions.assertEquals(2, batch.size());
        Assertions.assertEquals(2, batch.readCount());
        Assertions.assertEquals(2, asList(batch).size());
        Assertions.assertEquals("a", asList(batch).get(0));
    }

    @Test
    void overwritesTheOldestEventWhenFull() {
        InMemoryEventBuffer<String> buffer = new InMemoryEventBuffer<>(2);
        buffer.add("a");
        buffer.add("b");
        buffer.add("c");

        Assertions.assertEquals(1L, buffer.headSequence());
        Assertions.assertEquals(2L, buffer.tailSequence());

        EventBufferBatch<String> batch = buffer.readMany(0L, 0, 10);
        Assertions.assertEquals(2, batch.size());
        Assertions.assertEquals(3, batch.readCount());
        Assertions.assertEquals(2, asList(batch).size());
        Assertions.assertEquals("b", asList(batch).get(0));
        Assertions.assertEquals("c", asList(batch).get(1));
    }

    @Test
    void readsAtMostTheRequestedCount() {
        InMemoryEventBuffer<String> buffer = new InMemoryEventBuffer<>(4);
        buffer.add("a");
        buffer.add("b");
        buffer.add("c");

        EventBufferBatch<String> batch = buffer.readMany(1L, 0, 1);
        Assertions.assertEquals(1, batch.size());
        Assertions.assertEquals(1, batch.readCount());
        Assertions.assertEquals(1, asList(batch).size());
    }

    @Test
    void returnsNothingAfterTheTail() {
        InMemoryEventBuffer<String> buffer = new InMemoryEventBuffer<>(4);
        buffer.add("a");

        EventBufferBatch<String> batch = buffer.readMany(1L, 0, 10);
        Assertions.assertEquals(0, batch.size());
        Assertions.assertEquals(0, batch.readCount());
    }

    @Test
    void factorySharesBuffersByName() {
        InMemoryEventBufferFactory factory = new InMemoryEventBufferFactory();

        EventBuffer<String> first = factory.create("events", 2);
        EventBuffer<String> second = factory.create("events", 2);
        first.add("a");

        Assertions.assertSame(first, second);
        Assertions.assertEquals(1, second.readMany(0L, 0, 10).size());
    }

    @Test
    void rejectsANonPositiveCapacity() {
        Assertions.assertThrows(IllegalArgumentException.class, () -> new InMemoryEventBuffer<>(0));
    }

    private static <T> List<T> asList(EventBufferBatch<T> batch) {
        List<T> events = new ArrayList<>();
        batch.forEach(events::add);
        return events;
    }
}
