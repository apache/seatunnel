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

import org.apache.seatunnel.api.annotation.Experimental;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;

/**
 * {@link EventBuffer} kept in the memory of one process.
 *
 * <p>This is the quorum control plane's implementation: job events are diagnostics and never part
 * of the arbitrated metadata, so they stay on the coordinator that produced them. Reads do not wait
 * for {@code minCount}, which matches the handlers that poll with zero.
 *
 * @param <T> event type
 */
@Experimental
public final class InMemoryEventBuffer<T> implements EventBuffer<T> {

    private final int capacity;
    private final Deque<T> events = new ArrayDeque<>();
    /** Sequence the next appended event will receive. */
    private long nextSequence;

    /**
     * Creates a buffer that keeps at most the given number of events.
     *
     * @param capacity maximum number of events kept
     * @throws IllegalArgumentException when the capacity is not positive
     */
    public InMemoryEventBuffer(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException(
                    "Event buffer capacity must be positive: " + capacity);
        }
        this.capacity = capacity;
    }

    @Override
    public synchronized long headSequence() {
        return nextSequence - events.size();
    }

    @Override
    public synchronized long tailSequence() {
        return nextSequence - 1;
    }

    @Override
    public synchronized void add(T event) {
        Objects.requireNonNull(event, "event");
        if (events.size() == capacity) {
            events.pollFirst();
        }
        events.addLast(event);
        nextSequence++;
    }

    @Override
    public synchronized EventBufferBatch<T> readMany(
            long startSequence, int minCount, int maxCount) {
        if (maxCount <= 0 || events.isEmpty()) {
            return new InMemoryEventBufferBatch<>(Collections.emptyList(), 0);
        }
        long head = headSequence();
        long start = Math.max(startSequence, head);
        long available = nextSequence - start;
        if (available <= 0) {
            return new InMemoryEventBufferBatch<>(Collections.emptyList(), 0);
        }
        int count = (int) Math.min(Math.min(available, maxCount), Integer.MAX_VALUE);
        long offset = start - head;
        List<T> batch = new ArrayList<>(count);
        Iterator<T> iterator = events.iterator();
        for (long skipped = 0; skipped < offset && iterator.hasNext(); skipped++) {
            iterator.next();
        }
        while (batch.size() < count && iterator.hasNext()) {
            batch.add(iterator.next());
        }
        long readCount = (start - startSequence) + batch.size();
        return new InMemoryEventBufferBatch<>(batch, (int) Math.min(readCount, Integer.MAX_VALUE));
    }

    private static final class InMemoryEventBufferBatch<T> implements EventBufferBatch<T> {

        private final List<T> events;
        private final int readCount;

        private InMemoryEventBufferBatch(List<T> events, int readCount) {
            this.events = events;
            this.readCount = readCount;
        }

        @Override
        public int size() {
            return events.size();
        }

        @Override
        public int readCount() {
            return readCount;
        }

        @Override
        public Iterator<T> iterator() {
            return events.iterator();
        }
    }
}
