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

/**
 * A bounded, sequence-addressed buffer of job events.
 *
 * <p>Event handlers read the buffer in batches and track how far they have read. The Hazelcast
 * control plane backs this with a ring buffer; the quorum control plane keeps the same buffer in
 * coordinator memory, because events are diagnostics and never part of the arbitrated state.
 *
 * @param <T> event type
 */
@Experimental
public interface EventBuffer<T> {

    /** Largest batch a handler asks for in one read. */
    int MAX_BATCH_SIZE = 1000;

    /**
     * Returns the sequence of the oldest readable event.
     *
     * @return head sequence
     */
    long headSequence();

    /**
     * Returns the sequence of the newest event.
     *
     * @return tail sequence
     */
    long tailSequence();

    /**
     * Appends an event, overwriting the oldest event when the buffer is full.
     *
     * @param event event to append
     */
    void add(T event);

    /**
     * Reads a batch starting at the given sequence.
     *
     * @param startSequence sequence of the first event to read
     * @param minCount minimum number of events to wait for
     * @param maxCount maximum number of events to return
     * @return the events that are available
     */
    EventBufferBatch<T> readMany(long startSequence, int minCount, int maxCount);
}
