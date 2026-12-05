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

package org.apache.seatunnel.engine.store.event;

/**
 * A bounded, sequence-addressed buffer of job events.
 *
 * <p>Each consumer owns its cursor. Reading leaves events available to other consumers. Once a
 * batch has been delivered, advance the cursor by {@link EventBufferBatch#readCount()}. The
 * producer can overwrite old events while a consumer is reading or delivering a batch.
 *
 * @param <T> event type
 */
public interface EventBuffer<T> {

    /** Largest batch a handler asks for in one read. */
    int MAX_BATCH_SIZE = 1000;

    /**
     * Returns the oldest sequence a consumer can read at the time of the call.
     *
     * @return head sequence
     */
    long headSequence();

    /**
     * Returns the newest assigned sequence, or {@code -1} before the first append.
     *
     * @return tail sequence
     */
    long tailSequence();

    /**
     * Schedules an append. A full buffer overwrites its oldest event. Returning from this call does
     * not acknowledge that a remote member has stored the event.
     *
     * @param event event to append
     */
    void add(T event);

    /**
     * Reads an ordered batch starting at the given sequence, inclusively. With {@code minCount}
     * zero, the method can return an empty batch when the consumer has caught up. A positive
     * minimum may block until enough events are available.
     *
     * <p>If the producer overwrites the requested sequence before the read completes, the consumer
     * must obtain a fresh {@link #headSequence()} before resuming.
     *
     * @param startSequence sequence of the first event to read
     * @param minCount minimum number of events to wait for
     * @param maxCount maximum number of events to return
     * @return an ordered batch and the number of sequence positions it consumed
     * @throws EventSequenceExpiredException if the requested sequence has been overwritten
     * @throws EventBufferUnavailableException if the backing member has shut down
     */
    EventBufferBatch<T> readMany(long startSequence, int minCount, int maxCount);
}
