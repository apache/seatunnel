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

package org.apache.seatunnel.engine.store.hazelcast;

import org.apache.seatunnel.engine.store.event.EventBuffer;
import org.apache.seatunnel.engine.store.event.EventBufferBatch;
import org.apache.seatunnel.engine.store.event.EventBufferUnavailableException;
import org.apache.seatunnel.engine.store.event.EventSequenceExpiredException;

import com.hazelcast.config.Config;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceNotActiveException;
import com.hazelcast.ringbuffer.OverflowPolicy;
import com.hazelcast.ringbuffer.ReadResultSet;
import com.hazelcast.ringbuffer.Ringbuffer;
import com.hazelcast.ringbuffer.StaleSequenceException;

import java.util.Iterator;
import java.util.Objects;
import java.util.concurrent.CompletionException;

/**
 * {@link EventBuffer} backed by a Hazelcast ring buffer.
 *
 * <p>Native Hazelcast failures are translated into the engine cluster error model, so handlers do
 * not catch Hazelcast exception types.
 *
 * @param <T> event type
 */
public class HazelcastEventBuffer<T> implements EventBuffer<T> {

    private final Ringbuffer<T> ringbuffer;

    public HazelcastEventBuffer(Ringbuffer<T> ringbuffer) {
        this.ringbuffer = Objects.requireNonNull(ringbuffer, "ringbuffer");
    }

    /**
     * Creates a buffer on the given member and registers its configuration.
     *
     * <p>The settings match the ring buffers the engine created before the abstraction: bounded
     * capacity, no synchronous backup, one asynchronous backup and no expiry.
     *
     * @param instance Hazelcast member that hosts the buffer
     * @param name buffer name
     * @param capacity maximum number of events
     * @param <T> event type
     * @return buffer backed by the Hazelcast ring buffer
     */
    public static <T> HazelcastEventBuffer<T> create(
            HazelcastInstance instance, String name, int capacity) {
        instance.getConfig()
                .addRingBufferConfig(
                        new Config()
                                .getRingbufferConfig(name)
                                .setCapacity(capacity)
                                .setBackupCount(0)
                                .setAsyncBackupCount(1)
                                .setTimeToLiveSeconds(0));
        return new HazelcastEventBuffer<>(instance.<T>getRingbuffer(name));
    }

    @Override
    public long headSequence() {
        try {
            return ringbuffer.headSequence();
        } catch (RuntimeException e) {
            throw translate(e);
        }
    }

    @Override
    public long tailSequence() {
        try {
            return ringbuffer.tailSequence();
        } catch (RuntimeException e) {
            throw translate(e);
        }
    }

    @Override
    public void add(T event) {
        try {
            ringbuffer.addAsync(event, OverflowPolicy.OVERWRITE);
        } catch (RuntimeException e) {
            throw translate(e);
        }
    }

    @Override
    public EventBufferBatch<T> readMany(long startSequence, int minCount, int maxCount) {
        try {
            ReadResultSet<T> resultSet =
                    ringbuffer
                            .readManyAsync(startSequence, minCount, maxCount, null)
                            .toCompletableFuture()
                            .join();
            return new HazelcastEventBufferBatch<>(resultSet);
        } catch (RuntimeException e) {
            throw translate(e);
        }
    }

    private static EventBufferUnavailableException unavailable(
            HazelcastInstanceNotActiveException e) {
        return new EventBufferUnavailableException(
                "The Hazelcast control plane is not active, the event buffer is unavailable", e);
    }

    /**
     * Maps a native failure to the engine cluster error model.
     *
     * <p>Hazelcast wraps failures thrown from asynchronous reads in a {@link CompletionException},
     * so the cause chain is inspected before deciding whether the buffer is simply unavailable.
     */
    private static RuntimeException translate(RuntimeException e) {
        Throwable cause = e;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        if (cause instanceof HazelcastInstanceNotActiveException) {
            return unavailable((HazelcastInstanceNotActiveException) cause);
        }
        if (cause instanceof StaleSequenceException) {
            return new EventSequenceExpiredException(
                    ((StaleSequenceException) cause).getHeadSeq(), cause);
        }
        return e;
    }

    private static final class HazelcastEventBufferBatch<T> implements EventBufferBatch<T> {

        private final ReadResultSet<T> resultSet;

        private HazelcastEventBufferBatch(ReadResultSet<T> resultSet) {
            this.resultSet = resultSet;
        }

        @Override
        public int size() {
            return resultSet.size();
        }

        @Override
        public int readCount() {
            return resultSet.readCount();
        }

        @Override
        public Iterator<T> iterator() {
            return resultSet.iterator();
        }
    }
}
