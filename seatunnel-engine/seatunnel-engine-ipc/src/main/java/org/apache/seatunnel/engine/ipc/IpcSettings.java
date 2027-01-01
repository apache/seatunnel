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

package org.apache.seatunnel.engine.ipc;

import org.apache.seatunnel.engine.ipc.flow.TrafficClass;

import java.util.Objects;
import java.util.function.IntPredicate;

/**
 * Framing and capacity limits for one channel. Peers must agree on the segment size and the
 * priority types before opening the stream. Neither is negotiated in the frame header.
 *
 * <p>The sender bounds both bytes and frame count. A byte limit alone would allow an unbounded
 * queue of empty frames. The priority queue has a separate allowance of one segment so a full
 * normal queue cannot consume the capacity needed to make progress in the other direction.
 */
public final class IpcSettings {
    /** Maximum payload per segment before a continuation marker is required. */
    public final int segmentBytes;
    /** Largest normal payload the encoder and decoder accept. */
    public final int maxMessageBytes;
    /** Maximum number of frames per traffic class, including frames still being encoded. */
    public final int maxPending;
    /**
     * Capacity of normal outbound buffers, including the frame currently being written. For a
     * transferred slice each segment reserves its full backing array, even when only part is sent.
     * The same accounting applies to the separate one-segment priority budget.
     */
    public final int maxQueuedBytes;

    private final TrafficClass[] classes = new TrafficClass[256];

    /**
     * Starts a new configuration with 64 KiB segments, a 64 MiB message limit and four frame slots
     * per traffic class. The normal queue can hold one maximum-sized payload by default. All
     * message types use normal traffic until the endpoint selects priority types.
     *
     * @return a builder independent of any existing channel
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Creates an immutable channel configuration. Prefer {@link #builder()} to distinguish the
     * frame count from the byte limits at the call site.
     *
     * @param segmentBytes segment size shared by both peers
     * @param maxMessageBytes payload limit, at least one segment
     * @param maxPending frame slots reserved for each outbound traffic class
     * @param maxQueuedBytes normal outbound capacity, at least one maximum-sized payload
     * @param priorityTypes selects the wire types allowed to interrupt a segmented transfer
     * @throws IllegalArgumentException if a limit is nonpositive or the byte limits conflict
     * @throws NullPointerException if the classifier is null
     */
    public IpcSettings(
            int segmentBytes,
            int maxMessageBytes,
            int maxPending,
            int maxQueuedBytes,
            IntPredicate priorityTypes) {
        if (segmentBytes <= 0
                || segmentBytes > maxMessageBytes
                || maxMessageBytes > maxQueuedBytes
                || maxPending <= 0) {
            throw new IllegalArgumentException(
                    "Expected 0 < segmentBytes <= maxMessageBytes <= maxQueuedBytes and maxPending > 0");
        }
        this.segmentBytes = segmentBytes;
        this.maxMessageBytes = maxMessageBytes;
        this.maxPending = maxPending;
        this.maxQueuedBytes = maxQueuedBytes;
        Objects.requireNonNull(priorityTypes, "priorityTypes");
        for (int type = 0; type < classes.length; type++) {
            classes[type] = priorityTypes.test(type) ? TrafficClass.PRIORITY : TrafficClass.NORMAL;
        }
    }

    /**
     * Finds the scheduling policy without interpreting the application payload.
     *
     * @param type unsigned wire type
     * @return the class selected when the settings were created
     */
    public TrafficClass trafficClass(int type) {
        return classes[Objects.checkIndex(type, classes.length)];
    }

    /**
     * Collects channel limits in any order. Each call to {@link #build()} creates an independent
     * snapshot. The builder is mutable and intended for use by one thread during setup.
     */
    public static final class Builder {
        private int segmentBytes = 64 * 1024;
        private int maxMessageBytes = 64 * 1024 * 1024;
        private int maxPending = 4;
        private Integer maxQueuedBytes;
        private IntPredicate priorityTypes = type -> false;

        private Builder() {}

        /**
         * Both peers must expect a boundary marker at the same offset in a segmented frame.
         *
         * @param segmentBytes bytes per segment and maximum size of a priority payload
         * @return this builder
         */
        public Builder segmentBytes(int segmentBytes) {
            this.segmentBytes = segmentBytes;
            return this;
        }

        /**
         * Sets the payload limit enforced by both the encoder and the decoder.
         *
         * @param maxMessageBytes maximum size of a normal frame, at least one segment
         * @return this builder
         */
        public Builder maxMessageBytes(int maxMessageBytes) {
            this.maxMessageBytes = maxMessageBytes;
            return this;
        }

        /**
         * Limits outstanding frames from the start of encoding through flush or discard. Even an
         * empty frame occupies a slot.
         *
         * @param maxPending positive number of slots per traffic class
         * @return this builder
         */
        public Builder maxPending(int maxPending) {
            this.maxPending = maxPending;
            return this;
        }

        /**
         * Sets the normal outbound buffer budget. If omitted, the budget follows the message limit
         * at build time. A slice may fit the message limit but retain more than the budget allows.
         * Priority traffic always has a separate one-segment allowance.
         *
         * @param maxQueuedBytes capacity for at least one maximum-sized normal payload
         * @return this builder
         */
        public Builder maxQueuedBytes(int maxQueuedBytes) {
            this.maxQueuedBytes = maxQueuedBytes;
            return this;
        }

        /**
         * Selects which wire types may interrupt a segmented transfer. Both peers must use the same
         * classification. Each build evaluates the predicate once for each unsigned type byte and
         * stores only the resulting traffic classes.
         *
         * @param priorityTypes predicate over wire types from 0 through 255
         * @return this builder
         * @throws NullPointerException if the predicate is null
         */
        public Builder priorityTypes(IntPredicate priorityTypes) {
            this.priorityTypes = Objects.requireNonNull(priorityTypes, "priorityTypes");
            return this;
        }

        /**
         * Validates the combined limits before the channel allocates its buffers.
         *
         * @return immutable settings unaffected by later changes to this builder or predicate
         * @throws IllegalArgumentException if a limit is nonpositive, a segment exceeds the message
         *     limit or the normal queue cannot hold a maximum-sized payload
         */
        public IpcSettings build() {
            return new IpcSettings(
                    segmentBytes,
                    maxMessageBytes,
                    maxPending,
                    maxQueuedBytes == null ? maxMessageBytes : maxQueuedBytes,
                    priorityTypes);
        }
    }
}
