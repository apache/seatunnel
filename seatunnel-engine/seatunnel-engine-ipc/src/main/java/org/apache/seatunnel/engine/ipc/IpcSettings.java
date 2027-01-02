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
 * Immutable limits for a single connection. Each direction starts with a framing profile. Peers
 * must agree on segment size, interleaving limit and priority types before delivering a frame.
 * Message limits and outbound budgets can differ between peers.
 *
 * <p>With the default budget policy each traffic class has its own slots and bytes. Custom pools
 * replace these local quotas without changing wire limits. A reservation lasts from encoding until
 * the writer flushes or discards the frame. These limits bound local outbound buffers, not data
 * retained by an application after delivery.
 */
public final class IpcSettings {
    /**
     * Payload bytes per segment (default 64 KiB). This also limits the size of each priority
     * payload and each frame inserted between segments. Both peers must use the same value.
     */
    public final int segmentBytes;

    /**
     * Maximum frames a scheduler can insert after each non-final segment (default one). Both peers
     * must agree on this limit. Each inserted frame must fit in one segment.
     */
    public final int maxInterleavedFrames;

    /**
     * Maximum logical payload length in bytes for a normal frame (default 64 MiB). Applies to both
     * encoding and decoding and excludes headers, segment markers and interleaved frames. Must be
     * at least one segment. A sender must respect the peer's receive limit as well as its own.
     */
    public final int maxMessageBytes;

    /**
     * Maximum outstanding frames per traffic class (default 4). Even an empty frame occupies one
     * slot. Normal traffic cannot use the slots reserved for priority traffic. A full class rejects
     * new submissions without blocking the caller.
     */
    public final int maxPending;

    /**
     * Total buffer capacity in bytes for normal frames being encoded, queued or written. Defaults
     * to the final maxMessageBytes value and must be at least that large. Each transferred slice
     * charges its entire backing array, so a valid payload can exceed this budget. Priority frames
     * use a separate budget of one segment per insertion, up to the number of pending slots.
     */
    public final int maxQueuedBytes;

    // Snapshot all unsigned wire types once. Both framing verification and dispatch use this table.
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

    private IpcSettings(Builder builder) {
        segmentBytes = builder.segmentBytes;
        maxMessageBytes = builder.maxMessageBytes;
        maxPending = builder.maxPending;
        maxQueuedBytes = builder.queueCapacity();
        maxInterleavedFrames = builder.maxInterleavedFrames;
        if (segmentBytes <= 0
                || segmentBytes > maxMessageBytes
                || maxMessageBytes > maxQueuedBytes
                || maxPending <= 0
                || maxInterleavedFrames <= 0) {
            throw new IllegalArgumentException(
                    "Expected 0 < segmentBytes <= maxMessageBytes <= maxQueuedBytes"
                            + " and positive maxPending and maxInterleavedFrames");
        }
        for (int type = 0; type < classes.length; type++) {
            if (builder.priorityTypes.test(type)) {
                classes[type] = TrafficClass.PRIORITY;
            } else {
                classes[type] = TrafficClass.NORMAL;
            }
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
        private int maxInterleavedFrames = 1;
        private Integer maxQueuedBytes;
        private IntPredicate priorityTypes = type -> false;

        private Builder() {}

        /**
         * Sets the segment size (default 64 KiB). This controls insertion points and the default
         * priority byte budget. Both peers must expect a marker at the same offset.
         *
         * @param segmentBytes bytes per segment and maximum size of a priority payload
         * @return this builder
         */
        public Builder segmentBytes(int segmentBytes) {
            this.segmentBytes = segmentBytes;
            return this;
        }

        /**
         * Bounds the number of single-segment frames between consecutive segments. Once the limit
         * is reached, the writer resumes the interrupted payload even if more frames wait.
         *
         * @param maxInterleavedFrames positive limit shared with the peer (default one)
         * @return this builder
         */
        public Builder maxInterleavedFrames(int maxInterleavedFrames) {
            this.maxInterleavedFrames = maxInterleavedFrames;
            return this;
        }

        /**
         * Sets the normal payload limit enforced by both the encoder and decoder (default 64 MiB).
         * This limit counts logical bytes, even when a slice retains a larger array.
         *
         * @param maxMessageBytes maximum size of a normal frame, at least one segment
         * @return this builder
         */
        public Builder maxMessageBytes(int maxMessageBytes) {
            this.maxMessageBytes = maxMessageBytes;
            return this;
        }

        /**
         * Limits outstanding frames per traffic class from encoding through flush or discard
         * (default 4 per class). Even an empty frame occupies a slot.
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
         * The default policy gives priority traffic a separate allowance.
         *
         * @param maxQueuedBytes capacity for at least one maximum-sized normal payload
         * @return this builder
         */
        public Builder maxQueuedBytes(int maxQueuedBytes) {
            this.maxQueuedBytes = maxQueuedBytes;
            return this;
        }

        /**
         * Selects the single-segment types that the default scheduler may insert between segments.
         * These types have reserved slots and bytes by default. Each build evaluates the predicate
         * once for every unsigned type byte. Peers compare the resulting classifications before
         * delivery, so even a difference for an unused type fails the connection.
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
            return new IpcSettings(this);
        }

        private int queueCapacity() {
            if (maxQueuedBytes == null) {
                return maxMessageBytes;
            }
            return maxQueuedBytes;
        }
    }
}
