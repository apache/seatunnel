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
    /** Byte allowance for normal outbound buffers, including the frame currently being written. */
    public final int maxQueuedBytes;

    private final TrafficClass[] classes = new TrafficClass[256];

    /**
     * Create an immutable channel configuration. The classifier is evaluated once for each unsigned
     * type byte so a later configuration change cannot alter an in-flight frame.
     *
     * @param segmentBytes segment size shared by both peers
     * @param maxMessageBytes payload limit, at least one segment
     * @param maxPending frame slots reserved for each outbound traffic class
     * @param maxQueuedBytes normal outbound capacity, at least one maximum-sized payload
     * @param priorityTypes selects the wire types allowed to interrupt a segmented transfer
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
}
