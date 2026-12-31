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

package org.apache.seatunnel.resource.process.ipc.protocol;

import com.hazelcast.nio.ObjectDataOutput;

import java.io.IOException;

/**
 * Reply for an existing request. It echoes the peer's request ID without taking a new
 * pending-request slot.
 *
 * @param <R> successful command result or failure diagnostics
 */
public final class IpcReply<R> implements IpcEnvelope {
    // Leave room for UTF-8 expansion, the string envelope and the truncation marker.
    private static final int MAX_FAILURE_CHARS = IpcFrameHeader.SEGMENT_BYTES / 4;

    public final long id;
    public final IpcMessage type;
    public final R result;
    public final TrafficClass trafficClass;

    public IpcReply(long id, IpcMessage type, R result) {
        this(id, type, result, TrafficClass.CONTROL);
    }

    /** Preserve the request priority locally. A reply code alone cannot identify a renewal. */
    public IpcReply(InboundFrame request, IpcMessage type, R result) {
        this(
                request.id,
                type,
                result,
                request.type.lane == IpcLane.LEASE ? TrafficClass.LEASE : TrafficClass.CONTROL);
    }

    private IpcReply(long id, IpcMessage type, R result, TrafficClass trafficClass) {
        if (!type.isReply() || id <= 0) {
            throw new IllegalArgumentException("Invalid IPC reply " + type + " with ID " + id);
        }
        this.id = id;
        this.type = type;
        this.result = result;
        this.trafficClass = trafficClass;
    }

    /** Keep a remote failure deliverable in one segment, even on the renewal budget. */
    public static IpcReply<String> failure(InboundFrame request, Exception cause) {
        String message = cause.toString();
        if (message.length() > MAX_FAILURE_CHARS) {
            int end = MAX_FAILURE_CHARS;
            if (Character.isHighSurrogate(message.charAt(end - 1))) {
                end--;
            }
            message = message.substring(0, end) + "...";
        }
        return new IpcReply<>(request, IpcMessage.FAILURE, message);
    }

    @Override
    public void writeTo(ObjectDataOutput output) throws IOException {
        output.writeObject(result);
    }
}
