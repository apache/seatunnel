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

import java.io.IOException;

/**
 * Fixed message IDs shared by both frame versions. Never derive IDs from enum order or reuse a
 * retired ID. The high bit is reserved for replies. The execution lane is local dispatch policy.
 */
public enum IpcMessage {
    READY(0x01),
    SHUTDOWN(0x02, IpcLane.CONTROL),
    LEASE(0x03, IpcLane.LEASE),

    DEPLOY(0x10),
    CANCEL(0x11, IpcLane.CONTROL),
    CLEAN(0x12),
    INVOKE(0x13),
    CHECKPOINT_CALLBACK(0x14, IpcLane.CHECKPOINT),

    MASTER(0x20),
    CHECKPOINT_MASTER(0x21, IpcLane.CHECKPOINT),
    MEMBER(0x22),
    STATUS(0x23, IpcLane.CONTROL),
    EVENT(0x24),
    REPORT(0x25),
    ENDED(0x26),
    FINAL_METRICS(0x27, IpcLane.CONTROL),
    FINAL_BARRIER(0x28, IpcLane.CHECKPOINT),

    METRICS(0x30),
    INITIALIZE(0x31),
    GET(0x32),
    ADD(0x33),
    SET(0x34),
    REMOVE(0x35),

    RESPONSE(0x80, IpcLane.REPLY),
    FAILURE(0x81, IpcLane.REPLY),
    BUSY(0x82, IpcLane.REPLY);

    private static final IpcMessage[] BY_CODE = new IpcMessage[256];

    static {
        for (IpcMessage type : values()) {
            if (BY_CODE[type.code] != null) {
                throw new IllegalStateException("Duplicate IPC type code " + type.code);
            }
            BY_CODE[type.code] = type;
        }
    }

    public final int code;
    public final IpcLane lane;

    IpcMessage(int code) {
        this(code, IpcLane.ORDINARY);
    }

    IpcMessage(int code, IpcLane lane) {
        this.code = code;
        this.lane = lane;
    }

    /** Identifies messages consumed by request correlation before dispatch. */
    public boolean isReply() {
        return lane == IpcLane.REPLY;
    }

    /**
     * Resolves the unsigned type byte independently of enum declaration order.
     *
     * @param code unsigned type from the frame header
     * @return the corresponding protocol message
     * @throws IOException if the code is unknown to this protocol version
     */
    public static IpcMessage fromCode(int code) throws IOException {
        if (code < 0 || code >= BY_CODE.length || BY_CODE[code] == null) {
            throw new IOException("Unknown IPC message type " + code);
        }
        return BY_CODE[code];
    }
}
