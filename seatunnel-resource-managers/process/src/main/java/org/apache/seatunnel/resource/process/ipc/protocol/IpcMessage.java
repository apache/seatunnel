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
 * Fixed message IDs for protocol version 1. Never derive IDs from enum order or reuse a retired ID.
 * The high bit is reserved for replies. The execution lane is local dispatch policy.
 */
public enum IpcMessage {
    /** Worker asks the executor to confirm its bootstrap identity. */
    READY(0x01),
    /** Worker requests an orderly executor shutdown. */
    SHUTDOWN(0x02, IpcLane.CONTROL),
    /** Executor checks ownership on the dedicated renewal lane. */
    LEASE(0x03, IpcLane.LEASE),

    /** Worker assigns a task group to this executor. */
    DEPLOY(0x10),
    /** Worker requests cancellation on the control lane. */
    CANCEL(0x11, IpcLane.CONTROL),
    /** Worker releases task state in the executor. */
    CLEAN(0x12),
    /** Worker forwards a member operation to the owning executor. */
    INVOKE(0x13),
    /** Worker delivers a checkpoint operation on the checkpoint lane. */
    CHECKPOINT_CALLBACK(0x14, IpcLane.CHECKPOINT),

    /** Executor routes an operation through the worker to the master. */
    MASTER(0x20),
    /** Executor sends a checkpoint operation to the master via the worker. */
    CHECKPOINT_MASTER(0x21, IpcLane.CHECKPOINT),
    /** Executor targets another task through its parent member. */
    MEMBER(0x22),
    /** Executor reports a failing or terminal execution attempt. */
    STATUS(0x23, IpcLane.CONTROL),
    /** Executor forwards a task event to the worker. */
    EVENT(0x24),
    /** Executor sends a periodic metrics sample. */
    REPORT(0x25),
    /** Executor checks task group completion with the worker. */
    ENDED(0x26),
    /** Executor sends the last metrics sample on the control lane. */
    FINAL_METRICS(0x27, IpcLane.CONTROL),
    /** Executor asks the worker to validate the final barrier. */
    FINAL_BARRIER(0x28, IpcLane.CHECKPOINT),

    /** Executor reads the metrics snapshot held by the worker. */
    METRICS(0x30),
    /** Executor initializes a job error counter through the worker. */
    INITIALIZE(0x31),
    /** Executor reads a job error counter. */
    GET(0x32),
    /** Executor increments a job error counter. */
    ADD(0x33),
    /** Executor replaces a job error counter value. */
    SET(0x34),
    /** Executor removes a job error counter. */
    REMOVE(0x35),

    /** Either endpoint completed the correlated request successfully. */
    RESPONSE(0x80, IpcLane.REPLY),
    /** The request failed and may already have produced side effects. */
    FAILURE(0x81, IpcLane.REPLY),
    /** The receiver rejected the request before dispatch. No handler ran. */
    BUSY(0x82, IpcLane.REPLY);

    /** Unsigned wire byte to message, with gaps reserved for unassigned codes. */
    private static final IpcMessage[] BY_CODE = new IpcMessage[256];

    static {
        for (IpcMessage type : values()) {
            if (BY_CODE[type.code] != null) {
                throw new IllegalStateException("Duplicate IPC type code " + type.code);
            }
            BY_CODE[type.code] = type;
        }
    }

    /** Stable byte written to the V1 frame header. */
    public final int code;
    /** Local dispatch lane, inferred from the code at each endpoint. */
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
