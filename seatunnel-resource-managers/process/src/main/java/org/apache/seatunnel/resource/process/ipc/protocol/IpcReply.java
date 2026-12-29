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
 * @param <ResponseT> successful command result or failure diagnostics
 */
public final class IpcReply<ResponseT> implements IpcEnvelope {
    public final long id;
    public final IpcMessage type;
    public final ResponseT result;

    public IpcReply(long id, IpcMessage type, ResponseT result) {
        if (!type.isReply() || id <= 0) {
            throw new IllegalArgumentException("Invalid IPC reply " + type + " with ID " + id);
        }
        this.id = id;
        this.type = type;
        this.result = result;
    }

    @Override
    public void writeTo(ObjectDataOutput output) throws IOException {
        output.writeObject(result);
    }
}
