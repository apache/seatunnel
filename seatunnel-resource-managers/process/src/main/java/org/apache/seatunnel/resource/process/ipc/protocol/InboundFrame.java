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

import com.hazelcast.nio.ObjectDataInput;

import java.util.concurrent.Semaphore;

/** Transfers ownership of the decoder's byte reservation to a reply or task handler. */
public final class InboundFrame implements AutoCloseable {
    public final long id;
    public final IpcMessage type;
    public final ObjectDataInput data;
    private final int length;
    private final Semaphore budget;

    public InboundFrame(IpcFrameHeader header, ObjectDataInput data, Semaphore budget) {
        this.id = header.requestId;
        this.type = header.type;
        this.length = header.length;
        this.data = data;
        this.budget = budget;
    }

    @Override
    public String toString() {
        return type.name();
    }

    /**
     * Returns the inbound bytes exactly once after the reply reader or dispatched handler has
     * finished consuming the payload.
     */
    @Override
    public void close() {
        budget.release(length);
    }
}
