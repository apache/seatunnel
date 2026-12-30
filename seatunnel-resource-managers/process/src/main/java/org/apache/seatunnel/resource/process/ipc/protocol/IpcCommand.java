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

import org.apache.seatunnel.common.utils.function.FunctionWithException;

import com.hazelcast.nio.ObjectDataInput;
import com.hazelcast.nio.ObjectDataOutput;

import java.io.IOException;

/**
 * Shared contract for a single RPC. Both the caller and the inbound handler use the same command,
 * so their payload and result types must agree at compile time.
 *
 * <p>Only the stable message code and the encoded fields cross the pipe. A command has no per-call
 * state and can be reused across worker connections.
 *
 * @param <T> request payload, or {@link Void} for a signal
 * @param <R> successful reply type, or {@link Void} for an acknowledgement
 */
public final class IpcCommand<T, R> {
    private final IpcMessage type;
    private final IpcPayloadWriter<T> writer;
    private final FunctionWithException<ObjectDataInput, T, IOException> reader;
    private final Class<R> responseType;

    /**
     * Defines a request whose fields have a specific wire order.
     *
     * @param type stable request code
     * @param writer encodes the payload without writing a frame header
     * @param reader consumes the same fields in the same order
     * @param responseType runtime check applied to a successful reply
     */
    public IpcCommand(
            IpcMessage type,
            IpcPayloadWriter<T> writer,
            FunctionWithException<ObjectDataInput, T, IOException> reader,
            Class<R> responseType) {
        if (type.isReply()) {
            throw new IllegalArgumentException("Cannot register a reply as a command: " + type);
        }
        this.type = type;
        this.writer = writer;
        this.reader = reader;
        this.responseType = responseType;
    }

    /**
     * Defines a request containing one engine value. The decoder checks its runtime type before
     * dispatching to the registered handler.
     *
     * @param type request code
     * @param payloadType class expected when reading the request
     * @param responseType class expected when reading the reply
     * @param <T> request payload
     * @param <R> successful response
     * @return reusable command contract
     */
    public static <T, R> IpcCommand<T, R> single(
            IpcMessage type, Class<T> payloadType, Class<R> responseType) {
        return new IpcCommand<>(
                type,
                (payload, out) -> out.writeObject(payload),
                in -> payloadType.cast(in.readObject()),
                responseType);
    }

    /**
     * Defines a command with an empty payload, such as lease renewal or shutdown.
     *
     * @param type request code
     * @param responseType class expected when reading the reply
     * @param <R> successful response
     * @return command that can be sent without an argument
     */
    public static <R> IpcCommand<Void, R> signal(IpcMessage type, Class<R> responseType) {
        return new IpcCommand<>(type, (ignored, out) -> {}, in -> null, responseType);
    }

    public IpcMessage type() {
        return type;
    }

    /**
     * Decodes the payload after routing. This command must consume the entire frame so a peer using
     * a different field layout fails before invoking the handler.
     *
     * @param input payload bounded by the frame length
     * @return decoded argument for the registered handler
     * @throws IOException if the request is truncated or contains trailing bytes
     */
    public T decode(ObjectDataInput input) throws IOException {
        T payload = reader.apply(input);
        if (input.skipBytes(1) != 0) {
            throw new IOException("Trailing bytes in IPC request " + type);
        }
        return payload;
    }

    void encode(T payload, ObjectDataOutput output) throws IOException {
        writer.write(payload, output);
    }

    IpcPromise<R> newPromise() {
        return new IpcPromise<>(responseType);
    }
}
