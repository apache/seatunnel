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

import org.apache.seatunnel.engine.common.utils.concurrent.CompletableFuture;

import com.hazelcast.nio.ObjectDataInput;

import java.io.IOException;
import java.util.function.Function;

/**
 * A pending RPC holding only its reply contract, independent of the serialized request payload.
 *
 * @param <ResponseT> successful response type
 */
public final class IpcPromise<ResponseT> extends CompletableFuture<ResponseT> {
    private final Class<ResponseT> responseType;

    IpcPromise(Class<ResponseT> responseType) {
        this.responseType = responseType;
    }

    /**
     * Decodes a successful reply against the originating command's result type.
     *
     * @param input payload belonging to the matching request ID
     * @throws IOException if the response is incomplete or cannot be deserialized
     */
    public void completeFrom(ObjectDataInput input) throws IOException {
        complete(responseType.cast(input.readObject()));
    }

    /** A caller can cancel this view without cancelling a request already on the wire. */
    public CompletableFuture<ResponseT> view() {
        return thenApply(Function.identity());
    }
}
