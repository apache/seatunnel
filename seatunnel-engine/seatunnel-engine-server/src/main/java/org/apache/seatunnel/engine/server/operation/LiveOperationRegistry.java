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

package org.apache.seatunnel.engine.server.operation;

import com.hazelcast.cluster.Address;
import com.hazelcast.spi.impl.operationservice.Operation;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tracks the asynchronous operations that are still running on a member.
 *
 * <p>Registration is keyed by the caller address and the invocation call id, so a failed
 * registration or de-registration means the same operation was registered twice or an unknown
 * operation is being removed; both indicate a bug in the operation lifecycle.
 */
public class LiveOperationRegistry {

    private final ConcurrentHashMap<Address, Map<Long, Operation>> liveOperations =
            new ConcurrentHashMap<>();

    /**
     * Registers a running operation.
     *
     * @param operation operation that started
     */
    public void register(Operation operation) {
        Map<Long, Operation> callIds =
                liveOperations.computeIfAbsent(
                        operation.getCallerAddress(), key -> new ConcurrentHashMap<>());
        if (callIds.putIfAbsent(operation.getCallId(), operation) != null) {
            throw new IllegalStateException(
                    "Duplicate operation during registration of operation=" + operation);
        }
    }

    /**
     * Removes a finished operation.
     *
     * @param operation operation that finished
     */
    public void deregister(Operation operation) {
        Map<Long, Operation> operations = liveOperations.get(operation.getCallerAddress());
        if (operations == null) {
            throw new IllegalStateException(
                    "Missing address during de-registration of operation=" + operation);
        }
        if (operations.remove(operation.getCallId()) == null) {
            throw new IllegalStateException(
                    "Missing operation during de-registration of operation=" + operation);
        }
    }
}
