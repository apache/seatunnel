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

package org.apache.seatunnel.engine.server.task.source;

import org.apache.seatunnel.engine.common.config.server.ManagedSourceRuntimeConfig;

import java.util.ArrayDeque;
import java.util.Queue;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Owner-thread FIFO for one transport attempt. Only the head can be sent or retried. Admission
 * releases transport credits, never checkpoint ownership. Pending assignments reference the bounded
 * ledger by id, so a large dispatch does not duplicate its payload in the send window.
 */
final class SourceEventGateway<T> {
    static final class Usage {
        int commands;
        long bytes;
    }

    private final ManagedSourceRuntimeConfig config;
    private final ManagedSourceMemoryBudget budget;
    private final Usage aggregate;
    private final Function<T, SourceCommandEnvelope> envelope;
    private final Queue<Supplier<T>> queue = new ArrayDeque<>();
    private final Usage retained = new Usage();
    private final Usage normal = new Usage();
    private int deferred;
    private T inFlight;

    SourceEventGateway(
            ManagedSourceRuntimeConfig config,
            ManagedSourceMemoryBudget budget,
            Usage aggregate,
            Function<T, SourceCommandEnvelope> envelope) {
        this.config = config;
        this.budget = budget;
        this.aggregate = aggregate;
        this.envelope = envelope;
    }

    void enqueue(T item) {
        reserve(envelope.apply(item));
        queue.add(() -> item);
    }

    void enqueueAssignment(Supplier<T> fromLedger) {
        if (deferred >= config.getAssignmentTrackerMaxEntries()) {
            throw new IllegalStateException("Managed Source deferred assignment limit exceeded");
        }
        deferred++;
        queue.add(
                () -> {
                    T item = fromLedger.get();
                    reserve(envelope.apply(item));
                    deferred--;
                    return item;
                });
    }

    T poll() {
        if (inFlight != null || queue.isEmpty()) {
            return null;
        }
        inFlight = queue.remove().get();
        return inFlight;
    }

    T inFlight() {
        return inFlight;
    }

    void complete(T item) {
        if (item == null || inFlight != item) {
            throw new IllegalStateException("Unexpected managed Source transport completion");
        }
        SourceCommandEnvelope command = envelope.apply(item);
        int bytes = command.estimatedSizeBytes();
        if (!command.usesReservedCapacity()) {
            normal.commands--;
            normal.bytes -= bytes;
        }
        retained.commands--;
        retained.bytes -= bytes;
        aggregate.commands--;
        aggregate.bytes -= bytes;
        budget.release(bytes);
        inFlight = null;
    }

    void close() {
        if (retained.bytes > 0) {
            budget.release(retained.bytes);
        }
        aggregate.commands -= retained.commands;
        aggregate.bytes -= retained.bytes;
        retained.commands = normal.commands = deferred = 0;
        retained.bytes = normal.bytes = 0L;
        queue.clear();
        inFlight = null;
    }

    private void reserve(SourceCommandEnvelope command) {
        int bytes = command.estimatedSizeBytes();
        boolean reserved = command.usesReservedCapacity();
        if (retained.commands >= config.getReaderMailboxMaxCommands()
                || bytes > config.getReaderMailboxMaxBytes() - retained.bytes
                || (!reserved
                        && (normal.commands
                                        >= config.getReaderMailboxMaxCommands()
                                                - config.getReaderReservedControlCommands()
                                || bytes
                                        > config.getReaderMailboxMaxBytes()
                                                - config.getReaderReservedControlBytes()
                                                - normal.bytes))) {
            throw new IllegalStateException("Managed Source outbound command window is full");
        }
        if (!budget.tryReserve(bytes)) {
            throw new IllegalStateException(
                    "Managed Source worker outbound memory budget is exhausted");
        }
        retained.commands++;
        retained.bytes += bytes;
        aggregate.commands++;
        aggregate.bytes += bytes;
        if (!reserved) {
            normal.commands++;
            normal.bytes += bytes;
        }
    }
}
