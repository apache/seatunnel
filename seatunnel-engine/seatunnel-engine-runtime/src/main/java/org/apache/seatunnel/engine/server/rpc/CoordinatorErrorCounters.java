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

package org.apache.seatunnel.engine.server.rpc;

import org.apache.seatunnel.engine.protocol.MemberRpcFrame;
import org.apache.seatunnel.engine.protocol.WorkerCommandProtocol.Command;
import org.apache.seatunnel.engine.server.common.statestore.counter.CounterStateStore;

import java.io.DataInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Callable;
import java.util.function.Supplier;

/**
 * A worker's view of the coordinator-owned error counters. The owner applies each update
 * atomically. An ambiguous transport failure is returned to the task, since resending an increment
 * could count the same record twice.
 */
final class CoordinatorErrorCounters implements CounterStateStore<String> {
    private static final MemberRpcFrame.Writer EMPTY = out -> {};
    private final MemberCommandGateway commands;

    CoordinatorErrorCounters(MemberCommandGateway commands) {
        this.commands = commands;
    }

    @Override
    public boolean initializeIfAbsent(String key, long initialValue) {
        return commands.counterCall(
                Command.ERROR_COUNTER_INITIALIZE,
                key,
                out -> out.writeLong(initialValue),
                DataInputStream::readBoolean);
    }

    @Override
    public Long get(String key) {
        return commands.counterCall(
                Command.ERROR_COUNTER_GET, key, EMPTY, CoordinatorErrorCounters::readNullable);
    }

    @Override
    public Long incrementAndGet(String key) {
        return addAndGet(key, 1);
    }

    @Override
    public Long addAndGet(String key, long delta) {
        return commands.counterCall(
                Command.ERROR_COUNTER_ADD,
                key,
                out -> out.writeLong(delta),
                CoordinatorErrorCounters::readNullable);
    }

    @Override
    public void set(String key, long value) {
        commands.counterCall(
                Command.ERROR_COUNTER_SET, key, out -> out.writeLong(value), in -> null);
    }

    @Override
    public void remove(String key) {
        commands.counterCall(Command.ERROR_COUNTER_REMOVE, key, EMPTY, in -> null);
    }

    static Callable<MemberRpcFrame.Writer> decode(
            Command command, DataInputStream in, Supplier<CounterStateStore<String>> owner)
            throws IOException {
        String key = new String(MemberRpcFrame.readBytes(in), StandardCharsets.UTF_8);
        switch (command) {
            case ERROR_COUNTER_INITIALIZE:
                {
                    long initial = in.readLong();
                    return () -> {
                        boolean created = owner.get().initializeIfAbsent(key, initial);
                        return out -> out.writeBoolean(created);
                    };
                }
            case ERROR_COUNTER_GET:
                return () -> nullable(owner.get().get(key));
            case ERROR_COUNTER_ADD:
                {
                    long delta = in.readLong();
                    return () -> nullable(owner.get().addAndGet(key, delta));
                }
            case ERROR_COUNTER_SET:
                {
                    long value = in.readLong();
                    return () -> {
                        owner.get().set(key, value);
                        return EMPTY;
                    };
                }
            case ERROR_COUNTER_REMOVE:
                return () -> {
                    owner.get().remove(key);
                    return EMPTY;
                };
            default:
                throw new IllegalArgumentException("Unknown error counter command " + command);
        }
    }

    private static Long readNullable(DataInputStream in) throws IOException {
        return in.readBoolean() ? in.readLong() : null;
    }

    private static MemberRpcFrame.Writer nullable(Long result) {
        return out -> {
            out.writeBoolean(result != null);
            if (result != null) {
                out.writeLong(result);
            }
        };
    }
}
