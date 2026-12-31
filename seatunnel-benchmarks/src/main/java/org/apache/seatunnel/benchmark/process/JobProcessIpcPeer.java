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

package org.apache.seatunnel.benchmark.process;

import org.apache.seatunnel.engine.server.checkpoint.ActionSubtaskState;
import org.apache.seatunnel.engine.server.checkpoint.operation.TaskAcknowledgeOperation;
import org.apache.seatunnel.resource.process.ipc.IpcSettings;
import org.apache.seatunnel.resource.process.ipc.JobProcessChannel;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcCommand;
import org.apache.seatunnel.resource.process.ipc.protocol.IpcMessage;
import org.apache.seatunnel.resource.process.ipc.transport.JobProcessReplies;
import org.apache.seatunnel.resource.process.task.TaskCommands;

import com.hazelcast.internal.serialization.InternalSerializationService;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;

import java.io.DataInputStream;
import java.io.OutputStream;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.zip.CRC32;

/** Worker side of the IPC benchmark. Runs in a separate JVM for the duration of one trial. */
final class JobProcessIpcPeer {
    static final IpcCommand<byte[], Long> DIRECT =
            IpcCommand.single(IpcMessage.MASTER, byte[].class, Long.class);
    static final IpcCommand<byte[], Long> NESTED =
            IpcCommand.single(IpcMessage.MEMBER, byte[].class, Long.class);
    static final IpcCommand<Long, Long> CALLBACK =
            IpcCommand.single(IpcMessage.INVOKE, Long.class, Long.class);
    static final IpcCommand<byte[], Long> CHECKPOINT =
            IpcCommand.single(IpcMessage.CHECKPOINT_MASTER, byte[].class, Long.class);

    private JobProcessIpcPeer() {}

    /** Entry point for the peer JVM. Closing the parent pipe also terminates an orphaned peer. */
    public static void main(String[] args) throws Exception {
        OutputStream output = JobProcessReplies.child();
        DataInputStream input = new DataInputStream(System.in);
        IpcSettings settings = IpcSettings.read(input);
        boolean taskAck = input.readBoolean();
        CountDownLatch stopped = new CountDownLatch(1);
        InternalSerializationService serializer = new DefaultSerializationServiceBuilder().build();
        try (JobProcessChannel endpoint =
                new JobProcessChannel(
                        serializer, input, output, cause -> stopped.countDown(), settings)) {
            endpoint.start(
                    handlers -> {
                        handlers.addLast(TaskCommands.LEASE, ignored -> true)
                                .addLast(DIRECT, JobProcessIpcPeer::checksum)
                                .addLast(
                                        NESTED,
                                        bytes ->
                                                endpoint.request(CALLBACK, checksum(bytes))
                                                        .get(30, TimeUnit.SECONDS));
                        // The two payload formats share the same checkpoint message ID.
                        if (taskAck) {
                            handlers.addLast(
                                    TaskCommands.CHECKPOINT_MASTER,
                                    op -> checksum((TaskAcknowledgeOperation) op));
                        } else {
                            handlers.addLast(CHECKPOINT, JobProcessIpcPeer::checksum);
                        }
                    });
            stopped.await();
        } finally {
            serializer.dispose();
        }
    }

    static long checksum(byte[] bytes) {
        CRC32 crc = new CRC32();
        crc.update(bytes);
        return crc.getValue();
    }

    private static long checksum(TaskAcknowledgeOperation ack) {
        CRC32 crc = new CRC32();
        for (ActionSubtaskState state : ack.getStates()) {
            state.getState().forEach(crc::update);
        }
        return crc.getValue();
    }
}
