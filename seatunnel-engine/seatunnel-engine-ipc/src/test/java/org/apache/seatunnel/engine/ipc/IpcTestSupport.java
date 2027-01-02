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

package org.apache.seatunnel.engine.ipc;

import org.apache.seatunnel.engine.ipc.channel.IpcChannelPipeline;
import org.apache.seatunnel.engine.ipc.codec.IpcFrameDecoder;
import org.apache.seatunnel.engine.ipc.codec.IpcFrameEncoder;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetException;
import org.apache.seatunnel.engine.ipc.flow.IpcBudgetException.Reason;
import org.apache.seatunnel.engine.ipc.protocol.IpcFramingProfile;
import org.apache.seatunnel.engine.ipc.transport.IpcTransport;

import org.junit.jupiter.api.function.Executable;

import java.util.concurrent.RejectedExecutionException;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Small segments and budgets let real pipes exercise boundaries without large test fixtures. */
final class IpcTestSupport {
    static final int NORMAL = 231;
    static final int PRIORITY = 17;
    static final int SEGMENT = 16;
    static final IpcSettings SETTINGS =
            IpcSettings.builder()
                    .segmentBytes(SEGMENT)
                    .maxMessageBytes(64)
                    .maxPending(2)
                    .maxQueuedBytes(64)
                    .priorityTypes(type -> type == PRIORITY)
                    .build();

    private IpcTestSupport() {}

    /**
     * Let tests enqueue before activation and observe writer failures before stopping the
     * transport.
     */
    static IpcChannelPipeline writerPipeline(
            IpcTransport transport, IpcFramingProfile profile, Consumer<Throwable> disconnected) {
        return IpcChannelPipeline.initialize(
                disconnected,
                handlers ->
                        handlers.addLast(transport)
                                .addLast(new IpcFrameDecoder(profile, SETTINGS.maxMessageBytes))
                                .addLast(new IpcFrameEncoder(SETTINGS)),
                endpoint -> {});
    }

    static void assertBudgetRejected(Reason expected, Executable submission) {
        // Existing callers can still catch the JDK type without knowing about IPC-specific reasons.
        RejectedExecutionException failure =
                assertThrows(RejectedExecutionException.class, submission);
        assertEquals(expected, assertInstanceOf(IpcBudgetException.class, failure).getReason());
    }
}
